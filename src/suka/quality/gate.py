"""The quality gate: run a Great Expectations suite and stop the pipeline if it fails.

A gate is only a gate if failing it prevents the next stage from running. Each
gate here validates a Delta table, emits the per-expectation results into the
OpenLineage event as a `dataQualityAssertions` facet, and then raises
`QualityGateFailed` when the suite did not pass.

The raise is the whole mechanism. The stage is invoked by Airflow as its own
task, so the exception becomes a failed task, and the default `all_success`
trigger rule leaves every downstream task in the DAG unrun. Nothing about that
is bespoke orchestration logic; it is Airflow's own dependency semantics doing
the work.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

import great_expectations as gx
import pandas as pd

from ..config import Settings, get_settings
from ..lakehouse import delta_io
from ..lineage import LineageEmitter, delta_dataset
from . import expectations as suites

log = logging.getLogger(__name__)


class QualityGateFailed(RuntimeError):
    """Raised when a suite fails, to halt the pipeline before downstream stages."""


@dataclass
class ExpectationOutcome:
    expectation: str
    column: str | None
    success: bool
    observed: Any = None
    unexpected_count: int | None = None

    def as_assertion(self) -> dict[str, Any]:
        """Shape expected by the OpenLineage data-quality facet."""
        return {"assertion": self.expectation, "success": self.success, "column": self.column}


@dataclass
class GateResult:
    gate: str
    table: str
    rows: int
    success: bool
    outcomes: list[ExpectationOutcome] = field(default_factory=list)

    @property
    def passed(self) -> list[ExpectationOutcome]:
        return [o for o in self.outcomes if o.success]

    @property
    def failed(self) -> list[ExpectationOutcome]:
        return [o for o in self.outcomes if not o.success]

    def as_dict(self) -> dict[str, Any]:
        return {
            "gate": self.gate,
            "table": self.table,
            "rows": self.rows,
            "success": self.success,
            "expectations_total": len(self.outcomes),
            "expectations_passed": len(self.passed),
            "expectations_failed": len(self.failed),
            "failures": [
                {
                    "expectation": o.expectation,
                    "column": o.column,
                    "observed": o.observed,
                    "unexpected_count": o.unexpected_count,
                }
                for o in self.failed
            ],
        }

    def summary_line(self) -> str:
        verdict = "PASS" if self.success else "FAIL"
        return (
            f"[{verdict}] {self.gate}: {len(self.passed)}/{len(self.outcomes)} expectations met "
            f"on {self.rows} rows of {self.table}"
        )


# --------------------------------------------------------------------------- runner
def _get_context(settings: Settings) -> gx.data_context.AbstractDataContext:
    settings.paths.gx_root.mkdir(parents=True, exist_ok=True)
    return gx.get_context(mode="file", project_root_dir=str(settings.paths.gx_root))


def validate_dataframe(
    df: pd.DataFrame,
    suite_factory: Callable[[], gx.ExpectationSuite],
    *,
    asset_name: str,
    settings: Settings,
) -> tuple[bool, list[ExpectationOutcome]]:
    # The context must exist before any ExpectationSuite is populated: from
    # 1.x, `suite.add_expectation` reaches for the active project's
    # expectations store and raises DataContextRequiredError without one.
    context = _get_context(settings)
    suite = suite_factory()

    datasource = context.data_sources.add_or_update_pandas("suka_pandas")
    asset = datasource.add_dataframe_asset(asset_name)
    batch_definition = asset.add_batch_definition_whole_dataframe(f"{asset_name}_whole")

    suite = context.suites.add_or_update(suite)
    validation_definition = context.validation_definitions.add_or_update(
        gx.ValidationDefinition(name=f"{asset_name}_validation", data=batch_definition, suite=suite)
    )

    result = validation_definition.run(batch_parameters={"dataframe": df})

    outcomes: list[ExpectationOutcome] = []
    for item in result.results:
        config = item.expectation_config
        kwargs = config.kwargs or {}
        res = item.result or {}
        outcomes.append(
            ExpectationOutcome(
                expectation=config.type,
                column=kwargs.get("column"),
                success=bool(item.success),
                observed=res.get("observed_value"),
                unexpected_count=res.get("unexpected_count"),
            )
        )
    return bool(result.success), outcomes


def run_gate(
    *,
    gate_name: str,
    table_path: Path,
    suite_factory: Callable[[], gx.ExpectationSuite],
    asset_name: str,
    settings: Settings | None = None,
    emitter: LineageEmitter | None = None,
    raise_on_failure: bool = True,
) -> GateResult:
    """Validate one Delta table and halt the pipeline if the suite fails."""
    settings = settings or get_settings()
    emitter = emitter or LineageEmitter(settings)

    dataset = delta_dataset(table_path, settings.paths.data_root)

    with emitter.stage(
        f"quality.{gate_name}",
        description=f"Great Expectations gate '{gate_name}' over {dataset['name']}",
        inputs=[dataset],
        outputs=[dataset],
    ) as run:
        if not delta_io.table_exists(table_path):
            raise QualityGateFailed(f"{gate_name}: table does not exist at {table_path}")

        df = delta_io.read_pandas(table_path)
        success, outcomes = validate_dataframe(df, suite_factory, asset_name=asset_name, settings=settings)

        result = GateResult(
            gate=gate_name, table=dataset["name"], rows=len(df), success=success, outcomes=outcomes
        )

        # Attach the results to the lineage event before deciding whether to
        # raise, so the facet is present on the FAIL event too. A gate that
        # only reported its findings when it passed would be useless for
        # debugging the run that actually broke.
        run.set_quality(dataset["name"], [o.as_assertion() for o in outcomes])
        run.record(
            rows=len(df),
            expectations_passed=len(result.passed),
            expectations_failed=len(result.failed),
        )

        log.info(result.summary_line())
        for outcome in result.failed:
            log.error(
                "  FAILED %s column=%s observed=%r unexpected=%s",
                outcome.expectation, outcome.column, outcome.observed, outcome.unexpected_count,
            )

        if not success and raise_on_failure:
            detail = "; ".join(
                f"{o.expectation}({o.column or 'table'}) observed={o.observed!r}" for o in result.failed
            )
            raise QualityGateFailed(
                f"{gate_name} failed {len(result.failed)}/{len(outcomes)} expectations on "
                f"{dataset['name']}: {detail}"
            )

    return result


# --------------------------------------------------------------------------- gate registry
def _gate_bronze(settings: Settings, emitter: LineageEmitter, raise_on_failure: bool) -> GateResult:
    return run_gate(
        gate_name="gate_bronze",
        table_path=settings.paths.bronze_documents,
        suite_factory=suites.bronze_suite,
        asset_name="bronze_documents",
        settings=settings,
        emitter=emitter,
        raise_on_failure=raise_on_failure,
    )


def _gate_silver(settings: Settings, emitter: LineageEmitter, raise_on_failure: bool) -> GateResult:
    return run_gate(
        gate_name="gate_silver",
        table_path=settings.paths.silver_documents,
        suite_factory=suites.silver_suite,
        asset_name="silver_documents",
        settings=settings,
        emitter=emitter,
        raise_on_failure=raise_on_failure,
    )


def _gate_chunks(settings: Settings, emitter: LineageEmitter, raise_on_failure: bool) -> GateResult:
    # A chunk may exceed the configured size by the overlap carried from the
    # previous chunk plus the heading path prepended to make it
    # self-describing, so the ceiling allows for both plus a margin.
    ceiling = settings.rag.chunk_size + settings.rag.chunk_overlap + 400
    return run_gate(
        gate_name="gate_chunks",
        table_path=settings.paths.silver_chunks,
        suite_factory=lambda: suites.chunks_suite(ceiling),
        asset_name="silver_chunks",
        settings=settings,
        emitter=emitter,
        raise_on_failure=raise_on_failure,
    )


def _gate_gold(settings: Settings, emitter: LineageEmitter, raise_on_failure: bool) -> GateResult:
    """Gate all four Gold tables, reporting every failure rather than the first.

    Each sub-gate runs with `raise_on_failure=False` so a failure in the first
    table does not short-circuit the rest. An operator looking at a broken
    Gold layer needs to see everything that is wrong at once, not to fix one
    table, re-run, and discover the next.
    """
    specs = [
        ("gate_gold_department_summary", settings.paths.gold_department_summary,
         suites.gold_department_suite, "gold_department_summary"),
        ("gate_gold_doc_type_summary", settings.paths.gold_doc_type_summary,
         suites.gold_doc_type_suite, "gold_doc_type_summary"),
        ("gate_gold_corpus_kpis", settings.paths.gold_corpus_kpis,
         suites.gold_corpus_kpis_suite, "gold_corpus_kpis"),
        ("gate_gold_ingestion_quality", settings.paths.gold_ingestion_quality,
         suites.gold_ingestion_quality_suite, "gold_ingestion_quality"),
    ]

    datasets = [delta_dataset(path, settings.paths.data_root) for _n, path, _f, _a in specs]

    # An enclosing stage, so the aggregate verdict still produces a FAIL event.
    # The sub-gates below run with raise_on_failure=False and therefore emit
    # COMPLETE individually; without this wrapper a failing Gold layer would
    # raise outside any stage context and emit no FAIL event at all.
    with emitter.stage(
        "quality.gate_gold",
        description="Great Expectations gates over all four Gold tables",
        inputs=datasets,
        outputs=datasets,
    ) as run:
        results = [
            run_gate(
                gate_name=gate_name,
                table_path=path,
                suite_factory=factory,
                asset_name=asset,
                settings=settings,
                emitter=emitter,
                raise_on_failure=False,
            )
            for gate_name, path, factory, asset in specs
        ]

        merged = GateResult(
            gate="gate_gold",
            table=", ".join(r.table for r in results),
            rows=sum(r.rows for r in results),
            success=all(r.success for r in results),
            outcomes=[o for r in results for o in r.outcomes],
        )

        for dataset, result in zip(datasets, results):
            run.set_quality(dataset["name"], [o.as_assertion() for o in result.outcomes])
        run.record(
            tables=len(results),
            expectations_passed=len(merged.passed),
            expectations_failed=len(merged.failed),
        )

        if not merged.success and raise_on_failure:
            detail = "; ".join(
                f"{o.expectation}({o.column or 'table'}) observed={o.observed!r}"
                for o in merged.failed
            )
            raise QualityGateFailed(
                f"gate_gold failed {len(merged.failed)}/{len(merged.outcomes)} expectations "
                f"across {len(results)} Gold tables: {detail}"
            )

    return merged


GATES: dict[str, Callable[[Settings, LineageEmitter, bool], GateResult]] = {
    "bronze": _gate_bronze,
    "silver": _gate_silver,
    "chunks": _gate_chunks,
    "gold": _gate_gold,
}


def run_named_gate(
    name: str,
    *,
    settings: Settings | None = None,
    emitter: LineageEmitter | None = None,
    raise_on_failure: bool = True,
) -> GateResult:
    if name not in GATES:
        raise KeyError(f"unknown gate {name!r}, expected one of {sorted(GATES)}")
    settings = settings or get_settings()
    emitter = emitter or LineageEmitter(settings)
    return GATES[name](settings, emitter, raise_on_failure)
