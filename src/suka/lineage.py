"""OpenLineage instrumentation.

Every pipeline stage runs inside `emitter.stage(...)`, which emits a real
OpenLineage run event at each transition:

    START      before the stage reads anything
    COMPLETE   after the stage has written its outputs
    FAIL       from the exception handler, carrying the error message facet

Events carry the datasets the stage read and wrote, a schema facet describing
the output columns, and - for stages guarded by Great Expectations - a
`dataQualityAssertions` facet holding the individual expectation results. That
is what makes the quality gate visible in the lineage graph rather than only in
the Airflow log.

Transport is configurable: `file` (default) appends newline-delimited JSON to
`data/lineage/events.jsonl`, `http` posts to a Marquez server at
`$OPENLINEAGE_URL`.
"""

from __future__ import annotations

import logging
import os
import traceback
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Sequence

from openlineage.client import OpenLineageClient
from openlineage.client.event_v2 import (
    InputDataset,
    Job,
    OutputDataset,
    Run,
    RunEvent,
    RunState,
)
from openlineage.client.facet_v2 import (
    data_quality_assertions_dataset,
    documentation_job,
    error_message_run,
    job_type_job,
    nominal_time_run,
    schema_dataset,
)
from openlineage.client.transport.file import FileConfig, FileTransport

from .config import Settings, get_settings

log = logging.getLogger(__name__)

PRODUCER = "https://github.com/SDAIAAcademy/suka-capstone"


def _now() -> datetime:
    return datetime.now(timezone.utc)


# --------------------------------------------------------------------------- datasets
def kafka_dataset(topic: str, bootstrap: str) -> dict[str, str]:
    """Identify a Kafka topic the OpenLineage way: namespace + name."""
    return {"namespace": f"kafka://{bootstrap.split(',')[0]}", "name": topic}


def delta_dataset(path: Path, data_root: Path) -> dict[str, str]:
    """Identify a Delta table by its path relative to the lakehouse root."""
    try:
        rel = path.resolve().relative_to(data_root.resolve()).as_posix()
    except ValueError:
        rel = path.as_posix()
    return {"namespace": f"file://{data_root.as_posix()}", "name": rel}


def chroma_dataset(collection: str, store_path: Path) -> dict[str, str]:
    return {"namespace": f"chroma://{store_path.as_posix()}", "name": collection}


# --------------------------------------------------------------------------- facets
def schema_facet(fields: Sequence[tuple[str, str]]) -> schema_dataset.SchemaDatasetFacet:
    """Build a schema facet from (column_name, type_name) pairs."""
    return schema_dataset.SchemaDatasetFacet(
        fields=[
            schema_dataset.SchemaDatasetFacetFields(name=name, type=type_name)
            for name, type_name in fields
        ]
    )


def quality_facet(
    assertions: Sequence[dict[str, Any]],
) -> data_quality_assertions_dataset.DataQualityAssertionsDatasetFacet:
    """Build a data-quality facet from Great Expectations results.

    Each entry needs `assertion` and `success`; `column` and the observed value
    are attached when the expectation was column-scoped.
    """
    return data_quality_assertions_dataset.DataQualityAssertionsDatasetFacet(
        assertions=[
            data_quality_assertions_dataset.Assertion(
                assertion=a["assertion"],
                success=bool(a["success"]),
                column=a.get("column"),
            )
            for a in assertions
        ]
    )


# --------------------------------------------------------------------------- stage run
@dataclass
class StageRun:
    """Handle passed to the body of a stage so it can enrich the COMPLETE event."""

    run_id: str
    job_name: str
    started_at: datetime
    _output_schemas: dict[str, schema_dataset.SchemaDatasetFacet] = field(default_factory=dict)
    _output_quality: dict[str, data_quality_assertions_dataset.DataQualityAssertionsDatasetFacet] = field(
        default_factory=dict
    )
    _metrics: dict[str, Any] = field(default_factory=dict)

    def set_schema(self, dataset_name: str, fields: Sequence[tuple[str, str]]) -> None:
        self._output_schemas[dataset_name] = schema_facet(fields)

    def set_quality(self, dataset_name: str, assertions: Sequence[dict[str, Any]]) -> None:
        self._output_quality[dataset_name] = quality_facet(assertions)

    def record(self, **metrics: Any) -> None:
        """Attach arbitrary counters to the run (row counts, rejection rates...)."""
        self._metrics.update(metrics)

    @property
    def metrics(self) -> dict[str, Any]:
        return dict(self._metrics)


class LineageEmitter:
    """Thin wrapper over `OpenLineageClient` scoped to one pipeline run."""

    def __init__(self, settings: Settings | None = None, *, pipeline_run_id: str | None = None):
        self.settings = settings or get_settings()
        self.namespace = self.settings.lineage.namespace
        # One id for the whole pipeline invocation, so every stage can be
        # correlated back to the DAG run that produced it.
        self.pipeline_run_id = (
            pipeline_run_id
            or os.environ.get("SUKA_PIPELINE_RUN_ID")
            or str(uuid.uuid4())
        )
        self._client = self._build_client()

    def _build_client(self) -> OpenLineageClient:
        cfg = self.settings.lineage
        if cfg.transport == "http" and cfg.url:
            # Configured via env so the HTTP transport picks up OPENLINEAGE_URL.
            os.environ.setdefault("OPENLINEAGE_URL", cfg.url)
            return OpenLineageClient.from_environment()

        cfg.events_file.parent.mkdir(parents=True, exist_ok=True)
        # `append=True` keeps one events.jsonl per environment rather than a
        # file per event, which is what the lineage report reads back.
        return OpenLineageClient(
            transport=FileTransport(
                FileConfig(log_file_path=str(cfg.events_file), append=True)
            )
        )

    # ---------------------------------------------------------------- emit
    def _emit(
        self,
        *,
        state: RunState,
        job_name: str,
        run_id: str,
        inputs: Sequence[dict[str, str]],
        outputs: Sequence[dict[str, str]],
        description: str,
        run_facets: dict[str, Any] | None = None,
        output_schemas: dict[str, Any] | None = None,
        output_quality: dict[str, Any] | None = None,
    ) -> None:
        input_datasets = [
            InputDataset(namespace=d["namespace"], name=d["name"]) for d in inputs
        ]

        output_datasets = []
        for d in outputs:
            facets: dict[str, Any] = {}
            if output_schemas and d["name"] in output_schemas:
                facets["schema"] = output_schemas[d["name"]]
            if output_quality and d["name"] in output_quality:
                facets["dataQualityAssertions"] = output_quality[d["name"]]
            output_datasets.append(
                OutputDataset(namespace=d["namespace"], name=d["name"], facets=facets or None)
            )

        job = Job(
            namespace=self.namespace,
            name=job_name,
            facets={
                "documentation": documentation_job.DocumentationJobFacet(description=description),
                "jobType": job_type_job.JobTypeJobFacet(
                    processingType="BATCH", integration="PYTHON", jobType="TASK"
                ),
            },
        )

        run = Run(runId=run_id, facets=run_facets or {})

        event = RunEvent(
            eventType=state,
            eventTime=_now().isoformat(),
            run=run,
            job=job,
            inputs=input_datasets,
            outputs=output_datasets,
            producer=PRODUCER,
        )
        try:
            self._client.emit(event)
        except Exception as exc:  # lineage must never take the pipeline down
            log.warning("OpenLineage emit failed for %s/%s: %s", job_name, state, exc)

    # ---------------------------------------------------------------- context manager
    @contextmanager
    def stage(
        self,
        job_name: str,
        *,
        description: str = "",
        inputs: Sequence[dict[str, str]] = (),
        outputs: Sequence[dict[str, str]] = (),
    ) -> Iterator[StageRun]:
        """Run a pipeline stage, emitting START then COMPLETE (or FAIL)."""
        run_id = str(uuid.uuid4())
        started = _now()
        handle = StageRun(run_id=run_id, job_name=job_name, started_at=started)

        base_facets = {
            "nominalTime": nominal_time_run.NominalTimeRunFacet(
                nominalStartTime=started.isoformat()
            ),
        }

        self._emit(
            state=RunState.START,
            job_name=job_name,
            run_id=run_id,
            inputs=inputs,
            outputs=outputs,
            description=description,
            run_facets=base_facets,
        )
        log.info("lineage START  job=%s run=%s", job_name, run_id)

        try:
            yield handle
        except BaseException as exc:
            self._emit(
                state=RunState.FAIL,
                job_name=job_name,
                run_id=run_id,
                inputs=inputs,
                outputs=outputs,
                description=description,
                run_facets={
                    **base_facets,
                    "errorMessage": error_message_run.ErrorMessageRunFacet(
                        message=f"{type(exc).__name__}: {exc}",
                        programmingLanguage="PYTHON",
                        stackTrace=traceback.format_exc(limit=20),
                    ),
                },
                # Whatever the stage managed to record before it failed goes on
                # the FAIL event too. A quality gate calls set_quality() and
                # *then* raises, so omitting these here meant the one event a
                # reader actually needs - the failing one - carried no
                # expectation results at all.
                output_schemas=handle._output_schemas,
                output_quality=handle._output_quality,
            )
            log.error("lineage FAIL   job=%s run=%s error=%s", job_name, run_id, exc)
            raise
        else:
            self._emit(
                state=RunState.COMPLETE,
                job_name=job_name,
                run_id=run_id,
                inputs=inputs,
                outputs=outputs,
                description=description,
                run_facets=base_facets,
                output_schemas=handle._output_schemas,
                output_quality=handle._output_quality,
            )
            log.info(
                "lineage COMPLETE job=%s run=%s metrics=%s",
                job_name,
                run_id,
                handle.metrics or "{}",
            )


def get_emitter(pipeline_run_id: str | None = None) -> LineageEmitter:
    return LineageEmitter(get_settings(), pipeline_run_id=pipeline_run_id)
