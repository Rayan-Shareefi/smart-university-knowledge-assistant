"""Read the emitted OpenLineage events back and render them.

The events file is the evidence that lineage was actually emitted, but a raw
JSONL log is not something a reviewer can read. This module replays it into
two artefacts: a run summary table showing every stage with its terminal state
and duration, and a Mermaid dataset-level graph showing how data flowed.

Nothing here writes lineage; it only consumes it. That separation matters,
because it means the report is derived purely from what a Marquez server would
also have received.
"""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from .config import Settings, get_settings


@dataclass
class StageRunSummary:
    job_name: str
    run_id: str
    states: list[str] = field(default_factory=list)
    started_at: str | None = None
    ended_at: str | None = None
    inputs: list[str] = field(default_factory=list)
    outputs: list[str] = field(default_factory=list)
    error: str | None = None
    quality_assertions: list[dict[str, Any]] = field(default_factory=list)

    @property
    def terminal_state(self) -> str:
        for state in ("FAIL", "ABORT", "COMPLETE"):
            if state in self.states:
                return state
        return "RUNNING"

    @property
    def duration_seconds(self) -> float | None:
        if not (self.started_at and self.ended_at):
            return None
        try:
            start = datetime.fromisoformat(self.started_at.replace("Z", "+00:00"))
            end = datetime.fromisoformat(self.ended_at.replace("Z", "+00:00"))
            return round((end - start).total_seconds(), 2)
        except ValueError:
            return None

    @property
    def assertions_passed(self) -> int:
        return sum(1 for a in self.quality_assertions if a.get("success"))

    @property
    def assertions_failed(self) -> int:
        return sum(1 for a in self.quality_assertions if not a.get("success"))


def load_events(events_file: Path) -> list[dict[str, Any]]:
    if not events_file.exists():
        return []
    events: list[dict[str, Any]] = []
    for line in events_file.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            events.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return events


def summarise(events: list[dict[str, Any]]) -> list[StageRunSummary]:
    runs: dict[str, StageRunSummary] = {}

    for event in events:
        run_id = event.get("run", {}).get("runId", "")
        job_name = event.get("job", {}).get("name", "unknown")
        state = event.get("eventType", "")
        key = f"{job_name}::{run_id}"

        summary = runs.setdefault(key, StageRunSummary(job_name=job_name, run_id=run_id))
        summary.states.append(state)

        if state == "START":
            summary.started_at = event.get("eventTime")
        elif state in ("COMPLETE", "FAIL", "ABORT"):
            summary.ended_at = event.get("eventTime")

        for ds in event.get("inputs") or []:
            name = ds.get("name", "")
            if name and name not in summary.inputs:
                summary.inputs.append(name)

        for ds in event.get("outputs") or []:
            name = ds.get("name", "")
            if name and name not in summary.outputs:
                summary.outputs.append(name)
            facets = ds.get("facets") or {}
            dq = facets.get("dataQualityAssertions") or {}
            for assertion in dq.get("assertions") or []:
                summary.quality_assertions.append(assertion)

        error_facet = (event.get("run", {}).get("facets") or {}).get("errorMessage")
        if error_facet:
            summary.error = error_facet.get("message")

    return sorted(runs.values(), key=lambda s: s.started_at or "")


def render_text_report(summaries: list[StageRunSummary]) -> str:
    if not summaries:
        return "No OpenLineage events found. Run the pipeline first."

    lines = [
        "OpenLineage run report",
        "=" * 104,
        f"{'STAGE':<38} {'STATE':<9} {'SECS':>6}  {'IN':>3} {'OUT':>4}  {'CHECKS':<12} EVENTS",
        "-" * 104,
    ]
    for s in summaries:
        checks = (
            f"{s.assertions_passed} ok/{s.assertions_failed} bad"
            if s.quality_assertions else "-"
        )
        duration = f"{s.duration_seconds:.2f}" if s.duration_seconds is not None else "-"
        lines.append(
            f"{s.job_name:<38} {s.terminal_state:<9} {duration:>6}  "
            f"{len(s.inputs):>3} {len(s.outputs):>4}  {checks:<12} {'->'.join(s.states)}"
        )
        if s.error:
            lines.append(f"    error: {s.error[:96]}")

    states = [s.terminal_state for s in summaries]
    lines.append("-" * 104)
    lines.append(
        f"{len(summaries)} stage runs: "
        f"{states.count('COMPLETE')} COMPLETE, {states.count('FAIL')} FAIL, {states.count('RUNNING')} unfinished"
    )
    return "\n".join(lines)


def render_mermaid(summaries: list[StageRunSummary]) -> str:
    """Dataset-level flow graph, renderable straight from the README."""
    node_ids: dict[str, str] = {}

    def node(name: str) -> str:
        if name not in node_ids:
            node_ids[name] = f"n{len(node_ids)}"
        return node_ids[name]

    edges: set[tuple[str, str, str]] = set()
    job_states: dict[str, str] = {}

    for s in summaries:
        job_states[s.job_name] = s.terminal_state
        for src in s.inputs:
            for dst in s.outputs:
                if src != dst:
                    edges.add((node(src), s.job_name, node(dst)))

    lines = ["graph LR"]
    for name, nid in node_ids.items():
        label = name.replace('"', "'")
        lines.append(f'  {nid}["{label}"]')
    for src, job, dst in sorted(edges):
        marker = "x" if job_states.get(job) == "FAIL" else ""
        lines.append(f"  {src} -->|{job}{marker}| {dst}")

    return "\n".join(lines)


def dataset_dependencies(summaries: list[StageRunSummary]) -> dict[str, list[str]]:
    deps: dict[str, set[str]] = defaultdict(set)
    for s in summaries:
        for dst in s.outputs:
            deps[dst].update(s.inputs)
    return {k: sorted(v) for k, v in sorted(deps.items())}


def build_report(settings: Settings | None = None) -> dict[str, Any]:
    settings = settings or get_settings()
    events = load_events(settings.lineage.events_file)
    summaries = summarise(events)

    settings.paths.evidence.mkdir(parents=True, exist_ok=True)
    text = render_text_report(summaries)
    mermaid = render_mermaid(summaries)

    (settings.paths.evidence / "lineage_report.txt").write_text(text + "\n", encoding="utf-8")
    (settings.paths.evidence / "lineage_graph.mmd").write_text(mermaid + "\n", encoding="utf-8")

    return {
        "events_file": str(settings.lineage.events_file),
        "events": len(events),
        "stage_runs": len(summaries),
        "completed": sum(1 for s in summaries if s.terminal_state == "COMPLETE"),
        "failed": sum(1 for s in summaries if s.terminal_state == "FAIL"),
        "text_report": text,
        "mermaid": mermaid,
        "dataset_dependencies": dataset_dependencies(summaries),
    }
