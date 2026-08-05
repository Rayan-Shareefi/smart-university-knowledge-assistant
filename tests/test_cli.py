"""The CLI is the interface Airflow and the run scripts both drive.

The `pipeline` command builds a separate argument Namespace for each stage. If
one of those Namespaces is missing an attribute the stage's handler reads, the
whole run dies with an AttributeError at that stage, and only at runtime. That
happened: `produce` reads `args.batch`, which exists only on the `produce`
subparser, and the pipeline was passing its own Namespace through.

These tests compare every stage's Namespace against the real subparser it
stands in for, so the mismatch is caught without executing anything.
"""

from __future__ import annotations

import argparse

import pytest

from suka.cli import build_parser, pipeline_steps

# Set by the top-level parser, not by any subcommand.
GLOBAL_ARGS = {"func", "command", "log_level", "log_file"}


def _argv_for(stage_name: str) -> list[str]:
    """Minimal command line that would invoke the stage directly."""
    command, _, argument = stage_name.partition(":")
    return [command, argument] if argument else [command]


def test_every_subcommand_is_reachable():
    parser = build_parser()
    for stage_name, _func, _step in pipeline_steps(argparse.Namespace(json=False)):
        args = parser.parse_args(_argv_for(stage_name))
        assert callable(args.func), f"{stage_name} has no handler"


def test_pipeline_stage_arguments_match_their_subparsers():
    """Each stage must receive everything its own subparser would have set."""
    parser = build_parser()
    steps = pipeline_steps(argparse.Namespace(json=False))
    assert steps, "the pipeline has no stages"

    for stage_name, _func, step in steps:
        real = vars(parser.parse_args(_argv_for(stage_name)))
        expected = set(real) - GLOBAL_ARGS
        provided = set(vars(step))
        missing = expected - provided
        assert not missing, (
            f"pipeline stage '{stage_name}' is missing {sorted(missing)}; "
            f"its handler would raise AttributeError at runtime"
        )


def test_pipeline_stage_handlers_match_the_subparser_handlers():
    """The pipeline must call the same function the subcommand would."""
    parser = build_parser()
    for stage_name, func, _step in pipeline_steps(argparse.Namespace(json=False)):
        expected = parser.parse_args(_argv_for(stage_name)).func
        assert func is expected, (
            f"pipeline stage '{stage_name}' calls {func.__name__}, "
            f"but the '{stage_name}' subcommand calls {expected.__name__}"
        )


def test_pipeline_runs_the_stages_in_dependency_order():
    order = [name for name, _f, _s in pipeline_steps(argparse.Namespace(json=False))]

    def position(name: str) -> int:
        return order.index(name)

    # Documents must exist before they can be published, be published before
    # they can be consumed, and pass their gate before the next layer is built.
    assert position("build-corpus") < position("produce") < position("consume")
    assert position("consume") < position("gate:bronze") < position("silver")
    assert position("silver") < position("gate:silver") < position("chunk")
    assert position("chunk") < position("gate:chunks") < position("gold")
    assert position("gold") < position("gate:gold") < position("index")
    assert position("index") < position("evaluate")
    assert position("evaluate") < position("lineage-report")


def test_gate_subcommand_rejects_an_unknown_layer():
    parser = build_parser()
    with pytest.raises(SystemExit):
        parser.parse_args(["gate", "platinum"])


def test_ask_requires_a_question():
    parser = build_parser()
    with pytest.raises(SystemExit):
        parser.parse_args(["ask"])


def test_ask_defaults_to_quiet_but_explain_restores_the_trace():
    """`ask` is the one command a person reads, so it must not be buried in logs."""
    parser = build_parser()

    plain = parser.parse_args(["ask", "how many credit hours?"])
    assert plain.log_level is None and plain.explain is False

    explained = parser.parse_args(["ask", "how many credit hours?", "--explain"])
    assert explained.explain is True
