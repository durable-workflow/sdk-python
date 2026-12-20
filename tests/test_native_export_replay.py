"""Offline replay of an unmodified Native schema-2 history export (sdk-python#446)."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import Replayer, workflow
from durable_workflow.errors import WorkflowEntryArgumentsMismatchError
from durable_workflow.workflow import CompleteWorkflow

FIXTURES = Path(__file__).parent / "fixtures" / "history_bundles" / "native_export"


@workflow.defn(name="native-export.two-arguments")
class TwoArguments:
    def run(self, ctx: Any, name: str, times: int) -> Any:
        greeting = yield ctx.schedule_activity("native-export.greet", [name, times])
        return greeting


def _export() -> dict[str, Any]:
    raw = (FIXTURES / "two-arguments-completed.json").read_bytes()
    provenance = json.loads((FIXTURES / "provenance.json").read_text())["exports"]["two-arguments-completed"]
    assert hashlib.sha256(raw).hexdigest() == provenance["file_sha256"]
    export: dict[str, Any] = json.loads(raw)
    assert export["schema"] == "durable-workflow.v2.history-export"
    assert export["schema_version"] == provenance["schema_version"]
    assert len(export["history_events"]) == provenance["history_event_count"]
    return export


def test_native_export_keys_event_types_as_type() -> None:
    events = _export()["history_events"]

    assert [event["type"] for event in events][:2] == ["StartAccepted", "WorkflowStarted"]
    assert not any("event_type" in event for event in events)


def test_native_export_replays_two_arguments_without_start_input() -> None:
    outcome = Replayer(workflows=[TwoArguments]).replay(_export())

    assert len(outcome.commands) == 1
    complete = outcome.commands[0]
    assert isinstance(complete, CompleteWorkflow)
    assert complete.result == "hello, Ada x3"


def test_native_export_inferred_input_matches_explicit_input() -> None:
    inferred = Replayer(workflows=[TwoArguments]).replay(_export())
    explicit = Replayer(workflows=[TwoArguments]).replay(_export(), ["Ada", 3])

    assert inferred.commands == explicit.commands


CONTINUED = Path(__file__).parent / "fixtures" / "history_bundles" / "native_export_continued"


@workflow.defn(name="native-export.continued")
class Continued:
    def run(self, ctx: Any, name: str, generation: int = 0) -> Any:
        if generation == 0:
            return ctx.continue_as_new(name, 3)
        greeting = yield ctx.schedule_activity("native-export.greet", [name, generation])
        return greeting


def _continued_export() -> dict[str, Any]:
    raw = (CONTINUED / "continued-successor-completed.json").read_bytes()
    provenance = json.loads((CONTINUED / "provenance.json").read_text())
    recorded = provenance["exports"]["continued-successor-completed"]
    assert hashlib.sha256(raw).hexdigest() == recorded["file_sha256"]
    export: dict[str, Any] = json.loads(raw)
    assert len(export["history_events"]) == recorded["history_event_count"]
    return export


def test_a_continued_runs_export_replays_with_the_arguments_native_exports() -> None:
    """Native records a successor's arguments only in the export's payloads section."""
    export = _continued_export()
    started = export["history_events"][0]
    assert started["type"] == "WorkflowStarted" and "continued_from_run_id" in started["payload"]
    assert not {"input", "input_envelope", "arguments", "command"} & set(started["payload"])

    outcome = Replayer(workflows=[Continued]).replay(export)

    assert outcome.commands == [CompleteWorkflow("hello, Ada x3")]
    assert outcome.commands == Replayer(workflows=[Continued]).replay(export, ["Ada", 3]).commands


def test_an_export_without_available_arguments_keeps_the_history_input() -> None:
    export = _continued_export()
    export["payloads"] = {**export["payloads"], "arguments": {"available": False}}
    # Before 2.56.0 every successor export replayed this way: with no arguments.
    with pytest.raises(WorkflowEntryArgumentsMismatchError, match="argument_binding_failed"):
        Replayer(workflows=[Continued]).replay(export)
