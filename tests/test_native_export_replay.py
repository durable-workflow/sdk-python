"""Offline replay of an unmodified Native schema-2 history export (sdk-python#446)."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

from durable_workflow import Replayer, workflow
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
