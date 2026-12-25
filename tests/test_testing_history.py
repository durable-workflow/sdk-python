"""What ``WorkflowEnvironment`` writes, next to a run that Server 3.78.0 recorded of the same workflow."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import serializer
from durable_workflow._test_run import RunHistory
from durable_workflow.testing import WorkflowEnvironment
from tests.recorded_workflows import EveryStep, fail
from tests.test_recorded_runs import cold

RUN = json.loads((Path(__file__).parent / "fixtures" / "every-step-run.json").read_text(encoding="utf-8"))

#: Events that the environment leaves out. Replay answers the same without them.
EVENTS_LEFT_OUT = {
    "StartAccepted", "ActivityStarted", "ChildRunStarted", "MessageCursorAdvanced", "TimerCancelled",
    "WorkflowCompleted",
}
#: Fields that the environment leaves out. Replay answers the same without them.
FIELDS_LEFT_OUT = {
    "WorkflowStarted": {
        "command", "declared_entry_declaring_class", "declared_entry_method", "declared_entry_mode", "declared_queries",
        "declared_query_contracts", "declared_signal_contracts", "declared_signals", "declared_update_contracts",
        "declared_update_validators", "declared_updates", "workflow_class", "workflow_command_id",
        "workflow_definition_fingerprint", "workflow_definition_fingerprint_source", "workflow_type",
    },
    "SignalReceived": {"command", "signal_wait_id", "workflow_command_id", "workflow_instance_id", "workflow_run_id"},
    "SignalApplied": {"command", "workflow_command_id"},
    "ConditionWaitSatisfied": {"history_sequence"},
    **dict.fromkeys(("ActivityScheduled", "ActivityCompleted", "ActivityFailed"), {
        "activity_class", "activity_attempt", "worker_attempt_id", "workflow_task_id",
    }),
    **dict.fromkeys(("ChildWorkflowScheduled", "ChildRunCompleted", "ChildRunFailed"), {
        "child_call_id", "child_run_number", "child_status", "child_workflow_class", "child_workflow_instance_id",
        "closed_at", "closed_reason", "exception", "failure_category", "failure_id", "output", "retry_policy",
        "timeout_policy", "workflow_link_id",
    }),
}
#: What ``ActivityFailed.activity`` has on a Server and not in the environment.
ACTIVITY_LEFT_OUT = {
    "activity_type", "class", "created_at", "idempotency_key", "queue", "retry_policy", "schedule_to_close_deadline_at",
    "namespace_start_to_close_timeout_seconds", "started_at", "result",
}
#: Identities and times differ between any two runs.
OF_ONE_RUN = {
    "activity_attempt_id", "activity_execution_id", "attempt_id", "child_workflow_run_id", "closed_at",
    "condition_wait_id", "failure_id", "fire_at", "fired_at", "id", "operation_identity", "resolution_event_id",
    "resolved_at", "signal_id", "timer_id", "workflow_instance_id", "workflow_run_id",
}


def written(monkeypatch: pytest.MonkeyPatch) -> tuple[Any, list[dict[str, Any]]]:
    """The result in the environment, and all events that replay read there."""
    runs: list[RunHistory] = []
    create = RunHistory.__init__

    def note(self: RunHistory, *args: Any) -> None:
        runs.append(self)
        create(self, *args)

    monkeypatch.setattr(RunHistory, "__init__", note)
    env = WorkflowEnvironment()
    env.register_activity("recorded.work", lambda seconds, value: value)
    env.register_activity("recorded.fail", fail)

    def answer(seconds: int, value: Any) -> Any:
        if value == "refuse":
            raise ValueError("refused")
        return value

    env.register_child_workflow("recorded.answer", answer)
    env.signal("add", ["item"], after=5)
    result = env.execute_workflow(EveryStep)
    return result, runs[0].replayed


def by_step(history: list[dict[str, Any]]) -> dict[tuple[str, Any], dict[str, Any]]:
    steps = {}
    for event in history:
        payload = event["payload"]
        key = event["event_type"], payload.get("sequence", payload.get("selection_group_id"))
        assert key not in steps
        steps[key] = payload
    return steps


def without_what_is_left_out(kind: str, payload: dict[str, Any]) -> dict[str, Any]:
    left_out = {"task", *FIELDS_LEFT_OUT.get(kind, ())}
    kept = {name: value for name, value in payload.items() if name not in left_out}
    if isinstance(kept.get("activity"), dict):
        left_out = {*ACTIVITY_LEFT_OUT, *(["exception"] if payload.get("local_activity") else [])}
        kept["activity"] = {name: value for name, value in kept["activity"].items() if name not in left_out}
    return kept


def comparable(value: Any) -> Any:
    """The names of all fields that aren't null, with the values that two runs have in common."""
    if isinstance(value, dict):
        if set(value) == {"codec", "blob"}:
            return serializer.decode_envelope(value)
        return {name: "…" if name in OF_ONE_RUN and entry else comparable(entry)
                for name, entry in value.items() if entry is not None}
    return [comparable(entry) for entry in value] if isinstance(value, list) else value


def test_the_environment_writes_what_a_server_records(monkeypatch: pytest.MonkeyPatch) -> None:
    result, history = written(monkeypatch)
    assert result == serializer.decode_envelope(RUN["history"][-1]["payload"]["output"])
    server = by_step([event for event in RUN["history"] if event["event_type"] not in EVENTS_LEFT_OUT])
    environment = by_step(history)
    assert set(environment) == set(server)
    for step, payload in server.items():
        assert comparable(environment[step]) == comparable(without_what_is_left_out(step[0], payload)), step


def asked_for(history: list[dict[str, Any]], started_at: str) -> list[dict[str, Any]]:
    """The commands of a cold replay. The function that a condition waits for is a new one each time."""
    commands = cold({**RUN, "history": history}, len(history), started_at).commands
    return [{name: value for name, value in vars(command).items() if name != "predicate"} for command in commands]


def test_replay_never_reads_what_the_environment_leaves_out() -> None:
    for task in RUN["tasks"]:
        events = RUN["history"][:task["events"]]
        kept = [
            {**event, "payload": without_what_is_left_out(event["event_type"], event["payload"])}
            for event in events if event["event_type"] not in EVENTS_LEFT_OUT
        ]
        assert asked_for(kept, task["started_at"]) == asked_for(events, task["started_at"]), task["events"]
