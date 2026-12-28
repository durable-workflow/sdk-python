"""A query on a run whose workflow ended with an exception (sdk-python#643).

The histories were recorded live. The replay corpus checks the answers. These
tests check that a failure which history doesn't record is still refused.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import Replayer, workflow
from durable_workflow.errors import QueryFailed, WorkflowCancelled
from tests.ended_workflow import EndedWorkflow

FIXTURES = Path(__file__).parent / "fixtures" / "replay_regressions"


def ask(history: str, ending: str, *, last: int | None = None, message: str | None = None) -> Any:
    value = json.loads((FIXTURES / f"ended-{history}.json").read_text())
    events = value["history"][:last]
    if message is not None:
        events[-1]["payload"]["message"] = message
    return workflow.query_state(
        EndedWorkflow, events, [ending], "steps", workflow_id=value["workflow"]["workflow_id"],
        run_id=value["workflow"]["run_id"], payload_codec="avro",
    )


@pytest.mark.parametrize(("history", "ending", "answer"), [
    ("failed", "failed", ["started"]),
    ("cancelled", "cancelled", ["started", "cleaned up"]),
])
def test_a_run_whose_last_task_still_runs_answers(history: str, ending: str, answer: list[str]) -> None:
    """The workflow has ended, and history doesn't say so yet (sdk-python#688)."""
    assert ask(history, ending, last=-1) == answer


def test_a_failure_before_the_last_recorded_step_is_refused() -> None:
    """Changed code that raises where the open run went on."""
    with pytest.raises(QueryFailed, match="workflow replay failed before query: no stock"):
        ask("cancelled", "failed", last=-1)


def test_another_failure_than_the_recorded_one_is_refused() -> None:
    with pytest.raises(QueryFailed, match="workflow replay failed before query: no stock"):
        ask("failed", "failed", message="another error")


def test_a_failure_before_the_cancellation_is_refused() -> None:
    with pytest.raises(QueryFailed, match="workflow replay failed before query: no stock"):
        ask("cancelled", "failed")


@pytest.mark.parametrize("outcome", ["completed", "failed", "invented"])
def test_a_cleanup_outcome_that_the_sdk_does_not_know_breaks_no_query_and_no_replay(outcome: str) -> None:
    value = json.loads((FIXTURES / "ended-cleanup-failed.json").read_text())
    end = value["history"][-1]["payload"]
    end["closed_reason"] = f"cleanup_{outcome}"
    end["cancellation_cleanup"]["outcome"] = outcome
    identity = {name: value["workflow"][name] for name in ("workflow_id", "run_id")}
    assert workflow.query_state(
        EndedWorkflow, value["history"], ["cleanup-failed"], "steps", payload_codec="avro", **identity,
    ) == ["started", "cleaned up"]
    [command] = Replayer(workflows=[EndedWorkflow]).replay(
        value["history"], ["cleanup-failed"], workflow_type="tests.ended", payload_codec="avro", **identity,
    ).commands
    assert isinstance(command, workflow.FailWorkflow) and command.message == "the cleanup failed"


@pytest.mark.parametrize("outcome", ["not_delivered", "deadline_expired", "invented"])
def test_a_failure_before_the_last_step_of_a_run_that_the_server_closed_is_refused(outcome: str) -> None:
    value = json.loads((FIXTURES / "ended-cleanup-failed.json").read_text())
    value["history"][-1]["payload"]["cancellation_cleanup"]["outcome"] = outcome
    assert workflow.query_state(
        EndedWorkflow, value["history"], ["cleanup-failed"], "steps", payload_codec="avro",
    ) == ["started", "cleaned up"]
    later = {"event_type": "TimerScheduled", "payload": {"sequence": 90, "delay_seconds": 1}}
    value["history"].insert(-1, {**value["history"][-2], **later, "id": "later"})
    with pytest.raises(QueryFailed, match="workflow replay failed before query: the cleanup failed"):
        workflow.query_state(EndedWorkflow, value["history"], ["cleanup-failed"], "steps", payload_codec="avro")


@workflow.defn(name="uncaught")
class CancelledInAScope:
    @workflow.query("answer")
    def answer(self) -> str:
        return "here"

    def run(self, ctx: Any) -> Any:
        yield from ctx.cancellation_scope(lambda: self.wait(ctx))

    def wait(self, ctx: Any) -> Any:
        yield ctx.start_timer(600)


@pytest.mark.parametrize("outcome", ["completed", "failed", "not_delivered"])
def test_a_query_answers_after_a_scope_got_the_cancellation(outcome: str) -> None:
    history = json.loads((FIXTURES.parent / "cancelled-in-a-scope.json").read_text())["history"]
    history[-1]["payload"]["cancellation_cleanup"]["outcome"] = outcome
    identity = {"workflow_id": "cancelled-in-a-scope", "run_id": history[0]["payload"]["workflow_run_id"]}
    assert workflow.query_state(
        CancelledInAScope, history, [], "answer", payload_codec="avro", **identity) == "here"
    [command] = Replayer(workflows=[CancelledInAScope]).replay(history, [], **identity).commands
    assert isinstance(command, workflow.FailWorkflow)


@workflow.defn(name="late-activity")
class SlowCleanup:
    def __init__(self) -> None:
        self.steps: list[str] = []

    @workflow.query("steps")
    def read_steps(self) -> list[str]:
        return self.steps

    def run(self, ctx: Any) -> Any:
        self.steps.append("started")
        try:
            yield ctx.start_timer(600)
        except WorkflowCancelled:
            self.steps.append("cleaning up")
            with ctx.cancellation_shield():
                yield ctx.schedule_activity("ok", [8])
            self.steps.append("cleaned up")


@pytest.mark.parametrize("outcome", ["deadline_expired", "invented"])
def test_a_cleanup_whose_time_is_over_still_waits_for_its_activity(outcome: str) -> None:
    """The Server cancelled the activity when it closed the run. The workflow never saw that."""
    history = json.loads((FIXTURES.parent / "cleanup-time-over.json").read_text())["history"]
    history[-1]["payload"]["cancellation_cleanup"]["outcome"] = outcome
    assert workflow.query_state(SlowCleanup, history, [], "steps", payload_codec="avro") == ["started", "cleaning up"]
    assert Replayer(workflows=[SlowCleanup]).replay(history, []).commands == []


@workflow.defn(name="tests.replay.long-failure-query")
class LongFailureWorkflow:
    def __init__(self) -> None:
        self.reached = False

    @workflow.query("status")
    def status(self) -> str:
        return "reached" if self.reached else "not-reached"

    def run(self, ctx: Any, letter: str = "x") -> Any:
        self.reached = True
        raise ValueError(letter * 71_680)


def test_a_query_answers_when_a_run_failed_with_a_long_message() -> None:
    """sdk-python#746: a recorded message truncated to 62 KB still matches replay."""
    from durable_workflow._failure_reporting import bound_failure_request

    long_message = "x" * 71_680
    bounded = bound_failure_request(
        "/worker/workflow-tasks/t-1/complete",
        {"commands": [{"type": "fail_workflow", "message": long_message}]},
    )["commands"][0]["message"]
    assert len(bounded.encode("utf-8")) <= 62 * 1024
    assert bounded != long_message

    history = [
        {"id": "ev-1", "sequence": 1, "event_type": "WorkflowStarted", "payload": {}},
        {
            "id": "ev-2",
            "sequence": 2,
            "event_type": "WorkflowFailed",
            "payload": {"message": bounded, "failure_type": "ValueError"},
        },
    ]
    assert workflow.query_state(LongFailureWorkflow, history, ["x"], "status", payload_codec="avro") == "reached"
    with pytest.raises(QueryFailed, match="workflow replay failed before query"):
        workflow.query_state(LongFailureWorkflow, history, ["y"], "status", payload_codec="avro")


def test_a_failed_query_with_a_long_message_fits_the_server_budget() -> None:
    """sdk-python#746: /worker/query-tasks/{id}/fail must fit the Server's 32 KB failure object limit."""
    from durable_workflow._failure_reporting import bound_failure_request

    body = {
        "lease_owner": "worker-1",
        "query_task_attempt": 1,
        "failure": {
            "message": "x" * 71_680,
            "reason": "query_rejected",
            "type": "ValueError",
            "stack_trace": "Traceback (most recent call last):\n" + ("  frame\n" * 10_000),
        },
    }
    bounded = bound_failure_request("/worker/query-tasks/q-1/fail", body)
    encoded = json.dumps(bounded["failure"], separators=(",", ":")).encode("utf-8")
    assert len(encoded) <= 32 * 1024
    assert bounded["failure"]["reason"] == "query_rejected"
    assert bounded["failure"]["type"] == "ValueError"
    assert "\n[truncated {" in bounded["failure"]["message"]


@workflow.defn(name="tests.replay.scope-before-first-task")
class ScopeBeforeFirstTaskWorkflow:
    @workflow.query("status")
    def status(self) -> str:
        return "ok"

    def run(self, ctx: Any) -> Any:
        def body(_scope: Any) -> Any:
            yield ctx.start_timer(600)

        yield from ctx.cancellation_scope(body)


@pytest.mark.parametrize(("event_type", "payload"), [
    ("WorkflowTerminated", {"reason": "not needed"}),
    ("WorkflowCancelled", {"reason": "withdrawn", "cancellation_cleanup": {"outcome": "not_delivered"}}),
    ("WorkflowCancelled", {"reason": "withdrawn"}),
    ("WorkflowTimedOut", {"timeout_kind": "execution_timeout"}),
])
def test_a_query_and_offline_replay_succeed_when_closed_from_outside_before_first_scope(
    event_type: str, payload: dict[str, Any],
) -> None:
    """sdk-python#735: a run closed before its first task never got to open its scope."""
    history = [
        {"id": "ev-1", "sequence": 1, "event_type": "WorkflowStarted", "payload": {}},
        {"id": "ev-2", "sequence": 2, "event_type": event_type, "payload": payload},
    ]
    assert workflow.query_state(
        ScopeBeforeFirstTaskWorkflow, history, [], "status", run_id="run-1", payload_codec="avro",
    ) == "ok"
    outcome = Replayer(workflows=[ScopeBeforeFirstTaskWorkflow]).replay(
        history, [], workflow_type="tests.replay.scope-before-first-task", run_id="run-1", payload_codec="avro",
    )
    assert outcome.commands == []
    assert outcome.cancellation_scope_opening is None


@pytest.mark.parametrize(("event_type", "payload"), [
    ("WorkflowCompleted", {"output": None}),
    ("WorkflowFailed", {"message": "boom"}),
    ("WorkflowContinuedAsNew", {}),
    ("WorkflowCancelled", {"cancellation_cleanup": {"outcome": "completed"}}),
    ("WorkflowCancelled", {"cancellation_cleanup": {"outcome": "failed"}}),
    ("WorkflowTimedOut", {"timeout_cleanup": {"outcome": "completed"}}),
    ("WorkflowTimedOut", {"timeout_cleanup": {"outcome": "failed"}}),
])
def test_a_run_ended_by_workflow_code_without_opening_the_scope_is_still_refused(
    event_type: str, payload: dict[str, Any],
) -> None:
    """sdk-python#735: if workflow code itself closed the run without opening the scope, replay still refuses it."""
    history = [
        {"id": "ev-1", "sequence": 1, "event_type": "WorkflowStarted", "payload": {}},
        {"id": "ev-2", "sequence": 2, "event_type": event_type, "payload": payload},
    ]
    with pytest.raises(QueryFailed, match="cancellation_scope_opening_changed"):
        workflow.query_state(
            ScopeBeforeFirstTaskWorkflow, history, [], "status", run_id="run-1", payload_codec="avro",
        )
