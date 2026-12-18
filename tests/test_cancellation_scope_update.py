"""Update handlers that cancel a cancellation scope (sdk-python#548).

The histories are the live Native 3.65.0 exports in the replay corpus.
"""

from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import CancellationScopeNotSupported, serializer, workflow
from durable_workflow._cancellation_scope import CAPABILITY_V1, update_scope_requests, waited_scope
from durable_workflow.client import Client
from durable_workflow.errors import NonDeterministicReplayError, QueryFailed
from durable_workflow.worker import Worker, _query_history_events
from durable_workflow.workflow import CompleteUpdate, FailUpdate, RequestScopeCancellation
from tests.integration.test_cancellation_scope_update import ScopeUpdateWorkflow

FIXTURES = Path(__file__).parent / "fixtures" / "replay_regressions"


def fixture(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / f"cancellation-scope-update-native-{name}.json").read_text(encoding="utf-8"))


CANCEL = fixture("cancel")
FAILED = fixture("failed")
RUN_ID: str = CANCEL["workflow"]["run_id"]
WORKFLOW_ID: str = CANCEL["workflow"]["workflow_id"]
SCOPE_ID: str = CANCEL["expected"]["command_sequence"][0]["result"]["scope_id"]


def kinds(history: list[dict[str, Any]]) -> list[str]:
    return [event["event_type"] for event in history]


def through(history: list[dict[str, Any]], kind: str, occurrence: int = 1) -> list[dict[str, Any]]:
    """The history up to and including the ``occurrence``-th event of ``kind``."""
    seen = 0
    for index, event in enumerate(history):
        if event["event_type"] == kind:
            seen += 1
            if seen == occurrence:
                return deepcopy(history[:index + 1])
    raise AssertionError(f"no {kind} #{occurrence}")


def claim() -> list[dict[str, Any]]:
    """What the stop update's claim held: the scope waits on its timer."""
    return through(CANCEL["history"], "UpdateAccepted")


def accepted(history: list[dict[str, Any]], update_id: str, name: str, args: list[Any]) -> list[dict[str, Any]]:
    """Append another accepted update, shaped like the recorded one."""
    template = next(event for event in CANCEL["history"] if event["event_type"] == "UpdateAccepted")
    event = deepcopy(template)
    last = history[-1]["sequence"]
    event.update({"id": f"{template['id']}-{update_id}", "sequence": last + 1})
    event["payload"].update({
        "update_id": update_id, "update_name": name,
        "arguments": {"codec": "avro", "blob": serializer.encode(args, codec="avro")},
    })
    return [*history, event]


def apply(
    cls: type, history: list[dict[str, Any]], update_id: str, *, capability: Any = CAPABILITY_V1,
    recorded: dict[str, Any] = CANCEL,
) -> CompleteUpdate | FailUpdate:
    return workflow.apply_update(
        cls, history, [], update_id, workflow_id=recorded["workflow"]["workflow_id"],
        run_id=recorded["workflow"]["run_id"], payload_codec="avro", cancellation_scope_capability=capability,
    )


def update_id_of(history: list[dict[str, Any]], occurrence: int = 1) -> str:
    return str(through(history, "UpdateAccepted", occurrence)[-1]["payload"]["update_id"])


@workflow.defn(name="tests.python-scope-update-probe")
class ProbeWorkflow(ScopeUpdateWorkflow):
    """The live workflow, with updates and a query that misuse the scope API."""

    @workflow.update("probe")
    def probe(self, mode: str) -> Any:
        assert self.ctx is not None
        scope_id = self.ctx.cancellation_scope_id()
        if mode == "unknown":
            self.ctx.request_scope_cancellation("not-a-scope-of-this-run")
        elif mode == "bad_timeout":
            self.ctx.request_scope_cancellation(str(scope_id), cleanup_timeout_seconds=0)
        elif mode == "twice":
            self.ctx.request_scope_cancellation(str(scope_id), "first")
            self.ctx.request_scope_cancellation(str(scope_id))
        return scope_id

    @workflow.query("cancel_from_query")
    def cancel_from_query(self) -> None:
        assert self.ctx is not None
        self.ctx.request_scope_cancellation(str(self.ctx.cancellation_scope_id()))


@workflow.defn(name="tests.python-scope-update-silent")
class SilentWorkflow(ScopeUpdateWorkflow):
    """The live workflow, but its stop update no longer cancels the scope."""

    @workflow.update("stop")
    def stop(self, reason: str) -> str | None:
        assert self.ctx is not None
        return self.ctx.cancellation_scope_id()


@workflow.defn(name="tests.python-scope-update-root")
class RootWorkflow:
    """No scope: run code waits at root and must not use the handler API."""

    def __init__(self) -> None:
        self.ctx: workflow.WorkflowContext | None = None

    @workflow.update("stop")
    def stop(self, scope_id: str) -> None:
        assert self.ctx is not None
        self.ctx.request_scope_cancellation(scope_id)

    def run(self, ctx: workflow.WorkflowContext, misuse: str = ""):  # type: ignore[no-untyped-def]
        self.ctx = ctx
        if misuse == "read":
            ctx.cancellation_scope_id()
        if misuse == "request":
            ctx.request_scope_cancellation("scope")
        yield ctx.start_timer(3600)
        return "done"


def test_an_update_requests_the_scope_the_run_waits_in_with_its_completion() -> None:
    history = claim()
    outcome = apply(ScopeUpdateWorkflow, history, update_id_of(history))
    assert isinstance(outcome, CompleteUpdate)
    assert outcome.result == SCOPE_ID
    assert outcome.scope_requests == (RequestScopeCancellation(SCOPE_ID, "the customer cancelled", 30),)
    wire = workflow.commands_to_server_commands([*outcome.scope_requests, outcome], "queue", size_warning=None)
    assert [command["type"] for command in wire] == ["request_scope_cancellation", "complete_update"]
    assert wire[0] == {
        "type": "request_scope_cancellation", "scope_id": SCOPE_ID, "reason": "the customer cancelled",
        "cleanup_timeout_seconds": 30,
    }


def test_a_failed_update_commits_no_request() -> None:
    history = through(FAILED["history"], "UpdateAccepted")
    outcome = apply(ScopeUpdateWorkflow, history, update_id_of(history), recorded=FAILED)
    assert isinstance(outcome, FailUpdate)
    assert "the update failed after its request" in outcome.message
    assert not hasattr(outcome, "scope_requests")


@pytest.mark.parametrize("mode,error", [
    ("unknown", "ValueError"),
    ("bad_timeout", "ValueError"),
])
def test_a_refused_request_fails_the_update(mode: str, error: str) -> None:
    history = accepted(claim()[:-1], "probe-update", "probe", [mode])
    outcome = apply(ProbeWorkflow, history, "probe-update")
    assert isinstance(outcome, FailUpdate)
    assert outcome.exception_type == error


def test_requests_keep_their_order() -> None:
    history = accepted(claim()[:-1], "probe-update", "probe", ["twice"])
    outcome = apply(ProbeWorkflow, history, "probe-update")
    assert isinstance(outcome, CompleteUpdate)
    assert outcome.scope_requests == (
        RequestScopeCancellation(SCOPE_ID, "first"), RequestScopeCancellation(SCOPE_ID),
    )


def test_without_advertised_scopes_the_request_fails_the_update() -> None:
    history = [
        {"event_type": "WorkflowStarted", "payload": {}},
        {"event_type": "TimerScheduled", "payload": {"sequence": 1, "delay_seconds": 3600}},
        {"event_type": "UpdateAccepted", "payload": {
            "update_id": "update-one", "update_name": "stop",
            "arguments": {"codec": "avro", "blob": serializer.encode(["scope"], codec="avro")},
        }},
    ]
    outcome = apply(RootWorkflow, history, "update-one", capability=None)
    assert isinstance(outcome, FailUpdate)
    assert outcome.exception_type == CancellationScopeNotSupported.__name__
    assert "cancellation_scope_execution_not_supported" in outcome.message


@pytest.mark.parametrize("misuse", ["read", "request"])
def test_run_code_cannot_use_the_handler_api(misuse: str) -> None:
    outcome = workflow.replay(RootWorkflow, [{"event_type": "WorkflowStarted", "payload": {}}], [misuse])
    assert isinstance(outcome.commands[0], workflow.FailWorkflow)
    assert outcome.commands[0].exception_type == "RuntimeError"


def test_a_query_reads_the_waited_scope_and_stays_read_only() -> None:
    history = claim()
    query = workflow._prepare_query_state(
        ScopeUpdateWorkflow, history, [], "waiting_scope", workflow_id=WORKFLOW_ID, run_id=RUN_ID,
        payload_codec="avro", cancellation_scope_capability=CAPABILITY_V1,
    )
    assert query() == SCOPE_ID
    refused = workflow._prepare_query_state(
        ProbeWorkflow, history, [], "cancel_from_query", workflow_id=WORKFLOW_ID, run_id=RUN_ID,
        payload_codec="avro", cancellation_scope_capability=CAPABILITY_V1,
    )
    with pytest.raises(QueryFailed, match="query handlers are read-only"):
        refused()


def test_the_waited_scope_follows_the_latest_open_operation() -> None:
    history = CANCEL["history"]
    assert waited_scope(claim(), RUN_ID) == SCOPE_ID
    # The cancelled timer closed the scope's only member.
    assert waited_scope(through(history, "CancellationScopeDelivered"), RUN_ID) is None
    # The activity after the scope runs in root.
    assert waited_scope(through(history, "ActivityScheduled"), RUN_ID) is None
    assert waited_scope(history[:2], RUN_ID) is None


def test_requests_are_classified_by_the_update_task_that_recorded_them() -> None:
    history = deepcopy(CANCEL["history"])
    request = next(event for event in history if event["event_type"] == "ScopeCancellationRequested")
    assert update_scope_requests(history) == {3: (update_id_of(history), SCOPE_ID)}
    request["workflow_task_id"] = None
    assert update_scope_requests(history) == {}
    # A request in a task that applied no update is the workflow's own.
    request["workflow_task_id"] = history[2]["workflow_task_id"]
    assert update_scope_requests(history) == {}


def replay(
    cls: type, history: list[dict[str, Any]], recorded: dict[str, Any] = CANCEL,
) -> workflow.ReplayOutcome:
    return workflow.replay(
        cls, history, [], workflow_id=recorded["workflow"]["workflow_id"], run_id=recorded["workflow"]["run_id"],
        payload_codec="avro",
        allow_cancellation_scope_authoring=True, allow_cancellation_scope_delivery=True,
        cancellation_scope_capability=CAPABILITY_V1,
    )


def test_replay_skips_the_update_request_and_continues_after_the_scope() -> None:
    outcome = replay(ScopeUpdateWorkflow, deepcopy(CANCEL["history"]))
    assert [type(command).__name__ for command in outcome.commands] == ["CompleteWorkflow"]
    assert outcome.commands[0].result == CANCEL["expected"]["command_sequence"][0]["result"]
    # Before the activity is scheduled, replay authors it at sequence 4,
    # past the update's request at 3.
    outcome = replay(ScopeUpdateWorkflow, through(CANCEL["history"], "CancellationScopeDelivered"))
    assert [type(command).__name__ for command in outcome.commands] == ["ScheduleActivity"]


def test_replay_fails_when_history_does_not_tie_the_request_to_the_update() -> None:
    history = deepcopy(CANCEL["history"])
    next(event for event in history if event["event_type"] == "ScopeCancellationRequested")["workflow_task_id"] = None
    with pytest.raises(NonDeterministicReplayError):
        replay(ScopeUpdateWorkflow, history)


def test_replay_fails_when_the_update_no_longer_makes_its_recorded_request() -> None:
    with pytest.raises(NonDeterministicReplayError, match="different scope cancellations"):
        replay(SilentWorkflow, deepcopy(CANCEL["history"]))


def test_a_later_update_claim_replays_the_recorded_request() -> None:
    # The first update's request is recorded but not yet delivered.
    history = accepted(through(CANCEL["history"], "UpdateCompleted"), "update-two", "stop", ["again"])
    outcome = apply(ScopeUpdateWorkflow, history, "update-two")
    assert isinstance(outcome, CompleteUpdate)
    assert outcome.result == SCOPE_ID
    assert outcome.scope_requests == (RequestScopeCancellation(SCOPE_ID, "again", 30),)


def test_a_failed_update_replays_and_the_scope_keeps_running() -> None:
    history = through(FAILED["history"], "UpdateCompleted")
    assert "ScopeCancellationRequested" not in kinds(history)
    assert replay(ScopeUpdateWorkflow, history, FAILED).commands == []


def scope_worker() -> tuple[Worker, AsyncMock]:
    client = AsyncMock(spec=Client)
    client.complete_workflow_task = AsyncMock(return_value={"outcome": "completed"})
    client.fail_workflow_task = AsyncMock(return_value={"outcome": "failed"})
    worker = Worker(client, task_queue="queue", workflows=[ScopeUpdateWorkflow], activities=[])
    worker._allow_cancellation_scope_authoring = True
    worker._allow_cancellation_scope_delivery = True
    worker._cancellation_scope_capability = CAPABILITY_V1
    return worker, client


def update_task(
    history: list[dict[str, Any]], update_id: str, recorded: dict[str, Any] = CANCEL,
) -> dict[str, Any]:
    return {
        "task_id": "update-task", "workflow_type": ScopeUpdateWorkflow.__workflow_name__,  # type: ignore[attr-defined]
        "workflow_id": recorded["workflow"]["workflow_id"], "run_id": recorded["workflow"]["run_id"],
        "workflow_task_attempt": 1, "workflow_update_id": update_id, "workflow_wait_kind": "update",
        "history_events": history,
        "arguments": serializer.encode([], codec="avro"), "payload_codec": "avro",
    }


async def test_the_worker_sends_the_request_ahead_of_complete_update() -> None:
    worker, client = scope_worker()
    history = claim()
    await worker._run_workflow_task(update_task(history, update_id_of(history)))
    client.fail_workflow_task.assert_not_called()
    commands = client.complete_workflow_task.call_args.kwargs["commands"]
    assert [command["type"] for command in commands] == ["request_scope_cancellation", "complete_update"]
    assert commands[0]["scope_id"] == SCOPE_ID


async def test_the_worker_sends_only_fail_update_for_a_failed_update() -> None:
    worker, client = scope_worker()
    history = through(FAILED["history"], "UpdateAccepted")
    await worker._run_workflow_task(update_task(history, update_id_of(history), FAILED))
    commands = client.complete_workflow_task.call_args.kwargs["commands"]
    assert [command["type"] for command in commands] == ["fail_update"]


def test_query_task_history_takes_the_worker_namespace_for_scope_replay() -> None:
    # Native's query and update-validation task history carries no namespace.
    bare = [{key: value for key, value in event.items() if key != "namespace"} for event in claim()]
    filled = _query_history_events(bare, None, default_codec="avro", namespace="default")
    assert [event["namespace"] for event in filled] == ["default"] * len(bare)
    assert [{key: value for key, value in event.items() if key != "namespace"} for event in filled] == bare
    # A history without scopes is left as it was.
    unscoped = [event for event in bare if event["event_type"] != "CancellationScopeOpened"]
    assert _query_history_events(unscoped, None, default_codec="avro", namespace="default") == unscoped
