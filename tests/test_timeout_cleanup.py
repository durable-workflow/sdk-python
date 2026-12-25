"""Worker side of deadline-triggered timeout cleanup (server#1201).

A cooperative worker advertises ``timeout_cleanup`` version 1. Only the
delivered root timeout interruption that escapes workflow code, uncaught or
re-raised, adds ``failure.interruption: "timeout_cleanup"`` to
``fail_workflow``. Every other failure stays an ordinary failure.
"""

from __future__ import annotations

from collections.abc import Callable
from copy import deepcopy
from typing import Any

import pytest

from durable_workflow import (
    CancellationContext,
    ScopedCancellationContext,
    WorkflowCancelled,
    WorkflowTimeoutCleanupRequested,
    serializer,
    workflow,
)
from durable_workflow._cooperative_cancellation import CancellationRequest
from durable_workflow._failure_reporting import bound_failure_request
from durable_workflow._timeout_cleanup import manifest_entry
from durable_workflow.workflow import CompleteWorkflow, FailWorkflow, WorkflowContext, replay
from tests.test_cooperative_cancellation import observation
from tests.test_cooperative_cancellation_worker import ClaimServer

MARKER = {"interruption": "timeout_cleanup"}


def context_snapshot(cause: str | None = "timeout", **overrides: Any) -> dict[str, Any]:
    snapshot: dict[str, Any] = {
        "schema": "durable-workflow.cancellation-context/v1",
        "request_id": "request-1",
        "root_request_id": "request-1",
        "root_workflow_instance_id": "workflow-1",
        "root_workflow_run_id": "run-1",
        "parent_request_id": None,
        "reason": "Workflow work deadline passed; timeout cleanup requested.",
        "requester": {"type": "system", "id": "timeout_cleanup"},
        "source": "system",
        "requested_at": "2026-09-30T12:00:00.000000Z",
        "cleanup_deadline_at": "2026-09-30T12:10:00.000000Z",
        "lineage": [{"request_id": "request-1", "workflow_instance_id": "workflow-1", "workflow_run_id": "run-1"}],
        **({} if cause is None else {"cause": cause}),
    }
    snapshot.update(overrides)
    return snapshot


def cleanup_started() -> dict[str, Any]:
    return {
        "event_type": "WorkflowTimeoutCleanupStarted",
        "workflow_command_id": "request-1",
        "recorded_at": "2026-09-30T12:00:00.000100Z",
        "payload": {
            "workflow_command_id": "request-1", "timeout_kind": "execution",
            "work_deadline_at": "2026-09-30T12:00:00.000000Z", "cleanup_deadline_at": "2026-09-30T12:10:00.000000Z",
            "hard_deadline_at": "2026-09-30T12:10:00.000000Z", "detected_at": "2026-09-30T12:00:00.000000Z",
        },
    }


def requested(cause: str | None = "timeout") -> dict[str, Any]:
    return {
        "event_type": "CooperativeCancellationRequested",
        "workflow_command_id": "request-1",
        "recorded_at": "2026-09-30T12:00:00.000120Z",
        "payload": {
            "workflow_command_id": "request-1", "workflow_instance_id": "workflow-1", "workflow_run_id": "run-1",
            "command_type": "request_cancellation",
            "reason": "Workflow work deadline passed; timeout cleanup requested.",
            "cleanup_deadline_at": "2026-09-30T12:10:00.000000Z", "cancellation": context_snapshot(cause),
        },
    }


def delivered(cause: str | None = "timeout", sequence: int = 1) -> dict[str, Any]:
    return {
        "event_type": "CooperativeCancellationDelivered",
        "workflow_command_id": "request-1",
        "payload": {
            "workflow_command_id": "request-1", "workflow_run_id": "run-1", "sequence": sequence,
            "call_kind": "timer", "cancellation": context_snapshot(cause),
        },
    }


def history(cause: str | None = "timeout", *, started: bool = True) -> list[dict[str, Any]]:
    """History as native records it: the cleanup event only for an engine timeout request."""
    events = [{"event_type": "TimerScheduled", "payload": {"sequence": 1, "delay_seconds": 30}}]
    if started:
        events.append(cleanup_started())
    return [*events, requested(cause), delivered(cause)]


def shielded_cleanup(sequence: int = 2) -> list[dict[str, Any]]:
    return [
        {"event_type": "TimerScheduled", "payload": {"sequence": sequence, "delay_seconds": 1}},
        {"event_type": "TimerFired", "payload": {"sequence": sequence}},
    ]


class CompensationFailed(Exception):
    pass


def _uncaught(ctx: WorkflowContext):  # type: ignore[no-untyped-def]
    yield ctx.start_timer(30)


def _rethrown_after_compensation(ctx: WorkflowContext):  # type: ignore[no-untyped-def]
    try:
        yield ctx.start_timer(30)
    except WorkflowCancelled:
        with ctx.cancellation_shield():
            yield ctx.start_timer(1)
        raise


def _rethrown_by_name(ctx: WorkflowContext):  # type: ignore[no-untyped-def]
    try:
        yield ctx.start_timer(30)
    except WorkflowTimeoutCleanupRequested as interrupted:
        raise interrupted


def _thrown_at_safe_point(ctx: WorkflowContext):  # type: ignore[no-untyped-def]
    try:
        yield ctx.start_timer(30)
    except WorkflowCancelled:
        with ctx.cancellation_shield():
            yield ctx.start_timer(1)
        ctx.throw_if_cancellation_requested()


def _compensation_failure(ctx: WorkflowContext):  # type: ignore[no-untyped-def]
    try:
        yield ctx.start_timer(30)
    except WorkflowCancelled:
        raise CompensationFailed("compensation failed") from None


def _wrapped(ctx: WorkflowContext):  # type: ignore[no-untyped-def]
    try:
        yield ctx.start_timer(30)
    except WorkflowCancelled as interrupted:
        raise CompensationFailed("wrapped") from interrupted


def _wrapped_in_the_same_type(ctx: WorkflowContext):  # type: ignore[no-untyped-def]
    try:
        yield ctx.start_timer(30)
    except WorkflowCancelled as interrupted:
        raise WorkflowTimeoutCleanupRequested(
            request_id=interrupted.request_id, context=interrupted.context,
        ) from interrupted


def _constructed(ctx: WorkflowContext):  # type: ignore[no-untyped-def]
    yield ctx.start_timer(30)
    raise WorkflowTimeoutCleanupRequested(
        request_id="request-1", context=CancellationContext.from_dict(context_snapshot()),
    )


def _returns(ctx: WorkflowContext):  # type: ignore[no-untyped-def]
    try:
        yield ctx.start_timer(30)
    except WorkflowTimeoutCleanupRequested:
        return "compensated"
    return "finished"


def _workflow(body: Callable[[WorkflowContext], Any], name: str) -> type:
    def run(self: Any, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        return (yield from body(ctx))

    return workflow.defn(name=name)(type(name.replace("-", "_"), (), {"run": run}))


def _single_failure(commands: list[Any]) -> FailWorkflow:
    assert len(commands) == 1 and isinstance(commands[0], FailWorkflow), commands
    return commands[0]


@pytest.mark.parametrize("body,events,exception_type", [
    (_uncaught, history(), "WorkflowTimeoutCleanupRequested"),
    (_rethrown_after_compensation, [*history(), *shielded_cleanup()], "WorkflowTimeoutCleanupRequested"),
    (_rethrown_by_name, history(), "WorkflowTimeoutCleanupRequested"),
    (_thrown_at_safe_point, [*history(), *shielded_cleanup()], "WorkflowTimeoutCleanupRequested"),
], ids=["uncaught", "rethrown-after-compensation", "rethrown-by-name", "safe-point"])
def test_the_escaped_delivered_timeout_interruption_is_marked(
    body: Callable[[WorkflowContext], Any], events: list[dict[str, Any]], exception_type: str,
) -> None:
    failure = _single_failure(replay(_workflow(body, "timeout-marked"), events, [], run_id="run-1").commands)

    assert failure.exception_type == exception_type
    assert failure.interruption == "timeout_cleanup"
    assert failure.to_server_command("queue")["failure"] == MARKER


@pytest.mark.parametrize("body,events,cause,exception_type", [
    (_compensation_failure, history(), "timeout", "CompensationFailed"),
    (_wrapped, history(), "timeout", "CompensationFailed"),
    (_wrapped_in_the_same_type, history(), "timeout", "WorkflowTimeoutCleanupRequested"),
    (_constructed, [
        {"event_type": "TimerScheduled", "payload": {"sequence": 1, "delay_seconds": 30}},
        {"event_type": "TimerFired", "payload": {"sequence": 1}},
    ], None, "WorkflowTimeoutCleanupRequested"),
], ids=["compensation-failure", "wrapped", "wrapped-in-the-same-type", "constructed"])
def test_other_failures_stay_ordinary_failures(
    body: Callable[[WorkflowContext], Any], events: list[dict[str, Any]], cause: str | None, exception_type: str,
) -> None:
    failure = _single_failure(replay(_workflow(body, "timeout-unmarked"), events, [], run_id="run-1").commands)

    assert failure.exception_type == exception_type
    assert failure.interruption is None
    assert "failure" not in failure.to_server_command("queue")


@pytest.mark.parametrize("body,events", [
    (_uncaught, history(None, started=False)),
    (_uncaught, history("cancellation", started=False)),
    (_rethrown_after_compensation, [*history(None, started=False), *shielded_cleanup()]),
], ids=["ordinary", "explicit-cause", "rethrown"])
def test_an_escaped_cancellation_has_its_own_marker(
    body: Callable[[WorkflowContext], Any], events: list[dict[str, Any]],
) -> None:
    failure = _single_failure(replay(_workflow(body, "cancel-marked"), events, [], run_id="run-1").commands)

    assert failure.exception_type == "WorkflowCancelled"
    assert failure.to_server_command("queue")["failure"] == {"interruption": "cancellation"}


def test_cleanup_that_returns_completes_and_replays_the_cleanup_event() -> None:
    outcome = replay(_workflow(_returns, "timeout-returns"), history(), [], run_id="run-1")

    assert outcome.commands == [CompleteWorkflow("compensated")]


def scoped(*requests: tuple[str, str, str]) -> ScopedCancellationContext:
    """A scope's context, with the request, run and scope of each step from the first cancelled run to this scope."""
    first, run, _ = requests[0]
    root = {"request_id": first, "workflow_instance_id": run, "workflow_run_id": run}
    return ScopedCancellationContext.from_dict({
        "schema": "durable-workflow.scoped-cancellation-context/v1",
        "root_context": context_snapshot(
            None, request_id=first, root_request_id=first, root_workflow_instance_id=run, root_workflow_run_id=run,
            lineage=[root],
        ),
        "lineage": [
            {"request_id": request, "workflow_instance_id": of, "workflow_run_id": of, "scope_id": scope,
             "cleanup_deadline_at": "2026-09-30T12:10:00.000000Z"}
            for request, of, scope in requests
        ],
    })


OF_THE_RUN = scoped(("request-1", "run-1", "root"), ("request-2", "run-1", "scope-1"))
OF_THE_PARENT = scoped(
    ("request-0", "run-0", "root"), ("request-1", "run-1", "root"), ("request-2", "run-1", "scope-1"),
)
OF_THE_WORKFLOW = scoped(("request-2", "run-1", "scope-1"))
OF_A_PARENTS_SCOPE = scoped(("request-0", "run-0", "scope-0"), ("request-2", "run-1", "scope-1"))


@pytest.mark.parametrize(("cause", "marker"), [
    ("timeout", "timeout_cleanup"), ("cancellation", "cancellation"), (None, "cancellation"),
])
@pytest.mark.parametrize(("context", "marked"), [
    (None, True), (OF_THE_RUN, True), (OF_THE_PARENT, True), (OF_THE_WORKFLOW, False), (OF_A_PARENTS_SCOPE, False),
], ids=["the run", "a scope", "a scope in a child", "a scope that the workflow cancelled", "another run's scope"])
def test_the_marker_needs_the_very_error_that_carries_the_request_of_the_run(
    context: ScopedCancellationContext | None, marked: bool, cause: str | None, marker: str,
) -> None:
    own = CancellationContext.from_dict(context_snapshot(cause))
    request = CancellationRequest("request-1", "2026-09-30T12:00:00Z", "2026-09-30T12:10:00Z", context=own)
    ctx = WorkflowContext(run_id="run-1")
    error = (
        ctx._delivered_cancellation("cancelled", request_id="request-1", context=own)
        if context is None else ctx._delivered_scope_cancellation(context)
    )
    assert ctx._workflow_failure(error, request).interruption == (marker if marked else None)
    assert ctx._workflow_failure(error, None).interruption is None

    copy = type(error)(str(error), request_id=error.request_id, context=error.context)
    copy.__cause__ = error
    assert ctx._workflow_failure(copy, request).interruption is None


def test_the_request_of_another_run_has_no_marker() -> None:
    ctx = WorkflowContext(run_id="run-1")
    error = ctx._delivered_cancellation("cancelled", request_id="request-1", context=None)
    request = CancellationRequest("request-2", "2026-09-30T12:00:00Z", "2026-09-30T12:10:00Z")
    assert ctx._workflow_failure(error, request).interruption is None


@pytest.mark.parametrize("body", [_uncaught, _compensation_failure])
def test_a_query_answers_after_the_time_limit_also_if_the_cleanup_failed(
    body: Callable[[WorkflowContext], Any],
) -> None:
    class Ended:
        def run(self, ctx: WorkflowContext) -> Any:
            return (yield from body(ctx))

        @workflow.query("stage")
        def stage(self) -> str:
            return "cleaned up"

    outcome = "completed" if body is _uncaught else "failed"
    end = {"event_type": "WorkflowTimedOut", "payload": {"timeout_cleanup": {"outcome": outcome}}}
    ended = workflow.defn(name="ended")(Ended)
    assert workflow.query_state(ended, [*history(), end], [], "stage", run_id="run-1") == "cleaned up"


def test_failure_report_bounding_keeps_the_marker() -> None:
    command = FailWorkflow(
        "x" * (200 * 1024), exception_type="WorkflowTimeoutCleanupRequested",
        exception={"type": "WorkflowTimeoutCleanupRequested", "details": "y" * (200 * 1024)},
        interruption="timeout_cleanup",
    ).to_server_command("queue")
    body = {"lease_owner": "worker", "workflow_task_attempt": 1, "commands": [command]}

    bounded = bound_failure_request("/worker/workflow-tasks/task-1/complete", body)

    assert bounded["commands"][0]["failure"] == MARKER
    assert len(bounded["commands"][0]["message"].encode()) < len(command["message"].encode())


# Worker registration and delivery.


async def test_cooperative_registration_advertises_timeout_cleanup_version_one() -> None:
    server = ClaimServer()
    await server.worker()
    registration = server.client.register_worker.await_args.kwargs

    assert "timeout_cleanup" in registration["capabilities"]
    assert registration["capability_manifest"]["timeout_cleanup"] == {
        "supported": True, "minimum_protocol_version": "1.20", "version": 1,
    }
    assert registration["capability_manifest"]["timeout_cleanup"] == manifest_entry()


def _claimed(workflow_type: str, events: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    return {
        "task_id": "task-1", "workflow_id": "workflow-1", "run_id": "run-1",
        "workflow_type": workflow_type, "workflow_task_attempt": 4,
        "payload_codec": "avro", "arguments": serializer.envelope([], codec="avro"),
        "history_events": deepcopy(events or []),
        **({} if events is not None else {"cancellation_request": observation()}),
    }


def _engine_request(cause: str | None) -> list[dict[str, Any]]:
    """What a worker first loads: the request, plus the cleanup event for a timeout."""
    return [*([cleanup_started()] if cause == "timeout" else []), requested(cause)]


@pytest.mark.parametrize("body,cause,exception_type,failure", [
    (_uncaught, "timeout", "WorkflowTimeoutCleanupRequested", MARKER),
    (_rethrown_by_name, "timeout", "WorkflowTimeoutCleanupRequested", MARKER),
    (_compensation_failure, "timeout", "CompensationFailed", None),
    (_wrapped, "timeout", "CompensationFailed", None),
    (_uncaught, None, "WorkflowCancelled", {"interruption": "cancellation"}),
    (_uncaught, "cancellation", "WorkflowCancelled", {"interruption": "cancellation"}),
], ids=[
    "uncaught", "rethrown", "compensation-failure", "wrapped", "ordinary-cancellation", "explicit-cancellation-cause",
])
async def test_cooperative_worker_sends_the_marker_only_for_the_escaped_interruption(
    body: Callable[[WorkflowContext], Any], cause: str | None,
    exception_type: str, failure: dict[str, str] | None,
) -> None:
    server = ClaimServer(history=_engine_request(cause))
    definition = _workflow(body, "timeout-worker")
    worker = await server.worker(workflows=[definition])

    commands = await worker._run_workflow_task(_claimed("timeout-worker"))

    assert server.trace == ["history", "delivery", "history", "completion"]
    assert commands is not None and [command["type"] for command in commands] == ["fail_workflow"]
    assert commands[0]["exception_type"] == exception_type
    assert commands[0].get("failure") == failure
    assert server.client.complete_workflow_task.await_args.kwargs["commands"][0].get("failure") == failure
    server.client.fail_workflow_task.assert_not_awaited()


async def test_cooperative_cleanup_that_returns_sends_an_ordinary_completion() -> None:
    server = ClaimServer(history=_engine_request("timeout"))
    worker = await server.worker(workflows=[_workflow(_returns, "timeout-worker-returns")])

    commands = await worker._run_workflow_task(_claimed("timeout-worker-returns"))

    assert commands is not None and [command["type"] for command in commands] == ["complete_workflow"]
    assert serializer.decode_envelope(commands[0]["result"]) == "compensated"
    assert "failure" not in commands[0]
