"""Awaiting the handle of a timer whose scope was cancelled (sdk-python#730)."""

from __future__ import annotations

import contextlib
import json
from copy import deepcopy
from pathlib import Path
from typing import Any

from durable_workflow import CancellationScopeCancelled, WorkflowCancelled, workflow
from durable_workflow._cancellation_scope_history import scope_members_from_prefix
from durable_workflow.serializer import encode

FIXTURE = Path(__file__).parent / "fixtures" / "scope_abandon" / "handle-3-77.json"
TIMER_CANCEL_FIXTURE = (
    Path(__file__).parent / "fixtures" / "replay_regressions" / "outer-scope-in-the-inner-cleanup-3-83.json"
)


def _envelope(value: Any) -> dict[str, Any]:
    return {"codec": "avro", "blob": encode(value)}


class ReawaitCancelledTimerHandle:
    __workflow_name__ = "tests.replay.reawait-cancelled-timer-handle"

    def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
        def body(scope):  # type: ignore[no-untyped-def]
            race = yield ctx.select({
                "deadline": ctx.start_timer(600),
                "work": ctx.schedule_activity("work", []),
            })
            yield scope.cancel("done")
            try:
                yield race.handles["deadline"]
            except CancellationScopeCancelled:
                return race.handles["deadline"]
            return None

        deadline = yield from ctx.cancellation_scope(body)
        try:
            yield deadline
        except CancellationScopeCancelled:
            return "ended-at-once"
        return "did-not-raise"


def _base_scoped_timer_history(*, deliver_at_handle: bool = True) -> tuple[dict[str, Any], list[dict[str, Any]], str]:
    """Build a canonical history where a selection's losing timer is cancelled by its scope."""
    source = json.loads(FIXTURE.read_text(encoding="utf-8"))
    timer_cancel_source = json.loads(TIMER_CANCEL_FIXTURE.read_text(encoding="utf-8"))
    sample_timer_cancelled = next(
        event for event in timer_cancel_source["history"] if event["event_type"] == "TimerCancelled"
    )

    run = source["workflow"]
    run_id = run["run_id"]
    wf_id = run["workflow_id"]
    by_type = {event["event_type"]: event for event in source["history"]}
    opened = deepcopy(by_type["CancellationScopeOpened"])
    scope_id = opened["payload"]["scope_id"]
    req_event = deepcopy(by_type["CancellationScopeRequested"])
    req_id = req_event["payload"]["request_id"]
    scope_ctx = deepcopy(req_event["payload"]["cancellation"])
    scope_req = deepcopy(by_type["ScopeCancellationRequested"])

    timer_id = "01MAMXKS86F9H3HG4J1HR46X0G"
    act_id = "01MAMXKS87CV072DBX6ZGSJCM5"
    prep_id = "01MAMXKTA3FXH6EV538ZGFY94M"

    deadline_sel = {
        "parallel_group_id": "select-calls:2:2",
        "parallel_group_kind": "mixed",
        "parallel_group_mode": "select",
        "parallel_group_base_sequence": 2,
        "parallel_group_size": 2,
        "parallel_group_index": 0,
        "selection_member_key": "deadline",
        "selection_member_index": 0,
        "selection_member_base_sequence": 2,
        "selection_member_size": 1,
        "selection_member_kind": "timer",
    }
    work_sel = {
        "parallel_group_id": "select-calls:2:2",
        "parallel_group_kind": "mixed",
        "parallel_group_mode": "select",
        "parallel_group_base_sequence": 2,
        "parallel_group_size": 2,
        "parallel_group_index": 1,
        "selection_member_key": "work",
        "selection_member_index": 1,
        "selection_member_base_sequence": 3,
        "selection_member_size": 1,
        "selection_member_kind": "activity",
    }

    timer_scheduled = deepcopy(by_type["TimerScheduled"])
    timer_scheduled["sequence"] = 3
    timer_scheduled["payload"].update({
        "timer_id": timer_id,
        "sequence": 2,
        "delay_seconds": 600,
        "cancellation_scope_id": scope_id,
        **deadline_sel,
        "parallel_group_path": [dict(deadline_sel)],
    })

    act_scheduled = deepcopy(by_type["ActivityScheduled"])
    act_scheduled["sequence"] = 4
    act_scheduled["payload"].update({
        "activity_execution_id": act_id,
        "activity_type": "work",
        "sequence": 3,
        "arguments": _envelope([]),
        "cancellation_scope_id": scope_id,
        **work_sel,
        "parallel_group_path": [dict(work_sel)],
    })
    if isinstance(act_scheduled["payload"].get("activity"), dict):
        act_scheduled["payload"]["activity"]["arguments"] = _envelope([])
    act_scheduled["payload"].pop("cancellation_policy", None)

    act_completed = {
        "id": "01MAMXKS89ACTDONE000000001",
        "sequence": 5,
        "event_type": "ActivityCompleted",
        "recorded_at": "2026-12-24T20:59:19.500000Z",
        "payload": {
            "activity_execution_id": act_id,
            "activity_type": "work",
            "sequence": 3,
            "result": _envelope("done"),
            **work_sel,
            "parallel_group_path": [dict(work_sel)],
        },
    }

    selection_resolved = {
        "id": "01MAMXKS89SELRES0000000001",
        "sequence": 6,
        "event_type": "SelectionResolved",
        "recorded_at": "2026-12-24T20:59:19.600000Z",
        "payload": {
            "selection_group_id": "select-calls:2:2",
            "selection_group_base_sequence": 2,
            "selection_group_size": 2,
            "member_key": "work",
            "member_index": 1,
            "member_base_sequence": 3,
            "member_size": 1,
            "operation_kind": "activity",
            "operation_identity": act_id,
            "outcome": "completed",
            "resolution_event_id": act_completed["id"],
            "resolution_event_type": "ActivityCompleted",
        },
    }

    req_event["sequence"] = 7
    scope_req["sequence"] = 8
    scope_req["payload"]["reason"] = "done"

    prefix = [
        deepcopy(by_type["StartAccepted"]),
        deepcopy(by_type["WorkflowStarted"]),
        opened,
        timer_scheduled,
        act_scheduled,
        act_completed,
        selection_resolved,
        req_event,
        scope_req,
    ]
    for index, event in enumerate(prefix, start=1):
        event["sequence"] = index

    prepared = deepcopy(by_type["CancellationScopeDeliveryPrepared"])
    prepared["id"] = prep_id
    prepared["payload"].update({
        "sequence": 5,
        "call_kind": "selection_handle" if deliver_at_handle else "timer",
        "sequence_span": 1,
        "operation_sequence": 2 if deliver_at_handle else None,
        "operation_sequence_span": 1,
        "activity_members": scope_members_from_prefix("activity_members", prefix, scope_id, run_id),
        "timer_members": scope_members_from_prefix("timer_members", prefix, scope_id, run_id),
        "wait_members": scope_members_from_prefix("wait_members", prefix, scope_id, run_id),
        "child_members": scope_members_from_prefix("child_members", prefix, scope_id, run_id),
        "descendant_members": [],
    })

    timer_cancelled = deepcopy(sample_timer_cancelled)
    timer_cancelled["id"] = "01MAMXKTA4TIMER00000000001"
    timer_cancelled["recorded_at"] = "2026-12-24T20:59:20.260000Z"
    timer_cancelled["payload"].update({
        "timer_id": timer_id,
        "sequence": 2,
        "delay_seconds": 600,
        "cancellation_scope_id": scope_id,
        **deadline_sel,
        "parallel_group_path": [dict(deadline_sel)],
        "cancellation_scope": {
            "schema": "durable-workflow.scoped-timer-cancellation/v1",
            "workflow_run_id": run_id,
            "scope_id": scope_id,
            "request_id": req_id,
            "request_history_event_id": req_event["id"],
            "preparation_history_event_id": prep_id,
            "cancellation": deepcopy(scope_ctx),
            "authority_deadline_at": prepared["payload"]["authority_deadline_at"],
        },
    })

    delivered = deepcopy(by_type["CancellationScopeDelivered"])
    delivered["payload"].update({
        "sequence": 5,
        "call_kind": "selection_handle" if deliver_at_handle else "timer",
        "sequence_span": 1,
        "operation_sequence": 2 if deliver_at_handle else None,
        "operation_sequence_span": 1,
        "preparation_history_event_id": prep_id,
    })

    history = [*prefix, prepared, timer_cancelled, delivered]
    for index, event in enumerate(history, start=1):
        event["sequence"] = index
    return {"workflow_id": wf_id, "run_id": run_id}, history, scope_id


def _append_run_cancellation_request(
    meta: dict[str, Any], history: list[dict[str, Any]], scope_id: str,
) -> tuple[str, dict[str, Any]]:
    run_req_id = "01MAMXKTZZRUNCANCELREQ0001"
    run_ctx = {
        "schema": "durable-workflow.cancellation-context/v1",
        "request_id": run_req_id,
        "root_request_id": run_req_id,
        "root_workflow_instance_id": meta["workflow_id"],
        "root_workflow_run_id": meta["run_id"],
        "parent_request_id": None,
        "reason": "operator cancelled",
        "requester": {"type": "auth:token", "id": "legacy-token", "label": "Admin"},
        "source": "control_plane",
        "requested_at": "2026-12-24T20:59:25.000000Z",
        "cleanup_deadline_at": "2026-12-24T21:00:25.000000Z",
        "lineage": [
            {
                "request_id": run_req_id,
                "workflow_instance_id": meta["workflow_id"],
                "workflow_run_id": meta["run_id"],
            },
        ],
    }
    history.append({
        "id": "01MAMXKTZZRUNCANCELREQEV01",
        "sequence": len(history) + 1,
        "event_type": "CooperativeCancellationRequested",
        "recorded_at": "2026-12-24T20:59:25.000000Z",
        "payload": {
            "workflow_command_id": run_req_id,
            "workflow_instance_id": meta["workflow_id"],
            "workflow_run_id": meta["run_id"],
            "command_type": "request_cancellation",
            "reason": "operator cancelled",
            "cleanup_deadline_at": "2026-12-24T21:00:25.000000Z",
            "cancellation": run_ctx,
        },
    })
    history.append({
        "id": "01MAMXKTZZSCOPECONFLICT001",
        "sequence": len(history) + 1,
        "event_type": "CancellationScopeRequestConflicted",
        "recorded_at": "2026-12-24T20:59:25.001000Z",
        "payload": {
            "workflow_run_id": meta["run_id"],
            "scope_id": scope_id,
            "request_id": run_req_id,
        },
    })
    return run_req_id, run_ctx


def test_awaiting_cancelled_timer_handle_again_raises_scope_cancellation_at_once() -> None:
    meta, history, scope_id = _base_scoped_timer_history(deliver_at_handle=True)
    caught: list[str] = []

    class ReawaitTimer:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            def body(scope):  # type: ignore[no-untyped-def]
                race = yield ctx.select({
                    "deadline": ctx.start_timer(600),
                    "work": ctx.schedule_activity("work", []),
                })
                yield scope.cancel("done")
                try:
                    yield race.handles["deadline"]
                except CancellationScopeCancelled as error:
                    caught.append(error.scope_id)
                    return race.handles["deadline"]
                return None

            deadline = yield from ctx.cancellation_scope(body)
            try:
                yield deadline
            except CancellationScopeCancelled as error:
                caught.append(error.scope_id)
                return "ended-at-once"
            return "did-not-raise"

    outcome = workflow.replay(
        ReawaitTimer, history, [], workflow_id=meta["workflow_id"], run_id=meta["run_id"], payload_codec="avro",
    )
    assert caught == [scope_id, scope_id]
    assert outcome.commands == [workflow.CompleteWorkflow(result="ended-at-once")]


def test_awaiting_scope_cancelled_timer_handle_after_other_delivery_raises_at_once() -> None:
    meta, history, scope_id = _base_scoped_timer_history(deliver_at_handle=False)
    caught: list[str] = []

    class AwaitTimerAfterOtherDelivery:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            def body(scope):  # type: ignore[no-untyped-def]
                race = yield ctx.select({
                    "deadline": ctx.start_timer(600),
                    "work": ctx.schedule_activity("work", []),
                })
                yield scope.cancel("done")
                with contextlib.suppress(CancellationScopeCancelled):
                    yield ctx.start_timer(3600)
                return race.handles["deadline"]

            deadline = yield from ctx.cancellation_scope(body)
            try:
                yield deadline
            except CancellationScopeCancelled as error:
                caught.append(error.scope_id)
                return "ended-at-once"
            return "did-not-raise"

    outcome = workflow.replay(
        AwaitTimerAfterOtherDelivery, history, [],
        workflow_id=meta["workflow_id"], run_id=meta["run_id"], payload_codec="avro",
    )
    assert caught == [scope_id]
    assert outcome.commands == [workflow.CompleteWorkflow(result="ended-at-once")]


def test_run_cancellation_reaches_workflow_waiting_past_cancelled_timer_handle() -> None:
    meta, history, scope_id = _base_scoped_timer_history(deliver_at_handle=True)
    run_req_id, run_ctx = _append_run_cancellation_request(meta, history, scope_id)

    class ReawaitThenWait:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            def body(scope):  # type: ignore[no-untyped-def]
                race = yield ctx.select({
                    "deadline": ctx.start_timer(600),
                    "work": ctx.schedule_activity("work", []),
                })
                yield scope.cancel("done")
                try:
                    yield race.handles["deadline"]
                except CancellationScopeCancelled:
                    return race.handles["deadline"]
                return None

            deadline = yield from ctx.cancellation_scope(body)
            with contextlib.suppress(CancellationScopeCancelled):
                yield deadline
            try:
                yield ctx.start_timer(60)
            except WorkflowCancelled:
                yield ctx.schedule_activity("cleanup", [])
                raise
            return "unexpected"

    # First, the workflow asks for the run's cancellation at the timer after the handle.
    first = workflow.replay(
        ReawaitThenWait, deepcopy(history), [],
        workflow_id=meta["workflow_id"], run_id=meta["run_id"], payload_codec="avro",
    )
    assert first.cancellation_delivery is not None
    assert (first.cancellation_delivery.request_id, first.cancellation_delivery.sequence,
            first.cancellation_delivery.call_kind) == (run_req_id, 6, "timer")

    # Once CooperativeCancellationDelivered is recorded at sequence 6, replaying
    # past the re-awaited timer handle delivers the run cancellation and schedules cleanup.
    history_with_delivery = deepcopy(history)
    history_with_delivery.append({
        "id": "01MAMXKTZZRUNDELIV00000001",
        "sequence": len(history_with_delivery) + 1,
        "event_type": "CooperativeCancellationDelivered",
        "recorded_at": "2026-12-24T20:59:25.100000Z",
        "payload": {
            "workflow_command_id": run_req_id,
            "workflow_run_id": meta["run_id"],
            "sequence": 6,
            "call_kind": "timer",
            "sequence_span": 1,
            "cancellation": run_ctx,
        },
    })
    second = workflow.replay(
        ReawaitThenWait, history_with_delivery, [],
        workflow_id=meta["workflow_id"], run_id=meta["run_id"], payload_codec="avro",
    )
    assert len(second.commands) == 1
    assert isinstance(second.commands[0], workflow.ScheduleActivity)
    assert second.commands[0].activity_type == "cleanup"


def test_uncaught_reawait_in_already_waiting_cancelled_run_does_not_hang() -> None:
    meta, history, scope_id = _base_scoped_timer_history(deliver_at_handle=True)
    _append_run_cancellation_request(meta, history, scope_id)

    class ReawaitUncaught:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            def body(scope):  # type: ignore[no-untyped-def]
                race = yield ctx.select({
                    "deadline": ctx.start_timer(600),
                    "work": ctx.schedule_activity("work", []),
                })
                yield scope.cancel("done")
                try:
                    yield race.handles["deadline"]
                except CancellationScopeCancelled:
                    return race.handles["deadline"]
                return None

            deadline = yield from ctx.cancellation_scope(body)
            yield deadline

    outcome = workflow.replay(
        ReawaitUncaught, history, [],
        workflow_id=meta["workflow_id"], run_id=meta["run_id"], payload_codec="avro",
    )
    assert len(outcome.commands) == 1
    assert isinstance(outcome.commands[0], workflow.FailWorkflow)
