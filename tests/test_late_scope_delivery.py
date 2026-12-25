"""A scope's cancellation that reaches the workflow after the scope's cleanup time (server#2054).

``PlayedServer`` answers like Server 3.79.0, or like 3.78.0, which refuses such a delivery. The runs
that it takes over stood still on a real Server 3.78.0 with SDK 2.64.0.
"""

from __future__ import annotations

import json
import logging
from copy import deepcopy
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest

from durable_workflow import Client, ScopedCancellationContext, Worker, serializer, workflow
from durable_workflow._cancellation_scope_history import scope_members_from_prefix
from durable_workflow.errors import ServerError, WorkflowCancelled
from tests.late_scope_workflows import ScopeCancelledLate
from tests.test_committed_cancellation_scope_replay import cleanup_timer_history, run

FIXTURES = Path(__file__).parent / "fixtures" / "late_scope"
FAR = timedelta(days=365)
MEMBERS = ("activity_members", "timer_members", "wait_members", "child_members")


def stamp(value: datetime) -> str:
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def moment(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


class PlayedServer:
    """Records what the worker sends, as far as these runs need it."""

    def __init__(self, recorded: str, *, accepts_late: bool = True, away: timedelta = timedelta(minutes=5)) -> None:
        value = json.loads((FIXTURES / f"{recorded}.json").read_text(encoding="utf-8"))
        self.run = value["workflow"]
        self.history: list[dict[str, Any]] = value["history"]
        self.accepts_late = accepts_late
        #: The prepared event has the end of the cleanup time too. It doesn't if the Server
        #: recorded it for the heartbeat of a local activity.
        self.prepared_tells_the_end = True
        #: The delivered event has it, which it only has if the SDK asks for it.
        self.delivered_tells_the_end = True
        self.time = moment(self.history[-1]["recorded_at"]) + away
        self.requests: list[tuple[str, dict[str, Any]]] = []
        self.failures: list[dict[str, Any]] = []
        self.closed: Any = None

    def last(self, kind: str) -> dict[str, Any]:
        return next(event for event in reversed(self.history) if event["event_type"] == kind)

    def far_dates(self) -> None:
        """The request as Server 3.79.0 records it: with a far date, and the cleanup time beside it."""
        payload = self.last("CancellationScopeRequested")["payload"]
        context = payload["cancellation"]
        far = stamp(moment(context["root_context"]["requested_at"]) + FAR)
        context["root_context"]["cleanup_deadline_at"] = context["lineage"][0]["cleanup_deadline_at"] = far
        payload["cleanup_timeout_seconds"] = 30

    def append(self, kind: str, payload: dict[str, Any]) -> dict[str, Any]:
        event = {
            "id": f"played-{len(self.history) + 1}", "sequence": len(self.history) + 1, "event_type": kind,
            "namespace": "default", "recorded_at": stamp(self.time), "payload": payload,
        }
        self.history.append(event)
        return event

    def pass_time(self, seconds: float) -> None:
        self.time += timedelta(seconds=seconds)

    async def request(self, method: str, path: str, **options: Any) -> dict[str, Any]:
        body = options["json"]
        name = path.rsplit("/", 1)[-1]
        if name == "history":
            return {"task_id": "task-one", "workflow_task_attempt": 1, "next_history_page_token": None,
                    "history_events": deepcopy([{**event, "namespace": "default"} for event in self.history])}
        self.requests.append((name, body))
        request = self.last("CancellationScopeRequested")["payload"]
        date = request["cancellation"]["lineage"][-1]["cleanup_deadline_at"]
        if not self.accepts_late and self.time >= moment(date):
            raise ServerError(409, {"prepared": False, "delivered": False, "claim_released": False,
                                    "reason": "cancellation_scope_authority_expired"})
        boundary = {
            "workflow_run_id": self.run["run_id"], "cancellation": request["cancellation"],
            **{field: body[field] for field in ("scope_id", "request_id", "sequence", "call_kind", "sequence_span",
                                                "operation_sequence", "operation_sequence_span")},
            "authority_deadline_at": date,
        }
        if not any(event["event_type"] == "CancellationScopeDeliveryPrepared" for event in self.history):
            ends = {"cleanup_ends_at": stamp(self.time + timedelta(seconds=30))} if self.prepared_tells_the_end else {}
            self.append("CancellationScopeDeliveryPrepared", {
                "schema": "durable-workflow.cancellation-scope-preparation/v5", **boundary, **ends,
                **{field: scope_members_from_prefix(field, self.history, body["scope_id"], self.run["run_id"])
                   for field in MEMBERS},
                "descendant_members": [],
            })
        prepared = self.last("CancellationScopeDeliveryPrepared")
        event = prepared
        if name == "deliver":
            self.pass_time(1)
            ends = stamp(moment(prepared["recorded_at"]) + timedelta(seconds=30))
            asked = self.delivered_tells_the_end and body.get("accepts_cleanup_ends_at") is True
            event = self.append("CancellationScopeDelivered", {
                "schema": "durable-workflow.cancellation-scope-delivery/v1", **boundary,
                "preparation_history_event_id": prepared["id"], **({"cleanup_ends_at": ends} if asked else {}),
            })
        return {
            **event["payload"], **{field: prepared["payload"][field] for field in MEMBERS},
            "task_id": "task-one", "lease_owner": "worker", "workflow_task_attempt": 1,
            "prepared": True, "delivered": name == "deliver", "claim_released": False, "created_task_ids": [],
            "reason": None, "history_event_id": event["id"], "preparation_history_event_id": prepared["id"],
            "history_refresh_page_token": "MA==", "wait_cancellations": [],
        }

    async def complete(self, *, commands: list[dict[str, Any]], **_: Any) -> dict[str, Any]:
        for command in commands:
            sequence = max(event["payload"].get("sequence") or 0 for event in self.history
                           if event["event_type"] in ("TimerScheduled", "ActivityScheduled")) + 1
            if command["type"] == "start_timer":
                self.timer(sequence, command)
            elif command["type"] == "schedule_activity":
                step = {"sequence": sequence, "activity_execution_id": f"activity-{sequence}",
                        "activity_type": command["activity_type"]}
                self.append("ActivityScheduled", {**step, "activity": {"id": f"activity-{sequence}"}})
                self.append("ActivityCompleted", {**step, "result": serializer.envelope("noted", codec="avro")})
            else:
                assert command["type"] == "complete_workflow"
                self.closed = serializer.decode_envelope(command["result"], codec="avro")
        return {"outcome": "completed"}

    def timer(self, sequence: int, command: dict[str, Any]) -> None:
        delivered = self.last("CancellationScopeDelivered")
        context = delivered["payload"]["cancellation"]
        proof = command["cancellation_cleanup"]
        assert proof["delivery_history_event_id"] == delivered["id"]
        timer = {"timer_id": f"timer-{sequence}", "sequence": sequence, "delay_seconds": command["delay_seconds"]}
        self.append("TimerScheduled", {
            **timer, "fire_at": stamp(self.time + timedelta(seconds=command["delay_seconds"])),
            "cancellation_scope_id": command["cancellation_scope_id"],
            "cancellation_cleanup": {
                **proof, "operation_scope_id": command["cancellation_scope_id"],
                "root_request_id": context["root_context"]["root_request_id"],
                "preparation_history_event_id": delivered["payload"]["preparation_history_event_id"],
                # The date in the request, also in 3.79.0.
                "cleanup_deadline_at": context["lineage"][-1]["cleanup_deadline_at"],
                "authority_deadline_at": delivered["payload"]["authority_deadline_at"],
            },
        })
        self.pass_time(command["delay_seconds"])
        self.append("TimerFired", timer)

    async def fail(self, **report: Any) -> dict[str, Any]:
        self.failures.append(report)
        return {"outcome": "failed"}

    async def serve(self, cls: type, tasks: int = 5) -> None:
        """Hand the run's tasks to a new worker each, until the run closes."""
        for _ in range(tasks):
            async with Client("http://server", namespace="default") as client:
                worker = Worker(client, task_queue="queue", workflows=[cls], activities=[], worker_id="worker")
                worker._cooperative_cancellation = True
                with patch.object(client, "_request", side_effect=self.request), \
                        patch.object(client, "complete_workflow_task", AsyncMock(side_effect=self.complete)), \
                        patch.object(client, "fail_workflow_task", AsyncMock(side_effect=self.fail)):
                    await worker._run_workflow_task({
                        "task_id": "task-one", "workflow_type": self.run["type"], "workflow_task_attempt": 1,
                        "workflow_id": self.run["workflow_id"], "run_id": self.run["run_id"],
                        "history_events": deepcopy(self.history), "payload_codec": "avro",
                        "arguments": serializer.envelope(self.run["input"], codec="avro"),
                    })
            if self.closed is not None or self.failures:
                return


async def test_a_run_that_stood_still_before_prepare_goes_on() -> None:
    server = PlayedServer("before-prepare")
    await server.serve(ScopeCancelledLate)
    assert server.failures == []
    # The time counts from `prepare`, and the delivery came a second later.
    assert server.closed == {"left": 29.0, "noted": "noted"}
    assert [name for name, _ in server.requests] == ["prepare", "deliver"]


async def test_a_run_that_stood_still_between_prepare_and_deliver_goes_on() -> None:
    server = PlayedServer("before-deliver")
    await server.serve(ScopeCancelledLate)
    assert server.failures == []
    assert server.closed == {"left": 0.0, "noted": "noted"}


async def test_both_requests_ask_for_the_end_of_the_cleanup_time() -> None:
    server = PlayedServer("before-prepare")
    await server.serve(ScopeCancelledLate, tasks=1)
    assert [(name, body["accepts_cleanup_ends_at"]) for name, body in server.requests] == [
        ("prepare", True), ("deliver", True),
    ]


@pytest.mark.parametrize("prepared_tells_the_end", [True, False])
async def test_the_time_left_comes_from_the_delivery_and_not_from_the_far_date(prepared_tells_the_end: bool) -> None:
    server = PlayedServer("before-prepare", away=timedelta(seconds=2))
    server.far_dates()
    server.prepared_tells_the_end = prepared_tells_the_end
    await server.serve(ScopeCancelledLate)
    assert server.failures == []
    assert server.closed == {"left": 29.0, "noted": "noted"}


async def test_the_date_in_the_request_counts_if_the_delivery_has_no_other() -> None:
    server = PlayedServer("before-prepare", away=timedelta(seconds=2))
    server.far_dates()
    # Only the prepared event has the end. The worker mustn't take it from there.
    server.delivered_tells_the_end = False
    await server.serve(ScopeCancelledLate)
    requested = moment(server.last("CancellationScopeRequested")["payload"]["cancellation"]["root_context"][
        "requested_at"])
    delivered = moment(server.last("CancellationScopeDelivered")["recorded_at"])
    assert server.closed["left"] == (requested + FAR - delivered).total_seconds()


@pytest.mark.parametrize("recorded", ["before-prepare", "before-deliver"])
async def test_a_server_that_refuses_the_late_delivery_gets_the_task_back_with_the_reason(
    recorded: str, caplog: pytest.LogCaptureFixture,
) -> None:
    server = PlayedServer(recorded, accepts_late=False)
    with caplog.at_level(logging.WARNING, logger="durable_workflow"):
        await server.serve(ScopeCancelledLate)
    (report,) = server.failures
    # The Server gives the task out again, and doesn't block the run.
    assert report["failure_reason"] == "workflow_task_request_failed"
    assert report["failure_type"] == "WorkflowTaskRequestFailed"
    assert "the scope's cleanup time is over" in report["message"]
    assert "the scope's cleanup time is over" in caplog.text and "no answer" not in caplog.text
    assert server.closed is None


@pytest.mark.parametrize("ends", [None, "2026-10-04T00:00:40.123456Z"])
def test_a_nested_scope_and_its_parent_have_the_end_of_the_same_delivery(ends: str | None) -> None:
    value = cleanup_timer_history()
    del value["history"][-1]
    delivered = value["history"][-1]
    assert delivered["event_type"] == "CancellationScopeDelivered"
    if ends is not None:
        delivered["payload"]["cleanup_ends_at"] = ends
    old = "2026-10-04T00:00:30.123456Z"
    seen: dict[str, tuple[Any, ...]] = {}

    def look(name: str, error: WorkflowCancelled) -> None:
        context = error.context
        assert isinstance(context, ScopedCancellationContext)
        seen[name] = (stamp(context.deadline), stamp(context.cleanup_deadline_at), stamp(context.root_deadline),
                      context.remaining(), context.to_dict()["lineage"][-1]["cleanup_deadline_at"])

    class Nested:
        def run(self, ctx: workflow.WorkflowContext) -> Any:
            def inner() -> Any:
                try:
                    yield ctx.start_timer(10)
                except WorkflowCancelled as error:
                    look("inner", error)
                    raise

            def outer() -> Any:
                try:
                    yield from ctx.cancellation_scope(inner)
                except WorkflowCancelled as error:
                    look("outer", error)
                return "done"

            return (yield from ctx.cancellation_scope(outer))

    assert run(Nested, value).commands == [workflow.CompleteWorkflow("done")]
    end = ends or old
    left = (moment(end) - moment(delivered.get("timestamp") or delivered["recorded_at"])).total_seconds()
    assert set(seen) == {"inner", "outer"}
    for row in seen.values():
        assert row == (end, end, end, left, old)


def test_the_root_deadline_stays_that_of_the_run_if_the_run_was_cancelled() -> None:
    value = json.loads((FIXTURES.parent / "run-inherited-scope-delivery.json").read_text(encoding="utf-8"))
    request = next(event for event in value["history"] if event["event_type"] == "CancellationScopeRequested")
    context = ScopedCancellationContext.from_dict(request["payload"]["cancellation"])
    ends = context.requested_at + timedelta(seconds=3)
    bound = context._with_replay_clock(lambda: context.requested_at, context.deadline, ends)
    assert (bound.deadline, bound.remaining()) == (ends, 3.0)
    assert bound.root_deadline == context.root_context.deadline != ends
