from __future__ import annotations

import asyncio
import contextlib
import threading
from copy import deepcopy
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import activity, serializer, workflow
from durable_workflow.client import Client
from durable_workflow.errors import ActivityCancelled, ServerError, WorkflowCancelled
from durable_workflow.worker import Worker
from durable_workflow.workflow import LocalActivityExecutionAborted
from tests.fake_server import accepts_registration
from tests.test_cooperative_cancellation import marker, observation, request
from tests.test_nexus_durable_wait import CooperativeNexusCaller, _service_event
from tests.test_worker import compatible_cluster_info


@workflow.defn(name="worker-cancellation")
class CancellationWorkflow:
    def run(self, ctx: workflow.WorkflowContext, kind: str):  # type: ignore[no-untyped-def]
        ctx.throw_if_cancellation_requested()
        try:
            if kind == "local_activity":
                yield ctx.local_activity("work", [])
            elif kind == "activity":
                yield ctx.schedule_activity("work", [])
            elif kind == "child":
                yield ctx.start_child_workflow("child", [])
            elif kind == "parallel":
                yield [ctx.start_timer(20), ctx.schedule_activity("work", [])]
            else:
                yield ctx.start_timer(30)
        except WorkflowCancelled as error:
            with ctx.cancellation_shield():
                yield ctx.start_timer(1)
            return error.request_id
        return "not cancelled"


@workflow.defn(name="worker-cancellation-prior")
class PriorCommandsWorkflow:
    def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.upsert_memo({"stage": "before-boundary"})
        yield ctx.start_timer(30)


@workflow.defn(name="worker-cancellation-local-cleanup")
class LocalCleanupWorkflow:
    def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
        try:
            yield ctx.start_timer(30)
        except WorkflowCancelled as error:
            with ctx.cancellation_shield():
                yield ctx.local_activity("cleanup", [error.request_id])
            return error.request_id


@workflow.defn(name="worker-cancellation-shielded-local")
class ShieldedLocalWorkflow:
    def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
        with ctx.cancellation_shield():
            yield ctx.local_activity("cleanup", ["shielded"])
        yield ctx.start_timer(30)


def claimed_task(kind: str = "timer", *, observed: bool = True) -> dict[str, Any]:
    return {
        "task_id": "task-1", "workflow_id": "workflow-1", "run_id": "run-1",
        "workflow_type": "worker-cancellation", "workflow_task_attempt": 4,
        "payload_codec": "avro", "arguments": serializer.envelope([kind], codec="avro"),
        "history_events": [], **({"cancellation_request": observation()} if observed else {}),
    }


# Then no request is repeated.
LEASE_OVER = {"lease_expires_at": "2026-01-01T00:00:00Z"}


def lease_ack(*, observed: bool = False) -> dict[str, Any]:
    return {
        "task_id": "task-1", "lease_owner": "cooperative-worker", "workflow_task_attempt": 4,
        "renewed": True, **({"cancellation_request": observation()} if observed else {}),
    }


class ClaimServer:
    def __init__(
        self, *, history: list[dict[str, Any]] | None = None,
        lease_owner: str = "cooperative-worker", workflow_task_attempt: int = 4,
        task_id: str = "task-1",
    ) -> None:
        self.client = AsyncMock(spec=Client)
        self.lease_owner = lease_owner
        self.workflow_task_attempt = workflow_task_attempt
        self.task_id = task_id
        self.history = list(history if history is not None else [request()])
        self.trace: list[str] = []
        self.delivery_error: Exception | None = None
        self.commit_delivery = True
        self.pending_deliveries = 0
        self.pending_reason = "cancellation_waiting_for_child"
        self.client.get_cluster_info.return_value = compatible_cluster_info(worker_protocol={
            "version": "1.20", "server_capabilities": {
                "query_tasks": True, "long_poll_timeout": 30, "cooperative_cancellation": True,
                "workflow_memo_updates": True,
            },
        })
        accepts_registration(self.client)
        self.client.heartbeat_workflow_task.return_value = {
            **lease_ack(), "lease_owner": lease_owner, "workflow_task_attempt": workflow_task_attempt,
        }
        self.client.workflow_task_history.side_effect = self.page
        self.client.deliver_workflow_cancellation.side_effect = self.deliver
        self.client.complete_workflow_task.side_effect = self.complete

    async def page(self, **kwargs: Any) -> dict[str, Any]:
        assert kwargs == {
            "task_id": self.task_id, "next_history_page_token": "opaque-first-page",
            "lease_owner": self.lease_owner, "workflow_task_attempt": self.workflow_task_attempt,
        }
        self.trace.append("history")
        return {"history_events": deepcopy(self.history), "next_history_page_token": None}

    async def deliver(self, **kwargs: Any) -> dict[str, Any]:
        self.trace.append("delivery")
        if self.pending_deliveries:
            self.pending_deliveries -= 1
            return {
                "delivered": False, "task_id": self.task_id, "workflow_run_id": "run-1",
                "reason": self.pending_reason, "claim_released": True,
            }
        if self.commit_delivery:
            self.history.append(marker(
                kwargs["sequence"], kwargs["call_kind"], sequence_span=kwargs["sequence_span"],
                operation_sequence=kwargs["operation_sequence"],
                operation_sequence_span=kwargs["operation_sequence_span"],
            ))
        if self.delivery_error:
            raise self.delivery_error
        return {"delivered": True}

    async def complete(self, **kwargs: Any) -> dict[str, Any]:
        self.trace.append("completion")
        return {"outcome": "completed"}

    async def worker(self, **kwargs: Any) -> Worker:
        # These transport/replay fixtures use local callbacks that share mock
        # state with this process. They never poll or advertise remote handlers.
        local_callbacks = kwargs.pop("activities", [])
        worker = Worker(
            self.client, task_queue="queue", worker_id=self.lease_owner,
            workflows=kwargs.pop("workflows", [CancellationWorkflow]),
            **kwargs,
        )
        await worker._register()
        worker.activities.update({callback.__activity_name__: callback for callback in local_callbacks})
        return worker


@pytest.mark.parametrize("kind,span", [("timer", 1), ("activity", 1), ("local_activity", 1), ("parallel", 2)])
async def test_claim_commits_delivery_and_reloads_before_cleanup(
    kind: str, span: int,
) -> None:
    server = ClaimServer()
    worker = await server.worker()
    commands = await worker._run_workflow_task(claimed_task(kind))
    assert server.trace == ["history", "delivery", "history", "completion"]
    assert commands is not None and len(commands) == 1
    assert commands[0]["type"] == "start_timer"
    assert commands[0]["delay_seconds"] == 1
    assert server.client.deliver_workflow_cancellation.await_args.kwargs == {
        "task_id": "task-1", "lease_owner": "cooperative-worker", "workflow_task_attempt": 4,
        "request_id": "request-1", "sequence": 1, "call_kind": kind, "sequence_span": span,
        "operation_sequence": None, "operation_sequence_span": 1,
    }
    server.client.fail_workflow_task.assert_not_awaited()


async def test_pending_child_returns_to_other_work_and_replays_on_a_new_claim() -> None:
    @workflow.defn(name="other-work")
    class OtherWorkflow:
        def run(self, ctx: workflow.WorkflowContext, kind: str) -> str:
            return kind

    server = ClaimServer()
    server.pending_deliveries = 1
    worker = await server.worker(workflows=[CancellationWorkflow, OtherWorkflow])
    assert await worker._run_workflow_task(claimed_task("child")) is None
    assert server.trace == ["history", "delivery"]
    server.client.complete_workflow_task.assert_not_awaited()
    server.client.fail_workflow_task.assert_not_awaited()

    other = claimed_task(observed=False)
    other.update(task_id="other-task", workflow_id="other-workflow", run_id="other-run", workflow_type="other-work")
    commands = await worker._run_workflow_task(other)
    assert commands is not None and commands[0]["type"] == "complete_workflow"

    server.task_id = "parent-resume-task"
    server.workflow_task_attempt = 1
    resumed = claimed_task("child")
    resumed.update(task_id=server.task_id, workflow_task_attempt=1)
    original_request = deepcopy(resumed["cancellation_request"])
    commands = await worker._run_workflow_task(resumed)
    assert commands is not None and commands[0]["type"] == "start_timer"
    assert commands[0]["delay_seconds"] == 1
    assert server.trace == ["history", "delivery", "completion", "history", "delivery", "history", "completion"]
    assert resumed["cancellation_request"] == original_request
    assert server.client.deliver_workflow_cancellation.await_args.kwargs["workflow_task_attempt"] == 1
    assert server.client.deliver_workflow_cancellation.await_args.kwargs["request_id"] == "request-1"
    server.client.fail_workflow_task.assert_not_awaited()


@pytest.mark.parametrize("kind", ["activity", "local_activity", "parallel"])
async def test_pending_activity_wait_releases_claim_without_extra_history_request(
    kind: str,
) -> None:
    server = ClaimServer()
    server.pending_deliveries = 1
    server.pending_reason = "cancellation_waiting_for_activity"
    worker = await server.worker()
    assert await worker._run_workflow_task(claimed_task(kind)) is None
    assert server.trace == ["history", "delivery"]
    server.client.complete_workflow_task.assert_not_awaited()
    server.client.fail_workflow_task.assert_not_awaited()


async def test_lost_delivery_ack_is_resolved_only_from_canonical_history() -> None:
    server = ClaimServer()
    server.delivery_error = TimeoutError("ack lost after commit")
    worker = await server.worker()
    commands = await worker._run_workflow_task({**claimed_task(), **LEASE_OVER})
    assert commands is not None and commands[0]["type"] == "start_timer"
    assert server.trace == ["history", "delivery", "history", "completion"]
    assert server.client.deliver_workflow_cancellation.await_count == 1


async def test_a_delivery_is_repeated_while_the_server_is_away() -> None:
    server = ClaimServer()
    worker = await server.worker()
    worker._retry_sleep = AsyncMock()
    away = [ServerError(503, {"reason": "invented"})] * 5

    async def deliver(**kwargs: Any) -> dict[str, Any]:
        if away:
            raise away.pop()
        return await server.deliver(**kwargs)

    server.client.deliver_workflow_cancellation.side_effect = deliver
    commands = await worker._run_workflow_task(claimed_task())
    assert commands is not None and commands[0]["type"] == "start_timer"
    assert server.trace == ["history", "delivery", "history", "completion"]
    assert worker._retry_sleep.await_count == 5


def advertise_nexus(server: ClaimServer) -> None:
    capabilities = server.client.get_cluster_info.return_value["worker_protocol"]["server_capabilities"]
    capabilities.update(
        nexus_cooperative_cancellation=True, nexus_cooperative_cancellation_binding_kinds=["workflow_run"],
    )


def nexus_claim() -> dict[str, Any]:
    task = claimed_task()
    task.update(workflow_type="tests.nexus.cooperative-cleanup", arguments=serializer.envelope([], codec="avro"))
    return task


async def test_pending_nexus_releases_claim_and_cold_worker_consumes_original_delivery() -> None:
    server = ClaimServer(history=[_service_event("ServiceCallStarted", "started"), request()])
    advertise_nexus(server)
    server.pending_deliveries = 1
    server.pending_reason = "cancellation_waiting_for_service_operation"
    worker = await server.worker(workflows=[CooperativeNexusCaller])
    registration = server.client.register_worker.await_args.kwargs
    assert "nexus_cooperative_cancellation" in registration["capabilities"]
    assert registration["capability_manifest"]["nexus_cooperative_cancellation"]["binding_kinds"] == ["workflow_run"]
    task = nexus_claim()
    original = deepcopy(task["cancellation_request"])
    assert await worker._run_workflow_task(task) is None
    assert server.trace == ["history", "delivery"]
    server.client.complete_workflow_task.assert_not_awaited()
    server.client.fail_workflow_task.assert_not_awaited()

    server.task_id = "nexus-resume-task"
    server.workflow_task_attempt = 1
    replacement = await server.worker(workflows=[CooperativeNexusCaller])
    resumed = nexus_claim()
    resumed.update(task_id=server.task_id, workflow_task_attempt=1)
    commands = await replacement._run_workflow_task(resumed)
    assert commands is not None and len(commands) == 1 and commands[0]["type"] == "start_timer"
    assert resumed["cancellation_request"] == original
    assert server.client.deliver_workflow_cancellation.await_args.kwargs == {
        "task_id": "nexus-resume-task", "lease_owner": "cooperative-worker", "workflow_task_attempt": 1,
        "request_id": "request-1", "sequence": 1, "call_kind": "service_operation", "sequence_span": 1,
        "operation_sequence": None, "operation_sequence_span": 1,
    }
    assert len([event for event in server.history if event["event_type"] == "CooperativeCancellationDelivered"]) == 1


@pytest.mark.parametrize("field,value", [
    ("claim_released", False), ("claim_released", 1), ("task_id", "another-task"),
    ("reason", "cancellation_waiting_for_child"), ("workflow_run_id", "another-run"),
])
async def test_nexus_pending_reply_requires_matching_claim_release(
    field: str, value: object,
) -> None:
    server = ClaimServer(history=[_service_event("ServiceCallStarted", "started"), request()])
    advertise_nexus(server)
    server.client.deliver_workflow_cancellation.side_effect = None
    server.client.deliver_workflow_cancellation.return_value = {
        "delivered": False, "task_id": "task-1", "claim_released": True,
        "workflow_run_id": "run-1",
        "reason": "cancellation_waiting_for_service_operation", field: value,
    }
    worker = await server.worker(workflows=[CooperativeNexusCaller])
    assert await worker._run_workflow_task(nexus_claim()) is None
    assert server.trace == ["history", "history"]
    server.client.complete_workflow_task.assert_not_awaited()
    assert server.client.fail_workflow_task.await_args.kwargs["failure_reason"] == "workflow_task_aborted"


async def test_retained_nexus_delivery_replays_without_new_discovery_or_admission() -> None:
    server = ClaimServer(history=[
        _service_event("ServiceCallStarted", "started"), request(), marker(1, "service_operation"),
    ])
    worker = await server.worker(workflows=[CooperativeNexusCaller])
    commands = await worker._run_workflow_task(nexus_claim())
    assert commands is not None and len(commands) == 1 and commands[0]["type"] == "start_timer"
    server.client.deliver_workflow_cancellation.assert_not_awaited()
    server.client.fail_workflow_task.assert_not_awaited()


async def test_lost_nexus_delivery_ack_requires_original_canonical_marker() -> None:
    server = ClaimServer(history=[_service_event("ServiceCallStarted", "started"), request()])
    advertise_nexus(server)
    server.delivery_error = TimeoutError("lost after original commit")
    worker = await server.worker(workflows=[CooperativeNexusCaller])
    commands = await worker._run_workflow_task({**nexus_claim(), **LEASE_OVER})
    assert commands is not None and len(commands) == 1 and commands[0]["type"] == "start_timer"
    assert server.trace == ["history", "delivery", "history", "completion"]
    assert server.client.deliver_workflow_cancellation.await_count == 1
    server.client.fail_workflow_task.assert_not_awaited()


async def test_legacy_boolean_cannot_replace_canonical_cooperative_delivery() -> None:
    server = ClaimServer()
    worker = await server.worker()
    task = claimed_task()
    task["cancel_requested"] = True
    commands = await worker._run_workflow_task(task)
    assert commands is not None and commands[0]["type"] == "start_timer"
    assert server.trace == ["history", "delivery", "history", "completion"]


@pytest.mark.parametrize("error", [None, TimeoutError("not accepted"), ServerError(409, {"reason": "lease_expired"})])
async def test_ack_without_matching_marker_cannot_run_cleanup_or_complete(
    error: Exception | None,
) -> None:
    server = ClaimServer()
    server.commit_delivery = False
    server.delivery_error = error
    worker = await server.worker()
    assert await worker._run_workflow_task({**claimed_task(), **LEASE_OVER}) is None
    assert server.trace == ["history", "delivery", "history"]
    server.client.complete_workflow_task.assert_not_awaited()
    # Without a lease, the worker has no say in the task any more.
    lost = isinstance(error, ServerError) and error.reason() == "lease_expired"
    assert server.client.fail_workflow_task.await_count == (0 if lost else 1)


async def test_claim_loss_during_refresh_cannot_complete_or_fail_stale_attempt() -> None:
    server = ClaimServer()
    server.client.workflow_task_history.side_effect = [
        {"history_events": [request()], "next_history_page_token": None},
        ServerError(409, {"reason": "workflow_task_attempt_mismatch"}),
    ]
    worker = await server.worker()
    assert await worker._run_workflow_task(claimed_task()) is None
    server.client.complete_workflow_task.assert_not_awaited()
    server.client.fail_workflow_task.assert_not_awaited()


async def test_prior_commands_commit_before_a_successor_can_deliver() -> None:
    server = ClaimServer()
    worker = await server.worker(workflows=[PriorCommandsWorkflow])
    task = claimed_task()
    task.update(workflow_type="worker-cancellation-prior", arguments=serializer.envelope([], codec="avro"))
    commands = await worker._run_workflow_task(task)
    assert commands is not None and [command["type"] for command in commands] == ["upsert_memo"]
    server.client.deliver_workflow_cancellation.assert_not_awaited()
    assert server.trace == ["history", "completion"]


async def test_cold_replacement_replays_marker_without_redelivery() -> None:
    server = ClaimServer(history=[request(), marker(1, "timer")])
    worker = await server.worker()
    task = claimed_task(observed=False)
    task["history_events"] = deepcopy(server.history)
    commands = await worker._run_workflow_task(task)
    assert commands is not None and commands[0]["delay_seconds"] == 1
    server.client.deliver_workflow_cancellation.assert_not_awaited()
    assert server.trace == ["completion"]


async def test_a_request_that_comes_during_the_task_is_delivered_in_it() -> None:
    """For example while the task delivers the cancellation of a scope, and reads the history again."""
    server = ClaimServer()
    server.client.heartbeat_workflow_task.return_value = lease_ack(observed=True)
    worker = await server.worker()
    commands = await worker._run_workflow_task(claimed_task(observed=False) | {"history_events": [request()]})
    assert commands is not None
    assert [command["type"] for command in commands] == ["start_timer"]
    assert server.trace == ["delivery", "history", "completion"]
    server.client.fail_workflow_task.assert_not_awaited()


async def test_a_local_activity_that_ends_after_the_request_has_passed() -> None:
    server = ClaimServer(history=[])

    @activity.defn(name="work")
    async def work() -> str:
        server.history.append(request())
        server.client.heartbeat_workflow_task.return_value = lease_ack(observed=True)
        await asyncio.sleep(0.05)  # The worker's own renewals bring the request, and it goes on.
        return "its result"

    worker = await server.worker(activities=[work], heartbeat_interval=0.01)
    commands = await worker._run_workflow_task(claimed_task("local_activity", observed=False))
    assert commands is not None
    assert [command["type"] for command in commands] == ["record_local_activity", "complete_workflow"]
    server.client.deliver_workflow_cancellation.assert_not_awaited()


async def test_local_heartbeat_observation_does_not_become_an_activity_failure() -> None:
    server = ClaimServer(history=[])

    @activity.defn(name="work")
    async def work() -> str:
        server.history.append(request())
        await activity.context().heartbeat()
        raise AssertionError("local execution should have returned to canonical replay")

    server.client.heartbeat_workflow_task.side_effect = [lease_ack(), lease_ack(observed=True)]
    worker = await server.worker(activities=[work])
    commands = await worker._run_workflow_task(claimed_task("local_activity", observed=False))
    assert commands is not None and [command["type"] for command in commands] == ["start_timer"]
    server.client.fail_workflow_task.assert_not_awaited()


@pytest.mark.parametrize("field,value", [
    ("renewed", False), ("lease_owner", "replacement-worker"),
    ("workflow_task_attempt", 5), ("task_id", "replacement-task"),
])
async def test_active_local_lease_refusal_drops_work_without_delivery(
    field: str, value: Any,
) -> None:
    server = ClaimServer(history=[])
    abandoned = asyncio.Event()

    @activity.defn(name="work")
    async def work() -> None:
        ack = lease_ack(observed=True)
        ack[field] = value
        server.client.heartbeat_workflow_task.return_value = ack
        try:
            await asyncio.Event().wait()
        finally:
            abandoned.set()

    worker = await server.worker(activities=[work], heartbeat_interval=0.01)
    task = claimed_task("local_activity", observed=False)
    assert await asyncio.wait_for(worker._run_workflow_task(task), timeout=2) is None
    await asyncio.wait_for(abandoned.wait(), timeout=1)
    # One before the activity, and the one that was refused.
    assert server.client.heartbeat_workflow_task.await_count == 2
    assert "cancellation_request" not in task
    server.client.deliver_workflow_cancellation.assert_not_awaited()
    server.client.complete_workflow_task.assert_not_awaited()
    server.client.fail_workflow_task.assert_not_awaited()


async def test_shielded_local_cleanup_can_heartbeat_the_delivered_request() -> None:
    server = ClaimServer()
    cleanup: list[str] = []

    @activity.defn(name="cleanup")
    async def compensate(request_id: str) -> str:
        cleanup.append(request_id)
        await activity.context().heartbeat()
        return request_id

    server.client.heartbeat_workflow_task.return_value = lease_ack(observed=True)
    worker = await server.worker(workflows=[LocalCleanupWorkflow], activities=[compensate])
    task = claimed_task()
    task.update(workflow_type="worker-cancellation-local-cleanup", arguments=serializer.envelope([], codec="avro"))
    commands = await worker._run_workflow_task(task)
    assert cleanup == ["request-1"]
    assert commands is not None
    assert [command["type"] for command in commands] == ["record_local_activity", "complete_workflow"]
    assert server.client.deliver_workflow_cancellation.await_count == 1


async def test_a_shielded_local_call_runs_before_the_delivery_of_a_known_request() -> None:
    # sdk-python#654: the replay knows of the request, and the shield holds it back. A cleanup
    # after a scope took the cancellation is the same case.
    server = ClaimServer()
    cleanup: list[str] = []

    @activity.defn(name="cleanup")
    async def compensate(value: str) -> str:
        cleanup.append(value)
        await activity.context().heartbeat()
        return value

    server.client.heartbeat_workflow_task.return_value = lease_ack(observed=True)
    worker = await server.worker(workflows=[ShieldedLocalWorkflow], activities=[compensate])
    task = claimed_task()
    task.update(workflow_type="worker-cancellation-shielded-local", arguments=serializer.envelope([], codec="avro"))
    commands = await worker._run_workflow_task(task)
    assert cleanup == ["shielded"]
    assert commands is not None
    assert commands[0]["type"] == "record_local_activity"


async def test_worker_stop_drains_shielded_local_cleanup_within_its_grace_period() -> None:
    server = ClaimServer()
    entered = asyncio.Event()
    release = asyncio.Event()

    @activity.defn(name="cleanup")
    async def compensate(request_id: str) -> str:
        entered.set()
        await release.wait()
        await activity.context().heartbeat()
        return request_id

    worker = await server.worker(
        workflows=[LocalCleanupWorkflow], activities=[compensate], shutdown_timeout=1,
    )
    task = claimed_task()
    task.update(workflow_type="worker-cancellation-local-cleanup", arguments=serializer.envelope([], codec="avro"))
    execution = worker._track(worker._run_workflow_task(task))
    await asyncio.wait_for(entered.wait(), timeout=1)
    stopping = asyncio.create_task(worker.stop())
    await asyncio.sleep(0)
    assert worker._stop.is_set()
    release.set()
    commands = await asyncio.wait_for(execution, timeout=1)
    await asyncio.wait_for(stopping, timeout=1)
    assert commands is not None
    assert [command["type"] for command in commands] == ["record_local_activity", "complete_workflow"]
    server.client.deliver_workflow_cancellation.assert_awaited_once()
    server.client.fail_workflow_task.assert_not_awaited()
    server.client.deregister_worker_registration.assert_awaited_once()


@pytest.mark.parametrize("handler_kind", ["async", "sync"])
async def test_shutdown_timeout_abandons_cleanup_and_replacement_replays_original_delivery(
    handler_kind: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("durable_workflow.worker._REPORT_GRACE_SECONDS", 0.1)
    server = ClaimServer()
    entered = asyncio.Event()
    discarded = asyncio.Event()
    loop = asyncio.get_running_loop()
    release_thread = threading.Event()
    fenced_heartbeats: list[bool] = []

    @activity.defn(name="cleanup")
    async def compensate(request_id: str) -> object:
        assert request_id == "request-1"
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            with pytest.raises(LocalActivityExecutionAborted):
                await activity.context().heartbeat()
            fenced_heartbeats.append(True)
            discarded.set()
            return object()  # A late, unencodable result must never become an activity failure.

    @activity.defn(name="cleanup")
    def synchronous_compensation(request_id: str) -> object:
        assert request_id == "request-1"
        context = activity.context()
        assert context.info.worker_id == "cooperative-worker"
        loop.call_soon_threadsafe(entered.set)
        try:
            assert release_thread.wait(timeout=2)
            heartbeat = asyncio.run_coroutine_threadsafe(context.heartbeat(), loop)
            try:
                heartbeat.result(timeout=1)
            except LocalActivityExecutionAborted:
                fenced_heartbeats.append(True)
            else:
                fenced_heartbeats.append(False)
            return object()
        finally:
            loop.call_soon_threadsafe(discarded.set)

    worker = await server.worker(
        workflows=[LocalCleanupWorkflow],
        activities=[compensate if handler_kind == "async" else synchronous_compensation], shutdown_timeout=0.01,
    )
    task = claimed_task()
    task.update(workflow_type="worker-cancellation-local-cleanup", arguments=serializer.envelope([], codec="avro"))
    execution = worker._track(worker._run_workflow_task(task))
    await asyncio.wait_for(entered.wait(), timeout=1)
    original_history = deepcopy(server.history)
    heartbeats_before_stop = server.client.heartbeat_workflow_task.await_count
    stopping = worker.stop()
    try:
        # The registration stays while the thread of the activity still runs.
        with contextlib.nullcontext() if handler_kind == "async" else pytest.raises(
            RuntimeError, match="activity thread.*registration remains active",
        ):
            await asyncio.wait_for(stopping, timeout=1)
    finally:
        release_thread.set()
    await asyncio.wait_for(discarded.wait(), timeout=1)
    assert fenced_heartbeats == [True]
    assert server.client.heartbeat_workflow_task.await_count == heartbeats_before_stop
    assert execution.cancelled() or execution.result() is None
    assert server.history == original_history
    server.client.complete_workflow_task.assert_not_awaited()
    server.client.fail_workflow_task.assert_not_awaited()
    assert worker._registered is (handler_kind == "sync")

    replacement = ClaimServer(history=original_history, lease_owner="replacement-worker", workflow_task_attempt=5)
    cleanup_ids: list[str] = []

    @activity.defn(name="cleanup")
    async def resumed_cleanup(request_id: str) -> str:
        cleanup_ids.append(request_id)
        await activity.context().heartbeat()
        return request_id

    successor = await replacement.worker(workflows=[LocalCleanupWorkflow], activities=[resumed_cleanup])
    reclaimed = deepcopy(task)
    reclaimed["workflow_task_attempt"] = 5
    reclaimed["history_events"] = deepcopy(original_history)
    commands = await asyncio.wait_for(successor._run_workflow_task(reclaimed), timeout=1)
    assert cleanup_ids == ["request-1"]
    assert commands is not None
    assert [command["type"] for command in commands] == ["record_local_activity", "complete_workflow"]
    assert replacement.history == original_history
    replacement.client.deliver_workflow_cancellation.assert_not_awaited()
    replacement.client.fail_workflow_task.assert_not_awaited()
    assert replacement.client.complete_workflow_task.await_args.kwargs["lease_owner"] == "replacement-worker"
    assert replacement.client.complete_workflow_task.await_args.kwargs["workflow_task_attempt"] == 5


@pytest.mark.parametrize("began", [False, True])
async def test_what_ended_before_a_cancelled_local_activity_is_recorded(began: bool) -> None:
    server = ClaimServer(history=[])
    ran: list[str] = []

    @workflow.defn(name="worker-cancellation-two-locals")
    class TwoLocals:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            yield ctx.local_activity("work", ["first"])
            yield ctx.local_activity("work", ["second"])

    @activity.defn(name="work")
    async def work(name: str) -> str:
        ran.append(name)
        if name == ("second" if began else "first"):
            server.history.append(request())
            server.client.heartbeat_workflow_task.return_value = lease_ack(observed=True)
        if name == "second":
            await activity.context().heartbeat()
        elif not began:
            await asyncio.sleep(1.1)  # The worker asks again after a second.
        return name

    worker = await server.worker(workflows=[TwoLocals], activities=[work])
    task = claimed_task(observed=False)
    task.update(workflow_type="worker-cancellation-two-locals", arguments=serializer.envelope([], codec="avro"))
    checkpoint = server.client.checkpoint_cancellation_scope_prefix_on_claim
    checkpoint.side_effect = ServerError(409, {"reason": "task_not_leased"})
    assert await worker._run_workflow_task(task) is None
    assert ran == (["first", "second"] if began else ["first"])
    commands = checkpoint.await_args.kwargs["commands"]
    assert [command["type"] for command in commands] == ["record_local_activity"]
    assert serializer.decode_envelope(commands[0]["result"], codec="avro") == "first"
    server.client.deliver_workflow_cancellation.assert_not_awaited()


@pytest.mark.parametrize("notices", [True, False])
async def test_a_synchronous_local_activity_stops_at_its_heartbeat_or_ends(notices: bool) -> None:
    server = ClaimServer(history=[])
    entered = asyncio.Event()
    release = threading.Event()
    loop = asyncio.get_running_loop()

    @activity.defn(name="work")
    def work() -> str:
        loop.call_soon_threadsafe(entered.set)
        assert release.wait(timeout=2)
        try:
            activity.context().heartbeat_sync()
        except ActivityCancelled:
            assert activity.context().is_cancelled
            if notices:
                raise
        return "its result"

    worker = await server.worker(activities=[work])
    execution = worker._track(worker._run_workflow_task(claimed_task("local_activity", observed=False)))
    await asyncio.wait_for(entered.wait(), timeout=1)
    server.history.append(request())
    server.client.heartbeat_workflow_task.return_value = lease_ack(observed=True)
    release.set()
    commands = await asyncio.wait_for(execution, timeout=2)
    assert commands is not None
    if notices:
        # Nothing of it is recorded, and the workflow gets the cancellation at this very call.
        assert [command["type"] for command in commands] == ["start_timer"]
        assert server.client.deliver_workflow_cancellation.await_args.kwargs["call_kind"] == "local_activity"
    else:
        assert [command["type"] for command in commands] == ["record_local_activity", "complete_workflow"]
        server.client.deliver_workflow_cancellation.assert_not_awaited()
    server.client.fail_workflow_task.assert_not_awaited()
    await worker.stop()


@pytest.mark.parametrize("value", ["", None, {}, "not-a-page"])
async def test_invalid_or_missing_refresh_token_never_delivers(value: Any) -> None:
    server = ClaimServer()
    worker = await server.worker()
    task = claimed_task()
    task["cancellation_request"]["history_refresh_page_token"] = value
    assert await worker._run_workflow_task(task) is None
    server.client.deliver_workflow_cancellation.assert_not_awaited()
    server.client.complete_workflow_task.assert_not_awaited()


async def test_canonical_refresh_rejects_repeated_page_token() -> None:
    server = ClaimServer()
    server.client.workflow_task_history.side_effect = [{
        "history_events": [request()], "next_history_page_token": "opaque-first-page",
    }]
    worker = await server.worker()
    assert await worker._run_workflow_task(claimed_task()) is None
    assert server.client.workflow_task_history.await_count == 1
    server.client.deliver_workflow_cancellation.assert_not_awaited()
    server.client.complete_workflow_task.assert_not_awaited()


CANCELLATION_CAPABILITIES = {"cooperative_cancellation", "timeout_cleanup", "nexus_cooperative_cancellation"}


@activity.defn(name="only-an-activity")
def only_an_activity() -> None:
    pass


@pytest.mark.parametrize("options,named", [
    ({"workflows": [CancellationWorkflow]}, CANCELLATION_CAPABILITIES),
    ({"workflows": [CancellationWorkflow], "activities": [only_an_activity]}, CANCELLATION_CAPABILITIES),
    # The Server accepts a start with a cleanup time as soon as a worker of the queue names
    # timeout_cleanup, and this one has no workflow that could clean up.
    ({"activities": [only_an_activity]}, {"cooperative_cancellation"}),
])
async def test_a_worker_says_that_it_cancels_and_only_one_with_workflows_that_it_cleans_up(
    options: dict[str, Any], named: set[str],
) -> None:
    server = ClaimServer()
    await Worker(server.client, task_queue="queue", **options)._register()
    registration = server.client.register_worker.await_args.kwargs
    assert CANCELLATION_CAPABILITIES & set(registration["capabilities"]) == named
    assert CANCELLATION_CAPABILITIES & set(registration["capability_manifest"]) == named - {"cooperative_cancellation"}


@pytest.mark.parametrize("name", sorted(CANCELLATION_CAPABILITIES))
def test_a_cancellation_capability_is_nothing_to_set(name: str) -> None:
    with pytest.raises(ValueError, match=f"remove '{name}' from the worker's capabilities.*activity_processes=True"):
        Worker(ClaimServer().client, task_queue="queue", capabilities=[name])


def test_activity_processes_is_a_bool() -> None:
    with pytest.raises(ValueError, match="activity_processes must be a bool"):
        Worker(ClaimServer().client, task_queue="queue", activity_processes="yes")  # type: ignore[arg-type]
