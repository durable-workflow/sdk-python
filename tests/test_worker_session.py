from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import pytest
import pytest_asyncio

from durable_workflow import Client, Worker, WorkerSessionOptions
from durable_workflow.errors import ServerError
from durable_workflow.worker_session import WorkerSession
from durable_workflow.workflow import ScheduleActivity, commands_to_server_commands


def test_options_are_canonical_and_validate_bounds() -> None:
    options = WorkerSessionOptions(
        session_id="  render  ",
        queue="gpu",
        requirements=(" gpu:l4 ", "gpu:l4"),
        max_concurrent_activities=2,
    )
    assert options.to_wire() == {
        "session_id": "render",
        "queue": "gpu",
        "requirements": ["gpu:l4"],
        "lease_seconds": 120,
        "ttl_seconds": 1800,
        "max_concurrent_activities": 2,
        "create_if_missing": True,
        "allow_reacquire_after_failure": True,
    }
    for invalid in ("", " \t"):
        with pytest.raises(ValueError, match="session id"):
            WorkerSessionOptions(invalid)
    with pytest.raises(ValueError, match="positive"):
        WorkerSessionOptions("render", lease_seconds=0)
    with pytest.raises(ValueError, match="non-empty"):
        WorkerSessionOptions("render", requirements=(" ",))


def test_activity_command_carries_session_routing_in_both_encoding_paths() -> None:
    options = WorkerSessionOptions("render", requirements=("gpu:l4",))
    command = ScheduleActivity("render.frame", [{"frame": 1}], worker_session=options)
    assert command.to_server_command("gpu")["worker_session"] == options.to_wire()
    assert commands_to_server_commands([command], "gpu")[0]["worker_session"] == options.to_wire()


@pytest.mark.asyncio
async def test_client_session_verbs_use_worker_auth_and_canonical_paths() -> None:
    client = Client("https://server.example", worker_token="worker-only", namespace="ns")
    options = WorkerSessionOptions("render/one")
    with patch.object(client, "_request", new_callable=AsyncMock, return_value={"outcome": "ok"}) as request:
        await client.create_worker_session("worker-1", options)
        await client.renew_worker_session("worker-1", options.session_id, 180)
        await client.close_worker_session("worker-1", options.session_id, "shutdown")
    assert request.await_count == 3
    assert request.await_args_list[0].args == ("POST", "/worker/sessions")
    assert request.await_args_list[0].kwargs == {
        "worker": True, "json": {"worker_id": "worker-1", **options.to_wire()}
    }
    assert request.await_args_list[1].args == ("POST", "/worker/sessions/render%2Fone/heartbeat")
    assert request.await_args_list[1].kwargs["json"]["lease_seconds"] == 180
    assert request.await_args_list[2].args == ("DELETE", "/worker/sessions/render%2Fone")
    assert request.await_args_list[2].kwargs["json"] == {"worker_id": "worker-1", "reason": "shutdown"}
    with pytest.raises(ValueError, match="positive"):
        await client.renew_worker_session("worker-1", "render", 0)
    await client.aclose()


@pytest.mark.asyncio
async def test_a_session_that_the_user_closes_does_not_go_to_the_next_worker() -> None:
    async with Client("https://server.example", worker_token="worker-only", namespace="ns") as client:
        with patch.object(client, "_request", new_callable=AsyncMock, return_value={"outcome": "closed"}) as request:
            await client.close_worker_session("worker-1", "render")
            await WorkerSession(client, "worker-1", WorkerSessionOptions("render")).close()
    assert [call.kwargs["json"]["reason"] for call in request.await_args_list] == ["closed_by_activity"] * 2


@pytest.mark.asyncio
async def test_worker_session_lifecycle_and_shutdown_are_idempotent() -> None:
    client = Client("https://server.example", worker_token="worker-only", namespace="ns")
    worker = Worker(client, task_queue="gpu", worker_id="holder-1")
    options = WorkerSessionOptions("render", queue="gpu")
    session = worker.worker_session(options)
    assert worker.worker_session(options) is session
    assert worker._current_task_slots()["session_available"] == worker.max_concurrent_worker_sessions

    with (
        patch.object(client, "create_worker_session", new_callable=AsyncMock, return_value={"outcome": "created"}),
        patch.object(
            client, "renew_worker_session", new_callable=AsyncMock, return_value={"outcome": "renewed"}
        ) as renew,
        patch.object(
            client, "close_worker_session", new_callable=AsyncMock, return_value={"outcome": "closed"}
        ) as close,
    ):
        assert (await session.create())["outcome"] == "created"
        assert worker._current_task_slots()["session_available"] == worker.max_concurrent_worker_sessions - 1
        assert (await session.renew(180))["outcome"] == "renewed"
        renew.assert_awaited_once_with("holder-1", "render", 180)
        await worker.stop()
        await worker.stop()
        assert (await session.close())["outcome"] == "closed"
        close.assert_awaited_once_with("holder-1", "render", "worker_shutdown")
        assert worker._current_task_slots()["session_available"] == worker.max_concurrent_worker_sessions
        with pytest.raises(RuntimeError, match="closed"):
            await session.renew()

    await client.aclose()


@pytest.mark.asyncio
async def test_claimed_session_is_tracked_and_closed_without_explicit_create() -> None:
    client = Client("https://server.example", worker_token="worker-only", namespace="ns")
    worker = Worker(client, task_queue="gpu", worker_id="replacement-holder")
    worker._track_worker_session_from_task({
        "task_id": "task", "run_id": "run", "activity_attempt_id": "attempt",
        "worker_session": {
            "session_id": "render",
            "queue": "gpu",
            "requirements": ["gpu:l4"],
        }
    })
    session = worker.worker_session(WorkerSessionOptions("render", queue="gpu", requirements=("gpu:l4",)))
    assert session.active
    assert session.rebuild_required_after_holder_loss()
    with patch.object(
        client, "close_worker_session", new_callable=AsyncMock, return_value={"outcome": "closed"}
    ) as close:
        await worker.stop()
    close.assert_awaited_once_with("replacement-holder", "render", "worker_shutdown")
    await client.aclose()


class SessionServer:
    """Answers for one session whose lease lasts for a second."""

    def __init__(self) -> None:
        self.renewals: list[float] = []
        self.looked_at: list[str] = []
        self.ended: set[str] = set()
        self.continued: set[str] = set()
        self.refusals: list[Exception] = []  # the answers to the next renewals

    async def renew(self, worker_id: str, session_id: str, lease_seconds: int) -> dict[str, Any]:
        if self.refusals:
            raise self.refusals.pop(0)
        self.renewals.append(time.monotonic())
        return {"outcome": "heartbeat_recorded"}

    async def status(self, *, task_id: str, activity_attempt_id: str, lease_owner: str) -> dict[str, Any]:
        self.looked_at.append(task_id)
        workflow = task_id.split("/")[0]
        if workflow == "pruned":
            raise ServerError(404, {"reason": "task_not_found"})
        if workflow == "replaced":
            raise ServerError(409, {"reason": "stale_attempt"})
        if workflow == "silent":
            raise ServerError(503, {"reason": "storage_unavailable"})
        reason = "completed" if workflow in self.ended else "continued" if workflow in self.continued else None
        return {"run_closed_reason": reason, "run_closed_at": None if reason is None else "2027-01-01T00:00:00Z"}


def used_by(task_id: str) -> dict[str, Any]:
    return {"task_id": task_id, "run_id": "run", "workflow_id": task_id.split("/")[0], "activity_attempt_id": "attempt",
            "worker_session": {"session_id": "render", "lease_seconds": 1}}


@pytest_asyncio.fixture
async def kept() -> AsyncIterator[tuple[Worker, SessionServer]]:
    server = SessionServer()
    client = AsyncMock(spec=Client)
    client.renew_worker_session.side_effect = server.renew
    client.activity_task_status.side_effect = server.status
    worker = Worker(client, task_queue="gpu", worker_id="holder")
    yield worker, server
    for session in worker._worker_sessions.values():
        session._stop_keeping()


async def test_a_session_is_kept_while_its_workflow_is_open_and_not_longer(kept: tuple[Worker, SessionServer]) -> None:
    worker, server = kept
    worker._track_worker_session_from_task(used_by("order/1"))
    worker._track_worker_session_from_task(used_by("order/2"))
    await asyncio.sleep(1.2)
    assert len(server.renewals) >= 3
    assert set(server.looked_at) == {"order/2"}
    assert worker._current_task_slots()["session_available"] == 9
    server.ended.add("order")
    await asyncio.sleep(0.4)
    renewed = len(server.renewals)
    await asyncio.sleep(0.5)
    assert len(server.renewals) == renewed
    # Its slot is free, and the worker forgets it with the next one.
    assert worker._current_task_slots()["session_available"] == 10
    other = used_by("another/1")
    other["worker_session"]["session_id"] = "another"
    worker._track_worker_session_from_task(other)
    assert list(worker._worker_sessions) == ["another"]


async def test_a_session_that_several_workflows_use_is_kept_for_the_last_one(
    kept: tuple[Worker, SessionServer],
) -> None:
    worker, server = kept
    for workflow in ("one", "pruned", "two", "three"):
        worker._track_worker_session_from_task(used_by(f"{workflow}/1"))
    server.ended.add("one")
    await asyncio.sleep(0.4)
    server.looked_at.clear()
    await asyncio.sleep(0.6)
    # One open workflow is enough to know.
    assert set(server.looked_at) == {"two/1"}
    assert worker._worker_sessions["render"].active


@pytest.mark.parametrize("workflow", ["continued", "replaced", "silent"])
async def test_a_session_is_kept_if_the_workflow_goes_on_or_the_answer_does_not_say_that_it_ended(
    kept: tuple[Worker, SessionServer], workflow: str,
) -> None:
    worker, server = kept
    server.continued.add("continued")
    worker._track_worker_session_from_task(used_by(f"{workflow}/1"))
    await asyncio.sleep(0.9)
    assert len(server.renewals) >= 2
    # The next run's activity takes the place of the old one's.
    worker._track_worker_session_from_task(used_by(f"{workflow}/2"))
    server.looked_at.clear()
    await asyncio.sleep(0.4)
    assert set(server.looked_at) == {f"{workflow}/2"}


@pytest.mark.parametrize("no_answer", [
    ServerError(503, {"reason": "storage_unavailable"}), httpx.ConnectError("refused"), httpx.ReadTimeout("late"),
], ids=["503", "refused", "timeout"])
async def test_a_renewal_without_an_answer_is_repeated(
    kept: tuple[Worker, SessionServer], no_answer: Exception,
) -> None:
    worker, server = kept
    server.refusals = [no_answer] * 2
    worker._track_worker_session_from_task(used_by("order/1"))
    await asyncio.sleep(1.1)
    assert server.renewals and not server.refusals
    assert worker._worker_sessions["render"].active


@pytest.mark.parametrize(("status", "reason"), [
    (409, "session_not_active"), (409, "session_owner_mismatch"), (404, "session_not_found"),
    (409, "stale_worker_registration"), (412, "worker_not_registered"),
])
async def test_the_servers_refusal_ends_the_renewals(
    kept: tuple[Worker, SessionServer], status: int, reason: str, caplog: pytest.LogCaptureFixture,
) -> None:
    worker, server = kept
    server.refusals = [ServerError(status, {"reason": reason})]
    worker._track_worker_session_from_task(used_by("order/1"))
    await asyncio.sleep(0.8)
    assert not server.renewals and not server.refusals
    assert not worker._worker_sessions["render"].active
    # A session that is over is no reason for a warning.
    assert bool(caplog.records) is (reason not in ("session_not_active", "session_not_found"))
    # The next activity gets a session again.
    worker._track_worker_session_from_task(used_by("order/2"))
    await asyncio.sleep(0.4)
    assert server.renewals and worker._worker_sessions["render"].active
