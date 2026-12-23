from __future__ import annotations

import asyncio
import os
import shutil
import signal
import time
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import pytest
import pytest_asyncio

from durable_workflow import _activity_process, activity, serializer
from durable_workflow._activity_process import SupervisedCallback
from durable_workflow.client import Client
from durable_workflow.errors import ActivityCancelled, NonRetryableError, ServerError
from durable_workflow.retry_policy import TransportRetryPolicy
from durable_workflow.worker import Worker
from tests import slow_import_activity
from tests.test_activity_process import wait_for_exit, wait_for_file
from tests.test_activity_retry_info import inspect_activity_context
from tests.test_worker import compatible_cluster_info


def task(*args: Any) -> dict[str, Any]:
    return {"task_id": "remote-task", "activity_attempt_id": "attempt", "activity_type": "remote",
            "payload_codec": "avro", "arguments": serializer.envelope(list(args), codec="avro")}


def status() -> dict[str, Any]:
    return {"task_id": "remote-task", "activity_attempt_id": "attempt", "lease_owner": "owner",
            "can_continue": True, "cancel_requested": False, "reason": None, "heartbeat_recorded": False,
            "lease_expires_at": "2100-01-01T00:00:00Z", "deadlines": None, "worker_session": None}


def cancellation_status() -> dict[str, Any]:
    return {**status(), "can_continue": False, "cancel_requested": True, "reason": "activity_cancelled",
            "cancellation_acknowledgement": {"request_id": "original-request", "root_request_id": "root-request",
                                             "cleanup_deadline_at": "2100-01-01T00:00:00Z",
                                             "cancellation_history_event_id": "cancellation-event",
                                             "callback_state": "unknown"}}


def stop_receipt() -> dict[str, Any]:
    return {"task_id": "remote-task", "activity_attempt_id": "attempt", "lease_owner": "owner",
            "request_id": "original-request", "acknowledged": True, "duplicate": False, "reason": None,
            "heartbeat_recorded": False, "history_event_id": "receipt-event"}


def write_pid_marker(marker: str) -> None:
    target = Path(marker)
    pending = target.with_name(target.name + ".pending")
    pending.write_text(str(os.getpid()))
    pending.replace(target)


async def blocked_async(marker: str, heartbeat: bool = False) -> None:
    if heartbeat:
        await activity.context().heartbeat({"authored": True})
    write_pid_marker(marker)
    await asyncio.Event().wait()


def blocked_sync(marker: str, heartbeat: bool = False) -> None:
    if heartbeat:
        asyncio.run(activity.context().heartbeat({"authored": True}))
    write_pid_marker(marker)
    time.sleep(60)


def released_sync(marker: str) -> bytes:
    write_pid_marker(marker)
    while not Path(marker + ".release").exists():
        time.sleep(0.02)
    return b"late result"


async def typed_async() -> dict[str, Any]:
    await activity.context().heartbeat({"authored": True})
    return {"bytes": b"\x00\xff", "value": 42, "null": None, "task_id": activity.context().info.task_id}


def typed_sync() -> dict[str, Any]:
    return asyncio.run(typed_async())


async def application_failure(kind: str) -> None:
    if kind == "ValueError":
        raise ValueError("original")
    if kind == "NonRetryableError":
        raise NonRetryableError("original")
    raise ActivityCancelled()


async def make_owner(monkeypatch: pytest.MonkeyPatch) -> tuple[Worker, AsyncMock]:
    monkeypatch.delenv("DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", raising=False)
    client = AsyncMock(spec=Client)
    client.get_cluster_info.return_value = compatible_cluster_info(worker_protocol={
        "version": "1.20", "server_capabilities": {"cooperative_cancellation": True},
    })
    client.register_worker.return_value = {"registered": True}
    client.activity_task_status.return_value = status()
    client.heartbeat_activity_task.return_value = status()
    client.acknowledge_activity_cancellation.return_value = stop_receipt()
    worker = Worker(client, task_queue="queue", worker_id="owner", capabilities=["cooperative_cancellation"],
                    max_concurrent_activity_tasks=1)
    await worker._register()
    return worker, client


@pytest_asyncio.fixture
async def owner(monkeypatch: pytest.MonkeyPatch):  # type: ignore[no-untyped-def]
    worker, client = await make_owner(monkeypatch)
    try:
        yield worker, client
    finally:
        await worker.stop()


@pytest.mark.parametrize("reason", ["cancel", "replacement", "backend", "shutdown"])
@pytest.mark.parametrize("synchronous", [False, True])
@pytest.mark.parametrize("heartbeat", [False, True])
async def test_authority_loss_stops_and_joins_the_actual_callback_before_reporting(
    owner: Any, tmp_path: Path, reason: str, synchronous: bool, heartbeat: bool,
) -> None:
    worker, client = owner
    marker = tmp_path / "callback"
    worker.activities["remote"] = blocked_sync if synchronous else blocked_async
    execution = asyncio.create_task(worker._run_activity_task(task(str(marker), heartbeat)))
    await wait_for_file(marker)
    pid = int(marker.read_text())

    async def acknowledge(**options: Any) -> dict[str, Any]:
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)
        assert not worker._remote_activity_processes
        assert options == {"task_id": "remote-task", "activity_attempt_id": "attempt", "lease_owner": "owner",
                           "request_id": "original-request"}
        return stop_receipt()

    client.acknowledge_activity_cancellation.side_effect = acknowledge
    if reason == "cancel":
        client.activity_task_status.return_value = cancellation_status()
    elif reason == "replacement":
        client.activity_task_status.return_value = {**status(), "activity_attempt_id": "replacement"}
    elif reason == "backend":
        client.activity_task_status.side_effect = OSError("backend unavailable")
    else:
        worker._local_activity_shutdown.set()
    assert await asyncio.wait_for(execution, timeout=4.0) == "claim_aborted"
    await wait_for_exit(pid)
    assert not worker._remote_activity_processes
    assert worker._current_task_slots()["activity_available"] == 1
    assert client.heartbeat_activity_task.await_count == int(heartbeat)
    assert client.acknowledge_activity_cancellation.await_count == int(reason == "cancel")
    client.complete_activity_task.assert_not_awaited()
    client.fail_activity_task.assert_not_awaited()


async def test_shutdown_timeout_joins_the_remote_callback_before_returning(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    worker, client = await make_owner(monkeypatch)
    worker._shutdown_timeout = 0.01
    marker = tmp_path / "callback"
    worker.activities["remote"] = blocked_async
    execution = worker._track(worker._run_activity_task(task(str(marker))))
    await wait_for_file(marker)
    pid = int(marker.read_text())
    stopping = worker.stop()
    with pytest.raises(RuntimeError, match="deadline exhausted.*registration.*unconfirmed") as failed:
        await asyncio.wait_for(stopping, timeout=4.0)
    await wait_for_exit(pid)
    assert execution.cancelled() or execution.result() == "claim_aborted"
    assert not worker._remote_activity_processes
    assert worker._registered
    client.deregister_worker_registration.assert_not_awaited()
    with pytest.raises(RuntimeError) as repeated:
        await worker.stop()
    assert repeated.value is failed.value
    client.complete_activity_task.assert_not_awaited()
    client.fail_activity_task.assert_not_awaited()


@pytest.mark.parametrize("synchronous", [False, True])
async def test_authored_heartbeat_stays_on_owner_loop_and_preserves_typed_result(owner: Any, synchronous: bool) -> None:
    worker, client = owner
    loop = asyncio.get_running_loop()
    observed_loops = []

    async def heartbeat(**kwargs: Any) -> dict[str, Any]:
        observed_loops.append(asyncio.get_running_loop())
        assert kwargs["details"] == {"authored": True}
        return status()

    client.heartbeat_activity_task.side_effect = heartbeat
    worker.activities["remote"] = typed_sync if synchronous else typed_async
    assert await worker._run_activity_task(task()) == "completed"
    assert observed_loops == [loop]
    assert client.complete_activity_task.await_args.kwargs["result"] == {
        "bytes": b"\x00\xff", "value": 42, "null": None, "task_id": "remote-task",
    }
    assert not worker._remote_activity_processes
    client.acknowledge_activity_cancellation.assert_not_awaited()
    client.fail_activity_task.assert_not_awaited()


@pytest.mark.parametrize("configured", [False, True])
async def test_supervised_worker_preserves_received_context(owner: Any, configured: bool) -> None:
    worker, client = owner
    worker.activities["remote"] = inspect_activity_context
    work = task()
    if configured:
        work.update(attempt_number=3, workflow_id="0", run_id="017", activity_execution_id="execution-017",
                    retry_policy={"max_attempts": 3, "future": [True, None]})
    assert await worker._run_activity_task(work) == "completed"
    client.fail_activity_task.assert_not_awaited()
    assert client.complete_activity_task.await_args.kwargs["result"] == {
        "workflow_id": "0" if configured else None, "run_id": "017" if configured else None,
        "activity_execution_id": "execution-017" if configured else None,
        "attempt": 3 if configured else 1, "policy_provided": configured,
        "policy": {"max_attempts": 3, "future": [True, None]} if configured else None,
        "maximum": 3 if configured else None, "unlimited": False, "last": True if configured else None,
    }
    assert not worker._remote_activity_processes


@pytest.mark.parametrize("field", ["lease", "heartbeat", "start_to_close", "schedule_to_close", "session", "malformed"])
async def test_invalid_or_elapsed_observed_bounds_prevent_callback_start(owner: Any, field: str) -> None:
    worker, client = owner
    reply = deepcopy(status())
    expired = "2000-01-01T00:00:00Z"
    if field == "lease":
        reply["lease_expires_at"] = expired
    elif field == "malformed":
        reply["deadlines"] = "invalid"
    elif field == "session":
        reply["worker_session"] = {"status": "active", "lease_owner": "owner",
                                   "lease_expires_at": expired, "ttl_expires_at": "2100-01-01T00:00:00Z"}
    else:
        reply["deadlines"] = {field: expired}
    client.activity_task_status.return_value = reply
    callback = AsyncMock()
    worker.activities["remote"] = callback
    assert await worker._run_activity_task(task()) == "claim_aborted"
    callback.assert_not_awaited()
    client.acknowledge_activity_cancellation.assert_not_awaited()
    client.complete_activity_task.assert_not_awaited()
    client.fail_activity_task.assert_not_awaited()


@pytest.mark.parametrize("kind", ["ValueError", "NonRetryableError", "ActivityCancelled"])
async def test_genuine_application_failure_preserves_classification(owner: Any, kind: str) -> None:
    worker, client = owner
    worker.activities["remote"] = application_failure
    outcome = await worker._run_activity_task(task(kind))
    assert outcome in {"failed", "failed_non_retryable", "cancelled"}
    report = client.fail_activity_task.await_args.kwargs
    assert report["failure_type"] == kind
    assert report["non_retryable"] is (kind != "ValueError")
    assert report["failure_class"].endswith("." + kind)
    assert "application_failure" in report["stack_trace"]
    client.complete_activity_task.assert_not_awaited()


@pytest.mark.parametrize("refusal", ["refused", "unproved"])
async def test_stop_receipt_failure_never_becomes_result_or_failure(owner: Any, tmp_path: Path, refusal: str) -> None:
    worker, client = owner
    marker = tmp_path / "callback"
    worker.activities["remote"] = blocked_async
    execution = asyncio.create_task(worker._run_activity_task(task(str(marker))))
    await wait_for_file(marker)
    if refusal == "refused":
        client.acknowledge_activity_cancellation.side_effect = ServerError(409, {"reason": "request_mismatch"})
    else:
        client.acknowledge_activity_cancellation.return_value = {**stop_receipt(), "acknowledged": False}
    client.activity_task_status.return_value = cancellation_status()
    assert await asyncio.wait_for(execution, timeout=4.0) == "claim_aborted"
    await wait_for_exit(int(marker.read_text()))
    client.acknowledge_activity_cancellation.assert_awaited_once()
    client.complete_activity_task.assert_not_awaited()
    client.fail_activity_task.assert_not_awaited()


async def test_dead_supervisor_retains_capacity_and_never_reports_stop(owner: Any, tmp_path: Path) -> None:
    worker, client = owner
    marker = tmp_path / "callback"
    worker.activities["remote"] = released_sync
    execution = asyncio.create_task(worker._run_activity_task(task(str(marker))))
    await wait_for_file(marker)
    callback = next(iter(worker._remote_activity_processes))
    pid = int(marker.read_text())
    try:
        callback._supervisor.kill()
        assert await asyncio.wait_for(execution, timeout=4.0) == "claim_aborted"
        os.kill(pid, 0)
        assert callback.stopped is False
        assert worker._current_task_slots()["activity_available"] == 0
        poller = asyncio.create_task(worker._poll_activity_tasks())
        try:
            await asyncio.sleep(0.1)
            client.poll_activity_task.assert_not_awaited()
        finally:
            poller.cancel()
            with pytest.raises(asyncio.CancelledError):
                await poller
        client.acknowledge_activity_cancellation.assert_not_awaited()
        client.complete_activity_task.assert_not_awaited()
        client.fail_activity_task.assert_not_awaited()
        with pytest.raises(RuntimeError, match="unconfirmed remote callback stop.*registration remains active"):
            await worker._shutdown()
        assert worker._registered is True
        client.deregister_worker_registration.assert_not_awaited()
    finally:
        Path(str(marker) + ".release").touch()
        await wait_for_exit(pid)
        shutil.rmtree(callback.directory, ignore_errors=True)
        # The test performs external recovery after proving the worker cannot
        # confirm stop. Release this synthetic state only after the process dies.
        worker._remote_activity_processes.discard(callback)


@pytest.mark.skipif(os.name != "posix", reason="POSIX process signals")
async def test_a_result_survives_a_supervisor_that_exits_late(owner: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    worker, client = owner
    worker.activities["remote"] = typed_async
    monkeypatch.setattr(_activity_process, "_CLOSE_JOIN_TIMEOUT", 0.1)
    send = SupervisedCallback._send
    supervisors: list[int] = []

    async def busy_host(self: SupervisedCallback, message: bytes) -> None:
        if message == b"F":
            supervisors.append(self._supervisor.pid or 0)
            os.kill(supervisors[0], signal.SIGSTOP)
        await send(self, message)

    monkeypatch.setattr(SupervisedCallback, "_send", busy_host)
    try:
        assert await asyncio.wait_for(worker._run_activity_task(task()), timeout=10.0) == "completed"
        client.complete_activity_task.assert_awaited_once()
        assert worker._current_task_slots()["activity_available"] == 1
    finally:
        os.kill(supervisors[0], signal.SIGCONT)
    await wait_for_exit(supervisors[0])


@pytest.mark.skipif(os.name != "posix", reason="POSIX process signals")
async def test_a_late_stop_gives_the_slot_back(owner: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    worker, client = owner
    marker = tmp_path / "callback"
    worker.activities["remote"] = blocked_async
    monkeypatch.setattr(_activity_process, "_CLOSE_JOIN_TIMEOUT", 0.1)
    monkeypatch.setattr(_activity_process, "_STOP_TIMEOUT", 0.1)
    execution = asyncio.create_task(worker._run_activity_task(task(str(marker))))
    await wait_for_file(marker)
    supervisor = next(iter(worker._remote_activity_processes))._supervisor.pid
    os.kill(supervisor, signal.SIGSTOP)
    try:
        client.activity_task_status.return_value = cancellation_status()
        assert await asyncio.wait_for(execution, timeout=10.0) == "claim_aborted"
        assert worker._current_task_slots()["activity_available"] == 0
        client.acknowledge_activity_cancellation.assert_not_awaited()
    finally:
        os.kill(supervisor, signal.SIGCONT)
    await wait_for_exit(int(marker.read_text()))
    for _ in range(100):
        if client.acknowledge_activity_cancellation.await_count:
            break
        await asyncio.sleep(0.05)
    assert worker._current_task_slots()["activity_available"] == 1
    client.acknowledge_activity_cancellation.assert_awaited_once()
    client.complete_activity_task.assert_not_awaited()


async def test_registration_refuses_nonimportable_cooperative_handler_before_claiming(owner: Any) -> None:
    _, client = owner

    @activity.defn(name="not-importable")
    async def callback() -> None:
        pass

    client.register_worker.reset_mock()
    worker = Worker(client, task_queue="queue", worker_id="unsupported-owner", activities=[callback],
                    capabilities=["cooperative_cancellation"])
    with pytest.raises(RuntimeError, match="unsupported-owner.*not-importable.*spawn-compatible"):
        await worker._register()
    client.register_worker.assert_not_awaited()
    client.poll_activity_task.assert_not_awaited()


async def test_client_observation_keeps_worker_credentials_namespace_and_fence(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", "1.20")
    async with Client("http://runtime.test", control_token="control", worker_token="worker", namespace="ns") as client:
        reply = httpx.Response(200, json=status(), request=httpx.Request("POST", "http://runtime.test"))
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=reply) as send:
            assert await client.activity_task_status(
                task_id="remote-task", activity_attempt_id="attempt", lease_owner="owner",
            ) == status()
        headers = send.await_args.kwargs["headers"]
        assert headers["Authorization"] == "Bearer worker"
        assert headers["X-Namespace"] == "ns"
        assert headers["X-Durable-Workflow-Protocol-Version"] == "1.20"
        assert send.await_args.kwargs["json"] == {"activity_attempt_id": "attempt", "lease_owner": "owner"}


async def test_client_observation_refuses_previous_protocol_before_io(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", "1.19")
    async with Client("http://runtime.test") as client:
        with (patch.object(client._http, "request", new_callable=AsyncMock) as send,
              pytest.raises(ValueError, match="1.20")):
            await client.activity_task_status(task_id="task", activity_attempt_id="attempt", lease_owner="owner")
        send.assert_not_awaited()


async def test_client_observation_bounds_the_total_retry_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", "1.20")
    retry = TransportRetryPolicy(initial_backoff_seconds=100, max_backoff_seconds=100, jitter=False)
    async with Client("http://runtime.test", retry_policy=retry) as client:
        refused = httpx.Response(503, json={"reason": "backend_unavailable"},
                                 request=httpx.Request("POST", "http://runtime.test"))
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=refused) as send:
            started = asyncio.get_running_loop().time()
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(client.activity_task_status(
                    task_id="task", activity_attempt_id="attempt", lease_owner="owner",
                ), timeout=7)
            assert asyncio.get_running_loop().time() - started < 6
        send.assert_awaited_once()


def write_ran_marker(marker: str) -> None:
    Path(marker).write_text("ran")


@pytest.mark.parametrize("value", [0, -5, float("nan"), float("inf"), True])
def test_activity_spawn_timeout_must_be_positive_and_finite(monkeypatch: pytest.MonkeyPatch, value: float) -> None:
    monkeypatch.delenv("DURABLE_WORKFLOW_ACTIVITY_SPAWN_TIMEOUT", raising=False)
    worker = Worker(AsyncMock(spec=Client), task_queue="queue")
    assert worker.activity_spawn_timeout == 30.0
    with pytest.raises(ValueError, match="activity_spawn_timeout must be a positive, finite number of seconds"):
        worker.activity_spawn_timeout = value
    worker.activity_spawn_timeout = 60
    assert worker.activity_spawn_timeout == 60.0


@pytest.mark.parametrize(("raw", "expected"), [("45", 45.0), (" 2.5 ", 2.5), ("", 30.0)])
def test_activity_spawn_timeout_reads_the_environment(
    monkeypatch: pytest.MonkeyPatch, raw: str, expected: float,
) -> None:
    monkeypatch.setenv("DURABLE_WORKFLOW_ACTIVITY_SPAWN_TIMEOUT", raw)
    assert Worker(AsyncMock(spec=Client), task_queue="queue").activity_spawn_timeout == expected


@pytest.mark.parametrize("raw", ["soon", "0", "-1", "nan", "inf"])
async def test_malformed_activity_spawn_timeout_environment_refuses_to_run(
    monkeypatch: pytest.MonkeyPatch, raw: str,
) -> None:
    monkeypatch.setenv("DURABLE_WORKFLOW_ACTIVITY_SPAWN_TIMEOUT", raw)
    worker = Worker(AsyncMock(spec=Client), task_queue="queue")
    with pytest.raises(ValueError, match="DURABLE_WORKFLOW_ACTIVITY_SPAWN_TIMEOUT must be a positive, finite"):
        worker._begin_run()


async def test_missed_spawn_readiness_releases_the_claim_as_retryable_worker_lost(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    # sdk-python#388: a callback that misses the readiness wait on a busy host
    # is stopped and joined. The claim is released for a retry, not failed.
    worker, client = await make_owner(monkeypatch)
    worker.activity_spawn_timeout = 0.001
    marker = tmp_path / "ran"
    worker.activities["remote"] = write_ran_marker
    try:
        assert await worker._run_activity_task(task(str(marker))) == "failed"
        client.fail_activity_task.assert_awaited_once()
        report = client.fail_activity_task.await_args.kwargs
        assert report["task_id"] == "remote-task"
        assert report["activity_attempt_id"] == "attempt"
        assert report["lease_owner"] == "owner"
        assert report["failure_type"] == "worker_lost"
        assert report["non_retryable"] is False
        assert report["details"] == {"reason": "worker_lost", "cause": "activity_spawn_readiness_timeout"}
        assert "spawn readiness within 0.001s" in report["message"]
        assert "activity_spawn_timeout" in report["message"]
        client.complete_activity_task.assert_not_awaited()
        assert not marker.exists()
        # The stopped callback gives its capacity back.
        assert not worker._remote_activity_processes
        assert worker._current_task_slots()["activity_available"] == 1
    finally:
        await worker.stop()


@pytest.mark.parametrize("ends", ["result", "failure"])
@pytest.mark.parametrize("refusal", ["cancelled", "run_closed"])
async def test_a_callback_that_ends_without_noticing_its_cancellation_is_acknowledged(
    owner: Any, ends: str, refusal: str,
) -> None:
    worker, client = owner
    worker.activities["remote"] = typed_async if ends == "result" else application_failure
    send = client.complete_activity_task if ends == "result" else client.fail_activity_task

    async def refuse(**_: Any) -> None:
        # The run was cancelled after the last look at the claim.
        closed = {**status(), "can_continue": False, "cancel_requested": False, "reason": "run_closed"}
        client.activity_task_status.return_value = cancellation_status() if refusal == "cancelled" else closed
        raise ServerError(409, {"reason": "stale_attempt", "recorded": False, "task_id": "remote-task",
                                "activity_attempt_id": "attempt", "activity_status": "cancelled"})

    send.side_effect = refuse
    await worker._run_activity_task(task() if ends == "result" else task("ValueError"))

    assert send.await_count == 1
    assert not worker._returned_remote_callbacks
    if refusal == "cancelled":
        client.acknowledge_activity_cancellation.assert_awaited_once_with(
            task_id="remote-task", activity_attempt_id="attempt", lease_owner="owner", request_id="original-request",
        )
    else:
        client.acknowledge_activity_cancellation.assert_not_awaited()


async def test_an_accepted_outcome_needs_no_acknowledgement(owner: Any) -> None:
    worker, client = owner
    worker.activities["remote"] = typed_async
    client.complete_activity_task.return_value = {"recorded": True}

    assert await worker._run_activity_task(task()) == "completed"
    assert not worker._returned_remote_callbacks
    client.acknowledge_activity_cancellation.assert_not_awaited()


async def test_shutdown_during_a_slow_start_aborts_without_waiting_for_readiness(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker, client = await make_owner(monkeypatch)
    worker.activity_spawn_timeout = 120
    worker.activities["remote"] = slow_import_activity.stalled_import_activity
    # Only spawned children import the handler module after this, and stall.
    monkeypatch.setenv(slow_import_activity.STALL_ENV, "60")
    try:
        execution = asyncio.create_task(worker._run_activity_task(task()))
        while not worker._remote_activity_processes:
            await asyncio.sleep(0.001)
        callback = next(iter(worker._remote_activity_processes))
        await asyncio.sleep(0.5)
        assert not execution.done()
        worker._local_activity_shutdown.set()
        assert await asyncio.wait_for(execution, timeout=15.0) == "claim_aborted"
        # The cancelled start joined its supervisor cleanly, so the slot returns.
        assert callback.stopped is True
        assert not worker._remote_activity_processes
        client.fail_activity_task.assert_not_awaited()
        client.complete_activity_task.assert_not_awaited()
    finally:
        await worker.stop()


def late_result(marker: str) -> str:
    write_pid_marker(marker)
    time.sleep(2.5)
    return "done"


NO_ANSWERS = [httpx.ReadTimeout("slow"), TimeoutError(), ServerError(503, {"reason": "storage_unavailable"}),
              ServerError(401, {"reason": "unauthorized"})]


@pytest.mark.parametrize("no_answer", NO_ANSWERS, ids=["timeout", "budget", "storage", "token"])
async def test_an_activity_outlasts_an_outage_of_the_server(
    owner: Any, tmp_path: Path, no_answer: Exception, caplog: pytest.LogCaptureFixture,
) -> None:
    worker, client = owner
    marker = tmp_path / "callback"
    worker.activities["remote"] = late_result
    client.complete_activity_task.return_value = {"recorded": True}
    execution = asyncio.create_task(worker._run_activity_task(task(str(marker))))
    await wait_for_file(marker)
    client.activity_task_status.side_effect = no_answer

    assert await asyncio.wait_for(execution, timeout=20.0) == "completed"
    client.complete_activity_task.assert_awaited_once()
    client.acknowledge_activity_cancellation.assert_not_awaited()
    # One line for the whole outage, however many checks it cost.
    assert caplog.text.count("which goes on while its claim lasts") == 1


async def test_an_outage_longer_than_the_claim_stops_the_activity(owner: Any, tmp_path: Path) -> None:
    worker, client = owner
    marker = tmp_path / "callback"
    worker.activities["remote"] = blocked_async
    ends = datetime.now(timezone.utc) + timedelta(seconds=4)
    client.activity_task_status.return_value = {**status(), "lease_expires_at": ends.isoformat()}
    execution = asyncio.create_task(worker._run_activity_task(task(str(marker))))
    await wait_for_file(marker)
    client.activity_task_status.side_effect = [httpx.ReadTimeout("slow")] * 20 + [cancellation_status()]
    with patch("durable_workflow.worker._STOP_CONFIRMATION_SECONDS", 0.0):
        assert await asyncio.wait_for(execution, timeout=20.0) == "claim_aborted"
    assert datetime.now(timezone.utc) >= ends
    await wait_for_exit(int(marker.read_text()))
    client.complete_activity_task.assert_not_awaited()


async def test_the_stop_confirmation_outlasts_an_outage(owner: Any, tmp_path: Path) -> None:
    worker, client = owner
    marker = tmp_path / "callback"
    worker.activities["remote"] = blocked_async
    execution = asyncio.create_task(worker._run_activity_task(task(str(marker))))
    await wait_for_file(marker)
    client.activity_task_status.side_effect = [cancellation_status(), httpx.ReadTimeout("slow"), cancellation_status()]
    client.acknowledge_activity_cancellation.side_effect = [
        ServerError(503, {"reason": "storage_unavailable"}), TimeoutError(), stop_receipt(),
    ]
    assert await asyncio.wait_for(execution, timeout=20.0) == "claim_aborted"
    assert client.acknowledge_activity_cancellation.await_count == 3
