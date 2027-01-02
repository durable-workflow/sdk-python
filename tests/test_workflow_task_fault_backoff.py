"""Worker backoff after a workflow-task fault (server#1500, .github#534).

A Server re-creates a faulted workflow task at once. After reporting a fault
the worker holds that run's re-delivered task for ``min(5 s, 1 s * 2**(n - 1))``
plus jitter before running it. A hold uses one of the worker's workflow slots
and keeps the lease renewed until the task runs. A successful completion
resets the run.
"""
from __future__ import annotations

import asyncio
import dataclasses
import time
from collections.abc import Generator
from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import Client, Worker, serializer, workflow
from durable_workflow.worker import (
    _WORKFLOW_TASK_REPORT,
    _hold_lease,
    _WorkflowTaskFaultBackoff,
    _WorkflowTaskReport,
)
from durable_workflow.workflow import WorkflowContext

from .test_activity_result_decode_recovery import WORKFLOW_TYPE, fixture, history, make_workflow

OK_WORKFLOW_TYPE = "tests.fault-backoff.ok"
REAL_SLEEP = asyncio.sleep


@workflow.defn(name=OK_WORKFLOW_TYPE)
class OkWorkflow:
    def run(self, ctx: WorkflowContext) -> Generator[object, object, object]:
        yield ctx.sleep(1)
        return "ok"


@dataclasses.dataclass
class Clock:
    now: float = 0.0

    def __call__(self) -> float:
        return self.now


def fault_history() -> list[dict[str, Any]]:
    return history(fixture(), through="ActivityCompleted")


class FakeServer:
    """Re-creates a faulted workflow task immediately."""

    def __init__(self, clock: Clock, worker_id: str) -> None:
        self.clock = clock
        self.worker_id = worker_id
        self.ready: list[dict[str, Any]] = []
        self.leased: dict[str, dict[str, Any]] = {}
        self.faults: list[tuple[float, str, str, int | None]] = []
        self.completions: list[tuple[float, str]] = []
        self.heartbeats: list[str] = []
        self.deliveries: list[str] = []
        self.on_fault: Any = None
        self.on_completion: Any = None
        self.lease_seconds: float | None = None
        self.lease_refreshed_at: dict[str, float] = {}
        self.max_leased = 0
        self._ids = 0

    def enqueue(self, run_id: str, workflow_type: str, events: list[dict[str, Any]], attempt: int = 1) -> None:
        self._ids += 1
        self.ready.append({
            "task_id": f"{run_id}-task-{self._ids}", "workflow_task_attempt": attempt, "workflow_id": run_id,
            "run_id": run_id, "workflow_type": workflow_type, "history_events": events,
            "arguments": serializer.envelope([]), "payload_codec": "avro",
        })

    def client(self) -> AsyncMock:
        client = AsyncMock(spec=Client)
        client.poll_workflow_task.side_effect = self.poll
        client.fail_workflow_task.side_effect = self.fail
        client.complete_workflow_task.side_effect = self.complete
        client.heartbeat_workflow_task.side_effect = self.heartbeat
        return client

    def _lease(self, task_id: str, lease_owner: str, attempt: int) -> dict[str, Any]:
        task = self.leased[task_id]
        assert lease_owner == self.worker_id and attempt == task["workflow_task_attempt"]
        if self.lease_seconds is not None:
            # The lease never lapsed: every call came before it expired.
            assert self.clock.now - self.lease_refreshed_at[task_id] < self.lease_seconds
        return task

    def _lease_expiry(self) -> dict[str, str]:
        if self.lease_seconds is None:
            return {}
        expires = datetime.now(timezone.utc) + timedelta(seconds=self.lease_seconds)
        return {"lease_expires_at": expires.isoformat(), "server_time": datetime.now(timezone.utc).isoformat()}

    async def poll(self, **_: object) -> dict[str, Any] | None:
        if not self.ready:
            await REAL_SLEEP(0.001)
            return None
        task = self.ready.pop(0)
        self.leased[task["task_id"]] = task
        self.lease_refreshed_at[task["task_id"]] = self.clock.now
        self.max_leased = max(self.max_leased, len(self.leased))
        self.deliveries.append(task["run_id"])
        return {**task, **self._lease_expiry()}

    async def fail(self, *, task_id: str, lease_owner: str, workflow_task_attempt: int, **report: Any) -> None:
        task = self._lease(task_id, lease_owner, workflow_task_attempt)
        del self.leased[task_id]
        self.faults.append((self.clock.now, task["run_id"], report.get("failure_reason"),
                            report.get("failure_sequence")))
        # The ordinary retry row is visible at once.
        self.enqueue(task["run_id"], task["workflow_type"], task["history_events"],
                     task["workflow_task_attempt"] + 1)
        if self.on_fault is not None:
            self.on_fault()

    async def complete(self, *, task_id: str, lease_owner: str, workflow_task_attempt: int,
                       **_: Any) -> dict[str, str]:
        task = self._lease(task_id, lease_owner, workflow_task_attempt)
        del self.leased[task_id]
        self.completions.append((self.clock.now, task["run_id"]))
        if self.on_completion is not None:
            self.on_completion()
        return {"outcome": "completed"}

    async def heartbeat(self, *, task_id: str, lease_owner: str, workflow_task_attempt: int) -> dict[str, Any]:
        self._lease(task_id, lease_owner, workflow_task_attempt)
        self.lease_refreshed_at[task_id] = self.clock.now
        self.heartbeats.append(task_id)
        return {"task_id": task_id, "lease_owner": lease_owner, "workflow_task_attempt": workflow_task_attempt,
                "renewed": True, **self._lease_expiry()}


def worker_for(server: FakeServer, clock: Clock, **options: Any) -> Worker:
    worker = Worker(server.client(), task_queue="fault-backoff", worker_id=server.worker_id,
                    workflows=[make_workflow(int), OkWorkflow], **options)
    worker._task_fault_backoff = _WorkflowTaskFaultBackoff(clock=clock, jitter=lambda: 0.5)
    return worker


async def drain(worker: Worker) -> None:
    await asyncio.wait_for(asyncio.gather(*worker._in_flight), timeout=5)
    await REAL_SLEEP(0)  # Let done callbacks return their reservations.
    assert worker._workflow_reserved == 0


async def observe_fault_backoff() -> dict[str, Any]:
    """Run a worker against a Server that re-delivers one faulting task nine times.

    Also the evidence behind ``workflow-task-fault-backoff.json`` in the replay
    regression corpus.
    """
    clock = Clock()
    server = FakeServer(clock, "strict-worker")
    server.enqueue("stuck-run", WORKFLOW_TYPE, fault_history())
    worker = worker_for(server, clock)
    holds: list[float] = []

    async def sleep(delay: float) -> None:
        holds.append(delay)
        clock.now += delay
        await REAL_SLEEP(0)

    worker._task_fault_backoff_sleep = sleep
    server.on_fault = lambda: len(server.faults) == 9 and worker._stop.set()
    await asyncio.wait_for(worker._poll_workflow_tasks(), timeout=10)
    await drain(worker)

    times = [at for at, *_ in server.faults]
    gaps = [later - earlier for earlier, later in zip(times, times[1:], strict=False)]
    assert sum(holds) == pytest.approx(sum(gaps))
    return {
        "endpoint": "fail",
        "distinct_faults": [
            {"run_id": run, "reason": reason, "sequence": sequence}
            for run, reason, sequence in sorted({fault[1:] for fault in server.faults})
        ],
        "fault_reports": len(server.faults),
        # Injected jitter of 0.5 adds 5 %.
        "gaps_seconds": [round(gap, 6) for gap in gaps],
        # Holds of at most 5.5 s fit well inside the 20 s renewal interval.
        "lease_renewals": len(server.heartbeats),
        "consecutive_faults": worker._task_fault_backoff.faults("stuck-run"),
        "completions": len(server.completions),
    }


async def test_redelivered_faulting_task_is_spaced_by_growing_delays_up_to_the_cap() -> None:
    observed = await observe_fault_backoff()
    gaps = observed["gaps_seconds"]
    # 1 s base doubling to the 5 s cap, each with the injected 5 % jitter.
    assert gaps == pytest.approx([1.05, 2.1, 4.2, 5.25, 5.25, 5.25, 5.25, 5.25])
    assert all(later >= earlier for earlier, later in zip(gaps, gaps[1:], strict=False))
    # Every fault is the same fenced fault of the same run.
    assert observed["distinct_faults"] == [
        {"run_id": "stuck-run", "reason": "payload_type_mismatch", "sequence": 5},
    ]
    assert observed["fault_reports"] == observed["consecutive_faults"] == 9
    assert observed["lease_renewals"] == 0
    assert observed["completions"] == 0


async def test_other_runs_progress_while_a_faulting_run_is_held() -> None:
    clock = Clock()
    server = FakeServer(clock, "strict-worker")
    server.enqueue("stuck-run", WORKFLOW_TYPE, fault_history())
    # The held task keeps one of the two slots; the healthy run uses the other.
    worker = worker_for(server, clock, max_concurrent_workflow_tasks=2)
    holding = asyncio.Event()
    release = asyncio.Event()
    holds: list[float] = []

    async def sleep(delay: float) -> None:
        holds.append(delay)
        holding.set()
        await release.wait()

    worker._task_fault_backoff_sleep = sleep
    server.on_fault = lambda: server.enqueue("healthy-run", OK_WORKFLOW_TYPE, [])
    faults: list[int] = []

    def completed() -> None:
        faults.append(len(server.faults))
        worker._stop.set()

    server.on_completion = completed
    poller = asyncio.create_task(worker._poll_workflow_tasks())
    await asyncio.wait_for(poller, timeout=5)
    release.set()
    await drain(worker)

    assert holding.is_set() and holds == pytest.approx([1.05])
    assert server.completions == [(0.0, "healthy-run")]
    # The stuck run was re-delivered and held, and replayed again only when the worker stopped.
    assert server.deliveries == ["stuck-run", "stuck-run", "healthy-run"]
    assert (faults, len(server.faults)) == ([1], 2)
    assert worker._task_fault_backoff.faults("healthy-run") == 0


async def test_a_worker_never_holds_more_tasks_than_its_workflow_slots() -> None:
    clock = Clock()
    server = FakeServer(clock, "strict-worker")
    for index in range(6):
        server.enqueue(f"stuck-run-{index}", WORKFLOW_TYPE, fault_history())
    worker = worker_for(server, clock, max_concurrent_workflow_tasks=2)
    release = asyncio.Event()
    holding: set[int] = set()

    async def sleep(delay: float) -> None:
        holding.add(id(asyncio.current_task()))
        await release.wait()

    worker._task_fault_backoff_sleep = sleep
    poller = asyncio.create_task(worker._poll_workflow_tasks())
    for _ in range(500):
        await REAL_SLEEP(0.002)
        if len(holding) == 2:
            break
    for _ in range(20):  # The poller must not lease a third task while both slots hold.
        await REAL_SLEEP(0.002)

    assert len(holding) == 2
    assert len(server.leased) == 2 and server.max_leased <= 2
    # The other runs' tasks stay available to every other worker.
    assert len(server.ready) == 4
    worker._stop.set()
    release.set()
    await asyncio.wait_for(poller, timeout=5)
    await drain(worker)


async def test_the_lease_is_renewed_until_the_held_task_runs() -> None:
    clock = Clock()
    server = FakeServer(clock, "strict-worker")
    # A 4 s lease is renewed every 2 s; FakeServer refuses any call after a lapse.
    server.lease_seconds = 4.0
    server.enqueue("stuck-run", WORKFLOW_TYPE, fault_history())
    worker = worker_for(server, clock, max_concurrent_workflow_tasks=1)
    events: list[tuple[str, float]] = []

    async def sleep(delay: float) -> None:
        # The hold keeps its slot, so the task never waits for one afterwards.
        assert worker._workflow_reserved == 1
        events.append(("sleep", round(delay, 6)))
        clock.now += delay
        await REAL_SLEEP(0)

    worker._task_fault_backoff_sleep = sleep
    heartbeat = server.heartbeat

    async def recorded_heartbeat(**request: Any) -> dict[str, Any]:
        events.append(("renew", clock.now))
        return await heartbeat(**request)

    worker.client.heartbeat_workflow_task.side_effect = recorded_heartbeat  # type: ignore[attr-defined]
    server.on_fault = lambda: (events.append(("fault", clock.now)), len(server.faults) == 5 and worker._stop.set())
    await asyncio.wait_for(worker._poll_workflow_tasks(), timeout=10)
    await drain(worker)

    assert [kind for kind, _ in events] == [
        "fault",
        "sleep", "fault",  # 1.05 s hold
        "sleep", "renew", "sleep", "fault",  # 2.1 s
        "sleep", "renew", "sleep", "renew", "sleep", "fault",  # 4.2 s
        "sleep", "renew", "sleep", "renew", "sleep", "fault",  # 5.25 s
    ]
    assert len(server.heartbeats) == 5


async def test_a_successful_completion_resets_the_run() -> None:
    clock = Clock()
    server = FakeServer(clock, "worker")
    worker = worker_for(server, clock)
    backoff = worker._task_fault_backoff

    async def dispatch() -> None:
        task = server.ready.pop(0)
        server.leased[task["task_id"]] = task
        await worker._dispatch_workflow_task(dict(task))

    server.enqueue("run", WORKFLOW_TYPE, fault_history())
    await dispatch()
    await dispatch()
    assert backoff.faults("run") == 2
    assert backoff.remaining("run") == pytest.approx(2.1)

    # A compatible deployment completes the same run.
    worker.workflows[WORKFLOW_TYPE] = make_workflow(dict[str, str])
    await dispatch()
    assert [run for _, run in server.completions] == ["run"]
    assert backoff.faults("run") == 0 and backoff.remaining("run") == 0.0
    assert len(backoff) == 0

    # A later fault starts again at the 1 s base.
    worker.workflows[WORKFLOW_TYPE] = make_workflow(int)
    server.enqueue("run", WORKFLOW_TYPE, fault_history())
    await dispatch()
    assert backoff.faults("run") == 1
    assert backoff.remaining("run") == pytest.approx(1.05)


async def test_ordinary_successful_tasks_are_admitted_without_any_hold() -> None:
    clock = Clock()
    server = FakeServer(clock, "worker")
    for index in range(5):
        server.enqueue(f"run-{index}", OK_WORKFLOW_TYPE, [])
    worker = worker_for(server, clock)
    holds: list[float] = []

    async def sleep(delay: float) -> None:
        holds.append(delay)

    worker._task_fault_backoff_sleep = sleep
    server.on_completion = lambda: len(server.completions) == 5 and worker._stop.set()
    await asyncio.wait_for(worker._poll_workflow_tasks(), timeout=5)
    await drain(worker)

    assert sorted(run for _, run in server.completions) == [f"run-{index}" for index in range(5)]
    assert holds == [] and server.heartbeats == [] and server.faults == []
    assert len(worker._task_fault_backoff) == 0


async def test_a_reported_failure_is_a_fault_with_its_reason() -> None:
    client = AsyncMock(spec=Client)
    worker = Worker(client, task_queue="q")
    report = _WorkflowTaskReport({})
    token = _WORKFLOW_TASK_REPORT.set(report)
    try:
        await worker._fail_workflow_task(task_id="t", lease_owner="w", workflow_task_attempt=1, message="m",
                                         failure_type="InvalidSignalArguments",
                                         failure_reason="invalid_signal_arguments")
        assert report.fault is None
        await worker._fail_workflow_task(task_id="t", lease_owner="w", workflow_task_attempt=1,
                                         message="m", failure_type="TypeError", failure_reason="workflow_task_failure")
        assert report.fault == ("workflow_task_failure", None)
    finally:
        _WORKFLOW_TASK_REPORT.reset(token)


async def test_a_refused_lease_renewal_runs_the_held_task_at_once() -> None:
    clock = Clock()
    client = AsyncMock(spec=Client)
    client.heartbeat_workflow_task.return_value = {
        "task_id": "t", "lease_owner": "w", "workflow_task_attempt": 1, "renewed": False,
    }
    worker = Worker(client, task_queue="q", worker_id="w")
    worker._task_fault_backoff = _WorkflowTaskFaultBackoff(clock=clock, jitter=lambda: 0.0)
    for _ in range(3):
        worker._task_fault_backoff.record_fault("run", ("payload_type_mismatch", 5))
    holds: list[float] = []

    async def sleep(delay: float) -> None:
        holds.append(delay)
        clock.now += delay

    worker._task_fault_backoff_sleep = sleep
    task = {"task_id": "t", "workflow_task_attempt": 1, "run_id": "run", "_lease_until": time.monotonic() + 4}
    await worker._hold_workflow_task_through_backoff(task, "run")
    # A 4 s hold under a 4 s lease renews at 2 s; the refusal ends the hold.
    assert holds == pytest.approx([2.0], abs=0.1)
    client.heartbeat_workflow_task.assert_awaited_once_with(task_id="t", lease_owner="w", workflow_task_attempt=1)


@pytest.mark.parametrize(("lease_seconds", "faults", "holds", "renewals"), [
    (60.0, 10, [5.0], 0),  # The capped 5 s hold fits in a 60 s lease without renewal.
    (6.0, 4, [3.0, 2.0], 1),  # A 6 s lease is renewed halfway through.
], ids=["native-lease", "short-lease"])
async def test_the_held_lease_is_renewed_before_it_expires(
    lease_seconds: float, faults: int, holds: list[float], renewals: int,
) -> None:
    clock = Clock()
    now = datetime.now(timezone.utc)
    client = AsyncMock(spec=Client)
    client.heartbeat_workflow_task.return_value = {
        "task_id": "t", "lease_owner": "w", "workflow_task_attempt": 1, "renewed": True,
        "server_time": now.isoformat(), "lease_expires_at": (now + timedelta(seconds=lease_seconds)).isoformat(),
    }
    worker = Worker(client, task_queue="q", worker_id="w")
    worker._task_fault_backoff = _WorkflowTaskFaultBackoff(clock=clock, jitter=lambda: 0.0)
    for _ in range(faults):
        worker._task_fault_backoff.record_fault("run", ("payload_type_mismatch", 5))
    slept: list[float] = []

    async def sleep(delay: float) -> None:
        slept.append(delay)
        clock.now += delay

    worker._task_fault_backoff_sleep = sleep
    task = {"task_id": "t", "workflow_task_attempt": 1, "run_id": "run",
            "_lease_until": time.monotonic() + lease_seconds}
    await worker._hold_workflow_task_through_backoff(task, "run")
    assert slept == pytest.approx(holds, abs=0.5)
    assert client.heartbeat_workflow_task.await_count == renewals


async def test_a_stopping_worker_runs_a_held_task_at_once() -> None:
    worker = Worker(AsyncMock(spec=Client), task_queue="q")
    worker._dispatch_workflow_task = AsyncMock()  # type: ignore[method-assign]
    worker._task_fault_backoff.record_fault("run", ("payload_type_mismatch", 5))
    task = {"task_id": "t", "run_id": "run"}
    held = asyncio.create_task(worker._dispatch_held_workflow_task(task, "run"))
    await REAL_SLEEP(0)
    worker._dispatch_workflow_task.assert_not_awaited()
    worker._stop.set()
    await asyncio.wait_for(held, timeout=1)
    worker._dispatch_workflow_task.assert_awaited_once_with(task)


def test_streak_is_keyed_by_run_and_fence() -> None:
    clock = Clock()
    backoff = _WorkflowTaskFaultBackoff(clock=clock, jitter=lambda: 0.0)
    assert [backoff.record_fault("a", ("payload_type_mismatch", 5)) for _ in range(3)] == [1.0, 2.0, 4.0]
    # Another run has its own streak; a different fence restarts this one.
    assert backoff.record_fault("b", ("payload_type_mismatch", 5)) == 1.0
    assert backoff.record_fault("a", ("payload_type_mismatch", 9)) == 1.0
    assert backoff.record_fault("a", ("NonDeterministicReplayError", None)) == 1.0
    assert [backoff.record_fault("c", ("x", None)) for _ in range(10)][2:] == [4.0] + [5.0] * 7


def test_jitter_adds_at_most_ten_percent() -> None:
    backoff = _WorkflowTaskFaultBackoff(clock=Clock(), jitter=lambda: 1.0)
    assert [backoff.record_fault("a", ("x", None)) for _ in range(8)] == pytest.approx(
        [1.1, 2.2, 4.4, 5.5, 5.5, 5.5, 5.5, 5.5],
    )
    defaulted = _WorkflowTaskFaultBackoff(clock=Clock())
    assert all(1.0 <= defaulted.record_fault(f"run-{index}", ("x", None)) <= 1.1 for index in range(50))


def test_streaks_expire_and_are_capped() -> None:
    clock = Clock()
    backoff = _WorkflowTaskFaultBackoff(clock=clock, jitter=lambda: 0.0, ttl=600.0, max_runs=3)
    for run in ("a", "b", "c", "d"):
        backoff.record_fault(run, ("x", None))
        clock.now += 1
    # The oldest run was dropped at the size cap.
    assert len(backoff) == 3 and backoff.faults("a") == 0 and backoff.faults("d") == 1
    clock.now += 598
    backoff.record_fault("e", ("x", None))
    # At t=602, b and c are past the TTL; d (recorded at t=3) is not.
    assert backoff.faults("b") == backoff.faults("c") == 0
    assert backoff.faults("d") == 1 and backoff.faults("e") == 1
    clock.now += 600
    assert backoff.record_fault("d", ("x", None)) == 1.0


def test_a_workflow_tasks_lease_counts_by_the_server_that_answers_and_the_later_request() -> None:
    def answer(server_time: float, lease: float) -> dict[str, str]:
        at = datetime(2020, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=server_time)
        return {"server_time": at.isoformat(), "lease_expires_at": (at + timedelta(seconds=lease)).isoformat()}

    task: dict[str, Any] = {}
    _hold_lease(task, answer(0, 300), 100.0)
    assert task["_lease_until"] == 400
    # Another Server, whose clock is an hour behind, shortens the lease.
    _hold_lease(task, answer(-3600, 50), 120.0)
    assert task["_lease_until"] == 170
    _hold_lease(task, answer(0, 300), 110.0)
    assert task["_lease_until"] == 170
    # This renewal doesn't name the Server's time.
    _hold_lease(task, {"lease_expires_at": answer(7200, 0)["lease_expires_at"]}, 130.0)
    assert task["_lease_until"] == 180
