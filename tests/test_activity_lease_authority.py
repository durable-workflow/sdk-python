from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow._activity_lease import ActivityLeaseAuthority
from durable_workflow.errors import ActivityWorkerLost, ServerError

ORIGINAL = datetime(2026, 10, 21, tzinfo=timezone.utc)


def timestamp(seconds: float) -> str:
    return (ORIGINAL + timedelta(seconds=seconds)).isoformat(timespec="microseconds").replace("+00:00", "Z")


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    value = [100.0]
    monkeypatch.setattr("durable_workflow._activity_lease.time.monotonic", lambda: value[0])
    return value


def task(**changes: Any) -> dict[str, Any]:
    return {
        "task_id": "task-1", "workflow_id": "workflow-1", "run_id": "run-1",
        "activity_execution_id": "execution-1", "activity_attempt_id": "attempt-1", "attempt_number": 1,
        "lease_owner": "worker-1", "task_queue": "queue-1", "lease_expires_at": timestamp(5),
        "deadlines": {"start_to_close": timestamp(4)}, "retry_policy": {}, **changes,
    }


def delivery(value: dict[str, Any] | None = None, **changes: Any) -> ActivityLeaseAuthority:
    return ActivityLeaseAuthority.delivery(
        object(), "17", value if value is not None else task(), owner="worker-1",
        task_queue="queue-1", server_time=timestamp(0), request_started=100, **changes,
    )


def reply(**changes: Any) -> dict[str, Any]:
    return {
        "task_id": "task-1", "workflow_task_id": "task-1", "workflow_instance_id": "workflow-1",
        "workflow_run_id": "run-1", "activity_execution_id": "execution-1", "activity_attempt_id": "attempt-1",
        "attempt_number": 1, "lease_owner": "worker-1", "lease_renewed": True, "can_continue": True,
        "cancel_requested": False, "heartbeat_recorded": False, "reason": None,
        "server_time": timestamp(1), "lease_expires_at": timestamp(11), **changes,
    }


@pytest.mark.parametrize(("field", "value"), [
    ("task_id", ""), ("activity_attempt_id", None), ("attempt_number", True), ("attempt_number", 0),
    ("lease_owner", "other"), ("task_queue", "other"), ("namespace", "017"),
    ("lease_expires_at", "2026-02-30T00:00:10.000000Z"),
    ("lease_expires_at", "2026-10-21T00:00:10Z"), ("deadlines", []),
    ("deadlines", {"heartbeat": timestamp(3)}),
])
def test_invalid_original_delivery_never_authorizes_execution(clock: list[float], field: str, value: Any) -> None:
    original = task(**{field: value})
    with pytest.raises(ActivityWorkerLost):
        delivery(original)


@pytest.mark.parametrize(("field", "value"), [
    ("workflow_task_id", "other"), ("workflow_instance_id", "other"), ("workflow_run_id", "other"),
    ("activity_execution_id", "other"), ("activity_attempt_id", "other"), ("attempt_number", True),
    ("lease_owner", "other"), ("lease_renewed", "true"), ("can_continue", 1),
    ("cancel_requested", True), ("heartbeat_recorded", True), ("reason", "lease_expired"),
    ("server_time", "2026-02-30T00:00:00.000000Z"), ("server_time", None),
    ("lease_expires_at", timestamp(0)), ("lease_expires_at", timestamp(90000)),
])
def test_wrong_or_unbounded_renewal_cannot_extend_the_grant(
    clock: list[float], field: str, value: Any,
) -> None:
    authority = delivery()
    original = authority.lease_until
    clock[0] = 101.1
    renewal = reply(**{field: value})
    with pytest.raises(ActivityWorkerLost):
        authority.acknowledge(renewal, 101)
    assert authority.lease_until == original


def test_confirmed_renewal_preserves_every_original_business_deadline(clock: list[float]) -> None:
    authority = delivery(task(deadlines={"start_to_close": timestamp(4), "run": timestamp(3),
                                        "execution": timestamp(3.5), "schedule_to_close": timestamp(3.75)}))
    clock[0] = 101.1
    authority.acknowledge(reply(), 101)
    assert authority.lease_until == 111
    assert authority.business_until == 103
    assert authority.remaining() == pytest.approx(1.9)


def test_acknowledgement_arriving_after_expiry_cannot_revive_the_claim(clock: list[float]) -> None:
    authority = delivery(task(deadlines={}))
    clock[0] = 105.1
    renewal = reply(server_time=timestamp(4), lease_expires_at=timestamp(20))
    with pytest.raises(ActivityWorkerLost, match="budget_expired"):
        authority.acknowledge(renewal, 104)
    assert authority.lease_until == 105


@pytest.mark.parametrize("ahead", [-7200, -2, 2, 7200])
def test_each_answer_counts_by_its_own_server_time(clock: list[float], ahead: float) -> None:
    """The next Server's clock is ahead of the first one's, or behind it."""
    authority = delivery(task(deadlines={"heartbeat": timestamp(20)}, retry_policy={"heartbeat_timeout": 20}))
    clock[0] = 101.1
    authority.acknowledge(reply(server_time=timestamp(ahead + 1), lease_expires_at=timestamp(ahead + 11)), 101)
    assert (authority.lease_until, authority.heartbeat_until) == (111, 120)
    clock[0] = 102.1
    authority.acknowledge_progress(reply(heartbeat_recorded=True, last_heartbeat_at=timestamp(ahead + 2),
                                         lease_expires_at=timestamp(ahead + 12)), 102)
    assert (authority.lease_until, authority.heartbeat_until) == (112, 122)
    clock[0] = 103.1
    authority.acknowledge(reply(server_time=timestamp(3), lease_expires_at=timestamp(13)), 103)
    assert authority.lease_until == 113


def test_the_answer_to_the_later_request_counts(clock: list[float]) -> None:
    authority = delivery(task(deadlines={}))
    clock[0] = 102.5
    authority.acknowledge(reply(server_time=timestamp(2), lease_expires_at=timestamp(6)), 102)
    assert authority.lease_until == 106
    # This one was under way for longer, and its lease would even have ended by now.
    authority.acknowledge(reply(server_time=timestamp(1), lease_expires_at=timestamp(2)), 101)
    authority.acknowledge(reply(server_time=timestamp(1), lease_expires_at=timestamp(50)), 101)
    assert authority.lease_until == 106
    # The Server can also shorten a lease.
    authority.acknowledge(reply(server_time=timestamp(2.2), lease_expires_at=timestamp(4.2)), 102.2)
    assert authority.lease_until == pytest.approx(104.2)


def test_only_confirmed_progress_with_the_original_interval_moves_heartbeat_budget(clock: list[float]) -> None:
    authority = delivery(task(deadlines={"heartbeat": timestamp(2), "run": timestamp(3)},
                              retry_policy={"heartbeat_timeout": 2}))
    clock[0] = 101.1
    authority.acknowledge(reply(last_heartbeat_at=timestamp(0.8), heartbeat_deadline_at=timestamp(2.8)), 101)
    assert authority.heartbeat_until == pytest.approx(102.8)
    assert authority.business_until == 103


@pytest.mark.parametrize(("deadlines", "hint"), [
    ({"heartbeat": timestamp(2), "run": timestamp(3)}, "No heartbeat for 2 seconds, its heartbeat_timeout"),
    ({"heartbeat": timestamp(2), "start_to_close": timestamp(1)}, "The timeout of the activity or of its run is over"),
])
def test_an_expired_budget_says_which_timeout_it_was(clock: list[float], deadlines: dict[str, Any], hint: str) -> None:
    authority = delivery(task(deadlines=deadlines, retry_policy={"heartbeat_timeout": 2}))
    clock[0] = 102.5
    with pytest.raises(ActivityWorkerLost, match=f"budget_expired. {hint}") as lost:
        authority.remaining()
    assert lost.value.reason == "activity_execution_budget_expired"


@pytest.mark.parametrize(("progress", "deadline"), [(0.8, 3.8), (0, 2), (None, None)])
def test_runtime_renewal_cannot_fabricate_application_progress(
    clock: list[float], progress: float | None, deadline: float | None,
) -> None:
    authority = delivery(task(deadlines={"heartbeat": timestamp(2)}, retry_policy={"heartbeat_timeout": 2}))
    clock[0] = 101.1
    authority.acknowledge(reply(last_heartbeat_at=timestamp(progress) if progress is not None else None,
                                heartbeat_deadline_at=timestamp(deadline) if deadline is not None else None), 101)
    assert authority.heartbeat_until == 102


def test_real_heartbeat_receipt_moves_only_its_recorded_interval_and_not_the_business_bound(clock: list[float]) -> None:
    authority = delivery(task(deadlines={"heartbeat": timestamp(2), "run": timestamp(4)},
                              retry_policy={"heartbeat_timeout": 2}))
    clock[0] = 100.9
    authority.acknowledge_progress(reply(heartbeat_recorded=True, last_heartbeat_at=timestamp(0.8),
                                          lease_expires_at=timestamp(5.8)), 100.8)
    assert authority.heartbeat_until == pytest.approx(102.8)
    assert authority.business_until == 104
    assert authority.lease_until == pytest.approx(105.8)
    clock[0] = 101
    authority.acknowledge(reply(server_time=timestamp(0.7), lease_expires_at=timestamp(5.7)), 100.7)
    assert authority.heartbeat_until == pytest.approx(102.8)
    assert authority.lease_until == pytest.approx(105.8)


def test_lost_execution_authority_does_not_block_readonly_status_or_callback_stop_receipts(clock: list[float]) -> None:
    authority = delivery()
    for action in ("complete", "fail", "heartbeat", "renew-lease"):
        assert authority.governs(authority.client, "17", f"/worker/activity-tasks/task-1/{action}")
    for action in ("status", "cancellation/acknowledge"):
        assert not authority.governs(authority.client, "17", f"/worker/activity-tasks/task-1/{action}")


async def test_temporary_renewal_failure_grants_nothing_but_does_not_revoke_a_live_original() -> None:
    import time

    now = datetime.now(timezone.utc)
    expires = (now + timedelta(seconds=10)).isoformat(timespec="microseconds").replace("+00:00", "Z")
    value = task(lease_expires_at=expires, deadlines={})
    client = AsyncMock()
    client.renew_activity_task_lease.side_effect = ServerError(503, {"reason": "backend_unavailable"})
    authority = ActivityLeaseAuthority.delivery(
        client, "17", value, owner="worker-1", task_queue="queue-1",
        server_time=now.isoformat(timespec="microseconds").replace("+00:00", "Z"), request_started=time.monotonic(),
    )
    original = authority.lease_until
    assert await authority.renew() is False
    assert authority.lease_until == original
    assert authority.remaining() > 0


@pytest.mark.parametrize(("failures", "ceiling"), [(1, 0.25), (2, 0.5), (3, 1.0), (4, 2.0), (5, 4.0), (9, 4.0)])
def test_renewal_retry_backoff_uses_full_jitter_up_to_four_seconds(
    monkeypatch: pytest.MonkeyPatch, failures: int, ceiling: float,
) -> None:
    from durable_workflow import _activity_lease

    calls: list[tuple[float, float]] = []
    monkeypatch.setattr(_activity_lease.random, "uniform", lambda low, high: calls.append((low, high)) or high)
    assert _activity_lease.renewal_retry_delay(failures) == ceiling
    assert calls == [(0.0, ceiling)]


def test_renewal_retry_backoff_spreads_retries() -> None:
    from durable_workflow._activity_lease import renewal_retry_delay

    delays = [renewal_retry_delay(5) for _ in range(200)]
    assert all(0.0 <= delay <= 4.0 for delay in delays)
    assert len({round(delay, 3) for delay in delays}) > 50


class _Callback:
    def __init__(self, stopped: bool) -> None:
        self.stopped = stopped


async def test_stop_confirmation_requires_every_execution_to_have_stopped() -> None:
    import time
    from concurrent.futures import Future

    authority = ActivityLeaseAuthority.delivery(
        object(), "17", task(lease_expires_at=timestamp(60), deadlines={}), owner="worker-1",
        task_queue="queue-1", server_time=timestamp(0), request_started=time.monotonic(),
    )
    assert await authority.confirm_stopped(time.monotonic() + 0.05) is True

    running: Future[Any] = Future()
    callback = _Callback(stopped=False)
    authority.track(running)
    authority.track(callback)
    assert await authority.confirm_stopped(time.monotonic() + 0.05) is False

    running.set_result("done")
    assert await authority.confirm_stopped(time.monotonic() + 0.05) is False, "callback process still running"
    callback.stopped = True
    assert await authority.confirm_stopped(time.monotonic() + 0.05) is True
    assert await authority.confirm_stopped(time.monotonic() - 1) is False, "a stop after the deadline is too late"


def test_thread_guard_fences_a_thread_that_has_not_started() -> None:
    import threading
    import time

    authority = ActivityLeaseAuthority.delivery(
        object(), "17", task(lease_expires_at=timestamp(60), deadlines={}), owner="worker-1",
        task_queue="queue-1", server_time=timestamp(0), request_started=time.monotonic(),
    )
    calls: list[str] = []
    queued = authority.guard_thread(lambda: calls.append("queued"))
    # Asked before its thread starts: counts as stopped and never runs later.
    assert authority.executions[0].fence_or_finished() is True
    with pytest.raises(ActivityWorkerLost):
        queued()
    assert calls == []

    entered, leave = threading.Event(), threading.Event()

    def running() -> str:
        entered.set()
        leave.wait(timeout=2)
        return "done"

    guarded = authority.guard_thread(running)
    thread = threading.Thread(target=guarded)
    thread.start()
    entered.wait(timeout=2)
    assert authority.executions[1].fence_or_finished() is False
    leave.set()
    thread.join(timeout=2)
    assert authority.executions[1].fence_or_finished() is True
