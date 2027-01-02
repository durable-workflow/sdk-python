"""Local activities of a list that run together, when some of them fail.

With the report of a failure that gets a retry, the Server takes the workflow task back. What still runs then would be
stopped halfway.
"""
from __future__ import annotations

import asyncio
import threading
import time
from collections import Counter
from copy import deepcopy
from typing import Any

import pytest

from durable_workflow import _prepared_local_activity, serializer, workflow
from durable_workflow.errors import NonRetryableError, ServerError
from durable_workflow.worker import Worker
from tests.test_prepared_local_activity_groups import GroupServer, local_event
from tests.test_prepared_local_activity_worker import admission, control, timestamp


@workflow.defn(name="prepared.two-that-fail")
class TwoThatFail:
    def run(self, ctx: workflow.WorkflowContext, *attempts: int):  # type: ignore[no-untyped-def]
        steps = [ctx.local_activity("prepared.group", [number], cancellation_policy="try_cancel",
                                    retry_policy={"max_attempts": most})
                 for number, most in enumerate(attempts, 1)]
        return (yield steps if len(steps) > 1 else steps[0])


class RetryServer(GroupServer):
    """It takes the task back with a retry, or only if no other attempt runs (``keeps``).

    The last activity has the time limit, or each of them (``all_limited``). When it has passed, the Server ends the
    attempt by itself at the second look and keeps the task. A request takes ``slow`` seconds to the Server, and its
    answer as long again.
    """

    def __init__(
        self, attempts: tuple[int, ...], *, keeps: bool = False, lease: float = 30, limit: float = 0, slow: float = 0,
        all_limited: bool = False,
    ) -> None:
        super().__init__(())  # type: ignore[arg-type]
        self.attempts_allowed, self.keeps, self.lease, self.limit = attempts, keeps, lease, limit
        self.slow, self.all_limited = slow, all_limited
        self.stopped = 0.0
        self.running: dict[int, float] = {}  # when the lease of each attempt ends
        self.released = False
        self.looks = 0
        self.ran: Counter[int] = Counter()
        self.ended: Counter[int] = Counter()
        self.reports: list[tuple[int, str]] = []

    def limited(self, sequence: int) -> bool:
        return bool(self.limit) and (self.all_limited or sequence == len(self.attempts_allowed))

    def event(self, kind: str, sequence: int, **said: Any) -> dict[str, Any]:
        event = local_event(kind, sequence, **said)
        if len(self.attempts_allowed) == 1:
            event["payload"] = {name: value for name, value in event["payload"].items() if "group" not in name}
        return event

    async def operation(self, **kwargs: Any) -> dict[str, Any]:
        if not self.slow:
            return await self.answer(**kwargs)

        async def there_and_back() -> dict[str, Any]:
            await asyncio.sleep(self.slow)
            try:
                return await self.answer(**kwargs)
            finally:
                await asyncio.sleep(self.slow)
        return await asyncio.wait_for(there_and_back(), kwargs.get("timeout_seconds", 5))

    async def answer(self, **kwargs: Any) -> dict[str, Any]:
        name, body = kwargs["operation"], kwargs["body"]
        if name == "checkpoint-group":
            return await super().operation(**kwargs)
        if self.released:
            raise ServerError(409, {"reason": "workflow_claim_mismatch"})
        if name == "prepare":
            sequence = body["sequence"]
            if any(event["id"] == f"ActivityRetryScheduled{sequence}" for event in self.history):
                raise ServerError(409, {"reason": "local_activity_retry_not_due"})
            self.attempts[f"attempt-{sequence}"] = admission(
                activity_execution_id=f"execution-{sequence}", activity_attempt_id=f"attempt-{sequence}",
                worker_attempt_id=body["worker_attempt_id"], lease_expires_at=timestamp(self.lease),
                start_to_close_deadline_at=timestamp(self.limit) if self.limited(sequence) else None,
            )
            self.running[sequence] = time.monotonic() + self.lease
            if len(self.attempts_allowed) == 1:
                self.history.append(self.event("ActivityScheduled", sequence))
            self.history.append(self.event("ActivityStarted", sequence))
            return self.attempts[f"attempt-{sequence}"]
        sequence = int(kwargs["activity_attempt_id"][-1])
        receipt = {**self.attempts[f"attempt-{sequence}"], "server_time": timestamp()}
        overdue = self.limited(sequence) and timestamp() >= receipt["start_to_close_deadline_at"]
        if name == "control":
            if self.stop:
                return await super().operation(**kwargs)
            assert sequence not in self.running or self.running[sequence] > time.monotonic(), "the lease has ended"
            if overdue:
                self.looks += 1
                if self.looks == 2 and sequence in self.running:
                    del self.running[sequence]
                    self.reports.append((sequence, "ended by the Server"))
                    self.history.append(self.event(
                        "ActivityRetryScheduled" if self.attempts_allowed[-1] > 1 else "ActivityTimedOut", sequence,
                        message="late"))
                if sequence not in self.running:
                    raise ServerError(409, {"reason": "stale_activity_attempt"})
                return control(receipt, active=False, renewed=False, stop_required=True,
                               reason="local_activity_deadline_expired")
            self.running[sequence] = time.monotonic() + self.lease
            return control({**receipt, "lease_expires_at": timestamp(self.lease)})
        if name == "acknowledge-cancellation":
            self.trace.append((name, sequence))
            return {"acknowledged": True, "duplicate": False, "reason": None, "history_event_id": f"joined-{sequence}"}
        report = body["report"]
        if report["outcome"] == "timed_out" and not overdue:
            raise ServerError(409, {"reason": "local_activity_timeout_not_due"})
        if sequence not in self.running:
            raise ServerError(409, {"reason": "stale_activity_attempt"})
        del self.running[sequence]
        self.reports.append((sequence, report["outcome"]))
        kind = "ActivityCompleted" if report["outcome"] == "completed" and not overdue else (
            "ActivityRetryScheduled" if self.attempts_allowed[sequence - 1] > 1 and not report.get("non_retryable")
            else "ActivityTimedOut" if overdue else "ActivityFailed")
        retry = kind == "ActivityRetryScheduled"
        self.released = retry and not (self.keeps and self.running)
        said = {name: report[name] for name in ("result", "message") if name in report}
        self.history.append(self.event(kind, sequence, **said))
        return {**receipt, "recorded": True, "event_id": kind + str(sequence), "event_type": kind,
                "workflow_run_id": "run-1", "recorded_at": timestamp(), "claim_released": self.released,
                "created_task_ids": ["retry"] if retry else [], "history_refresh_page_token": "canonical-page"}

    async def run(
        self, *seconds: float, fails: tuple[int, ...] = (), final: tuple[int, ...] = (),
        hangs: threading.Event | None = None,
    ) -> Any:
        async def member(number: int) -> str:
            self.ran[number] += 1
            try:
                await asyncio.sleep(seconds[number - 1])
            except asyncio.CancelledError:
                self.stopped = time.monotonic()
                raise
            self.ended[number] += 1
            if number in final:
                raise NonRetryableError(f"{number} fails for good")
            if number in fails:
                raise RuntimeError(f"{number} fails")
            return f"{number} ends"

        worker = Worker(self.client, task_queue="queue", worker_id="owner", workflows=[TwoThatFail])
        await worker._register()
        def function(number: int) -> str:
            if number == len(seconds):
                assert hangs is not None
                hangs.wait(30)
            else:
                time.sleep(seconds[number - 1])
            if number in fails:
                raise RuntimeError(f"{number} fails")
            return f"{number} ends"

        worker.activities["prepared.group"] = member if hangs is None else function
        commands = await worker._run_workflow_task({
            "task_id": "task", "workflow_type": "prepared.two-that-fail", "workflow_id": "workflow-1",
            "run_id": "run-1", "workflow_task_attempt": 3, "payload_codec": "avro",
            "arguments": serializer.envelope(list(self.attempts_allowed)), "history_events": deepcopy(self.history),
        })
        assert bool(worker._prepared_local_callbacks) is (hangs is not None)
        if hangs is not None:
            hangs.set()
            for _ in range(200):
                if not worker._prepared_local_callbacks:
                    break
                await asyncio.sleep(0.01)
            else:
                raise AssertionError("a callback is still open")
        return commands


@pytest.mark.parametrize("keeps", [False, True])
@pytest.mark.parametrize("allowed", [1, 3])
async def test_a_failure_with_a_retry_is_reported_when_the_others_have_ended(keeps: bool, allowed: int) -> None:
    server = RetryServer((allowed, 2), keeps=keeps)
    assert not await server.run(0.3, 0, fails=(2,))
    assert server.reports == [(1, "completed"), (2, "failed")]
    assert server.ran == server.ended == {1: 1, 2: 1}
    server.client.fail_workflow_task.assert_not_awaited()


async def test_the_workers_lease_lasts_while_a_failure_waits_to_be_reported() -> None:
    server = RetryServer((1, 2), lease=1.5)
    assert not await server.run(3, 0, fails=(2,))
    assert server.reports == [(1, "completed"), (2, "failed")] and server.ended == {1: 1, 2: 1}


@pytest.mark.parametrize("first", [{"fails": (1, 2)}, {"fails": (2,), "final": (1,)}])
async def test_a_failure_for_good_is_reported_before_one_with_a_retry(first: dict[str, Any]) -> None:
    server = RetryServer((3 if "final" in first else 1, 2))
    assert not await server.run(0.2, 0, **first)
    assert [event["event_type"] for event in server.history[-2:]] == ["ActivityFailed", "ActivityRetryScheduled"]
    assert "1 fails" in server.history[-2]["payload"]["message"]


async def test_each_failure_is_reported_if_the_server_keeps_the_task_until_then() -> None:
    server = RetryServer((2, 2), keeps=True)
    assert not await server.run(0.2, 0, fails=(1, 2))
    assert sorted(server.reports) == [(1, "failed"), (2, "failed")] and server.released
    assert {event["payload"]["message"] for event in server.history[-2:]} == {"1 fails", "2 fails"}


async def test_a_task_that_the_server_keeps_after_a_retry_waits_for_it() -> None:
    server = RetryServer((1, 2), keeps=True)
    server.running[0] = 0  # Something else still runs, so the last report doesn't end the task either.
    assert await server.run(0.1, 0, fails=(2,)) == []
    server.client.fail_workflow_task.assert_not_awaited()


@pytest.mark.parametrize(("allowed", "kind"), [(1, "ActivityTimedOut"), (2, "ActivityRetryScheduled")])
async def test_one_that_exceeds_its_time_limit_does_not_stop_the_others(allowed: int, kind: str) -> None:
    server = RetryServer((1, allowed), limit=0.5)
    await server.run(1.2, 30, fails=())
    assert server.ran == {1: 1, 2: 1} and server.ended == {1: 1}
    assert sorted(server.reports) == [(1, "completed"), (2, "timed_out" if allowed == 1 else "ended by the Server")]
    assert kind in {event["event_type"] for event in server.history}


class EarlyServer(RetryServer):
    """It ends the last activity's attempt by itself although the worker's clock doesn't say so yet, and says so at the
    first ``at``. ``taken`` means that another worker has the workflow task by then."""

    def __init__(self, attempts: tuple[int, ...], *, at: str, taken: bool = False) -> None:
        super().__init__(attempts)
        self.at, self.taken = at, taken

    async def answer(self, **kwargs: Any) -> dict[str, Any]:
        last = len(self.attempts_allowed)
        if kwargs.get("activity_attempt_id") != f"attempt-{last}" or not self.ran[last]:
            return await super().answer(**kwargs)
        if kwargs["operation"] == self.at and last in self.running:
            del self.running[last]
            self.history.append(self.event("ActivityTimedOut", last, message="late"))
            self.released = self.taken
        if last in self.running:
            return await super().answer(**kwargs)
        raise ServerError(409, {"reason": "stale_activity_attempt"})


@pytest.mark.parametrize(("at", "seconds"), [("control", 30), ("outcome", 0)])
@pytest.mark.parametrize("attempts", [(1,), (1, 1)])
async def test_an_attempt_that_the_server_has_ended_leaves_the_others(
    attempts: tuple[int, ...], at: str, seconds: float,
) -> None:
    server = EarlyServer(attempts, at=at)
    commands = await server.run(*[1.5, seconds][-len(attempts):])
    assert server.ran == dict.fromkeys(range(1, len(attempts) + 1), 1)
    assert server.reports == [(1, "completed")][:len(attempts) - 1]
    assert [command["type"] for command in commands or []] == ["fail_workflow"]
    server.client.fail_workflow_task.assert_not_awaited()


@pytest.mark.parametrize(("at", "seconds"), [("control", 30), ("outcome", 0)])
async def test_a_task_that_another_worker_has_is_given_up_at_the_next_answer(at: str, seconds: float) -> None:
    server = EarlyServer((1, 1), at=at, taken=True)
    assert not await server.run(1.5, seconds)
    assert server.reports == []


async def test_one_whose_time_limit_passes_while_its_failure_waits_is_still_reported() -> None:
    server = RetryServer((1, 2), limit=0.5)
    assert not await server.run(1.5, 0, fails=(2,))
    assert server.reports == [(1, "completed"), (2, "failed")]


@pytest.mark.parametrize(("seconds", "kind"), [(1.7, "ActivityCompleted"), (2.1, "ActivityTimedOut")])
async def test_the_server_decides_whether_a_result_was_in_time(seconds: float, kind: str) -> None:
    """The result arrives shortly before the time limit, or shortly after it. The answer comes after the limit."""
    server = RetryServer((1,), limit=2.5, slow=0.3)
    commands = await server.run(seconds)
    assert server.reports == [(1, "completed" if kind == "ActivityCompleted" else "ended by the Server")]
    assert server.ended == {1: 1}
    assert server.history[-1]["event_type"] == kind
    assert [command["type"] for command in commands or []] == [
        "complete_workflow" if kind == "ActivityCompleted" else "fail_workflow"]


@pytest.mark.parametrize("fails", [(), (1, 2)])
async def test_with_slow_answers_each_one_starts_and_ends_within_its_time(fails: tuple[int, ...]) -> None:
    """Each answer takes almost half of the time limit. Nothing but the admission comes before the function, and
    nothing between its end and the report."""
    server = RetryServer((2, 2), limit=2.2, slow=0.5, all_limited=True)
    commands = await server.run(0.9, 0.9, fails=fails, final=fails)
    assert server.ran == server.ended == {1: 1, 2: 1}
    assert server.reports == [(number, "failed" if fails else "completed") for number in (1, 2)]
    assert [command["type"] for command in commands or []] == ["fail_workflow" if fails else "complete_workflow"]


@pytest.mark.parametrize("seconds", [0, 30])
async def test_a_refused_member_stops_the_ones_that_run_already(seconds: float) -> None:
    server = RetryServer((1, 1), slow=0.1)
    admit = server.answer

    async def refuse_the_second(**kwargs: Any) -> dict[str, Any]:
        if kwargs["operation"] == "prepare" and kwargs["body"]["sequence"] == 2:
            await asyncio.sleep(0.5)
            raise ServerError(409, {"reason": "workflow_claim_mismatch"})
        return await admit(**kwargs)

    server.answer = refuse_the_second  # type: ignore[method-assign]
    assert not await server.run(seconds, 0)
    assert server.ran == {1: 1}
    assert server.reports == ([] if seconds else [(1, "completed")])
    assert bool(server.stopped) is bool(seconds)


@pytest.mark.parametrize("attempts", [(1,), (2,), (1, 1)])
async def test_a_function_does_not_run_if_its_time_is_up_before_the_first_answer(attempts: tuple[int, ...]) -> None:
    server = RetryServer(attempts, limit=0.5, slow=0.3)
    commands = await server.run(*[0] * len(attempts))
    assert server.ran == ({1: 1} if len(attempts) > 1 else {})
    assert sorted(server.reports)[-1] == (len(attempts), "ended by the Server" if attempts[-1] > 1 else "timed_out")
    # With another attempt to come, the workflow waits for it. Otherwise it gets the failure at once.
    assert [command["type"] for command in commands or []] == ([] if attempts[-1] > 1 else ["fail_workflow"])
    server.client.fail_workflow_task.assert_not_awaited()


async def test_a_function_gets_all_of_its_time_although_requests_are_slow() -> None:
    server = RetryServer((1,), limit=2.5, slow=0.3)
    begun = time.monotonic()
    await server.run(30)
    assert server.reports == [(1, "timed_out")]
    assert server.stopped - begun > 0.3 + 2.5  # The attempt began when the first request had arrived.


async def test_a_cancellation_stops_what_runs_and_nothing_else_is_reported() -> None:
    server = RetryServer((1, 2))
    asyncio.get_running_loop().call_later(0.5, setattr, server, "stop", True)
    await asyncio.wait_for(server.run(30, 0, fails=(2,)), timeout=8)
    assert not server.reports and server.ended == {2: 1}
    assert sorted(one for name, one in server.trace if name == "acknowledge-cancellation") == [1, 2]


@pytest.mark.parametrize("allowed", [(1,), (2,), (1, 1), (1, 2)])
async def test_the_worker_goes_on_without_a_function_that_hangs(
    allowed: tuple[int, ...], monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(_prepared_local_activity, "_STOP_TIMEOUT", 0.3)
    server = RetryServer(allowed, limit=0.5)
    begun = time.monotonic()
    commands = await server.run(*[1.5, 0][-len(allowed):], hangs=threading.Event())
    assert time.monotonic() - begun < 3
    assert [outcome for _, outcome in server.reports] == [
        "completed", "timed_out" if allowed[-1] == 1 else "ended by the Server"][-len(allowed):]
    # Without another attempt, the workflow gets the failure in the same task.
    assert [command["type"] for command in commands or []] == (["fail_workflow"] if allowed[-1] == 1 else [])
    assert [record.getMessage().split(",")[0] for record in caplog.records if "is up" in record.getMessage()] == [
        "the time of the local activity 'prepared.group' is up"]


@pytest.mark.parametrize(("allowed", "end"), [(1, "timed_out"), (2, "ended by the Server")])
@pytest.mark.parametrize("hangs", [False, True])
async def test_a_retry_waits_until_the_time_of_the_other_one_is_recorded(
    allowed: int, end: str, hangs: bool, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The report with the retry takes the task back, and the end of the other attempt would wait for its lease."""
    monkeypatch.setattr(_prepared_local_activity, "_STOP_TIMEOUT", 0.5)
    server = RetryServer((2, allowed), limit=0.5)
    assert not await server.run(0, 30, fails=(1,), hangs=threading.Event() if hangs else None)
    assert server.reports == [(2, end), (1, "failed")]
    assert server.released
