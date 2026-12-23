"""An input that leaves a race's condition false doesn't decide the race (sdk-python#710).

The Server ends the newest condition wait with every signal unless the worker
opens the wait again, so only a live Server shows who wins. Set
``DURABLE_WORKFLOW_SERVER_URL`` to Server 3.67.0 or later.
"""

from __future__ import annotations

import asyncio
import uuid
from copy import deepcopy
from typing import Any

import pytest

from durable_workflow import Client, Replayer, activity, workflow
from durable_workflow.errors import WorkflowCancelled
from tests.integration.test_cancellation_scopes import RecordingWorker, history_of
from tests.integration.test_selection_pairs import kinds_of, lists_new_pairs, payloads, start_worker, stop_worker, until

RACE = "tests.python-race-refusal"
CHILD = "tests.python-race-refusal-child"


@activity.defn(name="tests.python-race-refusal-step")
def step(value: Any) -> Any:
    return value


@workflow.defn(name=CHILD)
class RaceChild:
    def run(self, ctx: workflow.WorkflowContext, delay: int):  # type: ignore[no-untyped-def]
        yield ctx.start_timer(delay)
        return delay


@workflow.defn(name=RACE)
class RefusedRace:
    """An approval races another member. Every input is kept in ``inputs``."""

    def __init__(self) -> None:
        self.approved = False
        self.inputs: list[Any] = []

    @workflow.signal("approve")
    def approve(self, value: bool) -> None:
        self.approved = value
        self.inputs.append(value)

    @workflow.signal("note")
    def note(self) -> None:
        self.inputs.append("note")

    @workflow.update("decide")
    def decide(self, value: bool) -> bool:
        self.approved = value
        self.inputs.append(["update", value])
        return value

    def race(self, ctx: workflow.WorkflowContext, other: str, seconds: int):  # type: ignore[no-untyped-def]
        member: Any = {
            "timer": lambda: ctx.start_timer(seconds),
            "child": lambda: ctx.start_child_workflow(CHILD, [seconds]),
            "children": lambda: [ctx.start_child_workflow(CHILD, [1]), ctx.start_child_workflow(CHILD, [seconds])],
        }[other]()
        first = yield ctx.select({
            "approved": ctx.wait_condition(lambda: self.approved, key="approved"), "other": member,
        })
        return first

    def run(self, ctx: workflow.WorkflowContext, other: str, seconds: int):  # type: ignore[no-untyped-def]
        if other == "loser":
            first = yield from self.race(ctx, "timer", seconds)
            approved = yield first.remaining()["approved"]
            return [first.key, approved, self.approved]
        if other == "limit":
            first = yield ctx.select({
                "approved": ctx.wait_condition(lambda: self.approved, key="approved", timeout=seconds),
                "other": ctx.start_timer(600),
            })
            return [first.key, first.value, self.approved]
        if other == "scope":
            try:
                yield from ctx.cancellation_scope(lambda: self.race(ctx, "timer", seconds))
            except WorkflowCancelled:
                with ctx.cancellation_shield():
                    yield ctx.schedule_activity("tests.python-race-refusal-step", ["cleaned up"])
                raise
            return "not cancelled"
        first = yield from self.race(ctx, other, seconds)
        seen = [first.key, self.approved, list(self.inputs)]
        # The next sequences follow the ones that the condition's later openings took.
        yield [ctx.schedule_activity("tests.python-race-refusal-step", [number]) for number in (1, 2)]
        yield ctx.wait_condition(lambda: True, key="held")
        yield ctx.schedule_activity("tests.python-race-refusal-step", [3])
        return seen


def new_worker(client: Client, queue: str) -> RecordingWorker:
    worker = RecordingWorker(
        client, task_queue=queue, worker_id=f"{queue}-{uuid.uuid4().hex[:6]}", workflows=[RefusedRace, RaceChild],
        activities=[step], capabilities=["cooperative_cancellation"],
    )
    worker.histories = {}
    return worker


async def until_open(handle: Any, count: int) -> None:
    """Wait until the condition was opened for the ``count``th time."""
    for _ in range(240):
        if kinds_of(await history_of(handle)).count("ConditionWaitOpened") >= count:
            return
        await asyncio.sleep(0.25)
    raise AssertionError(f"the condition was not opened {count} times")


@pytest.fixture
def protocol(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", "1.20")


class Run:
    def __init__(self, handle: Any, worker: RecordingWorker, running: Any, client: Client, queue: str) -> None:
        self.handle, self.worker, self.running, self.client, self.queue = handle, worker, running, client, queue
        self.opened = 1

    async def signal(self, name: str, *args: Any, reopens: bool = True) -> None:
        await self.handle.signal(name, list(args))
        if reopens:
            self.opened += 1
            await until_open(self.handle, self.opened)

    async def restart_worker(self) -> None:
        await stop_worker(self.worker, self.running)
        self.worker = new_worker(self.client, self.queue)
        self.running = await start_worker(self.worker)


async def finished(server_url: str, server_token: str, other: str, seconds: int, act: Any) -> Any:
    """Run one race, ``act`` on it, and return the result and the history. It must replay to the same result."""
    queue = f"py-refusal-{other}-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        if not await lists_new_pairs(client):
            pytest.skip("Server does not race a condition against a timer")
        worker = new_worker(client, queue)
        running = await start_worker(worker)
        run = Run(None, worker, running, client, queue)
        try:
            run.handle = await client.start_workflow(
                workflow_type=RACE, workflow_id=queue, task_queue=queue, input=[other, seconds],
            )
            await until_open(run.handle, 1)
            await act(run)
            result = None if other == "scope" else await run.handle.result(timeout=120)
            history = await history_of(run.handle)
            claimed = run.worker.histories[queue]
        finally:
            await stop_worker(run.worker, run.running)
        if other != "scope":
            replayed = Replayer(workflows=[RefusedRace]).replay(
                deepcopy(claimed), [other, seconds], workflow_id=queue, run_id=run.handle.run_id,
                payload_codec="avro", cancellation_scopes=True,
            )
            assert replayed.commands[-1].result == result
        return result, history


@pytest.mark.parametrize("other", ["timer", "child", "children"])
async def test_a_refusal_and_an_unrelated_signal_leave_the_race_open(
    server_url: str, server_token: str, protocol: None, other: str,
) -> None:
    async def act(run: Run) -> None:
        await run.signal("approve", False)
        await run.restart_worker()
        await run.signal("note")
        await run.signal("approve", True, reopens=False)

    result, history = await finished(server_url, server_token, other, 600, act)
    assert result == ["approved", True, [False, "note", True]]
    assert len(payloads(history, "SelectionResolved")) == 1


async def test_the_timer_keeps_its_time_after_a_refusal(server_url: str, server_token: str, protocol: None) -> None:
    async def act(run: Run) -> None:
        await run.signal("approve", False)
        await run.restart_worker()

    result, history = await finished(server_url, server_token, "timer", 6, act)
    assert result == ["other", False, [False]]
    (scheduled,), (fired,) = payloads(history, "TimerScheduled"), payloads(history, "TimerFired")
    assert (fired["timer_id"], fired["fire_at"]) == (scheduled["timer_id"], scheduled["fire_at"])


@pytest.mark.parametrize("approved", [True, False])
async def test_a_condition_with_its_own_limit(
    server_url: str, server_token: str, protocol: None, approved: bool,
) -> None:
    async def act(run: Run) -> None:
        await run.signal("approve", False)
        await run.restart_worker()
        if approved:
            await run.signal("approve", True, reopens=False)

    result, history = await finished(server_url, server_token, "limit", 60 if approved else 6, act)
    assert result == ["approved", approved, approved]
    first, again = payloads(history, "ConditionWaitOpened")
    assert first["occurrence_deadline_at"] == again["occurrence_deadline_at"]


async def test_an_update_that_refuses_leaves_the_race_open(
    server_url: str, server_token: str, protocol: None,
) -> None:
    async def act(run: Run) -> None:
        await run.handle.update("decide", [False], wait_for="completed")
        await run.signal("approve", False)
        await run.signal("approve", True, reopens=False)

    result, _ = await finished(server_url, server_token, "timer", 600, act)
    assert result == ["approved", True, [["update", False], False, True]]


async def test_a_condition_that_lost_its_race_waits_on_after_a_refusal(
    server_url: str, server_token: str, protocol: None,
) -> None:
    async def act(run: Run) -> None:
        await until(run.handle, "SelectionResolved")
        await run.signal("approve", False)
        await run.signal("approve", True, reopens=False)

    result, _ = await finished(server_url, server_token, "loser", 1, act)
    assert result == ["other", True, True]


async def test_a_scope_still_cancels_a_race_after_a_refusal(
    server_url: str, server_token: str, protocol: None,
) -> None:
    async def act(run: Run) -> None:
        await run.signal("approve", False)
        await run.handle.request_cancellation(cleanup_timeout_seconds=30)
        await until(run.handle, "WorkflowCancelled")

    _, history = await finished(server_url, server_token, "scope", 600, act)
    assert "ActivityCompleted" in kinds_of(history)
