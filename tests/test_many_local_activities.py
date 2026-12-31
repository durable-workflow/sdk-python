"""Many short local activities in one task: what each one costs doesn't grow with their number."""

from __future__ import annotations

import asyncio
import time
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import Client, Worker, _cancellation_scope_history, activity, serializer, workflow
from durable_workflow.workflow import RanLocally, RecordLocalActivity, replay
from tests.test_cooperative_cancellation import observation


@workflow.defn(name="tests.many-local")
class Many:
    def run(self, ctx, count):  # type: ignore[no-untyped-def]
        for number in range(count):
            yield ctx.local_activity("tests.short", [number])
        return "done"


def completes(command: RecordLocalActivity) -> int:
    command.arguments_envelope = command.result_envelope = {"codec": "avro", "blob": ""}
    command.outcome = {"outcome": "completed", "attempts": [{"attempt": 1, "outcome": "completed"}]}
    return 0


def recorded(count: int) -> list[dict[str, Any]]:
    history: list[dict[str, Any]] = [{"event_type": "WorkflowStarted", "payload": {}}]
    for number in range(1, count + 1):
        for kind, extra in (("ActivityScheduled", {"activity": {"id": f"a{number}"}}), ("ActivityStarted", {}),
                            ("ActivityCompleted", {"result": serializer.envelope(0, codec="avro")})):
            history.append({"event_type": kind, "payload": {
                "sequence": number, "activity_type": "tests.short", "activity_execution_id": f"a{number}",
                "execution_mode": "local", "local_activity": True, **extra}})
    return [{"sequence": place, "timestamp": "2026-12-31T10:00:00.000000Z", **event}
            for place, event in enumerate(history, 1)]


def counted(monkeypatch: pytest.MonkeyPatch, module: Any, name: str) -> list[None]:
    calls: list[None] = []
    original = getattr(module, name)

    def count(*args: Any) -> Any:
        calls.append(None)
        return original(*args)

    monkeypatch.setattr(module, name, count)
    return calls


def test_a_task_copies_each_step_once(monkeypatch: pytest.MonkeyPatch) -> None:
    copies, ran = counted(monkeypatch, workflow, "_snapshot_command"), RanLocally()
    outcome = replay(Many, [], [100], local_activity_executor=completes, ran_locally=ran)
    assert outcome.commands[-1] == workflow.CompleteWorkflow("done")
    assert len(ran.commands) == 100 and ran.next_sequence == 101
    assert len(copies) <= 100 + len(outcome.commands)


@pytest.mark.parametrize(("module", "name"), [(workflow, "_workflow_sequence"), (_cancellation_scope_history, "_kind")])
def test_a_replay_reads_each_event_a_fixed_number_of_times(
    monkeypatch: pytest.MonkeyPatch, module: Any, name: str,
) -> None:
    calls = counted(monkeypatch, module, name)

    def reads(count: int) -> int:
        calls.clear()
        outcome = replay(Many, recorded(count), [count], workflow_id="w", run_id="r", payload_codec="avro")
        assert outcome.commands == [workflow.CompleteWorkflow("done")]
        return len(calls)

    assert 0 < reads(200) <= 2 * reads(100)


class Claim:
    """A worker with one task, whose Server answers a renewal as ``state`` says."""

    def __init__(self, seconds: float = 0) -> None:
        self.ran: list[int] = []
        self.renewals = 0
        self.state = "held"
        self.changes_in: int | None = None
        self.change = "held"

        @activity.defn(name="tests.short")
        async def short(number: int) -> int:
            self.ran.append(number)
            await asyncio.sleep(seconds)
            if number == self.changes_in:
                self.state = self.change
            return number

        client = AsyncMock(spec=Client)
        client.heartbeat_workflow_task.side_effect = self.answer
        self.worker = Worker(client, task_queue="q", workflows=[Many], activities=[short], worker_id="w")
        self.worker._heartbeat_interval = 0.4  # The renewals during an activity.
        self.task: dict[str, Any] = {"task_id": "t", "workflow_task_attempt": 1}

    async def answer(self, **claim: Any) -> dict[str, Any]:
        self.renewals += 1
        return {
            **claim, "renewed": self.state != "lost",
            "cancellation_request": observation() if self.state == "cancelled" else None,
        }

    async def run(self, number: int) -> Any:
        return await self.worker._execute_local_activity(
            self.task, RecordLocalActivity("tests.short", [number]), payload_codec="avro")


async def test_short_local_activities_share_a_renewal() -> None:
    claim = Claim()
    for number in range(100):
        await claim.run(number)
    assert claim.ran == list(range(100))
    # One at the start, and one for each second that a slow machine takes.
    assert claim.renewals <= 5


@pytest.mark.parametrize(("change", "error"), [
    ("lost", workflow.LocalActivityExecutionAborted), ("cancelled", workflow.LocalActivityCancelled)])
async def test_no_local_activity_starts_after_a_long_one_that_lost_its_claim(
    change: str, error: type[Exception],
) -> None:
    claim = Claim(seconds=1.1)
    claim.changes_in, claim.change = 0, change
    await claim.run(0)
    with pytest.raises(error):
        await claim.run(1)
    assert claim.ran == [0]


async def test_a_cancellation_reaches_short_local_activities_within_about_a_second() -> None:
    claim = Claim(seconds=0.01)
    claim.changes_in, claim.change = 0, "cancelled"
    started = time.monotonic()
    with pytest.raises(workflow.LocalActivityCancelled):
        for number in range(1000):
            await claim.run(number)
    assert 1 <= time.monotonic() - started < 3
    assert claim.ran == list(range(len(claim.ran)))
