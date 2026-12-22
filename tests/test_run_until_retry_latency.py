"""run_until delivers an activity retry without waiting out a workflow poll (sdk-python#416)."""
from __future__ import annotations

import asyncio
import contextlib
import json
import time
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import ActivityFailure, activity, serializer
from durable_workflow.client import WorkflowExecution
from durable_workflow.worker import Worker
from tests.test_poll_failure_backoff import RecoveredWorkflow
from tests.test_worker import mock_client  # noqa: F401  (shared fixture)

# Long enough that a pause of the test machine isn't taken for a full window.
POLL_WINDOW = 10.0
RETRY_BACKOFF = 0.1
FIXTURE = json.loads(
    (Path(__file__).parent / "fixtures/replay_regressions/run-until-activity-retry-cold-history.json").read_text()
)


@activity.defn(name="charge")
def charge_after_one_retry(order: str) -> dict[str, Any]:
    if charge_after_one_retry.attempts == 0:  # type: ignore[attr-defined]
        charge_after_one_retry.attempts += 1  # type: ignore[attr-defined]
        raise ActivityFailure("payments.gateway_busy", "retry me")
    return {"amount": 99, "receipt": "paid"}


class LongPollServer:
    """Holds each long-poll for its window unless due work arrives.

    The first attempt fails, and the Server makes the retry due 0.1 s later.
    A retry schedules no workflow task, so the workflow poll stays empty until
    the retried attempt completes and the recorded history is delivered.
    """

    def __init__(self) -> None:
        self.ready: list[tuple[float, dict[str, Any]]] = [(time.monotonic(), self.activity_task(1))]
        self.changed = asyncio.Event()
        self.workflow_task_ready = asyncio.Event()
        self.attempts: list[float] = []
        self.completion: dict[str, Any] | None = None

    @staticmethod
    def activity_task(attempt: int) -> dict[str, Any]:
        return {
            "task_id": f"activity-task-{attempt}", "activity_attempt_id": f"attempt-{attempt}",
            "activity_type": "charge", "attempt_number": attempt, "payload_codec": "avro",
            "arguments": serializer.envelope(FIXTURE["workflow"]["input"], codec="avro"),
        }

    async def poll_workflow_task(self, **kwargs: Any) -> dict[str, Any] | None:
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self.workflow_task_ready.wait(), timeout=kwargs["timeout"])
        if not self.workflow_task_ready.is_set():
            return None
        self.workflow_task_ready.clear()
        return {
            "task_id": "workflow-task-2", "workflow_task_attempt": 1,
            "workflow_type": FIXTURE["workflow"]["type"], "workflow_id": "wf-retry",
            "run_id": FIXTURE["workflow"]["run_id"], "payload_codec": "avro",
            "arguments": serializer.encode(FIXTURE["workflow"]["input"]), "history_events": FIXTURE["history"],
        }

    async def poll_activity_task(self, **kwargs: Any) -> dict[str, Any] | None:
        deadline = time.monotonic() + kwargs["timeout"]
        while True:
            now = time.monotonic()
            due = [entry for entry in self.ready if entry[0] <= now]
            if due:
                self.ready.remove(due[0])
                self.attempts.append(now)
                return due[0][1]
            if now >= deadline:
                return None
            wake = min([deadline, *(available for available, _ in self.ready)])
            self.changed.clear()
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self.changed.wait(), timeout=max(0.0, wake - now))

    async def fail_activity_task(self, **kwargs: Any) -> dict[str, str]:
        assert kwargs["failure_type"] == "payments.gateway_busy"
        self.ready.append((time.monotonic() + RETRY_BACKOFF, self.activity_task(2)))
        self.changed.set()
        return {"outcome": "failed"}

    async def complete_activity_task(self, **kwargs: Any) -> dict[str, str]:
        assert kwargs["task_id"] == "activity-task-2"
        self.workflow_task_ready.set()
        return {"outcome": "completed"}

    async def complete_workflow_task(self, **kwargs: Any) -> dict[str, str]:
        self.completion = kwargs
        return {"outcome": "completed"}

    async def describe_workflow(self, workflow_id: str) -> WorkflowExecution:
        status = "completed" if self.completion is not None else "running"
        return WorkflowExecution(workflow_id, FIXTURE["workflow"]["run_id"], FIXTURE["workflow"]["type"], status)


@pytest.mark.asyncio
async def test_run_until_delivers_activity_retry_within_one_poll_window(mock_client: AsyncMock) -> None:  # noqa: F811
    charge_after_one_retry.attempts = 0  # type: ignore[attr-defined]
    server = LongPollServer()
    for name in ("poll_workflow_task", "poll_activity_task", "fail_activity_task",
                 "complete_activity_task", "complete_workflow_task", "describe_workflow"):
        getattr(mock_client, name).side_effect = getattr(server, name)
    worker = Worker(
        mock_client, task_queue="orders", workflows=[RecoveredWorkflow], activities=[charge_after_one_retry],
        poll_timeout=POLL_WINDOW,
    )

    started = time.monotonic()
    execution = await worker.run_until(workflow_id="wf-retry", timeout=4 * POLL_WINDOW, poll_interval=0.01)
    elapsed = time.monotonic() - started

    assert execution.status == "completed"
    assert len(server.attempts) == 2
    # The retry is due 0.1 s after the first failure. Polling the lanes one at
    # a time parks an empty workflow long-poll first, so the retry waited out
    # at least one full window.
    assert server.attempts[1] - server.attempts[0] < POLL_WINDOW / 2
    assert elapsed < POLL_WINDOW / 2
    # The workflow lane, parked meanwhile, completes from the recorded history.
    assert server.completion is not None
    commands = server.completion["commands"]
    assert [command["type"] for command in commands] == ["complete_workflow"]
    assert serializer.decode_envelope(commands[0]["result"], codec="avro") == FIXTURE["expected"]["result"]
    assert worker._stop.is_set()
    assert worker._workflow_reserved == 0


@pytest.mark.asyncio
async def test_a_workflow_that_another_worker_completes_ends_the_wait(mock_client: AsyncMock) -> None:  # noqa: F811
    async def held(**kwargs: Any) -> None:
        await asyncio.sleep(kwargs["timeout"])

    mock_client.poll_workflow_task.side_effect = held
    mock_client.poll_activity_task.side_effect = held
    mock_client.describe_workflow.side_effect = [
        WorkflowExecution("wf-1", "run", "test-wf", status) for status in ("running", "completed")
    ]
    worker = Worker(
        mock_client, task_queue="q1", workflows=[RecoveredWorkflow], activities=[charge_after_one_retry],
        poll_timeout=30.0,
    )
    execution = await worker.run_until(workflow_id="wf-1", timeout=10.0)
    assert execution.status == "completed"


async def _settle() -> None:
    # Let every ready task run to its next suspension point. No wall-clock wait.
    for _ in range(50):
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_report_during_a_description_starts_the_next_description(mock_client: AsyncMock) -> None:  # noqa: F811
    """A lane that reports while a description is running gets the next round promptly.

    Both lanes park in held long-polls afterwards, so a lost report would leave
    the loop waiting for another poll result that never comes.
    """
    described: list[asyncio.Event] = [asyncio.Event() for _ in range(4)]
    release: list[asyncio.Event] = [asyncio.Event() for _ in range(4)]
    release[0].set()
    statuses = ["running", "running", "completed"]
    calls = 0

    async def describe(workflow_id: str) -> WorkflowExecution:
        nonlocal calls
        index = calls
        calls += 1
        described[index].set()
        await release[index].wait()
        return WorkflowExecution(workflow_id, "run", "test-wf", statuses[index])

    polls = {"workflow": 0, "activity": 0}
    first_poll_entered = {"workflow": asyncio.Event(), "activity": asyncio.Event()}
    first_poll_return = {"workflow": asyncio.Event(), "activity": asyncio.Event()}

    def poll(kind: str) -> Any:
        async def held(**kwargs: Any) -> None:
            polls[kind] += 1
            if polls[kind] == 1:
                first_poll_entered[kind].set()
                await first_poll_return[kind].wait()
                return None
            await asyncio.get_running_loop().create_future()  # held until cancelled
        return held

    mock_client.describe_workflow.side_effect = describe
    mock_client.poll_workflow_task.side_effect = poll("workflow")
    mock_client.poll_activity_task.side_effect = poll("activity")
    worker = Worker(
        mock_client, task_queue="q1", workflows=[RecoveredWorkflow], activities=[charge_after_one_retry],
        poll_timeout=30.0,
    )
    running = asyncio.create_task(worker.run_until(workflow_id="wf-1", timeout=10.0, poll_interval=0.0))
    try:
        await asyncio.wait_for(first_poll_entered["workflow"].wait(), timeout=2.0)
        await asyncio.wait_for(first_poll_entered["activity"].wait(), timeout=2.0)

        # Lane A's empty result starts description 1, which stays in flight.
        first_poll_return["workflow"].set()
        await asyncio.wait_for(described[1].wait(), timeout=2.0)
        # Lane B reports while description 1 is still running.
        first_poll_return["activity"].set()
        await _settle()
        assert polls["activity"] == 1  # B waits for a description that starts after its result
        release[1].set()

        # Description 2 must start from B's report alone: lane A is now held
        # in its next long-poll and B has not polled again.
        await asyncio.wait_for(described[2].wait(), timeout=2.0)
        assert polls == {"workflow": 2, "activity": 1}
        release[2].set()
        execution = await asyncio.wait_for(running, timeout=2.0)
        assert execution.status == "completed"
        assert calls == 3
    finally:
        for event in release:
            event.set()
        if not running.done():
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
