"""run_until delivers an activity retry without waiting out a workflow poll (sdk-python#416)."""
from __future__ import annotations

import asyncio
import contextlib
import time
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import ActivityFailure, activity, serializer
from durable_workflow.client import WorkflowExecution
from durable_workflow.worker import Worker
from tests.test_worker import TestWorkflow, mock_client  # noqa: F401  (shared fixture)

POLL_WINDOW = 2.0
RETRY_BACKOFF = 0.1


@activity.defn(name="tests.run-until.retry-once")
def retry_once(attempt: int) -> str:
    if attempt == 1:
        raise ActivityFailure("ledger.period_closed", "retry me")
    return "posted"


class LongPollServer:
    """Holds each long-poll for its window unless a due activity task arrives."""

    def __init__(self) -> None:
        self.ready: list[tuple[float, dict[str, Any]]] = [(time.monotonic(), self.task(1))]
        self.changed = asyncio.Event()
        self.completed = False
        self.attempts: list[float] = []

    @staticmethod
    def task(attempt: int) -> dict[str, Any]:
        return {
            "task_id": f"activity-task-{attempt}", "activity_attempt_id": f"attempt-{attempt}",
            "activity_type": "tests.run-until.retry-once", "attempt_number": attempt, "payload_codec": "avro",
            "arguments": serializer.envelope([attempt], codec="avro"),
        }

    async def poll_workflow_task(self, **kwargs: Any) -> None:
        # A retry schedules no workflow task, so this poll stays empty.
        await asyncio.sleep(kwargs["timeout"])
        return None

    async def poll_activity_task(self, **kwargs: Any) -> dict[str, Any] | None:
        deadline = time.monotonic() + kwargs["timeout"]
        while True:
            now = time.monotonic()
            due = [entry for entry in self.ready if entry[0] <= now]
            if due:
                self.ready.remove(due[0])
                self.attempts.append(now)
                return due[0][1]
            wake = min([deadline, *(available for available, _ in self.ready)])
            if now >= deadline:
                return None
            self.changed.clear()
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self.changed.wait(), timeout=max(0.0, wake - now))

    async def fail_activity_task(self, **kwargs: Any) -> dict[str, str]:
        assert kwargs["failure_type"] == "ledger.period_closed"
        assert kwargs.get("non_retryable", False) is False
        self.ready.append((time.monotonic() + RETRY_BACKOFF, self.task(2)))
        self.changed.set()
        return {"outcome": "failed"}

    async def complete_activity_task(self, **kwargs: Any) -> dict[str, str]:
        assert kwargs["task_id"] == "activity-task-2"
        self.completed = True
        return {"outcome": "completed"}

    async def describe_workflow(self, workflow_id: str) -> WorkflowExecution:
        return WorkflowExecution(workflow_id, "run", "test-wf", "completed" if self.completed else "running")


@pytest.mark.asyncio
async def test_run_until_delivers_activity_retry_within_one_poll_window(mock_client: AsyncMock) -> None:  # noqa: F811
    server = LongPollServer()
    for name in ("poll_workflow_task", "poll_activity_task", "fail_activity_task",
                 "complete_activity_task", "describe_workflow"):
        getattr(mock_client, name).side_effect = getattr(server, name)
    worker = Worker(
        mock_client, task_queue="q1", workflows=[TestWorkflow], activities=[retry_once],
        poll_timeout=POLL_WINDOW,
    )

    started = time.monotonic()
    execution = await worker.run_until(workflow_id="wf-retry", timeout=4 * POLL_WINDOW, poll_interval=0.01)
    elapsed = time.monotonic() - started

    assert execution.status == "completed"
    assert len(server.attempts) == 2
    # The retry is due 0.1 s after the first failure. Polling the lanes one at
    # a time parks an empty workflow long-poll first, so the retry waited
    # out at least one full window.
    assert server.attempts[1] - server.attempts[0] < POLL_WINDOW / 2
    assert elapsed < POLL_WINDOW / 2
    assert worker._stop.is_set()
