"""Capabilities, polling and task runs for integration fixtures that drive tasks without Worker.run()."""

from __future__ import annotations

import asyncio
import time
from typing import Any

from durable_workflow import Client, Worker
from durable_workflow.worker import (
    _WORKFLOW_TASK_REPORT,
    _transient_backoff,
    _transient_runtime_error,
    _WorkflowTaskReport,
)

MANUAL_WORKER_CAPABILITY_MANIFEST = {
    "local_activities": {
        "supported": False,
        "minimum_protocol_version": "1.18",
        "reason": "manual_worker_does_not_execute_record_local_activity",
    },
    "worker_sessions": {
        "supported": False,
        "minimum_protocol_version": "1.18",
        "reason": "manual_worker_has_no_session_lifecycle",
    },
    "sticky_execution": {
        "supported": False,
        "minimum_protocol_version": "1.18",
        "reason": "manual_worker_uses_complete_durable_history_replay",
    },
}


async def poll_workflow_task(
    client: Client,
    *,
    worker_id: str,
    task_queue: str,
    deadline_seconds: float = 30.0,
    poll_timeout: float = 5.0,
    until_task: bool = True,
) -> dict[str, Any] | None:
    """Poll for a workflow task the way ``Worker.run()`` does, for fixtures that drive tasks by hand.

    A transient runtime failure, such as native Server's retryable
    ``503 storage_unavailable`` when its SQLite store is busy, is retried with
    the worker's shared backoff instead of failing the fixture. With
    ``until_task``, an empty long poll is repeated until a task arrives or the
    deadline passes, so a loaded Server is not expected to deliver within one
    poll. Without it, the first answered poll, empty or not, is returned.
    """
    deadline = time.monotonic() + deadline_seconds
    failures = 0
    while True:
        remaining = deadline - time.monotonic()
        try:
            task = await client.poll_workflow_task(
                worker_id=worker_id, task_queue=task_queue, timeout=max(1.0, min(poll_timeout, remaining)),
            )
        except Exception as error:
            if not _transient_runtime_error(error):
                raise
            failures += 1
            delay = _transient_backoff(failures, error)
            if time.monotonic() + delay >= deadline:
                raise
            await asyncio.sleep(delay)
            continue
        failures = 0
        if task is not None or not until_task:
            return task
        if time.monotonic() >= deadline:
            return None


async def run_workflow_task(
    worker: Worker, task: dict[str, Any], *, deadline_seconds: float = 45.0,
) -> tuple[dict[str, Any], list[dict[str, Any]] | None]:
    """Run a polled workflow task until the Server acknowledges its outcome, as ``Worker.run()`` does.

    The worker resends a completion through transient Server failures only
    while the task's lease lasts. If the lease runs out first, nothing was
    recorded and the Server delivers the task again once the lease expires,
    so it is polled and run again. Returns the task that was acknowledged
    and the commands it produced.
    """
    deadline = time.monotonic() + deadline_seconds
    while True:
        report = _WorkflowTaskReport(task)
        token = _WORKFLOW_TASK_REPORT.set(report)
        try:
            commands = await worker._run_workflow_task(task)
        finally:
            _WORKFLOW_TASK_REPORT.reset(token)
        if report.completed or report.fault is not None:
            return task, commands
        redelivered = await poll_workflow_task(
            worker.client, worker_id=worker.worker_id, task_queue=worker.task_queue,
            deadline_seconds=max(1.0, deadline - time.monotonic()),
        )
        assert redelivered is not None, f"workflow task {task['task_id']} outcome was never acknowledged"
        task = redelivered
