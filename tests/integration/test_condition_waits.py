"""Conditions and messages against a Server, with a cold worker for every task that follows.

The workflows are those of the recorded runs, so each live run is also compared
with what a replay of its exported history gives. Set
``DURABLE_WORKFLOW_SERVER_URL`` to Server 3.77.0 or later.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timezone
from typing import Any

import pytest

from durable_workflow import Client, Replayer, UpdateFailed, Worker
from durable_workflow.workflow import CompleteWorkflow
from tests.integration.test_cancellation_scopes import history_of
from tests.integration.test_selection_pairs import kinds_of, payloads, until
from tests.recorded_workflows import WORKFLOWS, work
from tests.worker_observation import stop_and_drain


class Run:
    """One run, and a fresh worker whenever the test asks for one."""

    def __init__(self, client: Client) -> None:
        self.client = client
        self.queue = f"py-waits-{uuid.uuid4().hex[:10]}"
        self.worker: Worker | None = None

    async def start(self, workflow: str, *arguments: Any) -> None:
        await self.work()
        for _ in range(200):  # The start records the signals that the worker declares.
            if self.worker is not None and self.worker._registered:
                break
            await asyncio.sleep(0.05)
        self.handle = await self.client.start_workflow(
            workflow_type=f"recorded.{workflow}", workflow_id=self.queue, task_queue=self.queue, input=list(arguments),
        )

    async def work(self) -> None:
        self.worker = Worker(
            self.client, task_queue=self.queue, workflows=WORKFLOWS, activities=[work], poll_timeout=1.0,
            worker_id=f"{self.queue}-{uuid.uuid4().hex[:6]}", capabilities=["cooperative_cancellation"],
        )
        self.running = asyncio.create_task(self.worker.run())

    async def rest(self) -> None:
        if self.worker is not None:
            worker, self.worker = self.worker, None
            await stop_and_drain([worker], [self.running])

    async def finish(self) -> tuple[list[Any], list[dict[str, Any]]]:
        """The run's result and history. A replay of the export gives the same result."""
        result = await self.handle.result(timeout=60)
        export = await self.client.export_history(self.handle.workflow_id, self.handle.run_id)
        replayed = Replayer(workflows=WORKFLOWS).replay(export, cancellation_scopes=True)
        assert replayed.commands[-1] == CompleteWorkflow(result)
        return result, await history_of(self.handle)


@pytest.fixture
async def run(server_url: str, server_token: str) -> Any:
    async with Client(server_url, token=server_token, namespace="default") as client:
        started = Run(client)
        yield started
        await started.rest()


@pytest.mark.parametrize("workflow,arguments", [("wait", (2, None)), ("wait", (2, 60)), ("scope", (2, 60))])
async def test_a_wait_opens_once_and_the_run_goes_on_at_the_time_it_ended(
    run: Run, workflow: str, arguments: tuple[Any, ...],
) -> None:
    await run.start(workflow, *arguments)
    await until(run.handle, "ConditionWaitOpened")
    await run.handle.signal("add", ["first"])
    await until(run.handle, "SignalApplied")
    await run.rest()
    await run.handle.signal("add", ["second"])
    await run.work()
    result, history = await run.finish()
    assert len(payloads(history, "ConditionWaitOpened")) == 1
    (satisfied,) = payloads(history, "ConditionWaitSatisfied")
    ended = datetime.fromisoformat(satisfied["resolved_at"].replace("Z", "+00:00")).astimezone(timezone.utc)
    assert result[0] == [True, ["first", "second"], ended.isoformat()]


async def test_a_lost_race_ends_the_wait_and_a_new_one_can_follow(run: Run) -> None:
    await run.start("race", 2, 2, True)
    await until(run.handle, "ConditionWaitOpened")
    await run.handle.signal("add", ["first"])
    await until(run.handle, "SelectionResolved")
    await run.rest()
    await run.handle.signal("add", ["second"])
    await run.work()
    result, history = await run.finish()
    assert result[0][0][0] == "timer"
    assert result[1][:2] == [True, ["first", "second"]]
    assert payloads(history, "SelectionResolved")[0]["operation_kind"] == "timer"


async def test_what_is_already_true_ends_at_once_and_starts_nothing_else(run: Run) -> None:
    await run.start("already-true", 1)
    await until(run.handle, "ConditionWaitOpened")
    await run.handle.signal("add", ["first"])
    result, history = await run.finish()
    assert [entry[0] for entry in result] == [True, True, False, "approved", "end"]
    # The race's activity never started: only the step after the race did.
    assert kinds_of(history).count("ActivityScheduled") == 1
    assert "SelectionResolved" not in kinds_of(history)


async def test_a_task_answers_every_update_and_goes_on_with_the_workflow(run: Run) -> None:
    await run.start("steps", 2)
    await until(run.handle, "ActivityStarted")
    await run.rest()
    await run.handle.signal("add", ["signal"])
    updates = []
    for item in ("refuse", "throw", "fine"):
        updates.append(asyncio.create_task(run.handle.update("note", [item], wait_for="completed")))
        await asyncio.sleep(0.3)
    await run.work()
    answers = await asyncio.gather(*updates, return_exceptions=True)
    assert [isinstance(answer, UpdateFailed) for answer in answers] == [True, True, False], answers
    result, history = await run.finish()
    assert result[-1][1] == ["signal", "before the throw", "update fine"]
    task = {event.get("workflow_task_id") for event in history if event["event_type"] == "UpdateCompleted"}
    assert len(task) == 1, "one task answers all three"
