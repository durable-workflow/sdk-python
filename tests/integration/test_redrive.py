"""A failed run that goes on from its failed step (`Client.redrive_workflow`)."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from durable_workflow import Client, Worker, activity

from .redrive_timer_clock_workflow import RedriveTimerClockWorkflow


async def test_a_redriven_run_keeps_its_results_and_its_time(server_url: str, server_token: str) -> None:
    ran: list[tuple[str, str]] = []

    @activity.defn(name="tests.redrive.first")
    async def first(name: str) -> str:
        ran.append(("first", ""))
        return f"Hello, {name}!"

    @activity.defn(name="tests.redrive.second")
    async def second(greeting: str, clock: str) -> str:
        ran.append(("second", clock))
        if len(ran) < 4:
            raise RuntimeError("not yet")
        return "resumed"

    queue = f"py-redrive-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:

        async def run_with_a_new_worker(run_id: str | None = None) -> tuple[str, dict[str, dict[str, Any]]]:
            """Run the workflow to its end, or a failed run of it from the failed step."""
            # Without a cache, every task replays the history.
            worker = Worker(client, task_queue=queue, workflows=[RedriveTimerClockWorkflow],
                            activities=[first, second], sticky_cache_capacity=0)
            # The Server compares the workflow's code with that of a registered worker.
            await worker._register()
            if run_id is None:
                handle = await client.start_workflow(
                    workflow_type="tests.python-redrive-timer-clock", workflow_id=queue, task_queue=queue,
                    input=["Taylor", 1],
                )
                run_id = handle.run_id
            else:
                run_id = (await client.redrive_workflow(queue, run_id)).run_id
            assert run_id
            await worker.run_until(workflow_id=queue, timeout=45)
            await worker.stop()
            return run_id, {event["event_type"]: event async for event in client.iter_history(queue, run_id)}

        source, events = await run_with_a_new_worker()
        assert "WorkflowFailed" in events
        fired = datetime.fromisoformat(events["TimerFired"]["timestamp"].replace("Z", "+00:00"))
        clock = fired.isoformat(timespec="microseconds")

        again, events = await run_with_a_new_worker(source)
        assert "WorkflowFailed" in events
        assert events["WorkflowStarted"]["payload"]["continued_from_run_id"] == source

        last, events = await run_with_a_new_worker(again)
        assert events["WorkflowStarted"]["payload"]["continued_from_run_id"] == again
        result = await client.get_workflow_handle(queue, run_id=last).result(timeout=10)

    assert len({source, again, last}) == 3
    # The first activity ran once, and the timer's time is that of the first run.
    assert ran == [("first", ""), ("second", clock), ("second", clock), ("second", clock)]
    assert result == {"greeting": "Hello, Taylor!", "timer_clock": clock, "resumed": "resumed"}
