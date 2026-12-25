"""An outer scope that is cancelled after the scope inside it, against a real Server (sdk-python#733)."""

from __future__ import annotations

import asyncio
import uuid

from durable_workflow import Client, Worker, activity
from tests.overlapping_scopes_workflows import OuterScopeAfterInner

LEFT = ["inner: inner", "cleanup timer: ok", "left inner: inner"]
CLEANED = ["inner: inner", "cleanup timer: ok", "cleanup activity: ok", "left inner: inner"]
OUTER = ["outer cleanup: ok", "left outer: outer"]
#: When the outer scope is cancelled, the step that waits then, how it is cancelled, what the steps got, and the
#: recorded event (with its number) after which the test cancels it.
RUNS = [
    ("after", "timer", "update", [*LEFT, "wait: outer", *OUTER, "after: ok"], ("TimerScheduled", 3)),
    ("after", "activity", "update", [*LEFT, "wait: outer", *OUTER, "after: ok"], ("ActivityStarted", 1)),
    ("after", "timer", "run", [*LEFT, "wait: outer", *OUTER, "after: run"], ("TimerScheduled", 3)),
    ("after", "activity", "run", [*LEFT, "wait: outer", *OUTER, "after: run"], ("ActivityStarted", 1)),
    # The shield of the cleanup holds the run's cancellation back, and not yet one by the workflow (server#2054).
    ("cleanup", "timer", "run", [CLEANED[0], "wait: ok", *CLEANED[1:], "outer: outer", *OUTER, "after: run"],
     ("TimerScheduled", 2)),
    ("cleanup", "activity", "update", [CLEANED[0], "wait: outer", *CLEANED[1:], "outer: outer", *OUTER, "after: ok"],
     ("ActivityStarted", 1)),
    ("together", "timer", "update", [*CLEANED, "outer: outer", *OUTER, "after: ok"], ("TimerScheduled", 1)),
    ("self", "timer", "workflow", [*LEFT, "outer: outer", *OUTER, "after: ok"], None),
]


async def test_each_scope_gets_its_own_cancellation(server_url: str, server_token: str) -> None:
    queue = f"py-overlapping-scopes-{uuid.uuid4().hex[:8]}"
    reports: dict[str | None, list[str]] = {}

    @activity.defn(name="step")
    async def step(name: str) -> str:
        if name == "wait":
            await asyncio.sleep(4)
        return name

    @activity.defn(name="report")
    async def report(seen: list[str]) -> None:
        reports[activity.context().info.workflow_id] = seen

    async def run(client: Client, when: str, wait: str, by: str, reached: tuple[str, int] | None) -> list[str]:
        handle = await client.start_workflow(
            workflow_type="tests.replay.outer-scope-after-inner", workflow_id=f"{queue}-{when}-{wait}-{by}",
            task_queue=queue, input=[when, wait],
        )
        while reached:
            events = [event["event_type"] async for event in handle.iter_history()]
            if events.count(reached[0]) >= reached[1]:
                break
            await asyncio.sleep(0.2)
        if by == "update":
            await client.update_workflow(handle.workflow_id, "stop")
        if by != "run":
            seen: list[str] = await handle.result(timeout=60)
            return seen
        await client.cancel_workflow(handle.workflow_id)
        while (await handle.describe()).status != "cancelled":
            await asyncio.sleep(0.2)
        return reports[handle.workflow_id]

    async with Client(server_url, token=server_token, namespace="default") as client:
        worker = Worker(
            client, task_queue=queue, workflows=[OuterScopeAfterInner], activities=[step, report], poll_timeout=2,
        )
        task = asyncio.create_task(worker.run())
        try:
            results = await asyncio.wait_for(asyncio.gather(*(
                run(client, when, wait, by, reached) for when, wait, by, _, reached in RUNS)), timeout=80)
            assert results == [seen for _, _, _, seen, _ in RUNS]
        finally:
            await worker.stop()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
