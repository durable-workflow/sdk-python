"""A cancelled saga undoes its steps in reverse order, also in a scope (sdk-python#758)."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

from durable_workflow import Client, Worker, serializer
from tests.saga_workflows import SagaInAScope, book

#: Where the saga is, what is cancelled, and whether the saga is undoing its steps by then.
RUNS = [
    (where, cancelled, undoing)
    for undoing in (False, True)
    for where, cancelled in (
        ("root", "run"), ("scope", "run"), ("scope", "scope"), ("nested", "run"), ("nested", "scope"),
    )
]


async def test_a_cancelled_saga_undoes_its_steps(server_url: str, server_token: str) -> None:
    queue = f"py-saga-in-a-scope-{uuid.uuid4().hex[:8]}"

    async def run(client: Client, where: str, cancelled: str, undoing: bool) -> list[Any]:
        handle = await client.start_workflow(
            workflow_type="tests.replay.saga-in-a-scope", workflow_id=f"{queue}-{where}-{cancelled}-{undoing}",
            task_queue=queue, input=[where, undoing],
        )

        async def reached(*kinds: str, count: int = 1) -> list[dict[str, Any]]:
            while True:
                events: list[dict[str, Any]] = [event async for event in handle.iter_history()]
                if sum(event["event_type"] in kinds for event in events) >= count:
                    return events
                await asyncio.sleep(0.2)

        # The third activity is the first undo step.
        await (reached("ActivityStarted", count=3) if undoing else reached("TimerScheduled"))
        await (handle.cancel() if cancelled == "run" else client.update_workflow(handle.workflow_id, "stop"))
        events = await reached("WorkflowCancelled", "WorkflowCompleted")
        results = [event["payload"]["result"] for event in events if event["event_type"] == "ActivityCompleted"]
        return [serializer.decode_envelope(value, codec="avro") for value in results]

    async with Client(server_url, token=server_token, namespace="default") as client:
        worker = Worker(client, task_queue=queue, workflows=[SagaInAScope], activities=[book], poll_timeout=2)
        running = asyncio.create_task(worker.run())
        try:
            done = await asyncio.wait_for(asyncio.gather(*(run(client, *case) for case in RUNS)), timeout=80)
        finally:
            await worker.stop()
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
    assert dict(zip(RUNS, done, strict=True)) == {
        case: ["room", "car", "undo car", "undo room", "report"] for case in RUNS}
