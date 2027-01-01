"""A waiting run is dropped after each replay, and Python runs its `finally` blocks. Nothing of that may come out."""

from __future__ import annotations

import asyncio
import gc
import logging
import sys
import uuid
from collections import Counter
from typing import Any

import pytest

from durable_workflow import Client, Worker, activity, workflow

calls: Counter[str] = Counter()


class Booking:
    def __init__(self, run: str) -> None:
        self.run = run

    def release(self) -> str:
        return f"{self.run} released"


@activity.defn(name="step")
def step(run: str, name: str) -> str:
    calls[f"{run} {name}"] += 1
    gc.collect()  # Another run may have been dropped just now.
    return name


@workflow.defn(name="dropped")
class Dropped:
    def __init__(self) -> None:
        self.kept: BaseException | None = None

    def run(self, ctx: workflow.WorkflowContext, run: str, form: str) -> Any:
        for number in range(3):
            yield from getattr(self, form)(ctx, run, number)
        return ctx.workflow_id

    def step(self, ctx: workflow.WorkflowContext, run: str, name: str) -> Any:
        return ctx.schedule_activity("step", [run, name])

    def throws(self, ctx: workflow.WorkflowContext, run: str, number: int) -> Any:
        booking: Any = None
        try:
            yield self.step(ctx, run, f"book {number}")
            booking = Booking(run)
        finally:
            ctx.logger.warning("releases %s %s", run, number)
            booking.release()

    def takes_a_step(self, ctx: workflow.WorkflowContext, run: str, number: int) -> Any:
        try:
            yield self.step(ctx, run, f"book {number}")
        finally:
            ctx.logger.warning("releases %s %s", run, number)
            yield self.step(ctx, run, f"release {number}")

    def catches_everything(self, ctx: workflow.WorkflowContext, run: str, number: int) -> Any:
        while True:
            try:
                yield self.step(ctx, run, f"book {number}")
                break
            except BaseException as error:
                ctx.logger.warning("caught %s %s", run, number)
                self.kept = error
        ctx.logger.warning("releases %s %s", run, number)

    def nests(self, ctx: workflow.WorkflowContext, run: str, number: int) -> Any:
        booked = False
        try:
            yield from self.takes_a_step(ctx, run, number)
            booked = True
        finally:
            if not booked:
                raise LookupError("nothing is booked")


FORMS = ("throws", "takes_a_step", "catches_everything", "nests")


async def test_no_other_run_notices(
    server_url: str, server_token: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    ignored: list[Any] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda raised: ignored.append(raised.exc_value))
    caplog.set_level(logging.WARNING)
    queue = f"py-dropped-{uuid.uuid4().hex[:8]}"
    runs = {f"{queue}-{form}-{number}": form for form in FORMS for number in range(3)}
    async with Client(server_url, token=server_token, namespace="default") as client:
        worker = Worker(client, task_queue=queue, workflows=[Dropped], activities=[step], poll_timeout=1)
        task = asyncio.create_task(worker.run())
        try:
            await asyncio.gather(*(
                client.start_workflow(workflow_type="dropped", workflow_id=run, task_queue=queue, input=[run, form])
                for run, form in runs.items()
            ))
            results = await asyncio.gather(*(client.get_workflow_handle(run).result(timeout=60) for run in runs))
        finally:
            await worker.stop()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    assert results == list(runs)

    releases = ("takes_a_step", "nests")
    assert calls == {
        f"{run} {name} {number}": 1 for run, form in runs.items() for number in range(3)
        for name in (["book", "release"] if form in releases else ["book"])
    }
    said = Counter(record.getMessage() for record in caplog.records)
    assert said == {f"releases {run} {number}": 1 for run in runs for number in range(3)}
    # Python itself says so about a workflow that goes on although it is told to end.
    assert {str(error) for error in ignored} == {"generator ignored GeneratorExit"}
