"""Run the workflows of examples/parallel_saga.py, which has no activities of its own. For examples.sh."""

import asyncio
import os
import pathlib
import sys
from uuid import uuid4

from durable_workflow import Client, NonRetryableError, Worker, activity, workflow

sys.path.insert(0, str(pathlib.Path(__file__).parents[2] / "examples"))
from parallel_saga import ParallelTripQuote, TripBookingSaga  # noqa: E402

calls: list[str] = []


def step(name):
    @activity.defn(name=name)
    def run(*_args):
        calls.append(name)
        if name == "trip.charge":
            raise NonRetryableError("card refused")
        return name

    return run


@workflow.defn(name="trip.quote-hotel")
class QuoteHotel:
    def run(self, ctx):
        yield ctx.start_timer(1)
        return "hotel"


async def main():
    steps = ["quote-flight", "reserve-flight", "reserve-hotel", "charge", "cancel-flight", "cancel-hotel"]
    async with Client(os.environ["SERVER_URL"], token=os.environ["WORKFLOW_TOKEN"]) as client:
        queue = f"trips-{uuid4().hex}"
        workflows = [ParallelTripQuote, TripBookingSaga, QuoteHotel]
        activities = [step(f"trip.{name}") for name in steps]
        worker = Worker(client, task_queue=queue, workflows=workflows, activities=activities)
        running = asyncio.create_task(worker.run())

        async def run(kind):
            handle = await client.start_workflow(
                workflow_type=kind, workflow_id=f"{kind}-{queue}", task_queue=queue, input=[]
            )
            return await client.get_result(handle, timeout=60)

        quote = await run("parallel-trip-quote")
        assert quote == ["trip.quote-flight", ["hotel", None]], quote
        try:
            raise AssertionError(await run("trip-booking-saga"))
        except Exception as failure:
            assert "card refused" in str(failure), failure
        await worker.stop()
        await running
    undone = calls[calls.index("trip.charge") + 1:]
    assert undone == ["trip.cancel-hotel", "trip.cancel-flight"], calls
    print("the refused trip was undone:", undone)


asyncio.run(main())
