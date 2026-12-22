import asyncio
from uuid import uuid4

from durable_workflow import Client, Worker, activity, workflow


# An activity does the work that can fail: it calls APIs, databases and so on.
@activity.defn(name="greet")
def greet(name: str) -> str:
    return f"hello, {name}"


# A workflow yields activities. The Server records every result, so a restarted
# worker goes on where the workflow was.
@workflow.defn(name="greeter")
class GreeterWorkflow:
    def run(self, ctx, name):
        result = yield ctx.schedule_activity("greet", [name])
        return result


async def main():
    workflow_id = f"greet-{uuid4().hex}"
    async with Client("http://localhost:8080", token="dev-token") as client:
        worker = Worker(
            client,
            task_queue="python-workers",
            workflows=[GreeterWorkflow],
            activities=[greet],
        )
        handle = await client.start_workflow(
            workflow_type="greeter",
            workflow_id=workflow_id,
            task_queue="python-workers",
            input=["world"],
        )
        await worker.run_until(workflow_id=workflow_id, timeout=30.0)
        print(await client.get_result(handle))


if __name__ == "__main__":
    asyncio.run(main())
