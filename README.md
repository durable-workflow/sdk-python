# Durable Workflow Python SDK

[![Quality Gate](https://sonarcloud.io/api/project_badges/measure?project=durable-workflow_sdk-python&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=durable-workflow_sdk-python)
[![CI](https://github.com/durable-workflow/sdk-python/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/durable-workflow/sdk-python/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/durable-workflow.svg)](https://pypi.org/project/durable-workflow/)
[![Python](https://img.shields.io/pypi/pyversions/durable-workflow.svg)](https://pypi.org/project/durable-workflow/)
[![License](https://img.shields.io/github/license/durable-workflow/sdk-python.svg)](https://github.com/durable-workflow/sdk-python/blob/main/LICENSE)

Write a process with many steps as ordinary Python code. After a crash or a deploy, it
carries on where it stopped. The steps are recorded by a
[Server](https://github.com/durable-workflow/server) that you run yourself. Workflows in
Python work together with those in Go, PHP, Rust and TypeScript.

## Run your first workflow

You need Docker, and Python 3.10 or later.

Start a Server on your machine. Clients and workers identify themselves with its
token, here `dev-token`.

```sh
docker rm -f durable-workflow-server >/dev/null 2>&1 || true
docker run -d --pull always --name durable-workflow-server \
  -p 127.0.0.1:8080:8080 \
  -v durable-workflow-quickstart:/app/database \
  -e DW_AUTH_TOKEN=dev-token \
  -e DW_WATERLINE_ENABLED=true \
  -e DW_WATERLINE_COOKIE_SECURE=false \
  durableworkflow/server:3 &&
until curl -sf http://localhost:8080/api/ready >/dev/null; do sleep 1; done &&
echo "The Server is ready."
```

Create a project with the SDK.

```sh
mkdir hello-workflow && cd hello-workflow
python3 -m venv .venv && . .venv/bin/activate
pip install durable-workflow
```

Save this program as `hello.py`. It is a worker, which runs your workflow and its
activity, and a client, which starts a run and waits for the result.

```python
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
```

Run it.

```sh
python hello.py
```

The program prints the result of the workflow:

```text
hello, world
```

Each start is a new run, so you can run the program as often as you like. Open
<http://localhost:8080/waterline> and enter `dev-token` to see your runs and their history.
This removes the Server and its data:
`docker rm -f durable-workflow-server && docker volume rm durable-workflow-quickstart`.

**Next:** the [Python guides](https://python.durable-workflow.com/guides/workflows/) show
retries, signals, child workflows, cancellation and tests.

## Connect to your own Server

Set these variables, which all SDKs share, and create the client with
`Client.from_env()`:

```sh
export DURABLE_WORKFLOW_SERVER_URL=https://workflows.example.com
export DURABLE_WORKFLOW_AUTH_TOKEN=...
export DURABLE_WORKFLOW_NAMESPACE=default
```

A worker that runs for good calls `await worker.run()` in a process of its own. It
finishes its running tasks on SIGTERM and Ctrl+C. For production, use a
[Server with its own database and tokens](https://durable-workflow.com/docs/polyglot/server/).

## Read more

- [Guides and API reference](https://python.durable-workflow.com/)
- [Concepts, for all SDKs](https://durable-workflow.com/docs/)
- [Examples](https://github.com/durable-workflow/sdk-python/tree/main/examples), and a
  [Django app](https://github.com/durable-workflow/sample-app/tree/main/apps/python-django)
- [Which Server versions work with this SDK](https://durable-workflow.com/docs/compatibility/)
- [Contributing](https://github.com/durable-workflow/sdk-python/blob/main/CONTRIBUTING.md)

## License

[MIT](https://github.com/durable-workflow/sdk-python/blob/main/LICENSE)
