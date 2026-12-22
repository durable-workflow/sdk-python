# Durable Workflow Python SDK

[![Quality Gate](https://sonarcloud.io/api/project_badges/measure?project=durable-workflow_sdk-python&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=durable-workflow_sdk-python)
[![CI](https://github.com/durable-workflow/sdk-python/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/durable-workflow/sdk-python/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/durable-workflow.svg)](https://pypi.org/project/durable-workflow/)
[![Python](https://img.shields.io/pypi/pyversions/durable-workflow.svg)](https://pypi.org/project/durable-workflow/)
[![License](https://img.shields.io/github/license/durable-workflow/sdk-python.svg)](LICENSE)

Build durable Python workflows and activities against a
[self-hosted Server](https://github.com/durable-workflow/server). The SDK uses
the same language-neutral runtime protocol as the first-party Go, PHP, Rust
and TypeScript SDKs.

## Run your first workflow

You need Docker, and Python 3.10 or later.

Start a Server on your machine. Clients and workers identify themselves with its
token, here `dev-token`.

```sh
docker run -d --name durable-workflow-server -p 127.0.0.1:8080:8080 \
  -e DW_AUTH_TOKEN=dev-token -e DW_WATERLINE_ENABLED=true \
  -e DW_WATERLINE_COOKIE_SECURE=false durableworkflow/server:3
until curl -sf http://localhost:8080/api/ready > /dev/null; do sleep 1; done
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
`docker rm -f durable-workflow-server` removes the Server and its data.

**Next:** [retry a failing activity, wait for a signal and call other
workflows](https://durable-workflow.com/docs/polyglot/python/). A worker that runs
for good calls `await worker.run()` in a process of its own. It finishes its running
tasks on SIGTERM and Ctrl+C. For production, use a
[Server with its own database and tokens](https://durable-workflow.com/docs/polyglot/server/).

## Connect to your Server

Pass the Server base URL to `Client`. The SDK appends its own `/api` paths.
Use scoped runtime credentials for the client and worker processes:

```python
client = Client(
    runtime_url,
    control_token=client_token,
    worker_token=worker_token,
    namespace=namespace,
)
```

Keep the client token in application processes and the worker token in worker
processes when deploying them separately.

### Configure from the environment

`Client.from_env()` (and `durable_workflow.sync.Client.from_env()`) reads the
same environment variables as every other Durable Workflow SDK:

| Setting | Variable | Also accepted, in order |
| --- | --- | --- |
| Server URL | `DURABLE_WORKFLOW_SERVER_URL` | `DURABLE_WORKFLOW_RUNTIME_URL` |
| Client token | `DURABLE_WORKFLOW_CLIENT_TOKEN` | `DURABLE_WORKFLOW_AUTH_TOKEN`, `DURABLE_WORKFLOW_TOKEN` |
| Worker token | `DURABLE_WORKFLOW_WORKER_TOKEN` | `DURABLE_WORKFLOW_AUTH_TOKEN`, `DURABLE_WORKFLOW_TOKEN` |
| Namespace | `DURABLE_WORKFLOW_NAMESPACE` (default `default`) | `DURABLE_WORKFLOW_RUNTIME_NAMESPACE` |
| Task queue | `DURABLE_WORKFLOW_TASK_QUEUE` | none |

`DURABLE_WORKFLOW_AUTH_TOKEN` is one token for both roles; the role-specific
names override it. The canonical name in the second column wins over its
aliases, an empty value counts as unset, and arguments passed to `from_env()`
win over the environment. `EnvironmentConfig.from_env().task_queue` returns the
task queue. Constructing `Client(...)` directly does not read the environment.

```python
from durable_workflow import Client, EnvironmentConfig, Worker

config = EnvironmentConfig.from_env()
async with Client.from_env() as client:
    worker = Worker(client, task_queue=config.task_queue or "python-workers", workflows=[GreeterWorkflow])
```

Workflow starts omit unset run and execution timeouts. Set
`run_timeout_seconds` or `execution_timeout_seconds` when you need a deadline.
See [workflow deadlines](docs/sdk-reference.md#workflow-deadlines).

## Capabilities

- Workflows, activities, child workflows, timers, and continue-as-new
- Signals, queries, validated updates, schedules, and message streams
- Activity retries, timeouts, cancellation, and heartbeats
- Deterministic parallel work, side effects, version markers, and sagas
- Replay verification and an in-process workflow test environment
- Avro payloads, optional Avro JSON payloads, external payload storage, metrics, and interceptors

See the [capability matrix](https://durable-workflow.com/docs/capabilities/)
for the complete cross-SDK contract.

## Documentation

- [Python SDK portal and API reference](https://python.durable-workflow.com/)
- [Python SDK guide](https://durable-workflow.com/docs/polyglot/python/)
- [Complete SDK reference](docs/sdk-reference.md)
- [Runnable examples](examples/)
- [Checkpointed batch source example](examples/CHECKPOINTED_BATCH.md) (SDK 2.18.0 accessor; synthetic provider)
- [Separate workflow and activity worker processes](docs/guides/separate-workers.md)
- [Sample App Django app](https://github.com/durable-workflow/sample-app/tree/main/apps/python-django): run it from a Sample App checkout with `scripts/dev python-django`

## Compatibility

Stable `2.x` SDK releases follow semantic versioning and negotiate runtime
capabilities with Server at startup. The installed package includes
`durable_workflow/server_compatibility.json`, matching the release declarations in
`pyproject.toml`. Its `supported-server-release-baselines` maps each supported
Server major to its minimum stable release. Readers validate every entry before
selection and refuse missing majors, malformed entries, or a contradiction with
the unchanged legacy `supported-server-versions` 2.x baseline. An absent map
retains legacy reader behavior. This declaration does not replace protocol or
capability negotiation. The [compatibility guide](https://durable-workflow.com/docs/compatibility/)
documents protocol and upgrade guarantees.

## Worker protocol and cooperative cancellation

Workers use protocol 1.20 by default. For a Server that supports only 1.19, set
`DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION=1.19`. This changes the request protocol
without enabling optional worker features.

Use `request_cancellation()` for bounded, replayable workflow cleanup. Opt in
against a Server that advertises protocol 1.20 and the required capabilities:
include `cooperative_cancellation` in the Worker's `capabilities`. Durable local callback
admission also needs `prepared_local_activities`, with
`prepared_local_activity_cancellation_policies` for explicit local policies.
Independently cancellable scopes remain disabled.

For synchronous Nexus completion waits, the cooperative worker also negotiates
`nexus_cooperative_cancellation` when Server advertises the installed
`workflow_run` binding. Owned target cleanup keeps the caller pending until the
Server commits delivery at the original call. Async and acceptance-only calls
keep their admission behavior. Existing terminal results and recorded legacy
Nexus histories retain their replay semantics.

The cooperative worker supervises async and synchronous activity callbacks
independently of application heartbeats. Existing terminal cancellation remains
available. See the [cancellation guide](docs/cooperative-cancellation-design.md)
for immutable context, operation policies, shielded cleanup and recovery.

A suspended replay is not a workflow exit. Python may run `finally` blocks and
context-manager exits when disposing of that replay. The SDK discards commands
and `ctx.logger` messages produced only by disposal; queries observe the state
at the pending command. Actual completion, failure and cooperative cancellation
run cleanup through the normal history, and cold replay uses its recorded
results. Put external cleanup in an Activity rather than direct I/O in a
finalizer, and use `ctx.cancellation_shield()` when that Activity must finish
after cancellation. The disposal guarantees require SDK 2.12.2 or later.

Both `await activity.context().heartbeat()` and synchronous
`activity.context().heartbeat_sync()` stop at an explicit Server refusal.
They raise `ActivityWorkerLost` (formerly `ActivityLeaseAuthorityLost`, still
importable under that name) with its original `.reason` for an
elapsed deadline, closed attempt or closed run. Cancellation continues to raise
`ActivityCancelled`. The worker submits no result or failure for an attempt
whose heartbeat refused continuation, even if application code catches that
exception. A heartbeat check acts only when called. Code that never heartbeats
can continue until it returns, subject to independent lease/cancellation
supervision; a running native thread cannot be forcibly stopped or its effects
undone by the SDK.

## Development

The installed `durable-workflow-replay-conformance` command runs an offline
Python replay shard. Its `sdk-python` artifact pin must match the installed
distribution version reported by `importlib.metadata.version("durable-workflow")`.
The report records that installed identity separately from the declared platform
tuple and fails if metadata is missing or the SDK pin differs. Replay success
does not prove installation or execution of the other declared artifacts; the
aggregate runner supplies its own verified installation receipts.

```bash
pip install -e '.[dev]'
ruff check src/ tests/
mypy src/durable_workflow/
pytest tests/ -m "not integration"
```

Integration tests use Docker and the published native Server image that
`docker-compose.test.yml` pins by digest, the same image CI's integration job
runs. Native Server is one process on its default SQLite database, so there is
nothing to build. [CI workflow](.github/workflows/ci.yml)

```bash
export COMPOSE_PROJECT_NAME=sdk-python-local
docker compose -f docker-compose.test.yml up -d --wait
SERVER_PORT=$(docker compose -f docker-compose.test.yml port server 8080 | sed 's/.*://')
DURABLE_WORKFLOW_SERVER_URL="http://127.0.0.1:$SERVER_PORT" DURABLE_WORKFLOW_AUTH_TOKEN=test-token pytest tests/integration/ -v
docker compose -f docker-compose.test.yml down -v
```

Connected cooperative cancellation cases are opt-in. In a manual CI run, set
`cooperative_qualification` to true to run them against the same pinned native
image on protocol 1.20; CI retains JUnit, raw observations and the image
authority for 90 days. Locally, set `DURABLE_WORKFLOW_COOPERATIVE_QUALIFICATION=1`
for pytest. These cases fail if the runtime does not discover the required
capability. Ordinary CI skips them. The PHP Server source (`server_commit`) and
Native source overlay (`native_commit`) qualification inputs were retired with
the PHP Server; see [tests/integration/COOPERATIVE.md](tests/integration/COOPERATIVE.md).

## License

[MIT](LICENSE)
