# The client

```python
from durable_workflow import Client


async def main():
    async with Client("http://localhost:8080", token="dev-token") as client:
        handle = await client.start_workflow(
            workflow_type="fulfil-order", task_queue="orders", workflow_id="order-42", input=["order-42"],
        )
        print(await handle.result())
```

## Without `async`

`durable_workflow.sync.Client` starts, signals, queries, updates, cancels and lists
workflows, and it manages schedules, namespaces and queues. It works in Django views and
scripts:

```python
from durable_workflow import sync


def place_order(order_id):
    with sync.Client("http://localhost:8080", token="dev-token") as client:
        handle = client.start_workflow(
            workflow_type="fulfil-order", task_queue="orders", workflow_id=order_id, input=[order_id],
        )
        return handle.result()
```

It has no `iter_…` methods, no `request_workflow_cancellation`, no maintenance and no
workers. For these, use `Client`. The [reference](../reference/sync.md) lists all methods.

## Settings from the environment

`Client.from_env()` reads these variables, which all SDKs share:

| Variable | What it sets |
| --- | --- |
| `DURABLE_WORKFLOW_SERVER_URL` | The address of the Server |
| `DURABLE_WORKFLOW_AUTH_TOKEN` | The token |
| `DURABLE_WORKFLOW_CLIENT_TOKEN`, `DURABLE_WORKFLOW_WORKER_TOKEN` | Separate tokens for clients and workers |
| `DURABLE_WORKFLOW_NAMESPACE` | The namespace, `default` if it isn't set |

If your Server gives out separate tokens, pass `control_token=` in the programs that start
workflows, and `worker_token=` in the workers.

## If the workflow ID is taken

A workflow ID is used once, and a closed workflow keeps it. A second start raises
`WorkflowAlreadyStarted`. With `duplicate_policy="use-existing"` you get the open run
instead, with its original input. To look at a workflow that exists, use
`client.get_workflow_handle(workflow_id)`.

## Deadlines

Without a deadline, a run may stay open forever. Set one when you start it:

- `execution_timeout_seconds` limits everything, including the runs that follow with
  `continue_as_new`.
- `run_timeout_seconds` limits one run.
- `timeout_cleanup_seconds` reserves time for
  [cleanup](cancellation.md#clean-up-before-a-deadline) before the end.

## Look at a run

```python
async def look(client):
    execution = await client.get_workflow_handle("order-42").describe()
    print(execution.status)
    async for event in client.iter_history("order-42", execution.run_id):
        print(event["event_type"])
    run = await client.get_run_activities("order-42", execution.run_id)
    for item in run.activities:
        print(item.activity_type, item.status)
```

## List workflows

```python
async def open_orders(client):
    async for execution in client.iter_workflows(workflow_type="fulfil-order", status="running"):
        print(execution.workflow_id)
```

`iter_workflows` fetches the next page when you need it. `list_workflows` returns one page
and a `next_page_token`.

**Search attributes** are fields of your own that you can filter by. Create the field once,
then set it at the start:

```python
async def by_region(client):
    await client.create_search_attribute("Region", "keyword")
    await client.start_workflow(
        workflow_type="fulfil-order", task_queue="orders", workflow_id="order-43", input=["order-43"],
        search_attributes={"Region": "eu"},
    )
    async for execution in client.iter_workflows(query='Region = "eu"'):
        print(execution.workflow_id)
```

A workflow changes them with `yield ctx.upsert_search_attributes({"Region": "us"})`. More
about types and filters: [search attributes](https://durable-workflow.com/docs/features/search-attributes/).

## Repair a run

If a workflow task fails because of the code, the run waits. Fix the code, restart the
worker, and call `await handle.repair()`. A failed run can be started again from its last
good step with `handle.redrive()`.

## Schedules

```python
from durable_workflow import ScheduleAction, ScheduleSpec


async def every_night(client):
    await client.create_schedule(
        schedule_id="nightly-report",
        spec=ScheduleSpec(cron_expressions=["0 2 * * *"], timezone="Europe/Berlin"),
        action=ScheduleAction(workflow_type="report", task_queue="reports"),
    )
```

`pause_schedule`, `resume_schedule`, `trigger_schedule`, `backfill_schedule` and
`delete_schedule` take the schedule's ID. `list_schedules` returns one page. Pass its
`next_page_token` to get the next.

## Namespaces, queues and maintenance

- **Namespaces:** `create_namespace`, `describe_namespace`, `list_namespaces`,
  `update_namespace`, `delete_namespace`.
- **Queues:** `list_task_queues`, `describe_task_queue`.
- **Workers:** `list_workers`, `describe_worker`.
- **Builds:** `list_task_queue_build_ids`, `drain_task_queue_build_id`,
  `resume_task_queue_build_id`, `promote_task_queue_build_id`.
- **Maintenance** needs an admin token: `repair_status`, `repair_pass`,
  `activity_timeout_status`, `activity_timeout_pass`, `retention_status`, `retention_pass`.

The [client reference](../reference/client.md) describes each of them.

## Requests that fail

The client repeats a request after a broken connection, a timeout, a 429 and a 5xx. Change
that with `Client(..., retry_policy=TransportRetryPolicy(...))`. It has nothing to do with
the retries of activities.

**Events from a webhook.** `send_webhook_bridge_event(...)` starts or signals a workflow for
an event of another system. An event that arrives twice counts once.

For a Server with a certificate of your own authority, pass `tls_context=`. The reference
[shows how](../reference/client.md#trust-a-private-certificate-authority).
