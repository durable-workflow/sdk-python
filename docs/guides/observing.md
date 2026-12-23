# Logs, metrics and traces

## Log from a workflow

`ctx.logger` is quiet while the worker repeats steps from the history, so each line appears
once:

```python
from durable_workflow import workflow


@workflow.defn(name="process-order")
class ProcessOrder:
    def run(self, ctx, order_id):
        ctx.logger.info("Processing order %s", order_id)
        return (yield ctx.schedule_activity("process", [order_id]))
```

In an activity, use `logging` as always.

## Metrics

```bash
pip install 'durable-workflow[prometheus]'
```

```python
from durable_workflow import Client, PrometheusMetrics

client = Client("http://localhost:8080", token="dev-token", metrics=PrometheusMetrics())
```

A worker uses its client's metrics.

| Metric | What it measures | Labels |
| --- | --- | --- |
| `durable_workflow_client_requests` | Requests to the Server | `method`, `route`, `plane`, `status_code`, `outcome` |
| `durable_workflow_client_request_duration_seconds` | How long they took | the same |
| `durable_workflow_worker_polls` | How often the worker asked for tasks | `task_kind`, `task_queue`, `outcome` |
| `durable_workflow_worker_poll_duration_seconds` | How long that took | the same |
| `durable_workflow_worker_tasks` | Finished tasks | the same |
| `durable_workflow_worker_task_duration_seconds` | How long they ran | the same |
| `durable_workflow_worker_task_schedule_to_start_seconds` | How long a task waited for a worker | `task_kind`, `task_queue` |

If the last one rises, you need more workers.

For another system, pass an object with `increment(name, value=1.0, tags=None)` and
`record(name, value, tags=None)`. `InMemoryMetrics` keeps the numbers for a test.

## Run code around every task

```python
from durable_workflow import PassthroughWorkerInterceptor


class LogActivities(PassthroughWorkerInterceptor):
    async def execute_activity(self, context, next):
        print("start", context.activity_type)
        try:
            return await next(context)
        finally:
            print("end", context.activity_type)
```

Pass it as `Worker(..., interceptors=[LogActivities()])`. The first one in the list is the
outermost. `execute_workflow_task` and `execute_query_task` do the same for workflow tasks
and queries.

## Traces

See [OpenTelemetry](../telemetry.md).
