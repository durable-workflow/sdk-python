# Testing

## Without a Server

`WorkflowEnvironment` runs a workflow in memory. Give it the results of the activities:

```python
from durable_workflow import workflow
from durable_workflow.testing import NEVER_FINISHES, WorkflowEnvironment


@workflow.defn(name="pay-order")
class PayOrder:
    def run(self, ctx, order_id):
        first = yield ctx.select({
            "payment": ctx.schedule_activity("charge", [order_id]),
            "deadline": ctx.start_timer(3600),
        })
        return first.key


def test_paid():
    env = WorkflowEnvironment()
    env.register_activity_result("charge", "paid")
    assert env.execute_workflow(PayOrder, "order-42") == "payment"


def test_too_late():
    env = WorkflowEnvironment()
    env.register_activity_result("charge", NEVER_FINISHES)
    assert env.execute_workflow(PayOrder, "order-42") == "deadline"
```

- **Timers** take no time. The run has a clock of its own, which jumps to the next timer.
- **An activity that fails:** `register_activity(name, function)` calls your function. It
  can raise an error to test the retries and the cleanup. An activity without `max_attempts`
  is tried again as on the Server, and after 100 failures in a row the test fails.
- **Child workflows:** `register_child_workflow_result(name, result)`, or
  `register_child_workflow(name, function)`.
- **Signals:** `signal(name, args, after=60)` sends one after 60 seconds of the run's clock.
- **Cancellation:** `cancel(after=60)` asks the run to stop. `execute_workflow` raises
  `WorkflowCancelled` when the cleanup is done.
- **What ran:** `env.mock_calls` lists the activities and child workflows in order.

**Nexus services:** `register_nexus_operation_result(...)` gives the answer of an operation.

Updates, queries and the cancellation of a scope need a [Server](#with-a-server). The
[reference](../reference/testing.md) has more examples.

## Replay a recorded run

Before you deploy changed workflow code, run it against the history of a real run. The test
fails if the code takes other steps than the recorded ones, which would stop an open run. If
the run has ended, the test also fails if the workflow now ends in
[another way](../reference/testing.md#compare-how-a-run-ends):

```python
from durable_workflow.testing import replay_history_file


def test_an_old_run_still_fits():
    replay_history_file(PayOrder, "tests/histories/pay-order.json")
```

To get such a file, use `dw workflow:history-export`, or
`await client.export_history(workflow_id, run_id)`.

**Changed arguments.** The test also fails if an activity would now get other arguments
than in the recorded run, for example because you renamed a field of the input. If you
changed them on purpose, name the activity:
`Replayer(workflows=[PayOrder], accept_changed_arguments=["charge"])`. See
[changed arguments](../reference/testing.md#find-changed-arguments).

## Many histories in CI

```bash
durable-workflow-replay-verify tests/histories --workflows my_app.workflows:all_workflows
```

## With a Server

Start a Server in the test, give each test its own task queue, and end the worker with the
workflow:

```python
async def run_order(client, queue):
    worker = Worker(client, task_queue=queue, workflows=[PayOrder], activities=[charge])
    handle = await client.start_workflow(
        workflow_type="pay-order", task_queue=queue, workflow_id=queue, input=["order-42"],
    )
    await worker.run_until(workflow_id=queue, timeout=30)
    return await handle.result()
```

[Testing](https://durable-workflow.com/docs/testing/) shows how to start the Server.
