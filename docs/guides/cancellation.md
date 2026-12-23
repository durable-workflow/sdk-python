# Cancellation

There are two ways to stop a run:

- `handle.cancel()` and `handle.terminate()` end it at once. The workflow can't clean up.
- `handle.request_cancellation()` asks the workflow to stop and lets it clean up.

For the second one, start the worker with `capabilities=["cooperative_cancellation"]`. The
step that the workflow waits for then raises `WorkflowCancelled`:

```python
from durable_workflow import workflow
from durable_workflow.errors import WorkflowCancelled


@workflow.defn(name="reserve-stock")
class ReserveStock:
    def run(self, ctx, order_id):
        try:
            yield ctx.schedule_activity("reserve", [order_id])
            yield ctx.start_timer(3600)
        except WorkflowCancelled:
            with ctx.cancellation_shield():
                yield ctx.schedule_activity("release", [order_id])
            raise
```

Run the cleanup in `ctx.cancellation_shield()`, and raise the error again. Without the
shield, a step in the cleanup is cancelled too. `WorkflowCancelled` isn't an `Exception`,
so `except Exception` doesn't swallow it by accident.

## Wait in a race

If the workflow waits in `ctx.select()` for a condition or a child workflow, put the race
into a cancellation scope. Otherwise the cancellation never reaches the workflow, and the
run is closed without its cleanup when the time for it is over.

```python
@workflow.defn(name="order-with-approval")
class OrderWithApproval:
    def __init__(self):
        self.approved = False

    @workflow.signal("approve")
    def approve(self, approved):
        self.approved = approved

    def run(self, ctx, order_id):
        def approval(scope):
            return (yield ctx.select({
                "approved": ctx.wait_condition(lambda: self.approved, key="approved"),
                "too late": ctx.start_timer(48 * 3600),
            }))

        try:
            first = yield from ctx.cancellation_scope(approval)
        except WorkflowCancelled:
            with ctx.cancellation_shield():
                yield ctx.schedule_activity("release", [order_id])
            raise
        return first.key
```

Without another step in the race, you don't need `select()` or a scope. Give the condition a
time limit: `ctx.wait_condition(lambda: self.approved, key="approved", timeout=48 * 3600)`.

## Clean up before a deadline

A run that reaches its timeout is closed at once. To clean up first, reserve some of the
time when you start it, here the last minute:

```python
async def start(client):
    return await client.start_workflow(
        workflow_type="reserve-stock", task_queue="orders", workflow_id="order-42",
        input=["order-42"], execution_timeout_seconds=600, timeout_cleanup_seconds=60,
    )
```

The workflow then gets a `WorkflowTimeoutCleanupRequested`, which is also a
`WorkflowCancelled`, so the code above handles both.

## Cancel some steps and go on

A cancellation scope groups steps. Cancel the scope, and the workflow continues:

```python
from durable_workflow import CancellationScopeCancelled


@workflow.defn(name="ship")
class Ship:
    def run(self, ctx, order_id):
        def body(scope):
            first = yield ctx.select({
                "deadline": ctx.start_timer(3600),
                "shipment": ctx.schedule_activity("ship-order", [order_id]),
            })
            if first.key == "shipment":
                return "shipped"
            yield scope.cancel("shipment took too long")
            try:
                yield first.handles["shipment"]
            except CancellationScopeCancelled:
                return "cancelled"

        outcome = yield from ctx.cancellation_scope(body)
        yield ctx.schedule_activity("notify", [order_id, outcome])
        return outcome
```

- `scope.cancel()` raises nothing. The next step that you wait for in the scope raises
  `CancellationScopeCancelled`.
- After that, no new step starts in the scope. Clean up after the scope, or in
  `ctx.cancellation_shield()`.
- Scopes nest. Cancelling a scope also reaches the scopes inside it, except those opened
  with `shield_parent=True`.
- Lists, activities, child workflows, timers, conditions and `ctx.select` work in a scope.
  Local activities work there only if the Server supports it.

**From an update.** A handler can't `yield`, so keep the context that `run` gets, and call
`ctx.request_scope_cancellation(ctx.cancellation_scope_id(), "reason")`.
`cancellation_scope_id()` is the scope of the step that the run waits for, or `None`.

## What happens to an activity

Set `cancellation_policy` when you schedule it:

| Policy | What happens |
| --- | --- |
| `try_cancel` | The activity is told to stop, and the workflow goes on at once. This is the default. |
| `wait_cancellation_completed` | The workflow waits until the activity has stopped |
| `abandon` | The activity keeps running. It needs a `schedule_to_close_timeout`. |

An activity learns about it at its next [heartbeat](activities.md#long-activities).

## A step that this worker can't run

If a worker or the Server is too old for a step, that's no error in your workflow. No
`except` block runs, and no saga undoes anything. The task fails, the log says why, and
the run goes on when a suitable worker takes it.
