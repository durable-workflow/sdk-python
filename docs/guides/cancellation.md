# Cancellation

There are two ways to stop a run:

- `handle.cancel()` asks the workflow to stop and lets it clean up.
- `handle.terminate()` ends it at once. The workflow can't clean up.

After `cancel()`, the step that the workflow waits for raises `WorkflowCancelled`:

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

Raise the error again after the cleanup. In a cancellation scope, the cleanup needs
`ctx.cancellation_shield()`, and elsewhere the shield does no harm. `WorkflowCancelled` isn't an
`Exception`, so `except Exception` doesn't swallow it by accident.

A local activity runs to its end first, and the next step raises the error.

The cleanup may take ten minutes. `handle.cancel(cleanup_timeout_seconds=60)` sets another
time, up to an hour. When it is over, the Server closes the run: its status is `cancelled` and
its `closed_reason` is `cleanup_timed_out`.

A run closes at once, without a cleanup, if no worker has picked it up or if its history has more
than 10,000 events. Let long workflows continue as new before that. You see it in the answer of
`cancel()`: its `cancellation_request` is `None`.

If the cleanup ends with another error, for example because `release` failed for good, or with
the cancellation of a scope that you cancelled yourself, the status is `cancelled` too, and the
`closed_reason` is `cleanup_failed`. `handle.result()` then raises a `WorkflowCancelled` that
names the error. Its `cleanup_failure` has the `type` and the `message`, and is `None` if the
cleanup went well.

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

**Clean up after a scope:**

```python
def ship_or_release(ctx, body, order_id):
    try:
        return (yield from ctx.cancellation_scope(body))
    except CancellationScopeCancelled:
        yield ctx.schedule_activity("release", [order_id])
        if ctx.is_cancellation_requested:
            raise  # The whole run was cancelled, not only the scope.
        return "released"
```

If the whole run is cancelled, the workflow gets the same error, once, where it leaves the
outermost scope. All its next steps are cleanup and need no shield. So check
`ctx.is_cancellation_requested` before you go on with other work: no later step tells you. An error
raised with `raise ... from error` counts too. If the code in the scope handles the error, the
next step outside raises `WorkflowCancelled`.

- `scope.cancel()` raises nothing. The next step that you wait for in the scope raises
  `CancellationScopeCancelled`.
- `scope.cancel()` reaches every open activity and child workflow that was started in the scope: the
  loser of a race, the members of a failed group, and also if your workflow ends right after it.
  A step with the policy `abandon` runs on.
- While the workflow is in a shield, the cancellation of the run and of the scopes around the
  shield waits. If the workflow has left a scope, that scope's own `cancel()` reaches its steps,
  also when you await them in a shield, and also when the run was cancelled before.
- After the shield, a waiting cancellation arrives at the next wait and stops all open steps that
  it covers, including those that were started in the shield. A step that must go on belongs in a
  scope that you open with `shield_parent=True`.
- If you wait later for a step that was still open when the cancellation arrived, you get the error again, also if the
  step has ended by then. The step that the workflow was waiting for counts as open. A step that had ended by itself
  before keeps its result or its error.
- After the error, no new step starts in the scope, except in a shield. A condition that is
  already true still returns `True`.
- The scope's cleanup time is 30 seconds, or what you set with
  `scope.cancel(cleanup_timeout_seconds=60)`. `error.context.remaining()` says how many seconds are
  left. The steps in the shield go on after that time, too.
- `ctx.saga()` has a shield of its own. If the run or the scope around it is cancelled while the
  saga undoes steps, it undoes the rest too.
- Scopes nest. Cancelling a scope also reaches the scopes inside it, except those opened
  with `shield_parent=True`. A scope inside that was cancelled before keeps its own cancellation,
  and its cleanup goes on. The next step that belongs to the outer scope raises the outer one.
- Lists, activities, child workflows, timers, conditions and `ctx.select` work in a scope.
  Local activities don't: use `ctx.schedule_activity(...)`.
- In a shield, after the scope was cancelled, a local activity does run. It belongs to the nearest
  scope that isn't cancelled, so it's refused if there is one around.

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

An activity learns about it at its next [heartbeat](activities.md#long-activities), which
raises `ActivityCancelled`. An activity that sends no heartbeats runs to its end.

**Stop activities that send no heartbeats.** `Worker(..., activity_processes=True)` runs each
activity in a process of its own, and ends the process when the activity is cancelled. This
costs time and memory for every activity. The activities and interceptors must be importable
from a module, and the script that starts the worker needs `if __name__ == "__main__":`.
Local activities still run in the worker's process.

## A step that this worker can't run

If a worker or the Server is too old for a step, that's no error in your workflow. No
`except` block runs, and no saga undoes anything. The task fails, the log says why, and
the run goes on when a suitable worker takes it.
