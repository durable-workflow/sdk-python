# Workflows

A workflow is a class with a `run` method. It lists the steps of your process and
waits for each one with `yield`:

```python
from durable_workflow import workflow


@workflow.defn(name="fulfil-order")
class FulfilOrder:
    def run(self, ctx, order_id):
        payment = yield ctx.schedule_activity("charge", [order_id])
        yield ctx.start_timer(3600)
        yield ctx.schedule_activity("ship", [order_id])
        return {"payment": payment}
```

The Server records each step. When a worker restarts, `run` starts again from the top
and gets the recorded results, until it reaches the step that's still open. So write
`run` as `def`, not `async def`, and make it take the same steps each time:

- Use `ctx.random()`, `ctx.uuid4()` and `ctx.now()` instead of `random`, `uuid` and
  `datetime`. The worker warns you when it finds one of those.
- Put everything that touches the outside world into an [activity](activities.md).
- Use `yield ctx.side_effect(fn)` for a small value that `fn` computes and that may
  differ next time. The Server records it.

## Several steps at once

Yield a list to start several steps together. You get the results in the same order:

```python
@workflow.defn(name="quote")
class Quote:
    def run(self, ctx, customer_id):
        profile, shipping = yield [
            ctx.schedule_activity("load-profile", [customer_id]),
            ctx.start_child_workflow("quote-shipping", [customer_id]),
        ]
        return {"profile": profile, "shipping": shipping}
```

A list can hold activities, child workflows, timers and other lists. If a step fails, its
error is raised at the `yield`, and the other steps keep running. To choose something
else, use `ctx.parallel`:

```python
@workflow.defn(name="check")
class Check:
    def run(self, ctx, order_id):
        checks = yield ctx.parallel([
            ctx.schedule_activity("check-stock", [order_id]),
            ctx.schedule_activity("check-payment", [order_id]),
        ], on_failure="settle")
        return [str(check.failure) for check in checks if not check.succeeded]
```

`settle` waits for all of them and returns each result or failure. `cancel_remaining`
cancels the others and raises the first failure. A group can't hold local activities: put
those in a plain list. More about this:
[concurrency](https://durable-workflow.com/docs/features/concurrency/).

## The first of two steps

`ctx.select` waits for the first of two steps, for example to set a deadline:

```python
@workflow.defn(name="ship-in-time")
class ShipInTime:
    def run(self, ctx, order_id):
        first = yield ctx.select({
            "shipped": ctx.schedule_activity("ship", [order_id]),
            "deadline": ctx.start_timer(3600),
        })
        if first.key == "deadline":
            yield first.handles["shipped"].cancel()
        return first.key
```

For an approval with a deadline you don't need a race. Use `ctx.wait_condition` with a
`timeout`, as in [signals, updates and queries](messages.md).

- **A condition that is already true wins at once,** the first one in the list if there
  are several, and the race starts nothing. So when the signal has already arrived, an
  activity in the race doesn't start. If it has to run in any case, call it after the
  race.
- **The loser keeps running.** Get its result later with `yield first.handles[key]`, or
  cancel it with `yield first.handles[key].cancel()`. Only activities and timers can be
  cancelled like that. To cancel child workflows, start the race in a
  [cancellation scope](cancellation.md), cancel the scope and wait for the loser's handle.
- **A condition that lost isn't waited for any longer.** `yield first.handles[key]` begins a
  new wait for it, and its `timeout` starts anew. If the condition is already true, you get
  `True` at once.
- **These pairs work:** an activity and a timer, a child workflow and a condition, a child
  workflow and a timer, a condition and a timer. Instead of one child you can pass a list
  of them. With another pair the workflow task fails, and the run waits until you change
  the code.

## Child workflows

`yield ctx.start_child_workflow(...)` starts another workflow and waits for its result:

```python
@workflow.defn(name="order")
class Order:
    def run(self, ctx, order_id):
        return (yield ctx.start_child_workflow(
            "shipment", [order_id], task_queue="shipping", workflow_id=f"{order_id}-shipment",
        ))
```

Without `workflow_id` the Server chooses one. An ID that another workflow has, open or
closed, is refused, and the parent's task fails until you change the code. A failed
child raises `ChildWorkflowFailed`.

If the workflow is cancelled while it waits for the child, the child is cancelled too. The same
happens if the child's scope is cancelled, or another step of a group with `cancel_remaining`
fails. To keep the child running, pass `cancellation_policy="abandon"`.

More about this: [child workflows](https://durable-workflow.com/docs/features/child-workflows/).

## The time

- `ctx.now()` is the workflow's current time: the time the last step ended. After
  `ctx.wait_condition`, it's the time the condition became true or its `timeout` was up.
- `ctx.start_time` is the time the run started.

To wait, use `yield ctx.start_timer(seconds)`.

## Start again with a short history

A workflow that runs for months collects a long history. `continue_as_new` ends the
run and starts a new one with the same workflow ID and an empty history. Ask the Server
when it's time:

```python
@workflow.defn(name="order-feed")
class OrderFeed:
    def run(self, ctx, cursor=None):
        while True:
            budget = yield ctx.history_budget()
            if budget.continue_as_new_recommended:
                return ctx.continue_as_new(cursor)
            cursor = yield ctx.schedule_activity("next-batch", [cursor])
```

The new run stays on the build of the old one. With `target_build="promoted"` it moves
to the build that you promoted last.

## Undo finished steps

`ctx.saga()` remembers how to undo each step. If a later step fails, or the run is
cancelled, it runs these activities in reverse order:

```python
@workflow.defn(name="book-trip")
class BookTrip:
    def run(self, ctx):
        def book(saga):
            flight = yield ctx.schedule_activity("reserve-flight", [])
            saga.add_compensation("cancel-flight", [flight])
            hotel = yield ctx.schedule_activity("reserve-hotel", [])
            saga.add_compensation("cancel-hotel", [hotel])
            yield ctx.schedule_activity("charge", [])
            return "booked"

        return (yield from ctx.saga().run(book))
```

If undoing a step fails, the rest isn't undone, and `SagaCompensationFailed` names both
errors.

## Know which schedule started the run

In a run that a schedule started, `ctx.schedule_origin` has the `schedule_id` and the
`occurrence_time`, the time the run was due. Use that time to choose the day or hour
that the run works on, because it doesn't move when the run starts late. It's `None` for
a run that somebody triggered by hand, and `ctx.schedule_origin` is `None` without a
schedule.

## Signals, updates and queries

They let other programs talk to a running workflow. See [messages](messages.md).

## Change the code while runs are open

An open run repeats its steps with the new code, so a changed order of steps no longer
fits. `ctx.patched` keeps both ways:

```python
@workflow.defn(name="fulfil")
class Fulfil:
    def run(self, ctx, order_id):
        if (yield ctx.patched("review-first")):
            yield ctx.schedule_activity("review", [order_id])
        yield ctx.schedule_activity("ship", [order_id])
```

New runs take the new way. A run that has already passed this point keeps the old one.

You can change these at any time. A step that has already begun keeps what it began with, and
the new value counts from the next step on:

- timeouts, retry policy, cancellation policy and task queue of an activity or a child workflow,
  and a child's parent close policy
- how long a timer runs, and the time limit of a condition
- whether a cancellation scope is shielded
- `on_failure` of `ctx.parallel`, except from or to `"settle"`

The type and the order of the steps, their names and a child's own workflow ID have to stay.

- **Before you deploy,** [test the new code with a recorded run](testing.md#replay-a-recorded-run).
- **Before you remove the old way,** ask which open runs still need it:
  `await client.workflow_version_usage("fulfil", "review-first", 1)`. Keep it as long as
  `counts.legacy` or `counts.unknown` isn't 0. Then replace the `if` with
  `yield ctx.deprecate_patch("review-first")`.
- **For more than two ways** there's `ctx.get_version(change_id, 1, 3)`, which returns a
  number.

More about this: [versioning](https://durable-workflow.com/docs/features/versioning/).

## Call a service with Nexus

`yield ctx.call_nexus_service(endpoint, service, operation, [arguments])` calls an operation
of a registered service and waits for its result. An operation that fails raises
`NexusOperationFailed`. `ctx.start_nexus_operation` only waits until the service has
accepted the call.
