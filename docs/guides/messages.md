# Signals, updates and queries

| | Changes the workflow | Returns an answer |
| --- | --- | --- |
| Signal | yes | no |
| Update | yes | yes |
| Query | no | yes |

```python
from durable_workflow import workflow


@workflow.defn(name="approval")
class Approval:
    def __init__(self):
        self.approved_by = None

    @workflow.signal("approve")
    def approve(self, name):
        self.approved_by = name

    @workflow.update("rename")
    def rename(self, name):
        self.approved_by = name
        return f"approved by {name}"

    @rename.validator
    def check_rename(self, name):
        if not name:
            raise ValueError("the name is empty")

    @workflow.query("status")
    def status(self):
        return {"approved_by": self.approved_by}

    def run(self, ctx):
        in_time = yield ctx.wait_condition(lambda: self.approved_by is not None, key="approved", timeout=86400)
        return self.approved_by if in_time else "nobody answered"
```

Handlers are ordinary methods. They can't `yield`, so they only change or read `self`.
`wait_condition` waits until its function returns true. With `timeout` it returns `False`
when the time is up.

A handler runs as soon as a worker takes up the workflow, before `run` goes on. So `run` can
also read `self` without waiting: it sees every signal and update that arrived before its
next step began. A replay sees the same.

The docs site explains when to use which: [signals](https://durable-workflow.com/docs/features/signals/),
[updates](https://durable-workflow.com/docs/features/updates/), [queries](https://durable-workflow.com/docs/features/queries/) and
[condition waits](https://durable-workflow.com/docs/features/condition-waits/).

## Send them

```python
async def approve_order(client):
    handle = client.get_workflow_handle("order-42")
    await handle.signal("approve", ["Ada"])
    receipt = await handle.query("status")
    return receipt["result"]
```

- **Queries** return a receipt. The answer is in `receipt["result"]`.
- **Updates** return a receipt too. By default the client waits only until the update is
  accepted. Pass `wait_for="completed"` to wait for the answer in `result`.
- **Fetch the answer later** with `client.update_outcome(workflow_id, update_id)`. As
  long as there's none, it raises `UpdateStillPending`.
- **A refused update** raises `UpdateRejected` with the message of your validator.
- **Wrong arguments** give `SignalFailed` or `QueryFailed`, with a `reason`.

## Start a workflow with its first signal

`client.signal_with_start(...)` starts the workflow, or takes the one that runs, and
sends the signal in the same step. So the signal can't get lost in between.

## Signal another workflow

```python
@workflow.defn(name="approver")
class Approver:
    def run(self, ctx, order_id):
        result = yield ctx.signal_external_workflow(order_id, "approve", ["Ada"])
        return result.outcome
```

A signal that can't be delivered raises nothing. `outcome` is then `target_not_found`,
`target_closed` or `rejected`, and `reason` says more.

## When arguments don't fit

- **An update** with arguments that the handler can't take fails, and so does one whose
  handler raises an error. The sender gets the error, and the run goes on.
- **A signal** with such arguments, or whose handler raises an error, stops the run,
  because it's part of the history and can't be skipped. The run goes on when a worker
  with a handler that accepts the signal takes over. So let handlers accept what older
  senders send.
- **Don't remove a handler** as long as runs are open that received its signal or update.
