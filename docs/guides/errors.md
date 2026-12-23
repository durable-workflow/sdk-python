# Errors

## Tell the workflow what went wrong

Raise `ActivityFailure` with a type of your own. Workflows in every language can check
it:

```python
from durable_workflow import ActivityFailure, activity, workflow
from durable_workflow.errors import ActivityFailed


@activity.defn(name="post-invoice")
def post_invoice(invoice):
    raise ActivityFailure("period_closed", "The period is closed", non_retryable=True)


@workflow.defn(name="bill")
class Bill:
    def run(self, ctx, invoice):
        try:
            return (yield ctx.schedule_activity("post-invoice", [invoice]))
        except ActivityFailed as error:
            if error.exception_type == "period_closed":
                return "next month"
            raise
```

- `non_retryable=True` stops the retries. You can also list the type in the retry
  policy's `non_retryable_error_types`.
- `details=` sends a value along.
- If you wrap the error with `raise ... from error`, the type stays.
- Any other exception is reported with its class name and message, and it's retried.

## Tell it the cause

```python
from durable_workflow import FailureCause


@activity.defn(name="write-ledger")
def write_ledger(entry):
    busy = FailureCause("storage_busy", "Storage busy")
    raise ActivityFailure("ledger_unavailable", "The ledger didn't answer") from busy
```

The workflow reads them in `error.causes`, the nearest one first. The Server keeps causes
only if it runs with `DW_ACTIVITY_FAILURE_CAUSES_ENABLED=true`. Upgrade the workflow
workers before you turn that on.

**Very long errors.** An error keeps about 62 KiB of its message and 128 KiB of its stack.
What is cut off is marked with `[truncated ...]`. The type and the retry decision always
arrive. More in the [worker reference](../reference/worker.md#bounded-failure-reports).

## A worker that disappeared

If a worker dies or loses its connection for too long, the attempt fails. In the workflow,
`error.lease_loss_reason()` tells this from an error in your code: it's `None` for your
errors, and `worker_lost`, `lease_expired` or `worker_deregistered` otherwise.

## What a client gets

| Exception | When |
| --- | --- |
| `WorkflowFailed` | The workflow ended with an error |
| `WorkflowCancelled`, `WorkflowTerminated`, `WorkflowTimedOut` | It was stopped, or its time was up |
| `WorkflowAlreadyStarted` | The workflow ID is taken |
| `WorkflowNotFound`, `NamespaceNotFound`, `ScheduleNotFound` | It doesn't exist |
| `QueryFailed`, `SignalFailed`, `UpdateFailed`, `UpdateRejected` | The workflow didn't take the message |
| `Unauthorized` | The token is wrong, or it isn't allowed to do this |
| `InvalidArgument` | The Server refused the values you sent |
| `RuntimeCapabilityUnsupported` | The Server is too old for this function |
| `ServerError` | Any other answer of the Server |

`WorkflowCancelled` and `ActivityCancelled` aren't an `Exception`. Catch them by name.

## When the code no longer fits the history

If you change the steps of a workflow, an open run may not fit any more. Its task then
fails with `NonDeterministicReplayError`. The message names the file and the line. The run
isn't lost: deploy code that fits, then call `await handle.repair()`. To avoid this, see
[changing the code](workflows.md#change-the-code-while-runs-are-open).
