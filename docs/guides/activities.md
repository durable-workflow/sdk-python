# Activities

An activity does the work that can fail, such as a call to an API or a database. Write
it as an ordinary function, with or without `async`:

```python
from durable_workflow import activity


@activity.defn(name="charge")
def charge(order_id, amount):
    return f"charge-{order_id}-{amount}"
```

An activity may run more than once, for example when the worker dies before it reports
the result. So make it safe to repeat.

A function without `async` runs in a thread, so it can block. A function with `async` runs
in the worker's event loop. If it blocks there, for example with `time.sleep` or
`requests`, the whole worker stands still.

## Retries and deadlines

Without a retry policy, a failed activity is tried again without a limit: after 1 second,
then after twice as long each time, up to 100 seconds. The workflow waits for it. Say
`max_attempts=1` for a step that must not run twice, and set a deadline for a call that must
end at some time:

```python
from durable_workflow import ActivityRetryPolicy, workflow


@workflow.defn(name="pay")
class Pay:
    def run(self, ctx, order_id):
        return (yield ctx.schedule_activity(
            "charge", [order_id, 4200],
            retry_policy=ActivityRetryPolicy.exponential(
                max_attempts=5, initial_interval_seconds=1, maximum_interval_seconds=60,
                non_retryable_error_types=["card_declined"],
            ),
            start_to_close_timeout=30,
            schedule_to_close_timeout=600,
        ))
```

| Setting | What it limits |
| --- | --- |
| `max_attempts` | All attempts, the first one included. An `ActivityRetryPolicy` allows 3 unless you say otherwise; `None` means no limit |
| `start_to_close_timeout` | One attempt |
| `schedule_to_start_timeout` | The wait for a free worker |
| `schedule_to_close_timeout` | Everything, with all retries |
| `heartbeat_timeout` | The time between two heartbeats |

When all attempts are used up, the workflow gets an `ActivityFailed`. It gets one at once if
the activity was called with the wrong number of arguments, or raised an error that isn't
retryable. A local activity and a child workflow run once unless you set a policy. See
[errors](errors.md), and [timeouts](https://durable-workflow.com/docs/features/timeouts/) for how the limits work together.

## A key against doing it twice

`activity_execution_id` stays the same for every attempt of one call. Send it as the
idempotency key to a service that supports one:

```python
@activity.defn(name="refund")
def refund(order_id):
    key = activity.context().info.activity_execution_id
    return {"order": order_id, "idempotency_key": key}
```

If one activity makes several calls, add a suffix for each of them. The ID is `None` in
a test without a Server and in a local activity that runs outside a scope or group.

## Long activities

Call `heartbeat` from time to time, so the Server notices when the worker is gone. It
also tells the activity to stop:

```python
@activity.defn(name="import-rows")
async def import_rows(rows):
    context = activity.context()
    for number, row in enumerate(rows):
        await context.heartbeat({"done": number})
```

In a function without `async`, use `heartbeat_sync`. A heartbeat raises:

- `ActivityCancelled`, if the run or the activity was cancelled.
- `ActivityWorkerLost`, if this attempt no longer counts, for example because its
  deadline has passed. `reason` says why. Stop then. The Server takes no result.

If the Server can't be reached, `heartbeat` returns after a second at most, and the activity
goes on. The worker sends the newest heartbeat again until the Server answers.

`ActivityCancelled` isn't an `Exception`, so `except Exception` doesn't swallow it by
accident.

**Go on where the last attempt stopped.** `last_heartbeat_details()` returns what the
previous attempt sent last, or `None`. With [payload protection](payload-protection.md) it's
always `None`.

### One long blocking call

Send the heartbeats from a second thread. The
[activity reference](../reference/activity.md#heartbeats-during-one-blocking-call) has a
complete example.

## Local activities

`ctx.local_activity(...)` runs a short function inside the workflow's worker, without a
task of its own. It's faster, but if the worker dies before the step is recorded, the
function runs again:

```python
@workflow.defn(name="prepare")
class Prepare:
    def run(self, ctx, order_id):
        return (yield ctx.local_activity(
            "normalize", [order_id],
            retry_policy={"max_attempts": 2, "backoff_seconds": [1]},
            start_to_close_timeout=5,
        ))
```

Register the activity on the same worker.

`yield [ctx.local_activity(...), ctx.local_activity(...)]` runs several at the same time. If
one fails, the others still run to their end, and then the first failure in the list is
raised. The reason is that the worker records them together when all have ended, and nothing that
ran may be missing from the history. If the run is cancelled meanwhile, the list still finishes, and the next step raises
`WorkflowCancelled`.

A list can also hold local activities and other kinds of steps, for example a timer. The Server
then admits each local activity before it runs, which takes a few more requests. The same goes
for a local activity with a `cancellation_policy`. There are four differences:

- If one fails and gets another attempt, that begins when the others that are running have ended.
- If the worker dies during an attempt, the attempt has failed. The function runs again only if
  its `retry_policy` allows it.
- If the run is cancelled meanwhile, a coroutine is cancelled at once. Python can't stop any
  other function, so it gets `ActivityCancelled` at its next `heartbeat_sync()`. Without
  heartbeats it runs to its end, and only then does the run go on.
- The list ends with its first failure, like one without local activities. A local activity that
  is running then still runs to its end first. One that waits for its next attempt doesn't get it.

A list with other steps can't run in `ctx.cancellation_shield()`, except in the cleanup after the whole run
was cancelled. The workflow task then fails, and the run shows the reason. Put the local
activities in a list of their own there.

More about this:
[local activities](https://durable-workflow.com/docs/features/local-activities/).

## Keep activities on one worker

A worker session sends several activities to the same worker, for example because it
holds a downloaded file or a loaded model:

```python
from durable_workflow import WorkerSessionOptions


@workflow.defn(name="inspect-file")
class InspectFile:
    def run(self, ctx, job_id, url):
        session = WorkerSessionOptions(job_id, queue="files", requirements=("local-disk",))
        yield ctx.schedule_activity("download", [url], queue="files", worker_session=session)
        return (yield ctx.schedule_activity("inspect", [url], queue="files", worker_session=session))
```

Start the worker with `capabilities=["local-disk"]`. It keeps the session until the workflow
ends, also while no activity runs in it, but for no longer than `ttl_seconds` (30 minutes by default). If it stops or
dies, another worker takes the session over, but it doesn't have the file. So the second
activity must be able to fetch it again. More about this: [worker sessions](https://durable-workflow.com/docs/features/worker-sessions/).

## An activity without a workflow

`client.start_activity(...)` runs a single activity on a worker. Give each job its own
`activity_id`. If that ID is running already, you get `ActivityAlreadyStarted`, or with
`duplicate_policy="use-existing"` the job that runs.
