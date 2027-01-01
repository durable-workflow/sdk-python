# Workers

A worker asks the Server for tasks and runs your code:

```python
from durable_workflow import Client, Worker


async def main():
    async with Client("http://localhost:8080", token="dev-token") as client:
        worker = Worker(client, task_queue="orders", workflows=[FulfilOrder], activities=[charge])
        await worker.run()
```

`run()` ends when you call `await worker.stop()`. The worker then takes no new tasks and
waits up to `shutdown_timeout`, 30 seconds by default, for those that run. SIGTERM and
Ctrl+C do the same. If a task takes longer, the worker stops it and signs off at the
Server, for up to five seconds more. So give a container at least 15 seconds more than
`shutdown_timeout` to stop.
`run_until(workflow_id=..., timeout=...)` ends when that workflow has ended, which is handy
in scripts and tests.

You can also run workflows and activities in [separate processes](separate-workers.md).

## How many tasks run at once

A worker runs up to 10 workflow tasks and 10 activities at once. Change that with
`max_concurrent_workflow_tasks` and `max_concurrent_activity_tasks`. Activities without
`async` run in threads.

## When it refuses to start

- Two workflows or two activities have the same name: `DuplicateRegistrationError`.
- A workflow has `async def run`: `InvalidWorkflowDefinition`.
- The Server refuses the token, or speaks another version of the worker protocol.

If the Server isn't there yet, the worker waits for it.

## When the Server is away

The worker keeps running and asks again, first after a second and later every 30 seconds.
It keeps the result of a finished activity and sends it when the Server is back. An
activity that runs meanwhile goes on for as long as its lease lasts, up to 5 minutes. After
that the worker stops it, and the Server gives the activity to another worker, if its retry
policy allows another attempt.

If the Server comes back with an empty database, or no longer knows the worker because your
laptop slept for more than a day, the worker registers again and logs one line.

If the Server hears nothing from a worker for about a minute, it can give the worker's workflow
task to another worker. The first worker then takes no new tasks, finishes those that it has,
registers again and goes on. It logs one warning about it.

A token that a running worker can no longer use is tried again for 5 minutes. Then `run()`
raises `WorkerTokenRefused`. `refused_token_timeout` changes that time.

## Change code while workers run

- **Each worker process needs its own `worker_id`.** Leave it out, and each gets one. If a second
  process registers the same ID, the first one stops as `stop()` does: it takes no new tasks and
  finishes its activities. Then its `run()` raises an error that names the ID.
- **Restart workers after a change.** A worker can't register changed workflow code under
  the same `worker_id`.
- **`build_id`** names the version of your code. The Server can then move new runs to a new
  build while old runs finish on the old one.
- **`changed_arguments`** says what happens if your code calls a finished activity with
  other values than before. `off` ignores it, `warn` logs it, and `block` holds the run.

## Keep histories in memory

`Worker(..., sticky_cache_capacity=100)` keeps the histories of 100 runs, so the worker
doesn't download them again for each task. See [workflow cache](sticky-execution.md).

## Is it alive?

`worker.status()` tells a health check if the worker is connected and working. See
[health checks](worker-health.md).
