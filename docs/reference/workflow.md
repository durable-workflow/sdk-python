# Workflow

## Workflow and run identity

Workflow code reads its task-bound identity through the read-only
`ctx.workflow_id` and `ctx.run_id` properties. The values remain the same when
that run suspends and replays. After continue-as-new, the successor retains the
workflow ID and receives a new run ID; passing an older ID as workflow input
does not change the context identity.

Use these values to correlate an activity or log entry with its workflow and
run. To inspect status from outside workflow code, use
[`Client.describe_workflow()`](client.md) or a workflow query instead of an
activity that repeatedly polls its own run.

## Code that gives the same answer twice

A worker rebuilds an open run by running its code again from the start, with the
recorded results of its steps. So the code must take the same way each time:

| Instead of | Use |
| --- | --- |
| `time.time()`, `datetime.now()` | `ctx.replay_now()` |
| `uuid.uuid4()` | `ctx.uuid4()` |
| `random.random()` | `ctx.random().random()` |
| `time.sleep(5)`, `asyncio.sleep(5)` | `yield ctx.sleep(5)` |
| a request, a query, a file, an environment variable | an activity |

`ctx.replay_now()` is the time of the latest recorded step. Inside a cancellation
scope it isn't available: use `yield ctx.side_effect(time.time)` there, which
records the worker's clock. `ctx.now()` stays at the time the run started.

A worker and the test environment warn about the clock and random calls in this
table with a `NonDeterministicCallWarning`, once per call, with file and line. They
find the calls in the code of the workflow and of the functions that it calls, but
not in installed packages. A sleep or a request isn't reported. To silence the
warning for a value that doesn't matter, for example in a log line, use
`warnings.filterwarnings("ignore", category=NonDeterministicCallWarning)`.

If a replay takes another way than the recorded run, its workflow task fails with
`NonDeterministicReplayError`.

## Signal, update and query handlers

Handlers decorated with `@workflow.signal` or `@workflow.update` must be
synchronous functions. Coroutine
(`async def`), async-generator and generator handlers are rejected with
`InvalidWorkflowDefinition` when the workflow is defined, registered or replayed,
including inherited handlers. Returning an asynchronous or generator value from
a synchronous wrapper is also refused.

Queries and update validators may be synchronous or `async def`. The Worker
awaits their results; queries retain their original deadline and cancellation
authority. The local synchronous `query_state()` and `validate_update()` helpers
refuse asynchronous results with `QueryFailed` and `UpdateRejected` respectively
and close returned coroutines. Generator and async-generator query or validator
handlers are rejected at definition or registration.

A `ctx` method such as `ctx.schedule_activity(...)` only describes a step. `yield`
runs it and returns its result. Without `yield` nothing runs, so the worker fails
the workflow task and names the call and its line, and the run waits for a
corrected worker:

- a step whose value is dropped, as in a line with only `ctx.sleep(5)`;
- a step inside a result or inside another step's arguments;
- `if ctx.patched("..."):` or `if ctx.wait_condition(...):`, which would always be
  true.

A step that the code keeps and never uses isn't an error. A forgotten
`yield from` for a helper generator isn't found.

For a type checker, `run` is a generator that returns the workflow's result:

```python
from collections.abc import Generator
from typing import Any

from durable_workflow import workflow
from durable_workflow.workflow import WorkflowContext


@workflow.defn(name="greeter")
class GreeterWorkflow:
    def run(self, ctx: WorkflowContext, name: str) -> Generator[Any, Any, str]:
        greeting: str = yield ctx.schedule_activity("greet", [name])
        return greeting
```

Each replay constructs the workflow instance before executing `run()`. Signals
already present at workflow start are applied after `run()` reaches its first
yield, so constructor and pre-yield initialization happen before those handlers.
Signal and update handlers mutate that replayed state; queries inspect it and
update validators check a request before acceptance. Put durable activities,
timers and child workflow commands in `run()`, not in a handler. The one
exception is cancelling a cancellation scope: an update handler can pass the
scope that `ctx.cancellation_scope_id()` names to
`ctx.request_scope_cancellation()`, and the worker sends the request with the
update's result. See
[Cancel a scope from an update](../sdk-reference.md#cancel-a-scope-from-an-update).

An exception from a signal handler faults the workflow task instead of failing
the run. While history has no record of the signal's application
(`SignalApplied`, a `ConditionWaitSatisfied` naming the signal, or the instance
message cursor advanced to it), the fault is `SignalHandlerFailed`
(`reason: signal_handler_failed`), and a worker with a fixed handler resumes
the run. Once history records the application, it is a
`NonDeterministicReplayError` with `reason: recorded_command_detail_mismatch`,
and the Server holds the run for repair. A missing handler faults the task
only when a `SignalApplied` or a `ConditionWaitSatisfied` names the signal.
Otherwise the signal is skipped. Starting with Native Server 3.38.1, a
handled signal leaves a `SignalApplied` event when its task completes
successfully and the worker declared the handler at registration, including
when the condition stays false. Histories from older versions can have only a
cursor advance for these signals on runs started without a signal contract.
Keep a signal handler registered while runs that used it are open. See
[Workflow signals, queries, and updates](../sdk-reference.md#workflow-signals-queries-and-updates).
Update-handler exceptions fail the update, validator exceptions reject it,
and query-handler exceptions fail the query. They do not silently succeed.

Workflow retry and timeout settings are durable command budgets. Use
`ActivityRetryPolicy` on `ctx.schedule_activity(...)` for activity attempts and
`ChildWorkflowRetryPolicy` on `ctx.start_child_workflow(...)` for child workflow
attempts. Use `TransportRetryPolicy` only for client HTTP retries.

## Durable delay resolution

`ActivityRetryPolicy` uses whole-second durable retry intervals:

| Parameter | Accepted value and conversion |
| --- | --- |
| `initial_interval_seconds` | Non-negative float. Each generated interval is rounded up to a whole second. `0.1` becomes `1`. |
| `maximum_interval_seconds` | Optional non-negative float. Caps the generated interval before rounding, so a cap of `0.1` still encodes one second. |
| `backoff_seconds` | Explicit list of integer seconds. Use integers rather than fractional values. |

`ctx.start_timer(seconds)` takes integer seconds. `ctx.sleep(seconds)` accepts
a float and rounds positive fractions up to the next whole second. Zero stays
zero. These are durable scheduling delays, so queue latency or worker load can
make actual execution later. HTTP transport retry delays are a separate policy
and do not use this durable-command conversion.

Use `ctx.call_nexus_service(...)` from workflow code to start a Nexus service
operation durably. Admission uses the leased workflow command. Synchronous
completion waits remain suspended until a durable terminal service event,
then replay returns `NexusOperationResult` or raises `NexusOperationFailed`
at the yield point. Use `ctx.start_nexus_operation(...)` to return after
acceptance. Older recorded Nexus side-effect results still replay.

A Nexus call needs a Server that lists `start_service_operation` in its worker
`supported_workflow_task_commands`. Native Server releases through 3.56.0 do
not. Against such a Server, a call with nothing recorded raises
`ServiceOperationsUnavailable` at the yield, and nothing is sent. Uncaught, it
fails the run once with that type and the message
`service_operations_unavailable: the connected runtime did not advertise
start_service_operation support.` The refusal is not recorded in history, so a
run that catches it and continues replays differently once the Server runs
the command.

Use `ctx.signal_external_workflow(workflow_id, signal_name, args)` to signal
another workflow durably. The yield resumes with an `ExternalSignalResult`
whose `outcome` is `delivered`, `target_not_found`, `target_closed` or
`rejected`. Undelivered signals are returned values, not exceptions. The
signal is recorded once in history and replay never sends it again. It needs
native Server 3.15.0 or later, which advertises `signal_external_workflow`.

Yield a list for deterministic parallel composition. Lists may nest and may
mix activity, child-workflow, and timer commands; the resolved value has the
same nested shape and input order. Every leaf emits the shared
`parallel_group_*` metadata and uses its ordinary Server command.

Use `ctx.saga().run(forward)` for sequential reverse-order compensation.
Register each compensation only after its forward activity completes. The
helper compensates on failure and raises
`SagaCompensationFailed` if compensation itself fails.
Terminal `Client.cancel_workflow` does not resume workflow code to run it.

::: durable_workflow.workflow
