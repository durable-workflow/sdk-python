# Python SDK reference

This extended guide covers the complete public surface of the Durable Workflow
Python SDK for
[self-hosted Server](https://github.com/durable-workflow/server). Start with
the [SDK portal](index.md) for the shortest runnable path.

Status: **Stable 2.0**. Core features include workflows, activities,
schedules, signals, timers, child workflows, continue-as-new, side effects,
version markers, worker-applied accepted updates, replay verification, the
in-process `WorkflowEnvironment` test harness, and invocable activity carriers.

Python workers execute server-routed query tasks after the Server advertises the query-tasks capability through cluster discovery.

When replay is waiting on an already scheduled operation, the worker acknowledges
waiting for history with its original lease and attempt. It does not schedule the
operation again or fail the workflow. Low-level adapters calling
`complete_workflow_task(commands=[])` use the same acknowledgement. Message-stream
completion metadata requires nonempty commands so this path cannot discard stream
progress.

## Install

```bash
pip install durable-workflow
```

Use a virtual environment and lock the resolved package version with the rest
of your application dependencies.

Or for development:

```bash
pip install -e '.[dev]'
```

## Quickstart

```python
import asyncio
from uuid import uuid4

from durable_workflow import Client, Worker, workflow, activity

@activity.defn(name="greet")
def greet(name: str) -> str:
    return f"hello, {name}"

@workflow.defn(name="greeter")
class GreeterWorkflow:
    def run(self, ctx, name):
        result = yield ctx.schedule_activity("greet", [name])
        return result

async def main():
    workflow_id = f"greet-{uuid4().hex}"
    async with Client(
        "http://server:8080",
        token="dev-token-123",
        namespace="default",
    ) as client:
        worker = Worker(
            client,
            task_queue="python-workers",
            workflows=[GreeterWorkflow],
            activities=[greet],
        )
        handle = await client.start_workflow(
            workflow_type="greeter",
            workflow_id=workflow_id,
            task_queue="python-workers",
            input=["world"],
        )
        await worker.run_until(workflow_id=workflow_id, timeout=30.0)
        result = await client.get_result(handle)
        print(result)  # "hello, world"

if __name__ == "__main__":
    asyncio.run(main())
```

Pass the Server base URL to `Client`. The SDK appends its `/api` routes.
For a local Server, use `http://server:8080`. If you publish Server behind a
reverse proxy with a path prefix, keep that prefix in the base URL.

`Worker.run_until` is a bounded helper for examples and single-workflow scripts.
Its timeout includes registration and waits through matching typed backend-lock
poll refusals without restarting the budget. Persistent pressure still times
out; malformed, foreign and authorization errors still raise. Worker shutdown
uses its separate drain timeout. Use `Worker.run` for long-running workers.

### Duplicate workflow IDs

A workflow ID is the durable identity of an instance. The PHP Server start
contract accepts these policies:

| `duplicate_policy` | ID not yet used | Existing pending, running or waiting run | Closed instance |
| --- | --- | --- | --- |
| Omitted, `None`, or `"fail"` | Start a new instance | Raise `WorkflowAlreadyStarted` | Raise `WorkflowAlreadyStarted` |
| `"use-existing"` | Start a new instance | Return a handle to the original run | Raise `WorkflowAlreadyStarted` |

An active duplicate keeps its original input, run and deadlines. It does not
apply the new request's arguments. Duplicate requests can append start-accepted
or start-rejected audit events without creating another business execution.

```python
handle = await client.start_workflow(
    workflow_type="greeter",
    workflow_id="greet-customer-42",
    task_queue="python-workers",
    input=["world"],
    duplicate_policy="use-existing",
)
```

Use a unique workflow ID for each independent execution, as the quickstart does.
To inspect an existing instance, including a closed one, use
`client.get_workflow_handle(workflow_id)` and its describe/result methods instead
of starting it again. `"use-existing"` does not restart or replace a closed run.
The SDK forwards the policy unchanged. `"reject"`, `"allow"` and
`"terminate_existing"` are invalid values and the PHP Server rejects them with
HTTP 422 (`InvalidArgument`).

A resource-keyed ID can coordinate admission to one durable instance. It is not
a physical global mutex: cancellation or termination cannot revoke a request
already sent to an external system. Protect those effects with downstream
idempotency and, where required, resource-enforced fencing.

For a fuller deployable example, see
[`examples/order_processing`](https://github.com/durable-workflow/sdk-python/tree/main/examples/order_processing), which runs a
multi-activity order workflow against a local server with Docker Compose.

### Workflow deadlines

`execution_timeout_seconds` bounds the full execution, including runs created
by continue-as-new. `run_timeout_seconds` bounds one run. On both the async and
sync clients, `start_workflow()`, `signal_with_start()` and
`prepare_signal_with_start()` omit each timeout when its value is `None`. A
workflow can wait indefinitely when neither the caller nor the Server sets a
deadline. A Server with namespace timeout limits can apply them to omitted
values and cap explicit ones. To keep the former one-hour execution and
ten-minute run limits, pass `execution_timeout_seconds=3600` and
`run_timeout_seconds=600` explicitly. Sending a command prepared before the
upgrade keeps its saved options.

### Reserve cleanup time before a timeout

`timeout_cleanup_seconds` on `start_workflow()`, `signal_with_start()` and
`prepare_signal_with_start()` reserves the last part of a run's timeout for
cleanup written in the workflow. When the execution or run timeout is that
close, the Server raises `WorkflowTimeoutCleanupRequested` at the workflow's
current call instead of closing the run at once. The workflow runs its cleanup
under `ctx.cancellation_shield()` and re-raises, and the run still closes as
timed out:

```python
from durable_workflow.errors import WorkflowTimeoutCleanupRequested


@workflow.defn(name="orders.reserve")
class ReserveOrder:
    def run(self, ctx, order_id):
        try:
            yield ctx.schedule_activity("orders.reserve_stock", [order_id])
        except WorkflowTimeoutCleanupRequested:
            with ctx.cancellation_shield():
                yield ctx.schedule_activity("orders.release_stock", [order_id])
            raise


await client.start_workflow(
    workflow_type="orders.reserve", task_queue="orders", workflow_id="order-42",
    input=["order-42"], execution_timeout_seconds=600, timeout_cleanup_seconds=60,
)
```

The allowance is 1 to 86,400 seconds, needs an execution or run timeout, and
must be shorter than each one that is set. The client raises `ValueError` for
anything else before it sends a request. A child gets its own allowance with
`ctx.start_child_workflow(..., timeout_cleanup_seconds=...)`.

Native Server admits the start only while a live worker on the queue
advertises timeout cleanup, which a worker created with
`capabilities=["cooperative_cancellation"]` does. Otherwise it starts nothing,
and the client raises `TimeoutCleanupNotSupported` with the queue in
`task_queue`. For a child, Native refuses the parent's workflow task
completion instead.

## Inspect a run's activities (unreleased)

Read a run's activities alongside its description, without parsing raw history:

```python
handle = client.get_workflow_handle(workflow_id, run_id=run_id)
description = await handle.describe_run()
activities = await handle.get_activities()
print(description.status)

for item in activities.activities:
    print(item.id, item.activity_type, item.status, item.history_authority)
    if item.attempts is None:
        print("attempt metadata unavailable")
        continue
    for attempt in item.attempts:
        print(attempt.attempt_number, attempt.status, attempt.last_heartbeat_at)
```

`Client.get_run_activities(workflow_id, run_id)` returns the same
`WorkflowActivityList`. A handle needs a stored run ID or an explicit
`get_activities(run_id)` argument. The request binds to that exact workflow/run
and the Client's namespace. `list_activities()` remains the separate standalone
job API.

`WorkflowActivity` and `WorkflowActivityAttempt` preserve status, attempt,
heartbeat, retry, local/parallel and history-authority metadata. The response's
`type` and `class` fields are exposed as `activity_type` and `activity_class`.
`raw` retains the complete received activity or attempt, including future
fields. Missing optional metadata is `None`; it does not mean zero, healthy or
no cancellation. An explicitly empty list is distinct from missing metadata.
Unknown status strings and Server's `diagnostic_only`, `history_authority` and
`history_unsupported_reason` values remain visible. These visibility fields do
not grant permission to continue an activity attempt.

Malformed collections or known field types and a response for another run
raise rather than manufacturing an empty view. HTTP errors propagate normally.
The wrapper performs no payload fetch or decoding. Published-package and actual
Server acceptance remain tracked in
[the shared run-activity issue](https://github.com/durable-workflow/.github/issues/235).
This source addition is outside the current typed-value release candidate.

## Start a standalone activity

`Client.start_activity()` and `SyncClient.start_activity()` dispatch an
activity directly to an SDK worker. Keep one `activity_id` per job. Duplicate
policies are available with Python SDK 2.22.0 and Native Server 3.14.0 or later.
`duplicate_policy="use-existing"` returns the active execution for that ID
with its original run and activity execution IDs.
`duplicate_policy="fail"`, the Server default, raises `ActivityAlreadyStarted`
with the conflicting activity ID and its run ID if supplied. An omitted
policy sends the original request shape for older Servers.

A closed activity ID starts a new execution under either policy. Activity
description and result polling by ID address its current execution. See the
[Server standalone activity reference](https://github.com/durable-workflow/server/blob/3.19.0/docs/server-reference.md#standalone-activities)
for timeout, payload and retention behavior.

## Schedule visibility and paging

`list_schedules()` returns one typed `ScheduleList` page. Status and workflow
type are exact server-side filters; the visibility query uses the server's
documented equality-predicate grammar. All filters combine with AND semantics.

```python
page = await client.list_schedules(
    status="active",
    workflow_type="orders.rollup",
    query='Region = "eu" AND Priority = 2',
    page_size=25,
)

while page.next_page_token is not None:
    page = await client.list_schedules(
        status="active",
        workflow_type="orders.rollup",
        query='Region = "eu" AND Priority = 2',
        page_size=25,
        next_page_token=page.next_page_token,
    )
```

Continuation tokens are opaque. Reuse them unchanged with the same namespace,
status, workflow type, and query; `None` terminates traversal. Invalid filters
and malformed, mismatched, cross-namespace, or stale tokens raise
`ScheduleListError`, which retains `status`, `reason()`, `field`, `errors`,
`last_safe_cursor`, and the complete server response in `body`.

## Schedule origin

A run started by a schedule can read the fire that started it from
`ctx.schedule_origin`. It is a `ScheduleOrigin` with the `schedule_id`, the
`occurrence_time` the scheduler evaluated and the `trigger_number`. A run that
no schedule started reads `None`. The value comes from the run's
`ScheduleTriggered` history event, so it is available on the first workflow
task and identical on replay.

Use `occurrence_time` to pick the window a scheduled workflow processes. For a
tick it is the jittered fire time. For a backfill it is the enumerated past
occurrence. It is not the run's start time or `ctx.now()`, so it does not
drift with scheduler delay:

```python
@workflow.defn(name="reports.daily")
class DailyReport:
    def run(self, ctx: workflow.WorkflowContext):
        origin = ctx.schedule_origin
        if origin is None or origin.occurrence_time is None:
            raise ValueError("start this workflow from a schedule")
        end = origin.occurrence_time
        start = end - timedelta(days=1)
        return (yield ctx.schedule_activity("reports.build", [start.isoformat(), end.isoformat()]))
```

`occurrence_time` is `None` for a manual trigger, which records no occurrence.
A continue-as-new successor keeps its predecessor's origin when the Server
copies `ScheduleTriggered` into it (native Server 3.5.0 and later).

## Retry policy scopes

Retry and timeout settings are scoped to the layer where you configure them:

- `TransportRetryPolicy` on `Client(...)` retries SDK HTTP requests only. It handles transient connection failures, request timeouts, 5xx responses, and 429 rate limits. It does not retry workflow code, activity code, child workflows, or failed workflow runs.
- `ActivityRetryPolicy` on `ctx.schedule_activity(...)` is recorded into durable history with that activity command. It controls server-side attempts for that one activity execution.
- `ChildWorkflowRetryPolicy` on `ctx.start_child_workflow(...)` is recorded with that child-start command. It controls server-side attempts for that child workflow execution.
- `non_retryable_error_types` belongs to durable activity/child retry policies. `non_retryable=True` on an activity failure bypasses the activity retry budget and surfaces the failure to the workflow.

Timeout names are also layer-specific. `start_to_close_timeout` limits one activity attempt, `schedule_to_start_timeout` limits queue wait before an activity starts, `schedule_to_close_timeout` limits the whole activity execution including retries, and `heartbeat_timeout` limits the gap between activity heartbeats. For child workflows, `execution_timeout_seconds` covers the overall child workflow execution and `run_timeout_seconds` covers one run.

## Activity failure payloads

Raise `ActivityFailure` from a managed activity to report the same failure
type across languages:

```python
from durable_workflow import ActivityFailure

raise ActivityFailure("ledger.period_closed", "The ledger period is closed", non_retryable=True)
```

Set `non_retryable=True` to stop after that attempt. A retry policy can also
list the full type `ledger.period_closed` in `non_retryable_error_types`.
Server and local activity retry policies match the reported type exactly.

Pass `details=` to send a payload value with a remote activity failure. Local
activity failures do not carry details yet.

A classified failure keeps its classification when you wrap it with
`raise ... from error`:

```python
try:
    post_invoice()
except ActivityFailure as error:
    raise RuntimeError("Failed to post invoice") from error
```

`ActivityFailure` and `NonRetryableError` are classified failures. The
innermost classified failure in the explicit cause chain supplies the reported
type, message and details. The failure is non-retryable if any classified
layer is: a wrapper can stop retries but cannot re-enable them. An exception
raised while handling another one, without `from`, is not a wrapper. The
raised exception's class and the full chained traceback are still reported.

### Activity failure causes

Chain `FailureCause` records below an `ActivityFailure` to report why it
happened. A receiving workflow in any SDK reads them in order:

```python
from durable_workflow import ActivityFailure, FailureCause

busy = FailureCause(
    "ledger.storage_busy", "Storage busy",
    cause=FailureCause("ledger.connection_reset", "Connection reset"),
)
raise ActivityFailure("ledger.limit_exceeded", "The ledger limit was exceeded") from busy
```

```python
try:
    yield ctx.schedule_activity("post-ledger", [entry])
except ActivityFailed as error:
    for cause in error.causes:  # immediate cause first
        print(cause.failure_type, cause.message)
```

Only each cause's type and message are sent, never the class, traceback or
source location. Causes are descriptive: the reported type, `non_retryable`
flag, details and retry policy alone decide retries, so listing a cause type
in `non_retryable_error_types` has no effect.

The worker sends causes only when Server advertises the v1
`activity_failure_cause_chain` capability (Native with
`DW_ACTIVITY_FAILURE_CAUSES_ENABLED=true`). It walks the explicit
`raise ... from` chain below the reported failure and keeps the longest
prefix that fits the advertised bounds:

- The list ends at the first link that is not a `FailureCause`.
- It ends at the first cause whose type or message is blank, contains U+0000,
  is not valid UTF-8, or is longer than 128 or 2,048 UTF-8 bytes.
- It holds at most 8 causes, and stops before the cause that would make its
  compact JSON exceed 16,384 bytes.

Strings are never trimmed or truncated, and an empty list is not sent. If
Server refuses the list (409 `activity_failure_causes_reader_unavailable`
while a workflow worker on the queue cannot read causes, or 422
`invalid_activity_failure_causes`), the worker reports the same failure once
without causes. Upgrade workflow workers first: they register
`activity_failure_cause_chain_reader`. Then enable admission on Server, then
deploy producers.

A run that retains causes is exported only as the portable envelope. Use
`client.export_portable_history(workflow_id, run_id)`, which verifies the
envelope's integrity, and pass the result to `Replayer.replay()`.
`export_history()` raises `PortableHistoryExportRequired` for such a run.

When replay raises `ActivityFailed`, the top-level attributes expose the
stable cross-language fields: `activity_type`, `failure_category`,
`exception_type`, `message`, `non_retryable`, and `code`. The
`exception_payload` dictionary is filtered to language-neutral keys such as
`type`, `message`, `details`, `details_payload_codec`, and `non_retryable`.
Runtime diagnostics like PHP or Python exception classes, source file paths,
line numbers, and traces are not included by default unless the history event
contains an explicit `diagnostics` or `runtime_diagnostics` envelope.

## Activity retries and timeouts

Configure per-call activity retries and deadlines from workflow code:

```python
from durable_workflow import ActivityRetryPolicy

result = yield ctx.schedule_activity(
    "charge-card",
    [order],
    retry_policy=ActivityRetryPolicy.exponential(
        max_attempts=4,
        initial_interval_seconds=1,
        backoff_coefficient=2,
        maximum_interval_seconds=30,
        non_retryable_error_types=["ValidationError"],
    ),
    start_to_close_timeout=120,
    schedule_to_close_timeout=300,
    heartbeat_timeout=15,
)
```

Use `ActivityRetryPolicy.exponential(...)` for new generated retry schedules.
Its maximum defaults to 60 seconds. For nine total attempts, the default
intervals are `1, 2, 4, 8, 16, 32, 60, 60` seconds. `max_attempts` includes
the first attempt; retries still share the activity's schedule-to-close
deadline. An explicit `maximum_interval_seconds` selects a different finite,
non-negative cap. Fractional intervals are capped before rounding up to whole
command seconds. `None`, infinities and NaN are refused by the factory.

The legacy `ActivityRetryPolicy(...)` constructor keeps its existing behavior:
omitting `maximum_interval_seconds`, or supplying `None`, applies no cap.
Existing explicit backoff lists and policies already recorded in history keep
their original values. Adopt the factory in new workflow definitions without
changing commands that an existing run must replay.

Child workflow starts use the same retry policy shape and workflow-level
execution/run timeout names:

```python
from durable_workflow import ChildWorkflowRetryPolicy

receipt = yield ctx.start_child_workflow(
    "payment.child",
    [order],
    retry_policy=ChildWorkflowRetryPolicy(
        max_attempts=3,
        initial_interval_seconds=2,
        backoff_coefficient=2,
        non_retryable_error_types=["ValidationError"],
    ),
    execution_timeout_seconds=600,
    run_timeout_seconds=120,
)
```

## Activity execution identity

Inside an activity, `activity.context().info.activity_execution_id` exposes the
logical execution ID received from Server. `workflow_id` and `run_id` identify
its owning workflow and run. The execution ID is the idempotency key for the
logical call across retries. `task_id` and `activity_attempt_id` identify an
attempt and must not replace it.

Use the received key when calling an external service that supports idempotency:

```python
from durable_workflow import activity
from durable_workflow.errors import NonRetryableError


def current_idempotency_key() -> str:
    execution_id = activity.context().info.activity_execution_id
    if execution_id is None:
        raise NonRetryableError("this operation requires a Server activity execution ID")
    return execution_id
```

Pass that key to the external service's idempotency mechanism. Keep different
external operations within one activity distinguishable using your own stable
operation suffix. Idempotency still depends on the external service honoring
the key.

An execution ID is public idempotency metadata. Application code and tests can
construct, copy or deserialize an `ActivityInfo` with matching IDs; this does
not prove ownership of a live Server claim or authenticate or authorize an
external effect. Keep the external service's credentials, current-attempt and
heartbeat authority checks, per-effect key suffixes, and outcome
compare-and-swap or reconciliation. The ID replaces none of those controls.

The accessor is read-only. Missing, invalid or blank execution IDs are `None`,
including on older claims, and are never derived from task, attempt or session
IDs. Nonblank received strings are preserved exactly. Session-routed activities
use their ordinary activity claim identity. Prepared local activities expose the
validated admission receipt's execution ID. Inline local activities have no
admitted execution ID and expose `None`, while retaining their parent workflow
and run IDs. Server-free mocks do not create Server activity identity.

This accessor is available in Python SDK 2.15.0 and later. Published-Server retry
identity and execution-guarantees guide acceptance remain tracked in
[the shared identity issue](https://github.com/durable-workflow/.github/issues/211).

## Local activities

Use a local activity for short work that should run in the workflow worker
process without a separate activity task. Register it as an activity on the
same `Worker`, then yield `ctx.local_activity(...)` from the workflow:

```python
import asyncio
import os
from uuid import uuid4

from durable_workflow import Client, Worker, activity, workflow


@activity.defn(name="orders.normalize")
def normalize(order_id: str) -> str:
    return order_id.strip().upper()


@workflow.defn(name="orders.prepare")
class PrepareOrder:
    def run(self, ctx, order_id):
        normalized = yield ctx.local_activity(
            "orders.normalize",
            [order_id],
            retry_policy={"max_attempts": 2, "backoff_seconds": [1]},
            start_to_close_timeout=5,
        )
        return {"order_id": normalized}


async def main():
    async with Client(
        os.getenv("DURABLE_WORKFLOW_RUNTIME_URL", "http://127.0.0.1:8080"),
        token=os.getenv("DURABLE_WORKFLOW_TOKEN", "dev-token-123"),
        namespace="default",
    ) as client:
        worker = Worker(
            client,
            task_queue="orders",
            workflows=[PrepareOrder],
            activities=[normalize],
        )
        handle = await client.start_workflow(
            workflow_type="orders.prepare",
            workflow_id=f"order-{uuid4().hex}",
            task_queue="orders",
            input=["  a-123  "],
        )
        await worker.run_until(workflow_id=handle.workflow_id, timeout=30.0)
        print(await handle.result(timeout=10.0))


asyncio.run(main())
```

Use the Server setup from the [quickstart](index.md#first-workflow). The worker
records the local result with its workflow task. Once Server accepts that
record, replay reads the result instead of running the handler again. If the
worker loses its lease or crashes before the record is committed, the handler
may run again on a replacement worker. Make side effects idempotent and keep
local attempts short; use `ctx.schedule_activity(...)` for separately queued
work. Local activities are yielded one at a time; they are not members of a
parallel workflow group.

For local activities, `max_attempts` counts all attempts, including the first.
When a nonempty `backoff_seconds` list runs out, later retries repeat its final
entry. For example, five attempts with `[1, 2]` wait `1, 2, 2, 2` seconds before
attempts two through five. An empty list adds no retry wait. A committed local
result replays its recorded attempts without rerunning the handler, including
older records made with a zero-delay tail.
For a generated local policy, pass `ActivityRetryPolicy.exponential(...).to_dict()`
as `retry_policy` to select the same finite cap and total-attempt rule.

## Worker sessions

A worker session routes related activities to one capable worker while its
lease is active. Give the activity a `WorkerSessionOptions` value and register
the matching capability on the worker. This path was qualified against Server
2.4.2; use that version or a later qualified release for worker sessions:

```python
import asyncio
import os
from uuid import uuid4

from durable_workflow import Client, Worker, WorkerSessionOptions, activity, workflow


@activity.defn(name="example.session-greet")
async def greet(name: str) -> str:
    return f"Hello, {name}"


@workflow.defn(name="example.session-greeting")
class Greeting:
    def run(self, ctx, name: str, session_id: str):
        return (yield ctx.schedule_activity(
            "example.session-greet",
            [name],
            queue="greetings",
            worker_session=WorkerSessionOptions(
                session_id,
                queue="greetings",
                requirements=("greeting:cpu",),
            ),
        ))


async def main():
    async with Client(
        os.getenv("DURABLE_WORKFLOW_RUNTIME_URL", "http://127.0.0.1:8080"),
        token=os.getenv("DURABLE_WORKFLOW_TOKEN", "dev-token-123"),
        namespace="default",
    ) as client:
        session_id = f"greeting-{uuid4().hex}"
        handle = await client.start_workflow(
            workflow_type="example.session-greeting",
            workflow_id=f"workflow-{uuid4().hex}",
            task_queue="greetings",
            input=["Ada", session_id],
        )
        worker = Worker(
            client,
            task_queue="greetings",
            workflows=[Greeting],
            activities=[greet],
            capabilities=["greeting:cpu"],
        )
        await worker.run_until(workflow_id=handle.workflow_id, timeout=30)
        print(await handle.result(timeout=10))


asyncio.run(main())
```

Server creates the session when the first matching activity is admitted. Use
`worker.worker_session(options)` for explicit `create()`, `renew()`, or
`close()` calls after worker registration. A lease must be renewed to remain
held across an idle period. Worker shutdown closes its active sessions. After
holder loss, a replacement worker must rebuild process-local state before
reacquiring the session; the session ID does not make memory durable.

## Deterministic parallel groups

Yield a list to schedule one durable parallel barrier. Lists can nest and mix
activities, child workflows, and timers. The worker flattens only the Server
commands, records a stable full `parallel_group_path` on every leaf, and
returns results in the original nested input shape regardless of terminal
delivery order:

```python
results = yield [
    ctx.schedule_activity("load-profile", [customer_id]),
    [
        ctx.start_child_workflow("quote-shipping", [customer_id]),
        ctx.start_timer(5),
    ],
]
profile, (shipping, _) = results
```

A failed activity or child is thrown at the list-yield point as soon as it is
recorded. The other members keep running and are not cancelled; their later
outcomes do not change the thrown failure or reach the workflow's next
operations. A group whose members are already scheduled is never scheduled
again on a later wake, such as a signal.

When several members have failed, a run that recorded the failure-order marker
throws the failure recorded first in history, in durable event order, even if
every member had already settled when the workflow resumed. The marker is the
version marker `durable_workflow.parallel_failure_order`, recorded once, directly
before the run's first group that contains an activity or child workflow; code
after it starts one workflow sequence later. Workflow's embedded engine also
throws the earliest failure, but compares millisecond timestamps and then member
index, so two failures recorded in the same millisecond can be chosen
differently
([durable-workflow/.github#415](https://github.com/durable-workflow/.github/issues/415)).

Starting in SDK 2.22.0, workers record the marker by default. Before
upgrading, ensure every worker polling the task queue runs SDK 2.21.0 or later.
Set `Worker(..., record_parallel_failure_order=False)` or
`DURABLE_WORKFLOW_RECORD_PARALLEL_FAILURE_ORDER=false` to turn off recording.
Workers from 2.21.0 onward always follow a marker already recorded in history.
The Server marks tasks replay-blocked when an older worker cannot read the
marker. Drain marked runs before rolling back below 2.21.0.
[#351](https://github.com/durable-workflow/sdk-python/issues/351)

A run without the marker keeps the earlier rule for its whole life, on every
task, query and update: if every member had settled when the workflow resumed,
the failure with the lowest input position is thrown. When such a run raises a
failure while other members are open, the worker records which member it raised
as a side effect directly after the group, so every later replay raises the
same one. A run that has a cancellation request when it reaches its first group
records no marker.

### Choose a failure policy

For a new group, yield `ctx.parallel(operations, on_failure=...)`. Its default,
`propagate`, raises the first failure in durable event order. Open siblings
keep running. Choose `cancel_remaining` to have the Server record sibling
cancellations before raising that failure. The group leaves an activity or
child configured with `abandon` open. Its deadline and the workflow's own
close policy still apply. Cancellation cannot undo a side effect a member
already performed.

Choose `settle` to wait for every member and inspect each result or failure.
The returned `ParallelOutcome` objects follow the authored order and distinguish
a successful `None` from a failure.

```python
checks = yield ctx.parallel([
    ctx.schedule_activity("check-inventory", [order_id]),
    ctx.schedule_activity("check-payment", [order_id]),
], on_failure="settle")
failures = [check.failure for check in checks if not check.succeeded]
```

Set `Worker(..., parallel_group_policies=("propagate", "cancel_remaining", "settle"))`
on workers that run this workflow. The Server must advertise the chosen policy.
Upgrade the workers that share the workflow's queue and type before using an
explicit policy. An explicit policy is stored in history and replay follows it.
Keep the original policy on code paths that replay an existing group. Use
`parallel_group_policies` on `replay()` or `Replayer.replay()` to replay those
histories without a Server connection.

## Race a timer in a selection

`ctx.select(...)` waits for the first of its members. On Native 3.67.0 and
later a timer can race a child workflow, an all-group of children, or a
condition wait, as well as an activity:

```python
first = yield ctx.select({
    "approved": ctx.wait_condition(lambda: self.approved, key="approval"),
    "deadline": ctx.start_timer(3600),
})
if first.key == "approved":
    yield first.handles["deadline"].cancel()  # cancel the losing timer
```

- A losing timer can be cancelled with `yield handle.cancel()`. A losing
  child, group or condition wait keeps running; awaiting its handle later
  returns its outcome.
- When the condition reads its inputs in receipt order (a timed wait on a
  Server that grants ordered condition authoring), a timer that fires first
  is only a candidate (`SelectionCandidateReady`). The condition decides
  first, over the signals received before the fire: it wins if they satisfy
  it, and the timer wins otherwise. Replay makes the same decision.
- Native lists the pairs it accepts in
  `server_capabilities.selection_member_pairs` and refuses other shapes, such
  as two activities or two timers. The SDK leaves that check to the Server:
  the workflow task fails with `development_selection_shape_unqualified`, and
  the run waits until the workflow races an accepted pair.

## Saga compensation

`ctx.saga()` registers ordinary activity commands as compensations and runs
them sequentially in reverse registration order after failure or cooperative
cancellation:

```python
def forward(saga):
    flight = yield ctx.schedule_activity("trip.reserve-flight", [])
    saga.add_compensation("trip.cancel-flight", [flight])

    hotel = yield ctx.schedule_activity("trip.reserve-hotel", [])
    saga.add_compensation("trip.cancel-hotel", [hotel])

    ctx.throw_if_cancellation_requested()
    yield ctx.schedule_activity("trip.charge", [])
    return {"status": "booked"}

return (yield from ctx.saga().run(forward))
```

Compensation stops at its first failure. `SagaCompensationFailed` retains the
initiating failure, compensation failure, activity type, and deterministic
registration order as structured fields.

## Cancellation scopes

A cancellation scope groups activities, timers, child workflows and, on
Native 3.63.0 and later, condition waits, so the workflow can cancel them
and keep running. Scopes need a Server that
advertises `cancellation_scopes` version 1 (Native 3.58.0 and later)
and a worker registered with `capabilities=["cooperative_cancellation"]`.

```python
from durable_workflow import CancellationScope, CancellationScopeCancelled, workflow

@workflow.defn(name="fulfil-order")
class FulfilOrder:
    def run(self, ctx, order_id):
        def body(scope: CancellationScope):
            first = yield ctx.select({
                "deadline": ctx.start_timer(3600),
                "shipment": ctx.schedule_activity("ship-order", [order_id]),
            })
            if first.key == "deadline":
                yield scope.cancel("shipment took too long")
                try:
                    yield ctx.start_timer(60)  # the scope's next wait receives the cancellation
                except CancellationScopeCancelled:
                    return "cancelled"
            return "shipped"

        outcome = yield from ctx.cancellation_scope(body)
        yield ctx.schedule_activity("notify-customer", [order_id, outcome])
        return outcome
```

- `ctx.cancellation_scope(body, shield_parent=False)` runs `body` with
  `yield from`. A body that takes one positional parameter receives the
  `CancellationScope`. Scopes nest. A scope opened with `shield_parent=True`
  is not reached by its parent's cancellation or by run cancellation. A scope
  opened inside `ctx.cancellation_shield()` always works like that, and still
  takes its own cancellation at once. The cancellation of a scope around the
  shield arrives inside the shield.
- `yield scope.cancel(reason=None, cleanup_timeout_seconds=None)` records a
  `request_scope_cancellation` command. It returns `None` and raises nothing.
  Server then fences the scope's activities and timers and asks its child
  workflows to cancel under their `cancellation_policy`.
- The call inside the scope that is waiting when Server delivers the
  cancellation raises `CancellationScopeCancelled`, a `WorkflowCancelled`
  whose `context` is a `ScopedCancellationContext`. Catch it to continue.
  On Native 3.63.0 and later, whose capability lists `selection_handle` in
  `delivery_call_kinds`, awaiting a scoped `select` member's handle is a
  delivery point too. On older servers it is not; wait on an activity,
  timer, child workflow or new group in the scope instead.
- Activities may use `try_cancel` (the default) or
  `wait_cancellation_completed`. Child workflows may also use `abandon`, which
  leaves the child running. With `wait_cancellation_completed`, the delivery
  waits for the child to close.
- A scoped activity may use `abandon` on Native 3.67.0 and later, whose
  capability lists `abandon` in `activity_cancellation_policies`. It needs a
  `schedule_to_close_timeout`, as every `abandon` activity does; without one,
  `ctx.schedule_activity(...)` raises `ValueError`. The scope's cancellation
  writes nothing for the activity and doesn't ask it to stop: it runs until it
  finishes or its schedule-to-close deadline passes, and its result is
  recorded as usual.
  - The call that receives the delivery raises `CancellationScopeCancelled`,
    as for any other member. That includes the activity's own call or its
    `select` handle.
  - A later await of the activity's handle returns its result if that result
    was recorded before the scope's `CancellationScopeDelivered`. Otherwise it
    raises `CancellationScopeCancelled` at once, without waiting for the
    activity. A result recorded after the delivery never changes that.

  ```python
  def body(scope):
      first = yield ctx.select({
          "deadline": ctx.start_timer(60),
          "report": ctx.schedule_activity(
              "build-report", [order_id], cancellation_policy="abandon", schedule_to_close_timeout=3600,
          ),
      })
      if first.key == "deadline":
          yield scope.cancel("report took too long")
          try:
              return (yield first.handles["report"])  # receives the cancellation
          except CancellationScopeCancelled:
              return "report still running"
      return first.value
  ```
- Condition waits join a scope on Native 3.63.0 and later, whose capability
  lists `condition_wait` in `member_kinds`. `ctx.wait_condition(...)` in the
  scope opens a scoped wait, and its timeout joins the scope too:
  - The scope's cancellation closes the open wait with
    `ConditionWaitCancelled` and cancels its timeout in the same step. The
    wait raises `CancellationScopeCancelled`, whether the cancellation is
    delivered at the wait, at its `select` handle, or at another call first.
  - A wait that was satisfied or timed out before the cancellation keeps its
    result.
  - A signal that arrives after the cancellation still runs its handler, but
    it does not satisfy the cancelled wait. The next wait sees the state the
    handler set.
  - A signal received before the cancellation is applied by a later
    workflow task. Start runs after the worker registers, so the run records
    the worker's signal contract and Native gives that signal its own task.
- Python workflows have no signal wait: signals go to `@workflow.signal`
  handlers. Local activities cannot join a scope. A local activity in a scope,
  a condition wait in a scope on a Server that does not list
  `condition_wait`, and a scoped `abandon` activity on a Server that does not
  list `abandon` fail the workflow task with `CancellationScopeNotSupported`.
  Start them outside the scope.
- **A step that the worker can't run isn't an error in your workflow.** The
  workflow task fails, the worker logs the reason, and the Server retries the
  task. The run goes on when a worker that can run the step takes it, or when you
  deploy workflow code without it. No `except` block and no saga compensation
  runs meanwhile.
- After a scope's cancellation arrived, no new step starts in the scope. Each one
  raises the same `CancellationScopeCancelled` at once. Run cleanup after the
  scope, or inside `ctx.cancellation_shield()`. A step that starts in such a
  shield belongs to the nearest scope that isn't cancelled, or to the run. Timers
  and prepared local activities stay in the cancelled scope as its cleanup. A
  workflow that tries more than 1,000 steps in a cancelled scope without other
  progress fails its task.
- Native selections have two members: an activity and a timer; a child
  workflow, or an all-group of children, and a signal or condition wait; and,
  on Native 3.67.0 and later, a child workflow, a group of children or a
  condition wait and a timer (see
  [Race a timer in a selection](#race-a-timer-in-a-selection)). They work
  inside a scope too, and the scope's cancellation is delivered at the losing
  member's handle. A call made before the scope opens stays outside it, so a
  scoped child can wait beside a condition wait made outside the scope:

  ```python
  released = ctx.wait_condition(lambda: self.released, key="release")

  def body(scope):
      first = yield ctx.select({"release": released, "child": ctx.start_child_workflow("ship-order", [order_id])})
      ...
  ```
- Against a Server that does not advertise the capability, or from a worker
  without `cooperative_cancellation`, `ctx.cancellation_scope(...)` fails the
  workflow task with `CancellationScopeNotSupported`.
- Scopes belong to one run: a continued run starts with none. Run
  cancellation still reaches every unshielded scope. An update handler can
  cancel a scope too; a query handler cannot. See below.
- `Replayer.replay(..., cancellation_scopes=True)` replays scope histories
  offline.

### Cancel a scope from an update

Update handlers can't yield commands, so they cancel a scope through the
workflow context. Keep the context that `run()` receives:

```python
@workflow.defn(name="fulfil-order")
class FulfilOrder:
    @workflow.update("stop-shipping")
    def stop_shipping(self, reason: str) -> str | None:
        scope_id = self.ctx.cancellation_scope_id()
        if scope_id is not None:
            self.ctx.request_scope_cancellation(scope_id, reason, cleanup_timeout_seconds=30)
        return scope_id

    def run(self, ctx, order_id):
        self.ctx = ctx
        ...
```

- `ctx.cancellation_scope_id()` returns the scope of the operation the run is
  waiting on: its latest activity, timer, child workflow or condition wait
  that hasn't closed. It returns `None` when that operation runs outside every
  scope, or when nothing is open. Update and query handlers can call it.
- `ctx.request_scope_cancellation(scope_id, reason=None,
  cleanup_timeout_seconds=None)` requests the cancellation of a scope this run
  opened. It validates `reason` and `cleanup_timeout_seconds` as
  `scope.cancel(...)` does, and raises `ValueError` for a scope the run didn't
  open.
- The worker sends `request_scope_cancellation` ahead of `complete_update`, in
  the same workflow task completion. If the handler raises, the update fails
  and the worker sends no request.
- Server delivers the cancellation on a later workflow task, as it does for
  `yield scope.cancel(...)`: the call waiting inside the scope raises
  `CancellationScopeCancelled`.
- Replay doesn't count the request as a workflow step. History ties it to the
  update by its `workflow_task_id`. Replaying the update must make the same
  requests, in the same order, or replay raises `NonDeterministicReplayError`.
- A query handler that calls `request_scope_cancellation()` fails with
  `RuntimeError`, because queries are read-only. So do `run()` and signal
  handlers: workflow code yields `scope.cancel(...)` instead. Without a Server
  that advertises `cancellation_scopes` version 1 to a worker registered with
  `cooperative_cancellation`, the workflow task fails with
  `CancellationScopeNotSupported`, and the Server retries it. The update is
  handled when a worker that supports scopes takes the task.

## Nexus service calls

Workflow code can call a registered Nexus service operation through
`WorkflowContext.call_nexus_service(...)`. The worker submits admission with
its leased workflow task. A synchronous completion wait stays suspended until
the Server records `ServiceCallCompleted`, `ServiceCallFailed` or
`ServiceCallCancelled`. Replacement workers replay the same durable result.
`start_nexus_operation(...)` returns after acceptance. Existing histories with
recorded Nexus side-effect results remain readable.

```python
from durable_workflow import NexusOperationFailed

try:
    result = yield ctx.call_nexus_service(
        "greeter",
        "shared",
        "greet",
        ["Ada"],
        service_sdk_language="workflow-php",
    )
    print(result.service_call_id, result.result)
except NexusOperationFailed as exc:
    print(exc.service_call_id, exc.service_error_type, exc.typed_error_message)
```

The SDK assigns a deterministic idempotency key when one is not provided and
attaches the caller workflow instance id, caller run id, `sdk-python` caller
language, target service language, operation name, request payload,
service-call id, response or failure surface, and optional artifact metadata
to the recorded result.

Workflow entry points use synchronous `def run(...)` methods, either returning
a result directly or yielding durable commands. `async def` and async-generator
entry points are rejected with `InvalidWorkflowDefinition` during definition or
worker registration. Async activity handlers remain supported. Direct replay
also rejects async entry points and awaitable results.

Recorded start input must bind to the deployed `run` signature before any
workflow body or version branch executes. Missing required arguments,
unexpected positional arguments and required keyword-only parameters raise
`WorkflowEntryArgumentsMismatchError`. The Worker reports the existing task
failure boundary with reason `workflow_entry_arguments_mismatch`; it does not
submit a terminal workflow-failure command. Direct replay raises the same
typed error without rewriting input or history. Diagnostics contain the
workflow type and binding reason, not the recorded argument values.

Restore a compatible worker, then use the Server's repair action for the
original run. Repair does not extend its original deadlines. An added optional
parameter or a compatible variadic signature remains supported. Python type
annotations are not enforced as runtime input validation. A `TypeError`, or
even a binding-error exception, raised inside a successfully bound body remains
an application workflow failure.

Workers reject duplicate workflow or activity wire names with
`DuplicateRegistrationError` before contacting Server or polling work. Each
Worker and offline Replayer has its own registration scope. Distinct names
remain supported, and separate workers may use different implementations of
the same name. The error identifies the kind, wire name and both definitions.

Within a workflow class, signal, query, update and validator names are checked
independently. One name may be shared across these kinds. Python's normal
method resolution applies to inheritance: overriding the same Python attribute
is allowed, while two resolved attributes with the same handler kind and wire
name are rejected at decoration time and at Worker, Replayer and test-environment
admission, including programmatically defined classes. The test environment rejects a different
workflow class replacing an existing name, while repeated registration of the
same class remains idempotent for automatic execution. Explicit activity mock
and canned-result setters continue to support replacement.

## Workflow signals, queries, and updates

Signals mutate workflow state during replay:

```python
@workflow.defn(name="approval")
class ApprovalWorkflow:
    def __init__(self) -> None:
        self.approved = False

    @workflow.signal("approve")
    def approve(self, by: str) -> None:
        self.approved = True

    @workflow.query("status")
    def status(self) -> dict:
        return {"approved": self.approved}

    @workflow.update("set_approval")
    def set_approval(self, approved: bool) -> dict:
        self.approved = approved
        return {"approved": self.approved}

    @set_approval.validator
    def validate_set_approval(self, approved: bool) -> None:
        if not isinstance(approved, bool):
            raise ValueError("approved must be boolean")
```

The Python SDK records query and update receiver metadata on workflow classes.
Python workers poll server-routed query tasks, replay workflow state, execute
the declared query handler, and complete or fail each task back to the Server.
The Server must advertise
`worker_protocol.server_capabilities.query_tasks: true` from
`GET /api/cluster/info`; workers advertise `query_tasks` at registration only
after that discovery succeeds. `Client.query_workflow()` checks the same
manifest before sending a query and raises `RuntimeCapabilityUnsupported` or
`RuntimeDiscoveryUnavailable` with remediation when the route cannot be used.

`Client.query_workflow()` and `WorkflowHandle.query()` return the Server's
receipt. The decoded handler value is in `receipt["result"]`, including a
successful `None` result. See the [query result example](reference/client.md#read-a-query-result).
The synchronous client returns the same receipt shape. Query failures raise
`QueryFailed`.

Python workers advertise declared update validators and evaluate them on a
dedicated synchronous validation task before the Server records an accepted
update. Validation replays the authoritative workflow state without committing
commands or invoking the update handler. A validator-bearing worker refuses to
register unless Server discovery advertises the exact pre-accept validation
contract, so `wait_for="accepted"` means the declared validator has approved the
update. Rejections raise `UpdateRejected`; worker loss, timeout, incompatible
workers, and unsupported capability paths raise `UpdateValidationFailed` with
the Server's typed reason and retryability. `wait_for="completed"` additionally
waits for the accepted update handler to reach its terminal outcome.

Update arguments are caller input. When a worker claims an accepted update
whose arguments do not decode, or do not bind to a `typed=True` handler's
annotations, it fails that update without running the handler. The failure
has `exception_type: update_argument_decode_failed` and a fixed SDK message
that never contains the argument or the decoder's diagnostic, so it is safe
under payload protection. The update's recorded failure carries that type,
except in a payload-protected namespace, where the Server records its own fixed
failure. The workflow run continues.

An update that already succeeded is part of the run's history, and every later
workflow task replays it. When the worker replays it:

- If the worker cannot decode the recorded arguments or result, or its handler
  cannot bind the arguments, the worker faults the workflow task with
  `reason: payload_type_mismatch` and the history `sequence` of the update's
  `UpdateAccepted` (of its `UpdateCompleted` for the result).
- If the workflow class no longer registers the handler, the worker faults
  the task with `reason: update_handler_unavailable` and the same sequence.
- In both cases the run stays open, and a worker that can apply the update
  resumes it.
- If the handler now raises, returns a result that cannot be encoded, or
  returns a different result from the recorded one, the worker raises
  `NonDeterministicReplayError` with
  `reason: recorded_command_detail_mismatch`. The Server holds the run for
  repair.

Every workflow task replays each received signal through its handler. The
first two rows below identify a handler application. The cursor row records
consumption.

- `SignalApplied` naming the signal. A named signal wait or the run's contract
  can establish the application. The Server can capture the contract at start
  or bind it on the first accepted task for continue-as-new runs and runs with
  ordered condition waits. The version note below describes how Native Server
  3.38.1 also uses worker registration to establish the application.
- `ConditionWaitSatisfied` naming the signal (`workflow_signal_id`). The Server
  writes it when the signal satisfies a condition wait. For a wait under the
  default resolution clock, that means the worker confirmed the satisfaction.
  This is written whether or not the run has a contract.
- `MessageCursorAdvanced` that moves the run's instance message cursor to the
  signal's message position. The Server writes it whenever a task consumes the
  signal, including for a signal that no handler takes.

A faulted task writes none of these rows. When the worker applies a signal:

- If the worker cannot decode the recorded arguments, or the handler cannot
  bind them, the worker faults the workflow task with
  `reason: payload_type_mismatch` and the history `sequence` of the signal's
  `SignalReceived`. A payload codec the worker does not support is reported
  the same way.
- If a `SignalApplied` or `ConditionWaitSatisfied` names the signal and the
  workflow class no longer registers its handler, the worker faults the task
  with `SignalHandlerUnavailable` (`reason: signal_handler_unavailable`) at the
  same sequence. Any other signal without a handler is skipped, as before.
- If the handler raises before the signal is recorded as applied, the worker
  faults the task with `SignalHandlerFailed`
  (`reason: signal_handler_failed`) at the same sequence.
- In each of these cases the run stays open, and a worker that can apply the
  signal resumes it. Workflow code never receives the error, and the run does
  not fail.
- If the handler raises while replaying a signal that history records as
  applied, the worker raises `NonDeterministicReplayError` with
  `reason: recorded_command_detail_mismatch` and the same sequence. The Server
  holds the run for repair.

The failure message is fixed SDK text. The handler's exception goes in the
stack trace, capped at 4,096 bytes. Under payload protection the stack trace
names only the exception class.

A workflow task can run a signal's handler before any row records that
signal's application. That happens when the signal arrives before a task for
other work, such as an activity result, is leased: the task replays the signal
and may record commands that depend on it, but the application is recorded
only when the signal's own task completes. Until then, a handler that raises
on that signal is reported as `signal_handler_failed`, not as
`recorded_command_detail_mismatch`.

Starting with Native Server 3.38.1, a signal task that completes successfully
records `SignalApplied` when the worker declared the handler at registration.
This includes runs started before any worker registered and signals that wake
a condition without satisfying it. If that signal satisfies the condition,
`SignalApplied` and `ConditionWaitSatisfied` identify the same signal.

Older Native Server versions can record only a cursor advance when a handled
signal wakes a condition without satisfying it on a run started without a
signal contract. Those histories remain ambiguous after an upgrade. If a
replacement worker lacks the handler, it skips a signal recorded only by its
cursor advance, and any handler effect is lost on replay. Keep a signal
handler registered while runs that used it are open.

`Client.update_workflow()` (and `WorkflowHandle.update()`) returns the Server
receipt, not the decoded handler result. When `wait_for` is omitted the Server
answers at `accepted`. Read the receipt's `update_status`: `"completed"` carries
the decoded value in `result`, which may be `None`; `"accepted"` means the
update is still pending and has no result yet, even though `result` is `None`.
`wait_timed_out` is `True` when a `wait_for="completed"` wait ran out first.

To read the outcome later, keep the receipt's `update_id` and call
`Client.update_outcome()` (or `WorkflowHandle.update_outcome()`). It reads the
update by id and never submits it again, so it cannot admit a second update:

```python
from durable_workflow import UpdateNotFound, UpdateStillPending

receipt = await client.update_workflow("order-1", "rename", args=["new name"])
update_id = receipt["update_id"]

try:
    result = await client.update_outcome("order-1", update_id, wait_timeout_seconds=30)
except UpdateStillPending as pending:
    ...  # still running: call update_outcome() again with pending.update_id
except UpdateNotFound:
    ...  # no retained update has this id, for example after pruning
```

`update_outcome()` waits for the outcome by default and returns the decoded
result, including `None` (`result_type=` decodes it to an annotation). A
pending update raises `UpdateStillPending` with `workflow_id`, `run_id`,
`update_name`, `update_id`, `request_id` and `update_status`; it is never
returned as `None`. A failed update raises `UpdateFailed`, a rejected one
`UpdateRejected`, and an unknown or pruned id `UpdateNotFound` (a subclass of
`UpdateFailed`; it does not prove the update was never admitted).
`update_outcome_receipt()` returns the raw receipt instead and answers at once
unless you pass `wait_for="completed"`. The read follows the update across
continue-as-new: the receipt's `run_id` names the run that owns it now.

Both methods refuse an empty, `.` or `..` workflow or update id, an unknown
`wait_for` and a non-positive `wait_timeout_seconds` with `ValueError` before
sending anything. They accept an answer only when it names the requested
`update_id`, carries a string `update_status` and, if it echoes a
`workflow_id`, names the requested workflow. `update_outcome()` returns a value
only from a completed receipt. Any other answer raises `UnrecognizedUpdateOutcome`
(with `workflow_id`, `update_id` and `body`) instead of a value. When you pass
`wait_timeout_seconds`, the HTTP timeout for that read becomes the wait plus 30
seconds if that is longer than the client's `timeout`, so the client does not
cut off a long Server-side wait.

Both need a Server that advertises `capabilities.update_outcome_reads: true`
in `GET /api/cluster/info` (native Server 3.6.0 and later). On an older Server
they raise `RuntimeCapabilityUnsupported` after discovery, without reading or
resubmitting the update. The synchronous `durable_workflow.sync.Client` and
its workflow handles offer the same methods.

Malformed signal and query payloads are reported as typed client errors with
the server's documented reason and status preserved:

```python
from durable_workflow import Client, QueryFailed, SignalFailed

client = Client("http://localhost:8080")

try:
    await client.signal_workflow("counter-1", "increment", args=["not-an-int"])
except SignalFailed as exc:
    assert exc.reason == "invalid_signal_arguments"
    assert exc.status == 422
    assert exc.validation_errors is not None

try:
    await client.query_workflow("counter-1", "current-at", args=["not-an-int"])
except QueryFailed as exc:
    assert exc.reason == "invalid_query_arguments"
    assert exc.status == 422
    assert exc.validation_errors is not None
```

Use `yield ctx.wait_condition(lambda: self.approved, key="approved",
timeout=30)` to wait for signal- or update-mutated workflow state without
polling timers by hand. The SDK sends a stable predicate fingerprint with the
durable wait command and rejects replay if history records a different wait
key or predicate fingerprint. A mismatch raises `NonDeterministicReplayError`
with the original wait identity, workflow sequence and both definitions. The
worker fails the current task without recording a terminal workflow failure.
Deploy compatible code, then use `await handle.repair()` to release the blocked
task for the original run. The Server holds replay failures instead of
continuously retrying incompatible code. Accepted updates also remain available
for repair when their state replay encounters this error. Query replay
reports a query failure with the mismatch as its cause. Exceptions raised by
application predicates remain ordinary workflow failures.

Workers fingerprint registered workflow class definitions and advertise those
fingerprints during registration. Re-registering the same `worker_id` with a
changed class body for an already advertised workflow type raises immediately;
restart the worker process with a new id before serving changed workflow code.

Workers also advertise their local workflow and activity concurrency limits
during registration. Tune `max_concurrent_workflow_tasks` and
`max_concurrent_activity_tasks` on `Worker(...)` to align local semaphores with
the server's task-queue admission and operator visibility surfaces. Use
`Client.list_task_queues()` or `Client.describe_task_queue("orders")` to read
the server-side workflow, activity, and query-task admission status before
tuning those local limits:

```python
queues = await client.list_task_queues()
for queue in queues.task_queues:
    workflow_admission = queue.admission.workflow_tasks if queue.admission else None
    print(queue.name, workflow_admission.status if workflow_admission else "unknown")
```

The workflow and activity admission objects expose both queue-level and
namespace-level server budgets, including active lease caps and per-minute
dispatch-rate limits, so automation can detect whether local worker slots,
queue caps, namespace caps, or downstream dispatch budget groups are
constraining throughput.

## Signal-with-start

`Client.signal_with_start(workflow_id, signal_name, *, workflow_type=...,
task_queue=..., input=..., signal_args=...)` (and the sync client's) starts the workflow or reuses its open run and records one
signal on that run in a single Server transaction, so the run cannot close
between a separate start and signal. It needs native Server 3.15.0 or later,
which advertises `capabilities.signal_with_start`; against an older Server it
raises `RuntimeCapabilityUnsupported` before sending anything. Refusals raise
`SignalWithStartFailed` (a `SignalFailed`) with the Server's `reason`, and
nothing is written. See the method docstring for `duplicate_policy`,
`closed_run_policy` and `request_id` retries.

## Name a child workflow

By default the Server assigns a child workflow's ID. Pass `workflow_id` to
`ctx.start_child_workflow(...)` to give the child a business-derived ID, so
other code can signal, query or describe it without reading the ID from the
parent:

```python
@workflow.defn(name="orders.parent")
class OrderWorkflow:
    def run(self, ctx: WorkflowContext, order_id: str):  # type: ignore[no-untyped-def]
        return (yield ctx.start_child_workflow(
            "orders.ship", [order_id], task_queue="shipping", workflow_id=f"{order_id}-shipment",
        ))
```

The ID follows the client start rule: 1 to 128 ASCII letters, digits or
`._:-`, and not `.` or `..`. Any other value raises `ValueError` before
anything is sent. The child runs in the parent's namespace and keeps the ID
across retries and continue-as-new. Children yielded together as a parallel
group or a selection take the same argument.

The Server must advertise `child_workflow_explicit_id`, as Native does.
Otherwise the Worker fails the workflow task with
`child_workflow_explicit_id_unavailable` before submitting anything, and the
run stays open. An ID that already names a workflow in the namespace, open or
closed, is refused with HTTP 409 `child_workflow_id_unavailable`: the Server
rolls back the whole completion, so nothing is recorded, and the Worker fails
that workflow task and keeps running. Use IDs that are unique to the call.

The Server records the ID as `requested_child_id` on `ChildWorkflowScheduled`.
Replay compares it with the code's ID, so adding, removing or changing the ID
of a child that history already records fails with
`child_workflow_id_changed`. Guard such a change with `ctx.patched(...)`.

## Signal another workflow

Workflow code can signal another workflow in its namespace with
`ctx.signal_external_workflow(workflow_id, signal_name, args=None, *, run_id=None)`.
Yield the command; the workflow resumes with an `ExternalSignalResult`:

```python
@workflow.defn(name="orders.approver")
class Approver:
    def run(self, ctx: workflow.WorkflowContext, order_id: str):
        result = yield ctx.signal_external_workflow(order_id, "approve", ["ada"])
        if not result.delivered:
            # target_not_found, target_closed or rejected, with a reason
            return {"skipped": result.outcome, "reason": result.reason}
        return {"delivered_to": result.target_run_id}
```

The target workflow ID is limited to 191 characters. The signal name must be
non-blank, at most 191 characters and 255 UTF-8 bytes, and free of control
characters (below U+0020, and U+007F), as the Server requires. A name that breaks
these rules raises `InvalidSignalName` (a `ValueError`, with `reason`) in
workflow code when the command is created, so nothing is sent and the
workflow task does not fail with a 422.
Without `run_id` the signal goes to the target's current run. `args` are the
signal handler's arguments and travel as an inline Avro payload, like child
workflow arguments (they are never offloaded to external storage).

The signal is recorded once in the sender's history (`ExternalSignalRequested`
followed by `ExternalSignalDelivered` or `ExternalSignalFailed`) and delivered
in the same Server transaction. Replay returns the recorded outcome and never
sends the signal again. Changing the target, run, signal name or arguments at
that point in the workflow is a `NonDeterministicReplayError`.

An undelivered signal is a value, not an exception. `result.outcome` is
`delivered`, `target_not_found` (`reason` `instance_not_found` or
`run_not_found`), `target_closed` (`run_not_active` or `historical_run`) or
`rejected` (for example `unknown_signal`, `invalid_signal_arguments` or
`self_target`). `target_command_id` names the signal command the target
recorded, when it recorded one. Raise from workflow code if your workflow
needs delivery.

Yield the command on its own: it cannot be a member of a parallel group or a
durable selection. The connected Server must advertise
`signal_external_workflow` (native Server 3.15.0 or later, server#1134). Against a Server that
does not, the Worker fails the workflow task with
`signal_external_workflow_unavailable` before submitting anything, so the
signal is never sent outside history and the workflow is not failed.

## Evolve workflow code with patches

Use a stable change ID when adding a branch to a workflow that already has
running executions:

```python
def run(self, ctx):
    if (yield ctx.patched("require-review")):
        yield ctx.schedule_activity("review", [])
    return (yield ctx.schedule_activity("fulfil", []))
```

New histories record version `1` and take the patched branch. An old unmarked
history that already reached the next operation takes the legacy branch, with
version `-1`, and keeps that operation's original sequence. A pending activity
is awaited without scheduling it again.

Each change ID has one decision per replay. Repeated `patched()` calls reuse
that decision. `get_version()` also keeps the first selected version, even if a
later call raises its maximum. Every call's supported range must include the
recorded decision. `get_version()`, `patched()` and `deprecate_patch()` share
the same numeric decision for a change ID. Their return values retain each
helper's semantics: a version number, a patch boolean, or no branch decision.

After retiring the legacy branch, use `yield ctx.deprecate_patch("require-review")`
at the same code boundary. It retains the marker without returning a branch
decision. Keep it while retained histories still need that boundary.

### Check open runs before removing a branch

`Client.workflow_version_usage()` reports which open runs of a workflow type
recorded a version of one change ID below a proposed minimum:

```python
page = await client.workflow_version_usage("orders.checkout", "require-review", 1)
print(page.counts.legacy, page.counts.unknown, page.counts.total)
while page.has_more:
    page = await client.workflow_version_usage(
        "orders.checkout", "require-review", 1, cursor=page.next_cursor,
    )
```

Each run is `legacy` (it still needs an older branch), `current`, or
`unknown`, with an `unknown_reason` of `marker_absent`,
`history_unavailable` or `history_invalid`. Keep a branch while any run is
legacy or unknown. `counts` cover every state, and `state="legacy"` filters
only `runs`, at most `limit` (1 to 200, default 50) per page in run-ID order.
Pass `next_cursor` back with the same filters.

It needs a Server that advertises `workflow_version_usage` (native Server)
and an operator or admin token; otherwise it raises
`RuntimeCapabilityUnsupported`. Each page is a live observation, not a
deployment fence: runs that start, close or record a decision between pages
change the counts. An answer that doesn't match the query or doesn't hold
together raises `InvalidVersionUsageResponse`. The Go and PHP clients have
the same read.

### Stage a patch on a Native task queue

Declare the changes the worker can replay when registering it:

```python
worker = Worker(
    client,
    task_queue="orders",
    workflows=[OrderWorkflow],
    supported_patch_ids=["require-review"],
)
```

Upgrade the Native nodes and schema before enabling logical-turn enrollment.
Stage the change for the workflow's namespace and task queue. Deploy workers
that declare the change, then use the Server's readiness result to confirm
that every live workflow poller on the queue supports it. Activate the
change only once that queue is ready.

While the change is unready, new decisions take the legacy branch without a
staged marker. A ready, inactive change records version `-1`. Activation
changes fresh decisions to version `1`. Recorded decisions and unmarked
closed logical turns keep their original branch. Runs started in the legacy
history format keep that format.

Keep both branches and the worker's declaration while any retained history
can require either decision. Once those histories are outside the supported
replay boundary, replace the branch with `deprecate_patch()` at the same code
location and keep its declaration for as long as the marker can be replayed.
See the [staged workflow patch contract](https://github.com/durable-workflow/workflow/blob/main/docs/architecture/staged-workflow-patches.md)
for Native readiness, activation, and rollback behavior.

### SDK behaviour flags

An SDK behaviour flag names one SDK runtime behaviour, such as an ordering
rule. Native records the flag's activation in the history of the logical turn
that proposed it. The flag then applies to every later turn of that run, and
never to the turn that proposed it or the turns before. A worker that
negotiates logical turns (`supported_patch_ids`, even an empty list) also
reads recorded flags, against Native 3.46.0 or later. It reads them in the
same way as the Go, PHP and Rust SDKs.

This SDK defines no flags yet, and Native does not author them in release
builds yet (server#1784). When a history records a flag this SDK does not
know:

- a worker hands the workflow task back before any workflow code runs, so a
  worker that knows the flag takes the same turn. The run does not fail and
  no retry is used;
- a query or update validation for that run is refused with reason
  `unsupported_sdk_behavior_flag`;
- `Replayer` raises `UnsupportedSdkBehaviorFlag` before any workflow code
  runs. The error names the flag (`flag_id`) and the first turn it applies to
  (`turn_sequence`). A history that ends at the turn that proposed the flag
  still replays.

A worker without logical turns does not read flags, and Native keeps flagged
runs away from it.

Earlier Python SDKs could record repeated markers for one change ID. Replay
accepts consistent duplicates and retains their stored positions, including
committed cancellation boundaries. Conflicting decisions remain a typed replay
error. Existing histories are not rewritten or discarded.

Recorded markers require a non-empty change ID, an integer version and both
integer supported-range bounds containing that version. Consistent duplicates
may carry different valid ranges; the current supported range need not match
the recorded range when it still includes the frozen version.

## Replay captured histories

Signals can update workflow state while a timer, remote activity or child is
pending. Replaying that state waits for the recorded operation. It keeps the
original timer deadline and does not schedule another activity or child.

Python SDK 2.4.1 fixes duplicate scheduling during these wakeups. Upgrade every
Python worker on an affected queue. For a run created by an older worker,
inspect its history for extra `TimerScheduled`, `ActivityScheduled` or
`ChildWorkflowScheduled` events before the original operation completed.
The fix prevents new duplicates and does not rewrite existing history. An
extra completed timer can still produce `NonDeterministicReplayError` when
replay reaches the next authored operation. Capture that history with the
workflow code and reconcile any activity or child side effects before
terminating and replacing an affected run. Do not delete history rows or skip
recorded operations to force replay to succeed.

Use `Replayer` to debug a captured history without connecting to a live server:

```python
from durable_workflow import Replayer

replayer = Replayer(workflows=[ApprovalWorkflow])
outcome = replayer.replay(history_export)

for command in outcome.commands:
    print(command)
```

`history_export` can be the server's event list or a dictionary with an
`events` key. When the history contains a `WorkflowStarted` event, the replayer
infers the workflow type and input from that event; otherwise pass
`workflow_type=` and `start_input=` explicitly. The returned `ReplayOutcome`
contains the commands the workflow would emit next, including determinism
failures surfaced as workflow failure commands.

For CI and operator replay gates, the package also installs offline
verification commands:

```bash
durable-workflow-replay-verify tests/fixtures/golden_history \
  --workflows my_app.workflows:all_workflows \
  --output replay-report.json

durable-workflow-replay-verify exported-history-bundles \
  --simulate-bundles \
  --output replay-simulation.json

durable-workflow-history-bundle-verify exported-history-bundles/run-001.json \
  --output integrity-report.json
```

`durable-workflow-replay-verify` emits the same verdict and
`promotion_decision` vocabulary as the platform replay contract. Golden-history
mode replays cross-runtime fixtures against registered workflow classes;
`--simulate-bundles` integrity-checks every exported history bundle in a
directory and reports missing bundle evidence as a blocking result. Because
bundle simulation does not execute workflow code in Python, a clean
integrity-only simulation recommends `review_before_promote` rather than
`safe_to_promote`.

When replay finds a mismatch at a suspended yield,
`NonDeterministicReplayError.workflow_source` identifies the authored function,
source filename, and line. The offline JSON report includes this location as
`divergence.workflow_source`, and the worker adds it to the workflow task's
failure message. For example, `ApproveOrder.run (orders.py:42)` points to the
yield to check in the deployed workflow code. The location includes only the
filename, without its directory path.

Schema-2 history-bundle verification requires Python SDK 2.10.0 or later.
Earlier packages refuse these exports; upgrade the SDK while preserving the
original bundle's version, checksum and bytes.

The verifier supports history-export structural versions 1, 2, and 3.
Schema 2 retains the lossless Avro memo map in `workflow.memo_payload` and its
JSON-safe display projection in `workflow.memo`. Both are checked, except for
fields explicitly listed in the export's redaction paths. Unknown or malformed
versions, invalid memo payloads, projection mismatches, bad checksums and
invalid supplied signatures refuse verification. Version-1 exports retain
their existing format; they do not require schema-2 memo fields.

Request revision 3 with `export_history(workflow_id, run_id, schema_version=3)`
or `handle.export_history(schema_version=3)` on a Server that supports tracked
runs. The verifier checks the logical turn boundaries, the open turn's writer
and staged decisions, and the committed input applications. The Python
`Replayer` requires turn-aware replay support before it can execute revision 3
history.

Low-level worker integrations with a negotiated protocol 1.24 claim can call
`client.tracked_workflow_task_history(claim)` to read its complete event stream,
logical turns, committed input applications, and pending input. The reader
checks each continuation's task ID, attempt, and history head before associating
inputs with their turns. Pass `cached_prefix=` with the matching retained events
for a sticky suffix. Pass the Server's `refresh_page_token=` to read a fresh
snapshot for the same attempt after a retained checkpoint.

Checksum and signature verification use the published
`json-recursive-ksort-v1` byte representation, including recursive key order,
Unicode escapes and finite floating-point notation. A producer that loses a
memo's numeric kind during JSON export still produces a projection/integrity
failure; the verifier does not repair or silently coerce those bytes.

A bundle exported after retention cleanup pruned the run's details carries
`workflow.details_state: "pruned"`, `history_complete: false` and no history
events. Starting with Python SDK 2.13.0, verification fails it with the
`history.details_pruned` error, matching PHP Core: such a bundle has no history
to replay or import, even though its workflow status stays terminal. Bundles
marked `retained`, and older exports without the field, are unaffected. Pruned
exports produced before the marker existed cannot be recognized from the
bundle alone.

Verify the original exported bytes. Do not rewrite `schema_version`, remove
integrity metadata or recompute a checksum to force acceptance. A clean bundle
simulation still records `replay_checked_count: 0` and `replay_skipped: true`;
it checks integrity, rather than executing the candidate workflow code.

## Python conformance gate

The package includes the Python SDK published-artifact parity contract used by
host conformance runners:

```bash
durable-workflow-python-conformance --manifest --pretty
durable-workflow-python-conformance --host-evidence --pretty
durable-workflow-python-conformance --compose host-evidence.json --pretty > python-conformance-result.json
durable-workflow-python-conformance --evaluate python-conformance-result.json --pretty
```

The evaluator rejects smoke-only evidence. A passing record must include the
official CLI install/start/result path, cold first-user setup, concrete
artifact versions, protocol traces, a no-PHP-assumption audit, and the complete
Python capability table. Host runners can feed their raw published-artifact
observations to `--compose`; omitted parity cells become explicit
`not_covered` entries so the gate reports the remaining scenario or capability
instead of accepting a smoke-only result. The composer accepts canonical
snake_case IDs and runbook-style hyphenated IDs such as `server-up` and
`result-returned`, nested runner tables, resolved artifact/source aliases,
boolean `passed` cells, nested protocol trace planes, and no-PHP audit check
aliases. CLI result-path evidence should come from the actual published
commands that return terminal workflow output: `workflow:start --wait`,
`workflow:describe`, or `workflow:show-run --follow`.

## External payload storage

Large payload transport is automatic when the namespace runtime advertises the
authenticated external-payload capability. `Client` keeps small Avro payloads
inline, uploads larger encoded bytes through the runtime URL, and sends only an
opaque runtime-owned reference. Incoming references are fetched with the same
namespace and role credential, then size and SHA-256 are verified before Avro
decode. The bounded verified-byte cache reduces repeated replay fetches and
never deletes runtime-owned objects.

The default cache holds up to 1,024 verified references or 16 MiB of payload
bytes per `Client`, whichever limit it reaches first. A worker uses its client's
cache by default. Applications can choose a different bound for their history
and memory budget:

```python
from durable_workflow import Client, ExternalPayloadCache

client = Client(
    "https://runtime.example",
    token=runtime_role_credential,
    namespace="billing",
    external_storage_cache=ExternalPayloadCache(max_entries=2048, max_bytes=16 * 1024 * 1024),
)
```

Only verified bytes are cached. The byte limit still applies when a history has
fewer references than the entry limit, and a fresh worker starts with an empty
cache.

When the runtime provides external payload storage, it owns the provider
configuration and credentials. The ordinary client configuration
is sufficient for client operations and workers:

```python
from durable_workflow import Client

client = Client(
    "https://runtime.example",
    token=runtime_role_credential,
    namespace="billing",
)
```

### Set a namespace's storage policy

`Client.set_namespace_external_storage` sets the policy the Server applies to
a namespace, and `Client.test_external_storage` asks the Server to write, read
back and delete a small and a large payload with it. Native stores external
payloads only with the `local` driver, and from the policy's `config` keeps
only `uri`, a `file://` root on the Server's host:

```python
await client.set_namespace_external_storage(
    "billing",
    driver="local",
    threshold_bytes=2 * 1024 * 1024,
    config={"uri": "file:///var/lib/durable-workflow/payloads/billing"},
)
result = await client.test_external_storage(
    driver="local", small_payload_bytes=128, large_payload_bytes=3 * 1024 * 1024,
)
assert result.status == "passed"
```

Both calls send `driver` and `config` as given, so they also work with a
runtime that accepts other drivers. Native refuses any other driver: the
policy with `422 development_external_storage_driver_unqualified` and the
check with `422 storage_driver_unavailable`, both raised as `InvalidArgument`.
The `dw` CLI refuses them before sending anything.

The local filesystem, S3, GCS, and Azure Blob drivers remain available only as
explicit self-hosted integrations for runtimes that advertise acceptance of
direct provider references. Selecting one requires passing an
`external_storage` instance yourself; namespace discovery never constructs a
provider driver from the runtime's backing-storage identity. Install the provider
library separately when using a direct adapter.

## Features

- **Async-first**: Built on `httpx` and `asyncio`
- **Type-safe**: Full type hints, passes `mypy --strict`
- **Polyglot**: Works alongside PHP workers on the same task queue
- **HTTP/JSON protocol**: No gRPC, no protobuf dependencies
- **Codec envelopes**: Avro is the sole workflow payload codec; JSON remains the HTTP document transport
- **External payload references**: automatic runtime-mediated upload/fetch with opaque references, typed failures, integrity verification, and a bounded cache; direct provider drivers remain explicit self-hosted integrations
- **Payload-size warnings**: Structured warnings before oversized workflow, activity, schedule, signal, update, query, or search-attribute payloads reach the server
- **Workflow definition guard**: Worker registration refuses same-id hot reloads when a workflow class definition changed
- **Deterministic workflow helpers**: `ctx.now()` returns the persisted run-start time; `ctx.random()`, `ctx.uuid4()`, and `ctx.uuid7()` replay from workflow state
- **Worker interceptors**: Typed hooks around workflow tasks, activity calls, and query tasks for tracing, logging, and custom metrics
- **Metrics hooks**: Pluggable counters and histograms, with an optional Prometheus adapter

## Read the history budget

`budget = yield ctx.history_budget()` returns a `HistoryBudget` with the
Server's figures for the run when the current workflow task began:
`event_count`, `size_bytes`, `fan_out`, `continue_as_new_recommended`,
`pressure` (`"ok"`, `"approaching"` or `"continue_as_new_recommended"`) and
`pressure_dimensions` (`"event_count"`, `"size_bytes"` or `"fan_out"`). Use it
to continue as new before the history grows too large:

```python
@workflow.defn(name="orders.feed")
class OrderFeed:
    def run(self, ctx, cursor=None):
        while True:
            budget = yield ctx.history_budget()
            if budget.continue_as_new_recommended:
                return ctx.continue_as_new(cursor)
            cursor = yield ctx.schedule_activity("orders.next_batch", [cursor])
```

The first run records each reading as a side effect, so replay returns the
recorded figures rather than the history's current ones, and the branch the
workflow took stays the same. A recorded side effect that isn't a budget
reading fails replay with `history_budget_record_mismatch`. Without Server
figures, `event_count` counts the history the worker received and the other
figures are `None`. Native Server sends the figures on every workflow task.
The PHP SDK records the same value with `WorkflowContext::historyBudget()`.

## Continue on the promoted build

A continue-as-new successor inherits its predecessor's build by default.
To move a long-lived chain to the promoted build at the next run boundary,
return or yield the targeted command inside the workflow.

```python
return ctx.continue_as_new(next_cursor, target_build="promoted")
```

The promoted build must serve the successor's workflow type on its task queue
and accept the arguments you pass. The Server records the build selection in
both runs. An unavailable promotion leaves the run open and the task follows
its normal retry path. When the worker's current registration lacks support,
the SDK raises `ContinueAsNewTargetUnsupported` at the authoring call.

## Workflow time and durable waits

`ctx.now()` returns the run's persisted start time and stays fixed for that
entire run, including after activities, timers, signals, or other durable
steps. Cold replays of the same history return the same value. A
continue-as-new successor uses its own run-start anchor, not its predecessor's.

The replay clock uses `WorkflowStarted.payload.timestamp` when present,
otherwise `WorkflowStarted.recorded_at`. Missing or invalid persisted time
raises an explicit clock error when a clock-dependent helper is used; worker
replay does not replace it with current wall time. This is the settled
[SDK #146](https://github.com/durable-workflow/sdk-python/issues/146) contract.

Wait for durable completion rather than a changing `ctx.now()`:

```python
from durable_workflow import workflow


@workflow.defn(name="wait_without_clock_loop")
class WaitWithoutClockLoop:
    def run(self, ctx):
        started_at = ctx.now()
        yield ctx.start_timer(30)
        return {
            "run_started_at": started_at.isoformat(),
            "after_wait": ctx.now().isoformat(),
        }
```

The timer resumes the workflow, but both returned timestamps remain equal.
Do not use `while ctx.now() < deadline` to wait for time to pass. Use
`ctx.start_timer(seconds)` or `ctx.sleep(seconds)` for a relative delay, or
`ctx.select()` to race work against a durable timer. Configure
`execution_timeout_seconds` and `run_timeout_seconds` on
`client.start_workflow(...)` for Server-enforced workflow deadlines. HTTP and
`get_result()` wait timeouts only bound the local request. Pass any application
deadline explicitly through continue-as-new without replacing the original
Server execution deadline.

Measure elapsed time with a monotonic clock inside one activity invocation,
then return the duration as its recorded result. Check an external UTC deadline
inside an activity against the authoritative external clock and return its
decision. Never compare UTC and monotonic values or subtract monotonic readings
from different processes or hosts. Subtracting Python `ctx.now()` values does
not measure elapsed time.

### Advancing replay clock

`ctx.replay_now()` is an additive UTC clock that advances with consumed
history. At ordinary workflow entry, before any durable step, it returns the
run's canonical start from the workflow task's `replay_clock` carrier
(`WorkerReplayClock` v1, sent by Server 3.6.0 and later). After a supported
activity, timer or child step it returns that step's recorded time, so a
deadline loop around a durable timer terminates and the difference between two
reads after two durable steps measures their recorded elapsed time. Repeated
reads between durable steps return the same value. Step times come from
history, so every replay returns them again. The entry value comes from the
task's carrier, which Server sends unchanged on every workflow task of the run,
including update tasks.

After an ordinary parallel group of supported remote activities, plain durable
timers, or child workflows has completed, the clock selects the latest
member's recorded time at canonical millisecond precision. A tie selects the
first authored member and preserves its full recorded precision. The clock
uses the parent's recorded resolution for each child. On Native Server, a
mixed group of activities and timers follows the same rule. A caught failure
has a clock when the propagated member matches the canonical failure selector.
Reading the clock while reconstructing a query at a grouped boundary is
unavailable.

When `ctx.select()` returns, the clock reads the recorded selection decision
at full UTC precision. A later completion from a losing member leaves that
read unchanged. Rebuilding workflow state for a query replays the same
value. The query callback can read it when the decision ends the supplied
history prefix.

A `wait_condition` that returns `True` does not advance the clock: the read
after it returns exactly the value the waiting code read before it, including
an unavailable value. That holds for a predicate that was already true, a wait
a signal or update satisfies, and every replay. The Server records
`ConditionWaitSatisfied` only when the resuming workflow task completes, after
the code that follows the wait has run, so that time does not exist on the
first execution and is never read. A wait that returns `False` because its
timeout elapsed reads the recorded time of its condition-timeout `TimerFired`,
which the Server records before the resuming task, so the first execution and
every replay read the same instant. A Core `ConditionWaitTimedOut` is used
only when it carries that same instant. A timeout recorded at another instant,
including an ordered-input timeout the worker resolves itself, keeps the
previous value. The PHP SDK, the Rust SDK and the Workflow external-worker
runner's versioned clock follow the same rule; embedded `Workflow::now()` does
not. Query reconstruction reads a condition timeout only from Core's explicit
`ConditionWaitTimedOut`.

Where the SDK cannot prove the time, `ctx.replay_now()` raises
`ReplayClockUnavailable` instead of using any other time, and an unhandled
`ReplayClockUnavailable` fails the workflow like any other exception. It is
unavailable for:

- an entry read on a task without the carrier: Servers older than 3.6.0, or a
  run whose start Server cannot prove;
- an entry read while rebuilding the workflow for a query task or a pre-accept
  update validation whose task has no `replay_clock` key, which Servers before
  durable-workflow/server#1338 never send. The query or validation then fails,
  even when the workflow catches the error, so it never answers with state the
  workflow task did not compute. A `replay_clock` of `null` on those tasks
  means the run has no provable start, so the workflow task had no carrier
  either and the rebuild proceeds. So does an object this SDK rejects, which
  it rejected on the workflow task too;
- offline replay (`replay_history`, `Replayer.replay`) unless you pass the
  task's object as `replay_clock_entry`, and the in-memory
  `WorkflowEnvironment`, which supplies no carrier;
- group operations it does not yet support, and cancellation scopes;
- inline and local operations (side effects, version markers, local
  activities, memos): the first run produces their value before history
  records a time, so they stay unavailable until Core defines a business time
  for them;
- signal and update handler deliveries, condition predicates, condition
  timeouts whose timer evidence is missing or ambiguous, search-attribute
  upserts, and any other step that is not a supported activity, timer, child
  or condition step;
- a query handler read when the queried history does not end at a supported
  scalar boundary or, on a redrive, at its start event (which reads the
  redrive start time). When it does, the handler reads that time; grouped
  boundaries give query handlers no time.

The clock is not guaranteed to be monotonic: each value comes from the entry
carrier or the boundary just consumed, not a running maximum, so a later value
can be earlier.

Adopt business-time decisions through normal workflow versioning. `ctx.now()`
keeps its fixed start time, so runs that already read it replay unchanged.

For event ordering, use Workflow Stream offsets, the relevant message/outbox
sequence, or a deterministic workflow-local counter paired with `run_id`.
Carry application sequence state explicitly through continue-as-new when
needed. Identical timestamps do not order events across independent streams or
runs. The [cross-SDK clock comparison](https://durable-workflow.com/docs/polyglot/python/#clock-differences-across-sdks)
distinguishes Python's fixed anchor, embedded PHP's advancing event clock, and
the separate PHP and Rust service-mode APIs.

## Payload-size warnings

The SDK logs a structured warning before an encoded payload reaches 80% of the
default 2 MiB server payload limit. Warnings include context such as
`workflow_id`, `workflow_type`, `activity_name`, `schedule_id`, `signal_name`,
`update_name`, `query_name`, `payload_size`, `threshold_bytes`, and
`limit_bytes` when those fields are known at the call site.

Tune or disable the warning threshold on the client:

```python
client = Client(
    "https://workflow.example.internal",
    payload_size_limit_bytes=4 * 1024 * 1024,
    payload_size_warning_threshold_percent=75,
)

quiet_client = Client(
    "https://workflow.example.internal",
    payload_size_warnings=False,
)
```

## Workflow-task completion size

Each command's arguments must fit the server payload limit (2 MiB by
default). Server 3.6.0 and later also bound the whole workflow-task
completion, all of the commands one task produces, at 16 payload limits
(32 MiB by default). A larger completion is refused with HTTP 413
`payload_too_large` and `limit_kind: workflow_task_completion_bytes`.

The SDK raises `WorkflowTaskCompletionTooLarge` for that response. It is a
`ServerError` with `limit` (the Server's aggregate limit in bytes) and `size`
(the encoded request body the SDK sent). Replaying the task would produce the
same commands, so the worker never resends the refused completion and does not
report a workflow-task failure. It completes the same task once with a
non-retryable `fail_workflow` command whose message starts with
`Structural limit exceeded: workflow_task_completion_bytes:`, which the Server
records with the `structural_limit` failure category. If that small completion
also fails, the worker logs it and stops: it resends neither completion and
does not report a workflow-task failure, so the task is left to its lease.
Other 413 responses keep the previous handling.

The Server records a completion in one history transaction, bounded by its
`history_transaction_size` (events), `history_transaction_bytes` and
`history_transaction_rows` structural limits (see `structural_limits` in
cluster info). A completion past one of them is refused with HTTP 409 and
reason `history_transaction_limit_exceeded` or `completion_budget_exceeded`
before anything is recorded. The SDK raises `WorkflowTaskHistoryLimitExceeded`,
a subclass of `WorkflowTaskCompletionTooLarge`, for that response, and the
worker handles it the same way: it fails the run once with a `fail_workflow`
command whose message starts with `Structural limit exceeded:` and the limit
kind, instead of reporting a workflow-task failure that blocks replay. When
the Server names them, `limit_kind`, `limit` (the configured limit) and `size`
(the Server's measured value) are set. Native Server releases after 3.12.0
size their default history byte limit to four completion caps, so a
completion under the aggregate wire limit is not refused by it.

To stay under the aggregate, schedule a large fan-out in bounded batches
across workflow tasks, move groups of work into child workflows, or
continue-as-new. Enable external payload storage so large arguments travel as
references.

## Avro payload type boundaries

The default Avro codec uses the fixed recursive
`durable_workflow.protocol.Value` schema and standard single-object framing.
It preserves `None`, booleans, signed 64-bit integers, finite doubles, bytes,
UTF-8 strings, lists, and dictionaries with string keys as distinct branches.
Unknown schema fingerprints fail with `unsupported_payload_schema`; the codec
never guesses or silently falls back to JSON.

Class-carrying values are not encoded with type metadata. Convert pydantic
models, attrs classes, dataclasses, pendulum values, `datetime` / `date` /
`time`, `UUID`, `Decimal`, and plain `Enum` values to explicit dictionaries or
scalars before passing them to the SDK. `IntEnum` and `StrEnum` encode because
they are Python scalar subclasses selected as Avro `LongValue` and
`StringValue`, but they decode as `int` and `str`.
`OrderedDict` decodes as a plain `dict`.

Use `to_avro_payload_value(...)` when a rich value should enter durable
history through the default Avro envelope:

```python
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from uuid import UUID

from durable_workflow import Client, to_avro_payload_value


class OrderStatus(Enum):
    PENDING = "pending"


@dataclass
class OrderInput:
    order_id: UUID
    placed_at: datetime
    amount: Decimal
    status: OrderStatus


order = OrderInput(
    order_id=UUID("12345678-1234-5678-1234-567812345678"),
    placed_at=datetime.now(timezone.utc),
    amount=Decimal("10.25"),
    status=OrderStatus.PENDING,
)

client = Client("http://server:8080", token="dev-token-123")
await client.start_workflow(
    "order-workflow",
    task_queue="orders",
    workflow_id="order-123",
    input=[to_avro_payload_value(order)],
)
```

The helper also accepts pydantic-style models with `model_dump(mode="json")`
and attrs-style classes. Rebuild domain objects explicitly inside workflows or
activities, for example `OrderInput(order_id=UUID(data["order_id"]), ...)`.
Adapter output is part of the durable history contract, so changing that shape
is a workflow compatibility change.

### Avro decode limits

The SDK decodes every binary Avro payload within two limits. This covers
client results, worker task arguments, history replay, protected payloads and
external payloads. The Go, PHP, Python, Rust and TypeScript SDKs share the
defaults.

| Limit | Default | Counts |
| --- | --- | --- |
| `max_values` | 1,048,576 | The top-level value, each array item, and each map entry's key and value. |
| `max_depth` | 1,024, also the maximum | Arrays and maps nested inside one another. `max_depth=1` allows a list of scalars but not a list of lists. |

The decoder checks each array and map block header before it reads the
block's items. A header that declares more items than there are bytes left
in the payload is refused at once, because every Avro Value takes at least
one byte. At the default, a top-level array of 1,048,575 items decodes and
one more item is refused. These payloads raise `AvroDecodeLimitExceeded`, a
`ValueError`. Its `codec_error` and the start of its message name the cause:

| Code | Cause |
| --- | --- |
| `avro_value_limit_exceeded` | The payload declares more values than `max_values`. |
| `avro_block_count_exceeds_input` | An array or map block declares more items than there are bytes left in the payload. |

Nesting deeper than `max_depth` raises a `ValueError` with
`invalid_payload_framing`, like other malformed frames.

Set the limits for the whole process, or for one block of code. The
override for one block is held in a context variable, so it also covers
`asyncio` tasks started inside the block:

```python
from durable_workflow import AvroDecodeLimits, serializer

serializer.set_avro_decode_limits(AvroDecodeLimits(max_depth=64))

with serializer.avro_decode_limits(AvroDecodeLimits(max_values=100_000)):
    value = serializer.decode(blob, codec="avro")

serializer.set_avro_decode_limits(None)  # back to the defaults
```

`max_depth` can only be lowered, for example to the Server's limit of 64
for inline `avro-json` payloads. The encoder never writes values deeper than
1,024. Lower limits can refuse values already in workflow histories, and
a history with such a value fails to replay. Keep the defaults unless every
recorded value fits the lower limits.

## Avro JSON payloads

Binary Avro stays the default. With `Client(..., avro_json=True)` the client
may send a payload as Avro JSON, `{"codec": "avro-json", "value": ...}`, which
Native Server admits route by route from 3.53.0 on (server#1598). A `Worker`
uses its client's setting.

```python
client = Client("http://server:8080", token="operator-token", avro_json=True)
```

The client sends Avro JSON only where the Server switch for that route is on,
which `GET /api/cluster/info` advertises under `capabilities`. The last
column is the first Native release with that switch:

| Route and member | Discovery member | Native Server |
| --- | --- | --- |
| `signal_workflow` without `run_id`: `input` | `avro_json_signal_input_v1` | 3.53.0 |
| `signal_workflow` with `run_id`: `input` | `avro_json_selected_run_signal_input_v1` | 3.54.0 |
| `signal_with_start`: `signal_input` only | `avro_json_signal_with_start_input_v1` | 3.54.0 |
| `update_workflow`: `input` | `avro_json_update_input_v1` | 3.56.0 |
| `append_message_stream`: `input` | `avro_json_message_stream_input_v1` | 3.56.0 |
| Activity complete, fail and heartbeat: `result`, `failure.details`, a binary heartbeat `details` envelope | `avro_json_activity_worker_input_v1` | 3.55.0 |
| Workflow-task completion commands (except side-effect and local activity results), query-task `result_envelope` | `avro_json_workflow_worker_input_v1` | 3.55.0 |

Everything else stays binary Avro: start input (including the start `input`
of `signal_with_start`), query arguments, schedules, run-scoped stream items,
payloads protected with `payload_protection`, external storage references,
bare blob strings, and any payload that is not one plain Value within the
Server's bounds (64 levels, 16,384 values, and the payload byte limit as Avro
JSON). Plain JSON heartbeat details stay plain JSON. Signals and updates
always carry a `request_id`, and stream appends a `message_id`, so a retry in
either encoding returns the original receipt.

Dictionaries keep their insertion order in Avro JSON, in both directions.
The client writes each dict's members in insertion order, and converts Avro
JSON it receives back to binary with each map's entries in the order the
members arrived. Native 3.57.0 and later store Avro JSON maps in member order
(server#1794), so a dict reads back in the order it was written, in either
encoding.

Side-effect results and local activity results stay binary. Workflow code
reads these values in process on the first execution and from history on
replay. Native up to 3.56.0 stored Avro JSON maps in UTF-8 key order, and the
ingress descriptors do not tell an SDK whether the Server it talks to sorts,
so a converted dictionary could replay in a different key order than the
first run saw. Binary keeps the SDK's own bytes on every Server.

Discovery describes the instance that answered. If another instance refuses
the codec during a rolling deploy or rollback (`422 unsupported_payload_codec`),
the client resends the same request once as binary, under the same key or
lease. The refusal wrote nothing, so the resend is the first write. That
route then stays binary until `get_cluster_info()` refreshes discovery. Every
other refusal is raised as before.

A `Worker` asks for Avro JSON workflow-task responses
(`DW_AVRO_JSON_WORKFLOW_TASK_RESPONSES_ENABLED`) only when discovery
advertises `avro_json_workflow_task_responses_v2` with version 2, from Native
3.57.0 on. It lists that flag at registration, keeps it only when the
registration reply confirms it, and then sends the registration token on its
polls, history pages and completions. It never lists
`avro_json_workflow_task_responses_v1`: a Server that advertises only v1 is
3.56.0 or older, stores Avro JSON input with maps in UTF-8 key order, and the
worker reads binary there. Every Avro JSON payload in an answer is converted
back to binary in received member order before any SDK code reads it. That
reproduces the stored bytes, so replay sees the same dictionaries as a binary
worker, and a run can move between the two (a mixed fleet or a rollback).
A `Worker` with activities also asks for Avro JSON activity arguments
(`DW_AVRO_JSON_ACTIVITY_ARGUMENTS_ENABLED`) when discovery advertises
`avro_json_activity_arguments_v2` with version 2 and provisional activity
delivery (see below). It lists `avro_json_activity_arguments_v2`, never
`_v1`, keeps it only when the registration reply confirms both, and then
sends the registration token on its activity polls. The arguments are
converted back to binary in received member order before the activity reads
them, so `{"b": 1, "a": 2}` reaches the activity as `b, a`, the bytes a binary
worker reads. A binary answer is still accepted.

### Provisional activity delivery

From 2.49.0, a `Worker` with activities lists `activity_delivery_release_v1`
at registration. It is in force only when the registration reply advertises
it (`{"supported": true, "version": 1}`, Native 3.39.0 and later) for that
worker, namespace and queue, with a registration token. The Server then
reserves an activity for the worker without starting its attempt, and the
client admits the delivery (`POST /worker/activity-tasks/{id}/admit`) before
anything else uses it. Admission records `ActivityStarted` and starts the
attempt's clocks, and the lease and deadlines come from the admission grant.
`Client.poll_activity_task(...)` returns only admitted tasks, so activity
code sees no difference.

- **Shutdown.** A draining worker releases a reserved delivery instead of
  admitting it (`POST .../release`). The activity returns to its queue with
  no failure, no retry and the same attempt number. `Worker.stop()` makes
  no new activity poll and lets the one in flight answer for up to 2 seconds,
  so a reservation already on its way is released too. A reply that has not
  arrived by then is abandoned, and fenced deregistration returns its
  reservation to the queue.
- **Refusals and expiry.** An ambiguous admit is resent once with the same
  fence. A refused admit (`409`: the reservation expired or was replaced, or
  the activity's deadline or cancellation came first), or a reservation that
  ends before admission, runs nothing. The Server returns that delivery to
  the queue on expiry or fenced deregistration, again without a retry.
- **Other paths.** Servers that don't advertise it, workflow-only workers,
  local activities, worker-session activities and inline continuations keep
  the existing protocol.

Strict JSON-only mode is not exposed. The SDK always ships a binary codec, so
SDK workers send Avro JSON where it is negotiated and fall back to binary. See
[Avro JSON workers](https://durable-workflow.com/docs/polyglot/avro-json-workers/)
for the Server switches, strict workers and rollback order.

## Whole run histories and workflow lists

`Client.get_history(...)` and `Client.list_workflows(...)` each return one
Server page. Use the lazy iterators to visit all pages without collecting
them in memory:

```python
async for execution in client.iter_workflows(workflow_type="invoice", page_size=100):
    print(execution.workflow_id)

async for event in client.iter_history(workflow_id, run_id, page_size=100):
    print(event["event_type"])
```

`WorkflowHandle.iter_history(...)` offers the same traversal when the handle
has an explicit `run_id`. List iterators yield `WorkflowExecution` values;
history iterators yield the event dictionaries from `get_history` in Server
order. Filters, run identity, namespace and page size stay fixed. A supplied
`next_page_token` resumes at that opaque continuation; do not parse or alter it.

The next page is fetched only after consuming the current page. Stop or close
the iterator to avoid later requests. Empty pages with a continuation are
followed, while a missing or empty token ends traversal. HTTP errors,
cancellation and malformed or cyclic continuations propagate, possibly after
earlier items have been yielded. A changing namespace is refused before the
next request. This traverses the Server's cursor results; it does not create a
snapshot of a concurrently changing workflow list.

These iterators are included in the published SDK. Their actual multi-page
acceptance and cross-SDK guide delivery are tracked in
[the shared paging issue](https://github.com/durable-workflow/.github/issues/247).
History pages are event dictionaries, not replay-export bundles. Use
`Client.export_history(...)` when a replay bundle is required.

## Typed activity values

Typed activity arguments and activity `result_type` are available from SDK
2.14.0. Typed workflow/handler arguments, child results and client results
require SDK 2.15.0. Decoding is opt-in on each surface described below.

Activity boundaries can carry dataclasses and enums without hand-written
conversion. The wire format stays the neutral map, so PHP and Rust workers read
and write the same values.

**Sending.** A dataclass or `Enum` passed as an activity argument, or returned
by an activity, is sent as its neutral value: a dataclass as the string-keyed
map of its fields and an `Enum` as its `.value`. The bytes are the same as
passing `dataclasses.asdict(value)` with each enum replaced by `.value`. Other
rich values (datetimes, `UUID`, `Decimal`, pydantic and attrs models) still
need `to_avro_payload_value(...)` or explicit conversion.

**Receiving (opt in).** Decoding to a Python type happens only where you ask
for it, so existing workflows keep receiving plain values on replay:

```python
from dataclasses import dataclass, field
from enum import Enum

from durable_workflow import activity, workflow
from durable_workflow.workflow import WorkflowContext


class Status(Enum):
    OPEN = "open"
    SHIPPED = "shipped"


@dataclass
class Item:
    sku: str
    qty: int = 1


@dataclass
class Shipment:
    order_id: str
    status: Status
    items: list[Item] = field(default_factory=list)
    note: str | None = None


@activity.defn(name="ship", typed=True)
def ship(shipment: Shipment) -> Shipment:
    # shipment is a Shipment; the returned Shipment is sent as a neutral map.
    return Shipment(shipment.order_id, Status.SHIPPED, shipment.items)


@workflow.defn(name="fulfil")
class Fulfil:
    def run(self, ctx: WorkflowContext, order_id: str):
        shipment = Shipment(order_id, Status.OPEN, [Item("a", 2)])
        shipped = yield ctx.schedule_activity("ship", [shipment], result_type=Shipment)
        return shipped.status.value
```

- `@activity.defn(..., typed=True)` decodes positional arguments to the
  function's parameter annotations.
- `ctx.schedule_activity(..., result_type=T)` decodes the completed result
  for a single call, inside a parallel group (`yield [...]`) and inside
  `ctx.select(...)`. `result_type` is local: it is never sent, compared or
  written to history.
- `@workflow.defn(..., typed=True)` decodes the arguments of `run` (after
  `ctx`) and of every signal, query, update and update-validator handler.
- `ctx.start_child_workflow(..., result_type=T)` decodes a child's result,
  and `await handle.result(result_type=T)` decodes a workflow's result on the
  client.

Dataclass and `Enum` values are also sent as neutral values when they are
client workflow, signal, update, query or schedule arguments, child or
continue-as-new arguments, or workflow and update results.

Where a mismatch surfaces, by surface:

| Surface | What a `TypedValueError` does |
| --- | --- |
| `typed=True` activity argument | Fails the activity without retries. |
| `result_type` on an activity or child | Faults the workflow task with `PayloadTypeMismatch` (`reason: payload_type_mismatch`) in a single call, a parallel group or `ctx.select`. Workflow code never receives it, and the run waits for a compatible worker. |
| `run` argument of a `typed=True` workflow | Fails the workflow run. |
| Signal argument of a `typed=True` workflow | Faults the workflow task with `reason: payload_type_mismatch` at the signal's `SignalReceived` sequence. The run waits for a compatible worker. |
| Update or update-validator argument | Fails (`exception_type: update_argument_decode_failed`) or rejects that update; the run continues. On replay of an update that already succeeded, faults the workflow task with `reason: payload_type_mismatch`. |
| Query argument | Fails that query. |
| Client `result_type` | Raised by `handle.result(...)`; the workflow itself is unaffected. |

Turning on `typed=True` does not change a recorded `wait_condition` predicate:
a handler with nothing to decode is left unwrapped, and a wrapped handler is
fingerprinted as the method it wraps. Handlers must be instance methods;
`staticmethod` and `classmethod` handlers raise `TypeError` under
`typed=True`.

**Changing a dataclass while runs are in flight.** Replay decodes recorded
payloads with the current code. Adding a field is safe only with a default (or
`default_factory`); a new required field makes replay of older payloads fail
with `TypedValueError`, with the effect for that surface described above. For a
`result_type`, the workflow task faults until a worker whose type accepts the
recorded value takes over.
Removing or renaming a field drops that recorded key silently, because
undeclared keys are ignored.

Supported annotations: dataclasses, `Enum` (including `IntEnum` and `StrEnum`,
which come back as their class), `Optional[T]` / `T | None`, `list[T]`,
`dict[str, T]`, `str`, `int`, `float` (an integer is accepted), `bool`, `bytes`
and `Any`. Any other annotation, including a union of two non-`None` types,
raises `TypeError` when the activity is declared or the call is made.

Decoding follows rolling-deploy rules. Keys a dataclass does not declare are
ignored, and a missing field takes its default. A missing field with no
default, a value of the wrong kind, or an unknown enum value raises
`TypedValueError`, whose `path` names the field (for example
`shipment.items[0].sku`). The message never includes the value. In a typed
activity the error fails the activity without retries.

With `result_type`, a recorded result that does not match faults the workflow
task instead of raising at the `yield`. A dataclass constructor or
`__post_init__` that raises any exception while the result binds counts as a
mismatch too, with or without payload protection. A catchable error would let workflow
code branch on a failed binding and record commands that a corrected worker
could not reproduce on replay. The worker reports a fenced workflow-task
failure with `reason: payload_type_mismatch` and the history `sequence` of the
recorded result event. The run keeps waiting, and a worker whose `result_type`
accepts the value resumes the original run. If a result is legitimately
optional, declare `T | None`. If its shape varies, declare `Any` and inspect
the value in workflow code. The `TypedValueError` that names the field path is
the fault's `__cause__` in worker logs.

A recorded activity, child-workflow or side-effect result that does not decode
at all faults the workflow task the same way, before any workflow code runs.
This includes an external payload whose stored bytes no longer match the size
or SHA-256 of its recorded reference, whether the SDK or the Server detects it.
The workflow task is still claimed; only replay refuses the object. Restore
the object, or run a worker that can decode the result, and the same run
resumes.

Each `payload_type_mismatch` failure also carries `failure.codec_error`, a
fixed code for the failed decode step, available as
`PayloadTypeMismatch.codec_error`:

| Code | Cause |
| --- | --- |
| `value_kind_mismatch` | The value decoded but does not bind to the declared type or handler. |
| `external_payload_sha256_mismatch`, `external_payload_size_mismatch` | The SDK found that the external object differs from its recorded reference. |
| `external_payload_integrity_mismatch` | The Server refused the external object without naming the failed check. |
| `external_payload_unsupported` | The worker cannot read this kind of external reference. |
| `invalid_payload_framing`, `unsupported_payload_codec`, `unsupported_payload_schema`, `payload_envelope_unsupported` | The recorded envelope or Avro frame does not decode. |
| `avro_value_limit_exceeded`, `avro_block_count_exceeds_input` | The recorded Avro frame exceeds a [decode limit](#avro-decode-limits). |
| `payload_protection_required`, `payload_authentication_failed`, `payload_key_unavailable`, `payload_plaintext_invalid` | Payload protection refused the recorded value. |
| `payload_decode_failed` | Any other decode failure. |

The failure message and code never contain the value or the storage location.
After a fault, Servers with workflow-task backoff report the pending retry in
run describe. `WorkflowRun.workflow_task_retry` exposes its `available_at`
and `consecutive_fault_count`.

## Authentication

For local servers that use one shared bearer token, pass `token=`:

```python
client = Client("http://server:8080", token="shared-token", namespace="default")
```

For production servers with role-scoped tokens, keep worker and control
credentials in separate processes. A worker process needs only its worker
credential; the SDK uses it for cluster discovery, registration, polling,
heartbeats, and graceful deregistration:

```python
worker_client = Client(
    "https://workflow.example.internal",
    worker_token="worker-token",
    namespace="orders",
)
worker = Worker(worker_client, task_queue="orders", workflows=[OrderWorkflow])
```

A control process uses only its operator or admin credential:

```python
control_client = Client(
    "https://workflow.example.internal",
    control_token="operator-token",
    namespace="orders",
)
handle = await control_client.start_workflow(
    "order-workflow",
    task_queue="orders",
    workflow_id="order-123",
)
```

Create one client per namespace when your deployment issues namespace-scoped
tokens. The SDK sends the configured token as `Authorization: Bearer ...` and
the namespace as `X-Namespace` on every request. Scoped credentials are never
substituted across roles: `worker_token` authorizes only worker-plane requests,
and `control_token` authorizes only control-plane requests. Cluster discovery is
the explicit exception because the server permits both roles to inspect its
compatibility manifest. A client configured with only the opposite role's token
still fails before transport for actual worker or control operations; use
`token` when one shared credential intentionally authorizes both planes.

## Environment variables (unreleased)

`Client.from_env()` and `durable_workflow.sync.Client.from_env()` build a client
from the environment variables shared by every Durable Workflow SDK:

| Setting | Canonical variable | Accepted aliases, in order | Default |
| --- | --- | --- | --- |
| Server URL | `DURABLE_WORKFLOW_SERVER_URL` | `DURABLE_WORKFLOW_RUNTIME_URL` | none: `from_env()` raises `ValueError` |
| Client token | `DURABLE_WORKFLOW_CLIENT_TOKEN` | `DURABLE_WORKFLOW_AUTH_TOKEN`, then `DURABLE_WORKFLOW_TOKEN` | none |
| Worker token | `DURABLE_WORKFLOW_WORKER_TOKEN` | `DURABLE_WORKFLOW_AUTH_TOKEN`, then `DURABLE_WORKFLOW_TOKEN` | none |
| Namespace | `DURABLE_WORKFLOW_NAMESPACE` | `DURABLE_WORKFLOW_RUNTIME_NAMESPACE` | `default` |
| Task queue | `DURABLE_WORKFLOW_TASK_QUEUE` | none | none |

- Arguments passed to `from_env()` win over the environment. An explicit
  `token=` also wins over the role-specific variables.
- A canonical variable wins over its aliases. Aliases stay supported.
- An empty value counts as unset, so the next name in the row is tried.
- `DURABLE_WORKFLOW_AUTH_TOKEN` is the shared credential for both planes and
  becomes the client's `token`. `DURABLE_WORKFLOW_CLIENT_TOKEN` becomes
  `control_token` and `DURABLE_WORKFLOW_WORKER_TOKEN` becomes `worker_token`;
  each overrides the shared token for its plane only.

```python
from durable_workflow import Client, EnvironmentConfig, Worker

config = EnvironmentConfig.from_env()
async with Client.from_env(timeout=30.0) as client:
    worker = Worker(
        client,
        task_queue=config.task_queue or "orders",
        workflows=[OrderWorkflow],
    )
```

`EnvironmentConfig.from_env()` returns the resolved values without creating a
client, and its `sources` map names the variable each value came from. Tokens
are left out of its `repr()`. Other keyword arguments to `Client.from_env()`
pass through to the constructor. Constructing `Client(...)` directly never
reads these variables.

## TLS trust

Starting with Python SDK 2.10.0, async and synchronous clients accept
`tls_context=ssl_context`. Use a verifying `ssl.SSLContext` initialized with certifi's public
roots, then load your private CA. Worker query clones and runtime-owned payload
transfers reuse that trust configuration. See the
[private CA recipe](reference/client.md#trust-a-private-certificate-authority)
for root selection and `SSL_CERT_FILE` / `SSL_CERT_DIR` behavior.

## Poll failures

The backoff described here requires Python SDK 2.10.0 or later. Earlier
packages use a fixed one-second poll-error wait.

Workflow, activity and query pollers use independent exponential backoff after
HTTP, authentication or transport failures. The retry ceiling doubles from 1
second to a maximum of 30 seconds; each wait uses random jitter between half
and all of that ceiling. Any successful poll, including an empty result, resets
it. Shutdown interrupts the wait. Identical warnings repeat at most once per
minute per poller, while poll-error metrics count each failure. HTTP 401 and 403
diagnostics identify credential and permission failures. Typed capacity and
storage-admission handling remain separate. See [Worker recovery](reference/worker.md#poll-failures-and-recovery).

## Activity heartbeat refusals

Use `await activity.context().heartbeat(details)` in an async activity or
`activity.context().heartbeat_sync(details)` in a synchronous activity thread.
Both raise `ActivityCancelled` when cancellation is requested. An explicit
`can_continue=false` instead raises `ActivityWorkerLost` with the
original `.reason`, such as `activity_deadline_elapsed`, `attempt_closed` or
`run_closed`. This is lost execution authority, not a new activity failure.
The worker releases the slot after the callback exits and submits neither a
result nor a failure for that refused attempt.

A transient outage that outlasts the client's transport retries, such as a
Server failover, raises `ActivityHeartbeatUnavailable` instead. That is not a
refusal: the attempt keeps its claim, and the activity can keep working or
retry the heartbeat after its `retry_after`. See [Activity heartbeats during a
failover](reference/worker.md#activity-heartbeats-during-a-failover).

Checks happen at the next heartbeat. Code that never heartbeats may continue
until it returns, subject to separately negotiated lease/cancellation
supervision. The SDK cannot forcibly stop a running native thread or undo its
external effects. Keep side effects idempotent and heartbeat at useful progress
boundaries.

## Activity lease renewal

When the Server advertises `activity_lease_renewal`, the worker keeps each
claimed activity's lease alive in the background. It confirms the lease right
after the poll, then renews it about every third of the lease, at most every
30 seconds. Each renewal exchange is limited to 5 seconds, and part of the
lease is always held in reserve: at most 10 seconds, and at most a fifth of
the grant.

A timeout, connection reset, 5xx or 429 on a renewal does not end the claim.
The activity keeps running under the lease it already holds. Renewal is retried
with the same backoff in every Durable Workflow SDK:

- The *n*-th retry waits `uniform(0, min(4, 0.25 * 2**n))` seconds: 0.25 s,
  doubling to a 4 s cap.
- Full random jitter keeps workers from retrying in step after an outage.
- Retries always stay inside the lease, ahead of the reserve.

If the claim was never confirmed, its lease is charged from the start of the
poll, because the Server stamps the lease only after it receives the poll.

If renewal has still not succeeded when only the reserve is left, the worker
stops the activity:

- An async activity is cancelled.
- A thread activity is asked to stop: its next `heartbeat_sync()` raises
  `ActivityWorkerLost`.
- A supervised callback process is stopped.

The worker waits for that stop for up to half of the reserve. Once every
execution of the claim has stopped, it releases the claim with
`POST /worker/activity-tasks/{id}/fail`. The failure has type `worker_lost`
(recorded as `exception_type`, and matchable in `non_retryable_error_types`),
class `ActivityWorkerLost`, `non_retryable = false`, the local cause in the
message, and `details = {"reason": "worker_lost", "cause": ...}`. The
activity's retry policy then applies right away.

If the execution does not stop in time, for example a thread that never
heartbeats, the worker sends nothing. The Server settles the attempt when its
lease expires (`lease_expired`), so two executions of one attempt never
overlap. A claim that never started running is released directly.

In workflow code, `ActivityFailed.lease_loss_reason()` tells these outcomes
apart. It returns `"worker_lost"` for a released claim, `"lease_expired"` or
`"worker_deregistered"` when the Server settled the lease, and `None` for any
other failure. The last two come from the `failure_reason` that the Server
records with the failure. Code that an activity runs can't set it.

### Acknowledged heartbeat checkpoints

SDK 2.18.0 adds `activity.context().last_heartbeat_checkpoint()`,
`last_heartbeat_details(result_type=...)`, `last_heartbeat_at()` and
`heartbeat_resume_version()`. Installed cold-replacement qualification is
tracked under [shared #218](https://github.com/durable-workflow/.github/issues/218).

A participating claim must advertise `activity_heartbeat_resume` version 1 and
carry both checkpoint fields for its original execution, attempt, run and
namespace. `None` means this supported claim explicitly has no checkpoint.
Older or nonparticipating claims, inline local activities and Server-free tests
raise `ActivityHeartbeatResumeUnavailable`; they do not invent empty state.

The checkpoint preserves received details and the original RFC3339
acknowledgement timestamp. Details are returned as independent copies, with
optional decoding to the SDK's supported annotated types. Its immutable
`contract_version` is the negotiated format version, not a write counter.
Server v1 supplies no per-checkpoint sequence number.

This is the snapshot received at claim time. A successful, rejected or uncertain
heartbeat cannot change it. After a lost response, a later replacement claim
may contain the committed checkpoint even though the earlier caller could not
confirm acknowledgement. A checkpoint does not atomically commit an external
business effect. Keep stable idempotency keys, provider reconciliation and
external fencing where the effect requires them.

## Metrics

Pass a recorder to `Client(metrics=...)` or `Worker(metrics=...)` to collect request, poll, and task metrics. The SDK ships a no-op default, an `InMemoryMetrics` recorder for tests or custom exporter loops, and `PrometheusMetrics` for deployments that install the optional extra:

```bash
pip install 'durable-workflow[prometheus]'
```

```python
from durable_workflow import Client, PrometheusMetrics

metrics = PrometheusMetrics()
client = Client("http://server:8080", token="dev-token-123", metrics=metrics)
```

Custom recorders implement `increment(name, value=1.0, tags=None)` and `record(name, value, tags=None)`.

The [metrics reference](reference/metrics.md#recorder-contract) explains the
shared names, count/second units, recorder inheritance and exporter conventions.
From Python SDK 2.10.0, client routes use reviewed templates without variable IDs or query strings;
unknown operations use `unknown`. Keep configured worker queue names and any
exporter resource labels bounded.

The [request outcome reference](reference/metrics.md#request-outcomes-and-errors)
distinguishes HTTP refusals, httpx transport failures and local Python
cancellation. From Python SDK 2.10.0, diagnostics name exception classes and
static poll routes; local cancellation records `CancelledError` and still propagates
immediately. These diagnostic changes are separate from durable cancellation
and preserve the existing transport retry policy.

## Worker interceptors

Use `Worker(interceptors=[...])` when instrumentation needs the task payload,
result, or exception around worker execution instead of only aggregate counters.
Interceptors run in list order; the first interceptor is the outermost wrapper.

```python
from durable_workflow import (
    ActivityInterceptorContext,
    ActivityHandler,
    PassthroughWorkerInterceptor,
    Worker,
)

class LoggingInterceptor(PassthroughWorkerInterceptor):
    async def execute_activity(
        self,
        context: ActivityInterceptorContext,
        next: ActivityHandler,
    ) -> object:
        print("activity started", context.activity_type)
        try:
            result = await next(context)
        except Exception:
            print("activity failed", context.activity_type)
            raise
        print("activity completed", context.activity_type)
        return result

worker = Worker(
    client,
    task_queue="python-workers",
    workflows=[GreeterWorkflow],
    activities=[greet],
    interceptors=[LoggingInterceptor()],
)
```

## Documentation

Full documentation is available at:

- [Python SDK guide](https://durable-workflow.com/docs/polyglot/python/)
- [API reference](https://python.durable-workflow.com/)

## Requirements

- Python ≥ 3.10
- A running [Durable Workflow server](https://github.com/durable-workflow/server)

## Compatibility

Stable `2.x` releases follow semantic versioning. The SDK discovers runtime
capabilities at startup, and the server must advertise these protocol manifests
from `GET /api/cluster/info`:

- `control_plane.version: "2"`
- `control_plane.request_contract.schema: durable-workflow.v2.control-plane-request.contract` version `1`
- `auth_composition_contract.schema: durable-workflow.v2.auth-composition.contract` version `1`
- `worker_protocol.version: >=1.19,<2.0`
- `worker_protocol.external_task_input_contract.schema: durable-workflow.v2.external-task-input.contract` version `1`
- `worker_protocol.external_task_result_contract.schema: durable-workflow.v2.external-task-result.contract` version `1`

The top-level server `version` is build identity only. The worker checks these
protocol manifests at startup and fails closed when compatibility is missing,
unknown, or undiscoverable.

Some features need a newer Server than the SDK's supported baseline. They are
discovered from the Server's capabilities and refused before anything is sent
when the Server does not advertise them, so the rest of the SDK keeps working:

| Feature | Needs |
| --- | --- |
| `Client.signal_with_start()` | native Server 3.15.0 or later (`capabilities.signal_with_start`) |
| `ctx.signal_external_workflow()` | native Server 3.15.0 or later (`signal_external_workflow` worker command) |

Carriers and support tooling can validate `auth_composition_contract` with
`parse_auth_composition_contract()` before resolving connection, namespace,
token, TLS, profile, and redacted effective-configuration diagnostics.

External task carriers can validate fixture artifacts from
`worker_protocol.external_task_input_contract.fixtures` with
`parse_external_task_input_artifact()` and parse leased task envelopes with
`parse_external_task_input()`.

They can also validate result fixture artifacts from
`worker_protocol.external_task_result_contract.fixtures` with
`parse_external_task_result_artifact()` and parse result envelopes with
`parse_external_task_result()`. The result parser exposes stable carrier
decisions for success, retryability, malformed output, cancellation, deadline
exceeded, handler crash, decode failure, and unsupported payload
codec/reference states without treating stderr as a machine signal.

Invocable activity carriers can use `InvocableActivityHandler` as a reference
adapter for HTTP or serverless runtimes. It accepts the same external-task input
envelope, invokes a registered activity handler, and returns the same
external-task result envelope while rejecting workflow-task inputs:

```python
from durable_workflow import InvocableActivityHandler

adapter = InvocableActivityHandler({"billing.charge-card": charge_card})
result_envelope = await adapter.handle(request_json)
```

The adapter classifies handler failures the same way a managed worker does.
The innermost `ActivityFailure` or `NonRetryableError` in an explicit
`raise ... from` chain supplies `failure.type`, `failure.message` and
`failure.details`. `outcome.retryable` is false if any classified layer is
non-retryable. Classified failures are reported as application errors even
inside timeout or `TypeError`/`ValueError` wrappers. Details are encoded with
the adapter's result codec. Details that cannot be encoded, or that exceed
64 KiB, are reported as `null`, and the failure itself is still reported.

Bridge adapters can hand bounded webhook ingress into the server through
`Client.send_webhook_bridge_event()`. The method returns the server's typed
bridge outcome for accepted, duplicate, and rejected events, including
machine-readable HTTP 422 rejection outcomes:

```python
outcome = await client.send_webhook_bridge_event(
    "pagerduty",
    action="signal_workflow",
    idempotency_key="pagerduty-event-3003",
    target={"workflow_id": "wf-remediation-42", "signal_name": "incident_escalated"},
    input={"severity": "critical", "service": "checkout"},
    correlation={"provider": "pagerduty", "event_type": "incident.triggered"},
)

if outcome.accepted:
    print(outcome.workflow_id, outcome.control_plane_outcome)
else:
    print(outcome.outcome, outcome.reason)
```

## Test workflows that call Nexus services

The Nexus mock registration API below requires Python SDK 2.10.0 or later.

`WorkflowEnvironment` can mock service operations by endpoint, service and
operation name. Use `register_nexus_operation_result()` for a fixed response or
`register_nexus_operation()` for a synchronous callable. The production replayer
delivers the result or `NexusOperationFailed` at the yield point. Asynchronous
starts return acceptance without a completed result. See the
[Nexus testing recipe](reference/testing.md#mock-a-nexus-service-operation) for
success, failure handling and the limits of in-process mocks.

## Development

```bash
# Install dev dependencies
pip install -e '.[dev]'

# Run tests
pytest

# Run integration tests (requires Docker)
pytest -m integration

# Type check
mypy src/durable_workflow/

# Lint
ruff check src/ tests/

# Preview the API reference site locally
pip install -e '.[docs]'
mkdocs serve
```

The API reference is published to [python.durable-workflow.com](https://python.durable-workflow.com/) and rebuilt automatically on push to `main`.

## License

MIT
