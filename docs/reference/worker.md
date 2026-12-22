# Worker

See [Separate workflow and activity processes](../guides/separate-workers.md)
for a runnable deployment example with distinct registrations, independent
slots, remote activity retries and signal-driven shutdown.

## Activity execution

By default, ordinary synchronous `def` remote activities run in a dedicated
thread pool bounded by `max_concurrent_activity_tasks`. Each thread receives
its own `activity.context()`. A blocked synchronous call does not occupy the
worker event loop, so other activity slots, workflow tasks and worker
heartbeats can progress. Async `async def` activities run on that event loop
and must use nonblocking I/O. Blocking work inside an async function still
stalls the loop.

From a synchronous activity, call
`activity.context().heartbeat_sync(details)` to report progress with the
original task, attempt and worker identity. It waits for the owner's event
loop to send the request using the normal client transport timeouts and
raises `ActivityCancelled` when cancellation is reported. Async activities use
`await activity.context().heartbeat(details)`. Calling the synchronous method
on the owner event loop raises an error instead of deadlocking it.

Threads suit blocking I/O; they do not provide hard isolation or parallel
Python CPU execution. Use bounded downstream timeouts and cooperative
heartbeat checks. For CPU-heavy or untrusted callbacks, use separately
isolated worker processes and their resource limits. The separately
negotiated cooperative-cancellation capability retains its supervised process
execution; selecting a default thread does not enable that protocol.

### Cooperative callback start timeout

With cooperative cancellation, each activity runs in a supervised
spawn-context process. The worker waits up to `worker.activity_spawn_timeout`
seconds (default 30) for that process to start, import the handler and report
readiness. A busy host can need much longer than an idle one, for example
when several activities start at once in a small container. Set
`DURABLE_WORKFLOW_ACTIVITY_SPAWN_TIMEOUT=60`, or assign
`worker.activity_spawn_timeout = 60.0` before running the worker, or lower
`max_concurrent_activity_tasks`. A malformed environment value stops the
worker from running.

A start that misses the timeout had not reported its handler started. The
worker stops and joins the process, then releases the claim as a retryable
`worker_lost` failure with cause `activity_spawn_readiness_timeout`, so the
Server can retry the attempt. The message names the timeout and the setting.
It is not reported as an activity failure. Claim loss or worker shutdown
during a slow start stops the start without waiting for readiness.

## Bounded failure reports

This behavior is available in Python SDK 2.11.0 and later.

Failure reports retain at most 62 KiB of UTF-8 message text, 128 KiB of stack
text and 64 KiB of serialized details and diagnostics. These budgets include
truncation markers. The complete encoded JSON request body defaults to at most
1 MiB, counting JSON escaping, claim identities, command batches and metadata.
The message budget reserves 2 KiB below the original 64 KiB ceiling for
runtime-derived summaries.
A lower discovered Server `limits.max_payload_bytes` also applies. Configure
`Client(..., failure_report_limit_bytes=...)` when a proxy or transport has a
lower request limit. This option can lower the default cap; it cannot raise it.
Query-client clones inherit it. Payload warning thresholds remain advisory.

Oversized diagnostics produce a visible `[truncated ...]` message marker with
structured omitted-field names and original byte sizes. Activity failures also
carry this information in `failure.diagnostics.failure_report`; terminal
workflow failures use `exception.diagnostics.failure_report`. Other existing
report shapes keep the diagnostic JSON in the message marker. Unknown sizes
are `null` when optional details could not be encoded. Avro details are kept as
an intact valid envelope or omitted whole, before an unnecessary payload upload.

The original failure type, retry/non-retryable choice, authored retry delay and
claim identity remain exact. Activity, workflow-task, query and update rejection
reports, terminal workflow/update failures and local-activity attempt reports
share the complete-request bound. A workflow-task replay failure still leaves
the run open for repair; it does not become a terminal workflow failure.

A local activity's failure is bounded before workflow code observes it. First
execution and cold replay therefore see the same persisted message. If a later
command batch or newly discovered lower limit cannot fit that observed value,
reporting fails explicitly rather than changing a value already used by the
workflow. Prepared local activities observe the runtime's canonical history.

If essential identity or semantic fields cannot fit even without optional
text, the client raises `FailureReportTooLarge` before sending the report.
This reporting refusal is separate from the application failure. The worker's
existing reporting-error log identifies it; shortening a task ID or replacing
the application type would change which failure the runtime records.

## Poll failures and recovery

Worker poll requests advertise optional JSON progress responses and also accept
the ordinary JSON response from Servers that do not implement that transport.
When a Server sends progress while waiting, each HTTP attempt still has an
absolute deadline. Receiving another progress byte does not extend it. The
existing transport retry budget and logical poll identity continue to apply.
The SDK interprets the terminal status and retry headers before the ordinary
error handling, including errors that arrive after HTTP 200 progress began.

If a connection failure, HTTP 502 or HTTP 504 ends a poll before its requested
wait, a warning names the observed duration and configured wait. Check the
proxy and HTTP timeout budgets. An intentional cancellation does not produce
this cutoff warning. These transport observations do not establish that a task
was delivered or authorize revoking its lease.

This backoff requires Python SDK 2.10.0 or later. Earlier packages use a fixed
one-second poll-error wait.

Workflow, activity and query pollers back off independently after failed polls,
including HTTP errors, rejected credentials and unreachable runtimes. The wait
before the *n*-th consecutive retry is `uniform(0, min(10, 0.25 * 2**(n - 1)))`
seconds. That is the shared full-jitter schedule with a 10-second cap, so a
poller recovers quickly once the runtime is back, and workers do not retry in
lockstep. A bounded retry delay advertised by the Server is still honoured,
including an HTTP `Retry-After` header (see
[Server failover and `Retry-After`](#server-failover-and-retry-after)). Any
successful poll, including an empty response, resets the schedule. Shutdown
interrupts the wait.

The first failure is logged as a warning immediately. An unchanged failure is
logged at most once per minute per poller. Once a poller has failed
continuously for 60 seconds, the outage is logged at ERROR level, then again
every 5 minutes while it lasts. A successful poll ends the outage, and the next
failure starts again with a warning.

Authentication and authorization refusals are the exception to that limit:
**every** poll answered with HTTP 401 (rejected authentication) or HTTP 403
(denied authorization) is logged at ERROR level, including refusals that come
before a later recovery. Check the worker credentials and their permissions.
The poller keeps retrying with the same backoff, so a worker survives a short
fault in a proxy or a token that is being changed.

**A token that stays refused stops the worker.** When the Server has refused one
kind of request for 5 minutes, `Worker.run()` logs an error and raises
`WorkerTokenRefused`, so the process ends with a non-zero exit code unless you
catch it.

- Each kind of request counts by itself: workflow polls, activity polls, query
  polls, completions, heartbeats and so on. A worker whose heartbeats are
  refused stops, even if its polls succeed.
- An answer that shows an accepted token starts the 5 minutes again for that
  kind. A 5xx answer or a lost connection changes nothing.
- The error names the request's route and the status. It never contains the
  token.
- A result or a completion that is refused meanwhile is sent again while the
  task's lease lasts.
- `Worker(..., refused_token_timeout=...)` changes the time, in seconds. `0`
  stops at the first refusal.

At startup, a 401 or 403 stops the worker at once (see below). Poll-error
metrics still count every failed poll, including failures whose warning is
suppressed.

Starting with Python SDK 2.10.0, warnings name the exception class and static
poll route even when an httpx exception has an empty message. Transport exception
messages are omitted because they can contain private request details. Server
refusals retain their status and bounded reason; authentication failures retain
their credential-safe summary. See [request outcomes and errors](metrics.md#request-outcomes-and-errors)
for local cancellation and transport retry behavior.

Typed capacity backpressure follows the Server's advertised retry delay.
Storage-admission failures retain their separate identity-preserving retry and
worker-stop behavior. Neither uses this generic poll-failure backoff.

### Startup while the runtime is unavailable

`Worker.run()` and `Worker.run_until()` also ride out a runtime that is warming
up or briefly unavailable while they register. Cluster discovery and
registration are repeated whole after a transient failure:

- a refused, reset or timed-out connection
- an HTTP 500, 502, 503 or 504 without a protocol `reason`, or with the
  Server's generic reason `server_error`, from an upstream proxy or a Server
  error such as a database failover
- a 503 whose reason is `storage_unavailable` or `backend_unavailable`
  (native Server answers every storage failure with this body)
- any 5xx or 429 that says `retryable: true`

Cluster discovery (`GET /api/cluster/info`) is a read with no side effects, so
any refused or failed connection, and any 5xx or 429 answer to it, counts as
transient unless the Server says `retryable: false`.

The wait before the *n*-th retry is `uniform(0, min(4, 0.25 * 2**(n - 1)))`
seconds. This is the backoff schedule shared by every Durable Workflow SDK.
Each retry logs a warning during the first minute. After 60 seconds the outage
is logged at ERROR level, then again every 5 minutes while it lasts, the same
escalation pollers use. Shutdown interrupts the wait.

After registration the worker uses the discovery it registered with. It does
not read cluster info again, so a later cluster-info outage cannot stop it.

Some failures are never retried:

- `retryable: false`
- a 5xx with any other typed `reason`
- HTTP 401 or 403
- any other 4xx protocol refusal
- an incompatible Server

For these, the worker logs `worker <id> stopping: registration failed with a
non-retryable error: ...` at error level, and `run()` raises the error.

### Activity outcomes through transient failures

An activity completion or failure report that hits one of the transient
failures listed above is sent again with the same backoff, as long as the
attempt's lease still covers the next wait. The lease is the renewed lease when
the Server supports activity lease renewal, and the claimed `lease_expires_at`
otherwise. A transient never turns a completion into a failure report.

When the lease cannot cover another wait, the worker stops resending and logs
`activity task <id> ... outcome not delivered after N transient failures ...:
its lease ran out` at error level. The Server then settles the attempt when its
lease expires.

A transient can hide an outcome the Server already committed. Native Server
answers the resend with `409` and this body:

```json
{"reason": "stale_attempt", "recorded": false, "outcome": "completed",
 "lease_owner": "<this worker>", "activity_status": "completed",
 "attempt_status": "completed", "task_status": "completed"}
```

The body also carries the same task and attempt IDs. That exact shape counts
as this worker's committed completion, so the activity is not run again and
no second outcome is recorded. Any other `stale_attempt` means the attempt is
closed. It is reported as such and never treated as success. After
registration, pollers keep the poll-failure backoff described above. Worker
heartbeats log a failure and try again at the next interval.

### Workflow-task completions through transient failures

A workflow-task completion that hits one of the transient failures listed
above is sent again with the same backoff while the task's `lease_expires_at`
still covers the next wait, or for up to 60 seconds when the task carries no
lease. Every resend is the same request: the same task ID, lease owner,
`workflow_task_attempt` and commands, so the Server fences it exactly like the
first send. A lease or attempt refusal of a resend (`task_not_leased`,
`lease_expired`, `workflow_task_attempt_mismatch` and the like) is never
reported as a workflow-task failure, so resending a completion that a
transient hid cannot turn it into a failure.

When the lease cannot cover another wait, the worker logs `workflow task <id>
completion not delivered after N transient failures ...: its lease ran out`
at error level and stops resending. The Server delivers the task again when
the lease expires. Other retryable completion failures, such as a 5xx with a
typed reason, keep the short budget of three attempts. Definitive 4xx refusals
are never resent.

### Backoff after a workflow-task fault

When the worker reports a workflow-task failure, for example a fenced
`payload_type_mismatch` fault, a Server that re-creates the task straight away
would let the same worker fault it again many times a second. The real
protection is a Server that delays the retried task for every worker. The
worker adds a bounded client-side guard on top of that.

After a fault, the worker holds the run's next workflow task for
`min(5 s, 1 s · 2^(n-1))` plus up to 10 % jitter before running it. `n` counts
the run's consecutive faults with the same failure reason and history
sequence. A fault with a different reason or sequence starts again at `n = 1`,
and so does a successful completion of one of the run's workflow tasks. A
waiting-for-history acknowledgement is not a fault.

- A held task uses one of the worker's `max_concurrent_workflow_tasks` slots,
  so a worker never holds more tasks than it has slots. Other tasks stay
  available to other workers.
- The worker renews the held task's lease until the task runs. Because the
  hold already has a slot, the task runs as soon as the hold ends.
- The cap is short on purpose. While a task is held, no other worker can take
  it. Once the hold ends the task runs, faults again if this worker still
  can't replay it, and the Server makes it available again, so a compatible
  worker gets a chance at the run every few seconds.
- If the lease renewal fails or the Server reports a cancellation request, the
  task runs straight away. A task still held at shutdown is left to its lease.

The worker logs each fault at warning level with the run ID, the count and the
hold. It tracks at most 4,096 runs and forgets a run 10 minutes after its last
fault. Poll and transport failures keep their own backoff, described above.

### Server failover and `Retry-After`

During a database failover a Server can answer HTTP 500 with reason
`server_error` (or without a reason), then HTTP 503, before it recovers. `Worker.run()` keeps running
through that sequence. Polls, registration, activity outcomes and
workflow-task completions all retry it as described above.

When a failed response carries a `Retry-After` header, in either the
delta-seconds form (`Retry-After: 5`) or the HTTP-date form, the worker waits
at least that long before the next attempt, capped at 60 seconds. The client
exposes the parsed value as `retry_after` on the raised error. The client's
own `TransportRetryPolicy` also honours the header between its quick
attempts, capped at its `max_backoff_seconds`.

### Activity heartbeats during a failover

`await activity.context().heartbeat(details)` and `heartbeat_sync(details)`
are not retried beyond the client's quick transport attempts. They run inside
your activity code, so a long hidden retry would block the activity. When a
transient failure from the list above outlasts those attempts, the call raises
`ActivityHeartbeatUnavailable`. Its `retry_after` is the Server's
`Retry-After` in seconds, or `None`, and its `cause` is the underlying error.
It subclasses `ServerError`, so existing `except ServerError` handlers still
catch it.

The heartbeat was not confirmed, but the attempt still holds its claim. The
activity can keep working, or wait and heartbeat again:

```python
import asyncio
import random

from durable_workflow import ActivityHeartbeatUnavailable, activity


async def heartbeat_through_outage(details: dict, *, attempts: int = 6) -> None:
    ctx = activity.context()
    delay = 0.5
    for attempt in range(1, attempts + 1):
        try:
            await ctx.heartbeat(details)
            return
        except ActivityHeartbeatUnavailable as outage:
            if attempt == attempts:
                raise
            wait = random.uniform(0, delay)
            await asyncio.sleep(max(wait, outage.retry_after or 0.0))
            delay = min(delay * 2, 8.0)


@activity.defn(name="export_rows")
async def export_rows(batch: list[str]) -> int:
    for index, row in enumerate(batch):
        await write_row(row)  # your application's work
        await heartbeat_through_outage({"row": index})
    return len(batch)
```

Keep the total wait well inside the activity's heartbeat timeout. After that
the Server times out the attempt, and the activity's retry policy applies. The
example re-raises on its last attempt, which fails this attempt. Only
transient failures raise `ActivityHeartbeatUnavailable`. Cancellation still
raises `ActivityCancelled`, a lost lease or closed attempt still raises
`ActivityWorkerLost`, and other refusals, such as a 4xx or a 5xx with a typed
reason, raise their usual errors. Don't retry those.

With cooperative cancellation enabled, a remote activity runs in a supervised
callback process. There a failed heartbeat abandons the claim instead, and the
error does not reach activity code.

## Changed arguments

`Worker(..., changed_arguments=...)` says what the worker does when a replay
gives a recorded activity or local activity other arguments than history has,
for example because a field of the workflow's input was renamed:

- `"off"` (the default) doesn't compare them.
- `"warn"` logs a warning once for each step of a run and goes on with the
  recorded result.
- `"block"` fails the workflow task with the reason `activity_identity_mismatch`.
  The Server then holds the run. Deploy workflow code that passes the recorded
  arguments, and repair the run.

The messages name the places that differ, such as `[0].amount`, and never the
values. Comparing needs the recorded arguments of each step, so a replay takes a
little longer and may fetch external payloads. Arguments that the worker can't
read are not compared. A changed signal to another workflow always fails the
task.

[Replay tests](testing.md#find-changed-arguments) compare arguments by default.
Use them to find a change before you deploy it.

## Lifecycle and shutdown

`Worker.run()` and `Worker.run_until()` register through the worker protocol
before polling. After registration succeeds, shutdown stops every poller and
waits for accepted work within the shared `shutdown_timeout` deadline before
removing that worker-plane registration. Work still running at the deadline is
cancelled. Calling `stop()` more than once shares the same shutdown operation
and result. No deregistration is sent if registration failed.

The final HTTP call and any recovery use the
original remaining shutdown budget. If Server advertises
`worker_deregistration_fencing`, Worker retains its registration token and uses
the fenced receipt endpoint. Matching transient responses and transport losses
can retry that same generation. A completed receipt can replay safely even if
a replacement now owns the worker ID. Authentication, malformed or mismatched
receipts, lost authority and expired receipts fail without retrying. Without
advertised fencing, Worker keeps one attempt through the legacy worker-plane
DELETE and does not replay an uncertain result. That legacy route has no
generation fence. Keep worker IDs unique to a process, and do not reuse an ID
until the prior worker has fully stopped.

If drain consumes the deadline, no late deregistration request is sent. A final
HTTP timeout or exhausted recovery raises `RuntimeError` and leaves removal
unconfirmed. The Server might have committed a request whose response was lost;
an exception is not proof that the registration still exists. Inspect the
runtime before taking an operator recovery action.

Cancelling an await cannot stop a running synchronous activity thread. Its
physical slot remains occupied until the callback returns, and a late return
does not submit a result after its await was cancelled. If the callback has
not stopped by the shared shutdown deadline, shutdown raises `RuntimeError`
and retains the registration. Python can keep the process alive while that
thread remains running. Configure callback I/O timeouts and a supervisor
termination policy; a timeout is not proof that an external side effect was
cancelled or that the worker stopped gracefully.

An external `stop()` also interrupts `run_until()`; the pending `run_until()`
call ends with `asyncio.CancelledError` after its accepted workflow or activity
work has drained or been cancelled. If an async poller, the query-poller thread,
or accepted work cannot be stopped, `stop()` raises `RuntimeError` and leaves
the registration active. Treat that as an incomplete shutdown requiring
operator attention rather than continuing as though the worker stopped cleanly.

A long-running process only needs `await worker.run()`. SIGTERM, which `docker
stop`, systemd and Kubernetes send, and Ctrl+C then do what `stop()` does: the
worker takes no new tasks, finishes the running ones for up to
`shutdown_timeout` seconds (30 by default), and `run()` returns. It repeats the
report of a finished activity until that time ends, and for at least 5 seconds. If
the Server never takes the report, `run()` raises an error that names the activity.

- **A second signal** ends the process at once.
- **Several workers** in one event loop all stop at the first signal.
- **A program that goes on** after `run()` has returned gets the signal again 10
  seconds later, with its usual effect.
- **Your own handler** for a signal, set before `run()`, stays in place. Call
  `worker.stop()` from it. The same holds for a worker on another thread, where
  Python delivers no signals.
- **Processes of cooperative activities** ignore the two signals, which Ctrl+C and
  systemd send to every process, and end with their worker.

Deregistration authentication, protocol, and HTTP failures are raised from
`stop()` and `run()`; a process must not treat those failures as a clean
shutdown. When a worker-loop error and deregistration both fail, the loop error
remains the raised exception and the deregistration error is available through
its `__cause__`.

The worker-plane cleanup operation is separate from
`Client.deregister_worker()`. That existing control-plane method remains an
operator management action for retiring or recovering worker records and is not
used by normal `Worker` shutdown.

`run_until(timeout=...)` includes Server discovery and registration in its
workflow wait budget. A timeout before startup finishes identifies the worker
and workflow in the error. A timeout after startup reports that the workflow
has not reached a terminal state. Neither timeout cancels the durable run.
A replacement worker can continue that same run.

When `stop()` is called during startup, it waits for registration to finish
before starting the shared drain deadline. Server can record a registration
before its reply reaches the SDK. A worker that never receives that reply has
not begun polling and becomes stale under the Server's heartbeat policy.
Use the existing workflow handle and queue when bringing up a replacement.

## Readiness and liveness

`Worker.status()` returns a read-only snapshot that separates readiness
(registered, every configured poller running, latest Server exchange of each
role succeeded) from liveness (event loop progressing, no poller exited, no
request outliving its bound). It performs no network I/O and can be called from
another thread. See [Worker readiness and liveness](../guides/worker-health.md)
for states, probe configuration and shutdown guidance.

::: durable_workflow.worker

::: durable_workflow.worker_status
