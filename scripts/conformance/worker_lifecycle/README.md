# Worker lifecycle qualification

These scripts produce the Python receipt for the shared
[worker lifecycle fixture](https://github.com/durable-workflow/.github/tree/6a0e1b21c558ef14ea3f81d8cd3ac66f1867955e/conformance/lifecycle)
and check it with that commit's `check_receipts.py`. The tuple is fixed:

| Part | Artifact |
| --- | --- |
| SDK | `durable-workflow==2.57.2` from PyPI, wheel `sha256:36951c5b2e71441c238c59c2a4e028ba6898c1d4809afe07ccc2dffcd13a92e7` ([`requirements.txt`](requirements.txt)), or with `--sdk-wheel` a candidate wheel built from this checkout over the same locked dependencies |
| Runtime | Native 3.58.0, `ghcr.io/durable-workflow/server@sha256:fed9099ad2d2afb8c91ba89d6915397df998f946259d12d254dcc7e2c92ee39f`, SQLite |
| Contract | `durable-workflow/.github` at `6a0e1b21c558ef14ea3f81d8cd3ac66f1867955e` |
| Harness image | `python@sha256:935c3c5b12357a7e10caa9c1e6ca5692344d97cf229832ef584be2cec9fc03df` (3.12.16) |

The harness first registers a probe activity worker and reads whether it
offered `activity_delivery_release_v1` and Native confirmed it. A worker that
negotiates provisional delivery (2.49.0 and later) never starts an attempt for
a held delivery, so it runs the provisional matrix: `shutdown_deregistration`
and `shutdown_expiry` give way to `shutdown_provisional_delivery` and
`shutdown_provisional_expiry`, and the receipt is validated with
`--provisional-matrix`. A worker that does not negotiate it (2.48.0 and
earlier) runs the original seven cells. A `--case` that does not match the
negotiation is refused. CI passes `--provisional-matrix` to `run.py` for both
the source candidate and the published release, so a worker that stops
negotiating provisional delivery fails the job instead of quietly running the
v1 cells.

The published release is the newest one on PyPI. It moves with the replay
corpus pin after each release (see
[After publication](../../release/cross_release_replay/README.md#after-publication)):
update `SDK` in [`run.py`](run.py), the `durable-workflow` line in
[`requirements.txt`](requirements.txt) (the wheel digest from
`.github/release-candidates/<version>.json`), `RELEASE_SOURCE` and
`BUDGET_SOURCES` in [`harness.py`](harness.py), this README, the CI job name
and the `CONFORMANCE.md` row. `tests/test_worker_lifecycle_qualification.py`
fails a release prep that would leave the pin behind the newest earlier
release.

## Running

The `worker-lifecycle` job in `.github/workflows/ci.yml` runs on every push
and pull request, once on a wheel built from the pushed source and once on the
published wheel. To run it locally, use Docker and any Python 3.10 or later:

```bash
git clone https://github.com/durable-workflow/.github lifecycle-contract
git -C lifecycle-contract checkout 6a0e1b21c558ef14ea3f81d8cd3ac66f1867955e
python scripts/conformance/worker_lifecycle/run.py \
  --contract-checkout lifecycle-contract --out <new directory> \
  [--sdk-wheel <durable_workflow-*-py3-none-any.whl built from this checkout>]
```

`--case <name>` runs and validates a focused subset. `--name-prefix` names the
two containers.

[`run.py`](run.py) refuses a contract checkout whose `HEAD` is not the pinned
commit. It starts Native with a disposable token and no published port. The
harness container shares only Native's network namespace, so the runtime is
reached at `127.0.0.1:8080`. It installs the wheel with `--require-hashes`
into a fresh virtual environment and runs [`harness.py`](harness.py). Both
containers use `--init` and CPU, memory and PID limits. They are removed by
exact name when the run ends. The validator then checks the receipt on the
host.

The output directory contains:

- `worker-lifecycle-receipt.json`, the receipt
- `validation.txt`, the validator's result
- `identity.json`, with the artifacts, source revision, runtime
  configuration and command
- `harness.log` and `logs/`, the harness output and each worker's stderr

The receipt holds synthetic identities and history record fields. It has no
credential, payload content or host path.

## How the cells are observed

Each cell uses a fresh task queue and workflow run. A workflow driver process
schedules one activity with `max_attempts: 2`, an immediate retry and no
non-retryable types. Activity workers run [`fixture.py`](fixture.py) under the
installed SDK and handle SIGTERM with `Worker.stop()`. Each one reaches Native
through its own recording proxy in the harness. The proxy can hold a poll reply
or a report, answer lease renewals with a transient 503, or stop forwarding
polls from a worker that must not take attempt two.

The harness is the only clock. Each timeline point is its own monotonic time
for one of these observations: a proxy exchange, a worker's stdout line, a
history read, an activity status read or a process exit. Attempt fences,
retries and terminal outcomes come from the run's history. A retryable failure
that the runtime retried is not a terminal outcome. Callback counts come from
the workers' callback lines and are kept apart from the history.

| Cell | What the harness does |
| --- | --- |
| `sigterm_drain` | Sends SIGTERM while the callback runs and a poll is open, then lets the callback finish. Counts polls that reach the proxy after the signal. |
| `shutdown_deregistration` | Holds the poll reply that carries the claim. Sends SIGTERM, releases the reply after the worker abandons the poll, then lets the fenced deregistration through. |
| `shutdown_expiry` | Holds the claim's reply and kills the worker. Observes the original fence close and requires a durable `lease_expired` retry for that attempt. If the first refusal is already `attempt_closed`, the retry history also establishes when the harness observed expiry. |
| `fenced_worker_release` | Answers renewals with 503 until the SDK stops its callback and releases the claim as `worker_lost`. `recorded` needs a 2xx reply and a `worker_lost` retry of the original attempt. |
| `stale_report` | Holds the original completion and answers renewals with 503 so the lease expires. Releases the held reports while attempt two runs and requires HTTP 409 `stale_attempt` receipts for the original fence. |
| `terminal_report` | Holds the failure report the handler selected, sends SIGTERM, then releases it. |
| `cancellation_latency` | Timestamps acceptance, a matching successful delivery reply on the workflow driver's proxy, and callback exit on one monotonic clock. Reads the original activity fence's status, then confirms the delivery and terminal outcome in history. |
| `shutdown_provisional_delivery` | Schedules a single-attempt activity and holds the poll reply that carries the reservation. Sends SIGTERM, then releases the reply to the worker's still-open poll once drain has started. Requires the release acknowledgement before the worker exits, no original callback, and a replacement that completes attempt one with one `ActivityStarted` and no retry. |
| `shutdown_provisional_expiry` | Holds the reservation's reply and kills the worker, so it neither admits nor releases. Native returns the delivery when its lease expires; the replacement completes attempt one with one `ActivityStarted` and no retry. |

Native's activity lease is set to 10 s (`DW_ACTIVITY_TASK_TIMEOUT=10`, default
300 s) so the expiry cells finish in seconds. A provisional reservation uses
the same lease. This is runtime configuration.
The SDK keeps its defaults and renews within the lease.

## Declared budgets

The validator accepts the budgets the runner declares. A source candidate's
receipt cites its own revision for the same values. Each one is a default of
the published SDK, which was built from source commit
[`808d133`](https://github.com/durable-workflow/sdk-python/tree/808d13350ea3d4a3dc14ea662fdea603917bf0ec).
The receipt's `run.budgets` repeats these citations, and
`tests/test_worker_lifecycle_qualification.py` fails if the SDK source stops
matching them.

| Budget | Value | Source |
| --- | --- | --- |
| SIGTERM drain (`shutdown_timeout`) | 30,000 ms | [`Worker(shutdown_timeout=30.0)`](https://github.com/durable-workflow/sdk-python/blob/808d13350ea3d4a3dc14ea662fdea603917bf0ec/src/durable_workflow/worker.py#L1930). This equals the fixture's `exit_limit_ms`. |
| `observation_interval_ms` | 1,000 ms | [`observe_ownership`](https://github.com/durable-workflow/sdk-python/blob/808d13350ea3d4a3dc14ea662fdea603917bf0ec/src/durable_workflow/worker.py#L4981-L4984) checks the remote claim every 1.0 s. |
| `observation_request_timeout_ms` | 5,000 ms | [`Client.activity_task_status`](https://github.com/durable-workflow/sdk-python/blob/808d13350ea3d4a3dc14ea662fdea603917bf0ec/src/durable_workflow/client.py#L8886-L8889) bounds each observation at 5.0 s. |
| `callback_cleanup_timeout_ms` | 5,000 ms | [`SupervisedCallback.stop`](https://github.com/durable-workflow/sdk-python/blob/808d13350ea3d4a3dc14ea662fdea603917bf0ec/src/durable_workflow/_activity_process.py#L370-L380) waits 5.0 s for the stopped callback. |

The cancellation cell's callback-stop limit is their sum, 11,000 ms, from
canonical delivery. Request acceptance to delivery is recorded in the same
timeline and is not held to that limit.
