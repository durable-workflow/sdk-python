# Worker lifecycle qualification

These scripts produce the Python receipt for the shared
[worker lifecycle fixture](https://github.com/durable-workflow/.github/tree/fe82fd46f1c8b10652d28a1e067d2f2a67995631/conformance/lifecycle)
and check it with that commit's `check_receipts.py`. The tuple is fixed:

| Part | Artifact |
| --- | --- |
| SDK | `durable-workflow==2.44.0` from PyPI, wheel `sha256:d9a12a5ad6d5db0d62a1d4ad8da8d1cd42f2a244c6f0df52ce81c7200a6df1a4` ([`requirements.txt`](requirements.txt)) |
| Runtime | Native 3.53.0, `durableworkflow/server@sha256:99ade010fea78b0d7110270597c0546fd6b257d8e315f0aa684114c27c1925c8`, SQLite |
| Contract | `durable-workflow/.github` at `fe82fd46f1c8b10652d28a1e067d2f2a67995631` |
| Harness image | `python@sha256:935c3c5b12357a7e10caa9c1e6ca5692344d97cf229832ef584be2cec9fc03df` (3.12.16) |

## Running

The `worker-lifecycle` job in `.github/workflows/ci.yml` runs on every push
and pull request. To run it locally, use Docker and any Python 3.10 or later:

```bash
git clone https://github.com/durable-workflow/.github lifecycle-contract
git -C lifecycle-contract checkout fe82fd46f1c8b10652d28a1e067d2f2a67995631
python scripts/conformance/worker_lifecycle/run.py \
  --contract-checkout lifecycle-contract --out <new directory>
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

Native's activity lease is set to 10 s (`DW_ACTIVITY_TASK_TIMEOUT=10`, default
300 s) so the expiry cells finish in seconds. This is runtime configuration.
The SDK keeps its defaults and renews within the lease.

## Declared budgets

The validator accepts the budgets the runner declares. Each one is a default of
the published SDK, which was built from source commit
[`0ae711f`](https://github.com/durable-workflow/sdk-python/tree/0ae711fc672590431bb1c80774ce42b8ae3c09d8).
The receipt's `run.budgets` repeats these citations, and
`tests/test_worker_lifecycle_qualification.py` fails if the SDK source stops
matching them.

| Budget | Value | Source |
| --- | --- | --- |
| SIGTERM drain (`shutdown_timeout`) | 30,000 ms | [`Worker(shutdown_timeout=30.0)`](https://github.com/durable-workflow/sdk-python/blob/0ae711fc672590431bb1c80774ce42b8ae3c09d8/src/durable_workflow/worker.py#L1735). This equals the fixture's `exit_limit_ms`. |
| `observation_interval_ms` | 1,000 ms | [`observe_ownership`](https://github.com/durable-workflow/sdk-python/blob/0ae711fc672590431bb1c80774ce42b8ae3c09d8/src/durable_workflow/worker.py#L4335-L4338) checks the remote claim every 1.0 s. |
| `observation_request_timeout_ms` | 5,000 ms | [`Client.activity_task_status`](https://github.com/durable-workflow/sdk-python/blob/0ae711fc672590431bb1c80774ce42b8ae3c09d8/src/durable_workflow/client.py#L7871-L7874) bounds each observation at 5.0 s. |
| `callback_cleanup_timeout_ms` | 5,000 ms | [`SupervisedCallback.stop`](https://github.com/durable-workflow/sdk-python/blob/0ae711fc672590431bb1c80774ce42b8ae3c09d8/src/durable_workflow/_activity_process.py#L362-L372) waits 5.0 s for the stopped callback. |

The cancellation cell's callback-stop limit is their sum, 11,000 ms, from
canonical delivery. Request acceptance to delivery is recorded in the same
timeline and is not held to that limit.
