# Payload decode-recovery qualification

These scripts run the five cases of the shared
[payload decode-recovery fixture](https://github.com/durable-workflow/.github/blob/main/conformance/payloads/payload-decode-recovery-v1.json)
(durable-workflow/.github#534, #561) live, with the published Python SDK and a
published Native image. They are the installed evidence for
[sdk-python#446](https://github.com/durable-workflow/sdk-python/issues/446).
The tuple is fixed:

| Part | Artifact |
| --- | --- |
| SDK | `durable-workflow==2.44.0` from PyPI, wheel `sha256:d9a12a5ad6d5db0d62a1d4ad8da8d1cd42f2a244c6f0df52ce81c7200a6df1a4` ([`requirements.txt`](requirements.txt)) |
| Runtime | Native 3.53.0, `ghcr.io/durable-workflow/server@sha256:99ade010fea78b0d7110270597c0546fd6b257d8e315f0aa684114c27c1925c8`, SQLite |
| Harness image | `python@sha256:935c3c5b12357a7e10caa9c1e6ca5692344d97cf229832ef584be2cec9fc03df` (3.12.16) |

## Running

Use Docker and any Python 3.10 or later:

```bash
python scripts/conformance/decode_recovery/run.py --out <new directory>
```

`--case <name>` runs a focused subset. `--name-prefix` names the two
containers. The run takes about five minutes and is not part of CI.

[`run.py`](run.py) starts Native with a disposable token and no published
port. The harness container shares only Native's network namespace and one
disposable directory that Native uses as its local external payload store. It
installs the wheel with `--require-hashes` into a fresh virtual environment and
runs [`harness.py`](harness.py). Both containers are removed by exact name.

The output directory contains `decode-recovery-receipt.json`, `identity.json`
(artifacts, source revision, runtime configuration and command),
`harness.log` and `native.log`. The receipt holds synthetic identities and
history positions, not credentials or host paths.

## What each case checks

| Case | Undecodable event | Incompatible binding | Repair |
| --- | --- | --- | --- |
| `activity_result` | `ActivityCompleted` | `result_type=int` for a map | compatible worker |
| `signal_input` | `SignalReceived` | typed signal handler taking `int` for a map | compatible worker |
| `update_input` | `UpdateAccepted` of an update already accepted and completed | typed update input `Value: dict[str, str]` for a long | compatible worker |
| `child_result` | `ChildRunCompleted` | `result_type=int` for a map | compatible worker |
| `external_payload` | `ActivityCompleted` whose stored object was replaced by 40 bytes with another SHA-256 | none | restore the object |

A case passes when:

- two workflow-task faults are reported on distinct tasks with reason
  `payload_type_mismatch`, `failure.sequence` equal to the history position of
  the undecodable event, and codec error `value_kind_mismatch` (or
  `external_payload_integrity_mismatch` for the altered object);
- run describe shows `workflow_task_retry.consecutive_fault_count` 1 then 2,
  the second attempt is not claimed before the first retry's `available_at`,
  which is at least one second after the report;
- resubmitting the first fault on its obsolete fence returns 409
  `task_not_leased` and is not recorded;
- the run stays open and its committed history is identical before and after
  each fault;
- a compatible worker (or the restored object) completes the same run with the
  original result and without repeating the settled activity, child or update;
- the completed run's recorded history replays offline with the compatible
  code, and the incompatible code refuses it with `PayloadTypeMismatch` at the
  same history position.

## Python-specific notes

- Python waits for a signal with a typed handler and a condition, so the
  signal case uses `wait_condition`.
- The update case accepts and completes the update on a compatible worker,
  then lets the timer fire so the incompatible worker cold-replays the
  recorded `UpdateAccepted`.
- Python 2.44.0 cannot infer the start input from Native 3.53.0's
  `WorkflowStarted` event, which carries it in `command.payload`, so offline
  replay passes the recorded input explicitly.
