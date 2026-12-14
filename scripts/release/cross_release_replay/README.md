# Cross-release replay gate

This gate implements the Python slice of the
[cross-release replay contract](https://github.com/durable-workflow/.github/blob/main/conformance/cross-release-replay/README.md).
Before a wheel can be published, it must replay the previous release's
histories, and the previous release must replay the candidate's histories.

## What runs

The `cross-release-replay` job in `.github/workflows/publish.yml` runs after
`build`, and `publish` needs it. It has no publication credential. The job:

1. Fetches `durable-workflow/.github` at the full commit in
   [`corpus.json`](corpus.json), without credentials. `qualify.py` refuses a
   corpus whose `HEAD` is not that commit or whose corpus files have changed.
   The corpus is never read from a branch.
2. Extracts the candidate wheel from the build job's `dist-handoff.tar` after
   checking the artifact digest.
3. Resolves the predecessor on PyPI. It is the closest lower stable release
   by PEP 440 order. Yanked releases, pre-releases and dev releases are
   excluded. The job downloads that exact wheel and checks it against the
   PyPI digest and the retained set at
   `sets/python/durable-workflow/<version>/sqlite/` in the corpus. A missing
   or inconsistent set fails the gate.
4. Installs each wheel into its own virtual environment with the
   hash-locked [`requirements.txt`](requirements.txt). It then runs
   [`run.py`](run.py) against Native 3.35.0
   (`sha256:c23dd7b7e288fab2c69d04e6e837998d3f4684e4140a02247d8db16aa5097ec0`)
   on loopback.

`run.py` drives [`fixture.py`](fixture.py) under each environment's
interpreter. The fixture defines one workflow per contract case. Each one
follows the Python golden-history scenario for its family, then waits for the
`resume` signal (the checkpoint) and schedules one more activity before it
completes.

The comparison covers the following:

- **Retained histories.** The candidate replays each retained predecessor
  export offline. Each post-checkpoint decision must equal the retained
  record. The candidate also replays the retained reorder control.
- **Fresh recordings in both directions.** Each release records every case
  on Native. The predecessor's recording must equal its retained set. The
  other release replays each export offline and must author the same
  post-checkpoint decisions and terminal result.
- **Restart in both directions.** Each release drives every case to its
  persisted checkpoint and stops its worker. A fresh worker process from the
  other release then completes the same run. The persisted prefix must be
  unchanged, and the whole decision record must equal the uninterrupted
  recording.
- **Reorder control.** The second activity completion is delivered at the
  first command position. Both offline replay and a replacement worker (on
  its first delivery of the checkpointed run) must report this four-field
  diagnostic:

  ```json
  {
    "type": "workflow_history_shape_mismatch",
    "history_sequence": 6,
    "recorded": "schedule_activity",
    "replayed": "start_timer"
  }
  ```

  The persisted run must keep its recorded prefix.

Decision records hold only authored fields: command type, workflow command
sequence, and the typed `authored` values from the contract schema. Payloads
are compared as canonical Avro `{codec, blob}`. Generated identities and
timestamps, which are the contract's normalized fields, never enter a record.
The condition-wait resolution clock policy is task-scoped completion metadata
that offline replay does not author, so records leave it out.

## Fixture changes

The workflow definitions, activity results and inputs in `fixture.py` are part
of the recorded sets. Changing any of them is a new fixture version. During
the transition, the gate runs the original comparison with the retained
predecessor's original fixture and Native image. It then compares the same
two SDK wheels on the new fixture and its published Native image. The release
evidence records both comparisons, and the gate retains the candidate's set
from the new fixture only. Subsequent releases compare against that set
directly. See the [shared fixture transition rules](https://github.com/durable-workflow/.github/blob/main/conformance/cross-release-replay/README.md#fixture-transitions).

## After publication

The gate uploads the candidate's set as the `cross-release-replay-<version>`
artifact of the tagged publish run. After PyPI serves the release, the SDK
owner does the following:

1. Confirms that the PyPI wheel SHA-256 equals `artifact.artifact_sha256` in
   the artifact's set manifest.
2. Commits the set unchanged to `durable-workflow/.github` at
   `conformance/cross-release-replay/sets/python/durable-workflow/<version>/sqlite/`.
   Published sets are immutable.
3. Updates `commit` in [`corpus.json`](corpus.json) to the merged `.github`
   commit that contains the set, so that the next release gate can find its
   predecessor.
4. In the same pull request, moves the published worker lifecycle cell to the
   new release, as described in
   [`scripts/conformance/worker_lifecycle/README.md`](../../conformance/worker_lifecycle/README.md).
   Preparing the next release fails its tests until this is done.

## Running locally

Use Python 3.12, Docker, and an environment with
`orchestrator-requirements.txt` installed:

```bash
python scripts/release/cross_release_replay/qualify.py \
  --wheel dist/durable_workflow-<version>-py3-none-any.whl \
  --checksum <sha256 of that wheel> \
  --revision <source commit> \
  --out <new directory>
```

`--registry-version <version>` replaces `--wheel` and `--checksum` to
qualify an exact published PyPI release against its retained predecessor.
Use it to record a release that was published before its own gate ran. The
first sets for a package also add `--predecessor-revision <commit>`. That
mode qualifies the release against a predecessor that has no retained set
and writes both sets. The predecessor set has a null predecessor.

To use an existing `durable-workflow/.github` checkout instead of fetching,
pass `--corpus-checkout <path>`. Its `HEAD` must still be the pinned commit.
