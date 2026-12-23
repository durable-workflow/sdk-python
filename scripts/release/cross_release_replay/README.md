# Cross-release replay

A running workflow has to survive the step from one SDK release to the next.
`replay.py` takes that step with real runs before a wheel is published.

1. A worker with the previous release runs on the Server that it was published
   with. It leaves one run open for each case in `fixture.py`, for example in a
   condition, in a group with one finished activity, or in a race that is
   decided. Some runs get their signal or update while no worker runs.
2. The Server is replaced by the one that the new release needs, with the same
   database.
3. A worker with the new release ends every run.
4. The new release replays every history offline, and the set that the previous
   release recorded for the
   [shared corpus](https://github.com/durable-workflow/.github/tree/main/conformance/cross-release-replay).
   All releases have to send the same commands. Options aren't compared,
   because an open step keeps its recorded ones.

In one more run, the script exchanges two recorded activity results while no
worker runs. The next worker and the offline replay have to report the same
shape mismatch.

## Run it

The `cross-release-replay` job in `.github/workflows/publish.yml` runs it for
every candidate, and `publish` needs the job. On your own machine you need
Docker, and Python 3.12 or later on Linux:

```sh
python -m build --wheel
python scripts/release/cross_release_replay/replay.py --revision "$(git rev-parse HEAD)"
```

`dist` must hold only this wheel. The result is in `cross-release-replay`, which
must not exist yet. The previous release is the closest lower one on PyPI. `DW_REPLAY_SERVER_IMAGE`
names another image for the new Server, to try one that isn't published.

## After publication

The tagged run keeps the candidate's set in the artifact
`cross-release-replay-<version>`.

1. Check that the wheel on PyPI has the SHA-256 in `artifact.artifact_sha256` of
   the set's `manifest.json`.
2. Add the set unchanged to `durable-workflow/.github` at
   `conformance/cross-release-replay/sets/python/durable-workflow/<version>/sqlite/`,
   and remove the set of the release before.
3. In `replay.py`, set `CORPUS_REVISION` to the merged commit and
   `PREVIOUS_SERVER` to `SERVER`.

Raise `FIXTURE_VERSION` when you change the workflow of a shared case.
