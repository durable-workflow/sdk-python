# Contributing

Run Ruff, mypy, and focused pytest coverage for changed code:

```bash
pip install -e '.[dev]'
ruff check src/ tests/
mypy src/durable_workflow/
pytest tests/ -m "not integration"
```

The integration tests need Docker. They run against the Server image that
`docker-compose.test.yml` pins:

```bash
export COMPOSE_PROJECT_NAME=sdk-python-local
docker compose -f docker-compose.test.yml up -d --wait
SERVER_PORT=$(docker compose -f docker-compose.test.yml port server 8080 | sed 's/.*://')
DURABLE_WORKFLOW_SERVER_URL="http://127.0.0.1:$SERVER_PORT" DURABLE_WORKFLOW_AUTH_TOKEN=test-token pytest tests/integration/ -v
docker compose -f docker-compose.test.yml down -v
```

The TLS tests use the OpenSSL CLI to create a throwaway private CA and run a
local HTTPS endpoint. Install `openssl` to run those controls locally; the
supported-version CI requires it before running tests.

Replay and payload-codec fixes also follow the organization
[regression-corpus contract](https://github.com/durable-workflow/.github/tree/main/regression-corpus).
Put minimal replay histories in the existing golden-history format when
possible, or use `tests/fixtures/replay_regressions/`. Put shared wire evidence
in `tests/fixtures/codec_regressions/` and copy it to every applicable official
binding.

Fixtures preserve the value and type, framing, and stable failure policy.
A recorded replay case may never be changed. It's removed, whole, when the release
that recorded it is older than the previous release. If a decision changes what it
holds, remove it or record it again under a new name, whatever its age, and name the
change in the changelog. A change to the replay
passes if every recorded history still replays as recorded. If you remove a case in
the same change, or change a result on purpose, add a new one. Codec cases stay. A
new fixture can replace an older one with a `supersedes` identity. Run:

```bash
python scripts/ci/validate-regression-corpus.py --base-ref <target>
```

## Reviewed package publication

Build a release candidate without publishing:

```bash
gh workflow run publish.yml --ref <release-branch> -f publish=false
```

Before tagging, obtain Security review of that run's exact wheel and sdist and
qualify the installed candidate against the selected published Server. Record
the reviewed producer in `.github/release-candidates/<version>.json`, using the
closed `sdk-python.reviewed-release/v1` schema checked by
`.github/scripts/promote_release.py`: version, source commit/tree, run ID and
attempt, raw `dist-handoff.tar` artifact ID/SHA256, and the wheel/sdist filename
to SHA256 map. The approval file itself receives normal PR/Security review.

The final tag may differ from the reviewed build's source only by adding that
approval file. Any other source or workflow change requires a new build and
review. Tagged publication checks the successful same-repository producer and
promotes its exact distribution bytes through the existing protected handoff;
it does not rebuild them. After package checks and smoke execution, the handoff
step rechecks both files against digests captured before that execution.
Missing, expired, changed or unreviewed artifacts
refuse publication before upload. Finish registry installation and stable
portal readback after publication.

### Cross-release replay gate

Both the build-only run and the tagged run include the credential-free
`cross-release-replay` job, and `publish` needs it. A worker with the previous
release leaves runs open on its Server, the Server is updated, and the candidate
ends them. A build-only run that fails the gate does not conclude successfully,
so it cannot be recorded as a reviewed release. See
[`scripts/release/cross_release_replay/README.md`](scripts/release/cross_release_replay/README.md),
also for what to update after a release.
