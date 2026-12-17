# Python SDK platform conformance

The `durable_workflow` Python SDK participates in the platform
conformance suite specified in
[`workflow/docs/architecture/platform-conformance-suite.md`](https://github.com/durable-workflow/workflow/blob/main/docs/architecture/platform-conformance-suite.md)
and mirrored by `Workflow\V2\Support\PlatformConformanceSuite`. This
document is the per-repo claim: it lists the conformance targets the
SDK claims, the fixtures it serves, and the release gate that blocks
publication when conformance is broken.

## Claimed targets

The Python SDK claims two targets from the suite's matrix:

- `official_sdk` — first-party SDK distributed by the project. Implements
  `worker_protocol` (worker side), `history_event_wire_formats`
  (replay), and `official_sdks` (own row in the surface stability
  contract).
- `worker_protocol_implementation` — worker plane and frozen history
  event replay.

## Fixture and runtime scenario sources

| Category | Source path | Status |
| --- | --- | --- |
| `control_plane_request_response` | `tests/fixtures/control-plane/` | stable request/response contract coverage |
| `signal_query_runtime_contract` | `tests/test_signals.py`, `tests/test_queries.py`, `tests/test_worker.py` and the public scenario manifest at <https://durable-workflow.com/platform-conformance/signal-query-runtime-scenarios.json> | stable, parity-shared with PHP worker, CLI, and server routes |
| `search_attribute_runtime_contract` | public scenario manifest at <https://durable-workflow.com/platform-conformance/search-attribute-runtime-scenarios.json> | stable, parity-shared with PHP worker, CLI, Waterline, and server query behavior |
| `namespace_runtime_contract` | public scenario manifest at <https://durable-workflow.com/platform-conformance/namespace-runtime-scenarios.json> | stable coverage for namespace isolation and SDK namespace selection |
| `child_workflow_runtime_contract` | public scenario manifest at <https://durable-workflow.com/platform-conformance/child-workflow-runtime-scenarios.json> | stable, parity-shared with PHP worker and server child-workflow runtime behavior |
| `saga_runtime_contract` | public scenario manifest at <https://durable-workflow.com/platform-conformance/saga-runtime-scenarios.json> | stable, parity-shared with PHP workflow compensation, cross-language activities, replay, CLI, and Waterline visibility |
| `worker_versioning_runtime_contract` | public scenario manifest at <https://durable-workflow.com/platform-conformance/worker-versioning-runtime-scenarios.json> | stable, parity-shared with PHP workers, CLI, Waterline, and server worker routing behavior |
| `runtime_external_payload_transport` | `tests/test_runtime_external_payload_transport.py` and `durable-workflow-python-conformance --manifest` | release-blocking published-artifact proof for inline/externalized cross-language round trips on standalone Server and isolated Cloud |
| `worker_task_lifecycle` | `tests/fixtures/external-task-input/`, `tests/fixtures/external-task-result/` | stable |
| `worker_shutdown_lifecycle` | `scripts/conformance/worker_lifecycle/` and the `worker-lifecycle` CI job | the source candidate and published 2.51.0 on Native 3.58.0, both on the provisional matrix (`--provisional-matrix`), validated against the shared [worker lifecycle fixture](https://github.com/durable-workflow/.github/tree/6a0e1b21c558ef14ea3f81d8cd3ac66f1867955e/conformance/lifecycle) |
| `history_replay_bundles` | `tests/fixtures/golden_history/` and the public replay scenario manifest at <https://durable-workflow.com/platform-conformance/replay-runtime-scenarios.json> | stable, parity-shared with `workflow` golden bundles and the full runtime replay scenario matrix |

The fixtures in this repo are exercised today by:

- `tests/test_control_plane_parity_fixtures.py`
- `tests/test_history_event_contract.py`
- `tests/test_signals.py`
- `tests/test_queries.py`
- `tests/test_worker.py`
- `tests/test_replay.py`
- `tests/test_golden_history_replay.py`
- `durable-workflow-python-conformance --manifest`

These per-repo gates enforce the SDK contract, while the public conformance
harness exercises cross-SDK behavior against published artifacts.

## Published-artifact Python parity contract

The package ships a machine-readable contract in
`durable_workflow.python_conformance` and exposes it through the
`durable-workflow-python-conformance` console script. Host conformance
runners use this contract to distinguish a Python worker smoke test from
the full published-artifact property.

Host runners should collect their published-artifact observations into the
host-evidence shape exposed by:

```bash
durable-workflow-python-conformance --host-evidence --pretty
durable-workflow-python-conformance --compose host-evidence.json --pretty > python-conformance-result.json
durable-workflow-python-conformance --evaluate python-conformance-result.json --pretty
```

The composer materializes one row for every required scenario and capability.
Rows with no recorded evidence are emitted as `not_covered`, preserving a
non-passing result with focused gate failures instead of letting smoke-only
evidence look complete.
Runner-native aliases such as `scenarioEvidence`, `capabilityResults`,
`officialCli`, `firstUserFlow`, `traces`, and `languageNeutralityAudit` are
accepted as input to the composer; they are normalized into the canonical
result fields before evaluation. Scenario and capability IDs may use the
canonical snake_case names or the runbook-style hyphenated names such as
`server-up`, `python-worker-connects`, and `result-returned`.
Nested runner tables such as `capabilityTable.rows`, resolved artifact/source
fields, boolean `passed` cells, nested `protocolTraces.controlPlane` /
`protocolTraces.workerProtocol` captures, and no-PHP audit check aliases are
also normalized before evaluation.
For CLI result-path evidence, host runners should use the actual published
CLI surfaces that return terminal workflow output: `workflow:start --wait`,
`workflow:describe`, or `workflow:show-run --follow`.

The result gate requires one result for every scenario below, all marked
`pass`, before the Python SDK conformance property can pass:

- `published_artifact_install_only`
- `official_cli_install_start_result_path`
- `cold_first_user_setup`
- `python_worker_registration`
- `activity_backed_workflow_execution`
- `workflow_result_surface`
- `worker_restart_activity_and_signal_state`
- `runtime_external_payload_round_trips`
- `protocol_trace_capture`
- `php_assumption_audit`
- `capability_table_complete`

A passing result must also record concrete artifact versions for
`server`, `cli`, `sdk-python`, `workflow`, and `waterline`; run
timestamps; protocol traces; a no-PHP-assumption audit; and the complete
capability table. Any omitted scenario, placeholder artifact version,
runner-blocked cell, unsupported public surface, or non-pass scenario
without linked findings is nonconforming.

The runtime external-payload row requires both inline and externalized values
to round-trip across languages against published standalone Server and
isolated Cloud artifacts. Evidence must show ordinary runtime credentials and
the absence of SDK-side provider configuration; a source-checkout smoke or a
single-environment pass does not satisfy it.

The [published platform suite manifest](https://durable-workflow.com/platform-conformance-contract.json)
defines the current suite version and the complete required fixture categories
for each target. The table above identifies selected Python coverage.

## Release checks

The shared suite requires a signed harness result for a release that publishes
a compatibility claim. The result covers `official_sdk` and
`worker_protocol_implementation`, uses the suite version under test and records
the outcome as `full` or `provisional`. Release reviewers confirm that result
before tagging and the GitHub release attaches it. A `nonconforming` result
blocks that release. See the [suite's release gates](https://durable-workflow.com/platform-conformance-contract.json).

In this repository, [source CI](.github/workflows/ci.yml) runs the Python test
matrix, including the history event contract and golden history replay tests.
The following command runs those two suites after you install the development
dependencies.

```bash
python -m pytest tests/test_history_event_contract.py tests/test_golden_history_replay.py
```

The [publication workflow](.github/workflows/publish.yml) requires the build and
`cross-release-replay` jobs before uploading to PyPI. The replay job compares the
candidate wheel with the nearest eligible stable PyPI wheel, using offline replay
and restarted workers against the pinned Native runtime. It retains the
candidate's history set and comparison evidence for the next release. See the
[replay gate runbook](scripts/release/cross_release_replay/README.md) for the
local command and corpus update.

## SDK neutrality posture

Python is the highest-value non-PHP first-party SDK and is treated as a
`priority` posture under the platform-wide SDK neutrality contract
(schema `durable-workflow.v2.sdk-neutrality.contract`, mirrored at
[`/sdk-neutrality-contract.json`](https://durable-workflow.com/sdk-neutrality-contract.json)
on the docs site). The contract's purpose is to keep public Durable
contracts implementable in any language without protocol redesign;
this SDK exists in part to validate that the worker protocol, control
plane, and replay fixtures behave the same way outside PHP.

Concretely, that means this SDK never persists Python-only state
across a public boundary: no `pickle`, no Python-only exception class
matching, no `__qualname__` leaking into the wire format. Failure
shapes use stable string codes; workflow, activity, child-workflow,
and exception types are identified by registered string names; replay
fixtures under `tests/fixtures/golden_history/` are JSON conforming to
the published `history_event_payloads` and `replay_bundle` JSON
Schemas. Any new test fixture or public helper added to this SDK that
would only round-trip through Python is a contract violation, even if
no test in this repo notices.

## Cross-references

- Authority spec: `workflow/docs/architecture/platform-conformance-suite.md`
- Authority manifest class: `Workflow\V2\Support\PlatformConformanceSuite`
  (PHP, mirrored in `static/platform-conformance-contract.json` on the
  docs site for language-neutral access)
- SDK neutrality authority:
  `workflow/docs/architecture/sdk-neutrality.md`, manifest class
  `Workflow\V2\Support\SdkNeutralityContract`, public docs page at
  <https://durable-workflow.com/docs/2.0/sdk-neutrality/>
- Public conformance docs page:
  <https://durable-workflow.com/docs/2.0/platform-conformance/>
- Public static suite manifest:
  <https://durable-workflow.com/platform-conformance-contract.json>
- Signal/query runtime scenarios:
  <https://durable-workflow.com/platform-conformance/signal-query-runtime-scenarios.json>
- Search-attribute runtime scenarios:
  <https://durable-workflow.com/platform-conformance/search-attribute-runtime-scenarios.json>
- Replay runtime scenarios:
  <https://durable-workflow.com/platform-conformance/replay-runtime-scenarios.json>
- Namespace runtime scenarios:
  <https://durable-workflow.com/platform-conformance/namespace-runtime-scenarios.json>
- Child workflow runtime scenarios:
  <https://durable-workflow.com/platform-conformance/child-workflow-runtime-scenarios.json>
- Saga runtime scenarios:
  <https://durable-workflow.com/platform-conformance/saga-runtime-scenarios.json>
- Worker-versioning runtime scenarios:
  <https://durable-workflow.com/platform-conformance/worker-versioning-runtime-scenarios.json>
- Compatibility authority:
  <https://durable-workflow.com/docs/2.0/compatibility/>
- Existing per-repo gates: `tests/test_control_plane_parity_fixtures.py` and
  `tests/test_history_event_contract.py`.
