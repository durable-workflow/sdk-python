"""Contract checks for the cross-release replay release gate (#443).

The live gate needs Docker, Native and two installed wheels, so it runs in
``publish.yml``. These tests pin the parts that decide pass or fail: the
registry predecessor, the corpus pin, the canonical decision record and the
reorder control's four-field report.
"""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from copy import deepcopy
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
import yaml

from durable_workflow.errors import NonDeterministicReplayError

ROOT = Path(__file__).resolve().parents[1]
GATE = ROOT / "scripts" / "release" / "cross_release_replay"
PUBLISH = ROOT / ".github" / "workflows" / "publish.yml"
AVRO = {"codec": "avro", "blob": "wwHioz3/VYAiNwoSaGVsbG8gQWRh"}
OTHER = {"codec": "avro", "blob": "wwHioz3/VYAiNwoMc2Vjb25k"}


def load(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(f"cross_release_{name}", GATE / f"{name}.py")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


run = load("run")
qualify = load("qualify")
fixture = load("fixture")


def wheel(version: str, *, yanked: bool = False) -> list[dict[str, Any]]:
    return [{
        "packagetype": "bdist_wheel", "filename": f"durable_workflow-{version}-py3-none-any.whl",
        "digests": {"sha256": "a" * 64}, "yanked": yanked,
        "url": f"https://files.pythonhosted.org/packages/durable_workflow-{version}-py3-none-any.whl",
    }]


def test_predecessor_is_the_closest_lower_stable_unyanked_release_in_pep440_order() -> None:
    releases = {
        "2.9.1": wheel("2.9.1"), "2.10.0": wheel("2.10.0"), "2.10.1": wheel("2.10.1", yanked=True),
        "2.11.0rc1": wheel("2.11.0rc1"), "2.11.0": wheel("2.11.0"), "2.12.0": wheel("2.12.0"),
        "2.10.2": [],
    }
    assert qualify.registry_predecessor("2.11.0", releases)["artifact"] == {
        "registry": "pypi", "package": "durable-workflow", "version": "2.10.0", "artifact_sha256": "a" * 64,
    }
    assert qualify.registry_predecessor("2.10.0", releases)["artifact"]["version"] == "2.9.1"
    with pytest.raises(RuntimeError, match="no eligible published predecessor"):
        qualify.registry_predecessor("2.9.1", releases)


def test_predecessor_needs_one_universal_wheel_with_a_digest() -> None:
    releases = {"2.0.0": [{**wheel("2.0.0")[0], "digests": {}}]}
    with pytest.raises(RuntimeError, match="no single wheel"):
        qualify.registry_predecessor("2.1.0", releases)


def git(repository: Path, *args: str) -> str:
    return subprocess.check_output(["git", "-C", str(repository), *args], text=True).strip()


@pytest.fixture
def corpus(tmp_path: Path) -> tuple[Path, str]:
    repository = tmp_path / "dotgithub"
    (repository / "conformance" / "cross-release-replay").mkdir(parents=True)
    (repository / "conformance" / "cross-release-replay" / "manifest.json").write_text("{}")
    git(repository, "init", "-q")
    git(repository, "add", ".")
    git(repository, "-c", "user.name=Gate test", "-c", "user.email=gate@example.invalid", "commit", "-qm", "corpus")
    return repository, git(repository, "rev-parse", "HEAD")


def pin(tmp_path: Path, commit: str, **changes: str) -> Path:
    path = tmp_path / "corpus.json"
    path.write_text(json.dumps({
        "repository": "durable-workflow/.github", "commit": commit, "path": "conformance/cross-release-replay",
        **changes,
    }))
    return path


def test_the_corpus_is_read_only_at_the_exact_pinned_commit(tmp_path: Path, corpus: tuple[Path, str]) -> None:
    repository, commit = corpus
    assert qualify.pinned_corpus(repository, pin(tmp_path, commit)) == repository / "conformance/cross-release-replay"


@pytest.mark.parametrize("ref", ["main", "refs/heads/main", "62a69df", "0" * 40])
def test_an_unpinned_or_mismatched_corpus_ref_fails_the_gate(
    tmp_path: Path, corpus: tuple[Path, str], ref: str,
) -> None:
    repository, _ = corpus
    pinned = pin(tmp_path, ref)
    with pytest.raises(RuntimeError, match="full durable-workflow/.github commit|is not the pinned"):
        qualify.pinned_corpus(repository, pinned)


def test_a_modified_corpus_checkout_fails_the_gate(tmp_path: Path, corpus: tuple[Path, str]) -> None:
    repository, commit = corpus
    (repository / "conformance" / "cross-release-replay" / "manifest.json").write_text('{"changed": true}')
    pinned = pin(tmp_path, commit)
    with pytest.raises(RuntimeError, match="differs from the pinned commit"):
        qualify.pinned_corpus(repository, pinned)


def test_a_moved_corpus_checkout_fails_the_gate(tmp_path: Path, corpus: tuple[Path, str]) -> None:
    repository, commit = corpus
    (repository / "conformance" / "cross-release-replay" / "manifest.json").write_text('{"changed": true}')
    git(repository, "-c", "user.name=Gate test", "-c", "user.email=gate@example.invalid",
        "commit", "-qam", "moved")
    pinned = pin(tmp_path, commit)
    with pytest.raises(RuntimeError, match="is not the pinned"):
        qualify.pinned_corpus(repository, pinned)


def test_a_pin_for_another_corpus_path_fails_the_gate(tmp_path: Path, corpus: tuple[Path, str]) -> None:
    repository, commit = corpus
    pinned = pin(tmp_path, commit, path="conformance")
    with pytest.raises(RuntimeError, match="unexpected corpus path"):
        qualify.pinned_corpus(repository, pinned)


@pytest.mark.parametrize("fragment", [
    "/home/runner/work/sdk-python/fixture.py", "/tmp/sdkpy-release-pair-x/candidate/lib", "/root/.cache",
    "venv/lib/python3.12/site-packages/durable_workflow/worker.py", "C:\\Users\\ci",
])
def test_a_recorded_export_with_a_host_path_is_not_retained(tmp_path: Path, fragment: str) -> None:
    export = tmp_path / "single-activity.json"
    export.write_text(json.dumps({"history_events": [{"payload": {"exception": {"trace": [fragment]}}}]}))
    with pytest.raises(RuntimeError, match="host path"):
        qualify.assert_no_host_paths(export)


def test_a_host_path_inside_an_avro_payload_is_not_retained(tmp_path: Path) -> None:
    import base64

    blob = base64.b64encode(b"\xc3\x01" + b"/home/runner/work/app.py").decode()
    export = tmp_path / "single-activity.json"
    export.write_text(json.dumps({"history_events": [{"payload": {"result": {"codec": "avro", "blob": blob}}}]}))
    with pytest.raises(RuntimeError, match="host path"):
        qualify.assert_no_host_paths(export)


def test_a_synthetic_export_is_retained(tmp_path: Path) -> None:
    export = tmp_path / "single-activity.json"
    export.write_text(json.dumps({"history_events": [{"payload": {"exception": {"file": "", "trace": []}}}]}))
    qualify.assert_no_host_paths(export)


def test_the_committed_pin_is_a_full_commit() -> None:
    document = json.loads((GATE / "corpus.json").read_text())
    assert document["repository"] == "durable-workflow/.github"
    assert len(document["commit"]) == 40
    assert all(char in "0123456789abcdef" for char in document["commit"])


def test_fixture_transition_runs_both_comparisons_in_order(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    first = qualify.FIXTURES[1]
    second = qualify.Fixture(2, "3.35.1", "sha256:" + "a" * 64)
    retained = tmp_path / "retained"
    paths = [tmp_path / name for name in ("older", "newer", "corpus")]
    calls: list[tuple[Any, ...]] = []
    monkeypatch.setattr(qualify, "replay_pair", lambda *args: calls.append(args))

    results = qualify.replay_fixtures(*paths, retained, tmp_path, "sdk-python-test", first, second)

    assert calls == [
        (*paths, retained, tmp_path / "original-capture", "sdk-python-test", first),
        (*paths, None, tmp_path / "capture", "sdk-python-test", second),
    ]
    assert results == [
        {"fixture_version": 1, "native": first.native(), "used_retained_predecessor": True},
        {"fixture_version": 2, "native": second.native(), "used_retained_predecessor": False},
    ]


@pytest.mark.parametrize("failure_version", [1, 2])
def test_fixture_transition_refuses_a_failure_in_either_comparison(
    failure_version: int, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    first = qualify.FIXTURES[1]
    second = qualify.Fixture(2, "3.35.1", "sha256:" + "a" * 64)
    calls: list[int] = []

    def replay_pair(*args: Any) -> None:
        version = args[-1].version
        calls.append(version)
        if version == failure_version:
            raise RuntimeError("comparison failed")

    monkeypatch.setattr(qualify, "replay_pair", replay_pair)
    with pytest.raises(RuntimeError, match="comparison failed"):
        qualify.replay_fixtures(tmp_path, tmp_path, tmp_path, tmp_path / "retained", tmp_path, "", first, second)
    assert calls == list(range(1, failure_version + 1))


def test_fixture_transition_refuses_a_downgrade_or_missing_original_set(tmp_path: Path) -> None:
    first = qualify.FIXTURES[1]
    second = qualify.Fixture(2, "3.35.1", "sha256:" + "a" * 64)
    with pytest.raises(RuntimeError, match="older fixture version"):
        qualify.replay_fixtures(tmp_path, tmp_path, tmp_path, tmp_path / "retained", tmp_path, "", second, first)
    with pytest.raises(RuntimeError, match="requires the original retained predecessor set"):
        qualify.replay_fixtures(tmp_path, tmp_path, tmp_path, None, tmp_path, "", first, second)


@pytest.mark.parametrize(("version", "argument"), [(1, "1"), (2, "2")])
def test_fixture_worker_receives_only_a_supported_version_literal(
    version: int, argument: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(run.Sdk, "call", lambda *_args: {"sdk_version": "2.38.0"})
    sdk = run.Sdk(tmp_path / "python", "installed", version)
    assert sdk.argv("version")[-3:] == ["--fixture-version", argument, "version"]
    with pytest.raises(run.GateFailure, match="unsupported fixture version"):
        run.Sdk(tmp_path / "python", "installed", 0)


def event(number: int, kind: str, task: str | None = None, /, **body: Any) -> dict[str, Any]:
    if task is not None:
        body["task"] = {"id": task, "type": "workflow" if task.startswith("wf") else "activity"}
    return {"sequence": number, "type": kind, "payload": body}


def activity(number: int, kind: str, task: str, command: int, name: str, **body: Any) -> dict[str, Any]:
    return event(number, kind, task, sequence=command, activity_type=name, activity={
        "activity_type": name, "arguments": AVRO, "queue": "cross-release-replay", "local_activity": False,
        "id": f"generated-{number}",
    }, **body)


def single_activity_export() -> dict[str, Any]:
    return {"history_events": [
        event(1, "StartAccepted"),
        event(2, "WorkflowStarted"),
        activity(3, "ActivityScheduled", "wf-1", 1, "golden.greet"),
        activity(4, "ActivityStarted", "act-1", 1, "golden.greet"),
        activity(5, "ActivityCompleted", "act-1", 1, "golden.greet", result=AVRO),
        event(6, "ConditionWaitOpened", "wf-2", sequence=2, condition_key="resume",
              condition_definition_fingerprint="dwpy2:sha256:" + "b" * 64,
              condition_wait_occurrence_id="python:condition-wait:0", condition_wait_id="generated",
              condition_wait_resolution_clock_policy="task_start_v1"),
        event(7, "SignalReceived", signal_name="resume"),
        event(8, "ConditionWaitSatisfied", "wf-3", sequence=2, condition_key="resume"),
        activity(9, "ActivityScheduled", "wf-3", 3, "release-replay.after-checkpoint"),
        activity(10, "ActivityStarted", "act-2", 3, "release-replay.after-checkpoint"),
        activity(11, "ActivityCompleted", "act-2", 3, "release-replay.after-checkpoint", result=AVRO),
        event(12, "WorkflowCompleted", "wf-4", output=OTHER, recorded_at="2026-12-03T00:00:00Z"),
    ]}


def test_the_decision_record_holds_authored_commands_at_their_last_input_event() -> None:
    record = run.decision_record(single_activity_export())
    assert record["checkpoint_history_sequence"] == 6
    assert [(d["index"], d["history_sequence"]) for d in record["decisions"]] == [(1, 2), (2, 5), (3, 7), (4, 11)]
    assert record["decisions"][0]["commands"] == [{
        "sequence": 1, "command_type": "schedule_activity",
        "authored": {"activity_type": "golden.greet", "arguments": AVRO, "options": {"queue": "cross-release-replay"}},
    }]
    assert record["decisions"][1]["commands"][0]["authored"] == {
        "name": "resume", "predicate": "dwpy2:sha256:" + "b" * 64,
        "options": {"condition_wait_occurrence_id": "python:condition-wait:0"},
    }
    assert record["decisions"][3]["commands"] == [
        {"sequence": None, "command_type": "complete_workflow", "authored": {"result": OTHER}},
    ]
    assert record["terminal"] == {"status": "completed", "result": OTHER}
    # Generated identities and timestamps never reach the record.
    text = json.dumps(record)
    for field in ("generated", "recorded_at", "condition_wait_id", "task"):
        assert field not in text


def test_offline_commands_take_the_next_workflow_sequence_and_compare_exactly() -> None:
    export = single_activity_export()
    record = run.decision_record(export)
    wires = [{"type": "schedule_activity", "activity_type": "release-replay.after-checkpoint",
              "arguments": AVRO, "queue": "cross-release-replay"}]
    assert run.offline_decisions(export["history_events"], 7, wires) == record["decisions"][2]["commands"]
    complete = [{"type": "complete_workflow", "result": OTHER}]
    assert run.offline_decisions(export["history_events"], 11, complete) == record["decisions"][3]["commands"]
    changed = [{**wires[0], "arguments": OTHER}]
    assert run.offline_decisions(export["history_events"], 7, changed) != record["decisions"][2]["commands"]
    with pytest.raises(run.GateFailure, match="unsupported command"):
        run.offline_decisions(export["history_events"], 7, [{"type": "upsert_memo"}])


def test_a_changed_live_decision_fails_the_comparison() -> None:
    record = run.decision_record(single_activity_export())
    changed = deepcopy(record)
    changed["decisions"][2]["commands"][0]["authored"]["activity_type"] = "release-replay.changed"
    run.compare(record, deepcopy(record), "same")
    with pytest.raises(run.GateFailure, match="decisions changed"):
        run.compare(changed, record, "changed")
    missing = deepcopy(record)
    missing["terminal"] = {"status": "completed", "result": AVRO}
    with pytest.raises(run.GateFailure, match="terminal changed"):
        run.compare(missing, record, "changed")


def test_a_run_without_checkpoint_or_terminal_result_is_missing_evidence() -> None:
    export = single_activity_export()
    export["history_events"] = export["history_events"][:-1]
    with pytest.raises(run.GateFailure, match="persisted checkpoint, later decisions and a terminal result"):
        run.decision_record(export)


def reorder_prefix() -> dict[str, Any]:
    return {"history_events": [
        event(1, "StartAccepted"),
        event(2, "WorkflowStarted"),
        activity(3, "ActivityScheduled", "wf-1", 1, "release-replay.echo"),
        activity(4, "ActivityCompleted", "act-1", 1, "release-replay.echo", result=AVRO),
        activity(5, "ActivityScheduled", "wf-2", 2, "release-replay.echo"),
        activity(6, "ActivityCompleted", "act-2", 2, "release-replay.echo", result=OTHER),
        event(7, "ConditionWaitOpened", "wf-3", sequence=3, condition_key="resume"),
    ]}


def test_the_reorder_control_delivers_the_second_result_first_and_expects_four_fields() -> None:
    prefix = reorder_prefix()
    control, expected, replacement = run.reorder_control(prefix)
    assert replacement == OTHER
    assert control["history_events"][3]["payload"]["result"] == OTHER
    assert control["history_events"][5]["payload"]["result"] == OTHER
    assert prefix["history_events"][3]["payload"]["result"] == AVRO
    assert expected == {
        "type": "workflow_history_shape_mismatch", "history_sequence": 5,
        "recorded": "schedule_activity", "replayed": "start_timer",
    }


def test_the_shape_mismatch_is_classified_with_worker_protocol_command_types() -> None:
    events = reorder_prefix()["history_events"]
    error = NonDeterministicReplayError(2, "timer", ["ActivityScheduled"])
    assert fixture.classify_mismatch(error, events) == {
        "type": "workflow_history_shape_mismatch", "history_sequence": 5,
        "recorded": "schedule_activity", "replayed": "start_timer",
    }
    unknown = NonDeterministicReplayError(2, "nexus", ["ActivityScheduled"])
    with pytest.raises(RuntimeError, match="unclassified"):
        fixture.classify_mismatch(unknown, events)


def test_the_reorder_control_refuses_on_the_source_sdk_offline(tmp_path: Path) -> None:
    """The fixture's own control workflow, replayed offline by this checkout's SDK."""
    events = [
        event(1, "WorkflowStarted", workflow_type="release-replay.reorder-after-restart"),
        activity(2, "ActivityScheduled", "wf-1", 1, "release-replay.echo"),
        activity(3, "ActivityCompleted", "act-1", 1, "release-replay.echo",
                 result={"codec": "avro", "blob": "wwHioz3/VYAiNwoMc2Vjb25k"}),
        activity(4, "ActivityScheduled", "wf-2", 2, "release-replay.echo"),
    ]
    history = tmp_path / "control.json"
    history.write_text(json.dumps({"history_events": events}))
    args = type("Args", (), {"history": str(history), "boundaries": "[4]", "case": "reorder-after-restart",
                             "fixture_version": 1})
    assert fixture.offline(args) == {"failure": {
        "type": "workflow_history_shape_mismatch", "history_sequence": 4,
        "recorded": "schedule_activity", "replayed": "start_timer",
    }}


def test_publication_requires_the_credential_free_gate() -> None:
    jobs = yaml.safe_load(PUBLISH.read_text())["jobs"]
    gate = jobs["cross-release-replay"]
    assert gate["permissions"] == {"contents": "read", "actions": "read"}
    assert "build" in gate["needs"]
    assert "cross-release-replay" in jobs["publish"]["needs"]
    assert "environment" not in gate
    # The corpus is fetched by qualify.py at the pinned commit, never checked
    # out from a ref that a workflow step computes.
    checkouts = [step for step in gate["steps"] if step.get("uses", "").startswith("actions/checkout@")]
    assert [step["with"] for step in checkouts] == [{"persist-credentials": False, "ref": "${{ github.sha }}"}]
    qualify_step = next(step for step in gate["steps"] if "qualify.py" in step.get("run", ""))
    assert "--corpus-checkout" not in qualify_step["run"]


def test_the_corpus_fetch_uses_the_exact_pinned_commit(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    calls: list[list[str]] = []
    monkeypatch.setattr(qualify.subprocess, "run", lambda command, **_: calls.append(command))
    qualify.fetch_corpus(tmp_path / "corpus", "a" * 40)
    fetch = next(command for command in calls if "fetch" in command)
    assert fetch[-2:] == ["https://github.com/durable-workflow/.github.git", "a" * 40]
    assert "credential.helper=" in fetch


class FakeSdk:
    """One release whose recording returns ``record`` for every case."""

    records: dict[str, dict[str, Any]] = {}

    def __init__(self, python: Path, label: str, fixture_version: int) -> None:
        self.label = label
        self.version = "2.38.0" if label == "first" else "2.39.0"

    def worker(self, server: Any, control: Any = None) -> Any:
        from contextlib import nullcontext

        return nullcontext((f"{self.label}-worker", None))


def fake_pair(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, records: dict[str, dict[str, Any]],
    retained: dict[str, Any] | None,
) -> Any:
    from contextlib import nullcontext

    families = ["single-activity"]
    contract = tmp_path / "contract.json"
    contract.write_text(json.dumps({"families": families}))
    FakeSdk.records = records
    monkeypatch.setattr(run, "Sdk", FakeSdk)
    monkeypatch.setattr(run, "native", lambda image, name: nullcontext({}))
    monkeypatch.setattr(run, "prepare", lambda sdk, server, case: ({"sdk": sdk.label}, {}))
    monkeypatch.setattr(run, "finish", lambda sdk, server, handle: {"sdk": sdk.label})
    monkeypatch.setattr(run, "decision_record", lambda export, *args, **kwargs: deepcopy(records[export["sdk"]]))
    monkeypatch.setattr(run, "assert_offline", lambda *args: None)
    monkeypatch.setattr(run, "assert_retained_replay", lambda *args: None)
    monkeypatch.setattr(run, "resume_direction", lambda *args: None)
    control = {"type": "workflow_history_shape_mismatch", "history_sequence": 6,
               "recorded": "schedule_activity", "replayed": "start_timer"}
    monkeypatch.setattr(run, "run_reorder", lambda *args: control)
    arguments = type("Args", (), {
        "contract": contract, "first": tmp_path / "first", "second": tmp_path / "second", "retained": None,
        "out": tmp_path / "out", "image": "", "container": "", "fixture_version": 1,
    })
    if retained is not None:
        directory = tmp_path / "retained"
        directory.mkdir()
        (directory / "manifest.json").write_text(json.dumps({
            "artifact": {"version": "2.38.0"}, "cases": {"single-activity": retained},
            "controls": {"reorder-after-restart": {"expected": control}},
        }))
        arguments.retained = directory
    return arguments


def pre_checkpoint_change() -> tuple[dict[str, Any], dict[str, Any]]:
    """Two records that differ only in a pre-checkpoint activity argument."""
    original = run.decision_record(single_activity_export())
    changed = deepcopy(original)
    changed["decisions"][0]["commands"][0]["authored"]["arguments"] = OTHER
    assert changed["decisions"][0]["history_sequence"] < changed["checkpoint_history_sequence"]
    assert changed["decisions"][1:] == original["decisions"][1:]
    return original, changed


def test_a_candidate_that_changes_a_pre_checkpoint_decision_fails_against_the_retained_set(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    original, changed = pre_checkpoint_change()
    arguments = fake_pair(monkeypatch, tmp_path, {"first": original, "second": changed}, retained=original)
    with pytest.raises(run.GateFailure, match="recorded by second 2.39.0 differs from the retained 2.38.0 set"):
        run.run_pair(arguments)


def test_a_candidate_that_changes_a_pre_checkpoint_decision_fails_at_bootstrap(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    original, changed = pre_checkpoint_change()
    arguments = fake_pair(monkeypatch, tmp_path, {"first": original, "second": changed}, retained=None)
    with pytest.raises(run.GateFailure, match="recorded by second 2.39.0 differs from the 2.38.0 recording"):
        run.run_pair(arguments)


def test_identical_complete_records_pass_the_pair(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    original, _ = pre_checkpoint_change()
    arguments = fake_pair(monkeypatch, tmp_path, {"first": original, "second": deepcopy(original)}, retained=original)
    run.run_pair(arguments)
    assert json.loads((tmp_path / "out" / "versions.json").read_text()) == {"first": "2.38.0", "second": "2.39.0"}


def test_a_retained_set_refuses_replay_with_a_different_fixture_version(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    original, _ = pre_checkpoint_change()
    arguments = fake_pair(monkeypatch, tmp_path, {"first": original, "second": original}, retained=original)
    arguments.fixture_version = 2
    with pytest.raises(run.GateFailure, match="original fixture version"):
        run.run_pair(arguments)
