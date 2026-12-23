"""Contract checks for the worker lifecycle qualification (#447).

The live cells need Docker, Native and the published wheel, so they run in
the ``worker-lifecycle`` CI job. These tests pin what the receipt depends on:
the declared budgets are the SDK's own defaults, the failure cell raises the
shared fixture's wrapped failure, durable outcomes leave out retried
attempts, and the runner is bound to the exact pinned artifacts.
"""

from __future__ import annotations

import asyncio
import importlib.util
import inspect
import json
import re
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest
import yaml

from durable_workflow import Worker, _activity_process
from durable_workflow._activity_process import SupervisedCallback
from durable_workflow._failure_reporting import classify_activity_failure
from durable_workflow.client import Client

ROOT = Path(__file__).resolve().parents[1]
CELLS = ROOT / "scripts" / "conformance" / "worker_lifecycle"
CI = ROOT / ".github" / "workflows" / "ci.yml"
FAILURES = ROOT / "tests" / "fixtures" / "failure_envelope" / "failure-envelope-v1.json"


def load(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(f"worker_lifecycle_{name}", CELLS / f"{name}.py")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


harness = load("harness")
fixture = load("fixture")
runner = load("run")


def test_declared_budgets_are_the_sdk_defaults() -> None:
    assert inspect.signature(Worker).parameters["shutdown_timeout"].default * 1000 == harness.SHUTDOWN_TIMEOUT_MS
    observe = inspect.getsource(Worker._execute_cooperative_remote_callable)
    loop = observe[observe.index("async def observe_ownership"):]
    interval = harness.BUDGET_MS["observation_interval_ms"] / 1000
    assert f"await asyncio.sleep({interval})" in loop.split("await confirm_claim")[0]
    status = inspect.getsource(Client.activity_task_status)
    timeout = harness.BUDGET_MS["observation_request_timeout_ms"] / 1000
    assert status.count(f"timeout={timeout}") == 2
    assert "wait_for(wait_for_stop(), timeout=_STOP_TIMEOUT)" in inspect.getsource(SupervisedCallback.stop)
    assert harness.BUDGET_MS["callback_cleanup_timeout_ms"] / 1000 == _activity_process._STOP_TIMEOUT
    assert set(harness.BUDGET_SOURCES) == {"shutdown_timeout_ms", *harness.BUDGET_MS}


def test_failure_cell_raises_the_shared_wrapped_non_retryable_failure() -> None:
    cases = {case["id"]: case for case in json.loads(FAILURES.read_text())["application_cases"]}
    case = cases["wrapped_non_retryable_failure"]
    assert case["input"]["exception_type"] == fixture.FAILURE_TYPE
    assert case["input"]["message"] == fixture.FAILURE_MESSAGE
    assert list(fixture.FAILURE_WRAPPERS) == case["input"]["wrappers"]
    error = fixture._wrapped_failure()
    assert str(error) == case["input"]["wrappers"][-1]
    classification = classify_activity_failure(error)
    assert classification.failure_type == case["expected"]["exception_type"]
    assert classification.non_retryable is case["expected"]["non_retryable"]
    assert fixture.RETRY_POLICY == {"max_attempts": 2, "backoff_seconds": [0], "non_retryable_error_types": []}


def event(kind: str, attempt: str, **payload: object) -> dict[str, object]:
    return {"event_type": kind, "payload": {"activity_execution_id": "activity", "activity_attempt_id": attempt,
                                            **payload}}


def test_durable_outcomes_leave_out_retried_attempts() -> None:
    run = {"workflow_id": "workflow", "run_id": "run"}
    events = [
        event("ActivityFailed", "one", exception_type="worker_lost", non_retryable=False),
        event("ActivityRetryScheduled", "one", exception_type="worker_lost"),
        event("ActivityCompleted", "two"),
        event("ActivityCompleted", "other", activity_execution_id="other"),
    ]
    assert harness.outcomes(run, events, "activity") == [
        {"run_id": "run", "activity_id": "activity", "attempt_id": "two", "kind": "completed"},
    ]
    failed = [event("ActivityFailed", "one", exception_type="ledger.period_closed", non_retryable=True)]
    assert harness.outcomes(run, failed, "activity") == [{
        "run_id": "run", "activity_id": "activity", "attempt_id": "one", "kind": "failed",
        "exception_type": "ledger.period_closed", "non_retryable": True,
    }]


@pytest.mark.parametrize(("payload", "reason"), [
    ({"failure_reason": "worker_deregistered"}, "worker_deregistered"),
    ({"failure_reason": "lease_expired", "exception_type": "ActivityLeaseExpired"}, "lease_expired"),
    ({"exception_type": "worker_lost"}, "worker_lost"),
])
def test_retry_reason_prefers_the_runtime_lease_reason(payload: dict[str, str], reason: str) -> None:
    record = harness.retry_record({"activity_attempt_id": "one", "activity_execution_id": "activity", **payload})
    assert record == {"attempt_id": "one", "activity_id": "activity", "reason": reason}


def test_timeline_is_integer_milliseconds_from_one_origin() -> None:
    assert harness.timeline(10.0, claim=10.0004, retry=12.5) == {"claim": 0, "retry": 2500}
    with pytest.raises(harness.LifecycleFailure):
        harness.timeline(10.0, claim=None)


@pytest.mark.parametrize(("status_reason", "observed_at"), [("lease_expired", 10.0), ("attempt_closed", 11.0)])
def test_expiry_observation_requires_a_durable_retry_of_the_original_attempt(
    status_reason: str, observed_at: float,
) -> None:
    claim = {"activity_attempt_id": "original", "activity_execution_id": "activity"}
    retry = {**claim, "failure_reason": "lease_expired"}
    assert harness.lease_expiry_observed_at(claim, 10.0, status_reason, 11.0, retry) == observed_at
    for changed in ({"failure_reason": "worker_deregistered"}, {"activity_attempt_id": "another"}):
        with pytest.raises(harness.LifecycleFailure, match="lease_expired for the original attempt"):
            harness.lease_expiry_observed_at(claim, 10.0, status_reason, 11.0, {**retry, **changed})
    with pytest.raises(harness.LifecycleFailure, match="unexpected closure reason"):
        harness.lease_expiry_observed_at(claim, 10.0, "worker_lost", 11.0, retry)


def test_stale_completion_requires_the_specific_native_refusal() -> None:
    claim = {"task_id": "task", "activity_attempt_id": "original", "lease_owner": "worker"}
    receipt = {"task_id": "task", "activity_attempt_id": "original", "reason": "stale_attempt", "recorded": False}
    report = {"status": 409, "task_id": "task", "body": claim.copy(), "receipt": receipt}
    assert harness.stale_attempt_refused(report, claim)
    assert not harness.stale_attempt_refused({**report, "status": 503}, claim)
    assert not harness.stale_attempt_refused({**report, "receipt": {"reason": "backend_unavailable"}}, claim)
    wrong_attempt = {**receipt, "activity_attempt_id": "replacement"}
    assert not harness.stale_attempt_refused({**report, "receipt": wrong_attempt}, claim)
    assert not harness.stale_attempt_refused({**report, "receipt": {**receipt, "recorded": True}}, claim)


async def test_delayed_history_does_not_change_the_callback_stop_measurement(monkeypatch: pytest.MonkeyPatch) -> None:
    tick = 10.0
    started = {"task_id": "activity-task", "owner": "worker", "attempt_id": "original", "number": 1, "pid": 42}
    driver = SimpleNamespace(cancellation_deliveries=[])
    proxies = iter((driver, SimpleNamespace()))

    async def proxy() -> SimpleNamespace:
        return next(proxies)

    async def stage(_name: str) -> tuple[float, dict[str, object]]:
        return 10.5, started

    async def stop() -> None:
        pass

    async def worker(*_args: object, **_kwargs: object) -> SimpleNamespace:
        return SimpleNamespace(stage=stage, stop=stop, stages=lambda _name: [(10.5, started)])

    async def start(*_args: object) -> dict[str, str]:
        return {"workflow_id": "workflow", "run_id": "run"}

    async def request_cancellation(**_kwargs: object) -> dict[str, object]:
        nonlocal tick
        tick = 11.0
        driver.cancellation_deliveries.extend([
            (11.5, {"workflow_run_id": "run", "request_id": "another", "call_kind": "activity", "sequence": 1}),
            (12.0, {"workflow_run_id": "run", "request_id": "request", "call_kind": "activity", "sequence": 1,
                    "task_id": "workflow-task"}),
        ])
        return {"cancellation_request": {"request_id": "request"}}

    async def activity_status(**fence: object) -> dict[str, object]:
        return {**fence, "can_continue": False, "cancel_requested": True}

    def process_gone(_pid: int) -> bool:
        nonlocal tick
        tick = 13.0
        return True

    async def settled(_run: object) -> list[dict[str, object]]:
        nonlocal tick
        await asyncio.sleep(0)
        tick = 90.0
        return [
            event("ActivityScheduled", "original"),
            event("CooperativeCancellationDelivered", "original", workflow_command_id="request", sequence=1,
                  task={"id": "workflow-task"}),
            event("ActivityCancelled", "original"),
        ]

    handle = SimpleNamespace(request_cancellation=request_cancellation)
    client = SimpleNamespace(get_workflow_handle=lambda *_args, **_kwargs: handle, activity_task_status=activity_status)
    life = SimpleNamespace(proxy=proxy, worker=worker, start=start, settled=settled, client=client)
    monkeypatch.setattr(harness, "now", lambda: tick)
    monkeypatch.setattr(harness, "process_gone", process_gone)
    receipt = await harness.cancellation_latency(life)
    assert receipt["timeline_ms"] == {"callback_started": 500, "request_accepted": 1000,
                                      "canonical_delivery": 2000, "callback_stopped": 3000}


RELEASES = ROOT / ".github" / "release-candidates"


def release_version(text: str) -> tuple[int, ...]:
    assert re.fullmatch(r"\d+\.\d+\.\d+", text), text
    return tuple(int(part) for part in text.split("."))


def test_runner_is_bound_to_the_exact_published_artifacts() -> None:
    assert re.fullmatch(r"[0-9a-f]{40}", runner.CONTRACT_COMMIT)
    version = runner.SDK["version"]
    release = json.loads((RELEASES / f"{version}.json").read_text())
    assert release["version"] == version
    assert runner.SDK["sha256"] == release["files"][f"durable_workflow-{version}-py3-none-any.whl"]
    requirements = (CELLS / "requirements.txt").read_text()
    assert f"durable-workflow=={runner.SDK['version']} \\\n    --hash=sha256:{runner.SDK['sha256']}\n" in requirements
    assert release["source_commit"] == harness.RELEASE_SOURCE
    assert re.fullmatch(r"[0-9a-f]{64}", runner.RUNTIME["sha256"])
    receipt_image = f"{runner.RUNTIME['name']}@sha256:{runner.RUNTIME['sha256']}"
    assert receipt_image == runner.NATIVE_IMAGE
    assert runner.RUNTIME["version"] == "3.58.0"


def test_the_published_cell_tracks_the_newest_release() -> None:
    # Like the replay corpus pin, the published cell moves after each release.
    # Until the next release is prepared it may name the newest recorded
    # release or the one before it; preparing a release that leaves the pin
    # behind the newest earlier release fails here.
    project = re.search(r'^version = "([^"]+)"$', (ROOT / "pyproject.toml").read_text(), re.MULTILINE)
    assert project is not None
    current = release_version(project.group(1))
    recorded = sorted(release_version(path.stem) for path in RELEASES.glob("*.json"))
    earlier = [version for version in recorded if version < current]
    allowed = {earlier[-1]} | ({current} if current in recorded else set())
    assert release_version(runner.SDK["version"]) in allowed
    assert f"published {runner.SDK['version']} on Native {runner.RUNTIME['version']}" in (
        yaml.safe_load(CI.read_text())["jobs"]["worker-lifecycle"]["name"])
    readme = (CELLS / "README.md").read_text()
    assert f"`durable-workflow=={runner.SDK['version']}`" in readme
    assert f"wheel `sha256:{runner.SDK['sha256']}`" in readme
    assert f"sdk-python/tree/{harness.RELEASE_SOURCE}" in readme


def test_a_negotiating_worker_runs_the_provisional_matrix() -> None:
    # .github#668: the two v1 delivery cells give way to the provisional ones.
    assert set(harness.PROVISIONAL_MATRIX) == (
        set(harness.CASES) - set(harness.V1_DELIVERY_CASES)) | set(harness.PROVISIONAL_CASES)
    assert len(harness.PROVISIONAL_MATRIX) == 7
    assert fixture.SINGLE_ATTEMPT_POLICY["max_attempts"] == 1
    assert harness.SINGLE_ATTEMPT_WORKFLOW == fixture.SINGLE_ATTEMPT_WORKFLOW


def test_a_candidate_installs_the_same_locked_dependencies_without_the_published_sdk() -> None:
    requirements = (CELLS / "requirements.txt").read_text()
    dependencies = runner.candidate_dependencies(requirements)
    assert "durable-workflow==" not in dependencies and runner.SDK["sha256"] not in dependencies
    assert dependencies.count("--hash=") == requirements.count("--hash=") - 1
    assert "httpx==" in dependencies and "fastavro==" in dependencies


def test_ci_runs_the_cells_against_the_pinned_contract() -> None:
    job = yaml.safe_load(CI.read_text())["jobs"]["worker-lifecycle"]
    steps = job["steps"]
    contract = next(step["run"] for step in steps if "checkout-public-repository.py" in step.get("run", ""))
    assert contract.split() == [
        "python", "scripts/ci/checkout-public-repository.py", ".github", ".lifecycle-contract",
        "--commit", runner.CONTRACT_COMMIT,
    ]
    runs = [step["run"] for step in steps if "worker_lifecycle/run.py" in step.get("run", "")]
    assert all("--contract-checkout .lifecycle-contract" in run for run in runs)
    candidate, published = runs
    assert "--sdk-wheel" in candidate and "--sdk-wheel" not in published
    assert all("--provisional-matrix" in run for run in runs)
    pulls = next(step["run"] for step in steps if "docker pull" in step.get("run", ""))
    assert runner.NATIVE_IMAGE in pulls and runner.PYTHON_IMAGE in pulls
