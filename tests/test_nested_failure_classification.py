"""Nested application failure classification against the shared failure-envelope fixture (#415).

The fixture is the shared ``conformance/failures/failure-envelope-v1.json``
from durable-workflow/.github#543. For each application case, the
classified error is wrapped first by ordinary Python wrappers, then by any
classified wrappers, all through explicit ``raise ... from`` chaining. The
innermost classified error supplies the type, message and details. The
failure is non-retryable if any classified layer is.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

from durable_workflow import (
    ActivityFailed,
    ActivityFailure,
    Client,
    NonRetryableError,
    Worker,
    activity,
    serializer,
    workflow,
)
from durable_workflow._failure_reporting import classify_activity_failure
from durable_workflow.workflow import replay
from tests.test_cooperative_remote_worker import make_owner, task

FIXTURE = Path(__file__).parent / "fixtures/failure_envelope/failure-envelope-v1.json"
# Byte-for-byte copy of durable-workflow/.github conformance/failures/failure-envelope-v1.json
# as merged by durable-workflow/.github#543 (main 031a06233608c2ed49200d9b29771eecc1ab68c8;
# identical to the reviewed PR head ad1301b9d8d5c9ae8c1b66a20f44ca0906a57f15).
FIXTURE_SHA256 = "20d4d01945448d890cac9a6761251fd304ef3fc2e095200396300bf83cb3780b"
# Values of the shared Avro golden vectors the fixture names.
GOLDEN_VALUES: dict[str, Any] = {"long_7": 7}


def fixture() -> dict[str, Any]:
    raw = FIXTURE.read_bytes()
    assert hashlib.sha256(raw).hexdigest() == FIXTURE_SHA256
    document: dict[str, Any] = json.loads(raw)
    assert document["fixture_schema"] == "durable-workflow.failure-envelope-fixtures/v1"
    return document


CASES = {case["id"]: case for case in fixture()["application_cases"]}
NESTED = [case_id for case_id, case in CASES.items() if case["input"].get("classified_wrappers")]


def golden(name: str | None) -> Any:
    return None if name is None else GOLDEN_VALUES[name]


def chain(outer: BaseException, inner: BaseException) -> BaseException:
    """Wrap with the language-native ``raise outer from inner``."""
    try:
        raise outer from inner
    except BaseException as wrapped:
        return wrapped


def build_error(case_id: str) -> BaseException:
    spec = CASES[case_id]["input"]
    error: BaseException = ActivityFailure(
        spec["exception_type"], spec["message"], non_retryable=spec["non_retryable"],
        details=golden(spec["details_golden_case"]),
    )
    for message in spec["wrappers"]:
        error = chain(RuntimeError(message), error)
    for wrapper in spec.get("classified_wrappers", []):
        error = chain(ActivityFailure(
            wrapper["exception_type"], wrapper["message"], non_retryable=wrapper["non_retryable"],
            details=golden(wrapper["details_golden_case"]),
        ), error)
    return error


def reported_details(details: Any) -> dict[str, str] | None:
    return None if details is None else serializer.envelope(details, codec="avro")


def test_fixture_covers_both_nested_retry_directions() -> None:
    outer_flags = {CASES[case_id]["input"]["classified_wrappers"][-1]["non_retryable"] for case_id in NESTED}
    inner_flags = {CASES[case_id]["input"]["non_retryable"] for case_id in NESTED}
    assert outer_flags == {True, False}
    assert inner_flags == {True, False}
    assert all(CASES[case_id]["expected"]["non_retryable"] for case_id in NESTED)


@pytest.mark.parametrize("case_id", list(CASES))
def test_classification_matches_fixture(case_id: str) -> None:
    expected = CASES[case_id]["expected"]
    classification = classify_activity_failure(build_error(case_id))
    assert classification.failure_type == expected["exception_type"]
    assert str(classification.source) == expected["message"]
    assert classification.non_retryable is expected["non_retryable"]
    assert reported_details(classification.details) == expected["details"]


def test_only_explicit_causes_classify() -> None:
    inner = ActivityFailure("ledger.period_closed", "closed", non_retryable=True)
    try:
        try:
            raise inner
        except ActivityFailure:
            raise RuntimeError("cleanup failed")  # noqa: B904  (implicit context on purpose)
    except RuntimeError as implicit:
        classification = classify_activity_failure(implicit)
    assert (classification.failure_type, classification.non_retryable) == ("RuntimeError", False)
    assert classification.classified is False


def test_non_retryable_error_is_a_classified_layer() -> None:
    error = chain(ActivityFailure("billing.invoice_error", "outer"), NonRetryableError("inner stop"))
    classification = classify_activity_failure(error)
    assert (classification.failure_type, str(classification.source), classification.non_retryable) == (
        "NonRetryableError", "inner stop", True,
    )


def test_cyclic_cause_chain_terminates() -> None:
    first = ActivityFailure("ledger.a", "a")
    second = RuntimeError("b")
    first.__cause__ = second
    second.__cause__ = first
    assert classify_activity_failure(second).failure_type == "ledger.a"


async def raise_fixture_case(case_id: str) -> None:
    raise build_error(case_id)


@pytest.mark.parametrize("case_id", list(CASES))
@pytest.mark.parametrize("supervised", [False, True])
async def test_remote_activity_reports_fixture_classification(
    monkeypatch: pytest.MonkeyPatch, case_id: str, supervised: bool,
) -> None:
    expected = CASES[case_id]["expected"]
    if supervised:
        worker, client = await make_owner()
    else:
        client = AsyncMock(spec=Client)
        worker = Worker(client, task_queue="queue", worker_id="owner")
    worker.activities["remote"] = raise_fixture_case
    try:
        outcome = await worker._run_activity_task(task(case_id))
        assert outcome == ("failed_non_retryable" if expected["non_retryable"] else "failed")
        client.fail_activity_task.assert_awaited_once()
        report = client.fail_activity_task.await_args.kwargs
        assert report["failure_type"] == expected["exception_type"]
        assert report["message"] == expected["message"]
        assert report.get("non_retryable", False) is expected["non_retryable"]
        assert reported_details(report.get("details")) == expected["details"]
        # The raised Python class and the whole chained traceback stay available.
        raised = build_error(case_id)
        assert report["failure_class"] == f"{type(raised).__module__}.{type(raised).__qualname__}"
        for wrapper in CASES[case_id]["input"]["wrappers"]:
            assert wrapper in report["stack_trace"]
        client.complete_activity_task.assert_not_awaited()
    finally:
        await worker.stop()


@pytest.mark.parametrize("case_id", [case_id for case_id, case in CASES.items() if case["expected"]["details"]])
async def test_remote_failure_details_reach_the_wire_as_the_fixture_frame(case_id: str) -> None:
    requests: list[httpx.Request] = []
    async with Client("http://test", worker_token="worker") as client:
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json={"recorded": True}),
        )
        classification = classify_activity_failure(build_error(case_id))
        await client.fail_activity_task(
            task_id="task", activity_attempt_id="attempt", lease_owner="owner",
            message=str(classification.source), failure_type=classification.failure_type,
            non_retryable=classification.non_retryable, details=classification.details,
        )
    failure = json.loads(requests[-1].content)["failure"]
    expected = CASES[case_id]["expected"]
    assert failure["type"] == expected["exception_type"]
    assert failure["message"] == expected["message"]
    assert failure.get("non_retryable", False) is expected["non_retryable"]
    assert failure["details"] == expected["details"]


@workflow.defn(name="tests.local.nested-failure-observation")
class NestedFailureObservation:
    def run(self, ctx: Any, case_id: str) -> Any:
        try:
            yield ctx.local_activity(
                "tests.local.nested-failure", [case_id], retry_policy={"max_attempts": 2},
            )
        except ActivityFailed as error:
            return [error.exception_type, error.non_retryable]
        raise AssertionError("local activity unexpectedly succeeded")


@activity.defn(name="tests.local.nested-failure")
async def local_nested_failure(case_id: str) -> None:
    raise build_error(case_id)


async def observe_nested_local_failure(case_id: str) -> dict[str, Any]:
    """Run one fixture case as a local activity, then replay it cold without the callback."""
    requests: list[httpx.Request] = []
    async with Client("http://test", worker_token="worker") as client:
        client._cluster_info = {}
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json={"recorded": True}),
        )
        worker = Worker(
            client, task_queue="queue", workflows=[NestedFailureObservation], activities=[local_nested_failure],
        )
        worker._renew_local_workflow_lease = AsyncMock(return_value=False)  # type: ignore[method-assign]
        await worker._run_workflow_task({
            "task_id": "task", "workflow_task_attempt": 1, "workflow_id": "workflow", "run_id": "run",
            "workflow_type": "tests.local.nested-failure-observation", "history_events": [],
            "arguments": serializer.envelope([case_id]), "payload_codec": "avro",
        })

    complete = next(request for request in requests if request.url.path.endswith("/complete"))
    local, terminal = json.loads(complete.content)["commands"]
    assert local["type"] == "record_local_activity"
    first = serializer.decode_envelope(terminal["result"])
    assert first == [local["exception_type"], local["non_retryable"]]
    history = [{"event_type": "ActivityFailed", "payload": {
        "sequence": 1, "activity_type": "tests.local.nested-failure", "execution_mode": "local",
        "message": local["message"], "exception_type": local["exception_type"],
        "non_retryable": local["non_retryable"], "attempts": local["attempts"],
    }}]
    cold = replay(
        NestedFailureObservation, history, [case_id], run_id="run",
        local_activity_executor=lambda _command: pytest.fail("cold replay reran the callback"),
    )
    assert len(cold.commands) == 1
    assert serializer.decode_envelope(cold.commands[0].to_server_command("queue")["result"]) == first
    return {
        "type": local["exception_type"], "message": local["message"],
        "non_retryable": local["non_retryable"], "attempts": len(local["attempts"]),
    }


@pytest.mark.parametrize("case_id", list(CASES))
async def test_local_activity_reports_fixture_classification_and_replays(case_id: str) -> None:
    expected = CASES[case_id]["expected"]
    assert await observe_nested_local_failure(case_id) == {
        "type": expected["exception_type"], "message": expected["message"],
        "non_retryable": expected["non_retryable"], "attempts": 1 if expected["non_retryable"] else 2,
    }


async def test_payload_protected_namespace_reports_classification_without_details() -> None:
    client = AsyncMock(spec=Client)
    client._payload_protection = object()
    worker = Worker(client, task_queue="queue", worker_id="owner")
    worker.activities["remote"] = raise_fixture_case
    case_id = "retryable_outer_classification_keeps_inner_stop"
    expected = CASES[case_id]["expected"]
    assert expected["details"] is not None
    try:
        assert await worker._run_activity_task(task(case_id)) == "failed_non_retryable"
        report = client.fail_activity_task.await_args.kwargs
        assert (report["failure_type"], report["message"], report["non_retryable"]) == (
            expected["exception_type"], expected["message"], True,
        )
        # Failure details have no protected carrier, so the report omits them
        # instead of letting the payload refusal drop the whole failure.
        assert "details" not in report
    finally:
        await worker.stop()


def _cyclic_details() -> dict[str, Any]:
    details: dict[str, Any] = {}
    details["cycle"] = details
    return details


class _Unencodable:
    pass


async def raise_with_details(kind: str) -> None:
    details = _cyclic_details() if kind == "cyclic" else _Unencodable()
    inner = ActivityFailure("ledger.period_closed", "The ledger period is closed", non_retryable=True, details=details)
    raise RuntimeError("Failed to post invoice") from inner


@pytest.mark.parametrize("kind", ["cyclic", "unencodable"])
async def test_direct_failure_with_unencodable_details_is_still_reported(kind: str) -> None:
    requests: list[httpx.Request] = []
    async with Client("http://test", worker_token="worker") as client:
        client._cluster_info = {}
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json={"recorded": True}),
        )
        worker = Worker(client, task_queue="queue", worker_id="owner")
        worker.activities["remote"] = raise_with_details
        try:
            assert await worker._run_activity_task(task(kind)) == "failed_non_retryable"
        finally:
            await worker.stop()

    reports = [request for request in requests if request.url.path.endswith("/activity-tasks/remote-task/fail")]
    assert len(reports) == 1
    failure = json.loads(reports[0].content)["failure"]
    assert failure["type"] == "ledger.period_closed"
    assert failure["message"].startswith("The ledger period is closed")
    assert failure["non_retryable"] is True
    # The optional details are omitted, and the omission is recorded.
    assert "details" not in failure
    assert failure["diagnostics"]["failure_report"]["omitted_fields"]["details"] is None
