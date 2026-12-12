"""Portable activity failure causes on live workers (server#1477).

The shared vector is durable-workflow/.github
``conformance/failures/activity-failure-causes-v1.json``. Producers send the
explicit ``FailureCause`` chain below the reported failure as
``failure.causes`` only under the advertised v1 descriptor. Readers register
``activity_failure_cause_chain_reader`` and expose ``ActivityFailed.causes``.
"""
from __future__ import annotations

import hashlib
import json
import logging
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

from durable_workflow import (
    ActivityFailure,
    ActivityFailureCauseReaderRequired,
    ActivityFailureCausesRefused,
    Client,
    DurableWorkflowError,
    FailureCause,
    PortableHistoryExportRequired,
    Replayer,
    Worker,
    serializer,
)
from durable_workflow._failure_reporting import (
    CauseChainBounds,
    bounded_failure_causes,
    cause_chain_bounds,
    classify_activity_failure,
    encoded_causes_bytes,
    failure_cause_candidates,
)
from durable_workflow.workflow import LocalActivityExecutionAborted
from tests.test_cooperative_remote_worker import status, stop_receipt, task
from tests.test_replay import PortableActivityCauses, _portable_cause_bundle, _seal_portable_cause_bundle
from tests.test_worker import compatible_cluster_info, mock_client  # noqa: F401

FIXTURE = Path(__file__).parent / "fixtures/failure_envelope/activity-failure-causes-v1.json"
# Byte-for-byte copy of durable-workflow/.github conformance/failures/activity-failure-causes-v1.json
# (main 3da54cf64995c29c3903682c90f3e844ccad1f98).
FIXTURE_SHA256 = "9a4202f9c2f56f1295ecabf701fda20e9aede938b200810745fc4f237e1fe278"
DESCRIPTOR = {"version": 1, "max_causes": 8, "max_encoded_bytes": 16384, "max_type_bytes": 128,
              "max_message_bytes": 2048}
V1 = CauseChainBounds(8, 16384, 128, 2048)
READER = "activity_failure_cause_chain_reader"


def fixture() -> dict[str, Any]:
    raw = FIXTURE.read_bytes()
    assert hashlib.sha256(raw).hexdigest() == FIXTURE_SHA256
    document: dict[str, Any] = json.loads(raw)
    assert document["fixture_schema"] == "durable-workflow.activity-failure-causes-fixture/v1"
    return document


CAUSES: list[dict[str, str]] = fixture()["causes"]


def fixture_error(*, non_retryable: bool = False) -> ActivityFailure:
    """The fixture's top-level failure over its two causes, built with native chaining."""
    inner = FailureCause(CAUSES[1]["type"], CAUSES[1]["message"])
    immediate = FailureCause(CAUSES[0]["type"], CAUSES[0]["message"], cause=inner)
    try:
        raise ActivityFailure("ledger.limit_exceeded", "The ledger limit was exceeded",
                              non_retryable=non_retryable, details=7) from immediate
    except ActivityFailure as error:
        return error


async def raise_fixture_error(non_retryable: bool) -> None:
    raise fixture_error(non_retryable=non_retryable)


def test_shared_vector_measures_173_bytes_and_fits_v1() -> None:
    assert encoded_causes_bytes(CAUSES) == fixture()["encoded_causes_bytes"] == 173
    assert bounded_failure_causes([(c["type"], c["message"]) for c in CAUSES], V1) == CAUSES


def test_native_chain_maps_to_the_shared_projection_without_changing_classification() -> None:
    error = fixture_error()
    classification = classify_activity_failure(error)
    assert (classification.failure_type, classification.non_retryable) == ("ledger.limit_exceeded", False)
    assert classification.details == 7
    candidates = failure_cause_candidates(classification.source)
    assert bounded_failure_causes(candidates, V1) == CAUSES


def test_causes_below_a_wrapped_failure_start_at_the_reported_layer() -> None:
    error = fixture_error(non_retryable=True)
    try:
        raise RuntimeError("Failed to post invoice") from error
    except RuntimeError as wrapper:
        classification = classify_activity_failure(wrapper)
    assert classification.source is error
    assert bounded_failure_causes(failure_cause_candidates(classification.source), V1) == CAUSES


def test_first_link_that_is_not_a_failure_cause_ends_the_list() -> None:
    plain = RuntimeError("socket closed")
    plain.__cause__ = FailureCause("ledger.hidden", "never sent")
    top = ActivityFailure("ledger.limit_exceeded", "limit")
    top.__cause__ = FailureCause("ledger.storage_busy", "busy", cause=plain)
    assert failure_cause_candidates(top) == (("ledger.storage_busy", "busy"),)
    # Implicit context is not a cause.
    implicit = ActivityFailure("ledger.limit_exceeded", "limit")
    implicit.__context__ = FailureCause("ledger.context", "ignored")
    assert failure_cause_candidates(implicit) == ()


def test_cyclic_cause_chain_terminates() -> None:
    first, second = FailureCause("a", "first"), FailureCause("b", "second")
    first.__cause__, second.__cause__ = second, first
    top = ActivityFailure("top", "top")
    top.__cause__ = first
    assert failure_cause_candidates(top) == (("a", "first"), ("b", "second"))


@pytest.mark.parametrize("capabilities", [
    None, {}, {"activity_failure_cause_chain": None}, {"activity_failure_cause_chain": True},
    {"activity_failure_cause_chain": {**DESCRIPTOR, "version": 2}},
    {"activity_failure_cause_chain": {**DESCRIPTOR, "version": "1"}},
    {"activity_failure_cause_chain": {**DESCRIPTOR, "version": True}},
    {"activity_failure_cause_chain": {**DESCRIPTOR, "max_causes": 0}},
    {"activity_failure_cause_chain": {**DESCRIPTOR, "max_encoded_bytes": "16384"}},
    {"activity_failure_cause_chain": {**DESCRIPTOR, "max_type_bytes": True}},
    {"activity_failure_cause_chain": {k: v for k, v in DESCRIPTOR.items() if k != "max_message_bytes"}},
])
def test_absent_unknown_or_malformed_descriptor_sends_no_list(capabilities: Any) -> None:
    assert cause_chain_bounds(capabilities) is None
    assert bounded_failure_causes([("a", "b")], cause_chain_bounds(capabilities)) is None


def test_descriptor_bounds_are_capped_at_the_v1_maxima() -> None:
    assert cause_chain_bounds({"activity_failure_cause_chain": DESCRIPTOR}) == V1
    larger = {**DESCRIPTOR, "max_causes": 99, "max_message_bytes": 4096, "max_unknown": 1}
    assert cause_chain_bounds({"activity_failure_cause_chain": larger}) == V1
    smaller = {**DESCRIPTOR, "max_causes": 2}
    assert cause_chain_bounds({"activity_failure_cause_chain": smaller}) == CauseChainBounds(2, 16384, 128, 2048)


def test_bounding_takes_at_most_max_causes() -> None:
    candidates = [(f"t{i}", f"m{i}") for i in range(12)]
    assert [cause["type"] for cause in bounded_failure_causes(candidates, V1) or []] == [f"t{i}" for i in range(8)]


@pytest.mark.parametrize("bad", [
    ("", "message"), ("type", ""), ("   ", "message"), ("type", "　⠀\t"), ("ty\x00pe", "message"),
    ("type", "mess\x00age"), ("t" * 129, "message"), ("type", "m" * 2049), ("\ud800", "message"),
    ("type", "é" * 1025),
])
def test_bounding_stops_at_the_first_unrepresentable_cause(bad: tuple[str, str]) -> None:
    candidates = [("first", "kept"), bad, ("third", "never sent")]
    assert bounded_failure_causes(candidates, V1) == [{"type": "first", "message": "kept"}]
    assert bounded_failure_causes([bad, ("second", "never sent")], V1) is None


def test_bounding_keeps_exact_limits_and_surrounding_whitespace() -> None:
    exact = [("t" * 128, "é" * 1024), (" padded ", "\nline\n")]
    assert bounded_failure_causes(exact, V1) == [
        {"type": "t" * 128, "message": "é" * 1024}, {"type": " padded ", "message": "\nline\n"},
    ]


def test_bounding_stops_before_the_cause_that_overflows_the_encoded_list() -> None:
    one = [{"type": "t", "message": "x" * 2000}]
    limit = encoded_causes_bytes(one) + 10
    bounds = CauseChainBounds(8, limit, 128, 2048)
    assert bounded_failure_causes([("t", "x" * 2000), ("u", "y" * 2000)], bounds) == one
    # Eight maximal causes exceed 16 KiB: the encoded bound cuts the list at seven.
    big = [("t" * 128, "m" * 2048)] * 8
    kept = bounded_failure_causes(big, V1) or []
    assert len(kept) == 7 and encoded_causes_bytes(kept) <= 16384
    assert encoded_causes_bytes([*kept, kept[0]]) > 16384


def test_escapes_are_measured_as_server_measures_them() -> None:
    record = {"type": "a/b", "message": "\"\\\b\f\n\r\t\x01\x7f é"}
    encoded = json.dumps([record], ensure_ascii=False, separators=(",", ":"))
    assert encoded == '[{"type":"a/b","message":"\\"\\\\\\b\\f\\n\\r\\t\\u0001\x7f é"}]'
    assert encoded_causes_bytes([record]) == len(encoded.encode("utf-8"))


def registered_ack(descriptor: Any = DESCRIPTOR) -> dict[str, Any]:
    capabilities = {} if descriptor is None else {"activity_failure_cause_chain": descriptor}
    return {"worker_id": "w1", "registered": True, "server_capabilities": capabilities}


async def activity_worker(client: AsyncMock, descriptor: Any = DESCRIPTOR) -> Worker:
    client.register_worker = AsyncMock(return_value=registered_ack(descriptor))
    worker = Worker(client, task_queue="queue", worker_id="owner")
    await worker._register()
    worker.activities["remote"] = raise_fixture_error
    return worker


@pytest.mark.parametrize("non_retryable", [False, True])
async def test_producer_reports_the_shared_causes_with_unchanged_top_level(
    mock_client: AsyncMock, non_retryable: bool,  # noqa: F811
) -> None:
    worker = await activity_worker(mock_client)
    outcome = await worker._run_activity_task(task(non_retryable))
    assert outcome == ("failed_non_retryable" if non_retryable else "failed")
    report = mock_client.fail_activity_task.await_args.kwargs
    assert report["causes"] == CAUSES
    assert (report["failure_type"], report["message"], report["non_retryable"]) == (
        "ledger.limit_exceeded", "The ledger limit was exceeded", non_retryable)
    assert report["details"] == 7


@pytest.mark.parametrize("descriptor", [None, {**DESCRIPTOR, "version": 2}])
async def test_producer_sends_no_causes_without_the_v1_descriptor(
    mock_client: AsyncMock, descriptor: Any,  # noqa: F811
) -> None:
    worker = await activity_worker(mock_client, descriptor)
    await worker._run_activity_task(task(False))
    report = mock_client.fail_activity_task.await_args.kwargs
    assert "causes" not in report
    assert report["failure_type"] == "ledger.limit_exceeded"


async def test_producer_uses_discovery_when_registration_has_no_capabilities(
    mock_client: AsyncMock,  # noqa: F811
) -> None:
    mock_client.get_cluster_info = AsyncMock(return_value=compatible_cluster_info(worker_protocol={
        "version": "1.20", "server_capabilities": {"activity_failure_cause_chain": DESCRIPTOR},
    }))
    mock_client.register_worker = AsyncMock(return_value={"worker_id": "w1", "registered": True})
    worker = Worker(mock_client, task_queue="queue", worker_id="owner")
    await worker._register()
    worker.activities["remote"] = raise_fixture_error
    await worker._run_activity_task(task(False))
    assert mock_client.fail_activity_task.await_args.kwargs["causes"] == CAUSES


@pytest.mark.parametrize(("status_code", "body"), [
    (409, {"reason": "activity_failure_causes_reader_unavailable", "recorded": False}),
    (422, {"reason": "invalid_activity_failure_causes", "rule": "encoded_too_large", "path": "failure.causes",
           "recorded": False}),
])
async def test_refused_causes_are_resent_once_without_the_list(
    mock_client: AsyncMock, caplog: pytest.LogCaptureFixture, status_code: int, body: dict[str, Any],  # noqa: F811
) -> None:
    worker = await activity_worker(mock_client)
    mock_client.fail_activity_task = AsyncMock(side_effect=[
        ActivityFailureCausesRefused(status_code, body), {"outcome": "failed", "recorded": True},
    ])
    with caplog.at_level(logging.WARNING, logger="durable_workflow.worker"):
        assert await worker._run_activity_task(task(False)) == "failed"
    first, second = (call.kwargs for call in mock_client.fail_activity_task.await_args_list)
    assert first["causes"] == CAUSES
    assert "causes" not in second
    assert {k: v for k, v in first.items() if k != "causes"} == second
    if status_code == 422:
        record = next(r for r in caplog.records if "refused the failure causes" in r.getMessage())
        assert record.levelno == logging.ERROR
        assert "encoded_too_large" in record.getMessage()
        assert "Storage busy" not in record.getMessage()


async def test_a_second_refusal_is_not_retried_again(mock_client: AsyncMock) -> None:  # noqa: F811
    worker = await activity_worker(mock_client)
    refusal = ActivityFailureCausesRefused(409, {"reason": "activity_failure_causes_reader_unavailable"})
    mock_client.fail_activity_task = AsyncMock(side_effect=[refusal, refusal])
    await worker._run_activity_task(task(False))
    assert mock_client.fail_activity_task.await_count == 2


async def test_supervised_callback_reports_the_same_causes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", raising=False)
    client = AsyncMock(spec=Client)
    client.get_cluster_info.return_value = compatible_cluster_info(worker_protocol={
        "version": "1.20", "server_capabilities": {"cooperative_cancellation": True},
    })
    client.register_worker.return_value = registered_ack()
    client.activity_task_status.return_value = status()
    client.heartbeat_activity_task.return_value = status()
    client.acknowledge_activity_cancellation.return_value = stop_receipt()
    worker = Worker(client, task_queue="queue", worker_id="owner", capabilities=["cooperative_cancellation"],
                    max_concurrent_activity_tasks=1)
    await worker._register()
    worker.activities["remote"] = raise_fixture_error
    try:
        assert await worker._run_activity_task(task(True)) == "failed_non_retryable"
        report = client.fail_activity_task.await_args.kwargs
        assert report["causes"] == CAUSES
        assert report["failure_type"] == "ledger.limit_exceeded"
    finally:
        await worker.stop()


async def test_wire_report_carries_the_exact_list() -> None:
    requests: list[httpx.Request] = []
    async with Client("http://test", worker_token="worker") as client:
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json={"recorded": True}),
        )
        await client.fail_activity_task(
            task_id="task", activity_attempt_id="attempt", lease_owner="owner",
            message="The ledger limit was exceeded", failure_type="ledger.limit_exceeded", causes=CAUSES,
        )
        with pytest.raises(ValueError, match="empty"):
            await client.fail_activity_task(task_id="task", activity_attempt_id="attempt", lease_owner="owner",
                                            message="m", causes=[])
    assert json.loads(requests[-1].content)["failure"]["causes"] == CAUSES


@pytest.mark.parametrize(("status_code", "body", "expected"), [
    (409, {"reason": "activity_failure_causes_reader_unavailable", "recorded": False},
     ActivityFailureCausesRefused),
    (422, {"reason": "invalid_activity_failure_causes", "rule": "blank", "path": "failure.causes.0.type"},
     ActivityFailureCausesRefused),
])
async def test_refusals_map_to_typed_errors(status_code: int, body: dict[str, Any], expected: type) -> None:
    async with Client("http://test", worker_token="worker") as client:
        client._http._transport = httpx.MockTransport(lambda request: httpx.Response(status_code, json=body))
        with pytest.raises(expected) as raised:
            await client.fail_activity_task(task_id="task", activity_attempt_id="attempt", lease_owner="owner",
                                            message="m", causes=CAUSES)
    assert raised.value.status == status_code
    assert raised.value.rule == body.get("rule")
    assert raised.value.path == body.get("path")


async def test_workflow_workers_register_as_cause_readers(mock_client: AsyncMock) -> None:  # noqa: F811
    await Worker(mock_client, task_queue="q", worker_id="wf", workflows=[PortableActivityCauses])._register()
    assert READER in mock_client.register_worker.await_args.kwargs["capabilities"]
    await Worker(mock_client, task_queue="q", worker_id="act", activities=[raise_fixture_error])._register()
    assert READER not in mock_client.register_worker.await_args.kwargs["capabilities"]


def live_events() -> list[dict[str, Any]]:
    """The shared fixture's retry and terminal events as a live history page presents them."""
    events = _portable_cause_bundle()["replay_body"]["history_events"]
    return [{"event_type": event["type"], "sequence": event["sequence"], "payload": event["payload"]}
            for event in events]


async def test_live_workflow_task_exposes_causes_from_both_retaining_events(
    mock_client: AsyncMock,  # noqa: F811
) -> None:
    worker = Worker(mock_client, task_queue="q", worker_id="wf", workflows=[PortableActivityCauses])
    commands = await worker._run_workflow_task({
        "task_id": "wf-task", "workflow_id": "invoice", "run_id": "invoice-run",
        "workflow_type": "portable-activity-causes", "workflow_task_attempt": 1,
        "history_events": live_events(), "arguments": serializer.encode(["Ada"], codec="avro"),
        "payload_codec": "avro",
    })
    assert commands is not None and [command["type"] for command in commands] == ["complete_workflow"]
    result = serializer.decode_envelope(commands[0]["result"])
    assert result["causes"] == [[cause["type"], cause["message"]] for cause in CAUSES]
    assert result["type"] == "ledger.limit_exceeded"


async def test_reader_required_history_page_is_fatal_to_the_task(mock_client: AsyncMock) -> None:  # noqa: F811
    worker = Worker(mock_client, task_queue="q", worker_id="wf", workflows=[PortableActivityCauses])
    mock_client.workflow_task_history = AsyncMock(side_effect=ActivityFailureCauseReaderRequired(
        409, {"reason": "activity_failure_causes_reader_required"},
    ))
    with pytest.raises(LocalActivityExecutionAborted, match="cause reader"):
        await worker._fetch_workflow_claim_history_pages({"task_id": "wf-task"}, [], "page-2")
    result = await worker._run_workflow_task({
        "task_id": "wf-task", "workflow_id": "invoice", "run_id": "invoice-run",
        "workflow_type": "portable-activity-causes", "workflow_task_attempt": 1,
        "history_events": live_events()[:2], "next_history_page_token": "page-2",
        "arguments": serializer.encode(["Ada"], codec="avro"), "payload_codec": "avro",
    })
    assert result is None
    assert mock_client.workflow_task_history.await_count == 2
    mock_client.complete_workflow_task.assert_not_awaited()
    mock_client.fail_workflow_task.assert_not_awaited()


def export_client(responses: list[httpx.Response], requests: list[httpx.Request]) -> Client:
    client = Client("http://test", token="token")
    queue = list(responses)
    client._http._transport = httpx.MockTransport(lambda request: requests.append(request) or queue.pop(0))
    return client


async def test_portable_export_requests_and_verifies_the_envelope() -> None:
    envelope = _seal_portable_cause_bundle(_portable_cause_bundle())
    requests: list[httpx.Request] = []
    async with export_client([httpx.Response(200, json=envelope)], requests) as client:
        exported = await client.export_portable_history("invoice", "invoice-run")
    assert exported == envelope
    assert requests[0].url.path.endswith("/workflows/invoice/runs/invoice-run/history/export")
    assert dict(requests[0].url.params) == {
        "schema": "durable-workflow.portable.history-export", "schema_version": "1",
    }
    outcome = Replayer(workflows=[PortableActivityCauses]).replay(exported)
    assert outcome.commands[0].result["causes"] == [[c["type"], c["message"]] for c in CAUSES]


async def test_portable_export_verifies_signatures_with_a_key() -> None:
    envelope = _seal_portable_cause_bundle(_portable_cause_bundle(), "export-key")
    async with export_client([httpx.Response(200, json=envelope)] * 2, []) as client:
        assert await client.export_portable_history("invoice", "invoice-run", signing_key="export-key") == envelope
        with pytest.raises(DurableWorkflowError, match="invalid portable history envelope"):
            await client.export_portable_history("invoice", "invoice-run", signing_key="other-key")


@pytest.mark.parametrize("tamper", ["cause", "member", "version", "run"])
async def test_portable_export_refuses_a_tampered_or_foreign_envelope(tamper: str) -> None:
    envelope = _seal_portable_cause_bundle(_portable_cause_bundle())
    if tamper == "cause":
        envelope["replay_body"]["history_events"][3]["payload"]["exception"]["causes"].reverse()
    elif tamper == "member":
        envelope = _seal_portable_cause_bundle({**_portable_cause_bundle(), "extra": True})
    elif tamper == "version":
        envelope = _seal_portable_cause_bundle({**_portable_cause_bundle(), "schema_version": 2})
    async with export_client([httpx.Response(200, json=envelope)], []) as client:
        with pytest.raises(DurableWorkflowError):
            await client.export_portable_history("invoice", "another-run" if tamper == "run" else "invoice-run")


async def test_bundle_export_of_a_cause_bearing_run_names_the_portable_export() -> None:
    body = {"reason": "history_export_portable_envelope_required", "message": "Request the portable envelope."}
    async with export_client([httpx.Response(409, json=body)], []) as client:
        with pytest.raises(PortableHistoryExportRequired) as raised:
            await client.export_history("invoice", "invoice-run")
    assert raised.value.reason() == "history_export_portable_envelope_required"
