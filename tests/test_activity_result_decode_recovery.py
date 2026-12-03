"""Activity-result decode recovery against the shared fixture (sdk-python#421).

The fixture is ``conformance/payloads/activity-result-decode-recovery-v1.json``
from durable-workflow/.github#546 (merged at e17c25b9), vendored byte for byte
and pinned by SHA-256. A worker whose result binding cannot accept a valid
recorded Avro map must fault the workflow task with a fenced failure carrying
``failure.reason`` and the result event's history ``failure.sequence``, even
when workflow code catches the binding error. A compatible replacement then
completes the original run with the original bytes.
"""
from __future__ import annotations

import dataclasses
import hashlib
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from durable_workflow import Client, TypedValueError, Worker, serializer, workflow
from durable_workflow.workflow import WorkflowContext

FIXTURES = Path(__file__).parent / "fixtures"
FIXTURE = FIXTURES / "payload_decode" / "activity-result-decode-recovery-v1.json"
FIXTURE_SHA256 = "da0ca463a98c57d6192680b9b16d4f481c70b0c1369da0e22095f0ff6c802e03"
WORKFLOW_TYPE = "tests.decode-recovery"


def fixture() -> dict[str, Any]:
    raw = FIXTURE.read_bytes()
    assert hashlib.sha256(raw).hexdigest() == FIXTURE_SHA256
    document: dict[str, Any] = json.loads(raw)
    assert document["fixture_schema"] == "durable-workflow.activity-result-decode-recovery/v1"
    return document


def golden_frame(name: str) -> dict[str, str]:
    cases = json.loads((Path(__file__).parent.parent / "schema" / "avro-value-v1-golden.json").read_text())["cases"]
    (case,) = [case for case in cases if case["name"] == name]
    return {"codec": "avro", "blob": case["wire_base64"]}


def make_workflow(result_type: Any) -> type:
    class DecodeRecovery:
        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            try:
                value = yield ctx.schedule_activity("decode.recovery.map", [], result_type=result_type)
            except TypedValueError:
                # The fixture allows the callback to catch; the task must fault anyway.
                return {"caught": True}
            yield ctx.sleep(1)
            return value

    return workflow.defn(name=WORKFLOW_TYPE)(DecodeRecovery)


def history(document: dict[str, Any], *, through: str) -> list[dict[str, Any]]:
    frame = golden_frame(document["input"]["activity_result_golden_case"])
    activity = {"sequence": 1, "activity_execution_id": "decode-activity", "activity_type": "decode.recovery.map"}
    timer = {"sequence": 2, "timer_id": "decode-timer", "timer_kind": "durable_timer", "delay_seconds": 1}
    events = [
        ("StartAccepted", {}),
        ("WorkflowStarted", {"workflow_type": WORKFLOW_TYPE}),
        ("ActivityScheduled", activity),
        ("ActivityStarted", activity),
        ("ActivityCompleted", {**activity, "result": frame}),
        ("TimerScheduled", timer),
        ("TimerFired", timer),
    ]
    rows = [{"sequence": index, "event_type": event_type, "payload": payload}
            for index, (event_type, payload) in enumerate(events, start=1)]
    end = next(index for index, row in enumerate(rows) if row["event_type"] == through)
    return rows[: end + 1]


async def run_task(workflow_cls: type, events: list[dict[str, Any]], *, task_id: str, attempt: int,
                   worker_id: str) -> list[httpx.Request]:
    requests: list[httpx.Request] = []
    async with Client("http://test", worker_token="worker") as client:
        client._cluster_info = {}
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json={"recorded": True}),
        )
        worker = Worker(client, task_queue="decode", worker_id=worker_id, workflows=[workflow_cls])
        await worker._run_workflow_task({
            "task_id": task_id, "workflow_task_attempt": attempt, "workflow_id": "decode-recovery",
            "run_id": "decode-run", "workflow_type": WORKFLOW_TYPE, "history_events": events,
            "arguments": serializer.envelope([]), "payload_codec": "avro",
        })
    return [request for request in requests if "/worker/workflow-tasks/" in request.url.path]


async def test_incompatible_binding_faults_the_task_and_a_compatible_worker_completes_the_run() -> None:
    document = fixture()
    expected_fault = document["expected"]["fault"]
    recovery = document["expected"]["recovery"]
    assert document["input"]["incompatible_result_kind"] == "long"
    assert document["input"]["compatible_result_kind"] == "map"
    fault_history = history(document, through=expected_fault["event"])

    # 1. The incompatible worker binds the map to an int. Its callback catches, but the task faults.
    (fault,) = await run_task(make_workflow(int), fault_history, task_id="task-1", attempt=1, worker_id="original")
    assert fault.url.path.endswith("/worker/workflow-tasks/task-1/fail")
    body = json.loads(fault.content)
    assert body["lease_owner"] == "original"
    assert body["workflow_task_attempt"] == 1
    failure = body["failure"]
    assert expected_fault["scope"] == "workflow_task"
    assert failure["reason"] == expected_fault["failure"]["reason"]
    assert type(failure["sequence"]) is int
    assert failure["sequence"] == expected_fault["failure"]["sequence"]
    named = [row for row in fault_history if row["sequence"] == failure["sequence"]]
    assert [row["event_type"] for row in named] == [expected_fault["event"]]
    # No completion was sent, so the run has no terminal outcome and keeps waiting.
    assert expected_fault["run_status"] == "waiting"

    # 2. A compatible replacement processes the re-delivered task: it binds the map and starts the timer.
    (first,) = await run_task(
        make_workflow(dict[str, str]), fault_history, task_id="task-1", attempt=2, worker_id="replacement",
    )
    assert first.url.path.endswith("/worker/workflow-tasks/task-1/complete")
    commands = json.loads(first.content)["commands"]
    assert [command["type"] for command in commands] == ["start_timer"]

    # 3. After the timer fires it completes the same run with the original Avro bytes.
    full_history = history(document, through="TimerFired")
    (final,) = await run_task(
        make_workflow(dict[str, str]), full_history, task_id="task-2", attempt=1, worker_id="replacement",
    )
    (complete,) = json.loads(final.content)["commands"]
    assert complete["type"] == "complete_workflow"
    assert recovery["same_run"] is True and recovery["run_status"] == "completed"
    assert complete["result"] == golden_frame(recovery["result_golden_case"])
    canonical = [row["event_type"] for row in full_history] + ["WorkflowCompleted"]
    assert canonical == recovery["history"]
    assert canonical.count("ActivityScheduled") == recovery["activity_invocations"]


@pytest.mark.parametrize("attempt", [1, 3])
async def test_the_fault_is_fenced_to_the_claimed_attempt(attempt: int) -> None:
    document = fixture()
    events = history(document, through="ActivityCompleted")
    (fault,) = await run_task(make_workflow(int), events, task_id="task-x", attempt=attempt, worker_id="owner-x")
    body = json.loads(fault.content)
    assert (body["lease_owner"], body["workflow_task_attempt"]) == ("owner-x", attempt)
    assert body["failure"]["reason"] == "payload_type_mismatch"


# Native 3.33.2 treats a workflow-task failure whose type or message contains one
# of these markers as a replay block that waits for operator repair
# (server rust/src/runtime/task_failures.rs at ba3a28c2, blocks_replay). The
# payload_type_mismatch fault must stay an ordinary retry so a compatible worker
# can resume the original run, as the shared fixture requires.
NATIVE_REPLAY_BLOCK_MARKERS = (
    "nondetermin", "non-determin", "determinism", "replay error", "replay failed", "history shape",
    "history mismatch", "invalidargument", "servererror", "unexpected history", "validationexception",
    "cannot decode workflow start input", "cannot replay workflow history", "unsupported payload codec",
    "unsupported_payload_codec", "workflow task completion failed after commands were produced",
    "no workflow registered",
)


async def test_the_fault_is_not_worded_as_a_replay_block() -> None:
    document = fixture()
    events = history(document, through="ActivityCompleted")
    (fault,) = await run_task(make_workflow(int), events, task_id="task-w", attempt=1, worker_id="owner-w")
    failure = json.loads(fault.content)["failure"]
    text = (failure.get("type") or "")[:512].lower() + " " + failure["message"][:4096].lower()
    assert not [marker for marker in NATIVE_REPLAY_BLOCK_MARKERS if marker in text]
    assert failure["type"] == "PayloadTypeMismatch"


@pytest.mark.parametrize(("workflow_name", "expected_sequence"), [
    ("winner", 3),  # the selection winner "fast" completed in history event 3
    ("handle", 5),  # the losing member "slow", read later through its handle, completed in event 5
])
async def test_selection_mismatch_reports_the_terminal_row_sequence(workflow_name: str, expected_sequence: int) -> None:
    from tests.test_typed_values import (
        MismatchedHandleWorkflow,
        MismatchedSelectionWorkflow,
        _sequenced_selection_history,
    )

    workflow_cls = MismatchedSelectionWorkflow if workflow_name == "winner" else MismatchedHandleWorkflow
    requests: list[httpx.Request] = []
    async with Client("http://test", worker_token="worker") as client:
        client._cluster_info = {}
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json={"recorded": True}),
        )
        worker = Worker(client, task_queue="decode", worker_id="selector", workflows=[workflow_cls])
        await worker._run_workflow_task({
            "task_id": "task-s", "workflow_task_attempt": 1, "workflow_id": "selection", "run_id": "selection-run",
            "workflow_type": workflow_cls.__workflow_name__, "history_events": _sequenced_selection_history(),
            "arguments": serializer.envelope([]), "payload_codec": "avro",
        })
    (fault,) = [request for request in requests if request.url.path.endswith("/workflow-tasks/task-s/fail")]
    failure = json.loads(fault.content)["failure"]
    assert failure["reason"] == "payload_type_mismatch"
    assert failure["sequence"] == expected_sequence


@pytest.mark.parametrize("sequence", [0, -1, 2**63, True, 1.0])
async def test_client_refuses_an_out_of_range_failure_sequence(sequence: Any) -> None:
    async with Client("http://test", worker_token="worker") as client:
        with pytest.raises(ValueError, match="failure_sequence"):
            await client.fail_workflow_task(
                task_id="t", lease_owner="o", workflow_task_attempt=1, message="m", failure_sequence=sequence,
            )


async def test_client_sends_the_largest_signed_64_bit_failure_sequence() -> None:
    requests: list[httpx.Request] = []
    async with Client("http://test", worker_token="worker") as client:
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json={"recorded": True}),
        )
        await client.fail_workflow_task(
            task_id="t", lease_owner="o", workflow_task_attempt=1, message="m", failure_sequence=2**63 - 1,
        )
    assert json.loads(requests[-1].content)["failure"]["sequence"] == 2**63 - 1


def _server_scanned_text(failure: dict[str, Any]) -> str:
    """Native task_failures::blocks_replay and PHP workflowTaskFailureBlocksReplay scan this text."""
    failure_type = (failure.get("type") or "").encode()[:512].decode(errors="ignore")
    message = failure["message"].encode()[:4096].decode(errors="ignore")
    return (failure_type + " " + message).lower()


@pytest.mark.parametrize("class_name", [
    "PaymentServerError", "InvalidArgument", "NondeterministicReceipt", "ValidationExceptionRecord",
])
async def test_marker_like_declared_type_names_stay_out_of_the_scanned_failure_text(class_name: str) -> None:
    from dataclasses import make_dataclass

    # The declared type name matches a server replay-block marker. The golden map
    # has no "amount" field, so binding fails and names this type and field.
    declared = make_dataclass(class_name, [("amount", int)])
    events = history(fixture(), through="ActivityCompleted")
    (fault,) = await run_task(
        make_workflow(list[declared]), events, task_id="task-m", attempt=1, worker_id="owner-m",
    )
    failure = json.loads(fault.content)["failure"]
    assert failure["reason"] == "payload_type_mismatch"
    assert failure["type"] == "PayloadTypeMismatch"
    scanned = _server_scanned_text(failure)
    assert not [marker for marker in NATIVE_REPLAY_BLOCK_MARKERS if marker in scanned]
    assert class_name not in failure["message"]
    # The application-controlled detail is still reported, in the unscanned trace.
    assert class_name in failure["stack_trace"]
    assert "TypedValueError" in failure["stack_trace"]


def test_the_fault_message_is_fixed_text_whatever_the_cause() -> None:
    from durable_workflow import PayloadTypeMismatch, TypedValueError

    first = PayloadTypeMismatch(7, 9, TypedValueError("a.b", "list[PaymentServerError]", "got object"))
    second = PayloadTypeMismatch(7, None, TypedValueError("x", "InvalidArgument", "the field is missing"))
    assert first.task_failure_message() == second.task_failure_message()
    assert "PaymentServerError" not in first.task_failure_message()
    assert first.task_failure_type == "PayloadTypeMismatch"


async def test_update_replay_fault_keeps_the_update_id_out_of_the_scanned_text() -> None:
    from dataclasses import make_dataclass

    declared = make_dataclass("PaymentServerError", [("amount", int)])
    events = history(fixture(), through="ActivityCompleted")
    requests: list[httpx.Request] = []
    async with Client("http://test", worker_token="worker") as client:
        client._cluster_info = {}
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json={"recorded": True}),
        )
        worker = Worker(client, task_queue="decode", worker_id="owner-u", workflows=[make_workflow(list[declared])])
        await worker._run_workflow_task({
            "task_id": "task-u", "workflow_task_attempt": 1, "workflow_id": "decode-recovery",
            "run_id": "decode-run", "workflow_type": WORKFLOW_TYPE, "history_events": events,
            "arguments": serializer.envelope([]), "payload_codec": "avro",
            "workflow_update_id": "update-replay-failed-InvalidArgument",
        })
    (fault,) = [request for request in requests if request.url.path.endswith("/workflow-tasks/task-u/fail")]
    failure = json.loads(fault.content)["failure"]
    assert (failure["reason"], failure["type"], failure["sequence"]) == (
        "payload_type_mismatch", "PayloadTypeMismatch", 5,
    )
    scanned = _server_scanned_text(failure)
    assert not [marker for marker in NATIVE_REPLAY_BLOCK_MARKERS if marker in scanned]
    assert "update-replay-failed-InvalidArgument" in failure["stack_trace"]
    assert "PaymentServerError" in failure["stack_trace"]


async def observe_marker_named_fault(class_name: str) -> dict[str, Any]:
    """Regression-corpus runner: the reported fault for a marker-named declared result type."""
    from dataclasses import make_dataclass

    declared = make_dataclass(class_name, [("amount", int)])
    events = history(fixture(), through="ActivityCompleted")
    (fault,) = await run_task(
        make_workflow(list[declared]), events, task_id="task-c", attempt=1, worker_id="owner-c",
    )
    failure = json.loads(fault.content)["failure"]
    scanned = _server_scanned_text(failure)
    return {
        "type": failure["type"], "reason": failure["reason"], "sequence": failure["sequence"],
        "scanned_markers": [marker for marker in NATIVE_REPLAY_BLOCK_MARKERS if marker in scanned],
        "declared_type_in_stack_trace": class_name in failure["stack_trace"],
    }


# A dataclass constructor error during result binding faults the workflow task
# the same way, with or without payload protection (sdk-python#428).


@dataclasses.dataclass
class RefusingResult:
    """Accepts any recorded map but refuses it in __post_init__ with a non-ValueError."""

    def __post_init__(self) -> None:
        raise LookupError("the recorded map is not a known receipt")


@dataclasses.dataclass
class Receipt:
    number: str

    def __post_init__(self) -> None:
        # Application validation that quotes the recorded value.
        if not self.number.isdigit():
            raise LookupError(f"no receipt {self.number}")


def make_catching_workflow(result_type: Any) -> type:
    class DecodeRecovery:
        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            try:
                value = yield ctx.schedule_activity("decode.recovery.map", [], result_type=result_type)
            except (TypedValueError, LookupError):
                # Never reached: a binding failure is not delivered to workflow code.
                return {"caught": True}
            yield ctx.sleep(1)
            return value

    return workflow.defn(name=WORKFLOW_TYPE)(DecodeRecovery)


async def test_constructor_error_faults_the_task_and_a_compatible_worker_completes_the_run() -> None:
    document = fixture()
    expected_fault = document["expected"]["fault"]
    fault_history = history(document, through=expected_fault["event"])

    # Without payload protection: the constructor's LookupError used to fail the run.
    (fault,) = await run_task(
        make_catching_workflow(RefusingResult), fault_history,
        task_id="task-1", attempt=1, worker_id="constructor-original",
    )
    assert fault.url.path.endswith("/worker/workflow-tasks/task-1/fail")
    body = json.loads(fault.content)
    assert (body["lease_owner"], body["workflow_task_attempt"]) == ("constructor-original", 1)
    assert "commands" not in body
    assert "fail_workflow" not in fault.content.decode()
    failure = body["failure"]
    assert failure["type"] == "PayloadTypeMismatch"
    assert failure["reason"] == expected_fault["failure"]["reason"]
    assert type(failure["sequence"]) is int
    assert failure["sequence"] == expected_fault["failure"]["sequence"]
    assert "not a known receipt" not in fault.content.decode()
    assert "activity result: expected RefusingResult; the dataclass refused the decoded fields" in (
        failure["stack_trace"]
    )

    # The run stayed open, so a compatible replacement resumes it from the same history.
    (first,) = await run_task(
        make_workflow(dict[str, str]), fault_history, task_id="task-1", attempt=2, worker_id="constructor-replacement",
    )
    assert first.url.path.endswith("/worker/workflow-tasks/task-1/complete")
    assert [command["type"] for command in json.loads(first.content)["commands"]] == ["start_timer"]
    (final,) = await run_task(
        make_workflow(dict[str, str]), history(document, through="TimerFired"),
        task_id="task-2", attempt=1, worker_id="constructor-replacement",
    )
    (complete,) = json.loads(final.content)["commands"]
    assert complete["type"] == "complete_workflow"
    assert complete["result"] == golden_frame(document["expected"]["recovery"]["result_golden_case"])


async def test_unprotected_constructor_error_text_stays_out_of_the_task_fault() -> None:
    events = history(fixture(), through="ActivityCompleted")
    events[-1] = {**events[-1], "payload": {**events[-1]["payload"],
                                            "result": serializer.encode({"number": "card-4111"})}}
    (fault,) = await run_task(
        make_catching_workflow(Receipt), events, task_id="task-r", attempt=1, worker_id="owner-r",
    )
    assert fault.url.path.endswith("/worker/workflow-tasks/task-r/fail")
    failure = json.loads(fault.content)["failure"]
    assert (failure["reason"], failure["sequence"]) == ("payload_type_mismatch", 5)
    assert "card-4111" not in fault.content.decode()
    assert "Traceback" in failure["stack_trace"]


def test_only_result_binding_converts_a_non_value_error_constructor_failure() -> None:
    from durable_workflow._typed_values import decode_payload_value

    with pytest.raises(TypedValueError) as refused:
        decode_payload_value({"number": "card-4111"}, Receipt, "activity result", result_binding=True)
    assert refused.value.__cause__ is None and refused.value.__suppress_context__
    assert str(refused.value) == "activity result: expected Receipt; the dataclass refused the decoded fields"
    # Inputs still surface the application's error without protection, so the
    # binding flag does not outlive the call above.
    with pytest.raises(LookupError, match="no receipt card-4111"):
        decode_payload_value({"number": "card-4111"}, Receipt, "card")


async def observe_constructor_error_fault() -> dict[str, Any]:
    """Regression-corpus runner: an unprotected constructor error during result binding."""
    events = history(fixture(), through="ActivityCompleted")
    (fault,) = await run_task(
        make_catching_workflow(RefusingResult), events, task_id="task-k", attempt=1, worker_id="owner-k",
    )
    body = json.loads(fault.content)
    return {
        "endpoint": fault.url.path.rsplit("/", 1)[-1],
        "type": body["failure"]["type"],
        "reason": body["failure"]["reason"],
        "sequence": body["failure"]["sequence"],
        "fail_workflow_sent": "fail_workflow" in fault.content.decode(),
    }
