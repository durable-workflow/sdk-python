"""Update argument refusal and committed update replay recovery against the shared fixture.

The fixture is ``conformance/payloads/update-argument-decode-recovery-v1.json``
from durable-workflow/.github#549 (head 8b19c3e9), vendored byte for byte and
pinned by SHA-256. It covers durable-workflow/.github#548:

* A newly claimed update whose arguments do not decode or bind is caller
  input. The worker fails that update with fixed SDK text and
  ``exception_type=update_argument_decode_failed``; the run continues.
* Committed update history that a replacement worker cannot decode faults the
  workflow task with ``payload_type_mismatch`` and the history sequence of the
  update's ``UpdateAccepted``. A replacement without the update handler faults
  it with ``update_handler_unavailable``. Neither blocks replay, and a
  compatible worker completes the original run.
* A recorded successful update whose handler now fails, cannot encode its
  result or returns a different result raises the replay-blocking
  ``recorded_command_detail_mismatch``.
"""
from __future__ import annotations

import dataclasses
import hashlib
import itertools
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from durable_workflow import Client, PayloadProtection, TypedValueError, Worker, serializer, workflow
from durable_workflow._payload_protection import NamespacePayloadProtection
from durable_workflow.workflow import CompleteWorkflow, WorkflowContext, replay
from tests.test_activity_result_decode_recovery import NATIVE_REPLAY_BLOCK_MARKERS

FIXTURES = Path(__file__).parent / "fixtures"
FIXTURE = FIXTURES / "payload_decode" / "update-argument-decode-recovery-v1.json"
FIXTURE_SHA256 = "c71f4bf98d62ee476214f525053f35ba601501a756b8402056360c805b73f324"
WORKFLOW_TYPE = "tests.update-decode-recovery"
FIXED_MESSAGE = "The update arguments could not be decoded for the update handler. The update was not applied."
NAMESPACE = "update-decode-recovery"
PROTECTION = PayloadProtection({"v1": bytes(range(32))}, active_key_id="v1")
SEALING = NamespacePayloadProtection(PROTECTION, NAMESPACE)
_WORKER_IDS = itertools.count()


def fixture() -> dict[str, Any]:
    raw = FIXTURE.read_bytes()
    assert hashlib.sha256(raw).hexdigest() == FIXTURE_SHA256
    document: dict[str, Any] = json.loads(raw)
    assert document["fixture_schema"] == "durable-workflow.update-argument-decode-recovery/v1"
    return document


def golden_case(name: str) -> dict[str, Any]:
    cases = json.loads((Path(__file__).parent.parent / "schema" / "avro-value-v1-golden.json").read_text())["cases"]
    (case,) = [case for case in cases if case["name"] == name]
    return case


def argument_value(document: dict[str, Any]) -> int:
    """The named golden long, checked byte for byte against its Avro frame."""
    case = golden_case(document["input"]["argument_golden_case"])
    assert case["kind"] == document["input"]["compatible_field_kind"] == "long"
    value = int(case["value"])
    assert serializer.encode(value) == case["wire_base64"]
    return value


_BINDINGS: dict[str, Any] = {"long": int, "map": dict[str, int]}


@dataclasses.dataclass
class RejectInput:
    Value: dict[str, int]


def make_workflow(record_kind: str | None, *, record_outcome: str = "ok") -> type:
    """The fixture workflow, with ``record`` bound to *record_kind* (``None``: not registered).

    ``reject-input`` always binds its field to a map, so the fixture's long refuses it
    before the handler runs. ``record_outcome`` makes a registered ``record`` handler
    raise, return an unencodable value or return a different value than recorded.
    """

    class UpdateDecodeRecovery:
        def __init__(self) -> None:
            self.value: Any = None

        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            yield ctx.sleep(10)
            return {"Value": self.value}

        @workflow.update("reject-input")
        def reject_input(self, request: RejectInput) -> None:
            raise AssertionError("an argument that does not bind must never reach the handler")

    if record_kind is not None:
        record_input = dataclasses.make_dataclass("RecordInput", [("Value", _BINDINGS[record_kind])])

        def record(self: Any, request: Any) -> Any:
            if record_outcome == "raises":
                raise RuntimeError("the handler now refuses this request")
            self.value = request.Value
            if record_outcome == "unencodable":
                return {"Value": object()}
            if record_outcome == "different":
                return {"Value": 0}
            return {"Value": request.Value}

        record.__annotations__ = {"request": record_input, "return": Any}
        UpdateDecodeRecovery.record = workflow.update("record")(record)  # type: ignore[attr-defined]
    return workflow.defn(name=WORKFLOW_TYPE, typed=True)(UpdateDecodeRecovery)


def history(document: dict[str, Any], *, through: int | None = None, protected: bool = False,
            record_arguments: Any = None, record_result: Any = None) -> list[dict[str, Any]]:
    """The fixture's recovery history (without the terminal event), sequenced from 1."""
    value = argument_value(document)

    def envelope(payload: Any, kind: Any) -> Any:
        return serializer.envelope(payload, protection=SEALING.bind(kind) if protected else None)

    arguments = envelope([{"Value": value}], "update_input")
    bad = {"update_id": "update-bad", "update_name": document["input"]["bad_input_update"],
           "workflow_command_id": "command-bad"}
    good = {"update_id": "update-record", "update_name": document["input"]["committed_update"],
            "workflow_command_id": "command-record", "sequence": 2}
    timer = {"sequence": 1, "timer_id": "recovery-timer", "delay_seconds": document["input"]["timer_delay_seconds"]}
    rows = [
        ("StartAccepted", {}),
        ("WorkflowStarted", {"workflow_type": WORKFLOW_TYPE}),
        ("TimerScheduled", timer),
        ("UpdateAccepted", {**bad, "arguments": arguments}),
        ("UpdateCompleted", {**bad, "exception_type": "update_argument_decode_failed", "message": FIXED_MESSAGE}),
        ("MessageCursorAdvanced", {}),
        ("UpdateAccepted", {**good, "arguments": record_arguments or arguments}),
        ("UpdateApplied", {**good, "arguments": record_arguments or arguments}),
        ("UpdateCompleted", {**good, "result": record_result or envelope({"Value": value}, "update_result")}),
        ("MessageCursorAdvanced", {}),
        ("TimerFired", timer),
    ]
    events = [{"sequence": index, "event_type": event_type, "payload": payload}
              for index, (event_type, payload) in enumerate(rows, start=1)]
    return events[:through] if through is not None else events


async def run_task(workflow_cls: type, events: list[dict[str, Any]], *, task_id: str = "task", attempt: int = 1,
                   worker_id: str | None = None, update_id: str | None = None,
                   protected: bool = False) -> list[httpx.Request]:
    requests: list[httpx.Request] = []
    options: dict[str, Any] = {"payload_protection": PROTECTION} if protected else {}
    async with Client("http://test", worker_token="worker", namespace=NAMESPACE, **options) as client:
        client._cluster_info = {}
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json={"recorded": True}),
        )
        owner = worker_id or f"owner-{next(_WORKER_IDS)}"
        worker = Worker(client, task_queue="updates", worker_id=owner, workflows=[workflow_cls])
        task: dict[str, Any] = {
            "task_id": task_id, "workflow_task_attempt": attempt, "workflow_id": "update-recovery",
            "run_id": "update-run", "namespace": NAMESPACE, "workflow_type": WORKFLOW_TYPE, "history_events": events,
            "arguments": serializer.envelope([], protection=SEALING.bind("workflow_input") if protected else None),
            "payload_codec": "avro",
        }
        if update_id is not None:
            task["workflow_update_id"] = update_id
        await worker._run_workflow_task(task)
    return [request for request in requests if "/worker/workflow-tasks/" in request.url.path]


def body(request: httpx.Request) -> dict[str, Any]:
    document: dict[str, Any] = json.loads(request.content)
    return document


def scanned_text(failure: dict[str, Any]) -> str:
    return ((failure.get("type") or "")[:512] + " " + failure["message"][:4096]).lower()


async def test_shared_fixture_bad_input_fails_the_update_and_a_compatible_worker_completes_the_run() -> None:
    document = fixture()
    expected = document["expected"]
    value = argument_value(document)
    full = history(document)

    # 1. The original worker refuses reject-input's argument: one fail_update, no task fault.
    claimed = expected["claimed_input"]
    (request,) = await run_task(make_workflow("long"), full[:4], update_id="update-bad")
    assert request.url.path.endswith("/complete")
    (command,) = body(request)["commands"]
    assert command["type"] == claimed["command"]
    assert command["update_id"] == "update-bad"
    assert command["exception_type"] == claimed["exception_type"]
    assert claimed["message_policy"] == "fixed_sdk_text"
    assert command["message"] == FIXED_MESSAGE
    assert str(value) not in request.content.decode()
    assert "expected" not in command["message"] and "Value" not in command["message"]
    assert claimed["workflow_task_faults"] == 0 and claimed["run_open"] is True
    assert claimed["update_status"] == "failed"

    # 2. The original worker applies record and returns the original long in the result field.
    (request,) = await run_task(make_workflow("long"), full[:7], update_id="update-record")
    (command,) = body(request)["commands"]
    assert command["type"] == "complete_update"
    assert serializer.decode_envelope(command["result"]) == {"Value": value}
    assert command["result"] == full[8]["payload"]["result"]

    # 3. An incompatible replacement (map binding) claims the timer resume: a fenced task fault.
    committed = expected["committed_history"]
    (fault,) = await run_task(make_workflow("map"), full, task_id="task-resume", attempt=1, worker_id="incompatible")
    assert fault.url.path.endswith("/workflow-tasks/task-resume/fail")
    report = body(fault)
    assert (report["lease_owner"], report["workflow_task_attempt"]) == ("incompatible", 1)
    assert committed["scope"] == "workflow_task"
    assert report["failure"]["reason"] == committed["failure"]["reason"]
    assert type(report["failure"]["sequence"]) is int
    assert report["failure"]["sequence"] == committed["failure"]["sequence"]
    assert full[report["failure"]["sequence"] - 1]["event_type"] == committed["event"]
    assert "commands" not in report and committed["update_commands"] == 0 and committed["run_open"] is True

    # 4. A replacement without record: its own non-blocking incompatibility reason, same sequence.
    missing = expected["missing_handler"]
    (fault,) = await run_task(make_workflow(None), full, task_id="task-resume", attempt=2, worker_id="missing")
    assert fault.url.path.endswith("/workflow-tasks/task-resume/fail")
    report = body(fault)
    assert (report["lease_owner"], report["workflow_task_attempt"]) == ("missing", 2)
    assert report["failure"]["reason"] == missing["failure"]["reason"]
    assert type(report["failure"]["sequence"]) is int
    assert report["failure"]["sequence"] == missing["failure"]["sequence"]
    assert full[report["failure"]["sequence"] - 1]["event_type"] == missing["event"]
    assert "commands" not in report and missing["update_commands"] == 0 and missing["run_open"] is True

    # 5. A compatible replacement completes the same run with the original Avro field.
    recovery = expected["recovery"]
    (final,) = await run_task(make_workflow("long"), full, task_id="task-resume", attempt=3, worker_id="compatible")
    assert final.url.path.endswith("/workflow-tasks/task-resume/complete")
    (complete,) = body(final)["commands"]
    assert complete["type"] == "complete_workflow"
    result = serializer.decode_envelope(complete["result"])
    assert serializer.encode(result["Value"]) == golden_case(recovery["result_field_golden_case"])["wire_base64"]
    canonical = [row["event_type"] for row in full] + ["WorkflowCompleted"]
    assert canonical == recovery["history"]
    assert canonical.count("UpdateApplied") == recovery["successful_applications"]
    assert recovery["same_run"] is True and recovery["run_status"] == "completed"

    # 6. The completed export replays with the compatible registry.
    replayed = replay(make_workflow("long"), full, [], payload_codec="avro")
    assert list(replayed.commands) == [CompleteWorkflow({"Value": value})]


async def test_claimed_envelope_decode_failure_fails_the_update_with_fixed_text() -> None:
    events = history(fixture(), through=3) + [{"sequence": 4, "event_type": "UpdateAccepted", "payload": {
        "update_id": "update-bad", "update_name": "record", "arguments": {"codec": "avro", "blob": "bm90IGF2cm8="},
    }}]
    (request,) = await run_task(make_workflow("long"), events, update_id="update-bad")
    assert request.url.path.endswith("/complete")
    (command,) = body(request)["commands"]
    assert (command["type"], command["exception_type"], command["message"]) == (
        "fail_update", "update_argument_decode_failed", FIXED_MESSAGE,
    )
    assert command["non_retryable"] is True


async def test_a_typed_value_error_raised_by_the_handler_body_is_a_handler_failure() -> None:
    @workflow.defn(name=WORKFLOW_TYPE, typed=True)
    class BodyRaises:
        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            yield ctx.sleep(10)

        @workflow.update("record")
        def record(self, value: int) -> None:
            raise TypedValueError("inner", "str", "got integer")

    events = history(fixture(), through=3) + [{"sequence": 4, "event_type": "UpdateAccepted", "payload": {
        "update_id": "update-body", "update_name": "record", "arguments": serializer.envelope([5]),
    }}]
    (request,) = await run_task(BodyRaises, events, update_id="update-body")
    (command,) = body(request)["commands"]
    assert command["type"] == "fail_update"
    assert command["exception_type"] == "TypedValueError"
    assert command["message"].startswith("update handler failed: ")


@pytest.mark.parametrize("kind", ["binding", "envelope"])
async def test_protected_claimed_update_refusal_is_value_free(kind: str) -> None:
    pytest.importorskip("nacl.bindings")
    secret = "4111-1111-SECRET-CARD"
    if kind == "binding":
        arguments = serializer.envelope([{"Value": secret}], protection=SEALING.bind("update_input"))
    else:
        arguments = {"codec": "avro", "blob": serializer.envelope([secret])["blob"]}
    events = history(fixture(), through=3, protected=True) + [{"sequence": 4, "event_type": "UpdateAccepted",
                                                               "payload": {"update_id": "update-bad",
                                                                           "update_name": "record",
                                                                           "arguments": arguments}}]
    (request,) = await run_task(make_workflow("long"), events, update_id="update-bad", protected=True)
    assert request.url.path.endswith("/complete")
    (command,) = body(request)["commands"]
    assert (command["type"], command["exception_type"], command["message"]) == (
        "fail_update", "update_argument_decode_failed", FIXED_MESSAGE,
    )
    assert secret not in request.content.decode()


async def test_committed_update_envelope_that_does_not_decode_faults_at_the_accepted_sequence() -> None:
    events = history(fixture(), record_arguments={"codec": "avro", "blob": "bm90IGF2cm8="})
    (fault,) = await run_task(make_workflow("long"), events, task_id="task-env")
    failure = body(fault)["failure"]
    assert fault.url.path.endswith("/fail")
    assert (failure["reason"], failure["sequence"], failure["type"]) == (
        "payload_type_mismatch", 7, "PayloadTypeMismatch",
    )
    assert not [marker for marker in NATIVE_REPLAY_BLOCK_MARKERS if marker in scanned_text(failure)]


async def test_protected_committed_update_mismatch_keeps_the_value_out_of_the_report() -> None:
    pytest.importorskip("nacl.bindings")
    document = fixture()
    (fault,) = await run_task(make_workflow("map"), history(document, protected=True), protected=True)
    failure = body(fault)["failure"]
    assert (failure["reason"], failure["sequence"]) == ("payload_type_mismatch", 7)
    assert str(argument_value(document)) not in fault.content.decode()
    assert "the protected value is not shown" in failure["stack_trace"]


async def test_an_undecodable_recorded_update_result_faults_at_the_completed_sequence() -> None:
    events = history(fixture(), record_result={"codec": "avro", "blob": "bm90IGF2cm8="})
    (fault,) = await run_task(make_workflow("long"), events)
    failure = body(fault)["failure"]
    assert (failure["reason"], failure["sequence"], failure["type"]) == (
        "payload_type_mismatch", 9, "PayloadTypeMismatch",
    )


@pytest.mark.parametrize("outcome", ["raises", "unencodable", "different"])
async def test_a_recorded_success_that_replay_does_not_reproduce_blocks_replay(outcome: str) -> None:
    (fault,) = await run_task(make_workflow("long", record_outcome=outcome), history(fixture()))
    assert fault.url.path.endswith("/fail")
    failure = body(fault)["failure"]
    assert failure["reason"] == "recorded_command_detail_mismatch"
    assert failure["type"] == "NonDeterministicReplayError"
    assert "sequence" not in failure
    assert "fail_workflow" not in fault.content.decode()


@pytest.mark.parametrize(("record_kind", "reason", "failure_type"), [
    ("map", "payload_type_mismatch", "PayloadTypeMismatch"),
    (None, "update_handler_unavailable", "UpdateHandlerUnavailable"),
])
async def test_a_later_claimed_update_faults_the_task_instead_of_failing_the_update(
    record_kind: str | None, reason: str, failure_type: str,
) -> None:
    """Replaying a committed update before a newly claimed one faults the task, never the new update."""
    events = history(fixture(), through=10) + [{"sequence": 11, "event_type": "UpdateAccepted", "payload": {
        "update_id": "update-next", "update_name": "reject-input", "arguments": serializer.envelope([{"Value": {}}]),
    }}]
    owner = f"next-owner-{reason}"
    (fault,) = await run_task(make_workflow(record_kind), events, update_id="update-next", attempt=4,
                              worker_id=owner)
    assert fault.url.path.endswith("/fail")
    report = body(fault)
    assert (report["lease_owner"], report["workflow_task_attempt"]) == (owner, 4)
    failure = report["failure"]
    assert (failure["reason"], failure["sequence"], failure["type"]) == (reason, 7, failure_type)
    assert not [marker for marker in NATIVE_REPLAY_BLOCK_MARKERS if marker in scanned_text(failure)]


async def test_the_missing_handler_fault_keeps_the_update_name_out_of_the_scanned_text() -> None:
    (fault,) = await run_task(make_workflow(None), history(fixture()))
    failure = body(fault)["failure"]
    assert "'record'" not in failure["message"]
    assert "'record'" in failure["stack_trace"]
    assert not [marker for marker in NATIVE_REPLAY_BLOCK_MARKERS if marker in scanned_text(failure)]


async def observe_update_case(scenario: str) -> dict[str, Any]:
    """Regression-corpus runner: the worker's report for one durable-workflow/.github#548 case."""
    document = fixture()
    if scenario == "claimed_input":
        (request,) = await run_task(make_workflow("long"), history(document, through=4), update_id="update-bad")
        (command,) = body(request)["commands"]
        return {"endpoint": request.url.path.rsplit("/", 1)[-1], "command": command["type"],
                "exception_type": command["exception_type"], "message": command["message"]}
    workflow_cls = {
        "committed_history": lambda: make_workflow("map"),
        "missing_handler": lambda: make_workflow(None),
        "recorded_success_raises": lambda: make_workflow("long", record_outcome="raises"),
    }[scenario]()
    (fault,) = await run_task(workflow_cls, history(document))
    failure = body(fault)["failure"]
    return {"endpoint": fault.url.path.rsplit("/", 1)[-1], "type": failure["type"], "reason": failure["reason"],
            "sequence": failure.get("sequence"), "fail_workflow_sent": "fail_workflow" in fault.content.decode()}
