"""Decode diagnostics never leak protected plaintext into failure bodies.

With payload protection, decoded values are plaintext of encrypted payloads.
Decoder detail, constructor messages and tracebacks can quote them, so a
failure sent to the server keeps only structure: sequences, the field path and
the declared type. Without protection, diagnostics are unchanged.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

import httpx
import pytest

from durable_workflow import (
    Client,
    PayloadProtection,
    TypedValueError,
    Worker,
    activity,
    serializer,
    workflow,
)
from durable_workflow._activity_process import CallbackInvocation
from durable_workflow._failure_reporting import exception_message, failure_stack_trace
from durable_workflow._payload_protection import BoundaryKind, NamespacePayloadProtection
from durable_workflow._typed_values import decode_payload_value, protected_diagnostics
from durable_workflow.activity import ActivityInfo

pytest.importorskip("nacl.bindings")

NAMESPACE = "protected-diagnostics"
KEY = bytes(range(32))
PROTECTION = PayloadProtection({"v1": KEY}, active_key_id="v1")
SEALING = NamespacePayloadProtection(PROTECTION, NAMESPACE)
SECRET = "4111-1111-SECRET-CARD"


@dataclass
class Card:
    number: str

    def __post_init__(self) -> None:
        # Application validation that quotes the (decrypted) value.
        if not self.number.isdigit():
            raise AssertionError(f"rejected card {self.number}")


def sealed(value: Any, kind: BoundaryKind) -> dict[str, str]:
    return serializer.envelope(value, protection=SEALING.bind(kind))


async def run_workflow_task(workflow_cls: type, events: list[dict[str, Any]], *, protected: bool,
                            arguments: Any = None) -> dict[str, Any]:
    requests: list[httpx.Request] = []
    options: dict[str, Any] = {"payload_protection": PROTECTION} if protected else {}
    async with Client("http://test", worker_token="worker", namespace=NAMESPACE, **options) as client:
        client._cluster_info = {}
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json={"recorded": True}),
        )
        worker = Worker(client, task_queue="q", worker_id="owner", workflows=[workflow_cls])
        await worker._run_workflow_task({
            "task_id": "task", "workflow_task_attempt": 1, "workflow_id": "wf", "run_id": "run",
            "namespace": NAMESPACE, "workflow_type": workflow_cls.__workflow_name__,
            "history_events": events, "payload_codec": "avro",
            "arguments": arguments if arguments is not None else (
                sealed([], "workflow_input") if protected else serializer.envelope([])
            ),
        })
    (request,) = [r for r in requests if "/worker/workflow-tasks/task/" in r.url.path]
    return {"path": request.url.path, "body": json.loads(request.content)}


def result_history(result: Any) -> list[dict[str, Any]]:
    activity_ = {"sequence": 1, "activity_execution_id": "a1", "activity_type": "card.lookup"}
    return [
        {"sequence": 1, "event_type": "WorkflowStarted", "payload": {"workflow_type": "x"}},
        {"sequence": 2, "event_type": "ActivityScheduled", "payload": activity_},
        {"sequence": 3, "event_type": "ActivityCompleted", "payload": {**activity_, "result": result,
                                                                        "payload_codec": "avro"}},
    ]


@workflow.defn(name="tests.protected.card-result")
class CardResult:
    def run(self, ctx):  # type: ignore[no-untyped-def]
        card = yield ctx.schedule_activity("card.lookup", [], result_type=Card)
        return card.number


@workflow.defn(name="tests.protected.int-result")
class IntResult:
    def run(self, ctx):  # type: ignore[no-untyped-def]
        value = yield ctx.schedule_activity("card.lookup", [], result_type=int)
        return value


def text_of(body: dict[str, Any]) -> str:
    return json.dumps(body)


async def test_protected_result_binding_fault_never_quotes_the_decrypted_value() -> None:
    result = serializer.encode({"number": SECRET}, protection=SEALING.bind("activity_result"))
    sent = await run_workflow_task(CardResult, result_history(result), protected=True)
    assert sent["path"].endswith("/fail")
    failure = sent["body"]["failure"]
    assert (failure["reason"], failure["sequence"]) == ("payload_type_mismatch", 3)
    assert SECRET not in text_of(sent["body"])
    assert "rejected card" not in text_of(sent["body"])
    assert "activity result: expected Card; the protected value is not shown" in failure["stack_trace"]
    assert "workflow sequence 1, history sequence 3" in failure["stack_trace"]


async def test_protected_result_kind_mismatch_reports_structure_only() -> None:
    result = serializer.encode({"number": SECRET}, protection=SEALING.bind("activity_result"))
    sent = await run_workflow_task(IntResult, result_history(result), protected=True)
    failure = sent["body"]["failure"]
    assert SECRET not in text_of(sent["body"])
    assert "got object" not in failure["stack_trace"]
    assert "activity result: expected int" in failure["stack_trace"]


async def test_unprotected_result_binding_diagnostics_are_unchanged() -> None:
    sent = await run_workflow_task(IntResult, result_history(serializer.encode({"number": "x"})), protected=False)
    failure = sent["body"]["failure"]
    assert failure["reason"] == "payload_type_mismatch"
    # The ordinary chained traceback with the decoder detail is still reported.
    assert "Traceback" in failure["stack_trace"]
    assert "activity result: expected int; got object" in failure["stack_trace"]


@workflow.defn(name="tests.protected.typed-input", typed=True)
class TypedInput:
    def run(self, ctx, card: Card):  # type: ignore[no-untyped-def]
        return card.number
        yield  # pragma: no cover


async def test_protected_typed_workflow_input_failure_never_quotes_the_value() -> None:
    start = sealed([{"number": SECRET}], "workflow_input")
    events = [{"sequence": 1, "event_type": "WorkflowStarted",
               "payload": {"workflow_type": "tests.protected.typed-input", "input": start}}]
    sent = await run_workflow_task(TypedInput, events, protected=True, arguments=start)
    assert SECRET not in text_of(sent["body"])
    assert "rejected card" not in text_of(sent["body"])
    (command,) = sent["body"]["commands"]
    assert command["type"] == "fail_workflow"
    assert command["message"] == "card: expected Card; the protected value is not shown"


async def test_unprotected_typed_workflow_input_failure_is_unchanged() -> None:
    start = serializer.envelope([{"number": SECRET}])
    events = [{"sequence": 1, "event_type": "WorkflowStarted",
               "payload": {"workflow_type": "tests.protected.typed-input", "input": start}}]
    sent = await run_workflow_task(TypedInput, events, protected=False, arguments=start)
    # Without protection the application's own validation message is reported as before.
    assert "rejected card" in text_of(sent["body"])


@activity.defn(name="card.charge", typed=True)
def charge(card: Card) -> str:
    return card.number


async def run_activity(protected: bool) -> dict[str, Any]:
    requests: list[httpx.Request] = []
    options: dict[str, Any] = {"payload_protection": PROTECTION} if protected else {}
    async with Client("http://test", worker_token="worker", namespace=NAMESPACE, **options) as client:
        client._cluster_info = {}
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json={"recorded": True}),
        )
        worker = Worker(client, task_queue="q", worker_id="owner", activities=[charge])
        arguments = ([{"number": SECRET}])
        envelope = sealed(arguments, "activity_input") if protected else serializer.envelope(arguments)
        try:
            await worker._run_activity_task({
                "task_id": "act", "activity_attempt_id": "attempt", "activity_type": "card.charge",
                "namespace": NAMESPACE, "payload_codec": "avro", "arguments": envelope,
            })
        finally:
            await worker.stop()
    (request,) = [r for r in requests if r.url.path.endswith("/activity-tasks/act/fail")]
    return json.loads(request.content)


async def test_protected_typed_activity_argument_failure_never_quotes_the_value() -> None:
    body = await run_activity(protected=True)
    assert SECRET not in text_of(body)
    assert "rejected card" not in text_of(body)
    assert body["failure"]["message"] == "card: expected Card; the protected value is not shown"
    assert body["failure"]["stack_trace"] == body["failure"]["message"]


async def test_unprotected_typed_activity_argument_failure_is_unchanged() -> None:
    body = await run_activity(protected=False)
    assert "rejected card" in text_of(body)


def test_protected_context_reports_structure_only_and_unprotected_keeps_detail() -> None:
    error = TypedValueError("activity result.status", "Status", "the string is not a member")
    assert exception_message(error) == "activity result.status: expected Status; the string is not a member"
    with protected_diagnostics(True):
        assert exception_message(error) == "activity result.status: expected Status; the protected value is not shown"
        assert failure_stack_trace(error) == exception_message(error)
    with protected_diagnostics(True), pytest.raises(TypedValueError) as refused:
        decode_payload_value({"number": SECRET}, Card, "activity result")
    assert refused.value.__cause__ is None and refused.value.__suppress_context__
    assert SECRET not in str(refused.value)
    with pytest.raises(AssertionError, match="rejected card"):
        decode_payload_value({"number": SECRET}, Card, "activity result")


def test_supervised_callback_captures_the_protected_context() -> None:
    info = ActivityInfo("t", "card.charge", "a", 1, "q", "w")
    with protected_diagnostics(True):
        assert CallbackInvocation(charge, (), info, {}).protected_diagnostics is True
    assert CallbackInvocation(charge, (), info, {}).protected_diagnostics is False


async def observe_protected_result_fault() -> dict[str, Any]:
    """Regression-corpus runner: the protected result-binding fault body."""
    result = serializer.encode({"number": SECRET}, protection=SEALING.bind("activity_result"))
    sent = await run_workflow_task(CardResult, result_history(result), protected=True)
    failure = sent["body"]["failure"]
    return {
        "reason": failure["reason"], "sequence": failure["sequence"],
        "plaintext_in_failure": SECRET in text_of(sent["body"]) or "rejected card" in text_of(sent["body"]),
        "stack_trace": failure["stack_trace"],
    }
