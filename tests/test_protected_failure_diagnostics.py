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
    ActivityFailure,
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
from durable_workflow.errors import SagaCompensationFailed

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


def sealed_plaintext(plaintext: bytes, kind: BoundaryKind) -> dict[str, str]:
    """A real XChaCha20-Poly1305 envelope around arbitrary (here undecodable) plaintext."""
    import base64
    import io

    from fastavro import schemaless_writer

    from durable_workflow._payload_protection import (
        _ALGORITHM,
        _PROTECTED_FRAME,
        _VERSION,
        ProtectionContext,
        _protected_schema,
    )

    nonce = bytes(24)
    context = ProtectionContext(NAMESPACE, kind)
    ciphertext = PROTECTION._encrypt(plaintext, context._aad("v1"), nonce, KEY)
    frame = io.BytesIO(_PROTECTED_FRAME)
    frame.seek(len(_PROTECTED_FRAME))
    schemaless_writer(frame, _protected_schema(), {
        "dw_protected": _VERSION, "alg": _ALGORITHM, "key_id": "v1", "nonce": nonce, "ciphertext": ciphertext,
    })
    return {"codec": "avro", "blob": base64.b64encode(frame.getvalue()).decode("ascii")}


@activity.defn(name="card.plain")
def plain(*args: Any) -> str:
    return "unreachable"


class _Opaque:
    def __repr__(self) -> str:
        return f"<opaque {SECRET}>"


@activity.defn(name="card.opaque-result")
def opaque_result() -> Any:
    return _Opaque()


@activity.defn(name="card.cancelled")
def cancelled() -> None:
    from durable_workflow import ActivityCancelled

    raise ActivityCancelled(f"cancelled while charging {SECRET}")


async def protected_activity_requests(
    activity_fn: Any, arguments: dict[str, str], **options: Any,
) -> list[httpx.Request]:
    requests: list[httpx.Request] = []
    status = {"recorded": True, "task_id": "act", "activity_attempt_id": "attempt", "lease_owner": "owner",
              "can_continue": True, "cancel_requested": False, "reason": None, "heartbeat_recorded": False,
              "lease_expires_at": "2100-01-01T00:00:00Z", "deadlines": None, "worker_session": None}
    async with Client("http://test", worker_token="worker", namespace=NAMESPACE, payload_protection=PROTECTION) as c:
        c._cluster_info = {}
        c._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json=status),
        )
        worker = Worker(c, task_queue="q", worker_id="owner", activities=[activity_fn], **options)
        try:
            await worker._run_activity_task({
                "task_id": "act", "activity_attempt_id": "attempt",
                "activity_type": activity_fn.__activity_name__,
                "namespace": NAMESPACE, "payload_codec": "avro", "arguments": arguments,
            })
        finally:
            await worker.stop()
    return [r for r in requests if "/activity-tasks/act/" in r.url.path]


async def test_encrypted_activity_input_that_fails_to_decode_never_shows_the_plaintext() -> None:
    from durable_workflow._payload_protection import _PLAIN_FRAME

    # Authenticated ciphertext whose plaintext is not a valid Avro Value datum.
    arguments = sealed_plaintext(_PLAIN_FRAME + SECRET.encode() * 4, "activity_input")
    (fail,) = await protected_activity_requests(plain, arguments)
    assert fail.url.path.endswith("/fail")
    body = json.loads(fail.content)
    assert SECRET not in text_of(body)
    assert body["failure"]["message"] == (
        "cannot decode protected activity arguments with codec 'avro': PayloadProtectionError "
        "(payload_plaintext_invalid); the protected value is not shown"
    )
    assert body["failure"]["stack_trace"] == body["failure"]["message"]
    assert body["failure"]["non_retryable"] is True


async def test_protected_activity_result_encode_failure_sends_no_plaintext() -> None:
    requests = await protected_activity_requests(opaque_result, sealed([], "activity_input"))
    # The result cannot be encoded, so nothing is published for the attempt (its
    # lease expires); in particular no body carries the value.
    assert not [r for r in requests if r.url.path.endswith(("/complete", "/fail"))]
    assert all(SECRET not in request.content.decode() for request in requests)


async def test_protected_activity_cancellation_reports_fixed_text() -> None:
    (fail,) = await protected_activity_requests(cancelled, sealed([], "activity_input"))
    body = json.loads(fail.content)
    assert SECRET not in text_of(body)
    assert body["failure"]["message"] == "activity cancelled"


@activity.defn(name="card.heartbeat")
async def heartbeat_with_details() -> None:
    await activity.context().heartbeat({"card": SECRET})
    await activity.context().heartbeat({"card": SECRET})


@activity.defn(name="card.heartbeat-sync")
def heartbeat_with_details_sync() -> None:
    activity.context().heartbeat_sync({"card": SECRET})
    activity.context().heartbeat_sync({"card": SECRET})


@activity.defn(name="card.heartbeat-alone")
async def heartbeat_without_details() -> None:
    await activity.context().heartbeat()


@activity.defn(name="card.declined")
def declined() -> None:
    raise ActivityFailure("CardDeclined", "declined", details={"card": SECRET})


@pytest.mark.parametrize(("fn", "processes"), [
    (heartbeat_with_details, False), (heartbeat_with_details, True), (heartbeat_with_details_sync, False)])
async def test_a_heartbeat_goes_out_without_its_details(
    fn: Any, processes: bool, caplog: pytest.LogCaptureFixture,
) -> None:
    requests = await protected_activity_requests(fn, sealed([], "activity_input"), activity_processes=processes)
    assert all(SECRET not in request.content.decode() for request in requests)
    sent = [r for r in requests if r.url.path.endswith("/heartbeat")]
    assert len(sent) == 2 and all("details" not in json.loads(request.content) for request in sent)
    assert [r for r in requests if r.url.path.endswith("/complete")]
    assert caplog.text.count("sent a heartbeat without its details") == 1


async def test_a_heartbeat_without_details_goes_out_under_protection() -> None:
    requests = await protected_activity_requests(heartbeat_without_details, sealed([], "activity_input"))
    assert [r.url.path.rsplit("/", 1)[1] for r in requests][-2:] == ["heartbeat", "complete"]


@pytest.mark.parametrize("processes", [False, True])
async def test_a_failure_with_details_is_reported_without_them(
    processes: bool, caplog: pytest.LogCaptureFixture,
) -> None:
    requests = await protected_activity_requests(declined, sealed([], "activity_input"), activity_processes=processes)
    (fail,) = [r for r in requests if r.url.path.endswith("/fail")]
    failure = json.loads(fail.content)["failure"]
    assert (failure["type"], failure["message"]) == ("CardDeclined", "declined")
    assert "details" not in failure and SECRET not in fail.content.decode()
    assert "reported a failure without its details" in caplog.text


# Failure reports built by the task dispatchers and for the workflow start
# input (sdk-python#428).


class _BindStartInput:
    """Application interceptor that binds the start input itself and lets a refusal escape."""

    def __init__(self, protected: bool) -> None:
        self.protected = protected
        self.errors: list[BaseException] = []

    async def execute_workflow_task(self, context: Any, next: Any) -> Any:
        start = serializer.decode_envelope(
            context.task["arguments"], codec="avro",
            protection=SEALING.bind("workflow_input") if self.protected else None,
        )
        try:
            decode_payload_value(start[0], Card, "card")
        except BaseException as error:
            self.errors.append(error)
            raise
        return await next(context)

    async def execute_activity(self, context: Any, next: Any) -> Any:
        return await next(context)

    async def execute_query_task(self, context: Any, next: Any) -> Any:
        return await next(context)


async def dispatch_workflow_task(*, protected: bool, arguments: dict[str, str],
                                 interceptor: Any = None) -> dict[str, Any]:
    """Drive a workflow task through the dispatcher and return the task request body."""
    requests: list[httpx.Request] = []
    options: dict[str, Any] = {"payload_protection": PROTECTION} if protected else {}
    async with Client("http://test", worker_token="worker", namespace=NAMESPACE, **options) as client:
        client._cluster_info = {}
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json={"recorded": True}),
        )
        worker = Worker(client, task_queue="q", worker_id="owner", workflows=[TypedInput],
                        interceptors=[interceptor] if interceptor is not None else [])
        await worker._dispatch_workflow_task({
            "task_id": "task", "workflow_task_attempt": 1, "workflow_id": "wf", "run_id": "run",
            "namespace": NAMESPACE, "workflow_type": TypedInput.__workflow_name__,
            "history_events": [{"sequence": 1, "event_type": "WorkflowStarted",
                                "payload": {"workflow_type": TypedInput.__workflow_name__, "input": arguments}}],
            "payload_codec": "avro", "arguments": arguments,
        })
    (request,) = [r for r in requests if "/worker/workflow-tasks/task/" in r.url.path]
    assert request.url.path.endswith("/fail")
    return json.loads(request.content)


async def test_protected_unhandled_workflow_task_error_reports_structure_only() -> None:
    interceptor = _BindStartInput(protected=True)
    body = await dispatch_workflow_task(protected=True, arguments=sealed([{"number": SECRET}], "workflow_input"),
                                        interceptor=interceptor)
    (error,) = interceptor.errors
    assert isinstance(error, TypedValueError)
    assert SECRET not in text_of(body)
    assert "rejected card" not in text_of(body)
    failure = body["failure"]
    assert failure["message"] == (
        "unhandled workflow task execution error: card: expected Card; the protected value is not shown"
    )
    assert failure["stack_trace"] == "card: expected Card; the protected value is not shown"
    assert failure["type"] == "TypedValueError"


async def test_unprotected_unhandled_workflow_task_error_report_is_unchanged() -> None:
    import traceback

    interceptor = _BindStartInput(protected=False)
    body = await dispatch_workflow_task(protected=False, arguments=serializer.envelope([{"number": SECRET}]),
                                        interceptor=interceptor)
    (error,) = interceptor.errors
    # Without protection the application's own error escapes and is reported verbatim.
    assert isinstance(error, AssertionError)
    failure = body["failure"]
    assert failure["message"] == f"unhandled workflow task execution error: rejected card {SECRET}"
    assert failure["type"] == "AssertionError"
    assert failure["stack_trace"] == "".join(traceback.format_exception(type(error), error, error.__traceback__))
    assert failure["stack_trace"].startswith("Traceback (most recent call last):")


async def test_unhandled_error_report_runs_inside_the_dispatcher_protected_scope() -> None:
    from durable_workflow._typed_values import diagnostics_protected

    seen: list[bool] = []
    async with Client("http://test", worker_token="worker", namespace=NAMESPACE,
                      payload_protection=PROTECTION) as client:
        worker = Worker(client, task_queue="q", worker_id="owner", workflows=[TypedInput])

        async def fail(task: dict[str, Any]) -> None:
            raise RuntimeError("boom")

        async def report(task: dict[str, Any], error: Exception) -> None:
            seen.append(diagnostics_protected())

        worker._run_workflow_task = fail  # type: ignore[method-assign]
        worker._report_unhandled_workflow_task_error = report  # type: ignore[method-assign]
        await worker._dispatch_workflow_task({"task_id": "task"})
    assert seen == [True]
    assert diagnostics_protected() is False


async def test_protected_workflow_start_input_decode_failure_never_shows_the_plaintext() -> None:
    from durable_workflow._payload_protection import _PLAIN_FRAME

    # Authenticated ciphertext whose plaintext is not a valid Avro Value datum.
    arguments = sealed_plaintext(_PLAIN_FRAME + SECRET.encode() * 4, "workflow_input")
    body = await dispatch_workflow_task(protected=True, arguments=arguments)
    assert SECRET not in text_of(body)
    failure = body["failure"]
    assert failure["message"] == (
        "cannot decode workflow start input with codec 'avro': PayloadProtectionError "
        "(payload_plaintext_invalid); the protected value is not shown"
    )
    assert failure["stack_trace"] == failure["message"]
    assert failure["type"] == "PayloadProtectionError"
    # The Server keys its replay-block classification on this message prefix.
    assert failure["message"].startswith("cannot decode workflow start input")


async def test_unprotected_workflow_start_input_decode_failure_report_is_unchanged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    import base64
    import traceback

    arguments = {"codec": "avro", "blob": base64.b64encode(b"\xff" * 16).decode("ascii")}
    with caplog.at_level("ERROR", logger="durable_workflow.worker"):
        body = await dispatch_workflow_task(protected=False, arguments=arguments)
    (record,) = [r for r in caplog.records if r.getMessage().startswith("task task start input decode failed")]
    assert record.exc_info is not None
    error = record.exc_info[1]
    assert error is not None
    failure = body["failure"]
    assert failure["message"] == (
        f"cannot decode workflow start input with codec 'avro': {error}. "
        "Verify the start input bytes match the declared codec and writer schema."
    )
    assert failure["type"] == type(error).__name__
    assert failure["stack_trace"] == "".join(traceback.format_exception(type(error), error, error.__traceback__))
    assert failure["stack_trace"].startswith("Traceback (most recent call last):")


def test_the_message_of_a_failed_compensation_is_protected_like_every_other() -> None:
    with pytest.raises(TypedValueError) as caught:
        decode_payload_value({"number": "x"}, int)
    error = caught.value

    def text() -> str:
        return str(SagaCompensationFailed(
            error, error, compensation_activity_type="refund", compensation_registration_order=1))

    assert text().count("got object") == 2
    with protected_diagnostics(True):
        assert text().count("expected int; the protected value is not shown") == 2 and "got object" not in text()
