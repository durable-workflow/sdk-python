"""Signal delivery and replay classification (durable-workflow/sdk-python#439).

Python signal handlers change workflow state, and every workflow task replays
each ``SignalReceived`` row through its handler. The worker distinguishes:

* Recorded signal arguments that this worker cannot decode, or that do not
  bind to its handler, fault the workflow task with ``payload_type_mismatch``
  at the ``SignalReceived`` history sequence. The run stays open for a
  compatible worker.
* A signal that history records as applied (``SignalApplied``) and that this
  worker registers no handler for faults the task with
  ``signal_handler_unavailable``. The run stays open.
* A handler that raises on the signal's first application faults the task with
  ``signal_handler_failed``. It does not block replay, so a fixed worker
  resumes the run. A handler that raises while replaying a recorded
  application raises the replay-blocking ``recorded_command_detail_mismatch``.

Each report keeps the lease fence and uses fixed failure text. Handler detail
goes only in the bounded stack trace, which is value-free under payload
protection.
"""
from __future__ import annotations

import dataclasses
import itertools
import json
from typing import Any

import httpx
import pytest

from durable_workflow import (
    Client,
    PayloadProtection,
    SignalHandlerFailed,
    SignalHandlerUnavailable,
    Worker,
    serializer,
    workflow,
)
from durable_workflow._payload_protection import NamespacePayloadProtection
from durable_workflow.errors import NonDeterministicReplayError, PayloadTypeMismatch, WorkflowPayloadDecodeError
from durable_workflow.workflow import CompleteWorkflow, WorkflowContext, replay
from tests.test_activity_result_decode_recovery import NATIVE_REPLAY_BLOCK_MARKERS

WORKFLOW_TYPE = "tests.signal-delivery-recovery"
NAMESPACE = "signal-delivery-recovery"
PROTECTION = PayloadProtection({"v1": bytes(range(32))}, active_key_id="v1")
SEALING = NamespacePayloadProtection(PROTECTION, NAMESPACE)
VALUE = 4242
SECRET = "4111-1111-SECRET-CARD"
#: History sequence of the SignalReceived row in :func:`history`.
RECEIVED = 4
NON_BLOCKING = {"payload_type_mismatch", "signal_handler_unavailable", "signal_handler_failed"}
_WORKER_IDS = itertools.count()

_BINDINGS: dict[str, Any] = {"long": int, "map": dict[str, int]}


def make_workflow(record_kind: str | None, *, raises: str | None = None, catch: bool = False,
                  condition: bool = False, caught: list[str] | None = None) -> type:
    """The workflow, with ``record`` bound to *record_kind* (``None``: not registered).

    ``raises`` makes the registered handler raise with that message. ``catch``
    wraps the workflow's wait in a broad ``except`` to show that workflow code
    never receives a signal fault. ``condition`` waits for the signal with
    ``wait_condition`` inside ``except BaseException`` instead of sleeping, and
    then sleeps; anything caught is appended to *caught*.
    """
    seen = caught if caught is not None else []

    class SignalRecovery:
        def __init__(self) -> None:
            self.value: Any = None
            self.caught = seen

        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            if condition:
                try:
                    yield ctx.wait_condition(lambda: self.value is not None, key="record")
                except BaseException as error:  # pragma: no cover - asserted never reached
                    self.caught.append(type(error).__name__)
                    raise
                yield ctx.sleep(600)
            elif catch:
                try:
                    yield ctx.sleep(10)
                except Exception as error:  # pragma: no cover - asserted never reached
                    self.caught.append(type(error).__name__)
            else:
                yield ctx.sleep(10)
            return {"Value": self.value, "caught": list(self.caught)}

    if record_kind is not None:
        record_input = dataclasses.make_dataclass("RecordInput", [("Value", _BINDINGS[record_kind])])

        def record(self: Any, request: Any) -> None:
            if raises is not None:
                raise RuntimeError(raises)
            self.value = request.Value

        record.__annotations__ = {"request": record_input, "return": None}
        SignalRecovery.record = workflow.signal("record")(record)  # type: ignore[attr-defined]
    return workflow.defn(name=WORKFLOW_TYPE, typed=True)(SignalRecovery)


def uncontracted_history(*, evidence: tuple[str, ...] = ("cursor", "satisfied")) -> list[dict[str, Any]]:
    """Native 3.35.0's history for a run started before any worker registered (no captured contract).

    A condition wait takes the signal: Native records ``MessageCursorAdvanced``
    and ``ConditionWaitSatisfied`` naming the signal, and no ``SignalApplied``.
    *evidence* selects which of those two rows remain.
    """
    instance = "signal-recovery"
    wait = {"condition_wait_id": "wait-1", "condition_wait_occurrence_id": "python:condition-wait:0",
            "condition_key": "record", "sequence": 1}
    rows: list[tuple[str, dict[str, Any]]] = [
        ("StartAccepted", {}),
        ("WorkflowStarted", {"workflow_type": WORKFLOW_TYPE}),
        ("ConditionWaitOpened", wait),
        ("SignalReceived", {"workflow_command_id": "command-1", "signal_id": "signal-1",
                            "workflow_instance_id": instance, "workflow_run_id": "signal-run",
                            "signal_name": "record", "signal_wait_id": "signal-command:command-1",
                            "arguments": serializer.envelope([{"Value": VALUE}]), "payload_codec": "avro",
                            "command": {"id": "command-1", "message_sequence": 1}}),
    ]
    if "cursor" in evidence:
        rows.append(("MessageCursorAdvanced", {"stream_key": f"instance:{instance}", "previous_position": 0,
                                               "new_position": 1}))
    if "satisfied" in evidence:
        rows.append(("ConditionWaitSatisfied", {**wait, "workflow_signal_id": "signal-1", "signal_name": "record",
                                                "signal_wait_id": "signal-command:command-1"}))
    if evidence:
        rows.append(("TimerScheduled", {"sequence": 2, "timer_id": "after-signal", "delay_seconds": 600}))
    events = [{"sequence": index, "event_type": event_type, "payload": payload}
              for index, (event_type, payload) in enumerate(rows, start=1)]
    assert events[RECEIVED - 1]["event_type"] == "SignalReceived"
    return events


def history(*, applied: bool = True, fired: bool = True, protected: bool = False, arguments: Any = None,
            signal_name: str = "record") -> list[dict[str, Any]]:
    """A Native-shaped run: a timer, one signal received (and applied), then the timer fires."""
    sealing = SEALING.bind("signal_input") if protected else None
    envelope = arguments if arguments is not None else serializer.envelope([{"Value": VALUE}], protection=sealing)
    identity = {"signal_id": "signal-1", "workflow_command_id": "command-1", "signal_name": signal_name}
    timer = {"sequence": 1, "timer_id": "recovery-timer", "delay_seconds": 10}
    rows: list[tuple[str, dict[str, Any]]] = [
        ("StartAccepted", {}),
        ("WorkflowStarted", {"workflow_type": WORKFLOW_TYPE}),
        ("TimerScheduled", timer),
        ("SignalReceived", {**identity, "workflow_instance_id": "signal-recovery",
                            "workflow_run_id": "signal-run", "arguments": envelope}),
    ]
    if applied:
        rows += [("MessageCursorAdvanced", {}), ("SignalApplied", {**identity, "value": envelope})]
    if fired:
        rows.append(("TimerFired", timer))
    events = [{"sequence": index, "event_type": event_type, "payload": payload}
              for index, (event_type, payload) in enumerate(rows, start=1)]
    assert events[RECEIVED - 1]["event_type"] == "SignalReceived"
    return events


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
        worker = Worker(client, task_queue="signals", worker_id=owner, workflows=[workflow_cls])
        task: dict[str, Any] = {
            "task_id": task_id, "workflow_task_attempt": attempt, "workflow_id": "signal-recovery",
            "run_id": "signal-run", "namespace": NAMESPACE, "workflow_type": WORKFLOW_TYPE, "history_events": events,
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
    """What Native and PHP scan for replay-block phrases: type (512) and message (4096)."""
    return ((failure.get("type") or "")[:512] + " " + failure["message"][:4096]).lower()


async def fault_of(workflow_cls: type, events: list[dict[str, Any]], *, attempt: int = 1,
                   owner: str | None = None, protected: bool = False) -> dict[str, Any]:
    """The single fenced workflow-task failure the worker reports, checked for its fence."""
    owner = f"{owner or 'owner'}-{next(_WORKER_IDS)}"
    (request,) = await run_task(workflow_cls, events, task_id="task-fault", attempt=attempt, worker_id=owner,
                                protected=protected)
    assert request.url.path.endswith("/workflow-tasks/task-fault/fail")
    report = body(request)
    assert (report["lease_owner"], report["workflow_task_attempt"]) == (owner, attempt)
    assert "commands" not in report
    assert "fail_workflow" not in request.content.decode()
    failure: dict[str, Any] = report["failure"]
    assert type(failure.get("sequence")) is int
    if failure["reason"] in NON_BLOCKING:
        assert not [marker for marker in NATIVE_REPLAY_BLOCK_MARKERS if marker in scanned_text(failure)]
    if protected:
        assert str(VALUE) not in request.content.decode()
        assert SECRET not in request.content.decode()
    return failure


ARGUMENT_MESSAGE = (
    "The recorded arguments of a received signal cannot be decoded for the signal handler of this worker. "
    "A worker whose signal handler accepts the recorded arguments can resume the run."
)
UNAVAILABLE_MESSAGE = (
    "The recorded signal application has no handler registered on this worker. A worker that registers "
    "the signal handler can resume the run."
)
FAILED_MESSAGE = (
    "The workflow signal handler raised while applying a received signal. A worker whose signal handler "
    "accepts the signal can resume the run."
)


# -- payload_type_mismatch --------------------------------------------------


@pytest.mark.parametrize("protected", [False, True], ids=["plain", "protected"])
@pytest.mark.parametrize("applied", [True, False], ids=["recorded", "first"])
async def test_arguments_that_do_not_bind_fault_at_the_received_sequence(protected: bool, applied: bool) -> None:
    if protected:
        pytest.importorskip("nacl.bindings")
    failure = await fault_of(make_workflow("map"), history(applied=applied, protected=protected),
                             protected=protected)
    assert (failure["type"], failure["reason"], failure["sequence"]) == (
        "PayloadTypeMismatch", "payload_type_mismatch", RECEIVED,
    )
    assert failure["message"] == ARGUMENT_MESSAGE
    if protected:
        assert failure["stack_trace"] == (
            f"PayloadTypeMismatch (history sequence {RECEIVED}): request.Value: expected dict[str, int]; "
            "the protected value is not shown"
        )


@pytest.mark.parametrize("protected", [False, True], ids=["plain", "protected"])
async def test_an_envelope_that_does_not_decode_faults_at_the_received_sequence(protected: bool) -> None:
    if protected:
        pytest.importorskip("nacl.bindings")
    broken = {"codec": "avro", "blob": serializer.envelope([SECRET])["blob"] if protected else "bm90IGF2cm8="}
    failure = await fault_of(make_workflow("long"), history(arguments=broken), protected=protected)
    assert (failure["type"], failure["reason"], failure["sequence"]) == (
        "PayloadTypeMismatch", "payload_type_mismatch", RECEIVED,
    )
    assert failure["message"] == ARGUMENT_MESSAGE
    if protected:
        assert failure["stack_trace"] == (
            f"PayloadTypeMismatch (history sequence {RECEIVED}): WorkflowPayloadDecodeError; "
            "the protected value is not shown"
        )


async def test_an_unsupported_codec_is_a_non_blocking_payload_type_mismatch() -> None:
    unsupported = {"codec": "workflow-serializer-y", "blob": "e30="}
    failure = await fault_of(make_workflow("long"), history(arguments=unsupported))
    assert (failure["reason"], failure["sequence"]) == ("payload_type_mismatch", RECEIVED)
    # The codec diagnostic stays in the unscanned stack trace.
    assert "unsupported_payload_codec" not in scanned_text(failure)
    assert "unsupported_payload_codec" in failure["stack_trace"]


def test_replay_raises_payload_type_mismatch_with_the_decode_error_as_its_cause() -> None:
    with pytest.raises(PayloadTypeMismatch) as raised:
        replay(make_workflow("long"), history(arguments={"codec": "avro", "blob": "bm90IGF2cm8="}), [],
               payload_codec="avro")
    assert (raised.value.recorded, raised.value.history_sequence) == ("signal_arguments", RECEIVED)
    assert isinstance(raised.value.__cause__, WorkflowPayloadDecodeError)


# -- signal_handler_unavailable ----------------------------------------------


@pytest.mark.parametrize("protected", [False, True], ids=["plain", "protected"])
async def test_a_recorded_application_without_its_handler_faults_the_task(protected: bool) -> None:
    if protected:
        pytest.importorskip("nacl.bindings")
    failure = await fault_of(make_workflow(None), history(protected=protected), protected=protected)
    assert (failure["type"], failure["reason"], failure["sequence"]) == (
        "SignalHandlerUnavailable", "signal_handler_unavailable", RECEIVED,
    )
    assert failure["message"] == UNAVAILABLE_MESSAGE
    # The signal name is application-controlled: stack trace only.
    assert "'record'" not in failure["message"]
    assert "'record'" in failure["stack_trace"]


def test_an_unregistered_signal_that_was_never_applied_is_skipped() -> None:
    outcome = replay(make_workflow(None), history(applied=False), [], payload_codec="avro")
    assert list(outcome.commands) == [CompleteWorkflow({"Value": None, "caught": []})]


def test_replay_raises_signal_handler_unavailable() -> None:
    with pytest.raises(SignalHandlerUnavailable) as raised:
        replay(make_workflow(None), history(), [], payload_codec="avro")
    assert (raised.value.reason, raised.value.signal_name, raised.value.history_sequence) == (
        "signal_handler_unavailable", "record", RECEIVED,
    )


# -- signal_handler_failed and recorded_command_detail_mismatch --------------


@pytest.mark.parametrize("catch", [False, True], ids=["plain-wait", "caught-wait"])
async def test_a_handler_that_raises_on_first_application_faults_without_blocking(catch: bool) -> None:
    events = history(applied=False, fired=False)
    failure = await fault_of(make_workflow("long", raises="refused this request", catch=catch), events)
    assert (failure["type"], failure["reason"], failure["sequence"]) == (
        "SignalHandlerFailed", "signal_handler_failed", RECEIVED,
    )
    assert failure["message"] == FAILED_MESSAGE
    assert failure["stack_trace"].startswith("RuntimeError: refused this request\n")


async def test_the_handler_detail_is_bounded_in_the_stack_trace() -> None:
    long_text = "x" * 3000 + "é" * 3000
    failure = await fault_of(make_workflow("long", raises=long_text), history(applied=False))
    assert failure["reason"] == "signal_handler_failed"
    assert len(failure["stack_trace"].encode("utf-8")) <= 4096
    assert failure["stack_trace"].startswith("RuntimeError: xxx")


async def test_a_protected_handler_failure_names_only_the_exception_class() -> None:
    pytest.importorskip("nacl.bindings")
    failure = await fault_of(make_workflow("long", raises=f"card {SECRET} refused"),
                             history(applied=False, protected=True), protected=True)
    assert (failure["reason"], failure["sequence"]) == ("signal_handler_failed", RECEIVED)
    assert failure["stack_trace"] == "the signal handler raised RuntimeError; the protected value is not shown"


@pytest.mark.parametrize("protected", [False, True], ids=["plain", "protected"])
async def test_a_recorded_application_that_now_raises_blocks_replay(protected: bool) -> None:
    if protected:
        pytest.importorskip("nacl.bindings")
    failure = await fault_of(make_workflow("long", raises=f"card {SECRET} refused"), history(protected=protected),
                             protected=protected)
    assert (failure["type"], failure["reason"], failure["sequence"]) == (
        "NonDeterministicReplayError", "recorded_command_detail_mismatch", RECEIVED,
    )
    assert "signal handler no longer reproduces the recorded signal application" in failure["message"]
    if protected:
        assert failure["stack_trace"] == "the signal handler raised RuntimeError; the protected value is not shown"
    else:
        assert failure["stack_trace"].startswith(f"RuntimeError: card {SECRET} refused\n")


def test_replay_separates_first_and_recorded_application_failures() -> None:
    raising = make_workflow("long", raises="refused")
    with pytest.raises(SignalHandlerFailed) as first:
        replay(raising, history(applied=False), [], payload_codec="avro")
    assert (first.value.reason, first.value.history_sequence) == ("signal_handler_failed", RECEIVED)
    assert isinstance(first.value.__cause__, RuntimeError)
    with pytest.raises(NonDeterministicReplayError) as recorded:
        replay(raising, history(), [], payload_codec="avro")
    assert (recorded.value.reason, recorded.value.history_sequence) == ("recorded_command_detail_mismatch", RECEIVED)
    assert isinstance(recorded.value.__cause__, RuntimeError)


# -- same-run recovery --------------------------------------------------------


@pytest.mark.parametrize("protected", [False, True], ids=["plain", "protected"])
async def test_incompatible_workers_fault_and_a_compatible_worker_completes_the_same_run(protected: bool) -> None:
    if protected:
        pytest.importorskip("nacl.bindings")
    full = history(protected=protected)

    # 1. The original worker's first application, before SignalApplied: the timer still waits.
    (request,) = await run_task(make_workflow("long"), history(applied=False, fired=False, protected=protected),
                                worker_id=f"original-{protected}", protected=protected)
    assert request.url.path.endswith("/fail")
    assert body(request)["failure"]["type"] == "WorkflowTaskWaitingForHistory"

    # 2. An incompatible replacement claims the timer resume: payload_type_mismatch.
    failure = await fault_of(make_workflow("map"), full, attempt=1, owner="incompatible", protected=protected)
    assert (failure["reason"], failure["sequence"]) == ("payload_type_mismatch", RECEIVED)

    # 3. A replacement without the handler: signal_handler_unavailable, same sequence.
    failure = await fault_of(make_workflow(None), full, attempt=2, owner="missing", protected=protected)
    assert (failure["reason"], failure["sequence"]) == ("signal_handler_unavailable", RECEIVED)

    # 4. A compatible worker completes the original run with the signal applied once.
    owner = f"compatible-{protected}"
    (final,) = await run_task(make_workflow("long"), full, task_id="task-fault", attempt=3, worker_id=owner,
                              protected=protected)
    assert final.url.path.endswith("/workflow-tasks/task-fault/complete")
    report = body(final)
    assert (report["lease_owner"], report["workflow_task_attempt"]) == (owner, 3)
    (complete,) = report["commands"]
    assert complete["type"] == "complete_workflow"
    if protected:
        assert str(VALUE) not in final.content.decode()
    result = serializer.decode_envelope(
        complete["result"], protection=SEALING.bind("workflow_result") if protected else None,
    )
    assert result == {"Value": VALUE, "caught": []}


async def test_a_fixed_worker_resumes_a_run_whose_first_application_raised() -> None:
    pending = history(applied=False)
    failure = await fault_of(make_workflow("long", raises="refused"), pending, attempt=1, owner="broken")
    assert (failure["reason"], failure["sequence"]) == ("signal_handler_failed", RECEIVED)
    (final,) = await run_task(make_workflow("long"), pending, task_id="task-fault", attempt=2,
                              worker_id=f"fixed-{next(_WORKER_IDS)}")
    assert final.url.path.endswith("/complete")
    (complete,) = body(final)["commands"]
    assert serializer.decode_envelope(complete["result"]) == {"Value": VALUE, "caught": []}


@pytest.mark.parametrize(("workflow_args", "reason", "failure_type"), [
    (("map",), "payload_type_mismatch", "PayloadTypeMismatch"),
    ((None,), "signal_handler_unavailable", "SignalHandlerUnavailable"),
])
async def test_an_update_task_faults_on_a_signal_it_cannot_replay(
    workflow_args: tuple[str | None], reason: str, failure_type: str,
) -> None:
    """Replaying a signal before a newly claimed update faults the task, never the update."""
    events = history(fired=False) + [{"sequence": 7, "event_type": "UpdateAccepted", "payload": {
        "update_id": "update-next", "update_name": "missing", "arguments": serializer.envelope([]),
    }}]
    owner = f"update-owner-{reason}"
    (request,) = await run_task(make_workflow(*workflow_args), events, update_id="update-next", attempt=4,
                                worker_id=owner)
    assert request.url.path.endswith("/fail")
    report = body(request)
    assert (report["lease_owner"], report["workflow_task_attempt"]) == (owner, 4)
    failure = report["failure"]
    assert (failure["reason"], failure["sequence"], failure["type"]) == (reason, RECEIVED, failure_type)
    assert not [marker for marker in NATIVE_REPLAY_BLOCK_MARKERS if marker in scanned_text(failure)]


# -- runs without a captured contract: ConditionWaitSatisfied / MessageCursorAdvanced --


def test_an_uncontracted_run_replays_with_a_compatible_worker() -> None:
    outcome = replay(make_workflow("long", condition=True), uncontracted_history(), [], payload_codec="avro")
    assert outcome.commands == []


@pytest.mark.parametrize("evidence", [("cursor", "satisfied"), ("satisfied",), ("cursor",)],
                         ids=["both", "condition-satisfied", "cursor-advanced"])
async def test_an_uncontracted_recorded_application_that_now_raises_blocks_replay(evidence: tuple[str, ...]) -> None:
    failure = await fault_of(make_workflow("long", raises="refused", condition=True),
                             uncontracted_history(evidence=evidence))
    assert (failure["type"], failure["reason"], failure["sequence"]) == (
        "NonDeterministicReplayError", "recorded_command_detail_mismatch", RECEIVED,
    )
    assert failure["stack_trace"].startswith("RuntimeError: refused\n")


@pytest.mark.parametrize("evidence", [("cursor", "satisfied"), ("satisfied",)], ids=["both", "condition-satisfied"])
async def test_an_uncontracted_recorded_application_without_its_handler_faults(evidence: tuple[str, ...]) -> None:
    failure = await fault_of(make_workflow(None, condition=True), uncontracted_history(evidence=evidence))
    assert (failure["type"], failure["reason"], failure["sequence"]) == (
        "SignalHandlerUnavailable", "signal_handler_unavailable", RECEIVED,
    )


def test_a_cursor_advance_alone_does_not_make_an_unhandled_signal_unavailable() -> None:
    """Native advances the cursor for a signal no handler takes, such as a misnamed one on an uncontracted run."""
    events = uncontracted_history(evidence=())
    events[RECEIVED - 1]["payload"]["signal_name"] = "misnamed"
    events.append({"sequence": 5, "event_type": "MessageCursorAdvanced", "payload": {
        "stream_key": "instance:signal-recovery", "previous_position": 0, "new_position": 1}})
    outcome = replay(make_workflow("long", condition=True), events, [], payload_codec="avro")
    # The misnamed signal is skipped and the wait stays open.
    assert [type(command).__name__ for command in outcome.commands] == ["WaitCondition"]


def test_a_cursor_on_another_stream_or_position_is_not_evidence() -> None:
    events = uncontracted_history(evidence=("cursor",))
    cursor = next(event for event in events if event["event_type"] == "MessageCursorAdvanced")
    for change in ({"new_position": 2}, {"stream_key": "orders"}, {"stream_key": "instance:another-workflow"}):
        moved = [dict(event) for event in events]
        moved[events.index(cursor)] = {**cursor, "payload": {**cursor["payload"], **change}}
        with pytest.raises(SignalHandlerFailed):
            replay(make_workflow("long", raises="refused", condition=True), moved, [], payload_codec="avro")


def test_except_base_exception_around_wait_condition_never_receives_a_signal_fault() -> None:
    caught: list[str] = []
    first = uncontracted_history(evidence=())
    with pytest.raises(SignalHandlerFailed):
        replay(make_workflow("long", raises="refused", condition=True, caught=caught), first, [],
               payload_codec="avro")
    with pytest.raises(NonDeterministicReplayError) as recorded:
        replay(make_workflow("long", raises="refused", condition=True, caught=caught), uncontracted_history(), [],
               payload_codec="avro")
    assert recorded.value.recorded_signal_application is True
    with pytest.raises(SignalHandlerUnavailable):
        replay(make_workflow(None, condition=True, caught=caught), uncontracted_history(), [], payload_codec="avro")
    # Replay closes the suspended generator after the fault, so a bare
    # ``except BaseException`` sees only that teardown, never the fault.
    assert set(caught) <= {"GeneratorExit"}


async def observe_signal_case(scenario: str) -> dict[str, Any]:
    """Regression-corpus runner: the worker's report for one sdk-python#439 case."""
    workflow_cls, events = {
        "committed_arguments": lambda: (make_workflow("map"), history()),
        "recorded_handler_unavailable": lambda: (make_workflow(None), history()),
        "first_application_raises": lambda: (make_workflow("long", raises="refused"), history(applied=False)),
        "recorded_application_raises": lambda: (make_workflow("long", raises="refused"), history()),
        "uncontracted_application_raises": lambda: (
            make_workflow("long", raises="refused", condition=True), uncontracted_history()),
        "uncontracted_handler_unavailable": lambda: (make_workflow(None, condition=True), uncontracted_history()),
    }[scenario]()
    (fault,) = await run_task(workflow_cls, events, worker_id=f"corpus-{scenario}-{next(_WORKER_IDS)}")
    failure = body(fault)["failure"]
    return {"endpoint": fault.url.path.rsplit("/", 1)[-1], "type": failure["type"], "reason": failure["reason"],
            "sequence": failure.get("sequence"), "fail_workflow_sent": "fail_workflow" in fault.content.decode()}
