"""The five shared payload decode recovery histories (durable-workflow/.github#534, sdk-python#446).

The corpus is ``conformance/payloads/payload-decode-recovery-v1.json`` from
durable-workflow/.github#561, merged at
37ad3ee60b2be001adeae8cb07f0ff7c11df7a2f, vendored byte for byte and pinned by
SHA-256. It covers an undecodable activity result, received signal input,
committed update input and child-workflow result, and an external activity
result whose stored object no longer matches its recorded SHA-256.

Each case runs through the worker against a fake transport. The worker built
for the history (or the original external object) records the prefix
through ``fault_checkpoint_sequence``. An incompatible worker (or the corrupt
object) then faults the workflow task on two fenced attempts with
``reason=payload_type_mismatch``, the failing event's history
``sequence`` and a fixed ``codec_error``. Neither attempt sends commands or
lets workflow code observe the fault. The compatible worker (or the restored
object) then resumes the same run from the same history and completes it with
the recorded bytes, without repeating settled work.

The Python adapter projects each portable event onto the payload shape its
replayer reads. Python waits for a signal with a handler plus a condition, so
it replays the fixture's ``SignalWaitOpened`` as recorded metadata. The
Native backoff observable (``workflow_task_retry``) is exercised from a
recorded describe response here; its live check waits for a released Server
that carries server#1501.
"""
from __future__ import annotations

import copy
import dataclasses
import hashlib
import itertools
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from durable_workflow import Client, PayloadProtection, PayloadTypeMismatch, TypedValueError, Worker, serializer
from durable_workflow import workflow as workflow_api
from durable_workflow._payload_protection import NamespacePayloadProtection
from durable_workflow.external_storage import ExternalPayloadIntegrityError
from durable_workflow.workflow import WorkflowContext, replay
from tests.test_activity_result_decode_recovery import NATIVE_REPLAY_BLOCK_MARKERS

FIXTURE = Path(__file__).parent / "fixtures" / "payload_decode" / "payload-decode-recovery-v1.json"
FIXTURE_SHA256 = "14870e1ce672fe54ff26c3bb57ec6401152bdb019c1385ebc07350cc5d451852"
#: The durable-workflow/.github commit the fixture was copied from.
SOURCE_COMMIT = "37ad3ee60b2be001adeae8cb07f0ff7c11df7a2f"
GOLDEN = Path(__file__).parent.parent / "schema" / "avro-value-v1-golden.json"
NAMESPACE = "payload-decode-recovery"
PROTECTION = PayloadProtection({"v1": bytes(range(32))}, active_key_id="v1")
SEALING = NamespacePayloadProtection(PROTECTION, NAMESPACE)
CASE_IDS = ("activity_result", "signal_input", "update_input", "child_result", "external_payload")
#: The Server withdraws a signal that doesn't fit (server#2331), so its case is in test_an_unfit_signal.py.
RECOVERED = tuple(case_id for case_id in CASE_IDS if case_id != "signal_input")
_WORKER_IDS = itertools.count()

#: The fixed, value-free workflow-task failure messages per recorded boundary.
RESULT_MESSAGE = (
    "The recorded result for workflow sequence {sequence} cannot bind to the declared result type of this "
    "worker. A worker whose declared type accepts the recorded value can resume the run."
)
EXTERNAL_MESSAGE = (
    "The recorded result for workflow sequence {sequence} references an external payload whose stored bytes "
    "do not match the recorded reference. Restore the referenced object, or run a worker that can read it, "
    "to resume the run."
)
SIGNAL_MESSAGE = (
    "The recorded arguments of a received signal cannot be decoded for the signal handler of this worker. "
    "A worker whose signal handler accepts the recorded arguments can resume the run."
)
UPDATE_MESSAGE = (
    "The recorded arguments of the successful update at workflow sequence {sequence} cannot be decoded for "
    "the update handler of this worker. A worker whose update handler accepts the recorded arguments can "
    "resume the run."
)


def corpus() -> dict[str, Any]:
    raw = FIXTURE.read_bytes()
    assert hashlib.sha256(raw).hexdigest() == FIXTURE_SHA256
    document: dict[str, Any] = json.loads(raw)
    assert document["fixture_schema"] == "durable-workflow.payload-decode-recovery/v1"
    return document


def case(case_id: str) -> dict[str, Any]:
    (selected,) = [entry for entry in corpus()["cases"] if entry["id"] == case_id]
    return selected


def golden(name: str) -> dict[str, Any]:
    (entry,) = [entry for entry in json.loads(GOLDEN.read_text())["cases"] if entry["name"] == name]
    return entry


def recorded_value(entry: dict[str, Any]) -> Any:
    """The fixture's failing value, decoded from its exact Avro frame."""
    payload = entry["repair"]["recovered_payload"]
    assert payload["blob"] == golden(payload["golden_case"])["wire_base64"]
    return serializer.decode(payload["blob"], codec="avro")


_BINDINGS: dict[str, Any] = {"long": int, "map": dict[str, str]}
#: Exceptions any workflow callback saw, by workflow type. Must stay empty.
CAUGHT: dict[str, list[str]] = {}


def observe(caught: list[str], error: BaseException) -> None:
    """Record an exception that reached workflow code. Closing an abandoned replay is not one."""
    if not isinstance(error, GeneratorExit):  # pragma: no cover - asserted never reached
        caught.append(type(error).__name__)


def make_workflow(entry: dict[str, Any], kind: str) -> type:
    """The case's workflow with its failing boundary bound to *kind*."""
    name = f"tests.payload-decode-recovery.{entry['id']}"
    binding = _BINDINGS[kind]
    caught = CAUGHT.setdefault(name, [])

    if entry["boundary"] in ("activity_result", "external_payload_integrity", "child_workflow_result"):
        child = entry["boundary"] == "child_workflow_result"

        class ResultRecovery:
            def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
                try:
                    if child:
                        value = yield ctx.start_child_workflow("tests.decode-child", [], result_type=binding)
                    else:
                        value = yield ctx.schedule_activity("decode.recovery.map", [], result_type=binding)
                except BaseException as error:
                    observe(caught, error)
                    raise
                yield ctx.sleep(1)
                return value

        return workflow_api.defn(name=name)(ResultRecovery)

    if entry["boundary"] == "signal_input":

        class SignalRecovery:
            def __init__(self) -> None:
                self.value: Any = None

            def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
                try:
                    yield ctx.wait_condition(lambda: self.value is not None, key="record")
                    yield ctx.sleep(1)
                except BaseException as error:
                    observe(caught, error)
                    raise
                return self.value

        def record(self: Any, value: Any) -> None:
            self.value = value

        record.__annotations__ = {"value": binding, "return": None}
        SignalRecovery.record = workflow_api.signal("record")(record)  # type: ignore[attr-defined]
        return workflow_api.defn(name=name, typed=True)(SignalRecovery)

    assert entry["boundary"] == "committed_update_input"
    record_input = dataclasses.make_dataclass("RecordInput", [("Value", binding)])

    class UpdateRecovery:
        def __init__(self) -> None:
            self.value: Any = None

        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            try:
                yield ctx.sleep(10)
            except BaseException as error:
                observe(caught, error)
                raise
            return self.value

        @workflow_api.update("reject-input")
        def reject_input(self, request: dict[str, dict[str, str]]) -> None:
            raise AssertionError("the refused update never reaches its handler")

    def record_update(self: Any, request: Any) -> Any:
        self.value = request.Value
        return {"Value": request.Value}

    record_update.__annotations__ = {"request": record_input, "return": Any}
    UpdateRecovery.record = workflow_api.update("record")(record_update)  # type: ignore[attr-defined]
    return workflow_api.defn(name=name, typed=True)(UpdateRecovery)


def adapter_history(entry: dict[str, Any], *, protected: bool = False) -> list[dict[str, Any]]:
    """The case's portable history as Python-readable rows, without the terminal ``WorkflowCompleted``."""
    value = recorded_value(entry)
    sealing = SEALING if protected else None

    def envelope(payload: Any, kind: Any) -> Any:
        return serializer.envelope(payload, protection=sealing.bind(kind) if sealing else None)

    def result_frame(kind: Any) -> Any:
        if not protected:
            # The recorded bytes are the fixture's frame itself.
            return {"codec": "avro", "blob": entry["repair"]["recovered_payload"]["blob"]}
        return envelope(value, kind)

    activity = {"sequence": 1, "activity_execution_id": "decode-activity", "activity_type": "decode.recovery.map"}
    child = {"sequence": 1, "child_workflow_type": "tests.decode-child", "workflow_type": "tests.decode-child",
             "child_workflow_run_id": "decode-child-run"}
    timer = {"sequence": 2, "timer_id": "decode-timer", "timer_kind": "durable_timer", "delay_seconds": 1}
    signal = {"signal_id": "signal-1", "workflow_command_id": "command-1", "signal_name": "record"}
    signal_args = envelope([value], "signal_input")
    update_args = envelope([{"Value": value}], "update_input")
    bad_update = {"update_id": "update-bad", "update_name": "reject-input", "workflow_command_id": "command-bad"}
    good_update = {"update_id": "update-record", "update_name": "record", "workflow_command_id": "command-record",
                   "sequence": 2}
    update_timer = {"sequence": 1, "timer_id": "update-timer", "delay_seconds": 10}
    external = {"codec": "avro", "external_storage": entry["history"][4].get("payload", {}).get("external_storage")}

    boundary = entry["boundary"]
    payloads: dict[str, Any]
    if boundary in ("activity_result", "external_payload_integrity"):
        completed = result_frame("activity_result") if boundary == "activity_result" else external
        payloads = {
            "ActivityScheduled": activity, "ActivityStarted": activity,
            "ActivityCompleted": {**activity, "result": completed},
            "TimerScheduled": timer, "TimerFired": timer,
        }
    elif boundary == "child_workflow_result":
        payloads = {
            "ChildWorkflowScheduled": child, "ChildRunStarted": child,
            "ChildRunCompleted": {**child, "result": result_frame("workflow_result")},
            "TimerScheduled": timer, "TimerFired": timer,
        }
    elif boundary == "signal_input":
        payloads = {
            "SignalWaitOpened": {"signal_name": "record", "signal_wait_id": "signal-wait-1"},
            "SignalReceived": {**signal, "workflow_instance_id": "decode-recovery", "workflow_run_id": "decode-run",
                               "arguments": signal_args},
            "MessageCursorAdvanced": {}, "SignalApplied": signal,
            "TimerScheduled": timer, "TimerFired": timer,
        }
    else:
        payloads = {}

    rows: list[dict[str, Any]] = []
    for event in entry["history"]:
        event_type = event["type"]
        if event_type == "WorkflowCompleted":
            continue
        if event_type == "StartAccepted":
            payload: dict[str, Any] = {}
        elif event_type == "WorkflowStarted":
            payload = {"workflow_type": f"tests.payload-decode-recovery.{entry['id']}"}
        elif boundary == "committed_update_input":
            committed = "payload" in event or event["sequence"] in (8, 9)
            identity = good_update if committed else bad_update
            payload = {
                "TimerScheduled": update_timer, "TimerFired": update_timer, "MessageCursorAdvanced": {},
                "UpdateAccepted": {**identity, "arguments": update_args},
                "UpdateApplied": {**identity, "arguments": update_args},
                "UpdateCompleted": (
                    {**identity, "result": envelope({"Value": value}, "update_result")} if committed
                    else {**identity, "exception_type": "update_argument_decode_failed",
                          "message": "The update arguments could not be decoded for the update handler. "
                                     "The update was not applied."}
                ),
            }[event_type]
        else:
            payload = payloads[event_type]
        rows.append({"sequence": event["sequence"], "event_type": event_type, "payload": payload})
    return rows


def delivered(entry: dict[str, Any], history: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The history of the task that faults. A signal's task holds its ``SignalApplied``."""
    last = next((row["sequence"] for row in history if row["event_type"] == "SignalApplied"),
                entry["fault_checkpoint_sequence"])
    return [row for row in history if row["sequence"] <= last]


def finished(history: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The history of the run's last task. Python waits for a signal with a condition."""
    wait = {"sequence": 1, "condition_wait_id": "wait-1", "condition_key": "record"}
    rows: list[dict[str, Any]] = []
    for row in history:
        if row["event_type"] == "SignalWaitOpened":
            row = {"event_type": "ConditionWaitOpened", "payload": wait}
        rows.append(row)
        if row["event_type"] == "SignalApplied":
            rows.append({"event_type": "ConditionWaitSatisfied", "payload": wait})
    return [{**row, "sequence": number} for number, row in enumerate(rows, start=1)]


class FixtureStorage:
    """``fixture://`` external storage whose object can be corrupted and restored."""

    def __init__(self, entry: dict[str, Any], state: str) -> None:
        self.objects = {entry["history"][4]["payload"]["external_storage"]["uri"]:
                        entry["external_object"][state].encode("utf-8")}
        self.fetches = 0

    def put(self, data: bytes, *, sha256: str, codec: str) -> str:  # pragma: no cover - read-only fixture
        raise AssertionError("the fixture store is read-only")

    def get(self, uri: str) -> bytes:
        self.fetches += 1
        return self.objects[uri]

    def delete(self, uri: str) -> None:  # pragma: no cover - read-only fixture
        raise AssertionError("the fixture store is read-only")


async def run_task(entry: dict[str, Any], workflow_cls: type, events: list[dict[str, Any]], *, task_id: str,
                   attempt: int, worker_id: str, storage: FixtureStorage | None = None,
                   protected: bool = False, update_id: str | None = None) -> list[httpx.Request]:
    requests: list[httpx.Request] = []
    options: dict[str, Any] = {"payload_protection": PROTECTION} if protected else {}
    async with Client("http://test", worker_token="worker", namespace=NAMESPACE, **options) as client:
        client._cluster_info = {}
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json={"recorded": True}),
        )
        runner = Worker(client, task_queue="decode", worker_id=worker_id, workflows=[workflow_cls],
                        external_storage=storage)
        task: dict[str, Any] = {
            "task_id": task_id, "workflow_task_attempt": attempt, "workflow_id": "decode-recovery",
            "run_id": "decode-run", "namespace": NAMESPACE, "workflow_type": workflow_cls.__workflow_name__,
            "history_events": events, "payload_codec": "avro",
            "arguments": serializer.envelope([], protection=SEALING.bind("workflow_input") if protected else None),
        }
        if update_id is not None:
            task["workflow_update_id"] = update_id
        await runner._run_workflow_task(task)
    return [request for request in requests if "/worker/workflow-tasks/" in request.url.path]


def scanned_text(failure: dict[str, Any]) -> str:
    """What Native and PHP scan for replay-block phrases: type (512) and message (4096)."""
    return ((failure.get("type") or "")[:512] + " " + failure["message"][:4096]).lower()


def value_free(entry: dict[str, Any], content: str) -> None:
    """The report carries no recorded value, object bytes or storage location."""
    value = recorded_value(entry)
    if isinstance(value, int):
        assert str(value) not in content
    else:
        for text in value.values():
            assert f"'{text}'" not in content and f'\\"{text}\\"' not in content and f'"{text}"' not in content
        assert "zero" not in content
    if "external_object" in entry:
        reference = entry["history"][4]["payload"]["external_storage"]
        for secret in (reference["uri"], "fixture://", reference["sha256"],
                       entry["external_object"]["before_repair"], "zerr"):
            assert secret not in content


def expected_message(entry: dict[str, Any]) -> str:
    return {
        "activity_result": RESULT_MESSAGE.format(sequence=1),
        "child_workflow_result": RESULT_MESSAGE.format(sequence=1),
        "external_payload_integrity": EXTERNAL_MESSAGE.format(sequence=1),
        "signal_input": SIGNAL_MESSAGE,
        "committed_update_input": UPDATE_MESSAGE.format(sequence=2),
    }[entry["boundary"]]


def assert_progress(request: httpx.Request, task_id: str) -> None:
    """The task made progress without a fault and without repeating settled work.

    A task with new commands completes; settled activity, child and update
    work is never scheduled again, so only the case's timer may be new. A
    task with no new commands (the committed update prefix, while its timer
    runs) is acknowledged as waiting for history, which is not a fault.
    """
    report = json.loads(request.content)
    if request.url.path.endswith(f"/workflow-tasks/{task_id}/complete"):
        # The task that applies the signal also opens and ends the wait for it.
        wait = {"open_condition_wait", "resolve_condition_wait"}
        assert [command["type"] for command in report["commands"] if command["type"] not in wait] == ["start_timer"]
        return
    assert request.url.path.endswith(f"/workflow-tasks/{task_id}/fail")
    assert report["failure"] == {"message": "Workflow task waiting for scheduled history.",
                                 "type": "WorkflowTaskWaitingForHistory"}


def faulting_setup(entry: dict[str, Any]) -> tuple[type, FixtureStorage | None]:
    if "external_object" in entry:
        return make_workflow(entry, "map"), FixtureStorage(entry, "before_repair")
    return make_workflow(entry, entry["binding"]["incompatible_kind"]), None


def repaired_setup(entry: dict[str, Any]) -> tuple[type, FixtureStorage | None]:
    if "external_object" in entry:
        return make_workflow(entry, "map"), FixtureStorage(entry, "after_repair")
    return make_workflow(entry, entry["binding"]["compatible_kind"]), None


def test_the_vendored_corpus_is_the_pinned_five_case_baseline() -> None:
    document = corpus()
    assert len(SOURCE_COMMIT) == 40
    assert [entry["id"] for entry in document["cases"]] == list(CASE_IDS)
    for entry in document["cases"]:
        history = entry["history"]
        assert [event["sequence"] for event in history] == list(range(1, len(history) + 1))
        failure = entry["expected_fault"]["failure"]
        assert entry["expected_fault"]["scope"] == "workflow_task" and entry["expected_fault"]["run_open"] is True
        assert history[failure["sequence"] - 1]["type"] == entry["expected_fault"]["event_type"]
        assert failure["reason"] == "payload_type_mismatch"
        assert failure["codec_error"] in ("value_kind_mismatch", "external_payload_sha256_mismatch")
        assert entry["repair"]["same_run"] is True and entry["repair"]["run_status"] == "completed"
        recorded_value(entry)
    external = case("external_payload")
    reference = external["history"][4]["payload"]["external_storage"]
    for state, matches in (("before_repair", False), ("after_repair", True)):
        stored = external["external_object"][state].encode("utf-8")
        assert len(stored) == reference["size_bytes"]
        assert (hashlib.sha256(stored).hexdigest() == reference["sha256"]) is matches


@pytest.mark.parametrize("case_id", RECOVERED)
async def test_the_case_faults_fenced_twice_and_the_repair_completes_the_same_run(case_id: str) -> None:
    entry = case(case_id)
    expected = entry["expected_fault"]
    full = adapter_history(entry)
    assert [(row["sequence"], row["event_type"]) for row in full] == [
        (event["sequence"], event["type"]) for event in entry["history"] if event["type"] != "WorkflowCompleted"
    ]
    recorded = delivered(entry, full)

    # 0. The compatible producer accepts the recorded prefix, so the bytes and shape are valid.
    producer, producer_storage = repaired_setup(entry)
    (accepted,) = await run_task(entry, producer, copy.deepcopy(recorded), task_id="task-producer", attempt=1,
                                 worker_id=f"producer-{next(_WORKER_IDS)}", storage=producer_storage)
    assert_progress(accepted, "task-producer")

    # 1. Two valid attempts with the incompatible worker or the corrupt object fault, fenced to their claim.
    faulting, storage = faulting_setup(entry)
    before = copy.deepcopy(recorded)
    for attempt in (1, 2):
        owner = f"incompatible-{attempt}-{next(_WORKER_IDS)}"
        (fault,) = await run_task(entry, faulting, recorded, task_id="task-1", attempt=attempt, worker_id=owner,
                                  storage=storage)
        assert fault.url.path.endswith("/worker/workflow-tasks/task-1/fail")
        report = json.loads(fault.content)
        assert (report["lease_owner"], report["workflow_task_attempt"]) == (owner, attempt)
        assert "commands" not in report
        failure = report["failure"]
        normalized = {key: failure[key] for key in ("reason", "sequence", "codec_error")}
        assert normalized == expected["failure"]
        assert type(failure["sequence"]) is int
        assert recorded[failure["sequence"] - 1]["event_type"] == expected["event_type"]
        assert failure["type"] == "PayloadTypeMismatch"
        assert failure["message"] == expected_message(entry)
        assert not [marker for marker in NATIVE_REPLAY_BLOCK_MARKERS if marker in scanned_text(failure)]
        value_free(entry, failure["message"] + " " + failure["type"])
        if "external_object" in entry:
            value_free(entry, fault.content.decode())
    # The committed prefix is unchanged and no workflow callback observed the fault.
    assert recorded == before
    assert CAUGHT[faulting.__workflow_name__] == []
    if storage is not None:
        assert storage.fetches == 2

    # 2. The compatible worker or the restored object resumes the re-delivered task.
    repaired, repaired_storage = repaired_setup(entry)
    replacement = f"replacement-{next(_WORKER_IDS)}"
    (resumed,) = await run_task(entry, repaired, recorded, task_id="task-1", attempt=3, worker_id=replacement,
                                storage=repaired_storage)
    assert_progress(resumed, "task-1")
    assert recorded == before

    # 3. The same run completes with the recorded payload bytes.
    (final,) = await run_task(entry, repaired, finished(full), task_id="task-2", attempt=1, worker_id=replacement,
                              storage=repaired_storage)
    (complete,) = json.loads(final.content)["commands"]
    assert complete["type"] == "complete_workflow"
    recovered = entry["repair"]["recovered_payload"]
    assert complete["result"] == {"codec": recovered["codec"], "blob": recovered["blob"]}
    assert CAUGHT[repaired.__workflow_name__] == []


@pytest.mark.parametrize("case_id", ["activity_result", "update_input", "child_result"])
async def test_protected_faults_carry_the_codec_error_and_no_value(case_id: str) -> None:
    pytest.importorskip("nacl.bindings")
    entry = case(case_id)
    recorded = delivered(entry, adapter_history(entry, protected=True))
    faulting, _ = faulting_setup(entry)
    (fault,) = await run_task(entry, faulting, recorded, task_id="task-p", attempt=1, worker_id="protected",
                              protected=True)
    failure = json.loads(fault.content)["failure"]
    assert {key: failure[key] for key in ("reason", "sequence", "codec_error")} == entry["expected_fault"]["failure"]
    assert failure["message"] == expected_message(entry)
    value_free(entry, fault.content.decode())
    assert failure["stack_trace"].endswith("the protected value is not shown")
    repaired, _ = repaired_setup(entry)
    (resumed,) = await run_task(entry, repaired, recorded, task_id="task-p", attempt=2, worker_id="protected-fixed",
                                protected=True)
    assert_progress(resumed, "task-p")


@pytest.mark.parametrize("case_id", RECOVERED)
def test_replay_raises_the_fault_with_its_codec_error(case_id: str) -> None:
    entry = case(case_id)
    recorded = delivered(entry, adapter_history(entry))
    faulting, storage = faulting_setup(entry)
    with pytest.raises(PayloadTypeMismatch) as raised:
        replay(faulting, recorded, [], payload_codec="avro", external_storage=storage)
    failure = entry["expected_fault"]["failure"]
    assert (raised.value.reason, raised.value.history_sequence, raised.value.codec_error) == (
        failure["reason"], failure["sequence"], failure["codec_error"],
    )
    cause = raised.value.__cause__
    if "external_object" in entry:
        assert isinstance(cause, ExternalPayloadIntegrityError)
    else:
        while cause is not None and not isinstance(cause, TypedValueError):
            cause = cause.__cause__
        assert isinstance(cause, TypedValueError)


@pytest.mark.parametrize("case_id", ["activity_result", "external_payload"])
async def test_a_claimed_update_task_faults_with_the_same_normalized_failure(case_id: str) -> None:
    entry = case(case_id)
    recorded = delivered(entry, adapter_history(entry))
    faulting, storage = faulting_setup(entry)
    (fault,) = await run_task(entry, faulting, recorded, task_id="task-u", attempt=1, worker_id="updater",
                              storage=storage, update_id="update-1")
    assert fault.url.path.endswith("/workflow-tasks/task-u/fail")
    failure = json.loads(fault.content)["failure"]
    assert {key: failure[key] for key in ("reason", "sequence", "codec_error")} == entry["expected_fault"]["failure"]
    assert failure["message"] == expected_message(entry)


def tampered_reference(entry: dict[str, Any], **changes: Any) -> list[dict[str, Any]]:
    events = adapter_history(entry)
    completed = events[4]["payload"]["result"]
    events[4]["payload"]["result"] = {**completed, "external_storage": {**completed["external_storage"], **changes}}
    return events[:5]


@pytest.mark.parametrize(("stored", "codec_error"), [
    # One byte short of the recorded size.
    ("wwHioz3/VYAiNw4EAjAKCHplcm8CMQoGb25lAA=", "external_payload_size_mismatch"),
    # Avro-framed, size- and hash-matched bytes that are not a valid frame.
    (None, "invalid_payload_framing"),
])
async def test_other_external_and_framing_failures_name_their_own_code(stored: str | None, codec_error: str) -> None:
    entry = case("external_payload")
    workflow_cls, storage = repaired_setup(entry)
    assert storage is not None
    events = adapter_history(entry)[:5]
    if stored is None:
        broken = b"bm90IGF2cm8="  # base64 of "not avro"
        uri = entry["history"][4]["payload"]["external_storage"]["uri"]
        storage.objects[uri] = broken
        events = tampered_reference(entry, sha256=hashlib.sha256(broken).hexdigest(), size_bytes=len(broken))
    else:
        storage.objects[next(iter(storage.objects))] = stored.encode()
    (fault,) = await run_task(entry, workflow_cls, events, task_id="task-c", attempt=1, worker_id="codes",
                              storage=storage)
    failure = json.loads(fault.content)["failure"]
    assert (failure["reason"], failure["sequence"], failure["codec_error"]) == ("payload_type_mismatch", 5, codec_error)
    assert not [marker for marker in NATIVE_REPLAY_BLOCK_MARKERS if marker in scanned_text(failure)]
    value_free(entry, failure["message"])


async def test_a_child_result_that_does_not_decode_faults_at_its_sequence() -> None:
    entry = case("child_result")
    events = [row for row in adapter_history(entry) if row["sequence"] <= 5]
    events[4]["payload"] = {**events[4]["payload"], "result": {"codec": "avro", "blob": "bm90IGF2cm8="}}
    workflow_cls, _ = repaired_setup(entry)
    (fault,) = await run_task(entry, workflow_cls, events, task_id="task-d", attempt=1, worker_id="framing")
    failure = json.loads(fault.content)["failure"]
    assert (failure["reason"], failure["sequence"], failure["codec_error"]) == (
        "payload_type_mismatch", 5, "invalid_payload_framing",
    )
    assert failure["message"] == RESULT_MESSAGE.format(sequence=1).replace(
        "cannot bind to the declared result type of this worker. A worker whose declared type accepts the "
        "recorded value",
        "cannot be decoded by this worker. A worker that can decode the recorded value",
    )


@pytest.mark.parametrize("codec_error", ["", "Value_Kind", "value kind", "x" * 65, 7, "value_kind_mismatch\n"])
async def test_client_refuses_a_codec_error_outside_the_fixed_code_shape(codec_error: Any) -> None:
    async with Client("http://test", worker_token="worker") as client:
        with pytest.raises(ValueError, match="failure_codec_error"):
            await client.fail_workflow_task(
                task_id="t", lease_owner="o", workflow_task_attempt=1, message="m", failure_reason="r",
                failure_codec_error=codec_error,
            )


def test_describe_reads_the_native_workflow_task_retry() -> None:
    from durable_workflow.client import WorkflowRun, WorkflowTaskRetry

    native = corpus()["repeated_faults"]["native_backoff"]
    assert native["next_attempt_field"] == "/workflow_task_retry/available_at"
    assert native["fault_count_field"] == "/workflow_task_retry/consecutive_fault_count"
    first = WorkflowRun.from_dict({
        "workflow_id": "w", "run_id": "r", "workflow_type": "t", "status": "waiting",
        "workflow_task_retry": {"task_id": "task-2", "available_at": "2026-12-03T10:00:01.128000Z",
                                "consecutive_fault_count": native["expected_fault_counts"][0]},
    })
    assert first.workflow_task_retry == WorkflowTaskRetry(
        task_id="task-2", available_at="2026-12-03T10:00:01.128000Z", consecutive_fault_count=1,
    )
    # A Server without server#1501 (Native 3.35.0) omits the field.
    assert WorkflowRun.from_dict({"workflow_id": "w", "run_id": "r", "workflow_type": "t"}).workflow_task_retry is None
    for malformed in ("x", {"task_id": "t", "available_at": None, "consecutive_fault_count": "2"},
                      {"task_id": "t", "available_at": None, "consecutive_fault_count": 0},
                      {"task_id": "t", "available_at": None, "consecutive_fault_count": True}):
        assert WorkflowRun.from_dict({"workflow_id": "w", "run_id": "r", "workflow_type": "t",
                                      "workflow_task_retry": malformed}).workflow_task_retry is None


@pytest.mark.parametrize(("corruption", "codec_error"), [
    # The SDK verifies the returned bytes itself and names the failed check.
    ("bytes", "external_payload_sha256_mismatch"),
    # Native verifies the backing object first and refuses it (422) without naming the check.
    ("runtime", "external_payload_integrity_mismatch"),
])
async def test_a_runtime_reference_that_fails_verification_faults_at_its_event(corruption: str,
                                                                                codec_error: str) -> None:
    from tests.test_runtime_external_payload_transport import FakeRuntimePayloadServer, runtime_client

    entry = case("external_payload")
    server = FakeRuntimePayloadServer()
    reference = server.seed(entry["external_object"]["after_repair"])
    assert reference["sha256"] == entry["history"][4]["payload"]["external_storage"]["sha256"]
    events = adapter_history(entry)
    events[4]["payload"]["result"] = {"codec": "avro", "external_payload": reference}
    recorded = events[:entry["fault_checkpoint_sequence"]]
    workflow_cls = make_workflow(entry, "map")

    async def claim(attempt: int) -> list[tuple[str, str, Any]]:
        task = {"task_id": "task-1", "lease_owner": "worker-1", "workflow_task_attempt": attempt,
                "workflow_id": "decode-recovery", "run_id": "decode-run", "namespace": "billing",
                "workflow_type": workflow_cls.__workflow_name__, "history_events": copy.deepcopy(recorded),
                "arguments": serializer.envelope([]), "payload_codec": "avro"}
        server.responses[("POST", "/api/worker/workflow-tasks/poll")] = {"task": task}
        server.responses[("POST", "/api/worker/workflow-tasks/task-1/heartbeat")] = {
            "task_id": "task-1", "lease_owner": "worker-1", "workflow_task_attempt": attempt, "renewed": True,
        }
        server.requests.clear()
        client = runtime_client(server)
        try:
            worker = Worker(client, task_queue="billing", worker_id="worker-1", workflows=[workflow_cls])
            worker._begin_run()
            worker._registration_done.set()
            claimed = await client.poll_workflow_task(worker_id="worker-1", task_queue="billing", timeout=0)
            # The claim itself succeeds; only replay refuses the recorded object.
            assert claimed is not None and claimed["task_id"] == "task-1"
            await worker._run_workflow_task(claimed)
        finally:
            await client.aclose()
        return [entry for entry in server.requests if entry[1].startswith("/api/worker/workflow-tasks/task-1/")
                and not entry[1].endswith("/heartbeat")]

    if corruption == "bytes":
        server.fetch_bytes = entry["external_object"]["before_repair"].encode()
    else:
        server.fetch_error = (422, "external_payload_integrity_mismatch", False)
    for attempt in (1, 2):
        ((_, path, report),) = await claim(attempt)
        assert path.endswith("/fail")
        assert (report["lease_owner"], report["workflow_task_attempt"]) == ("worker-1", attempt)
        failure = report["failure"]
        assert (failure["reason"], failure["sequence"], failure["codec_error"]) == (
            "payload_type_mismatch", 5, codec_error,
        )
        assert failure["message"] == EXTERNAL_MESSAGE.format(sequence=1)
        assert reference["reference_id"] not in json.dumps(report)
        assert "zerr" not in json.dumps(report)
    assert CAUGHT[workflow_cls.__workflow_name__] == []

    # Restoring the object lets the same claim make progress.
    server.fetch_bytes = None
    server.fetch_error = None
    ((_, path, report),) = await claim(3)
    assert path.endswith("/complete")
    assert [command["type"] for command in report["commands"]] == ["start_timer"]


async def observe_corpus_case(case_id: str) -> dict[str, Any]:
    """Regression-corpus runner: the worker's report for one shared case at its fault checkpoint."""
    entry = case(case_id)
    recorded = delivered(entry, adapter_history(entry))
    faulting, storage = faulting_setup(entry)
    (fault,) = await run_task(entry, faulting, recorded, task_id="task-corpus", attempt=1,
                              worker_id=f"corpus-{case_id}-{next(_WORKER_IDS)}", storage=storage)
    failure = json.loads(fault.content)["failure"]
    return {"endpoint": fault.url.path.rsplit("/", 1)[-1], "type": failure["type"], "reason": failure["reason"],
            "sequence": failure.get("sequence"), "codec_error": failure.get("codec_error"),
            "fail_workflow_sent": "fail_workflow" in fault.content.decode()}
