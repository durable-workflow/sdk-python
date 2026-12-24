from __future__ import annotations

from copy import deepcopy

import pytest

from durable_workflow import (
    PayloadProtection,
    PayloadProtectionError,
    PayloadTypeMismatch,
    Replayer,
    serializer,
    workflow,
)
from durable_workflow._payload_protection import BoundaryKind, NamespacePayloadProtection
from durable_workflow.external_storage import LocalFilesystemExternalStorage
from durable_workflow.workflow import (
    _prepare_query_state,
    commands_to_server_commands,
)
from tests.applied_messages import answer_update, applied

pytest.importorskip("nacl.bindings")

NAMESPACE = "workflow-test"
KEY = bytes(range(32))
WRITER = PayloadProtection({"old": KEY}, active_key_id="old")
WRITING = NamespacePayloadProtection(WRITER, NAMESPACE)
# Keep the old reader key but provision no active writer.
READER = PayloadProtection({"old": KEY})
READING = NamespacePayloadProtection(READER, NAMESPACE)


def recorded(value, kind: BoundaryKind):
    return serializer.envelope(value, protection=WRITING.bind(kind))


@workflow.defn(name="protected-replay")
class ProtectedReplay:
    def run(self, ctx, start):
        effect = yield ctx.side_effect(lambda: pytest.fail("replayed side effect invoked"))
        activity = yield ctx.schedule_activity("activity", [effect])
        child = yield ctx.start_child_workflow("child", [activity])
        return [start, effect, activity, child]


def test_cold_replay_opens_original_values_without_running_side_effect_or_encrypting(tmp_path, monkeypatch):
    storage = LocalFilesystemExternalStorage(tmp_path)
    side_effect = serializer.external_storage_envelope(
        "side effect", external_storage=storage, threshold_bytes=1,
        protection=WRITING.bind("side_effect_result"),
    )
    activity_result = serializer.encode({"size": 2**63 - 1}, protection=WRITING.bind("activity_result"))
    assert isinstance(activity_result, str)
    events = [
        {"event_type": "WorkflowStarted", "payload": {
            "workflow_type": "protected-replay", "input": recorded("start", "workflow_input"),
        }},
        {"event_type": "SideEffectRecorded", "payload": {"sequence": 1, "result": side_effect}},
        {"event_type": "ActivityScheduled", "payload": {"sequence": 2, "activity_type": "activity"}},
        {"event_type": "ActivityCompleted", "payload": {
            "sequence": 2, "result": activity_result, "payload_codec": "avro",
        }},
        {"event_type": "ChildRunCompleted", "payload": {
            "sequence": 3, "workflow_type": "child", "result": recorded(b"\x00\xff", "workflow_result"),
        }},
    ]
    snapshot = deepcopy(events)
    monkeypatch.setattr(
        "durable_workflow._payload_protection.secrets.token_bytes",
        lambda _: pytest.fail("replay attempted to encrypt"),
    )
    replayer = Replayer(workflows=[ProtectedReplay], payload_protection=READER, namespace=NAMESPACE)
    result = replayer.replay(events, external_storage=storage)
    assert result.commands == [workflow.CompleteWorkflow(["start", "side effect", {"size": 2**63 - 1}, b"\x00\xff"])]
    assert events == snapshot

    swapped = deepcopy(events)
    swapped[3]["payload"]["result"] = events[4]["payload"]["result"]["blob"]
    # A recorded result that does not open faults the workflow task like any other
    # undecodable result (.github#534); the protection refusal is the cause.
    with pytest.raises(PayloadTypeMismatch) as raised:
        replayer.replay(swapped, external_storage=storage)
    assert raised.value.codec_error == "payload_authentication_failed"
    assert isinstance(raised.value.__cause__, PayloadProtectionError)
    assert str(raised.value.__cause__) == "payload_authentication_failed"


@workflow.defn(name="protected-receivers")
class ProtectedReceivers:
    def run(self, ctx, start):
        self.state = [start]
        yield ctx.start_timer(1)
        return self.state

    @workflow.signal(name="signal")
    def signal(self, value):
        self.state.append(value)

    @workflow.update(name="update")
    def update(self, value):
        return [*self.state, value]

    @workflow.query(name="query")
    def query(self):
        return self.state


def test_update_and_query_rebuild_replay_protected_receiver_arguments():
    events = [
        {"event_type": "SignalReceived", "payload": {
            "signal_name": "signal", "arguments": recorded([None], "signal_input"),
        }},
        {"event_type": "UpdateAccepted", "payload": {
            "update_id": "accepted", "update_name": "update", "arguments": recorded(["café"], "update_input"),
        }},
    ]
    result = answer_update(ProtectedReceivers, events, [True], "accepted", payload_protection=READING)
    assert result == workflow.CompleteUpdate("accepted", [True, None, "café"])
    invoke = _prepare_query_state(ProtectedReceivers, applied(events), [True], "query", payload_protection=READING)
    assert invoke() == [True, None]


@pytest.mark.parametrize("raw", [["plain input"], serializer.envelope(["plain input"])])
def test_public_replayer_refuses_unprotected_history(raw):
    events = [{"event_type": "WorkflowStarted", "payload": {
        "workflow_type": "protected-replay", "input": raw,
    }}]
    replayer = Replayer(workflows=[ProtectedReplay], payload_protection=READER, namespace=NAMESPACE)
    with pytest.raises(PayloadProtectionError):
        replayer.replay(events)
    with pytest.raises(PayloadProtectionError, match="^payload_authentication_failed$"):
        Replayer(
            workflows=[ProtectedReplay], payload_protection=READER, namespace="other",
        ).replay([{"event_type": "WorkflowStarted", "payload": {
            "workflow_type": "protected-replay", "input": recorded(["secret"], "workflow_input"),
        }}])


def test_protected_authoring_wires_each_command_to_its_logical_boundary():
    commands = [
        workflow.ScheduleActivity("activity", [False]),
        workflow.StartChildWorkflow("child", [None]),
        workflow.ContinueAsNew(arguments=[2**63 - 1]),
        workflow.CompleteWorkflow("workflow result"),
        workflow.CompleteUpdate("update", {"null": None}),
        workflow.RecordSideEffect(b"\x00\xff"),
    ]
    encoded = commands_to_server_commands(commands, "protected", payload_protection=WRITING)
    expected = [
        ("arguments", "activity_input", [False]),
        ("arguments", "workflow_input", [None]),
        ("arguments", "workflow_input", [2**63 - 1]),
        ("result", "workflow_result", "workflow result"),
        ("result", "update_result", {"null": None}),
        ("result", "side_effect_result", b"\x00\xff"),
    ]
    for command, (field, kind, value) in zip(encoded, expected, strict=True):
        assert serializer.decode_envelope(
            command[field], codec="avro", protection=READING.bind(kind),
        ) == value


def test_protected_authoring_refuses_local_and_stream_payloads_before_upload(tmp_path):
    storage = LocalFilesystemExternalStorage(tmp_path)
    for unsupported in (
        workflow.RecordLocalActivity("local", ["a local argument"]),
        workflow.RecordSideEffect(None, workflow_stream={"operation": "append"}),
    ):
        with pytest.raises(PayloadProtectionError, match="^payload_envelope_unsupported$"):
            commands_to_server_commands(
                [workflow.CompleteWorkflow("must not be uploaded"), unsupported],
                "protected", payload_protection=WRITING,
                external_storage=storage, external_storage_threshold_bytes=1,
            )
        assert list(tmp_path.iterdir()) == []
