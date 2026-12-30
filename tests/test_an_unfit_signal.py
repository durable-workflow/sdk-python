"""Which signals go back to the Server, and what replay leaves out (durable-workflow/server#2331)."""

from __future__ import annotations

from typing import Any

import pytest

from durable_workflow import _applied_messages, serializer, workflow
from durable_workflow.errors import (
    ExternalPayloadNotFound,
    PayloadProtectionError,
    PayloadTypeMismatch,
    QueryFailed,
    UnfitSignal,
)
from durable_workflow.workflow import _waits_for_the_worker, query_state, replay


@workflow.defn(name="unfit-counter")
class Counter:
    def __init__(self) -> None:
        self.n = 0

    @workflow.signal("add")
    def add(self, n: int) -> None:
        self.n += n

    @workflow.query("n")
    def total(self) -> int:
        return self.n

    def run(self, ctx: workflow.WorkflowContext) -> Any:
        yield ctx.wait_condition(lambda: self.n > 0, key="n")
        yield ctx.start_timer(1)
        return self.n


def received(sequence: int, value: Any) -> list[dict[str, Any]]:
    ids = {"signal_id": f"s{sequence}", "signal_name": "add"}
    return [
        {"sequence": sequence, "event_type": "SignalReceived",
         "payload": {**ids, "value": serializer.encode([value], codec="avro"), "payload_codec": "avro"}},
        {"sequence": sequence + 1, "event_type": "SignalApplied", "payload": ids},
    ]


STARTED = [{"sequence": 1, "event_type": "WorkflowStarted", "payload": {"timestamp": "2026-12-30T00:00:00Z"}}]


def test_a_new_signal_of_the_wrong_type_goes_back_without_its_value() -> None:
    with pytest.raises(UnfitSignal) as raised:
        replay(Counter, STARTED + received(2, "secret"), [])
    error = raised.value
    assert (error.signal_name, error.signal_id, error.history_sequence) == ("add", "s2", 2)
    assert (error.reason, error.task_failure_type) == ("invalid_signal_arguments", "InvalidSignalArguments")
    assert error.why == "the argument for 'n' isn't of type int"
    assert "secret" not in str(error) + error.task_failure_message()


def test_a_query_does_not_take_a_signal_back() -> None:
    with pytest.raises(QueryFailed, match="the handler of signal 'add'"):
        query_state(Counter, STARTED + received(2, "secret"), [], "n")


def test_replay_leaves_out_what_the_server_withdrew() -> None:
    history = [
        *STARTED, *received(2, "secret"),
        {"sequence": 4, "event_type": "SignalRejected", "payload": {"withdrawn_history_sequences": [2, 3]}},
        *received(5, 7),
    ]
    left = _applied_messages.without_withdrawn(history)
    assert [(row["sequence"], row["event_type"]) for row in left] == [
        (1, "WorkflowStarted"), (2, "SignalRejected"), (3, "SignalRejected"), (4, "SignalRejected"),
        (5, "SignalReceived"), (6, "SignalApplied"),
    ]
    assert history[1]["event_type"] == "SignalReceived"
    assert query_state(Counter, history, [], "n") == 7


@pytest.mark.parametrize(("error", "has_keys", "waits"), [
    (PayloadProtectionError("payload_key_unavailable"), True, True),
    (PayloadProtectionError("payload_authentication_failed"), True, False),
    (PayloadProtectionError("payload_protection_required"), True, False),
    (PayloadProtectionError("payload_envelope_unsupported"), False, True),
    (ExternalPayloadNotFound("gone"), True, True),
    (ValueError("invalid_payload_framing: short"), False, False),
])
def test_only_what_the_worker_lacks_makes_the_run_wait(error: Exception, has_keys: bool, waits: bool) -> None:
    wrapped = PayloadTypeMismatch(0, 2, error, recorded="signal_arguments")
    wrapped.__cause__ = error
    assert _waits_for_the_worker(wrapped, has_keys) is waits
