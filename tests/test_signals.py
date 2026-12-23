from __future__ import annotations

import logging
from typing import Any

import pytest

from durable_workflow import serializer, workflow
from durable_workflow.errors import (
    PayloadTypeMismatch,
    SignalHandlerFailed,
    SignalHandlerUnavailable,
    WorkflowPayloadDecodeError,
)
from durable_workflow.workflow import CompleteWorkflow, ScheduleActivity, WorkflowContext
from tests.applied_messages import replay


@workflow.defn(name="approval-workflow")
class ApprovalWorkflow:
    def __init__(self) -> None:
        self.approved: bool = False
        self.approvals: list[str] = []

    @workflow.signal("approve")
    def on_approve(self, by: str) -> None:
        self.approved = True
        self.approvals.append(by)

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.schedule_activity("wait_for_approval", [])
        return {"approved": self.approved, "approvals": list(self.approvals)}


@workflow.defn(name="typed-signal-workflow")
class TypedSignalWorkflow:
    def __init__(self) -> None:
        self.count: int = 0

    @workflow.signal("increment")
    def on_increment(self, amount: int) -> None:
        self.count += amount

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.schedule_activity("tick", [])
        yield ctx.schedule_activity("tick", [])
        return self.count


class TestSignalDecoratorRegistry:
    def test_defn_collects_signal_methods_into_registry(self) -> None:
        signals = ApprovalWorkflow.__workflow_signals__  # type: ignore[attr-defined]

        assert signals == {"approve": "on_approve"}

    def test_signal_decorator_sets_signal_name_marker(self) -> None:
        assert ApprovalWorkflow.on_approve.__signal_name__ == "approve"  # type: ignore[attr-defined]

    def test_workflow_without_signal_methods_has_empty_registry(self) -> None:
        @workflow.defn(name="no-signals")
        class PlainWorkflow:
            def run(self, ctx: WorkflowContext) -> str:
                return "done"

        assert PlainWorkflow.__workflow_signals__ == {}  # type: ignore[attr-defined]


def _activity_completed_event(result: Any) -> dict[str, Any]:
    return {
        "event_type": "ActivityCompleted",
        "payload": {"result": serializer.envelope(result), "payload_codec": serializer.AVRO_CODEC},
    }


def _json_activity_completed_event(result: Any) -> dict[str, Any]:
    return {
        "event_type": "ActivityCompleted",
        "payload": {"result": serializer.encode(result, codec="avro"), "payload_codec": "avro"},
    }


def _workflow_started_event() -> dict[str, Any]:
    return {
        "event_type": "WorkflowStarted",
        "payload": {"timestamp": "2026-04-21T00:00:00Z"},
    }


def _signal_received_event(name: str, args: list[Any]) -> dict[str, Any]:
    return {
        "event_type": "SignalReceived",
        "payload": {
            "signal_name": name,
            "value": serializer.envelope(args),
            "payload_codec": serializer.AVRO_CODEC,
        },
    }


def _json_signal_received_event(name: str, args: list[Any]) -> dict[str, Any]:
    return {
        "event_type": "SignalReceived",
        "payload": {
            "signal_name": name,
            "value": serializer.encode(args, codec="avro"),
            "payload_codec": "avro",
        },
    }


class TestSignalDispatchDuringReplay:
    def test_start_boundary_signal_applies_after_workflow_initialization(self) -> None:
        @workflow.defn(name="start-boundary-signal-workflow")
        class StartBoundarySignalWorkflow:
            def __init__(self) -> None:
                self.messages: list[str] = []

            @workflow.signal("message")
            def on_message(self, value: str) -> None:
                self.messages.append(value)

            def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
                self.messages = ["started"]
                yield ctx.schedule_activity("wait", [])
                return list(self.messages)

        events = [
            _workflow_started_event(),
            _json_signal_received_event("message", ["after-start"]),
            _json_activity_completed_event(None),
        ]

        outcome = replay(StartBoundarySignalWorkflow, events, [], payload_codec="avro")

        assert len(outcome.commands) == 1
        assert isinstance(outcome.commands[0], CompleteWorkflow)
        assert outcome.commands[0].result == ["started", "after-start"]

    def test_signal_mutates_workflow_state_before_completion(self) -> None:
        events = [
            _signal_received_event("approve", ["alice"]),
            _activity_completed_event("done"),
        ]

        outcome = replay(ApprovalWorkflow, events, [])

        # Workflow returns — CompleteWorkflow emitted with mutated state.
        assert len(outcome.commands) == 1
        assert isinstance(outcome.commands[0], CompleteWorkflow)
        assert outcome.commands[0].result == {"approved": True, "approvals": ["alice"]}

    def test_multiple_signals_apply_in_history_order(self) -> None:
        events = [
            _signal_received_event("increment", [3]),
            _activity_completed_event(None),
            _signal_received_event("increment", [5]),
            _activity_completed_event(None),
        ]

        outcome = replay(TypedSignalWorkflow, events, [])

        assert len(outcome.commands) == 1
        assert isinstance(outcome.commands[0], CompleteWorkflow)
        assert outcome.commands[0].result == 8

    def test_signal_before_any_activity_still_applies(self) -> None:
        events = [
            _signal_received_event("approve", ["bob"]),
        ]

        outcome = replay(ApprovalWorkflow, events, [])

        # Activity has not completed yet — workflow yields ScheduleActivity and
        # the signal has already been applied to instance state.
        assert len(outcome.commands) == 1
        assert isinstance(outcome.commands[0], ScheduleActivity)

    def test_an_applied_signal_without_a_handler_fails_the_task(self) -> None:
        # The Server accepts only signals that the workflow declares, so this
        # worker runs a build that lost the handler.
        with pytest.raises(SignalHandlerUnavailable):
            replay(ApprovalWorkflow, [_signal_received_event("not_a_real_signal", ["payload"])], [])

    def test_a_signal_handler_that_raises_fails_the_task(self) -> None:
        with pytest.raises(SignalHandlerFailed):
            replay(ApprovalWorkflow, [_signal_received_event("approve", [])], [])

    def test_a_signal_that_was_only_received_is_not_seen(self) -> None:
        events = [_signal_received_event("approve", ["alice"]), _activity_completed_event("done")]
        outcome = workflow.replay(ApprovalWorkflow, events, [])
        assert outcome.commands == [CompleteWorkflow({"approved": False, "approvals": []})]

    def test_signal_with_no_args_decodes_to_empty_handler_call(self) -> None:
        @workflow.defn(name="ping-workflow")
        class PingWorkflow:
            def __init__(self) -> None:
                self.pings: int = 0

            @workflow.signal("ping")
            def on_ping(self) -> None:
                self.pings += 1

            def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
                yield ctx.schedule_activity("step", [])
                return self.pings

        events = [
            _signal_received_event("ping", []),
            _signal_received_event("ping", []),
            _activity_completed_event(None),
        ]

        outcome = replay(PingWorkflow, events, [])

        assert isinstance(outcome.commands[0], CompleteWorkflow)
        assert outcome.commands[0].result == 2

    @pytest.mark.parametrize("codec", ["json", "workflow-serializer-y"])
    def test_signal_without_args_rejects_unsupported_event_codec(self, codec: str) -> None:
        events = [
            {
                "event_type": "SignalReceived",
                "payload": {
                    "signal_name": "approve",
                    "payload_codec": codec,
                },
            },
        ]

        # Recorded signal arguments this worker cannot decode fault the task
        # with payload_type_mismatch; the decode error is the cause.
        with pytest.raises(PayloadTypeMismatch) as exc_info:
            replay(ApprovalWorkflow, events, [])
        assert exc_info.value.recorded == "signal_arguments"
        assert isinstance(exc_info.value.__cause__, WorkflowPayloadDecodeError)
        assert "unsupported_payload_codec" in str(exc_info.value.__cause__)

    def test_signal_payload_decode_failure_logs_workflow_context(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        events = [
            {
                "event_id": "evt-7",
                "event_type": "SignalReceived",
                "payload": {
                    "signal_name": "approve",
                    "value": "{not valid json",
                    "payload_codec": "avro",
                },
            },
        ]

        with (
            caplog.at_level(logging.ERROR, logger="durable_workflow.workflow.replay"),
            pytest.raises(PayloadTypeMismatch) as exc_info,
        ):
            replay(ApprovalWorkflow, events, [], workflow_id="wf-1", run_id="run-1", payload_codec="avro")

        assert exc_info.value.reason == "payload_type_mismatch"
        err = exc_info.value.__cause__
        assert isinstance(err, WorkflowPayloadDecodeError)
        assert err.workflow_id == "wf-1"
        assert err.run_id == "run-1"
        assert err.event_id == "evt-7"
        assert err.receiver_kind == "signal"
        assert err.receiver_name == "approve"
        assert err.codec == "avro"
        assert err.payload_head == "{not valid json"
        assert err.exception_type == "ValueError"

        assert len(caplog.records) == 1
        payload = caplog.records[0].durable_workflow_payload_decode
        assert payload["workflow_id"] == "wf-1"
        assert payload["run_id"] == "run-1"
        assert payload["event_id"] == "evt-7"
        assert payload["signal_name"] == "approve"
        assert payload["codec"] == "avro"
        assert payload["payload_head"] == "{not valid json"
        assert payload["exception_type"] == "ValueError"
