from __future__ import annotations

import logging
from unittest.mock import AsyncMock, Mock

import pytest

from durable_workflow import Client, PayloadProtection, Worker, serializer, workflow
from durable_workflow._payload_protection import NamespacePayloadProtection
from durable_workflow.errors import (
    PayloadTypeMismatch,
    UpdateHandlerUnavailable,
    UpdateRejected,
    WorkflowPayloadDecodeError,
)
from durable_workflow.workflow import (
    CompleteUpdate,
    FailUpdate,
    WorkflowContext,
    query_state,
    replay,
    validate_update,
)
from tests.applied_messages import answer_update, applied


@workflow.defn(name="update-receiver")
class UpdateReceiver:
    def __init__(self) -> None:
        self.approved = False
        self.priority = 0

    @workflow.update("approve")
    def approve(self, approved: bool) -> dict[str, bool]:
        self.approved = approved
        return {"approved": self.approved}

    @approve.validator  # type: ignore[attr-defined]
    def validate_approve(self, approved: bool) -> None:
        if not isinstance(approved, bool):
            raise ValueError("approved must be boolean")

    @workflow.update("set_priority")
    def set_priority(self, priority: int) -> int:
        self.priority = priority
        return self.priority

    @workflow.update_validator("set_priority")
    def validate_priority(self, priority: int) -> None:
        if priority < 0:
            raise ValueError("priority must be non-negative")

    def run(self, ctx: WorkflowContext) -> str:
        return "waiting"


class TestUpdateDecoratorRegistry:
    def test_defn_collects_update_methods_into_registry(self) -> None:
        updates = UpdateReceiver.__workflow_updates__  # type: ignore[attr-defined]

        assert updates == {
            "approve": "approve",
            "set_priority": "set_priority",
        }

    def test_defn_collects_update_validators_into_registry(self) -> None:
        validators = UpdateReceiver.__workflow_update_validators__  # type: ignore[attr-defined]

        assert validators == {
            "approve": "validate_approve",
            "set_priority": "validate_priority",
        }

    def test_update_decorator_sets_update_name_marker(self) -> None:
        assert UpdateReceiver.approve.__update_name__ == "approve"  # type: ignore[attr-defined]

    def test_update_validator_marker_is_set_for_validator_styles(self) -> None:
        assert UpdateReceiver.validate_approve.__update_validator_name__ == "approve"  # type: ignore[attr-defined]
        assert UpdateReceiver.validate_priority.__update_validator_name__ == "set_priority"  # type: ignore[attr-defined]

    def test_workflow_without_update_methods_has_empty_registries(self) -> None:
        @workflow.defn(name="no-updates")
        class PlainWorkflow:
            def run(self, ctx: WorkflowContext) -> str:
                return "done"

        assert PlainWorkflow.__workflow_updates__ == {}  # type: ignore[attr-defined]
        assert PlainWorkflow.__workflow_update_validators__ == {}  # type: ignore[attr-defined]


@workflow.defn(name="stateful-update-receiver")
class StatefulUpdateReceiver:
    def __init__(self) -> None:
        self.count = 0

    @workflow.signal("increment")
    def increment_signal(self, amount: int) -> None:
        self.count += amount

    @workflow.update("increment")
    def increment_update(self, amount: int) -> dict[str, int]:
        self.count += amount
        return {"count": self.count}

    @increment_update.validator  # type: ignore[attr-defined]
    def validate_increment(self, amount: int) -> None:
        if amount < 0:
            raise ValueError("amount must be non-negative")

    @workflow.update("explode")
    def explode(self) -> None:
        raise RuntimeError("update exploded")

    @workflow.query("count")
    def current_count(self) -> int:
        return self.count

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.schedule_activity("wait", [])
        return self.count


@pytest.mark.parametrize(("name", "args", "requires_validator", "outcome", "reason"), [
    ("explode", [], False, "approved", None),
    ("increment", ["private argument"], True, "rejected", "invalid_update_arguments"),
    ("increment", [-1], True, "rejected", "update_validator_rejected"),
    ("increment", [7], False, "failed", "update_validation_worker_failed"),
])
async def test_protected_pre_accept_validation(
    monkeypatch, name, args, requires_validator, outcome, reason,
):
    pytest.importorskip("nacl")
    import durable_workflow.worker as worker_module

    config = PayloadProtection({"test": b"u" * 32}, active_key_id="test")
    protected = NamespacePayloadProtection(config, "default")
    async with Client("http://localhost", payload_protection=config) as client:
        approve, reject = AsyncMock(), AsyncMock()
        monkeypatch.setattr(client, "approve_update_validation_task", approve)
        monkeypatch.setattr(client, "reject_update_validation_task", reject)
        validator = Mock(side_effect=UpdateRejected("private validator diagnostic"))
        monkeypatch.setattr(worker_module, "_prepare_update_validation", Mock(return_value=validator))
        worker = Worker(client, task_queue="test", worker_id="validator", workflows=[StatefulUpdateReceiver])
        declarations = worker.workflow_command_contracts["stateful-update-receiver"]["update_contracts"]
        contract = next(item for item in declarations if item["name"] == name)
        task = {
            "update_validation_task_id": "task",
            "update_validation_attempt": 1,
            "workflow_type": "stateful-update-receiver",
            "namespace": "default",
            "update_name": name,
            "payload_codec": "avro",
            "workflow_arguments": serializer.envelope([], protection=protected.bind("workflow_input")),
            "update_arguments": serializer.envelope(args, protection=protected.bind("update_input")),
            "protected_update": {"contract": contract, "require_validator": requires_validator},
        }

        assert await worker._run_update_validation_task(task) == outcome
        assert validator.call_count == int(reason == "update_validator_rejected")
        if reason is None:
            approve.assert_awaited_once()
            reject.assert_not_called()
        else:
            approve.assert_not_called()
            actual = reject.await_args.kwargs
            assert actual["reason"] == reason
            assert actual["message"] == "Protected update validation failed."
            assert actual["validation_errors"] is None
            assert actual["stack_trace"] is None


@pytest.mark.parametrize(("arguments", "boundary", "changes", "outcome", "reason"), [
    ([2**63 - 1], "signal_input", {}, "approved", None),
    (["private signal value"], "signal_input", {}, "rejected", "invalid_signal_arguments"),
    ([], "signal_input", {}, "rejected", "invalid_signal_arguments"),
    ([7], "signal_input", {"lease_owner": "other"}, "failed", "protected_signal_validation_failed"),
    ([7], "signal_input", {"namespace": "other"}, "failed", "protected_signal_validation_failed"),
    ([7], "update_input", {}, "failed", "protected_signal_validation_failed"),
])
async def test_protected_signal_validation_checks_arguments_without_running_workflow(
    monkeypatch, arguments, boundary, changes, outcome, reason,
):
    pytest.importorskip("nacl")
    config = PayloadProtection({"test": b"u" * 32}, active_key_id="test")
    protected = NamespacePayloadProtection(config, "default")
    async with Client("http://localhost", payload_protection=config) as client:
        approve, reject = AsyncMock(), AsyncMock()
        monkeypatch.setattr(client, "approve_update_validation_task", approve)
        monkeypatch.setattr(client, "reject_update_validation_task", reject)
        worker = Worker(client, task_queue="test", worker_id="validator", workflows=[StatefulUpdateReceiver])
        handler = Mock(side_effect=AssertionError("validation must not call the signal handler"))
        monkeypatch.setattr(StatefulUpdateReceiver, "increment_signal", handler)
        contract, = worker.workflow_command_contracts["stateful-update-receiver"]["signal_contracts"]
        task = {
            "update_validation_task_id": "claim", "update_validation_attempt": 2,
            "workflow_type": "stateful-update-receiver", "signal_name": "increment",
            "lease_owner": "validator", "namespace": "default", "payload_codec": "avro",
            "signal_arguments": serializer.envelope(arguments, protection=protected.bind(boundary)),
            "protected_signal": {"contract": contract}, **changes,
        }

        assert await worker._run_update_validation_task(task) == outcome
        handler.assert_not_called()
        if reason is None:
            approve.assert_awaited_once_with(
                update_validation_task_id="claim", lease_owner="validator", update_validation_attempt=2,
            )
            reject.assert_not_called()
        else:
            approve.assert_not_called()
            actual = reject.await_args.kwargs
            assert actual["reason"] == reason
            assert "private signal value" not in repr(actual)
            assert actual["validation_errors"] is None
            assert actual["stack_trace"] is None


def _signal_received_event(name: str, args: list[object]) -> dict[str, object]:
    return {
        "event_type": "SignalReceived",
        "payload": {
            "signal_name": name,
            "value": serializer.encode(args, codec="avro"),
            "payload_codec": "avro",
        },
    }


def _workflow_started_event() -> dict[str, object]:
    return {
        "event_type": "WorkflowStarted",
        "payload": {"timestamp": "2026-04-21T00:00:00Z"},
    }


def _activity_completed_event(result: object) -> dict[str, object]:
    return {
        "event_type": "ActivityCompleted",
        "payload": {
            "result": serializer.encode(result, codec="avro"),
            "payload_codec": "avro",
        },
    }


def _update_accepted_event(
    update_id: str,
    name: str,
    args: list[object],
) -> dict[str, object]:
    return {
        "event_type": "UpdateAccepted",
        "payload": {
            "update_id": update_id,
            "update_name": name,
            "arguments": serializer.encode(args, codec="avro"),
            "payload_codec": "avro",
        },
    }


def _update_applied_event(
    update_id: str,
    name: str,
    args: list[object],
) -> dict[str, object]:
    return {
        "event_type": "UpdateApplied",
        "payload": {
            "update_id": update_id,
            "update_name": name,
            "arguments": serializer.encode(args, codec="avro"),
            "payload_codec": "avro",
        },
    }


class TestUpdateApplicationReplay:
    def test_start_boundary_update_applies_after_workflow_initialization(self) -> None:
        @workflow.defn(name="start-boundary-update-receiver")
        class StartBoundaryUpdateReceiver:
            def __init__(self) -> None:
                self.messages: list[str] = []

            @workflow.update("append")
            def append(self, value: str) -> list[str]:
                self.messages.append(value)
                return list(self.messages)

            @workflow.query("messages")
            def read_messages(self) -> list[str]:
                return list(self.messages)

            def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
                self.messages = ["started"]
                yield ctx.schedule_activity("wait", [])
                return list(self.messages)

        history = [
            _workflow_started_event(),
            _update_applied_event("upd-start", "append", ["after-start"]),
        ]

        assert query_state(
            StartBoundaryUpdateReceiver,
            history,
            [],
            "messages",
            payload_codec="avro",
        ) == ["started", "after-start"]

    def test_replay_applies_committed_update_events_to_workflow_state(self) -> None:
        history = [
            _update_applied_event("upd-1", "increment", [3]),
            _signal_received_event("increment", [4]),
        ]

        assert query_state(
            StatefulUpdateReceiver,
            applied(history),
            [],
            "count",
            payload_codec="avro",
        ) == 7

    def test_query_state_applies_update_after_final_activity_result(self) -> None:
        history = [
            _signal_received_event("increment", [1]),
            _activity_completed_event(None),
            _update_applied_event("upd-final", "increment", [5]),
        ]

        assert query_state(
            StatefulUpdateReceiver,
            applied(history),
            [],
            "count",
            payload_codec="avro",
        ) == 6

    def test_apply_update_completes_accepted_update_with_handler_result(self) -> None:
        history = [
            _signal_received_event("increment", [2]),
            _update_accepted_event("upd-2", "increment", [5]),
        ]

        command = answer_update(
            StatefulUpdateReceiver,
            history,
            [],
            "upd-2",
            payload_codec="avro",
        )

        assert isinstance(command, CompleteUpdate)
        assert command.update_id == "upd-2"
        assert command.result == {"count": 7}

    def test_an_update_without_a_handler_waits_for_a_worker_that_has_one(self) -> None:
        with pytest.raises(UpdateHandlerUnavailable, match="'missing'.*registers no handler"):
            answer_update(StatefulUpdateReceiver, [_update_accepted_event("upd-3", "missing", [])], [], "upd-3")

    def test_validation_rejects_before_acceptance_and_apply_does_not_run_validator_twice(self) -> None:
        with pytest.raises(UpdateRejected, match="amount must be non-negative"):
            validate_update(
                StatefulUpdateReceiver,
                [],
                [],
                "increment",
                [-1],
                payload_codec="avro",
            )

        command = answer_update(
            StatefulUpdateReceiver,
            [_update_accepted_event("upd-4", "increment", [-1])],
            [],
            "upd-4",
            payload_codec="avro",
        )

        assert isinstance(command, CompleteUpdate)
        assert command.update_id == "upd-4"
        assert command.result == {"count": -1}

    def test_apply_update_fails_handler_exceptions(self) -> None:
        command = answer_update(
            StatefulUpdateReceiver,
            [_update_accepted_event("upd-5", "explode", [])],
            [],
            "upd-5",
            payload_codec="avro",
        )

        assert isinstance(command, FailUpdate)
        assert command.update_id == "upd-5"
        assert command.exception_type == "RuntimeError"
        assert "update exploded" in command.message

    @pytest.mark.parametrize("codec", ["json", "workflow-serializer-y"])
    def test_update_without_args_rejects_unsupported_event_codec(self, codec: str) -> None:
        history = [
            {
                "event_type": "UpdateApplied",
                "payload": {
                    "update_id": "upd-bad-codec",
                    "update_name": "increment",
                    "payload_codec": codec,
                },
            },
            {"event_type": "UpdateCompleted", "payload": {"update_id": "upd-bad-codec", "result": None}},
        ]

        # Committed update arguments this worker cannot decode fault the task
        # with payload_type_mismatch; the decode error is the cause.
        with pytest.raises(PayloadTypeMismatch) as exc_info:
            replay(StatefulUpdateReceiver, history, [])
        assert exc_info.value.recorded == "update_arguments"
        assert isinstance(exc_info.value.__cause__, WorkflowPayloadDecodeError)
        assert "unsupported_payload_codec" in str(exc_info.value.__cause__)

    def test_replay_update_payload_decode_failure_logs_workflow_context(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        history = [
            {
                "event_id": "evt-8",
                "event_type": "UpdateApplied",
                "payload": {
                    "update_id": "upd-bad",
                    "update_name": "increment",
                    "arguments": "{not valid json",
                    "payload_codec": "avro",
                },
            },
            {"event_type": "UpdateCompleted", "payload": {"update_id": "upd-bad", "result": None}},
        ]

        with (
            caplog.at_level(logging.ERROR, logger="durable_workflow.workflow.replay"),
            pytest.raises(PayloadTypeMismatch) as exc_info,
        ):
            replay(StatefulUpdateReceiver, history, [], workflow_id="wf-2", run_id="run-2", payload_codec="avro")

        assert exc_info.value.reason == "payload_type_mismatch"
        err = exc_info.value.__cause__
        assert isinstance(err, WorkflowPayloadDecodeError)
        assert err.workflow_id == "wf-2"
        assert err.run_id == "run-2"
        assert err.event_id == "evt-8"
        assert err.receiver_kind == "update"
        assert err.receiver_name == "increment"
        assert err.codec == "avro"
        assert err.payload_head == "{not valid json"
        assert err.exception_type == "ValueError"

        assert len(caplog.records) == 1
        payload = caplog.records[0].durable_workflow_payload_decode
        assert payload["workflow_id"] == "wf-2"
        assert payload["run_id"] == "run-2"
        assert payload["event_id"] == "evt-8"
        assert payload["update_name"] == "increment"
        assert payload["codec"] == "avro"
        assert payload["payload_head"] == "{not valid json"
        assert payload["exception_type"] == "ValueError"

    def test_apply_update_decode_failure_uses_typed_error_context(self) -> None:
        command = answer_update(
            StatefulUpdateReceiver,
            [
                {
                    "event_id": "evt-9",
                    "event_type": "UpdateAccepted",
                    "payload": {
                        "update_id": "upd-bad",
                        "update_name": "increment",
                        "arguments": "{not valid json",
                        "payload_codec": "avro",
                    },
                },
            ],
            [],
            "upd-bad",
            workflow_id="wf-3",
            run_id="run-3",
            payload_codec="avro",
        )

        # Caller input that does not decode fails the update with fixed text.
        assert isinstance(command, FailUpdate)
        assert command.update_id == "upd-bad"
        assert command.exception_type == "update_argument_decode_failed"
        assert command.exception_class == "durable_workflow.errors.WorkflowPayloadDecodeError"
        assert command.message == (
            "The update arguments could not be decoded for the update handler. The update was not applied."
        )
