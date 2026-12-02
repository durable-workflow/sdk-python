from __future__ import annotations

import pytest

from durable_workflow.errors import (
    ActivityCancelled,
    ActivityFailure,
    DurableWorkflowError,
    InvalidArgument,
    NamespaceNotFound,
    QueryFailed,
    RuntimeCapabilityUnsupported,
    RuntimeDiscoveryUnavailable,
    ServerError,
    SignalFailed,
    Unauthorized,
    UpdateFailed,
    UpdateRejected,
    UpdateValidationFailed,
    WorkflowAlreadyStarted,
    WorkflowCancelled,
    WorkflowNotFound,
    _raise_for_status,
)


def test_activity_failure_preserves_a_type_at_the_wire_limit() -> None:
    failure_type = "é" * 127 + "a"
    failure = ActivityFailure(failure_type, "closed")
    assert failure.failure_type == failure_type
    assert failure.non_retryable is False
    assert str(failure) == "closed"


@pytest.mark.parametrize("failure_type", ["", " padded", "padded ", "é" * 128, "\ud800"])
def test_activity_failure_rejects_a_type_that_cannot_cross_the_wire(failure_type: str) -> None:
    with pytest.raises(ValueError):
        ActivityFailure(failure_type, "closed")


class TestRaiseForStatus:
    def test_200_noop(self) -> None:
        _raise_for_status(200, {})

    def test_401_unauthorized(self) -> None:
        with pytest.raises(Unauthorized):
            _raise_for_status(401, {"message": "bad token"})

    def test_404_workflow(self) -> None:
        with pytest.raises(WorkflowNotFound):
            _raise_for_status(404, {"reason": "workflow_not_found"}, context="wf-1")

    def test_404_instance_not_found(self) -> None:
        with pytest.raises(WorkflowNotFound):
            _raise_for_status(404, {"reason": "instance_not_found"}, context="wf-1")

    def test_404_query_not_found(self) -> None:
        with pytest.raises(QueryFailed):
            _raise_for_status(404, {"reason": "query_not_found", "message": "query [status] not declared"})

    def test_404_unknown_signal(self) -> None:
        with pytest.raises(SignalFailed) as exc_info:
            _raise_for_status(404, {"reason": "unknown_signal", "message": "signal [advance] not declared"})
        assert exc_info.value.reason == "unknown_signal"
        assert exc_info.value.status == 404

    def test_404_namespace(self) -> None:
        with pytest.raises(NamespaceNotFound):
            _raise_for_status(404, {"reason": "namespace_not_found", "message": "ns missing"})

    def test_404_generic(self) -> None:
        with pytest.raises(ServerError):
            _raise_for_status(404, {"reason": "other"})

    @pytest.mark.parametrize("reason", ["duplicate_not_allowed", "instance_already_started"])
    def test_409_duplicate(self, reason: str) -> None:
        with pytest.raises(WorkflowAlreadyStarted) as duplicate:
            _raise_for_status(409, {"reason": reason}, context="resource-017")
        assert duplicate.value.workflow_id == "resource-017"

    def test_409_query_rejected(self) -> None:
        with pytest.raises(QueryFailed):
            _raise_for_status(409, {"reason": "query_rejected", "message": "workflow unavailable"})

    def test_409_terminal_signal_rejected(self) -> None:
        with pytest.raises(SignalFailed) as exc_info:
            _raise_for_status(
                409,
                {
                    "reason": "run_not_active",
                    "message": "workflow is completed",
                    "control_plane": {"operation": "signal"},
                },
            )
        assert exc_info.value.reason == "run_not_active"
        assert exc_info.value.status == 409

    def test_409_request_id_conflict_maps_to_signal_failed(self) -> None:
        body = {
            "reason": "request_id_conflict",
            "message": "request id order-42 is retained for a different intent",
            "request_id": "order-42",
            "retained_command_id": "cmd-7",
            "retained_command_type": "signal",
            "retained_outcome": "received",
            "conflict": ["name", "arguments"],
        }
        with pytest.raises(SignalFailed) as exc_info:
            _raise_for_status(409, body)
        error = exc_info.value
        assert error.reason == "request_id_conflict"
        assert error.status == 409
        assert error.request_id == "order-42"
        assert error.body == body
        assert error.details == {
            "request_id": "order-42",
            "retained_command_id": "cmd-7",
            "retained_command_type": "signal",
            "retained_outcome": "received",
            "conflict": ["name", "arguments"],
        }

    def test_409_request_id_conflict_maps_to_update_failed(self) -> None:
        body = {
            "reason": "request_id_conflict",
            "message": "request id order-42 is retained for a different intent",
            "request_id": "order-42",
            "retained_command_id": "cmd-7",
            "retained_command_type": "update",
            "retained_outcome": "accepted",
            "conflict": ["arguments"],
        }
        with pytest.raises(UpdateFailed) as exc_info:
            _raise_for_status(409, body)
        error = exc_info.value
        assert error.reason == "request_id_conflict"
        assert error.status == 409
        assert error.request_id == "order-42"
        assert error.body == body
        assert error.details["retained_command_id"] == "cmd-7"
        assert error.details["conflict"] == ["arguments"]
        assert error.update_id is None

    def test_409_request_id_conflict_falls_back_to_control_plane_operation(self) -> None:
        body = {"reason": "request_id_conflict", "message": "retained", "control_plane": {"operation": "update"}}
        with pytest.raises(UpdateFailed) as exc_info:
            _raise_for_status(409, body)
        assert exc_info.value.reason == "request_id_conflict"
        assert exc_info.value.request_id is None
        assert exc_info.value.details == {}

    def test_409_request_id_conflict_without_command_type_stays_server_error(self) -> None:
        with pytest.raises(ServerError) as exc_info:
            _raise_for_status(409, {"reason": "request_id_conflict", "message": "retained"})
        assert exc_info.value.reason() == "request_id_conflict"

    def test_signal_and_update_failed_constructors_stay_compatible(self) -> None:
        signal = SignalFailed("signal rejected")
        assert (signal.reason, signal.status, signal.body) == (None, None, None)
        assert (signal.request_id, signal.details) == (None, {})

        update = UpdateFailed("handler failed", status=422, body={"update_status": "failed", "update_id": "upd-1"})
        assert (update.reason, update.request_id, update.details, update.update_id) == (None, None, {}, "upd-1")

        keyed = UpdateFailed("handler failed", status=422, body={"reason": "update_failed", "request_id": "key-1"})
        assert (keyed.reason, keyed.request_id, keyed.details) == ("update_failed", "key-1", {})

        explicit = SignalFailed("conflict", reason="request_id_conflict", request_id="key-2", details={"conflict": []})
        assert (explicit.request_id, explicit.details) == ("key-2", {"conflict": []})

    def test_409_terminal_query_rejected(self) -> None:
        with pytest.raises(QueryFailed) as exc_info:
            _raise_for_status(
                409,
                {
                    "reason": "run_not_active",
                    "message": "workflow is completed",
                    "control_plane": {"operation": "query"},
                },
            )
        assert exc_info.value.reason == "run_not_active"
        assert exc_info.value.status == 409

    def test_409_update_rejected(self) -> None:
        with pytest.raises(UpdateRejected):
            _raise_for_status(409, {"reason": "update_rejected", "message": "rejected by handler"})

    def test_409_generic(self) -> None:
        with pytest.raises(ServerError):
            _raise_for_status(409, {"reason": "other"})

    def test_422_invalid(self) -> None:
        with pytest.raises(InvalidArgument) as exc_info:
            _raise_for_status(422, {"message": "bad", "errors": {"f": ["req"]}})
        assert exc_info.value.errors == {"f": ["req"]}
        assert type(exc_info.value) is InvalidArgument

    def test_422_accepted_update_failure_preserves_diagnostics_and_legacy_catch(self) -> None:
        body = {
            "update_status": "failed", "accepted": True,
            "failure_message": "inventory unavailable", "message": "generic failure",
            "workflow_id": "wf-1", "run_id": "run-1", "update_id": "update-1",
            "failure_id": "failure-1",
        }
        with pytest.raises(InvalidArgument) as exc_info:
            _raise_for_status(422, body)
        error = exc_info.value
        assert isinstance(error, UpdateFailed)
        assert str(error) == "inventory unavailable"
        assert error.status == 422
        assert error.body is body
        assert error.errors is None
        assert (error.workflow_id, error.run_id, error.update_id, error.failure_id) == (
            "wf-1", "run-1", "update-1", "failure-1",
        )

    @pytest.mark.parametrize("failure_message", [None, "", "  ", 42])
    @pytest.mark.parametrize("message", ["handler failed", None, "", "  ", 42])
    def test_update_failure_message_fallback(self, failure_message: object, message: object) -> None:
        with pytest.raises(UpdateFailed) as exc_info:
            _raise_for_status(422, {
                "update_status": "failed", "failure_message": failure_message, "message": message,
            })
        assert str(exc_info.value) == (
            message if message == "handler failed" else "workflow update failed"
        )

    def test_update_failure_missing_or_malformed_identities_remain_absent(self) -> None:
        with pytest.raises(UpdateFailed) as exc_info:
            _raise_for_status(422, {
                "update_status": "failed", "workflow_id": 42, "run_id": " ", "update_id": None,
            })
        error = exc_info.value
        assert (error.workflow_id, error.run_id, error.update_id, error.failure_id) == (
            None, None, None, None,
        )

    def test_rejected_update_arguments_are_not_handler_failure(self) -> None:
        with pytest.raises(InvalidArgument) as exc_info:
            _raise_for_status(422, {
                "update_status": "rejected", "message": "invalid arguments",
                "validation_errors": {"quantity": ["must be positive"]},
            })
        assert type(exc_info.value) is InvalidArgument
        assert exc_info.value.errors == {"quantity": ["must be positive"]}

    def test_422_update_validator_rejected_is_typed(self) -> None:
        with pytest.raises(UpdateRejected) as exc_info:
            _raise_for_status(
                422,
                {
                    "reason": "update_validator_rejected",
                    "update_status": "failed",
                    "message": "approval required",
                    "validation_errors": {"approved": ["must be true"]},
                },
            )
        assert exc_info.value.validation_errors == {"approved": ["must be true"]}

    @pytest.mark.parametrize(
        ("status", "reason", "retryable"),
        [
            (409, "update_validation_capability_unsupported", False),
            (409, "update_validator_worker_unavailable", True),
            (422, "update_validation_request_id_required", True),
            (504, "update_validator_worker_lost", False),
        ],
    )
    def test_update_validation_infrastructure_failures_are_typed(
        self, status: int, reason: str, retryable: bool
    ) -> None:
        with pytest.raises(UpdateValidationFailed) as exc_info:
            _raise_for_status(
                status,
                {
                    "reason": reason,
                    "update_status": "failed",
                    "message": "validation could not complete",
                    "retryable": retryable,
                },
            )

        assert exc_info.value.reason == reason
        assert exc_info.value.status == status
        assert exc_info.value.retryable is retryable

    def test_422_invalid_signal_arguments(self) -> None:
        body = {
            "reason": "invalid_signal_arguments",
            "message": "signal argument validation failed",
            "validation_errors": {"name": ["The name argument must be a string."]},
        }
        with pytest.raises(SignalFailed) as exc_info:
            _raise_for_status(422, body)
        assert exc_info.value.reason == "invalid_signal_arguments"
        assert exc_info.value.status == 422
        assert exc_info.value.body == body
        assert exc_info.value.validation_errors == {"name": ["The name argument must be a string."]}

    def test_422_invalid_query_arguments(self) -> None:
        body = {
            "reason": "invalid_query_arguments",
            "message": "query argument validation failed",
            "validation_errors": {"prefix": ["The prefix argument is required."]},
        }
        with pytest.raises(QueryFailed) as exc_info:
            _raise_for_status(422, body)
        assert exc_info.value.reason == "invalid_query_arguments"
        assert exc_info.value.status == 422
        assert exc_info.value.body == body
        assert exc_info.value.validation_errors == {"prefix": ["The prefix argument is required."]}

    def test_500_server_error(self) -> None:
        with pytest.raises(ServerError) as exc_info:
            _raise_for_status(500, {"message": "internal"})
        assert exc_info.value.status == 500


class TestServerErrorReason:
    def test_reason_from_dict(self) -> None:
        e = ServerError(409, {"reason": "lease_expired"})
        assert e.reason() == "lease_expired"

    def test_reason_from_str(self) -> None:
        e = ServerError(500, "plain text")
        assert e.reason() is None


class TestRuntimeCapabilityErrors:
    def test_discovery_error_retains_actionable_context(self) -> None:
        cause = ServerError(503, {"reason": "unavailable"})
        error = RuntimeDiscoveryUnavailable(
            "Client.query_workflow",
            "worker_protocol.server_capabilities.query_tasks",
            "check discovery authorization",
            cause=cause,
        )

        assert isinstance(error, DurableWorkflowError)
        assert error.operation == "Client.query_workflow"
        assert (
            error.required_path
            == "worker_protocol.server_capabilities.query_tasks"
        )
        assert error.cause is cause

    def test_unsupported_error_retains_discovered_values(self) -> None:
        error = RuntimeCapabilityUnsupported(
            "Client.update_workflow",
            "update.wait_for=validated",
            "select a discovered stage",
            supported_values=("accepted", "completed"),
        )

        assert isinstance(error, DurableWorkflowError)
        assert error.operation == "Client.update_workflow"
        assert error.capability == "update.wait_for=validated"
        assert error.supported_values == ("accepted", "completed")


class TestCancellationContract:
    """Cancellation exceptions must not be caught by generic ``except Exception:``.

    Guards the pre-1.0 design decision that ``WorkflowCancelled`` and
    ``ActivityCancelled`` inherit from :class:`BaseException` directly, so that
    user worker/activity code cannot accidentally swallow a cancellation signal
    in a catch-all.
    """

    def test_workflow_cancelled_not_caught_by_exception(self) -> None:
        try:
            raise WorkflowCancelled("stop")
        except Exception:  # noqa: BLE001 — intentional: proves it does NOT catch
            pytest.fail("WorkflowCancelled must not be catchable via except Exception")
        except WorkflowCancelled:
            pass

    def test_activity_cancelled_not_caught_by_exception(self) -> None:
        try:
            raise ActivityCancelled("stop")
        except Exception:  # noqa: BLE001 — intentional: proves it does NOT catch
            pytest.fail("ActivityCancelled must not be catchable via except Exception")
        except ActivityCancelled:
            pass

    def test_workflow_cancelled_not_caught_by_durableworkflowerror(self) -> None:
        """Belt-and-braces: DurableWorkflowError is also an Exception subclass."""
        try:
            raise WorkflowCancelled("stop")
        except DurableWorkflowError:
            pytest.fail(
                "WorkflowCancelled must not be catchable via except DurableWorkflowError"
            )
        except WorkflowCancelled:
            pass

    def test_activity_cancelled_not_caught_by_durableworkflowerror(self) -> None:
        try:
            raise ActivityCancelled("stop")
        except DurableWorkflowError:
            pytest.fail(
                "ActivityCancelled must not be catchable via except DurableWorkflowError"
            )
        except ActivityCancelled:
            pass

    def test_cancellation_explicitly_caught_by_baseexception(self) -> None:
        """Callers that really want to catch everything still can — by naming BaseException."""
        for exc_cls in (WorkflowCancelled, ActivityCancelled):
            try:
                raise exc_cls("stop")
            except BaseException as e:  # noqa: BLE001 — intentional
                assert isinstance(e, exc_cls)

    def test_cancellation_inheritance_shape(self) -> None:
        assert issubclass(WorkflowCancelled, BaseException)
        assert issubclass(ActivityCancelled, BaseException)
        assert not issubclass(WorkflowCancelled, Exception)
        assert not issubclass(ActivityCancelled, Exception)
        assert not issubclass(WorkflowCancelled, DurableWorkflowError)
        assert not issubclass(ActivityCancelled, DurableWorkflowError)
