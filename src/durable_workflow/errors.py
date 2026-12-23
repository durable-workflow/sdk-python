"""Typed exceptions raised by the Durable Workflow client and worker.

Every *error* exception inherits from :class:`DurableWorkflowError`, so
callers that only want to distinguish SDK errors from unrelated failures can
catch that base. More specific subclasses let callers react to particular
outcomes — workflow-not-found, update-rejected, schedule-already-exists —
without parsing server response bodies.

Cancellation is intentionally *not* in that hierarchy. :class:`WorkflowCancelled`
and :class:`ActivityCancelled` inherit from :class:`BaseException` directly,
so a generic ``except Exception:`` block cannot accidentally swallow a
cancellation signal. Callers that want to handle cancellation must name the
class explicitly (``except (ActivityCancelled, ...):``). This mirrors the way
:class:`asyncio.CancelledError` and :class:`KeyboardInterrupt` behave in the
standard library and avoids the historical mistake called out in
https://github.com/temporalio/sdk-python/issues/1292.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal, TypedDict
from urllib.parse import urlsplit

import httpx

from .cancellation import CancellationContext, ScopedCancellationContext


class DurableWorkflowError(Exception):
    """Base class for every exception raised by the SDK."""

    #: Seconds the Server asked the client to wait before retrying, parsed
    #: from the ``Retry-After`` header of the HTTP response this error was
    #: raised for (delta-seconds or HTTP-date). ``None`` when there was none.
    retry_after: float | None = None


class PayloadProtectionError(DurableWorkflowError, ValueError):
    """A protected payload could not be written or safely opened."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


class AvroDecodeLimitExceeded(DurableWorkflowError, ValueError):
    """A binary Avro payload exceeds a decode limit and was refused unread.

    ``codec_error`` is one of two fixed codes, which also starts the
    message:

    - ``avro_value_limit_exceeded``: the payload declares more decoded values
      than ``max_values`` of
      :class:`~durable_workflow.serializer.AvroDecodeLimits` allows.
    - ``avro_block_count_exceeds_input``: an array or map block declares more
      items than there are bytes left in the payload, so it cannot be real.

    Nesting deeper than ``max_depth`` is an ``invalid_payload_framing``
    ``ValueError``, not this error.

    It is a ``ValueError`` like every other payload decode failure, and
    replay reports its code as ``failure.codec_error``.
    """

    def __init__(self, codec_error: str, message: str, *, limit: int | None = None) -> None:
        super().__init__(f"{codec_error}: {message}")
        #: The fixed refusal code, reported as ``failure.codec_error``.
        self.codec_error = codec_error
        #: The configured value limit that was exceeded, or ``None`` for a
        #: block count that exceeds the remaining input.
        self.limit = limit


class ContinueAsNewTargetUnsupported(DurableWorkflowError):
    """The current worker registration cannot send a continue-as-new target."""

    reason = "unsupported_target_build"

    def __init__(self) -> None:
        super().__init__(f"{self.reason}: the Server did not advertise build selection for this worker session")


class ActivityHeartbeatResumeUnavailable(DurableWorkflowError):
    """This claim did not supply the supported heartbeat-resume contract."""

    def __init__(self) -> None:
        super().__init__("activity_heartbeat_resume v1 is unavailable for this claim")


class ReplayClockUnavailable(DurableWorkflowError):
    """The current execution has no proved business replay-time boundary."""

    def __init__(self) -> None:
        super().__init__("business replay time is unavailable at this execution boundary")


class FailureReportTooLarge(DurableWorkflowError, ValueError):
    """Required failure identity or semantics cannot fit the reporting budget.

    This is a local reporting refusal, not the application's failure. No claim
    identity, failure type or retry decision is shortened to make it fit.
    """

    def __init__(self, limit_bytes: int) -> None:
        self.limit_bytes = limit_bytes
        super().__init__(
            f"failure report identity or semantics cannot fit the {limit_bytes}-byte encoded request budget"
        )


class QueryTaskAuthorityLost(DurableWorkflowError):
    """A query delivery cannot safely load or invoke its handler."""

    def __init__(self, query_task_id: str, reason: str) -> None:
        super().__init__(f"query task {query_task_id!r} cannot continue: {reason}")
        self.query_task_id = query_task_id
        self.reason = reason


class ResponseBodyTooLarge(DurableWorkflowError):
    """A response body decoded to more bytes than the client allows.

    The bound (``Client(max_response_body_bytes=...)``, 128 MiB by default)
    applies after ``Content-Encoding`` decoding, so a small compressed answer
    cannot expand without limit in memory. Not retried.
    """

    def __init__(self, limit: int, path: str = "") -> None:
        super().__init__(f"response body{f' from {path}' if path else ''} exceeds {limit} decoded bytes")
        self.limit = limit
        self.path = path


class ServerCapabilitiesDigestError(DurableWorkflowError):
    """A worker answer elided ``server_capabilities`` with a digest this worker does not hold.

    The Server only elides with the digest a request sent (server#1262), so
    this is a protocol failure, never a transient condition.
    """

    def __init__(self, message: str, *, digest: str | None = None) -> None:
        super().__init__(message)
        self.digest = digest


class ActivityWorkerLost(DurableWorkflowError):
    """An activity delivery lost its original live execution authority.

    ``reason`` is the local cause, for example ``attempt_closed`` from a
    heartbeat refusal or ``activity_lease_renewal_unavailable`` when renewal
    kept failing. When the worker releases such a claim through the Server it
    reports the cross-SDK failure type :data:`WORKER_LOST_FAILURE_TYPE`
    (``"worker_lost"``) with class ``ActivityWorkerLost`` and this cause in
    the message and details. ``hint`` says what to do about it, and is part of
    the message.
    """

    def __init__(self, task_id: str, reason: str, hint: str | None = None) -> None:
        super().__init__(f"activity task {task_id!r} cannot continue: {reason}" + (f". {hint}" if hint else ""))
        self.task_id = task_id
        self.reason = reason


#: Deprecated alias of :class:`ActivityWorkerLost`, kept so existing
#: ``except ActivityLeaseAuthorityLost`` handlers keep working.
ActivityLeaseAuthorityLost = ActivityWorkerLost

#: Failure type of an activity attempt whose worker released a claim it could
#: not maintain. Recorded as ``exception_type``; it can be listed in an
#: activity retry policy's ``non_retryable_error_types``.
WORKER_LOST_FAILURE_TYPE = "worker_lost"
#: Exception class in older histories for an activity attempt that lost its lease.
#: They may lack the ``failure_reason`` that :meth:`ActivityFailed.lease_loss_reason` reads.
ACTIVITY_LEASE_EXPIRED_EXCEPTION_CLASS = "Workflow\\V2\\Exceptions\\ActivityLeaseExpiredException"
#: The reasons the Server records for a lease that it settled.
_LEASE_LOSS_REASONS = ("lease_expired", "worker_deregistered")


class InvalidWorkflowDefinition(DurableWorkflowError, ValueError):
    """Workflow authoring uses an unsupported entry point or result."""


class NonDeterministicCallWarning(UserWarning):
    """Workflow code reads the clock or makes a random value.

    The value is another one on every replay. Once it decides a branch or goes
    into the input of a step, the run no longer does what its history says. Use
    the context's method that the warning names. To silence it for a value that
    doesn't matter, use :func:`warnings.filterwarnings` with this category.
    """


class DuplicateRegistrationError(DurableWorkflowError, ValueError):
    """One registration scope assigns a wire name to multiple definitions."""

    def __init__(
        self, registration_kind: str, wire_name: str,
        first_definition: object, second_definition: object,
    ) -> None:
        def label(definition: object) -> str:
            if isinstance(definition, str):
                return definition
            module = getattr(definition, "__module__", type(definition).__module__)
            name = getattr(definition, "__qualname__", type(definition).__qualname__)
            return f"{module}.{name}"

        self.registration_kind = registration_kind
        self.wire_name = wire_name
        self.first_definition = label(first_definition)
        self.second_definition = label(second_definition)
        super().__init__(
            f"duplicate {registration_kind} name {wire_name!r}: "
            f"{self.first_definition} conflicts with {self.second_definition}"
        )


class DurableOperationCancelled(DurableWorkflowError):
    """A durable selection member was explicitly cancelled."""

    def __init__(
        self,
        selection_group_id: str,
        member_key: int | str,
        member_index: int,
        operation_kind: str,
        operation_identity: str,
    ) -> None:
        super().__init__(f"Selected {operation_kind} operation {operation_identity} was explicitly cancelled.")
        self.selection_group_id = selection_group_id
        self.member_key = member_key
        self.member_index = member_index
        self.operation_kind = operation_kind
        self.operation_identity = operation_identity


class RuntimeDiscoveryUnavailable(DurableWorkflowError):
    """Runtime discovery could not prove that an operation is available.

    ``operation`` names the requested SDK operation and ``required_path`` is
    the field the SDK expected from ``GET /api/cluster/info``. ``cause`` is
    retained when discovery itself failed.
    """

    def __init__(
        self,
        operation: str,
        required_path: str,
        message: str,
        *,
        cause: BaseException | None = None,
    ) -> None:
        super().__init__(message)
        self.operation = operation
        self.required_path = required_path
        self.cause = cause


class RuntimeCapabilityUnsupported(DurableWorkflowError):
    """The discovered runtime explicitly does not support an operation."""

    def __init__(
        self,
        operation: str,
        capability: str,
        message: str,
        *,
        supported_values: tuple[str, ...] = (),
    ) -> None:
        super().__init__(message)
        self.operation = operation
        self.capability = capability
        self.supported_values = supported_values


class ExternalPayloadError(DurableWorkflowError):
    """Base class for failures at the runtime-owned payload boundary.

    ``reason`` and ``retryable`` are stable protocol fields. ``status`` and
    ``body`` preserve the runtime response when the failure came from HTTP;
    local reference and integrity validation use the same typed hierarchy.
    """

    reason = "external_payload_error"
    default_retryable = False

    def __init__(
        self,
        message: str,
        *,
        status: int | None = None,
        retryable: bool | None = None,
        reference_id: str | None = None,
        body: object | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.retryable = self.default_retryable if retryable is None else retryable
        self.reference_id = reference_id
        self.body = body


class ExternalPayloadNotFound(ExternalPayloadError):
    """The opaque reference is absent from the authenticated namespace."""

    reason = "external_payload_not_found"


class ExternalPayloadExpired(ExternalPayloadError):
    """An unclaimed runtime payload reference expired before use."""

    reason = "external_payload_expired"


class ExternalPayloadUnauthorized(ExternalPayloadError):
    """The runtime credential cannot upload or fetch namespace payloads."""

    reason = "external_payload_unauthorized"


class ExternalPayloadUnavailable(ExternalPayloadError):
    """Runtime-owned payload storage is temporarily unavailable."""

    reason = "external_payload_unavailable"
    default_retryable = True


class ExternalPayloadOversized(ExternalPayloadError):
    """The encoded payload exceeds the runtime transport's advertised limit."""

    reason = "external_payload_oversized"


class ExternalPayloadUnsupported(ExternalPayloadError):
    """The runtime reference schema, codec, or transport shape is unsupported."""

    reason = "external_payload_unsupported"


class ExternalPayloadIntegrityMismatch(ExternalPayloadError):
    """Fetched bytes or metadata do not match the opaque reference.

    ``codec_error`` names the failed check when the SDK verified the bytes
    itself: ``external_payload_size_mismatch`` or
    ``external_payload_sha256_mismatch``. Otherwise, such as when the runtime
    refused the object, it is ``external_payload_integrity_mismatch``.
    """

    reason = "external_payload_integrity_mismatch"

    def __init__(self, message: str, *, codec_error: str = "external_payload_integrity_mismatch",
                 **details: Any) -> None:
        super().__init__(message, **details)
        self.codec_error = codec_error


class ServerError(DurableWorkflowError):
    """A server response was an error that does not map to a typed subclass.

    The HTTP status is on :attr:`status`, and the parsed JSON body is on
    :attr:`body` when the server returned one. The text leaves out the
    ``server_capabilities`` that the Server adds to every worker answer.
    """

    def __init__(self, status: int, body: object) -> None:
        said = body
        if isinstance(body, dict):
            said = {name: value for name, value in body.items() if name != "server_capabilities"}
        super().__init__(f"server returned {status}: {said!r}")
        self.status = status
        self.body = body

    def reason(self) -> str | None:
        """Return the machine-readable ``reason`` field from the response body, if any."""
        if isinstance(self.body, dict):
            return self.body.get("reason")
        return None

    def worker_deregistration_retry_delay(self, worker_id: str, registration_token: str) -> int | None:
        """Return a delay only for an identity-preserving fenced transient."""
        body = self.body
        if (
            self.status != 503 or not isinstance(body, dict)
            or body.get("reason") not in ("backend_lock_pressure", "backend_unavailable")
            or body.get("operation") != "deregister_worker" or body.get("outcome") != "unknown"
            or body.get("worker_id") != worker_id or body.get("registration_token") != registration_token
            or body.get("retryable") is not True
            or type(body.get("retry_after_seconds")) is not int
            or not 0 < body["retry_after_seconds"] <= 60
        ):
            return None
        return int(body["retry_after_seconds"])

    def poll_capacity_backpressure_delay(self, task_kind: str, task_queue: str) -> int | None:
        """Return the advertised wait only for a complete poll-capacity refusal."""
        body = self.body
        if (
            self.status != 429
            or not isinstance(body, dict)
            or body.get("reason") != "long_poll_capacity_exhausted"
            or body.get("poll_status") != "long_poll_capacity_exhausted"
            or "task" not in body or body["task"] is not None
            or body.get("task_kind") != task_kind
            or body.get("task_queue") != task_queue
            or body.get("retryable") is not True
            or type(body.get("retry_after_seconds")) is not int
            or body["retry_after_seconds"] <= 0
            or body["retry_after_seconds"] > 60
        ):
            return None
        return int(body["retry_after_seconds"])

    def is_storage_admission_failure(self, poll_request_id: str | None = None) -> bool:
        """Whether the runtime explicitly refused admission and requested an identity-preserving retry."""
        body = self.body
        if (
            self.status != 503
            or not isinstance(body, dict)
            or self.reason() not in ("storage_pressure", "storage_admission_unavailable")
            or body.get("retryable") is not True
            or type(body.get("retry_after_seconds")) is not int
            or body["retry_after_seconds"] <= 0
            or body.get("storage_state") not in ("draining", "fenced")
            or (self.reason() == "storage_admission_unavailable" and body["storage_state"] != "fenced")
            or ("request_admitted" in body and body["request_admitted"] is not False)
        ):
            return False
        if poll_request_id is None:
            return body.get("request_admitted") is False
        return (
            bool(poll_request_id)
            and "task" in body and body["task"] is None
            and body.get("poll_status") == self.reason()
            and body.get("poll_request_id") == poll_request_id
            and body.get("retry_same_poll_request_id") is True
            and body.get("claim_admitted") is False
        )


ACTIVITY_FAILURE_CAUSES_INVALID = "invalid_activity_failure_causes"
ACTIVITY_FAILURE_CAUSES_READER_UNAVAILABLE = "activity_failure_causes_reader_unavailable"
ACTIVITY_FAILURE_CAUSES_READER_REQUIRED = "activity_failure_causes_reader_required"
HISTORY_EXPORT_PORTABLE_ENVELOPE_REQUIRED = "history_export_portable_envelope_required"


class ActivityFailureCausesRefused(ServerError):
    """The Server refused an activity failure report because of its ``causes``.

    Raised for HTTP 422 ``invalid_activity_failure_causes`` (the list broke a
    v1 rule, which is a bug in the producer) and HTTP 409
    ``activity_failure_causes_reader_unavailable`` (a workflow worker on the
    run's queue cannot read causes yet). In both cases the Server recorded
    nothing, so the same failure can be reported again without ``causes``.
    Workers do that automatically. :attr:`rule` and :attr:`path` name the
    refused rule and its structural location for a 422 and are ``None``
    otherwise. The Server never echoes cause text.
    """

    def __init__(self, status: int, body: object) -> None:
        super().__init__(status, body)
        rule = body.get("rule") if isinstance(body, dict) else None
        path = body.get("path") if isinstance(body, dict) else None
        self.rule: str | None = rule if isinstance(rule, str) else None
        self.path: str | None = path if isinstance(path, str) else None


class ActivityFailureCauseReaderRequired(ServerError):
    """HTTP 409 ``activity_failure_causes_reader_required`` on a workflow history page.

    The run retains activity failure causes and the Server does not consider
    this worker's current registration a cause reader. The worker abandons
    the workflow task instead of reading the page again.
    """


class PortableHistoryExportRequired(ServerError):
    """HTTP 409 ``history_export_portable_envelope_required`` on a bundle export.

    The run retains activity failure causes, which only the portable history
    envelope carries. Use :meth:`~durable_workflow.Client.export_portable_history`.
    """


class ActivityHeartbeatUnavailable(ServerError):
    """An activity heartbeat could not reach the Server because of a transient outage.

    :meth:`~durable_workflow.ActivityContext.heartbeat` and
    :meth:`~durable_workflow.ActivityContext.heartbeat_sync` raise this after
    the client's own transport retries are used up, for example during a
    Server or database failover. It is raised only for failures that may
    succeed unchanged once the Server recovers: a refused, reset or timed-out
    connection; a 500, 502, 503 or 504 without a protocol ``reason`` or with
    the generic ``server_error`` reason; a 503 ``storage_unavailable`` or
    ``backend_unavailable``; and a 5xx or 429 that says ``retryable: true``.

    The heartbeat was not confirmed, but the attempt has not lost its
    authority. Activity code may keep working and heartbeat again later,
    waiting at least ``retry_after`` when it is set. A cancellation or lost
    attempt still raises :class:`~durable_workflow.errors.ActivityCancelled`
    or :class:`~durable_workflow.errors.ActivityWorkerLost`, and other
    refusals keep their own errors.

    It subclasses :class:`~durable_workflow.errors.ServerError`, so existing
    ``except ServerError`` handlers still catch it. ``status`` and ``body``
    are those of the HTTP response, or ``0`` and ``None`` when no response
    arrived. ``cause`` (also ``__cause__``) is the underlying error, and
    ``retry_after`` is the Server's ``Retry-After`` in seconds, or ``None``
    when it sent none.
    """

    def __init__(self, task_id: str, cause: BaseException) -> None:
        if isinstance(cause, ServerError):
            status, body = cause.status, cause.body
        else:
            status, body = 0, None
        super().__init__(status, body)
        detail = f"server returned {status}: {body!r}" if status else f"{type(cause).__name__}: {cause}"
        self.args = (f"activity task {task_id!r} heartbeat not delivered; the Server is unavailable ({detail})",)
        self.task_id = task_id
        self.cause = cause
        retry_after = getattr(cause, "retry_after", None)
        self.retry_after = float(retry_after) if isinstance(retry_after, (int, float)) else None


WORKFLOW_TASK_COMPLETION_BYTES = "workflow_task_completion_bytes"


class WorkflowTaskCompletionTooLarge(ServerError):
    """The Server refused a workflow-task completion as too large (typed 413).

    Server 3.6.0 and later accept a workflow-task completion of up to 16
    payload limits (32 MiB by default) and refuse a larger one with ``413
    payload_too_large`` and ``limit_kind: workflow_task_completion_bytes``.
    The worker may re-encode the same commands once under a refreshed payload
    policy. If the current policy still cannot fit the completion, the worker
    fails the run with a ``structural_limit`` failure.

    :attr:`limit` is the Server's aggregate limit in bytes, when it reported
    one. :attr:`size` is the encoded request body the SDK sent, in bytes.
    """

    non_retryable = True
    limit_kind = WORKFLOW_TASK_COMPLETION_BYTES

    def __init__(self, status: int, body: object, *, size: int | None = None) -> None:
        super().__init__(status, body)
        limit = body.get("limit") if isinstance(body, dict) else None
        message = body.get("message") if isinstance(body, dict) else None
        self.limit: int | None = limit if type(limit) is int else None
        self.size = size
        self.server_message: str | None = message if isinstance(message, str) and message else None
        self.args = (self.structural_limit_message(),)

    @staticmethod
    def matches(status: int, body: object) -> bool:
        """Whether a response is the typed completion-size refusal."""
        return (
            status == 413
            and isinstance(body, dict)
            and body.get("reason") == "payload_too_large"
            and body.get("limit_kind") == WORKFLOW_TASK_COMPLETION_BYTES
        )

    def structural_limit_message(self) -> str:
        """The failure message the worker records on the run.

        It starts with ``Structural limit exceeded:``, which the Server
        classifies as the ``structural_limit`` failure category.
        """
        size = f"{self.size} bytes" if self.size is not None else "larger than the limit"
        limit = f"the server limit of {self.limit} bytes" if self.limit is not None else "the server limit"
        return (
            f"Structural limit exceeded: {WORKFLOW_TASK_COMPLETION_BYTES}: the workflow task completion is "
            f"{size}, over {limit}. Split the fan-out into smaller batches, move work into child workflows, "
            "or continue-as-new; offload large payloads with external payload storage."
        )


HISTORY_TRANSACTION_REFUSALS = frozenset({"history_transaction_limit_exceeded", "completion_budget_exceeded"})
_HISTORY_TRANSACTION_UNITS = {
    "history_transaction_size": "history events",
    "history_transaction_bytes": "history bytes",
    "history_transaction_rows": "rows",
}


class WorkflowTaskHistoryLimitExceeded(WorkflowTaskCompletionTooLarge):
    """The Server refused a completion over its history-transaction budget.

    A workflow-task completion is recorded in one history transaction, bounded
    by the Server's ``history_transaction_size`` (events),
    ``history_transaction_bytes`` and ``history_transaction_rows`` structural
    limits. A completion past one of them is refused with ``409`` and reason
    ``history_transaction_limit_exceeded`` (or ``completion_budget_exceeded``
    from the early local-activity count) before anything is recorded. Native
    Server releases after 3.12.0 also name ``limit_kind``, the measured
    ``current_value`` and the ``configured_limit`` (.github#228).

    Replaying the task produces the same commands, so like
    :class:`WorkflowTaskCompletionTooLarge` this is not retryable: the worker
    fails the run once with a ``structural_limit`` failure instead of
    reporting a workflow-task failure, which would block replay.

    :attr:`limit_kind` is the Server's limit kind, or the refusal reason when
    the Server named none. :attr:`limit` is the configured limit and
    :attr:`size` the Server's measured value, in that limit's unit, when
    reported.
    """

    def __init__(self, status: int, body: object, *, size: int | None = None) -> None:
        ServerError.__init__(self, status, body)
        fields = body if isinstance(body, dict) else {}
        kind = fields.get("limit_kind")
        limit = fields.get("configured_limit")
        current = fields.get("current_value")
        message = fields.get("message")
        self.limit_kind = kind if isinstance(kind, str) and kind else str(self.reason() or "history_transaction_limit")
        self.limit = limit if type(limit) is int else None
        self.size = current if type(current) is int else None
        self.server_message = message if isinstance(message, str) and message else None
        self.args = (self.structural_limit_message(),)

    @staticmethod
    def matches(status: int, body: object) -> bool:
        """Whether a response is a history-transaction budget refusal."""
        return (
            status == 409
            and isinstance(body, dict)
            and body.get("reason") in HISTORY_TRANSACTION_REFUSALS
            and body.get("recorded") is not True
        )

    def structural_limit_message(self) -> str:
        unit = _HISTORY_TRANSACTION_UNITS.get(self.limit_kind, "units")
        size = f"{self.size} {unit}" if self.size is not None else "more than the limit allows"
        limit = f"the server limit of {self.limit} {unit}" if self.limit is not None else "the server limit"
        return (
            f"Structural limit exceeded: {self.limit_kind}: the workflow task completion would write {size} "
            f"in one history transaction, over {limit}. Split the fan-out into smaller batches, move work into "
            "child workflows, or continue-as-new; offload large payloads with external payload storage."
        )


class NexusOperationFailed(DurableWorkflowError):
    """A Nexus service operation completed with a typed service failure."""

    def __init__(
        self,
        message: str,
        *,
        service_call_id: str | None = None,
        endpoint_name: str | None = None,
        service_name: str | None = None,
        operation_name: str | None = None,
        status: str | None = None,
        outcome: str | None = None,
        reason: str | None = None,
        service_error_type: str | None = None,
        caller_observed_error_type: str | None = None,
        typed_error_message: str | None = None,
        body: object | None = None,
    ) -> None:
        super().__init__(message)
        self.service_call_id = service_call_id
        self.endpoint_name = endpoint_name
        self.service_name = service_name
        self.operation_name = operation_name
        self.status = status
        self.outcome = outcome
        self.reason = reason
        self.service_error_type = service_error_type
        self.caller_observed_error_type = caller_observed_error_type
        self.typed_error_message = typed_error_message
        self.body = body


class ServiceOperationsUnavailable(DurableWorkflowError):
    """The connected Server cannot run a Nexus call from workflow code.

    Raised at the ``yield`` of
    :meth:`~durable_workflow.workflow.WorkflowContext.call_nexus_service` or
    ``start_nexus_operation`` when the Server does not list
    ``start_service_operation`` in its worker
    ``supported_workflow_task_commands``. Nothing is sent and nothing is
    recorded. Uncaught, it fails the workflow run with this type and the same
    ``service_operations_unavailable`` message the PHP SDK uses. Native Server
    releases through 3.56.0 do not run authored Nexus calls (server#1746).

    The refusal is not in history. If workflow code catches it and continues,
    that run replays differently once the Server runs the command.
    """

    reason = "service_operations_unavailable"
    non_retryable = True

    def __init__(
        self,
        message: str = (
            "service_operations_unavailable: the connected runtime did not advertise "
            "start_service_operation support."
        ),
        *,
        endpoint_name: str | None = None,
        service_name: str | None = None,
        operation_name: str | None = None,
    ) -> None:
        super().__init__(message)
        self.endpoint_name = endpoint_name
        self.service_name = service_name
        self.operation_name = operation_name


class UnsupportedSdkBehaviorFlag(DurableWorkflowError):
    """A recorded SDK behaviour flag is effective, and this SDK does not know it.

    A live worker releases the claim (``unsupported_sdk_behavior_flag``) so a
    worker that knows the flag resumes the same turn. Offline replay raises it
    before any workflow code runs. ``turn_sequence`` is the logical turn the
    flag first applies to.
    """

    reason = "unsupported_sdk_behavior_flag"

    def __init__(self, flag_id: str, turn_sequence: int) -> None:
        super().__init__(
            f"{self.reason}: SDK behavior flag {flag_id!r} is effective from logical turn "
            f"{turn_sequence}, and this worker does not support it"
        )
        self.flag_id = flag_id
        self.turn_sequence = turn_sequence


class WorkflowFailed(DurableWorkflowError):
    """A workflow finished in the ``failed`` state.

    :attr:`exception_class` carries the fully qualified name of the exception
    class the workflow raised, when the server recorded one. :attr:`workflow_id`
    and :attr:`run_id` name the failed run. On Python 3.11 and later, a
    traceback also shows them, with the last activity that failed.
    """

    def __init__(
        self,
        message: str,
        exception_class: str | None = None,
        *,
        workflow_id: str | None = None,
        run_id: str | None = None,
    ) -> None:
        super().__init__(message)
        self.exception_class = exception_class
        self.workflow_id = workflow_id
        self.run_id = run_id


class WorkflowNotFound(DurableWorkflowError):
    """The addressed workflow instance does not exist on the server."""

    def __init__(self, workflow_id: str) -> None:
        super().__init__(f"workflow not found: {workflow_id}")
        self.workflow_id = workflow_id


class WorkflowAlreadyStarted(DurableWorkflowError):
    """A start request collided with an existing instance id.

    The PHP Server raises this for an existing ``workflow_id`` when the
    duplicate policy is ``fail`` (the default), or when ``use-existing``
    addresses a closed instance. ``use-existing`` returns a handle only
    while the original run is pending, running or waiting.
    """

    def __init__(self, workflow_id: str) -> None:
        super().__init__(
            f"workflow already started: {workflow_id}. A run with this workflow ID exists: use another ID, "
            'or duplicate_policy="use-existing" to join an open run'
        )
        self.workflow_id = workflow_id


class ActivityAlreadyStarted(DurableWorkflowError):
    """A standalone activity ID already has an active execution."""

    def __init__(self, activity_id: str, workflow_run_id: str | None = None) -> None:
        super().__init__(f"activity already started: {activity_id}")
        self.activity_id = activity_id
        self.workflow_run_id = workflow_run_id


class NamespaceNotFound(DurableWorkflowError):
    """The namespace configured on the :class:`~durable_workflow.Client` is unknown to the server."""

    def __init__(self, namespace: str) -> None:
        super().__init__(f"namespace not found: {namespace}")
        self.namespace = namespace


class InvalidArgument(DurableWorkflowError):
    """The server rejected the request as malformed (HTTP 422).

    :attr:`errors` holds the structured validation errors from the response
    body when the server returned them.
    """

    def __init__(self, message: str, errors: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.errors = errors


class Unauthorized(DurableWorkflowError):
    """The request was rejected for missing or invalid authentication (HTTP 401)."""

    def __init__(self, message: str = "unauthorized") -> None:
        super().__init__(message)


def without_frames(error: BaseException) -> BaseException:
    """``error`` and its causes without their tracebacks, so Python prints one line for each.

    For errors whose text already says what is wrong. The frames would all be
    inside the HTTP client.
    """
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        current.__traceback__ = None
        current = current.__cause__ or current.__context__
    return error


def connection_problem(error: BaseException, base_url: object) -> str | None:
    """What to do about a Server that can't be reached or refuses the token.

    ``None`` for any other error. User information in ``base_url`` stays out.
    """
    server = "the Server"
    if isinstance(base_url, str):
        parsed = urlsplit(base_url)
        server = f"the Server at {parsed.scheme}://{parsed.netloc.rpartition('@')[2]}{parsed.path}"
    if isinstance(error, Unauthorized) or isinstance(error, ServerError) and error.status == 401:
        return f"{server} refused the token: it is missing or wrong"
    if isinstance(error, httpx.TimeoutException):
        return f"{server} didn't answer in time ({type(error).__name__})"
    if isinstance(error, httpx.TransportError):
        return f"can't reach {server} ({str(error) or type(error).__name__}); is it running there?"
    return None


class WorkerTokenRefused(DurableWorkflowError):
    """The Server refused one kind of a running worker's requests for too long.

    ``route`` is the kind of request, ``status`` the last answer (401 or 403)
    and ``seconds`` how long the refusals have lasted. The worker stops with
    this error once they last longer than its ``refused_token_timeout``.
    """

    def __init__(self, route: str, status: int, seconds: float) -> None:
        reason = "authentication failed" if status == 401 else "authorization failed"
        super().__init__(
            f"the Server has refused this worker's requests to {route} with HTTP {status} ({reason}) "
            f"for {seconds:.0f} s; check the worker's token and its permissions"
        )
        self.route = route
        self.status = status
        self.seconds = seconds


class ScheduleNotFound(DurableWorkflowError):
    """The addressed schedule does not exist on the server."""

    def __init__(self, schedule_id: str) -> None:
        super().__init__(f"schedule not found: {schedule_id}")
        self.schedule_id = schedule_id


class ScheduleAlreadyExists(DurableWorkflowError):
    """A create-schedule request collided with an existing schedule id."""

    def __init__(self, schedule_id: str) -> None:
        super().__init__(f"schedule already exists: {schedule_id}")
        self.schedule_id = schedule_id


class InvalidVersionUsageResponse(DurableWorkflowError):
    """A workflow version-usage answer doesn't hold together or doesn't match the query.

    Raised by :meth:`durable_workflow.Client.workflow_version_usage` when the
    Server's v1 answer is for another namespace or query, its counts don't add
    up, its runs are out of order or outside the filter, or its continuation
    doesn't advance. The page is discarded rather than trusted.
    """


class TimeoutCleanupNotSupported(ServerError):
    """No live worker on the task queue advertises timeout cleanup; nothing was started.

    Native Server refuses a start, a signal-with-start or a child start that
    sets ``timeout_cleanup_seconds`` with HTTP 422
    ``timeout_cleanup_not_supported`` until a worker that delivers cooperative
    cancellation polls the queue (Python workers with cooperative cancellation enabled do from 2.24.0). The refusal
    is atomic, so the same call can be sent again once such a worker runs.
    :attr:`task_queue` names the queue, from the Server's answer or else the
    one the caller asked for; :attr:`status` and :attr:`body` keep the
    response.
    """

    reason_code = "timeout_cleanup_not_supported"

    def __init__(self, status: int, body: object, *, task_queue: str | None = None) -> None:
        super().__init__(status, body)
        answered = body.get("task_queue") if isinstance(body, dict) else None
        message = body.get("message") if isinstance(body, dict) else None
        self.task_queue: str | None = answered if isinstance(answered, str) and answered else task_queue
        self.message: str = (
            message if isinstance(message, str) and message
            else f"no live worker on task queue {self.task_queue!r} advertises timeout cleanup"
        )

    def __str__(self) -> str:
        return (
            f"timeout_cleanup_not_supported: no live worker on task queue {self.task_queue!r} "
            "advertises timeout cleanup; nothing was started"
        )


class ScheduleListError(ServerError):
    """A schedule visibility filter or continuation cursor was refused.

    The complete parsed response remains available on :attr:`body`. Convenience
    attributes expose the rejected field, structured field errors, and the
    server's last safe keyset cursor without discarding status or reason.
    """

    def __init__(self, status: int, body: object) -> None:
        super().__init__(status, body)
        self.field = body.get("field") if isinstance(body, dict) else None
        errors = None
        last_safe_cursor = None
        if isinstance(body, dict):
            errors = body.get("validation_errors") or body.get("errors")
            last_safe_cursor = body.get("last_safe_cursor")
        self.errors = errors if isinstance(errors, dict) else None
        self.last_safe_cursor = last_safe_cursor if isinstance(last_safe_cursor, dict) else None


class QueryFailed(DurableWorkflowError):
    """A workflow query was rejected or the workflow raised while handling it."""

    def __init__(
        self,
        message: str,
        *,
        reason: str | None = None,
        status: int | None = None,
        body: object | None = None,
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.status = status
        self.body = body

    @property
    def validation_errors(self) -> dict[str, Any] | None:
        """Return structured query argument validation errors, if the server provided them."""
        if isinstance(self.body, dict):
            errors = self.body.get("validation_errors") or self.body.get("errors")
            if isinstance(errors, dict):
                return errors
        return None


REQUEST_ID_CONFLICT = "request_id_conflict"
"""Reason reported when a command key is reused with a different intent."""

REQUEST_ID_AMBIGUOUS = "request_id_ambiguous"
"""Reason reported when a command key matches an ambiguous legacy retained identity.

Nothing was written and no retained receipt was selected. Inspect the original
command before sending the input again under a new key.
"""

_REQUEST_ID_CONFLICT_FIELDS = (
    "request_id",
    "retained_command_id",
    "retained_command_type",
    "retained_outcome",
    "conflict",
)


def _body_string(body: object, name: str) -> str | None:
    if isinstance(body, dict):
        value = body.get(name)
        if isinstance(value, str) and value:
            return value
    return None


_REQUEST_ID_AMBIGUOUS_FIELDS = ("request_id", "outcome", "retained", "intent_verified", "retryable")


def _request_id_conflict_details(body: object) -> dict[str, Any]:
    """Return the retained-command fields of a command-key refusal body.

    ``request_id_conflict`` carries the retained command; ``request_id_ambiguous``
    carries only its refusal markers because no retained receipt was selected.
    """
    if not isinstance(body, dict):
        return {}
    if body.get("reason") == REQUEST_ID_CONFLICT:
        return {name: body[name] for name in _REQUEST_ID_CONFLICT_FIELDS if name in body}
    if body.get("reason") == REQUEST_ID_AMBIGUOUS:
        return {name: body[name] for name in _REQUEST_ID_AMBIGUOUS_FIELDS if name in body}
    return {}


class InvalidSignalName(DurableWorkflowError, ValueError):
    """A signal name the Server would refuse, raised before anything is sent.

    Signal names must be non-blank, at most 191 characters and 255 UTF-8
    bytes, and free of control characters (code points below U+0020 and
    U+007F). :attr:`reason` is ``"blank"``, ``"control_character"``,
    ``"too_many_characters"`` or ``"too_many_bytes"``. It is a
    :class:`ValueError`, so existing ``except ValueError`` handlers catch it.
    """

    def __init__(self, signal_name: object, reason: str, message: str) -> None:
        super().__init__(f"invalid signal name ({reason}): {message}")
        self.signal_name = signal_name
        self.reason = reason


def validate_signal_name(signal_name: object) -> str:
    """Return ``signal_name`` if the Server accepts it, else raise :class:`InvalidSignalName`."""
    if not isinstance(signal_name, str) or not signal_name.strip():
        raise InvalidSignalName(signal_name, "blank", "a signal name must be a non-blank string")
    if any(ord(character) < 0x20 or ord(character) == 0x7F for character in signal_name):
        raise InvalidSignalName(signal_name, "control_character", "a signal name must not contain control characters")
    if len(signal_name) > 191:
        raise InvalidSignalName(signal_name, "too_many_characters", "a signal name must be at most 191 characters")
    if len(signal_name.encode("utf-8")) > 255:
        raise InvalidSignalName(signal_name, "too_many_bytes", "a signal name must be at most 255 UTF-8 bytes")
    return signal_name


class SignalFailed(DurableWorkflowError):
    """A workflow signal was rejected before it could be delivered.

    :attr:`request_id` is the caller command key the client sent with the
    signal (caller-supplied or SDK-generated), so the application can retry
    the same logical signal with the same key. :attr:`reason` is the Server's
    machine-readable refusal reason; ``request_id_conflict`` means the key was
    already retained for a signal with a different intent, and
    :attr:`details` then carries ``retained_command_id``,
    ``retained_command_type``, ``retained_outcome`` and the mismatched
    ``conflict`` parts. ``request_id_ambiguous`` means the key matches an
    ambiguous legacy retained identity; nothing was written, no receipt was
    selected, and :attr:`details` carries ``retained`` and
    ``intent_verified`` (``False``).
    """

    def __init__(
        self,
        message: str,
        *,
        reason: str | None = None,
        status: int | None = None,
        body: object | None = None,
        request_id: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.status = status
        self.body = body
        self.request_id = request_id if request_id is not None else _body_string(body, "request_id")
        self.details: dict[str, Any] = dict(details) if details is not None else _request_id_conflict_details(body)

    @property
    def validation_errors(self) -> dict[str, Any] | None:
        """Return structured signal argument validation errors, if the server provided them."""
        if isinstance(self.body, dict):
            errors = self.body.get("validation_errors") or self.body.get("errors")
            if isinstance(errors, dict):
                return errors
        return None


class SignalWithStartFailed(SignalFailed):
    """A signal-with-start intake was refused; nothing was started or signalled.

    Raised by :meth:`Client.signal_with_start` for every refusal the Server
    reports for the atomic intake (native Server
    ``capabilities.signal_with_start``). The refusal is atomic: no run was
    started, no signal was recorded and no command key was reserved, so the
    same call can be sent again once the cause is resolved. :attr:`reason`
    names the cause, for example ``run_not_active`` (the current run is closed
    and ``closed_run_policy`` was ``"reject"``), ``instance_already_started``
    (an open run under ``duplicate_policy="fail"``), ``workflow_type_conflict``,
    ``task_queue_conflict``, ``workflow_id_reserved_in_namespace``,
    ``unknown_signal``, ``invalid_signal_arguments`` or ``request_id_conflict``.
    It is a :class:`SignalFailed`, so existing signal handlers also catch it.
    """


class WorkflowPayloadDecodeError(DurableWorkflowError):
    """A committed workflow history payload could not be decoded during replay."""

    def __init__(
        self,
        message: str,
        *,
        workflow_id: str | None = None,
        run_id: str | None = None,
        event_id: str | None = None,
        receiver_kind: str | None = None,
        receiver_name: str | None = None,
        codec: str | None = None,
        payload_head: str | None = None,
        exception_type: str | None = None,
    ) -> None:
        super().__init__(message)
        self.workflow_id = workflow_id
        self.run_id = run_id
        self.event_id = event_id
        self.receiver_kind = receiver_kind
        self.receiver_name = receiver_name
        self.codec = codec
        self.payload_head = payload_head
        self.exception_type = exception_type


class WorkflowEntryArgumentsMismatchError(DurableWorkflowError):
    """Recorded input cannot bind to the deployed entry method before it runs."""

    reason = "workflow_entry_arguments_mismatch"

    def __init__(self, workflow_type: str, binding_reason: str) -> None:
        self.workflow_type = workflow_type
        self.entry_method = "run"
        self.binding_reason = binding_reason
        super().__init__(
            f"{self.reason}: {workflow_type}.run cannot bind the recorded arguments "
            f"({binding_reason}). Restore compatible code and repair the workflow task."
        )


class WorkflowSourceLocation(TypedDict):
    """Authored suspension site using the source filename without its directory."""

    function: str
    file: str
    line: int


class NonDeterministicReplayError(DurableWorkflowError):
    """Current workflow code yielded a command shape that does not match history."""

    def __init__(
        self,
        workflow_sequence: int,
        expected_shape: str,
        recorded_event_types: list[str],
        *,
        detail: str | None = None,
        reason: str | None = None,
        history_sequence: int | None = None,
        recorded_signal_application: bool = False,
    ) -> None:
        position = (
            f"workflow sequence {workflow_sequence}" if workflow_sequence > 0 or history_sequence is None
            else f"history sequence {history_sequence}"
        )
        message = (
            f"workflow history at {position} recorded "
            f"{recorded_event_types!r}, but the current workflow yielded {expected_shape}."
        )
        if detail:
            message = f"{message} {detail}"
        message = (
            f"{message} Keep yielded workflow steps stable across deployments, put a change behind "
            "`yield ctx.patched(...)`, or run this workflow on a compatible build."
        )
        super().__init__(message)
        self.workflow_sequence = workflow_sequence
        self.expected_shape = expected_shape
        self.recorded_event_types = list(recorded_event_types)
        #: The workflow-task failure reason, when the mismatch has a typed one
        #: (for example ``recorded_command_detail_mismatch``). It blocks replay.
        self.reason = reason
        #: The history sequence of the event the mismatch concerns, when it has
        #: one (for example the ``SignalReceived`` of a recorded signal application).
        self.history_sequence = history_sequence
        #: Whether a signal handler raised while replaying a signal that history
        #: records as applied. The handler's exception is the ``__cause__``.
        self.recorded_signal_application = recorded_signal_application
        self.workflow_source: WorkflowSourceLocation | None = None

    def __str__(self) -> str:
        message = super().__str__()
        source = self.workflow_source
        if source is None:
            return message
        return f"{message} Authored at {source['function']} ({source['file']}:{source['line']})."


class ChangedArgumentsError(NonDeterministicReplayError):
    """The workflow now gives a recorded step other arguments than history has.

    A replay test raises this for an activity, a local activity or a signal to
    another workflow. The message shows the recorded and the current values.
    Accept an intended change with ``Replayer(..., accept_changed_arguments=[...])``.
    """

    def __init__(
        self, workflow_sequence: int, step: str, recorded_event_types: list[str], *, text: str,
        reason: str | None = None,
    ) -> None:
        super().__init__(workflow_sequence, step, recorded_event_types, reason=reason)
        self.args = (text,)


class UpdateFailed(InvalidArgument):
    """An accepted workflow update failed, or its command key was refused.

    ``body`` preserves the Server response, including its durable failure
    identity. This inherits from :class:`InvalidArgument` to preserve catches
    written for earlier SDK versions that mapped all HTTP 422 responses there.

    :attr:`request_id` is the caller command key the client sent with the
    update (caller-supplied or SDK-generated). :attr:`reason` is the Server's
    machine-readable reason when it returned one; ``request_id_conflict``
    means the key was already retained for an update with a different intent,
    and :attr:`details` then carries ``retained_command_id``,
    ``retained_command_type``, ``retained_outcome`` and the mismatched
    ``conflict`` parts. ``request_id_ambiguous`` means the key matches an
    ambiguous legacy retained identity; nothing was written and no receipt
    was selected.
    """

    def __init__(
        self,
        message: str,
        *,
        status: int,
        body: dict[str, Any],
        reason: str | None = None,
        request_id: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.body = body
        self.reason = reason if reason is not None else self._identity(body, "reason")
        self.request_id = request_id if request_id is not None else self._identity(body, "request_id")
        self.details: dict[str, Any] = dict(details) if details is not None else _request_id_conflict_details(body)
        self.workflow_id = self._identity(body, "workflow_id")
        self.run_id = self._identity(body, "run_id")
        self.update_id = self._identity(body, "update_id")
        self.failure_id = self._identity(body, "failure_id")

    @staticmethod
    def _identity(body: dict[str, Any], name: str) -> str | None:
        value = body.get(name)
        return value if isinstance(value, str) and value.strip() else None


class UpdateNotFound(UpdateFailed):
    """No retained update has this id for this workflow (HTTP 404 ``update_not_found``).

    Raised by :meth:`~durable_workflow.Client.update_outcome` and
    :meth:`~durable_workflow.Client.update_outcome_receipt`. This includes an
    update pruned with its run, so it does not prove the update was never
    admitted. It subclasses :class:`UpdateFailed`, so callers that treat every
    unreadable outcome alike can catch that.
    """


class UpdateStillPending(DurableWorkflowError):
    """An accepted update that has not completed, so it has no result yet.

    Raised by :meth:`~durable_workflow.Client.update_outcome` when the Server
    answers with an accepted, still-open update: either a plain read, or a
    completion wait that ran out (:attr:`wait_timed_out`). This is never a
    ``None`` result. Call ``update_outcome()`` again with :attr:`update_id` to
    keep waiting; reading never admits another update.
    """

    def __init__(
        self,
        *,
        workflow_id: str,
        update_id: str,
        run_id: str | None = None,
        update_name: str | None = None,
        request_id: str | None = None,
        update_status: str | None = None,
        wait_timed_out: bool = False,
        body: dict[str, Any] | None = None,
    ) -> None:
        label = f"{update_name} ({update_id})" if update_name else update_id
        super().__init__(
            f"Update {label} on workflow {workflow_id} is still {update_status or 'pending'}; it has no "
            f"result yet. Call update_outcome() again with update id {update_id!r} to keep waiting. "
            "Reading never admits another update."
        )
        self.workflow_id = workflow_id
        self.update_id = update_id
        self.run_id = run_id
        self.update_name = update_name
        self.request_id = request_id
        self.update_status = update_status
        self.wait_timed_out = wait_timed_out
        self.body = body


class UnrecognizedUpdateOutcome(DurableWorkflowError):
    """An update outcome read answered with a receipt the SDK cannot trust.

    Raised by :meth:`~durable_workflow.Client.update_outcome` and
    :meth:`~durable_workflow.Client.update_outcome_receipt` when a successful
    answer does not name the requested update, carries no string
    ``update_status``, echoes another workflow, or (for ``update_outcome``)
    is neither completed, pending, failed nor rejected. No value is returned
    from such an answer. :attr:`body` preserves it for diagnosis.
    """

    def __init__(self, message: str, *, workflow_id: str, update_id: str, body: object | None = None) -> None:
        super().__init__(message)
        self.workflow_id = workflow_id
        self.update_id = update_id
        self.body = body


class UpdateRejected(DurableWorkflowError):
    """A workflow update was rejected by the workflow's validator."""

    def __init__(
        self,
        message: str,
        *,
        exception_type: str | None = None,
        validation_errors: dict[str, Any] | None = None,
        body: object | None = None,
    ) -> None:
        super().__init__(message)
        self.exception_type = exception_type
        self.validation_errors = validation_errors
        self.body = body


class UpdateValidationFailed(DurableWorkflowError):
    """A worker could not safely evaluate an update validator."""

    def __init__(
        self,
        message: str,
        *,
        reason: str | None = None,
        status: int | None = None,
        retryable: bool = False,
        body: object | None = None,
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.status = status
        self.retryable = retryable
        self.body = body


class ChildWorkflowFailed(DurableWorkflowError):
    """A child workflow finished in the ``failed`` state.

    Raised inside the parent workflow when it awaits the child's result.
    :attr:`exception_class` mirrors the child's recorded exception class.
    """

    def __init__(
        self,
        message: str,
        exception_class: str | None = None,
        *,
        failure_kind: str | None = None,
        child_workflow_run_id: str | None = None,
        child_workflow_type: str | None = None,
    ) -> None:
        super().__init__(message)
        self.exception_class = exception_class
        self.failure_kind = failure_kind
        self.failure_category = failure_kind
        self.child_workflow_run_id = child_workflow_run_id
        self.child_workflow_type = child_workflow_type


class ChildWorkflowCancelled(ChildWorkflowFailed):
    """A child workflow finished in the ``cancelled`` state.

    Raised inside the parent workflow when it awaits a child that was
    cancelled directly or by parent-close policy. It is a child outcome, so it
    remains catchable as :class:`ChildWorkflowFailed`.
    """

    def __init__(
        self,
        message: str = "child workflow was cancelled",
        exception_class: str | None = None,
        *,
        child_workflow_run_id: str | None = None,
        child_workflow_type: str | None = None,
    ) -> None:
        super().__init__(
            message,
            exception_class,
            failure_kind="cancelled",
            child_workflow_run_id=child_workflow_run_id,
            child_workflow_type=child_workflow_type,
        )


class ChildWorkflowTerminated(ChildWorkflowFailed):
    """A child workflow finished in the ``terminated`` state."""

    def __init__(
        self,
        message: str = "child workflow was terminated",
        exception_class: str | None = None,
        *,
        child_workflow_run_id: str | None = None,
        child_workflow_type: str | None = None,
    ) -> None:
        super().__init__(
            message,
            exception_class,
            failure_kind="terminated",
            child_workflow_run_id=child_workflow_run_id,
            child_workflow_type=child_workflow_type,
        )


@dataclass(frozen=True)
class ActivityFailureCause:
    """One portable, application-authored cause of a remote activity failure."""

    failure_type: str
    message: str


class FailureCause(DurableWorkflowError):
    """A portable, application-authored cause of an activity failure.

    Chain it below an :class:`ActivityFailure` with ``raise ... from`` (or
    ``cause=``) to report an ordered cause list with a remote activity
    failure. A receiving workflow in any SDK reads it from
    :attr:`ActivityFailed.causes`, immediate cause first. Only the
    ``failure_type`` and ``message`` are sent; the class, traceback and source
    location stay local. A cause is descriptive: it never changes the reported
    type, ``non_retryable`` flag, details or retry decision, and it is not a
    classified failure.

    The worker sends causes only when the Server advertises the v1
    ``activity_failure_cause_chain`` capability. The list is the explicit
    ``__cause__`` chain below the reported failure and ends at the first link
    that is not a ``FailureCause``. See the SDK reference for the bounds.
    """

    def __init__(self, failure_type: str, message: str, *, cause: BaseException | None = None) -> None:
        if not isinstance(failure_type, str) or not isinstance(message, str):
            raise TypeError("failure cause type and message must be strings")
        super().__init__(message)
        self.failure_type = failure_type
        self.message = message
        if cause is not None:
            self.__cause__ = cause


class ActivityFailed(DurableWorkflowError):
    """An activity finished in the ``failed`` state.

    Raised inside workflow code when it awaits an activity that exhausted its
    retry policy or reported a non-retryable failure. The attributes mirror
    the stable failure fields recorded in workflow history so saga workflows
    can branch or compensate without parsing raw history events.
    ``causes`` contains portable causes in immediate-first order and is empty
    for failures recorded without a cause chain.
    """

    def __init__(
        self,
        message: str,
        *,
        activity_type: str | None = None,
        step_sequence: int | None = None,
        activity_execution_id: str | None = None,
        activity_attempt_id: str | None = None,
        failure_id: str | None = None,
        failure_category: str | None = None,
        exception_type: str | None = None,
        exception_class: str | None = None,
        non_retryable: bool = False,
        code: Any | None = None,
        exception_payload: dict[str, Any] | None = None,
        activity: dict[str, Any] | None = None,
        failure_reason: str | None = None,
        causes: tuple[ActivityFailureCause, ...] = (),
    ) -> None:
        super().__init__(message)
        self.failure_reason = failure_reason
        self.activity_type = activity_type
        self.step_sequence = step_sequence
        self.activity_execution_id = activity_execution_id
        self.activity_attempt_id = activity_attempt_id
        self.failure_id = failure_id
        self.failure_category = failure_category
        self.exception_type = exception_type
        self.exception_class = exception_class
        self.non_retryable = non_retryable
        self.code = code
        self.exception_payload = exception_payload
        self.activity = activity
        self.causes = causes
        #: The class the event itself names, without the fallback to its exception.
        self._event_exception_class = exception_class
        #: False when the event is not an ``ActivityFailed``, such as a timeout.
        self._from_failed_event = True

    def lease_loss_reason(self) -> str | None:
        """Why this attempt failed because its worker lost the claim, if it did.

        ``"worker_lost"`` when a worker released a claim it could not maintain
        (failure type ``worker_lost``). For a lease the Server settled, the
        ``failure_reason`` the Server recorded: ``"lease_expired"`` or
        ``"worker_deregistered"``. An older history without that reason names
        only an exception class, and the result is ``"lease_expired"``.
        ``None`` for any other failure.
        """
        if self.exception_type == WORKER_LOST_FAILURE_TYPE:
            return WORKER_LOST_FAILURE_TYPE
        if not self._from_failed_event:
            return None
        if self.failure_reason is not None:
            # Only the Server writes this field. An activity can choose any
            # exception type, so the type alone proves nothing.
            return self.failure_reason if self.failure_reason in _LEASE_LOSS_REASONS else None
        if self._event_exception_class == ACTIVITY_LEASE_EXPIRED_EXCEPTION_CLASS:
            return "lease_expired"
        return None


class WorkflowTerminated(DurableWorkflowError):
    """A workflow was terminated by operator action.

    Like terminal cancellation, termination does not resume workflow cleanup.
    It records a distinct terminal outcome.
    """

    def __init__(self, message: str = "workflow was terminated") -> None:
        super().__init__(message)


class WorkflowTimedOut(DurableWorkflowError):
    """A persisted workflow execution or run deadline expired.

    Unlike a caller's :class:`TimeoutError` while polling, this is a terminal
    workflow outcome recorded by the runtime.
    """

    def __init__(self, message: str = "workflow execution timed out") -> None:
        super().__init__(message)


class SagaCompensationFailed(DurableWorkflowError):
    """A saga compensation failed after an earlier workflow failure.

    Both failures remain available as typed attributes so applications and
    failure serializers do not have to recover the initiating cause from
    formatted text.
    """

    def __init__(
        self,
        initiating_failure: BaseException,
        compensation_failure: BaseException,
        *,
        compensation_activity_type: str,
        compensation_registration_order: int,
    ) -> None:
        super().__init__(
            f"saga compensation {compensation_activity_type!r} failed after "
            f"{type(initiating_failure).__name__}: {initiating_failure}"
        )
        self.initiating_failure = initiating_failure
        self.compensation_failure = compensation_failure
        self.compensation_activity_type = compensation_activity_type
        self.compensation_registration_order = compensation_registration_order


class WorkflowCancelled(BaseException):
    """A workflow was cancelled and finished in the ``cancelled`` state.

    Inherits from :class:`BaseException` — not :class:`Exception` — so that a
    generic ``except Exception:`` block cannot accidentally swallow the
    cancellation outcome. Callers that want to treat a cancelled workflow
    differently from a failed one (e.g. to skip alerting) must catch this
    class by name.
    """

    def __init__(
        self, message: str = "workflow was cancelled", *, request_id: str | None = None,
        context: CancellationContext | ScopedCancellationContext | None = None,
    ) -> None:
        super().__init__(message)
        self.request_id = request_id
        self.context = context


class CancellationScopeCancelled(WorkflowCancelled):
    """A cancellation scope's cancellation reached the call that was waiting in it.

    Raised inside :meth:`~durable_workflow.workflow.WorkflowContext.cancellation_scope`
    at the recorded delivery, never when the request is authored. ``context`` is
    the scope's :class:`~durable_workflow.cancellation.ScopedCancellationContext`.
    Catch it to keep the workflow running after the scope is cancelled. Like
    :class:`WorkflowCancelled` it is :class:`BaseException`-rooted.
    """

    @property
    def scope_id(self) -> str | None:
        """The cancelled scope that the interrupted call belongs to."""
        context = self.context
        return getattr(context, "scope_id", None)


class CancellationScopeNotSupported(DurableWorkflowError):
    """Workflow code used a cancellation scope in a way this worker cannot support.

    ``reason`` is the portable refusal code:

    - ``cancellation_scope_execution_not_supported``: the Server did not
      advertise ``cancellation_scopes`` version 1, or the worker did not
      register ``cooperative_cancellation``;
    - ``cancellation_scope_member_not_supported``: a signal wait, condition
      wait or local activity was started inside a scope, or the Server does not
      list the member kind;
    - ``cancellation_scope_activity_abandon_not_supported``: a scoped activity
      uses ``cancellation_policy="abandon"`` and the Server does not list
      ``abandon`` in ``activity_cancellation_policies`` (Native 3.67.0 lists
      it);
    - ``cancellation_scope_policy_not_supported``: a scoped activity or child
      uses another cancellation policy the Server does not list.

    This worker can't run the step, so the workflow task fails with this error,
    and the workflow's code doesn't get it. The Server retries the task, and a
    worker that can run the step goes on with the run.
    """

    def __init__(self, reason: str, message: str) -> None:
        super().__init__(f"{reason}: {message}")
        self.reason = reason


class WorkflowTimeoutCleanupRequested(WorkflowCancelled):
    """The run's work deadline passed and its timeout cleanup has started.

    Raised at the authored call, like a cooperative cancellation request, when a
    run that opted in to timeout cleanup reaches its work deadline. It is a
    :class:`WorkflowCancelled`, so existing ``except WorkflowCancelled:``
    handlers (saga compensation, cleanup) run unchanged. The run still ends
    timed out, whatever the cleanup returns.

    Like :class:`WorkflowCancelled` it is :class:`BaseException`-rooted, and it
    is not an :class:`asyncio.CancelledError`. ``context.cause`` is
    ``"timeout"``; test ``cause`` rather than the type when telling the two
    apart, since ``cause`` is the cross-SDK discriminator. ``context.cleanup_deadline_at``
    is the cleanup deadline. Experimental.
    """

    def __init__(
        self, message: str = "workflow work deadline passed: timeout cleanup requested", *,
        request_id: str | None = None, context: CancellationContext | ScopedCancellationContext | None = None,
    ) -> None:
        super().__init__(message, request_id=request_id, context=context)


def _cancellation_requested(
    message: str, *, request_id: str | None, context: CancellationContext | ScopedCancellationContext | None,
) -> WorkflowCancelled:
    """The exception for a delivered run request: the timeout subtype when timeout cleanup requested it."""
    if isinstance(context, CancellationContext) and context.is_timeout:
        return WorkflowTimeoutCleanupRequested(request_id=request_id, context=context)
    return WorkflowCancelled(message, request_id=request_id, context=context)


class ActivityCancelled(BaseException):
    """An in-flight activity was cancelled.

    Raised inside :meth:`durable_workflow.ActivityContext.heartbeat` when the
    server reports that the task was revoked or its run was cancelled, so the
    activity can exit on its next heartbeat. This permits local activity cleanup,
    not durable workflow compensation after the run closes.

    Inherits from :class:`BaseException` — not :class:`Exception` — so that a
    user ``except Exception:`` block inside the activity function cannot
    accidentally swallow the cancellation signal. Activities that need to run
    cleanup on cancellation should catch this class by name and re-raise:

    .. code-block:: python

        try:
            await activity.context().heartbeat()
        except ActivityCancelled:
            cleanup()
            raise
    """

    def __init__(self, message: str = "activity was cancelled") -> None:
        super().__init__(message)


class ActivityFailure(DurableWorkflowError):
    """An application failure carrying a portable activity retry type.

    ``details`` is an optional payload value reported with a remote activity
    failure. ``None`` means no details.

    When classified failures are nested through explicit cause chaining
    (``raise ... from error``), the innermost :class:`ActivityFailure` or
    :class:`NonRetryableError` supplies the reported type, message and
    details. The failure is non-retryable if any classified layer is, so a
    wrapper can stop retries but cannot re-enable them.
    """

    def __init__(
        self, failure_type: str, message: str, *, non_retryable: bool = False, details: Any = None,
    ) -> None:
        if not isinstance(failure_type, str):
            raise TypeError("activity failure type must be a string")
        if not isinstance(non_retryable, bool):
            raise TypeError("non_retryable must be a bool")
        if (
            not failure_type
            or failure_type.strip(" \t\n\r\x00\v") != failure_type
            or len(failure_type.encode("utf-8")) > 255
        ):
            raise ValueError(
                "activity failure types must be nonempty UTF-8 strings, at most 255 bytes, "
                "with no surrounding whitespace",
            )
        super().__init__(message)
        self.failure_type = failure_type
        self.non_retryable = non_retryable
        self.details = details


class NonRetryableError(DurableWorkflowError):
    """Marker an activity can raise to fail its workflow without further retries.

    The server stops retrying the activity and surfaces the failure to the
    workflow as a terminal activity error, regardless of the configured retry
    policy.
    """

    def __init__(self, message: str, *, cause: Exception | None = None) -> None:
        super().__init__(message)
        self.__cause__ = cause


class PayloadTypeMismatch(DurableWorkflowError):
    """A recorded result cannot bind to the declared ``result_type``; the workflow task faults.

    Raised by the replayer, never thrown into workflow code. Delivering a
    catchable binding error would let workflow code branch on it and record
    commands that a compatible worker could not reproduce. The worker reports
    a fenced workflow-task failure instead, with ``reason`` and the recorded
    result event's history ``sequence``, so a compatible worker can resume the
    original run. The :class:`TypedValueError` that names the field path is the
    exception's ``__cause__``.

    :attr:`codec_error` names the decode failure with a fixed code from
    :data:`PAYLOAD_CODEC_ERRORS`, such as ``value_kind_mismatch`` for a value
    that does not bind and ``external_payload_sha256_mismatch`` for an
    external object whose bytes differ from its recorded reference. The
    worker reports it as ``failure.codec_error``.
    """

    reason = "payload_type_mismatch"
    #: The reported workflow-task failure type. Fixed SDK text, never a class name.
    task_failure_type = "PayloadTypeMismatch"

    def __init__(
        self,
        workflow_sequence: int,
        history_sequence: int | None,
        error: BaseException,
        *,
        recorded: Literal["result", "update_arguments", "update_result", "signal_arguments"] = "result",
    ) -> None:
        if recorded == "signal_arguments":
            text = (
                f"the recorded arguments of a received signal (history sequence {history_sequence}) cannot be "
                f"decoded for its signal handler: {error}. Run this workflow on a build whose signal handler "
                "accepts the recorded arguments."
            )
        elif recorded == "update_arguments":
            text = (
                f"the recorded arguments of the successful update at workflow sequence {workflow_sequence} cannot "
                f"be decoded for its update handler: {error}. Run this workflow on a build whose update handler "
                "accepts the recorded arguments."
            )
        elif recorded == "update_result":
            text = (
                f"the recorded result of the successful update at workflow sequence {workflow_sequence} cannot "
                f"be decoded: {error}. Run this workflow on a worker that can decode the recorded result."
            )
        elif payload_codec_error(error) == "value_kind_mismatch":
            text = (
                f"the recorded result for workflow sequence {workflow_sequence} cannot bind to its declared "
                f"result type: {error}. Run this workflow on a build whose result_type accepts the recorded value."
            )
        else:
            text = (
                f"the recorded result for workflow sequence {workflow_sequence} cannot be decoded: {error}. "
                "Run this workflow on a worker that can decode the recorded result."
            )
        super().__init__(text)
        #: The fixed decode failure code reported as ``failure.codec_error``.
        self.codec_error = payload_codec_error(error)
        self.workflow_sequence = workflow_sequence
        self.history_sequence = history_sequence
        #: Which recorded value failed: an operation ``result``, the arguments
        #: of a committed successful update, that update's recorded result, or
        #: the arguments of a received signal.
        self.recorded = recorded

    def task_failure_message(self) -> str:
        """The workflow-task failure message: fixed SDK text and integer sequences only.

        Servers scan the failure type and message for replay-block phrases
        (``ServerError``, ``InvalidArgument``, ...). Declared type names,
        field paths and decoder text are application-controlled, so they go
        in the failure's stack trace, which is not scanned, never here.
        """
        if self.recorded == "signal_arguments":
            return (
                "The recorded arguments of a received signal cannot be decoded for the signal handler of this "
                "worker. A worker whose signal handler accepts the recorded arguments can resume the run."
            )
        if self.recorded == "update_arguments":
            return (
                f"The recorded arguments of the successful update at workflow sequence {int(self.workflow_sequence)} "
                "cannot be decoded for the update handler of this worker. A worker whose update handler accepts "
                "the recorded arguments can resume the run."
            )
        if self.recorded == "update_result":
            return (
                f"The recorded result of the successful update at workflow sequence {int(self.workflow_sequence)} "
                "cannot be decoded by this worker. A worker that can decode the recorded result can resume the run."
            )
        if self.codec_error.startswith("external_payload_"):
            return (
                f"The recorded result for workflow sequence {int(self.workflow_sequence)} references an "
                "external payload whose stored bytes do not match the recorded reference. Restore the "
                "referenced object, or run a worker that can read it, to resume the run."
            )
        if self.codec_error != "value_kind_mismatch":
            return (
                f"The recorded result for workflow sequence {int(self.workflow_sequence)} cannot be decoded "
                "by this worker. A worker that can decode the recorded value can resume the run."
            )
        return (
            f"The recorded result for workflow sequence {int(self.workflow_sequence)} cannot bind to the "
            "declared result type of this worker. A worker whose declared type accepts the recorded value "
            "can resume the run."
        )


class UpdateHandlerUnavailable(DurableWorkflowError):
    """A committed successful update has no registered handler; the workflow task faults.

    Raised by the replayer when history records ``UpdateApplied`` for an
    update name that this worker's workflow class does not register. This is
    a worker incompatibility, such as a deployment missing the handler, not
    nondeterminism. The worker reports a fenced workflow-task failure with
    ``reason`` and the history ``sequence`` of the update's ``UpdateAccepted``
    event. The failure does not block replay, so the run stays open for a
    worker that registers the handler.
    """

    reason = "update_handler_unavailable"
    #: The reported workflow-task failure type. Fixed SDK text, never a class name.
    task_failure_type = "UpdateHandlerUnavailable"

    def __init__(self, update_name: str, workflow_sequence: int, history_sequence: int | None) -> None:
        super().__init__(
            f"workflow history records a successful update {update_name!r} at workflow sequence "
            f"{workflow_sequence}, but this worker registers no handler for it. Run this workflow on a build "
            "that registers the update handler."
        )
        self.update_name = update_name
        self.workflow_sequence = workflow_sequence
        self.history_sequence = history_sequence

    def task_failure_message(self) -> str:
        """The workflow-task failure message: fixed SDK text and integer sequences only.

        The update name is application-controlled, so it goes in the failure's
        stack trace, never here.
        """
        return (
            f"The recorded successful update at workflow sequence {int(self.workflow_sequence)} has no handler "
            "registered on this worker. A worker that registers the update handler can resume the run."
        )


class SignalHandlerUnavailable(DurableWorkflowError):
    """A recorded signal application has no registered handler; the workflow task faults.

    Raised by the replayer when history records that a handler took a
    received signal (a ``SignalApplied``, or a ``ConditionWaitSatisfied`` naming
    the signal) whose name this worker's workflow class does not register.
    This is a worker incompatibility, such as a deployment missing the handler,
    not nondeterminism. The worker reports a fenced workflow-task failure with
    ``reason`` and the history ``sequence`` of the signal's ``SignalReceived``
    event. The failure does not block replay, so the run stays open for a
    worker that registers the handler.
    """

    reason = "signal_handler_unavailable"
    #: The reported workflow-task failure type. Fixed SDK text, never a class name.
    task_failure_type = "SignalHandlerUnavailable"

    def __init__(self, signal_name: str, history_sequence: int | None) -> None:
        super().__init__(
            f"workflow history records an application of signal {signal_name!r} (history sequence "
            f"{history_sequence}), but this worker registers no handler for it. Run this workflow on a build "
            "that registers the signal handler."
        )
        self.signal_name = signal_name
        self.history_sequence = history_sequence

    def task_failure_message(self) -> str:
        """The workflow-task failure message: fixed SDK text only.

        The signal name is application-controlled, so it goes in the failure's
        stack trace, never here.
        """
        return (
            "The recorded signal application has no handler registered on this worker. A worker that registers "
            "the signal handler can resume the run."
        )


class SignalHandlerFailed(DurableWorkflowError):
    """A signal handler raised on the signal's first application; the workflow task faults.

    Raised by the replayer when a signal handler raises while it applies a
    received signal that history does not yet record as applied. The worker
    reports a fenced workflow-task failure with ``reason`` and the history
    ``sequence`` of the signal's ``SignalReceived`` event. It does not fail the
    run and does not block replay, so a worker with a fixed handler can resume
    the run. Workflow code never receives it. The handler's exception is the
    ``__cause__``; its text goes only in the bounded stack trace, and under
    payload protection only its class name.

    A recorded application whose handler now raises is a replay-blocking
    :class:`NonDeterministicReplayError` with ``reason`` set to
    ``recorded_command_detail_mismatch`` instead.
    """

    reason = "signal_handler_failed"
    #: The reported workflow-task failure type. Fixed SDK text, never a class name.
    task_failure_type = "SignalHandlerFailed"

    def __init__(self, signal_name: str, history_sequence: int | None) -> None:
        super().__init__(
            f"the handler of signal {signal_name!r} (history sequence {history_sequence}) raised while applying "
            "the received signal. Run this workflow on a build whose signal handler accepts the signal."
        )
        self.signal_name = signal_name
        self.history_sequence = history_sequence

    def task_failure_message(self) -> str:
        """The workflow-task failure message: fixed SDK text only."""
        return (
            "The workflow signal handler raised while applying a received signal. A worker whose signal handler "
            "accepts the signal can resume the run."
        )


class TypedValueError(NonRetryableError, TypeError):
    """A payload value does not match the receiver's declared type.

    Raised by opt-in typed values: a ``typed=True`` activity's arguments, or an
    activity result decoded to ``result_type``. ``path`` names the field (for
    example ``order.items[2].sku``) and ``expected`` the declared type. The
    message never contains the received value. An activity whose arguments do
    not match fails without retries, because a retry cannot change the payload.
    """

    def __init__(self, path: str, expected: str, detail: str) -> None:
        self.path = path
        self.expected = expected
        self.detail = detail
        super().__init__(f"{path}: expected {expected}; {detail}")

    def __reduce__(self) -> tuple[Any, ...]:
        return (type(self), (self.path, self.expected, self.detail))


class AvroNotInstalledError(DurableWorkflowError, ImportError):
    """Raised when the core ``avro`` runtime dependency is unavailable."""


def _raise_for_status(
    status: int, body: object, *, context: str = "", request_bytes: int | None = None,
) -> None:
    if status < 400:
        return

    if WorkflowTaskCompletionTooLarge.matches(status, body):
        raise WorkflowTaskCompletionTooLarge(status, body, size=request_bytes)
    if context == "task_completion" and WorkflowTaskHistoryLimitExceeded.matches(status, body):
        raise WorkflowTaskHistoryLimitExceeded(status, body)

    reason = body.get("reason") if isinstance(body, dict) else None
    message = body.get("message", "") if isinstance(body, dict) else str(body)
    operation = _control_plane_operation(body)

    external_payload_errors: dict[str, type[ExternalPayloadError]] = {
        ExternalPayloadNotFound.reason: ExternalPayloadNotFound,
        ExternalPayloadExpired.reason: ExternalPayloadExpired,
        ExternalPayloadUnauthorized.reason: ExternalPayloadUnauthorized,
        ExternalPayloadUnavailable.reason: ExternalPayloadUnavailable,
        ExternalPayloadOversized.reason: ExternalPayloadOversized,
        ExternalPayloadUnsupported.reason: ExternalPayloadUnsupported,
        ExternalPayloadIntegrityMismatch.reason: ExternalPayloadIntegrityMismatch,
    }
    external_payload_error = external_payload_errors.get(reason) if isinstance(reason, str) else None
    if external_payload_error is not None:
        retryable = body.get("retryable") if isinstance(body, dict) else None
        reference_id = body.get("reference_id") if isinstance(body, dict) else None
        external_payload_message = (
            message
            if isinstance(message, str) and message
            else reason
            if isinstance(reason, str)
            else "external payload request failed"
        )
        raise external_payload_error(
            external_payload_message,
            status=status,
            retryable=retryable if isinstance(retryable, bool) else None,
            reference_id=reference_id if isinstance(reference_id, str) else None,
            body=body,
        )

    if status in (401, 403) and context == "external_payload":
        raise ExternalPayloadUnauthorized(
            message or "runtime external payload transport authorization failed",
            status=status,
            body=body,
        )

    if status == 401:
        raise Unauthorized(message or "unauthorized")

    if context == "schedule.list" and status in (400, 403, 409, 422):
        raise ScheduleListError(status, body)

    def query_failed(default: str) -> QueryFailed:
        return QueryFailed(
            message or default,
            reason=reason if isinstance(reason, str) else None,
            status=status,
            body=body,
        )

    def signal_failed(default: str) -> SignalFailed:
        return SignalFailed(
            message or default,
            reason=reason if isinstance(reason, str) else None,
            status=status,
            body=body,
        )

    def update_validation_failed(default: str) -> UpdateValidationFailed:
        retryable = body.get("retryable") is True if isinstance(body, dict) else False
        return UpdateValidationFailed(
            message or default,
            reason=reason if isinstance(reason, str) else None,
            status=status,
            retryable=retryable,
            body=body,
        )

    update_validation_failure_reasons = {
        "update_validator_contract_missing",
        "update_validation_request_id_required",
        "update_validation_idempotency_conflict",
        "update_validation_capability_unsupported",
        "update_validator_worker_unavailable",
        "update_validator_worker_incompatible",
        "update_validator_worker_lost",
        "update_validation_task_not_claimed",
        "update_validation_execution_timeout",
        "update_validation_worker_failed",
        "stale_update_validation_completion",
    }

    if status == 422 and reason == TimeoutCleanupNotSupported.reason_code:
        # Checked before signal-with-start's refusals, so every start path
        # that asked for an allowance raises the same type (sdk-python#599).
        raise TimeoutCleanupNotSupported(status, body)

    if (
        operation == "signal_with_start"
        and status in (404, 409, 422)
        and isinstance(reason, str)
        and reason not in ("", "validation_failed")
    ):
        # Every intake refusal is atomic; malformed requests stay InvalidArgument.
        raise SignalWithStartFailed(
            message or f"signal-with-start rejected: {reason}",
            reason=reason,
            status=status,
            body=body,
        )

    if status == 404:
        if reason == "unknown_signal":
            raise signal_failed("signal not found")
        if reason in ("query_not_found", "rejected_unknown_query"):
            raise query_failed("query not found")
        if reason == "schedule_not_found":
            raise ScheduleNotFound(context)
        if reason in ("instance_not_found", "workflow_not_found") or "workflow" in context.lower():
            raise WorkflowNotFound(context)
        if reason == "namespace_not_found":
            raise NamespaceNotFound(message)
        raise ServerError(status, body)

    if status == 409:
        if reason == ACTIVITY_FAILURE_CAUSES_READER_UNAVAILABLE:
            raise ActivityFailureCausesRefused(status, body)
        if reason == ACTIVITY_FAILURE_CAUSES_READER_REQUIRED:
            raise ActivityFailureCauseReaderRequired(status, body)
        if reason == HISTORY_EXPORT_PORTABLE_ENVELOPE_REQUIRED:
            raise PortableHistoryExportRequired(status, body)
        if reason == "schedule_already_exists":
            raise ScheduleAlreadyExists(context)
        if reason == "activity_already_started":
            raise ActivityAlreadyStarted(
                _body_string(body, "activity_id") or context,
                _body_string(body, "workflow_run_id"),
            )
        if reason in ("duplicate_not_allowed", "instance_already_started"):
            raise WorkflowAlreadyStarted(context)
        if reason == "run_not_active":
            if operation == "signal":
                raise signal_failed("signal rejected")
            if operation == "query":
                raise query_failed("query rejected")
        if reason in (
            "query_rejected",
            "query_worker_unavailable",
            "query_worker_incompatible",
            "query_workflow_state_unavailable",
        ):
            raise query_failed("query rejected")
        if reason in ("update_rejected", "update_validator_rejected"):
            raise UpdateRejected(message or "update rejected", body=body)
        if reason in update_validation_failure_reasons:
            raise update_validation_failed("update validation failed")
        if reason in (REQUEST_ID_CONFLICT, REQUEST_ID_AMBIGUOUS):
            # The retained command type names the key scope; the Server also
            # labels the control-plane operation. Either selects the typed failure.
            command_type = _body_string(body, "retained_command_type") or operation
            refusal = (
                "already retained with a different intent"
                if reason == REQUEST_ID_CONFLICT
                else "matches an ambiguous retained command identity"
            )
            if command_type == "signal":
                raise signal_failed(f"signal request id {refusal}")
            if command_type == "update" and isinstance(body, dict):
                raise UpdateFailed(
                    message or f"update request id {refusal}",
                    status=status,
                    body=body,
                )
        raise ServerError(status, body)

    if status == 504:
        if reason in (
            "query_worker_timeout",
            "query_worker_execution_timeout",
            "query_task_not_claimed",
        ):
            raise query_failed("query worker timed out")
        if reason in update_validation_failure_reasons:
            raise update_validation_failed("update validation timed out")
        raise ServerError(status, body)

    if status == 422:
        if reason == ACTIVITY_FAILURE_CAUSES_INVALID:
            raise ActivityFailureCausesRefused(status, body)
        if reason == "update_validator_rejected":
            errors = body.get("validation_errors") if isinstance(body, dict) else None
            raise UpdateRejected(
                message or "update rejected",
                validation_errors=errors if isinstance(errors, dict) else None,
                body=body,
            )
        if reason in update_validation_failure_reasons:
            raise update_validation_failed("update validation failed")
        if reason == "invalid_signal_arguments":
            raise signal_failed("signal argument validation failed")
        if reason == "invalid_query_arguments":
            raise query_failed("query argument validation failed")
        if isinstance(body, dict) and body.get("update_status") == "failed":
            failure_message = body.get("failure_message")
            if not isinstance(failure_message, str) or not failure_message.strip():
                failure_message = message
            if not isinstance(failure_message, str) or not failure_message.strip():
                failure_message = "workflow update failed"
            raise UpdateFailed(failure_message, status=status, body=body)
        errors = None
        if isinstance(body, dict):
            errors = body.get("errors") or body.get("validation_errors")
        raise InvalidArgument(message, errors)

    raise ServerError(status, body)


def _raise_for_update_outcome_read(status: int, body: object, *, context: str = "") -> None:
    """Map a refused update outcome read (Server #1131) to the update's typed failure.

    ``404 update_not_found`` raises :class:`UpdateNotFound`, and a rejected
    update, which answers with its original rejection status, raises
    :class:`UpdateRejected` as submitting it did. Everything else, including
    ``422`` failed updates, takes the usual mapping.
    """
    if status >= 400 and isinstance(body, dict):
        reason = body.get("reason")
        message = body.get("message")
        if status == 404 and reason == "update_not_found":
            raise UpdateNotFound(
                message if isinstance(message, str) and message else "update not found",
                status=status,
                body=body,
            )
        if body.get("update_status") == "rejected":
            if not isinstance(message, str) or not message:
                message = f"update rejected: {reason}" if isinstance(reason, str) and reason else "update rejected"
            errors = body.get("validation_errors")
            raise UpdateRejected(
                message,
                validation_errors=errors if isinstance(errors, dict) and errors else None,
                body=body,
            )
    _raise_for_status(status, body, context=context)


def _control_plane_operation(body: object) -> str | None:
    if not isinstance(body, dict):
        return None

    control_plane = body.get("control_plane")
    if isinstance(control_plane, dict):
        operation = control_plane.get("operation")
        if isinstance(operation, str) and operation:
            return operation

    operation = body.get("control_plane_operation")
    if isinstance(operation, str) and operation:
        return operation

    return None


#: The fixed ``failure.codec_error`` codes a :class:`PayloadTypeMismatch` reports.
#: They name the failing decode step and never carry a value, type name or
#: storage location.
PAYLOAD_CODEC_ERRORS = frozenset({
    # The value decoded but does not bind to the declared type or handler.
    "value_kind_mismatch",
    # External payload bytes differ from the recorded reference.
    "external_payload_sha256_mismatch",
    "external_payload_size_mismatch",
    "external_payload_integrity_mismatch",
    "external_payload_unsupported",
    # The recorded envelope or frame does not decode.
    "invalid_payload_framing",
    "unsupported_payload_codec",
    "unsupported_payload_schema",
    "payload_envelope_unsupported",
    # The binary Avro frame exceeds a decode limit.
    "avro_value_limit_exceeded",
    "avro_block_count_exceeds_input",
    # Payload protection refused the recorded value.
    "payload_protection_required",
    "payload_authentication_failed",
    "payload_key_unavailable",
    "payload_plaintext_invalid",
    # Any other decode failure.
    "payload_decode_failed",
})


def payload_codec_error(error: BaseException | None) -> str:
    """The fixed :data:`PAYLOAD_CODEC_ERRORS` code for a payload decode failure.

    Follows the explicit cause chain to the first failure with a known code:
    a binding refusal, an external payload integrity check, a payload
    protection refusal or a decoder error whose message starts with its code.
    """
    seen: set[int] = set()
    current = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, TypedValueError):
            return "value_kind_mismatch"
        for code in (getattr(current, "codec_error", None), getattr(current, "reason", None)):
            if isinstance(code, str) and code in PAYLOAD_CODEC_ERRORS:
                return code
        prefix = str(current).split(":", 1)[0] if isinstance(current, ValueError) else None
        if prefix in PAYLOAD_CODEC_ERRORS:
            return prefix
        current = current.__cause__ or (None if current.__suppress_context__ else current.__context__)
    return "payload_decode_failed"
