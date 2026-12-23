"""Async client for the Durable Workflow server's control and worker planes.

The :class:`Client` wraps the server's HTTP/JSON protocol. Control-plane
methods (``start_workflow``, ``signal_workflow``, ``describe_workflow``,
schedule management, …) are what callers use to drive workflows from outside.
Worker-plane methods (``register_worker``, ``deregister_worker_registration``,
``poll_workflow_task``, ``poll_query_task``, ``complete_activity_task``, …) are what the
:class:`~durable_workflow.Worker`
uses to run tasks; they are public so advanced users can build custom
workers, but most applications should not call them directly.

The module also defines the returned-value dataclasses (``WorkflowExecution``,
``WorkflowList``, ``ScheduleSpec``, ``ScheduleDescription``, …) and the
ergonomic handle classes (:class:`WorkflowHandle`, :class:`ScheduleHandle`)
that bind a workflow or schedule id to a :class:`Client` so you can call
methods without repeating the id on every call.
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import hashlib
import json
import json as json_module
import logging
import math
import os
import re
import ssl
import time
import uuid
import warnings
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from enum import Enum
from functools import partial
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _pkg_version
from typing import Any, Literal, cast
from urllib.parse import quote, unquote, urlencode, urlsplit

import httpx

from . import _activity_delivery, _avro_json_transport, _continue_as_new, _timeout_cleanup, serializer
from . import version_usage as _version_usage
from ._activity_checkpoint import capture_poll as _capture_activity_checkpoint
from ._activity_lease import ActivityLeaseAuthority, current_activity_authority
from ._cancellation_scope import CancellationScopeOpenReceipt, scope_identity
from ._cancellation_scope_history import (
    CancellationScopeBudget,
    CancellationScopeDeliveryReceipt,
    scope_timestamp,
)
from ._capabilities_digest import HEADER as CAPABILITIES_DIGEST_HEADER
from ._capabilities_digest import ServerCapabilitiesDigest, well_formed_digest
from ._cooperative_cancellation import CancellationDelivery, CancellationRequest
from ._failure_reporting import (
    DETAIL_BYTES,
    REQUEST_BYTES,
    UNENCODABLE_DETAILS,
    bound_failure_request,
    encoded_json,
    prepare_failure_request,
)
from ._history_export import PORTABLE_BUNDLE_SCHEMA, TRACKED_BUNDLE_SCHEMA_VERSION
from ._metric_routes import route_for_metrics as _route_for_metrics
from ._payload_protection import (
    PROTECTED_WORKFLOW_PAYLOADS,
    BoundaryKind,
    BoundPayloadProtection,
    NamespacePayloadProtection,
    PayloadProtection,
    ProtectionContext,
    check_protected_frame,
)
from ._poll_transport import ACCEPT as _POLL_ACCEPT
from ._poll_transport import POLL_PATHS as _POLL_PATHS
from ._poll_transport import unwrap_response as _unwrap_poll_response
from ._poll_transport import warn_early_cutoff as _warn_poll_cutoff
from ._query_task_authority import QueryTaskAuthority, current_query_authority
from ._request_path import path_segment as _path_segment
from ._response_limit import ACCEPT_ENCODING, DEFAULT_MAX_RESPONSE_BODY_BYTES, response_body_limit
from ._typed_values import decode_payload_value, to_payload_values, validate_annotation
from ._waiting import LONGEST_OUTAGE_SECONDS, WaitingReads, WaitingRun, result_poll_delays
from ._workflow_task_history import TURN_PROTOCOL, TrackedWorkflowTaskHistory, read_tracked_history
from .env_config import client_options_from_env
from .errors import (
    REQUEST_ID_AMBIGUOUS,
    REQUEST_ID_CONFLICT,
    ContinueAsNewTargetUnsupported,
    DurableWorkflowError,
    ExternalPayloadIntegrityMismatch,
    ExternalPayloadOversized,
    ExternalPayloadUnavailable,
    ExternalPayloadUnsupported,
    NonDeterministicReplayError,
    PayloadProtectionError,
    RuntimeCapabilityUnsupported,
    RuntimeDiscoveryUnavailable,
    ServerCapabilitiesDigestError,
    ServerError,
    SignalFailed,
    TimeoutCleanupNotSupported,
    UnrecognizedUpdateOutcome,
    UpdateFailed,
    UpdateRejected,
    UpdateStillPending,
    WorkflowCancelled,
    WorkflowFailed,
    WorkflowTerminated,
    WorkflowTimedOut,
    _raise_for_status,
    _raise_for_update_outcome_read,
    connection_problem,
    without_frames,
)
from .external_storage import (
    RUNTIME_EXTERNAL_PAYLOAD_REFERENCE_SCHEMA,
    ExternalPayloadCache,
    ExternalPayloadReference,
    ExternalPayloadStoragePolicy,
    ExternalStorageDriver,
    RuntimeExternalPayloadReference,
    fetch_external_payload,
)
from .history_bundle_verify import verified_portable_envelope_body
from .metrics import CLIENT_REQUEST_DURATION_SECONDS, CLIENT_REQUESTS, NOOP_METRICS, MetricsRecorder
from .nexus import NexusOperationResult, nexus_request_payload
from .prepared_payload import (
    PreparedOperation,
    PreparedPayloadCommand,
    _parse_prepared_input,
    _validate_prepared_target,
)
from .retry_policy import TransportRetryPolicy, response_retry_after
from .telemetry import ExecutionTelemetry, current_execution_telemetry
from .telemetry_carrier import supported as observability_supported
from .version_usage import VersionUsageState, WorkflowVersionUsagePage
from .worker_session import WorkerSessionOptions

PROTOCOL_VERSION = "1.20"
MINIMUM_WORKER_PROTOCOL_VERSION = "1.19"
CONTROL_PLANE_VERSION = "2"
PORTABLE_WORKER_AFFINITY_CAPABILITY_MANIFEST: dict[str, dict[str, str | bool]] = {
    "local_activities": {
        "supported": True,
        "minimum_protocol_version": "1.18",
        "implementation": "record_local_activity",
    },
    "worker_sessions": {
        "supported": True,
        "minimum_protocol_version": "1.18",
        "implementation": "typed_worker_session",
    },
    "sticky_execution": {
        "supported": False,
        "minimum_protocol_version": "1.18",
        "reason": "sticky_cache_disabled",
    },
}
_MESSAGE_STREAMS_CAPABILITY = "message_streams"
_MESSAGE_STREAMS_MINIMUM_WORKER_PROTOCOL = (1, 15)
log = logging.getLogger("durable_workflow.client")
#: A ``failure.codec_error`` code: lower-case ASCII words joined by underscores.
_CODEC_ERROR_CODE = re.compile(r"[a-z][a-z0-9_]{0,63}")

_QUERY_TASKS_DISCOVERY_PATH = "worker_protocol.server_capabilities.query_tasks"
_COOPERATIVE_CANCELLATION_DISCOVERY_PATH = "worker_protocol.server_capabilities.cooperative_cancellation"
_UPDATE_OUTCOME_READS_DISCOVERY_PATH = "capabilities.update_outcome_reads"
_SIGNAL_WITH_START_DISCOVERY_PATH = "capabilities.signal_with_start"
_CLOSED_RUN_POLICIES = ("reject", "start_new_run")
_UPDATE_OUTCOME_WAIT_STAGES = ("accepted", "completed")
# Client-side headroom beyond a requested completion wait, so the HTTP timeout
# never cuts off a Server that is still legitimately waiting.
_UPDATE_OUTCOME_WAIT_HEADROOM_SECONDS = 30.0
_UPDATE_WAIT_STAGES_DISCOVERY_PATH = (
    "control_plane.request_contract.operations.update.fields.wait_for.canonical_values"
)
_RUNTIME_EXTERNAL_PAYLOAD_DISCOVERY_PATH = (
    "namespace.external_payload_storage.transport"
)
_RUNTIME_EXTERNAL_PAYLOAD_TRANSPORT_SCHEMA = (
    "durable-workflow.v2.runtime-external-payload-transport.v1"
)
_RUNTIME_EXTERNAL_PAYLOAD_UPLOAD_SCHEMA = (
    "durable-workflow.v2.runtime-external-payload-upload.v1"
)
_RUNTIME_EXTERNAL_PAYLOAD_UPLOAD_PATH = "/external-payloads/v1"
_RUNTIME_EXTERNAL_PAYLOAD_FETCH_PATH_TEMPLATE = (
    "/external-payloads/v1/{referenceId}"
)
_RUNTIME_EXTERNAL_PAYLOAD_ERROR_BODY_LIMIT = 64 * 1024
_PAYLOAD_COMPLETION_SCHEMA = "durable-workflow.v2.payload-completion-context.v1"
_PREPARED_PAYLOAD_COMPLETION_SCHEMA = "durable-workflow.v2.payload-completion-context.v2"
_PAYLOAD_COMPLETION_HEADER = "X-Durable-Workflow-Payload-Completion"


def _payload_completion_context(path: str, body: Any, *, allow_prepared: bool = False) -> dict[str, Any] | None:
    prepared = re.fullmatch(
        r"/worker/workflow-tasks/([^/]+)/local-activities/(?:(checkpoint|checkpoint-group|prepare|recover)|([^/]+)/outcome)",
        path.split("?")[0],
    )
    if allow_prepared and prepared is not None and isinstance(body, dict):
        task_id, operation, activity_attempt_id = prepared.groups()
        operation = operation or "outcome"
        identity = ({"checkpoint_id": body.get("checkpoint_id")} if operation in {"checkpoint", "checkpoint-group"}
                    else {"activity_attempt_id": unquote(activity_attempt_id)} if activity_attempt_id is not None
                    else {"sequence": body.get("sequence")})
        value = next(iter(identity.values()))
        owner, attempt = body.get("lease_owner"), body.get("workflow_task_attempt")
        identity_valid = (type(value) is int and value > 0) if operation in {"prepare", "recover"} \
            else isinstance(value, str) and bool(value.strip())
        if (not isinstance(owner, str) or not owner.strip() or type(attempt) is not int or attempt < 1
                or not identity_valid):
            return None
        return {"schema": _PREPARED_PAYLOAD_COMPLETION_SCHEMA, "kind": "workflow", "task_id": unquote(task_id),
                "attempt": attempt, "lease_owner": owner,
                "operation": "local_activity_group_checkpoint" if operation == "checkpoint-group"
                else "local_activity_" + operation, **identity}
    match = re.fullmatch(r"/worker/(activity|workflow|query)-tasks/([^/]+)/(complete|fail)", path.split("?")[0])
    if match is None or not isinstance(body, dict):
        return None
    kind, task_id, operation = match.groups()
    attempt = body.get("activity_attempt_id" if kind == "activity" else f"{kind}_task_attempt")
    owner = body.get("lease_owner")
    if not isinstance(owner, str) or not owner:
        return None
    if kind == "activity":
        if not isinstance(attempt, str) or not attempt:
            return None
    elif type(attempt) is not int or attempt < 1:
        return None
    return {"schema": _PAYLOAD_COMPLETION_SCHEMA, "kind": kind, "task_id": unquote(task_id),
            "attempt": attempt, "lease_owner": owner, "operation": operation}


def _default_sdk_version() -> str:
    try:
        return f"durable-workflow-python/{_pkg_version('durable-workflow')}"
    except PackageNotFoundError:
        return "durable-workflow-python/0.0.0+unknown"


DEFAULT_SDK_VERSION = _default_sdk_version()
_WORKER_POLL_MAX_SERVER_TIMEOUT_SECONDS = 60
_WORKER_POLL_HTTP_TIMEOUT_GRACE_SECONDS = 5.0


def _worker_poll_timeout_seconds(timeout: float | None) -> int | None:
    if timeout is None:
        return None

    value = float(timeout)
    if not math.isfinite(value) or value < 0:
        raise ValueError("timeout must be a non-negative finite number")

    seconds = int(math.ceil(value)) if value >= 1 else 0
    return min(seconds, _WORKER_POLL_MAX_SERVER_TIMEOUT_SECONDS)


def _worker_poll_http_timeout(timeout: float | None) -> float | None:
    if timeout is None:
        return None

    timeout_seconds = _worker_poll_timeout_seconds(timeout)
    assert timeout_seconds is not None

    if timeout_seconds == 0:
        return max(float(timeout), 1.0)

    return max(float(timeout), float(timeout_seconds) + _WORKER_POLL_HTTP_TIMEOUT_GRACE_SECONDS)


def _protocol_version_from_env(name: str, default: str) -> str:
    value = os.environ.get(name)
    if value is None or value.strip() == "":
        return default

    return value.strip()


def _worker_protocol_supports_message_streams() -> bool:
    version = _protocol_version_from_env(
        "DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION",
        PROTOCOL_VERSION,
    )
    parts = version.split(".")
    if len(parts) != 2 or not all(part.isdigit() for part in parts):
        return False

    return (int(parts[0]), int(parts[1])) >= _MESSAGE_STREAMS_MINIMUM_WORKER_PROTOCOL


def _supports_cooperative_cancellation_protocol(version: Any) -> bool:
    if not isinstance(version, str):
        return False
    match = re.fullmatch(r"1\.([0-9]{1,4})", version)
    return match is not None and int(match.group(1)) >= 20


def _workflow_failed(
    workflow_id: str, run_id: str, payload: dict[str, Any], events: Sequence[dict[str, Any]],
) -> WorkflowFailed:
    """A run's failure, which names the run and the last activity that failed."""
    error = WorkflowFailed(
        payload.get("message", "workflow failed"),
        payload.get("exception_class"),
        workflow_id=workflow_id,
        run_id=run_id,
    )
    note = f'Workflow "{workflow_id}", run {run_id}.'
    failed = next((ev.get("payload") or {} for ev in reversed(events) if ev.get("event_type") == "ActivityFailed"), {})
    if isinstance(failed.get("activity_type"), str):
        note += f' Its last failed activity: "{failed["activity_type"]}"'
        activity = failed.get("activity")
        attempts = activity.get("attempt_count") if isinstance(activity, dict) else None
        note += f", after {attempts} attempt{'' if attempts == 1 else 's'}." if isinstance(attempts, int) else "."
    if hasattr(error, "add_note"):  # Python 3.11
        error.add_note(note)
    return error


def _normalize_base_url(base_url: str) -> str:
    parsed = urlsplit(base_url)
    if parsed.query or parsed.fragment:
        raise ValueError("base_url must not include a query or fragment; pass only the server or managed-runtime URL")

    normalized_path = parsed.path.rstrip("/")
    if normalized_path.endswith("/api"):
        raise ValueError(
            "base_url must be the server or managed-runtime root without the SDK-owned '/api' suffix; "
            "remove the trailing '/api' because Client appends it automatically"
        )

    return base_url.rstrip("/")


def _command_request_id(request_id: str | None, command: str) -> str:
    """Return the caller command key for one logical signal or update call.

    The key is the body field ``request_id`` (1-255 opaque, case-sensitive
    Unicode characters). A caller-supplied key is sent verbatim; otherwise one
    ``sdk-python-<command>-<uuid4 hex>`` key is generated per logical call so
    the transport retry policy resends the identical key.
    """
    return request_id or f"sdk-python-{command}-{uuid.uuid4().hex}"


def _attach_request_id(exc: BaseException, request_id: str) -> None:
    """Record the sent command key on an exception as ``exc.request_id``.

    Typed SDK failures declare the attribute; transport errors raised by
    ``httpx`` receive it dynamically so a manual retry can reuse the key.
    """
    with contextlib.suppress(AttributeError, TypeError):
        exc.request_id = request_id  # type: ignore[attr-defined]


def _command_request_failure(exc: Exception, *, command: str, request_id: str) -> Exception:
    """Return the exception a failed signal or update call should raise.

    A ``request_id_conflict`` or ``request_id_ambiguous`` refusal that reached
    the caller as a generic :class:`ServerError` becomes the command's typed
    failure. Every other exception is returned unchanged, annotated with the
    key that was sent.
    """
    reason = exc.reason() if isinstance(exc, ServerError) else None
    if isinstance(exc, ServerError) and reason in (REQUEST_ID_CONFLICT, REQUEST_ID_AMBIGUOUS):
        message = exc.body.get("message") if isinstance(exc.body, dict) else None
        if not isinstance(message, str) or not message:
            message = (
                f"{command} request id already retained with a different intent"
                if reason == REQUEST_ID_CONFLICT
                else f"{command} request id matches an ambiguous retained command identity"
            )
        if command == "update" and isinstance(exc.body, dict):
            return UpdateFailed(
                message, status=exc.status, body=exc.body, reason=reason, request_id=request_id,
            )
        return SignalFailed(
            message, reason=reason, status=exc.status, body=exc.body, request_id=request_id,
        )
    _attach_request_id(exc, request_id)
    return exc


def _requested_queue_refusal(exc: BaseException, task_queue: object) -> None:
    """Name the requested queue on a timeout-cleanup refusal that didn't name one."""
    if isinstance(exc, TimeoutCleanupNotSupported) and exc.task_queue is None and isinstance(task_queue, str):
        exc.task_queue = task_queue


def _update_outcome_value(
    receipt: dict[str, Any], *, workflow_id: str, update_id: str, result_type: Any = None,
) -> Any:
    """Return a completed update's decoded result, or raise for any other receipt.

    A pending receipt raises :class:`UpdateStillPending`, never ``None``.
    """
    status = receipt.get("update_status")
    if isinstance(receipt.get("result_envelope"), dict) or status == "completed":
        value = receipt.get("result")
        return value if result_type is None else decode_payload_value(value, result_type, "update result")
    if status == "failed":
        message = receipt.get("failure_message")
        raise UpdateFailed(
            message if isinstance(message, str) and message else "workflow update failed",
            status=200,
            body=receipt,
        )
    if status == "rejected":
        raise UpdateRejected("update rejected", body=receipt)

    if status != "accepted":
        raise UnrecognizedUpdateOutcome(
            f"update {update_id} on workflow {workflow_id} answered with update_status {status!r}, "
            "which is not completed, accepted, failed or rejected; no result was returned",
            workflow_id=workflow_id,
            update_id=update_id,
            body=receipt,
        )

    def text(name: str) -> str | None:
        value = receipt.get(name)
        return value if isinstance(value, str) and value else None

    raise UpdateStillPending(
        workflow_id=text("workflow_id") or workflow_id,
        update_id=text("update_id") or update_id,
        run_id=text("run_id"),
        update_name=text("update_name"),
        request_id=text("request_id"),
        update_status=text("update_status"),
        wait_timed_out=receipt.get("wait_timed_out") is True,
        body=receipt,
    )


def _resolve_namespace_name(
    name: str | None,
    namespace_alias: str | None,
    *,
    method: str,
) -> str:
    """Resolve the namespace name accepted via ``name=`` or the deprecated ``namespace=`` alias."""
    if namespace_alias is not None:
        if name is not None:
            raise TypeError(
                f"{method}() received both 'name' and the deprecated alias "
                "'namespace'; pass only 'name'."
            )
        warnings.warn(
            f"{method}() argument 'namespace' is deprecated since 0.4.1; "
            "use 'name' to match describe_namespace, create_namespace, and "
            "update_namespace.",
            DeprecationWarning,
            stacklevel=3,
        )
        name = namespace_alias
    if name is None:
        raise TypeError(f"{method}() missing required argument: 'name'")
    return name


def _contains_inline_payload_envelope(value: object) -> bool:
    if isinstance(value, dict):
        if set(value) == {"codec", "blob"} and isinstance(value.get("blob"), str):
            return True
        if (
            (value.get("type") == "record_side_effect" and isinstance(value.get("result"), str))
            or (value.get("type") == "start_service_operation" and isinstance(value.get("request_payload"), str))
        ):
            return True
        return any(_contains_inline_payload_envelope(item) for item in value.values())
    if isinstance(value, list):
        return any(_contains_inline_payload_envelope(item) for item in value)
    return False


def _contains_runtime_payload_envelope(value: object) -> bool:
    if isinstance(value, dict):
        if "external_payload" in value:
            return True
        return any(_contains_runtime_payload_envelope(item) for item in value.values())
    if isinstance(value, list):
        return any(_contains_runtime_payload_envelope(item) for item in value)
    return False


def _contains_direct_external_storage_envelope(value: object) -> bool:
    if isinstance(value, dict):
        if "external_storage" in value:
            return True
        return any(
            _contains_direct_external_storage_envelope(item)
            for item in value.values()
        )
    if isinstance(value, list):
        return any(_contains_direct_external_storage_envelope(item) for item in value)
    return False


@dataclass(frozen=True)
class _RuntimeExternalPayloadTransport:
    threshold_bytes: int
    max_payload_bytes: int
    request_timeout_seconds: float
    status: str
    completion_context: bool = False
    prepared_completion_context: bool = False


class _PageTokens:
    """Detect cyclic opaque continuations with constant-space checkpoints."""

    def __init__(self, token: str | None) -> None:
        self.current = token
        self._checkpoint = token
        self._distance = 0
        self._power = 1

    def advance(self, token: Any) -> bool:
        if token is None or token == "":
            self.current = None
            return False
        if not isinstance(token, str):
            raise RuntimeError("pagination returned an invalid page token")
        if token == self.current or token == self._checkpoint:
            raise RuntimeError("pagination repeated a page token")
        self.current = token
        self._distance += 1
        # Brent's cycle detector retains one checkpoint, not every old token.
        if self._distance == self._power:
            self._checkpoint = token
            self._power *= 2
            self._distance = 0
        return True


@dataclass
class WorkflowExecution:
    """Current server view of one workflow execution."""

    workflow_id: str
    run_id: str | None
    workflow_type: str
    status: str | None = None
    namespace: str | None = None
    task_queue: str | None = None
    input: Any = None
    output: Any = None
    payload_codec: str | None = None
    memo: dict[str, Any] | None = None
    search_attributes: dict[str, Any] | None = None
    # Whether ``output`` was decoded from the status read's ``output_envelope``.
    _output_from_envelope: bool = dataclass_field(default=False, init=False, repr=False, compare=False)


@dataclass
class WorkflowList:
    """One page of workflow visibility results."""

    executions: list[WorkflowExecution]
    next_page_token: str | None = None


@dataclass
class WorkflowStreamDescription:
    """Lifecycle and backlog state for one run-scoped output stream."""

    workflow_id: str
    run_id: str
    stream_name: str
    status: str
    last_offset: int | None = None
    total_items: int = 0
    pending_items: int = 0
    error_reason: str | None = None
    opened_at: str | None = None
    last_appended_at: str | None = None
    closed_at: str | None = None
    retention_seconds: int | None = None
    raw: dict[str, Any] | None = None

    @property
    def terminal(self) -> bool:
        """Whether no more items can be appended to this stream."""
        return self.status in {"closed", "errored"}

    @classmethod
    def from_dict(
        cls,
        data: Mapping[str, Any],
        *,
        workflow_id: str = "",
        run_id: str = "",
    ) -> WorkflowStreamDescription:
        return cls(
            workflow_id=str(data.get("workflow_id", workflow_id)),
            run_id=str(data.get("workflow_run_id", data.get("run_id", run_id))),
            stream_name=str(data.get("stream_name", "")),
            status=str(data.get("status", "open")),
            last_offset=int(data["last_offset"]) if data.get("last_offset") is not None else None,
            total_items=int(data.get("total_items", 0)),
            pending_items=int(data.get("pending_items", 0)),
            error_reason=data.get("error_reason"),
            opened_at=data.get("opened_at"),
            last_appended_at=data.get("last_appended_at"),
            closed_at=data.get("closed_at"),
            retention_seconds=(
                int(data["retention_seconds"])
                if data.get("retention_seconds") is not None
                else None
            ),
            raw=dict(data),
        )


@dataclass
class WorkflowStreamAppendItem:
    """One value or external payload reference to append to a stream."""

    payload: Any = None
    payload_reference: str | None = None
    item_type: str | None = None
    content_type: str | None = None
    idempotency_key: str | None = None


@dataclass
class WorkflowStreamItem:
    """One ordered durable stream item returned by a subscription."""

    offset: int
    payload: Any = None
    payload_envelope: Mapping[str, Any] | None = None
    payload_reference: str | None = None
    payload_codec: str | None = None
    idempotency_key: str | None = None
    item_type: str | None = None
    content_type: str | None = None
    origin: str | None = None
    origin_reference: str | None = None
    emitted_at: str | None = None
    raw: dict[str, Any] | None = None


@dataclass
class WorkflowStreamPage:
    """A resumable page of at-least-once stream deliveries."""

    stream: WorkflowStreamDescription
    items: list[WorkflowStreamItem]
    next_offset: int
    terminal: bool
    raw: dict[str, Any] | None = None


@dataclass
class WorkflowStreamAppendResult:
    """Offsets created or deduplicated by one append request."""

    stream: WorkflowStreamDescription
    accepted_offsets: list[int]
    accepted_count: int
    deduplicated_count: int
    raw: dict[str, Any] | None = None


@dataclass
class NamespaceDescription:
    """Server configuration for one workflow namespace."""

    name: str
    description: str | None = None
    retention_days: int | None = None
    status: str | None = None
    created_at: str | None = None
    updated_at: str | None = None
    deleted: dict[str, int] | None = None
    external_payload_storage: ExternalPayloadStoragePolicy | None = None
    default_activity_start_to_close_timeout_seconds: int | None = None
    max_workflow_execution_timeout_seconds: int | None = None
    max_workflow_run_timeout_seconds: int | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> NamespaceDescription:
        external_payload_storage = None
        if isinstance(data.get("external_payload_storage"), dict):
            external_payload_storage = ExternalPayloadStoragePolicy.from_dict(data)
        deleted = None
        if isinstance(data.get("deleted"), dict):
            deleted = {
                str(key): value
                for key, value in data["deleted"].items()
                if isinstance(value, int)
            }

        return cls(
            name=str(data.get("name", "")),
            description=data.get("description"),
            retention_days=data.get("retention_days"),
            status=data.get("status"),
            created_at=data.get("created_at"),
            updated_at=data.get("updated_at"),
            deleted=deleted,
            external_payload_storage=external_payload_storage,
            default_activity_start_to_close_timeout_seconds=data.get(
                "default_activity_start_to_close_timeout_seconds"
            ),
            max_workflow_execution_timeout_seconds=data.get("max_workflow_execution_timeout_seconds"),
            max_workflow_run_timeout_seconds=data.get("max_workflow_run_timeout_seconds"),
        )


class _NamespaceActivityDeadline(Enum):
    OMITTED = "omitted"


_MAX_WORKFLOW_TIMEOUT_SECONDS = 3_153_600_000


def _workflow_timeout_maxima(
    body: dict[str, Any],
    execution: int | None | _NamespaceActivityDeadline,
    run: int | None | _NamespaceActivityDeadline,
) -> None:
    """Add the namespace workflow timeout maxima that were given (Native 3.51.0+)."""
    for field, value in (
        ("max_workflow_execution_timeout_seconds", execution),
        ("max_workflow_run_timeout_seconds", run),
    ):
        if value is _NamespaceActivityDeadline.OMITTED:
            continue
        if value is not None and (
            isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= _MAX_WORKFLOW_TIMEOUT_SECONDS
        ):
            raise ValueError(f"{field} must be between 1 and {_MAX_WORKFLOW_TIMEOUT_SECONDS} seconds or None")
        body[field] = value


@dataclass
class NamespaceList:
    """Namespaces visible to the current control-plane identity."""

    namespaces: list[NamespaceDescription]


@dataclass
class StoragePayloadTestResult:
    """Result for one payload size exercised by the server storage probe.

    Native's ``local`` probe reports ``reference_identity_sha256``, the
    SHA-256 of the stored reference, and never the reference itself.
    ``reference_uri`` is filled only by a runtime that returns one.
    """

    status: str
    bytes: int | None = None
    sha256: str | None = None
    reference_uri: str | None = None
    reference_identity_sha256: str | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> StoragePayloadTestResult:
        return cls(
            status=str(data.get("status", "")),
            bytes=data.get("bytes"),
            sha256=data.get("sha256"),
            reference_uri=data.get("reference_uri"),
            reference_identity_sha256=data.get("reference_identity_sha256"),
        )


@dataclass
class StorageTestResult:
    """Server response for an external payload storage probe."""

    status: str
    namespace: str | None = None
    driver: str | None = None
    small_payload: StoragePayloadTestResult | None = None
    large_payload: StoragePayloadTestResult | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> StorageTestResult:
        small = data.get("small_payload")
        large = data.get("large_payload")

        return cls(
            status=str(data.get("status", "")),
            namespace=data.get("namespace"),
            driver=data.get("driver"),
            small_payload=StoragePayloadTestResult.from_dict(small) if isinstance(small, dict) else None,
            large_payload=StoragePayloadTestResult.from_dict(large) if isinstance(large, dict) else None,
            raw=data,
        )


@dataclass(frozen=True)
class WorkflowTaskRetry:
    """The pending retry of a run's faulted workflow task, from run describe.

    After an ordinary workflow-task fault the Server schedules the next
    attempt no earlier than ``available_at``. ``consecutive_fault_count``
    counts the faults since the run's last successful workflow task. Servers
    without fault backoff omit the field.
    """

    task_id: str
    available_at: str | None
    consecutive_fault_count: int

    @classmethod
    def from_dict(cls, data: object) -> WorkflowTaskRetry | None:
        if not isinstance(data, Mapping):
            return None
        task_id = data.get("task_id")
        available_at = data.get("available_at")
        faults = data.get("consecutive_fault_count")
        if (not isinstance(task_id, str) or not task_id or type(faults) is not int or faults < 1
                or (available_at is not None and not isinstance(available_at, str))):
            return None
        return cls(task_id=task_id, available_at=available_at, consecutive_fault_count=faults)


@dataclass
class WorkflowRun:
    """Current server view of one durable run in a workflow execution chain."""

    workflow_id: str
    run_id: str
    workflow_type: str
    status: str | None = None
    namespace: str | None = None
    task_queue: str | None = None
    run_number: int | None = None
    run_count: int | None = None
    is_current_run: bool | None = None
    status_bucket: str | None = None
    business_key: str | None = None
    compatibility: str | None = None
    payload_codec: str | None = None
    input: Any = None
    output: Any = None
    memo: dict[str, Any] | None = None
    search_attributes: dict[str, Any] | None = None
    actions: dict[str, Any] | None = None
    started_at: str | None = None
    closed_at: str | None = None
    last_progress_at: str | None = None
    closed_reason: str | None = None
    wait_kind: str | None = None
    wait_reason: str | None = None
    execution_timeout_seconds: int | None = None
    run_timeout_seconds: int | None = None
    execution_deadline_at: str | None = None
    run_deadline_at: str | None = None
    #: The pending retry of a faulted workflow task, when the Server reports one.
    workflow_task_retry: WorkflowTaskRetry | None = None

    @classmethod
    def from_dict(
        cls, data: dict[str, Any], *, workflow_id: str | None = None, run_id: str | None = None
    ) -> WorkflowRun:
        return cls(
            workflow_id=data.get("workflow_id", workflow_id or ""),
            run_id=data.get("run_id", run_id or ""),
            workflow_type=data.get("workflow_type", ""),
            status=data.get("status"),
            namespace=data.get("namespace"),
            task_queue=data.get("task_queue"),
            run_number=data.get("run_number"),
            run_count=data.get("run_count"),
            is_current_run=data.get("is_current_run"),
            status_bucket=data.get("status_bucket"),
            business_key=data.get("business_key"),
            compatibility=data.get("compatibility"),
            payload_codec=data.get("payload_codec"),
            input=data.get("input"),
            output=data.get("output"),
            memo=data.get("memo") if isinstance(data.get("memo"), dict) else None,
            search_attributes=(
                data.get("search_attributes") if isinstance(data.get("search_attributes"), dict) else None
            ),
            actions=data.get("actions") if isinstance(data.get("actions"), dict) else None,
            started_at=data.get("started_at"),
            closed_at=data.get("closed_at"),
            last_progress_at=data.get("last_progress_at"),
            closed_reason=data.get("closed_reason"),
            wait_kind=data.get("wait_kind"),
            wait_reason=data.get("wait_reason"),
            execution_timeout_seconds=data.get("execution_timeout_seconds"),
            run_timeout_seconds=data.get("run_timeout_seconds"),
            execution_deadline_at=data.get("execution_deadline_at"),
            run_deadline_at=data.get("run_deadline_at"),
            workflow_task_retry=WorkflowTaskRetry.from_dict(data.get("workflow_task_retry")),
        )


@dataclass
class WorkflowCommandResult:
    """Machine-readable outcome returned by workflow control commands."""

    workflow_id: str
    outcome: str
    command_status: str | None = None
    command_id: str | None = None
    raw: dict[str, Any] | None = None
    run_id: str | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any], *, workflow_id: str | None = None) -> WorkflowCommandResult:
        return cls(
            workflow_id=data.get("workflow_id", workflow_id or ""),
            outcome=data.get("outcome", ""),
            command_status=data.get("command_status"),
            command_id=data.get("command_id"),
            raw=data,
            run_id=data.get("run_id"),
        )


@dataclass
class WorkflowRunList:
    """All known durable runs for one workflow execution, oldest first."""

    workflow_id: str
    run_count: int
    runs: list[WorkflowRun]


@dataclass
class WorkflowActivityAttempt:
    """Received attempt visibility. Missing metadata stays unavailable."""

    id: str | None = None
    worker_attempt_id: str | None = None
    attempt_number: int | None = None
    status: str | None = None
    task_id: str | None = None
    lease_owner: str | None = None
    lease_expires_at: str | None = None
    started_at: str | None = None
    last_heartbeat_at: str | None = None
    last_heartbeat_progress: dict[str, Any] | list[Any] | None = None
    closed_at: str | None = None
    can_continue: bool | None = None
    cancel_requested: bool | None = None
    stop_reason: str | None = None
    failure_reason: str | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> WorkflowActivityAttempt:
        values = {name: _run_activity_field(data, name, str) for name in (
            "id", "worker_attempt_id", "status", "task_id", "lease_owner", "lease_expires_at", "started_at",
            "last_heartbeat_at", "closed_at", "stop_reason", "failure_reason",
        )}
        return cls(**values, attempt_number=_run_activity_field(data, "attempt_number", int),
                   can_continue=_run_activity_field(data, "can_continue", bool),
                   cancel_requested=_run_activity_field(data, "cancel_requested", bool),
                   last_heartbeat_progress=_run_activity_progress(data), raw=copy.deepcopy(data))


@dataclass
class WorkflowActivity:
    """Activity metadata from one run, retaining Server diagnostic authority."""

    id: str | None = None
    idempotency_key: str | None = None
    sequence: int | None = None
    activity_type: str | None = None
    activity_class: str | None = None
    execution_mode: str | None = None
    local_activity: bool | None = None
    history_authority: str | None = None
    diagnostic_only: bool | None = None
    history_event_types: list[str] | None = None
    history_unsupported_reason: str | None = None
    reused_from_run_id: str | None = None
    reused_activity_execution_id: str | None = None
    reused_recorded_at: str | None = None
    row_status: str | None = None
    parallel_group_kind: str | None = None
    parallel_group_id: str | None = None
    parallel_group_base_sequence: int | None = None
    parallel_group_size: int | None = None
    parallel_group_index: int | None = None
    parallel_group_path: list[dict[str, Any]] | None = None
    attempt_id: str | None = None
    worker_attempt_id: str | None = None
    status: str | None = None
    attempt_count: int | None = None
    retry_policy: Any = None
    connection: str | None = None
    queue: str | None = None
    last_heartbeat_at: str | None = None
    last_heartbeat_progress: dict[str, Any] | list[Any] | None = None
    created_at: str | None = None
    started_at: str | None = None
    closed_at: str | None = None
    attempts: list[WorkflowActivityAttempt] | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> WorkflowActivity:
        values = {name: _run_activity_field(data, name, str) for name in (
            "id", "idempotency_key", "execution_mode", "history_authority", "history_unsupported_reason",
            "reused_from_run_id", "reused_activity_execution_id", "reused_recorded_at", "row_status",
            "parallel_group_kind", "parallel_group_id", "attempt_id", "worker_attempt_id", "status",
            "connection", "queue", "last_heartbeat_at", "created_at", "started_at", "closed_at",
        )}
        for name in ("sequence", "parallel_group_base_sequence", "parallel_group_size", "parallel_group_index",
                     "attempt_count"):
            values[name] = _run_activity_field(data, name, int)
        for name in ("local_activity", "diagnostic_only"):
            values[name] = _run_activity_field(data, name, bool)
        attempts = _run_activity_items(data, "attempts", dict)
        return cls(**values, activity_type=_run_activity_field(data, "type", str),
                   activity_class=_run_activity_field(data, "class", str),
                   history_event_types=_run_activity_items(data, "history_event_types", str),
                   parallel_group_path=_run_activity_items(data, "parallel_group_path", dict),
                   attempts=[WorkflowActivityAttempt.from_dict(item) for item in attempts]
                   if attempts is not None else None,
                   last_heartbeat_progress=_run_activity_progress(data),
                   retry_policy=copy.deepcopy(data.get("retry_policy")), raw=copy.deepcopy(data))


@dataclass
class WorkflowActivityList:
    """One explicit run's activity visibility, distinct from standalone jobs."""

    workflow_id: str
    run_id: str
    activities: list[WorkflowActivity]


def _run_activity_field(data: dict[str, Any], name: str, kind: type[Any]) -> Any:
    value = data.get(name)
    if value is not None and type(value) is not kind:
        raise RuntimeError(f"invalid run activity field: {name}")
    return value


def _run_activity_items(data: dict[str, Any], name: str, kind: type[Any]) -> Any:
    items = _run_activity_field(data, name, list)
    if items is not None and any(type(item) is not kind for item in items):
        raise RuntimeError(f"invalid run activity items: {name}")
    return items


def _run_activity_progress(data: dict[str, Any]) -> Any:
    value = data.get("last_heartbeat_progress")
    if value is not None and not isinstance(value, (dict, list)):
        raise RuntimeError("invalid run activity field: last_heartbeat_progress")
    return copy.deepcopy(value)


@dataclass
class StandaloneActivityExecution:
    """Server view of one standalone activity execution.

    Standalone activities run as top-level durable jobs anchored by a
    server-managed host run; this dataclass collapses the host-run state
    and the underlying activity execution state into one description so
    callers do not need to navigate between two surfaces to inspect a
    single job.
    """

    activity_id: str
    workflow_run_id: str | None
    activity_execution_id: str | None
    workflow_type: str
    activity_type: str | None
    activity_class: str | None
    task_queue: str | None
    namespace: str | None
    status: str | None
    activity_status: str | None
    closed_reason: str | None
    business_key: str | None
    payload_codec: str | None
    started_at: str | None
    closed_at: str | None
    last_progress_at: str | None
    last_heartbeat_at: str | None
    schedule_to_start_deadline_at: str | None
    schedule_to_close_deadline_at: str | None
    attempt_count: int | None
    result: Any = None

    @classmethod
    def from_dict(
        cls,
        data: dict[str, Any],
        *,
        activity_id: str | None = None,
        result: Any = None,
    ) -> StandaloneActivityExecution:
        return cls(
            activity_id=data.get("activity_id", activity_id or ""),
            workflow_run_id=data.get("workflow_run_id"),
            activity_execution_id=data.get("activity_execution_id"),
            workflow_type=data.get("workflow_type", ""),
            activity_type=data.get("activity_type"),
            activity_class=data.get("activity_class"),
            task_queue=data.get("task_queue"),
            namespace=data.get("namespace"),
            status=data.get("status"),
            activity_status=data.get("activity_status"),
            closed_reason=data.get("closed_reason"),
            business_key=data.get("business_key"),
            payload_codec=data.get("payload_codec"),
            started_at=data.get("started_at"),
            closed_at=data.get("closed_at"),
            last_progress_at=data.get("last_progress_at"),
            last_heartbeat_at=data.get("last_heartbeat_at"),
            schedule_to_start_deadline_at=data.get("schedule_to_start_deadline_at"),
            schedule_to_close_deadline_at=data.get("schedule_to_close_deadline_at"),
            attempt_count=data.get("attempt_count"),
            result=result,
        )


@dataclass
class StandaloneActivityList:
    """One page of standalone activity executions returned by the server."""

    activities: list[StandaloneActivityExecution]
    activity_count: int
    next_page_token: str | None = None


@dataclass
class SearchAttributeList:
    """Search attribute definitions available in the current namespace."""

    system_attributes: dict[str, str]
    custom_attributes: dict[str, str]

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> SearchAttributeList:
        system = data.get("system_attributes")
        custom = data.get("custom_attributes")

        return cls(
            system_attributes=dict(system) if isinstance(system, dict) else {},
            custom_attributes=dict(custom) if isinstance(custom, dict) else {},
        )


@dataclass
class TaskQueueTaskAdmission:
    """Workflow/activity admission state for one task queue."""

    status: str | None = None
    budget_source: str | None = None
    server_budget_source: str | None = None
    active_worker_count: int | None = None
    configured_slot_count: int | None = None
    leased_count: int | None = None
    ready_count: int | None = None
    available_slot_count: int | None = None
    server_max_active_leases_per_queue: int | None = None
    server_active_lease_count: int | None = None
    server_remaining_active_lease_capacity: int | None = None
    server_max_active_leases_per_namespace: int | None = None
    server_namespace_active_lease_count: int | None = None
    server_remaining_namespace_active_lease_capacity: int | None = None
    server_max_dispatches_per_minute: int | None = None
    server_dispatch_count_this_minute: int | None = None
    server_remaining_dispatch_capacity: int | None = None
    server_max_dispatches_per_minute_per_namespace: int | None = None
    server_namespace_dispatch_count_this_minute: int | None = None
    server_remaining_namespace_dispatch_capacity: int | None = None
    server_dispatch_budget_group: str | None = None
    server_max_dispatches_per_minute_per_budget_group: int | None = None
    server_budget_group_dispatch_count_this_minute: int | None = None
    server_remaining_budget_group_dispatch_capacity: int | None = None
    server_lock_required: bool | None = None
    server_lock_supported: bool | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> TaskQueueTaskAdmission | None:
        if data is None:
            return None
        return cls(
            status=data.get("status"),
            budget_source=data.get("budget_source"),
            server_budget_source=data.get("server_budget_source"),
            active_worker_count=data.get("active_worker_count"),
            configured_slot_count=data.get("configured_slot_count"),
            leased_count=data.get("leased_count"),
            ready_count=data.get("ready_count"),
            available_slot_count=data.get("available_slot_count"),
            server_max_active_leases_per_queue=data.get("server_max_active_leases_per_queue"),
            server_active_lease_count=data.get("server_active_lease_count"),
            server_remaining_active_lease_capacity=data.get("server_remaining_active_lease_capacity"),
            server_max_active_leases_per_namespace=data.get("server_max_active_leases_per_namespace"),
            server_namespace_active_lease_count=data.get("server_namespace_active_lease_count"),
            server_remaining_namespace_active_lease_capacity=data.get(
                "server_remaining_namespace_active_lease_capacity"
            ),
            server_max_dispatches_per_minute=data.get("server_max_dispatches_per_minute"),
            server_dispatch_count_this_minute=data.get("server_dispatch_count_this_minute"),
            server_remaining_dispatch_capacity=data.get("server_remaining_dispatch_capacity"),
            server_max_dispatches_per_minute_per_namespace=data.get(
                "server_max_dispatches_per_minute_per_namespace"
            ),
            server_namespace_dispatch_count_this_minute=data.get("server_namespace_dispatch_count_this_minute"),
            server_remaining_namespace_dispatch_capacity=data.get("server_remaining_namespace_dispatch_capacity"),
            server_dispatch_budget_group=data.get("server_dispatch_budget_group"),
            server_max_dispatches_per_minute_per_budget_group=data.get(
                "server_max_dispatches_per_minute_per_budget_group"
            ),
            server_budget_group_dispatch_count_this_minute=data.get(
                "server_budget_group_dispatch_count_this_minute"
            ),
            server_remaining_budget_group_dispatch_capacity=data.get(
                "server_remaining_budget_group_dispatch_capacity"
            ),
            server_lock_required=data.get("server_lock_required"),
            server_lock_supported=data.get("server_lock_supported"),
        )


@dataclass
class TaskQueueQueryAdmission:
    """Worker-routed query-task admission state for one task queue."""

    status: str | None = None
    budget_source: str | None = None
    max_pending_per_queue: int | None = None
    approximate_pending_count: int | None = None
    remaining_pending_capacity: int | None = None
    lock_required: bool | None = None
    lock_supported: bool | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> TaskQueueQueryAdmission | None:
        if data is None:
            return None
        return cls(
            status=data.get("status"),
            budget_source=data.get("budget_source"),
            max_pending_per_queue=data.get("max_pending_per_queue"),
            approximate_pending_count=data.get("approximate_pending_count"),
            remaining_pending_capacity=data.get("remaining_pending_capacity"),
            lock_required=data.get("lock_required"),
            lock_supported=data.get("lock_supported"),
        )


@dataclass
class TaskQueueAdmission:
    """Server-side admission budgets for workflow, activity, and query tasks."""

    workflow_tasks: TaskQueueTaskAdmission | None = None
    activity_tasks: TaskQueueTaskAdmission | None = None
    query_tasks: TaskQueueQueryAdmission | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> TaskQueueAdmission:
        payload = data or {}
        return cls(
            workflow_tasks=TaskQueueTaskAdmission.from_dict(payload.get("workflow_tasks")),
            activity_tasks=TaskQueueTaskAdmission.from_dict(payload.get("activity_tasks")),
            query_tasks=TaskQueueQueryAdmission.from_dict(payload.get("query_tasks")),
            raw=payload,
        )


@dataclass
class TaskQueueDescription:
    """Current server visibility and admission state for one task queue."""

    name: str
    namespace: str | None = None
    stats: dict[str, Any] | None = None
    admission: TaskQueueAdmission | None = None
    pollers: list[dict[str, Any]] | None = None
    current_leases: list[dict[str, Any]] | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TaskQueueDescription:
        pollers = data.get("pollers")
        current_leases = data.get("current_leases")
        return cls(
            name=data.get("name", ""),
            namespace=data.get("namespace"),
            stats=data.get("stats"),
            admission=TaskQueueAdmission.from_dict(data.get("admission")),
            pollers=pollers if isinstance(pollers, list) else None,
            current_leases=current_leases if isinstance(current_leases, list) else None,
            raw=data,
        )


@dataclass
class TaskQueueList:
    """One task-queue visibility page returned by the server."""

    namespace: str | None
    task_queues: list[TaskQueueDescription]


@dataclass
class TaskQueueBuildIdCohort:
    """Per-build-id rollout state for one task queue.

    ``build_id`` is ``None`` for the cohort of workers that registered
    without a build identifier (the legacy unversioned default).
    """

    build_id: str | None
    rollout_status: str
    active_worker_count: int
    draining_worker_count: int
    stale_worker_count: int
    total_worker_count: int
    runtimes: list[str]
    sdk_versions: list[str]
    last_heartbeat_at: str | None = None
    first_seen_at: str | None = None
    drain_intent: str | None = None
    drained_at: str | None = None
    promoted_at: str | None = None
    rolled_back_at: str | None = None
    new_start_selected: bool = False
    workflow_definition_fingerprint_count: int = 0
    workflow_definition_fingerprint_conflicts: list[dict[str, Any]] | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TaskQueueBuildIdCohort:
        runtimes = data.get("runtimes")
        sdk_versions = data.get("sdk_versions")
        fingerprint_conflicts_raw = data.get("workflow_definition_fingerprint_conflicts")
        fingerprint_conflicts: list[dict[str, Any]] | None = None
        if isinstance(fingerprint_conflicts_raw, list):
            fingerprint_conflicts = []
            for item in fingerprint_conflicts_raw:
                if not isinstance(item, dict):
                    continue
                fingerprint_conflicts.append(
                    {str(key): value for key, value in item.items() if isinstance(key, str)}
                )
        return cls(
            build_id=data.get("build_id"),
            rollout_status=str(data.get("rollout_status") or ""),
            active_worker_count=int(data.get("active_worker_count") or 0),
            draining_worker_count=int(data.get("draining_worker_count") or 0),
            stale_worker_count=int(data.get("stale_worker_count") or 0),
            total_worker_count=int(data.get("total_worker_count") or 0),
            runtimes=[r for r in runtimes if isinstance(r, str)] if isinstance(runtimes, list) else [],
            sdk_versions=[v for v in sdk_versions if isinstance(v, str)] if isinstance(sdk_versions, list) else [],
            last_heartbeat_at=data.get("last_heartbeat_at"),
            first_seen_at=data.get("first_seen_at"),
            drain_intent=data.get("drain_intent") if isinstance(data.get("drain_intent"), str) else None,
            drained_at=data.get("drained_at") if isinstance(data.get("drained_at"), str) else None,
            promoted_at=data.get("promoted_at") if isinstance(data.get("promoted_at"), str) else None,
            rolled_back_at=data.get("rolled_back_at") if isinstance(data.get("rolled_back_at"), str) else None,
            new_start_selected=bool(data.get("new_start_selected")),
            workflow_definition_fingerprint_count=int(
                data.get("workflow_definition_fingerprint_count") or 0
            ),
            workflow_definition_fingerprint_conflicts=fingerprint_conflicts,
            raw=data,
        )


@dataclass
class TaskQueueBuildIdRollout:
    """Build-id rollout snapshot returned by the server for one task queue."""

    namespace: str | None
    task_queue: str
    stale_after_seconds: int | None
    build_ids: list[TaskQueueBuildIdCohort]

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TaskQueueBuildIdRollout:
        items = data.get("build_ids")
        return cls(
            namespace=data.get("namespace"),
            task_queue=str(data.get("task_queue") or ""),
            stale_after_seconds=(
                int(data["stale_after_seconds"])
                if isinstance(data.get("stale_after_seconds"), int)
                else None
            ),
            build_ids=[
                TaskQueueBuildIdCohort.from_dict(item)
                for item in (items if isinstance(items, list) else [])
                if isinstance(item, dict)
            ],
        )


@dataclass
class TaskQueueBuildIdRolloutState:
    """Operator-recorded drain intent for one ``(task_queue, build_id)`` cohort.

    Returned by ``drain_task_queue_build_id``,
    ``promote_task_queue_build_id``, and ``resume_task_queue_build_id``.
    ``build_id`` is ``None`` for the unversioned cohort (workers registered
    without a build identifier). ``drain_intent`` is ``"active"`` or
    ``"draining"``. ``drained_at`` is set only when ``drain_intent`` is
    ``"draining"``; repeated drains do not shift the timestamp.
    ``promoted_at`` and ``new_start_selected`` identify the cohort currently
    selected for fresh workflow starts.
    """

    namespace: str | None
    task_queue: str
    build_id: str | None
    drain_intent: str
    drained_at: str | None
    promoted_at: str | None = None
    rolled_back_at: str | None = None
    new_start_selected: bool = False
    deployment: dict[str, Any] | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TaskQueueBuildIdRolloutState:
        deployment_raw = data.get("deployment")
        deployment = dict(deployment_raw) if isinstance(deployment_raw, dict) else None
        return cls(
            namespace=data.get("namespace"),
            task_queue=str(data.get("task_queue") or ""),
            build_id=data.get("build_id") if isinstance(data.get("build_id"), str) else None,
            drain_intent=str(data.get("drain_intent") or ""),
            drained_at=data.get("drained_at") if isinstance(data.get("drained_at"), str) else None,
            promoted_at=data.get("promoted_at") if isinstance(data.get("promoted_at"), str) else None,
            rolled_back_at=data.get("rolled_back_at") if isinstance(data.get("rolled_back_at"), str) else None,
            new_start_selected=bool(data.get("new_start_selected")),
            deployment=deployment,
            raw=data,
        )


@dataclass
class WorkerDescription:
    """Current server view of one registered worker."""

    worker_id: str
    task_queue: str | None = None
    runtime: str | None = None
    namespace: str | None = None
    sdk_version: str | None = None
    build_id: str | None = None
    status: str | None = None
    max_concurrent_workflow_tasks: int | None = None
    max_concurrent_activity_tasks: int | None = None
    supported_workflow_types: list[str] | None = None
    supported_activity_types: list[str] | None = None
    last_heartbeat_at: str | None = None
    registered_at: str | None = None
    updated_at: str | None = None
    task_slots: dict[str, int | None] | None = None
    process_metrics: dict[str, Any] | None = None
    heartbeat_interval_seconds: int | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any], *, worker_id: str | None = None) -> WorkerDescription:
        workflow_types = data.get("supported_workflow_types")
        activity_types = data.get("supported_activity_types")
        task_slots = data.get("task_slots")
        process_metrics = data.get("process_metrics")

        return cls(
            worker_id=data.get("worker_id", worker_id or ""),
            task_queue=data.get("task_queue"),
            runtime=data.get("runtime"),
            namespace=data.get("namespace"),
            sdk_version=data.get("sdk_version"),
            build_id=data.get("build_id"),
            status=data.get("status"),
            max_concurrent_workflow_tasks=data.get("max_concurrent_workflow_tasks"),
            max_concurrent_activity_tasks=data.get("max_concurrent_activity_tasks"),
            supported_workflow_types=workflow_types if isinstance(workflow_types, list) else None,
            supported_activity_types=activity_types if isinstance(activity_types, list) else None,
            last_heartbeat_at=data.get("last_heartbeat_at"),
            registered_at=data.get("registered_at"),
            updated_at=data.get("updated_at"),
            task_slots=task_slots if isinstance(task_slots, dict) else None,
            process_metrics=process_metrics if isinstance(process_metrics, dict) else None,
            heartbeat_interval_seconds=(
                int(data["heartbeat_interval_seconds"])
                if isinstance(data.get("heartbeat_interval_seconds"), int)
                else None
            ),
            raw=data,
        )


@dataclass
class WorkerList:
    """Registered worker roster for one namespace."""

    namespace: str | None
    workers: list[WorkerDescription]
    stale_after_seconds: int | None = None


@dataclass
class ScheduleSpec:
    """Calendar or interval rules for a scheduled workflow."""

    cron_expressions: list[str] | None = None
    intervals: list[dict[str, str]] | None = None
    timezone: str | None = None

    def to_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {}
        if self.cron_expressions is not None:
            d["cron_expressions"] = self.cron_expressions
        if self.intervals is not None:
            d["intervals"] = self.intervals
        if self.timezone is not None:
            d["timezone"] = self.timezone
        return d


@dataclass
class ScheduleAction:
    """Workflow start request issued whenever a schedule fires."""

    workflow_type: str
    task_queue: str | None = None
    input: list[Any] | None = None
    execution_timeout_seconds: int | None = None
    run_timeout_seconds: int | None = None

    def to_dict(
        self,
        *,
        input_encoder: Callable[[list[Any]], dict[str, str]] | None = None,
    ) -> dict[str, Any]:
        d: dict[str, Any] = {"workflow_type": self.workflow_type}
        if self.task_queue is not None:
            d["task_queue"] = self.task_queue
        if self.input is not None:
            d["input"] = input_encoder(self.input) if input_encoder else serializer.envelope(self.input)
        if self.execution_timeout_seconds is not None:
            d["execution_timeout_seconds"] = self.execution_timeout_seconds
        if self.run_timeout_seconds is not None:
            d["run_timeout_seconds"] = self.run_timeout_seconds
        return d


@dataclass
class ScheduleDescription:
    """Current server view of a schedule and its recent execution state."""

    schedule_id: str
    status: str | None = None
    spec: dict[str, Any] | None = None
    action: dict[str, Any] | None = None
    overlap_policy: str | None = None
    note: str | None = None
    memo: dict[str, Any] | None = None
    search_attributes: dict[str, Any] | None = None
    jitter_seconds: int | None = None
    max_runs: int | None = None
    remaining_actions: int | None = None
    fires_count: int = 0
    failures_count: int = 0
    next_fire_at: str | None = None
    last_fired_at: str | None = None
    latest_workflow_instance_id: str | None = None
    paused_at: str | None = None
    created_at: str | None = None
    updated_at: str | None = None
    info: dict[str, Any] | None = None


@dataclass
class ScheduleList:
    """One page of schedule visibility results."""

    schedules: list[ScheduleDescription]
    next_page_token: str | None = None


@dataclass
class ScheduleTriggerResult:
    """Outcome returned after manually triggering a schedule."""

    schedule_id: str
    outcome: str
    workflow_id: str | None = None
    run_id: str | None = None
    reason: str | None = None
    buffer_depth: int | None = None


@dataclass
class ScheduleBackfillResult:
    """Outcome returned after asking a schedule to backfill missed fires."""

    schedule_id: str
    outcome: str
    fires_attempted: int = 0
    results: list[dict[str, Any]] | None = None


@dataclass
class ScheduleHistoryEvent:
    """One entry in a schedule's audit history stream.

    Each event corresponds to a lifecycle transition recorded by the
    server (ScheduleCreated, SchedulePaused, ScheduleResumed,
    ScheduleUpdated, ScheduleTriggered, ScheduleTriggerSkipped, or
    ScheduleDeleted). The ``payload`` mirrors what the workflow engine
    recorded, including command-context attribution when the transition
    came from a mutating API call.
    """

    sequence: int
    event_type: str | None = None
    recorded_at: str | None = None
    workflow_instance_id: str | None = None
    workflow_run_id: str | None = None
    payload: dict[str, Any] | None = None
    id: str | None = None


@dataclass
class ScheduleHistoryPage:
    """One page of a schedule's audit history stream.

    ``next_cursor`` is the ``after_sequence`` value to request the next
    page when ``has_more`` is ``True``; it is ``None`` on the final page.
    """

    schedule_id: str
    events: list[ScheduleHistoryEvent]
    has_more: bool = False
    next_cursor: int | None = None
    namespace: str | None = None


@dataclass
class BridgeAdapterOutcome:
    """Machine-readable result returned by a bridge adapter event."""

    schema: str
    version: int
    adapter: str
    action: str | None
    accepted: bool
    outcome: str
    idempotency_key: str | None = None
    reason: str | None = None
    target: dict[str, Any] | None = None
    correlation: dict[str, Any] | None = None
    workflow_id: str | None = None
    run_id: str | None = None
    workflow_type: str | None = None
    control_plane_outcome: str | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> BridgeAdapterOutcome:
        return cls(
            schema=str(data.get("schema", "")),
            version=int(data.get("version", 0)),
            adapter=str(data.get("adapter", "")),
            action=data.get("action"),
            accepted=bool(data.get("accepted", False)),
            outcome=str(data.get("outcome", "")),
            idempotency_key=data.get("idempotency_key"),
            reason=data.get("reason"),
            target=data.get("target") if isinstance(data.get("target"), dict) else None,
            correlation=data.get("correlation") if isinstance(data.get("correlation"), dict) else None,
            workflow_id=data.get("workflow_id"),
            run_id=data.get("run_id"),
            workflow_type=data.get("workflow_type"),
            control_plane_outcome=data.get("control_plane_outcome"),
            raw=data,
        )


# Client payloads that carry caller arguments.
_ARGUMENT_PAYLOAD_KINDS = frozenset({
    "workflow_input", "signal", "update", "query", "activity_input", "schedule_input",
})

_PROTECTED_WRITE_BOUNDARIES: Mapping[str, BoundaryKind] = {
    "workflow_input": "workflow_input",
    "schedule_input": "workflow_input",
    "signal": "signal_input",
    "update": "update_input",
    "query": "query_input",
    "activity_result": "activity_result",
    "query_result": "query_result",
}

_WORKFLOW_METADATA_COMMANDS = frozenset({
    "start_timer", "record_version_marker", "upsert_memo", "upsert_search_attributes", "open_condition_wait",
    "resolve_condition_wait", "cancel_selection_operation", "fail_workflow", "fail_update",
})


@dataclass
class _ProtectedWorkerCompletion:
    """Keep one claim's prepared payloads for retries of the same outcome."""

    namespace: str
    activity_result: dict[str, Any] | None = None
    payloads: dict[tuple[str | int, ...], Any] = dataclass_field(
        default_factory=dict, repr=False,
    )


def _protected_workflow_payload_slots(commands: list[dict[str, Any]]) -> tuple[tuple[str | int, ...], ...]:
    slots: list[tuple[str | int, ...]] = []
    for index, command in enumerate(commands):
        kind = command.get("type")
        if (
            not isinstance(kind, str) or "workflow_stream" in command
            or command.get("payload_codec", serializer.AVRO_CODEC) != serializer.AVRO_CODEC
        ):
            raise PayloadProtectionError("payload_envelope_unsupported")
        payload = PROTECTED_WORKFLOW_PAYLOADS.get(kind)
        field = payload[0] if payload is not None else None
        if field is None and kind not in _WORKFLOW_METADATA_COMMANDS:
            raise PayloadProtectionError("payload_envelope_unsupported")
        if any(name in command and name != field for name in ("arguments", "result", "request_payload", "details")):
            raise PayloadProtectionError("payload_envelope_unsupported")
        for name in ("exception", "failure"):
            diagnostics = command.get(name)
            if isinstance(diagnostics, dict) and diagnostics.get("details") is not None:
                raise PayloadProtectionError("payload_envelope_unsupported")
        if field is not None:
            envelope = command.get(field)
            if kind == "record_side_effect" and isinstance(envelope, str):
                check_protected_frame(envelope)
            else:
                protected_input = _parse_prepared_input(envelope)
                if isinstance(protected_input, str):
                    check_protected_frame(protected_input)
            slots.append(("commands", index, field))
    return tuple(slots)


class WorkflowHandle:
    """Convenience wrapper for operating on one workflow ID."""

    def __init__(self, client: Client, workflow_id: str, run_id: str | None = None, workflow_type: str = "") -> None:
        self._client = client
        self.workflow_id = workflow_id
        self.run_id = run_id
        self.workflow_type = workflow_type

    async def result(self, *, poll_interval: float = 0.5, timeout: float = 30.0, result_type: Any = None) -> Any:
        """Block until this workflow terminates and return its result. See :meth:`Client.get_result`."""
        return await self._client.get_result(
            self, poll_interval=poll_interval, timeout=timeout, result_type=result_type,
        )

    async def describe(self) -> WorkflowExecution:
        """Return the server's current view of this workflow. See :meth:`Client.describe_workflow`."""
        return await self._client.describe_workflow(self.workflow_id)

    async def get_history(
        self,
        *,
        page_size: int | None = None,
        next_page_token: str | None = None,
    ) -> Any:
        """Fetch one page of this run's history. See :meth:`Client.get_history`."""
        if self.run_id is None:
            raise ValueError("run_id is required to fetch workflow history from a handle")
        options: dict[str, Any] = {}
        if page_size is not None:
            options["page_size"] = page_size
        if next_page_token is not None:
            options["next_page_token"] = next_page_token
        return await self._client.get_history(self.workflow_id, self.run_id, **options)

    async def export_portable_history(self, *, signing_key: str | None = None) -> dict[str, Any]:
        """Export this run as a verified portable envelope. See :meth:`Client.export_portable_history`."""
        if self.run_id is None:
            raise ValueError("run_id is required to export workflow history from a handle")
        return await self._client.export_portable_history(self.workflow_id, self.run_id, signing_key=signing_key)

    async def export_history(self, *, schema_version: int | None = None) -> Any:
        """Export this run's history as a replay bundle. See :meth:`Client.export_history`."""
        if self.run_id is None:
            raise ValueError("run_id is required to export workflow history from a handle")
        if schema_version is None:
            return await self._client.export_history(self.workflow_id, self.run_id)
        return await self._client.export_history(self.workflow_id, self.run_id, schema_version=schema_version)

    async def iter_history(
        self, *, page_size: int | None = None, next_page_token: str | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Yield this explicit run's history. See :meth:`Client.iter_history`."""
        if self.run_id is None:
            raise ValueError("run_id is required to iterate workflow history from a handle")
        async for event in self._client.iter_history(
            self.workflow_id, self.run_id, page_size=page_size, next_page_token=next_page_token,
        ):
            yield event

    async def list_runs(self) -> WorkflowRunList:
        """List all runs in this workflow execution chain. See :meth:`Client.list_workflow_runs`."""
        return await self._client.list_workflow_runs(self.workflow_id)

    async def describe_run(self, run_id: str | None = None) -> WorkflowRun:
        """Return one run's detailed status. See :meth:`Client.describe_workflow_run`."""
        selected_run_id = run_id or self.run_id
        if selected_run_id is None:
            raise ValueError("run_id is required to describe a workflow run from a handle")
        return await self._client.describe_workflow_run(self.workflow_id, selected_run_id)

    async def get_activities(self, run_id: str | None = None) -> WorkflowActivityList:
        """Read activities for an explicit run. See :meth:`Client.get_run_activities`."""
        selected_run_id = self.run_id if run_id is None else run_id
        if selected_run_id is None:
            raise ValueError("run_id is required to fetch workflow activities from a handle")
        return await self._client.get_run_activities(self.workflow_id, selected_run_id)

    async def signal(
        self,
        signal_name: str,
        args: list[Any] | None = None,
        *,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        """Deliver an external signal to this workflow. See :meth:`Client.signal_workflow`."""
        if self.run_id is not None:
            return await self._client.signal_workflow(
                self.workflow_id, signal_name, args=args, request_id=request_id, run_id=self.run_id,
            )
        return await self._client.signal_workflow(
            self.workflow_id, signal_name, args=args, request_id=request_id,
        )

    async def append_message(
        self,
        stream_name: str,
        message_id: str,
        args: list[Any] | None = None,
    ) -> dict[str, Any]:
        """Append one idempotently identified message to a durable input stream."""
        return await self._client.append_message_stream(
            self.workflow_id,
            stream_name,
            message_id,
            args=args,
        )

    async def query(self, query_name: str, args: list[Any] | None = None) -> Any:
        """Execute a read-only query against this workflow. See :meth:`Client.query_workflow`."""
        return await self._client.query_workflow(self.workflow_id, query_name, args=args)

    async def cancel(self, *, reason: str | None = None) -> None:
        """Close this workflow's current run as cancelled. See :meth:`Client.cancel_workflow`."""
        await self._client.cancel_workflow(self.workflow_id, reason=reason)

    async def request_cancellation(
        self, *, reason: str | None = None, cleanup_timeout_seconds: int | None = None,
    ) -> dict[str, Any]:
        """Request bounded cleanup for this run. See :meth:`Client.request_workflow_cancellation`."""
        return await self._client.request_workflow_cancellation(
            self.workflow_id, run_id=self.run_id, reason=reason,
            cleanup_timeout_seconds=cleanup_timeout_seconds,
        )

    async def terminate(self, *, reason: str | None = None) -> None:
        """Forcefully stop this workflow. See :meth:`Client.terminate_workflow`."""
        await self._client.terminate_workflow(self.workflow_id, reason=reason)

    async def repair(self) -> WorkflowCommandResult:
        """Ask the server to repair this workflow. See :meth:`Client.repair_workflow`."""
        return await self._client.repair_workflow(self.workflow_id)

    async def redrive(self, *, request_id: str | None = None) -> WorkflowCommandResult:
        """Continue this failed run from its recorded activity failure boundary."""
        if self.run_id is None:
            raise ValueError("run_id is required to redrive a workflow from a handle")
        return await self._client.redrive_workflow(self.workflow_id, self.run_id, request_id=request_id)

    async def archive(self, *, reason: str | None = None) -> WorkflowCommandResult:
        """Move this terminal workflow into the archive tier. See :meth:`Client.archive_workflow`."""
        return await self._client.archive_workflow(self.workflow_id, reason=reason)

    async def update(
        self,
        update_name: str,
        args: list[Any] | None = None,
        *,
        wait_for: str | None = None,
        wait_timeout_seconds: int | None = None,
        request_id: str | None = None,
    ) -> Any:
        """Send an update to this workflow and return the Server's receipt. See :meth:`Client.update_workflow`."""
        return await self._client.update_workflow(
            self.workflow_id,
            update_name,
            args=args,
            wait_for=wait_for,
            wait_timeout_seconds=wait_timeout_seconds,
            request_id=request_id,
        )

    async def update_outcome(
        self,
        update_id: str,
        *,
        wait_for: str = "completed",
        wait_timeout_seconds: int | None = None,
        result_type: Any = None,
    ) -> Any:
        """Read an accepted update's outcome later by update id. See :meth:`Client.update_outcome`."""
        return await self._client.update_outcome(
            self.workflow_id,
            update_id,
            wait_for=wait_for,
            wait_timeout_seconds=wait_timeout_seconds,
            result_type=result_type,
        )

    async def update_outcome_receipt(
        self,
        update_id: str,
        *,
        wait_for: str = "accepted",
        wait_timeout_seconds: int | None = None,
    ) -> dict[str, Any]:
        """Read an accepted update's receipt by update id. See :meth:`Client.update_outcome_receipt`."""
        return await self._client.update_outcome_receipt(
            self.workflow_id,
            update_id,
            wait_for=wait_for,
            wait_timeout_seconds=wait_timeout_seconds,
        )


class StandaloneActivityHandle:
    """Convenience wrapper for operating on one standalone activity job.

    Returned by :meth:`Client.start_activity`. The underlying execution is
    a top-level durable job — the server records the activity inside its
    own host run so retries, deadlines, cancellation, and history surface
    through the existing activity infrastructure. The handle exposes the
    job-style operations (``describe``, ``result``, ``cancel``) without
    having to know that there is a host workflow run behind the scenes.
    """

    def __init__(
        self,
        client: Client,
        activity_id: str,
        *,
        workflow_run_id: str | None = None,
        activity_execution_id: str | None = None,
        workflow_type: str = "",
        activity_type: str = "",
    ) -> None:
        self._client = client
        self.activity_id = activity_id
        self.workflow_run_id = workflow_run_id
        self.activity_execution_id = activity_execution_id
        self.workflow_type = workflow_type
        self.activity_type = activity_type

    async def describe(self) -> StandaloneActivityExecution:
        """Fetch the server's current view of this standalone activity.

        See :meth:`Client.describe_activity`.
        """
        return await self._client.describe_activity(self.activity_id)

    async def result(
        self, *, poll_interval: float = 0.5, timeout: float = 30.0
    ) -> Any:
        """Block until the activity reaches a terminal outcome and return its result.

        See :meth:`Client.get_activity_result`.
        """
        return await self._client.get_activity_result(
            self, poll_interval=poll_interval, timeout=timeout
        )

    async def cancel(self, *, reason: str | None = None) -> None:
        """Request graceful cancellation of this standalone activity.

        Cancellation flows through the host run's workflow cancellation
        path; the next heartbeat or attempt boundary observes the request.
        """
        await self._client.cancel_workflow(self.activity_id, reason=reason)


class ScheduleHandle:
    """Convenience wrapper for operating on one schedule ID."""

    def __init__(self, client: Client, schedule_id: str) -> None:
        self._client = client
        self.schedule_id = schedule_id

    async def describe(self) -> ScheduleDescription:
        """Return the server's current view of this schedule. See :meth:`Client.describe_schedule`."""
        return await self._client.describe_schedule(self.schedule_id)

    async def update(
        self,
        *,
        spec: ScheduleSpec | None = None,
        action: ScheduleAction | None = None,
        overlap_policy: str | None = None,
        jitter_seconds: int | None = None,
        max_runs: int | None = None,
        memo: dict[str, Any] | None = None,
        search_attributes: dict[str, Any] | None = None,
        note: str | None = None,
    ) -> None:
        """Update one or more fields of this schedule. See :meth:`Client.update_schedule`."""
        await self._client.update_schedule(
            self.schedule_id,
            spec=spec,
            action=action,
            overlap_policy=overlap_policy,
            jitter_seconds=jitter_seconds,
            max_runs=max_runs,
            memo=memo,
            search_attributes=search_attributes,
            note=note,
        )

    async def pause(self, *, note: str | None = None) -> None:
        """Pause this schedule so it stops firing. See :meth:`Client.pause_schedule`."""
        await self._client.pause_schedule(self.schedule_id, note=note)

    async def resume(self, *, note: str | None = None) -> None:
        """Resume this paused schedule. See :meth:`Client.resume_schedule`."""
        await self._client.resume_schedule(self.schedule_id, note=note)

    async def trigger(self, *, overlap_policy: str | None = None) -> ScheduleTriggerResult:
        """Fire this schedule immediately. See :meth:`Client.trigger_schedule`."""
        return await self._client.trigger_schedule(self.schedule_id, overlap_policy=overlap_policy)

    async def delete(self) -> None:
        """Delete this schedule. See :meth:`Client.delete_schedule`."""
        await self._client.delete_schedule(self.schedule_id)

    async def backfill(
        self,
        *,
        start_time: str,
        end_time: str,
        overlap_policy: str | None = None,
    ) -> ScheduleBackfillResult:
        """Fire this schedule for every moment in a past time range. See :meth:`Client.backfill_schedule`."""
        return await self._client.backfill_schedule(
            self.schedule_id, start_time=start_time, end_time=end_time, overlap_policy=overlap_policy,
        )

    async def history(
        self,
        *,
        limit: int | None = None,
        after_sequence: int | None = None,
    ) -> ScheduleHistoryPage:
        """Return one page of this schedule's audit history. See :meth:`Client.get_schedule_history`."""
        return await self._client.get_schedule_history(
            self.schedule_id,
            limit=limit,
            after_sequence=after_sequence,
        )

    def iter_history(
        self,
        *,
        limit: int | None = None,
        after_sequence: int | None = None,
    ) -> AsyncIterator[ScheduleHistoryEvent]:
        """Iterate every audit event for this schedule. See :meth:`Client.iter_schedule_history`."""
        return self._client.iter_schedule_history(
            self.schedule_id,
            limit=limit,
            after_sequence=after_sequence,
        )


# The poll caller's draining check, read when a reserved activity delivery
# arrives: true releases it instead of admitting it.
_activity_delivery_draining: ContextVar[Callable[[], bool] | None] = ContextVar(
    "durable_workflow_activity_delivery_draining", default=None,
)


def _binary_answer(answer: Any) -> Any:
    """Normalize every Avro JSON payload in a Server answer to binary, maps in received member order."""
    try:
        return _avro_json_transport.normalize(answer)
    except _avro_json_transport.AvroJsonResponseError as error:
        raise ServerError(200, {"reason": "invalid_avro_json_payload", "message": str(error)}) from error


def _request_body_bytes(request: httpx.Request) -> int | None:
    """The encoded body length of a sent request, when it was buffered."""
    try:
        return len(request.content)
    except httpx.RequestNotRead:
        return None


def _validate_static_credential(option: str, value: str | None) -> None:
    if not value:
        return
    # Python's extra whitespace code points are Cc controls, also forbidden here.
    # Validate the original value, including credentials masked by role fallback.
    if (value[0].isspace() or value[-1].isspace()
            or any(ord(char) <= 0x1F or 0x7F <= ord(char) <= 0x9F for char in value)):
        raise ValueError(f"{option} must not have edge whitespace or control characters")


def _client_options_from_env(
    base_url: str | None,
    *,
    token: str | None,
    control_token: str | None,
    worker_token: str | None,
    namespace: str | None,
    environ: Mapping[str, str] | None,
) -> dict[str, Any]:
    """Resolve `Client.from_env()` arguments and validate tokens read from the environment."""
    resolved, sources = client_options_from_env(
        base_url,
        token=token,
        control_token=control_token,
        worker_token=worker_token,
        namespace=namespace,
        environ=environ,
    )
    for option in ("token", "control_token", "worker_token"):
        if option in sources:
            # Name the variable, never the value.
            _validate_static_credential(sources[option], resolved[option])
    return resolved


# Worker lease requests that prove the lease with the owner's registration
# token when the server advertises lease_registration_token. The prepared
# local-activity routes are workflow-task lease requests too.
_LEASE_REQUEST_PATH = re.compile(
    r"^/worker/(?:workflow|activity|query|update-validation)-tasks/[^/]+/"
    r"(?:complete|fail|heartbeat|history|deliver-cancellation|cancellation-scopes/(?:open|prepare|deliver|checkpoint)"
    r"|renew-lease|acknowledge-cancellation|continuation/(?:history|complete)|approve|reject"
    r"|local-activities/(?:prepare|recover|checkpoint|checkpoint-group)"
    r"|local-activities/[^/]+/(?:control|heartbeat|outcome|acknowledge-cancellation))$"
)
def _advertised_lease_token(ack: Any, worker_id: str) -> str | None:
    """The registration token, when the acknowledgement advertises lease tokens."""
    if not isinstance(ack, dict) or ack.get("worker_id") != worker_id or ack.get("registered") is not True:
        return None
    capabilities = ack.get("server_capabilities")
    descriptor = capabilities.get("lease_registration_token") if isinstance(capabilities, dict) else None
    if not (
        isinstance(descriptor, dict)
        and descriptor.get("supported") is True
        and descriptor.get("field") == "registration_token"
    ):
        return None
    token = ack.get("registration_token")
    return token if isinstance(token, str) and re.fullmatch(r"[a-f0-9]{32}", token) else None


# Worker session create/heartbeat (POST) and close (DELETE), proven with the
# holder's registration token.
_SESSION_POST_PATH = re.compile(r"^/worker/sessions(?:/[^/]+/heartbeat)?$")
_SESSION_DELETE_PATH = re.compile(r"^/worker/sessions/[^/]+$")


class Client:
    """Async HTTP client for Durable Workflow control-plane and worker APIs.

    ``base_url`` is the server or managed-runtime prefix. Do not append the
    SDK-owned ``/api`` route prefix or include a query string or fragment.

    The client owns one `httpx.AsyncClient` connection pool. Use it as an async
    context manager or call `aclose()` when finished.

    ``tls_context`` selects an explicit trust configuration. It must require
    certificate and hostname verification. Treat the context as read-only after
    construction; worker query clones and Nexus namespace views reuse it.

    Static tokens must have no edge whitespace or control characters. Invalid
    values raise ``ValueError`` naming the option, without exposing its value.

    ``payload_protection`` binds supported application payloads to this client's
    namespace and logical payload boundary. Metadata such as identifiers, memo,
    and search attributes follows the existing wire protocol.

    ``avro_json`` opts in to Avro JSON payloads (server#1598); it defaults to
    ``False``, which keeps every payload binary Avro. When enabled, the client
    sends a payload as ``{"codec": "avro-json", "value": ...}`` only in the
    members a route admits and only while ``GET /api/cluster/info`` advertises
    that route's switch: keyed signals (current or selected run), the
    ``signal_input`` of signal-with-start, keyed updates, message-stream
    appends, activity results, failure details and heartbeat envelopes, and
    workflow-task, continuation and query-task completions. Everything else
    stays binary: start input (including signal-with-start's ``input``),
    query arguments, schedules, protected payloads, external references,
    side-effect and local activity results (workflow code has already read
    them in process, and a server up to Native 3.56.0 stores Avro JSON maps
    in UTF-8 key order) and any payload that is not one plain inline Value.
    If the answering Server
    refuses the codec with ``422 unsupported_payload_codec`` (a rolling
    deploy or rollback), the client resends the same request once as binary
    under the same key or lease, and treats that route as unavailable until
    `get_cluster_info()` refreshes discovery. A
    :class:`~durable_workflow.Worker` that uses this client also asks for Avro
    JSON workflow-task responses when the Server advertises
    ``avro_json_workflow_task_responses_v2`` (version 2: maps in stored
    order). It never lists ``avro_json_workflow_task_responses_v1``: a Server
    that advertises only v1 stores Avro JSON maps in UTF-8 key order. Every
    Avro JSON payload in an answer is converted to binary, with each map's
    entries in the order they arrived, before the SDK reads it, so history
    and replay see the stored bytes. Strict JSON-only mode is not exposed:
    SDK workers use the negotiated mode with binary fallback.
    """

    def __init__(
        self,
        base_url: str,
        *,
        token: str | None = None,
        control_token: str | None = None,
        worker_token: str | None = None,
        namespace: str = "default",
        timeout: float = 60.0,
        tls_context: ssl.SSLContext | None = None,
        retry_policy: TransportRetryPolicy | None = None,
        metrics: MetricsRecorder | None = None,
        payload_size_limit_bytes: int = serializer.DEFAULT_PAYLOAD_SIZE_BYTES,
        payload_size_warning_threshold_percent: int = serializer.DEFAULT_WARNING_THRESHOLD_PERCENT,
        payload_size_warnings: bool = True,
        failure_report_limit_bytes: int = REQUEST_BYTES,
        external_storage: ExternalStorageDriver | None = None,
        external_storage_threshold_bytes: int | None = None,
        external_storage_cache: ExternalPayloadCache | None = None,
        payload_protection: PayloadProtection | None = None,
        telemetry: ExecutionTelemetry | None = None,
        max_response_body_bytes: int = DEFAULT_MAX_RESPONSE_BODY_BYTES,
        avro_json: bool = False,
    ) -> None:
        _validate_static_credential("token", token)
        if type(avro_json) is not bool:
            raise TypeError("avro_json must be a bool")
        _validate_static_credential("control_token", control_token)
        _validate_static_credential("worker_token", worker_token)
        if tls_context is not None:
            if not isinstance(tls_context, ssl.SSLContext):
                raise TypeError("tls_context must be an ssl.SSLContext")
            if tls_context.verify_mode != ssl.CERT_REQUIRED or not tls_context.check_hostname:
                raise ValueError("tls_context must enable certificate and hostname verification")
        self.base_url = _normalize_base_url(base_url)
        self.token = token
        self.control_token = control_token
        self.worker_token = worker_token
        self.namespace = namespace
        if payload_protection is not None:
            if not isinstance(payload_protection, PayloadProtection):
                raise TypeError("payload_protection must be a PayloadProtection configuration")
            ProtectionContext(namespace, "workflow_input")
        self._payload_protection = payload_protection
        self.telemetry = telemetry
        self._observability_capability = False
        self.timeout = timeout
        self._tls_context = tls_context
        self.retry_policy = retry_policy or TransportRetryPolicy()
        self.metrics = metrics if metrics is not None else NOOP_METRICS
        if type(failure_report_limit_bytes) is not int or failure_report_limit_bytes < 1:
            raise ValueError("failure_report_limit_bytes must be a positive integer")
        self.failure_report_limit_bytes = min(REQUEST_BYTES, failure_report_limit_bytes)
        self.payload_size_warning_config = (
            serializer.PayloadSizeWarningConfig(
                limit_bytes=payload_size_limit_bytes,
                threshold_percent=payload_size_warning_threshold_percent,
            )
            if payload_size_warnings
            else None
        )
        if external_storage_threshold_bytes is not None and external_storage_threshold_bytes < 1:
            raise ValueError("external_storage_threshold_bytes must be at least 1 when provided")
        self.external_storage = external_storage
        self.external_storage_threshold_bytes = external_storage_threshold_bytes
        self.external_storage_cache = (
            external_storage_cache
            if external_storage_cache is not None
            else ExternalPayloadCache()
        )
        if type(max_response_body_bytes) is not int or max_response_body_bytes < 1:
            raise ValueError("max_response_body_bytes must be a positive integer")
        self.max_response_body_bytes = max_response_body_bytes
        self._http = httpx.AsyncClient(
            base_url=self.base_url, timeout=timeout, verify=tls_context if tls_context is not None else True,
            headers={"Accept-Encoding": ACCEPT_ENCODING},
            event_hooks={"response": [response_body_limit(max_response_body_bytes)]},
        )
        self._cluster_info: dict[str, Any] | None = None
        self._cluster_info_lock = asyncio.Lock()
        self._capabilities_digest = ServerCapabilitiesDigest()
        self._continue_as_new_target_workers: set[tuple[str, str]] = set()
        self._runtime_external_payload_transport_cache: (
            _RuntimeExternalPayloadTransport | None
        ) = None
        self._runtime_external_payload_transport_resolved = False
        self._workflow_payload_observers: dict[str, Callable[[dict[str, Any]], Awaitable[None]]] = {}
        # Running workers follow the answers to worker requests, by route and status.
        self._worker_answer_observers: dict[str, Callable[[str, int], None]] = {}
        # Registration tokens, by worker id, that this client attaches to the
        # worker's lease requests. A worker sets its entry only when the
        # server advertises lease_registration_token.
        self._lease_registration_tokens: dict[str, str] = {}
        self.avro_json = avro_json
        # Ingress members a server refused (422 unsupported_payload_codec);
        # binary until the next discovery refresh.
        self._avro_json_unavailable: set[str] = set()
        # Registration tokens, by worker id, of registrations the server
        # confirmed for Avro JSON workflow-task responses.
        self._avro_json_response_tokens: dict[str, str] = {}
        # Registration tokens, by worker id, of registrations that negotiated
        # provisional activity delivery (activity_delivery_release_v1). A
        # reserved delivery is admitted or released with this token.
        self._activity_delivery_tokens: dict[str, str] = {}
        # Registration tokens, by worker id, of registrations the server
        # confirmed for Avro JSON activity arguments; activity polls carry it.
        self._avro_json_argument_tokens: dict[str, str] = {}

    @classmethod
    def from_env(
        cls,
        base_url: str | None = None,
        *,
        token: str | None = None,
        control_token: str | None = None,
        worker_token: str | None = None,
        namespace: str | None = None,
        environ: Mapping[str, str] | None = None,
        **options: Any,
    ) -> Client:
        """Create a client from ``DURABLE_WORKFLOW_*`` environment variables.

        Reads `durable_workflow.env_config`'s names: the server URL from
        ``DURABLE_WORKFLOW_SERVER_URL`` (alias ``DURABLE_WORKFLOW_RUNTIME_URL``),
        the namespace from ``DURABLE_WORKFLOW_NAMESPACE`` (alias
        ``DURABLE_WORKFLOW_RUNTIME_NAMESPACE``, default ``default``), the shared
        token from ``DURABLE_WORKFLOW_AUTH_TOKEN`` (alias
        ``DURABLE_WORKFLOW_TOKEN``), and the role tokens from
        ``DURABLE_WORKFLOW_CLIENT_TOKEN`` and ``DURABLE_WORKFLOW_WORKER_TOKEN``.
        Canonical names win over aliases and empty values count as unset.

        Any argument that is not ``None`` wins over the environment; an explicit
        ``token`` also wins over the role-specific variables. Other keyword
        arguments go to the constructor unchanged. ``environ`` defaults to
        `os.environ`. Raises ``ValueError`` when no server URL is passed or set,
        and names the variable when an environment token is malformed.
        """
        resolved = _client_options_from_env(
            base_url,
            token=token,
            control_token=control_token,
            worker_token=worker_token,
            namespace=namespace,
            environ=environ,
        )
        return cls(resolved.pop("base_url"), **resolved, **options)

    def _set_lease_registration_token(self, worker_id: str, token: str | None) -> None:
        if token is None:
            self._lease_registration_tokens.pop(worker_id, None)
        else:
            self._lease_registration_tokens[worker_id] = token

    def _with_lease_credential(self, method: str, path: str, body: Any) -> Any:
        """Attach the lease owner's registration token to a lease request.

        The lease owner and attempt are visible to other workers, so a server
        that advertises ``lease_registration_token`` verifies this token too.
        """
        if not isinstance(body, dict) or "registration_token" in body:
            return body
        method = method.upper()
        if method == "POST" and path == "/worker/heartbeat":
            owner = body.get("worker_id")
        elif method == "POST" and _LEASE_REQUEST_PATH.match(path):
            owner = body.get("lease_owner")
        elif (method == "POST" and _SESSION_POST_PATH.match(path)) or (
            method == "DELETE" and _SESSION_DELETE_PATH.match(path)
        ):
            owner = body.get("worker_id")
        else:
            return body
        token = self._lease_registration_tokens.get(owner) if isinstance(owner, str) else None
        if token is None:
            return body
        return {**body, "registration_token": token}

    @property
    def tls_context(self) -> ssl.SSLContext | None:
        """The explicit TLS context, or ``None`` for httpx's default trust selection."""
        return self._tls_context

    async def aclose(self) -> None:
        """Close the underlying ``httpx`` connection pool.

        Equivalent to exiting the async-context-manager form of the client.
        Safe to call multiple times.
        """
        self._workflow_payload_observers.clear()
        self._continue_as_new_target_workers.clear()
        await self._http.aclose()

    async def __aenter__(self) -> Client:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.aclose()

    def _headers(self, *, worker: bool = False) -> dict[str, str]:
        return self._headers_with_token(self._auth_token(worker=worker), worker=worker)

    def _headers_with_token(self, token: str | None, *, worker: bool) -> dict[str, str]:
        h: dict[str, str] = {"Content-Type": "application/json", "Accept": "application/json"}
        if token:
            h["Authorization"] = f"Bearer {token}"
        h["X-Namespace"] = self.namespace
        if worker:
            h["X-Durable-Workflow-Protocol-Version"] = _protocol_version_from_env(
                "DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION",
                PROTOCOL_VERSION,
            )
        else:
            h["X-Durable-Workflow-Control-Plane-Version"] = _protocol_version_from_env(
                "DURABLE_WORKFLOW_CONTROL_PLANE_VERSION",
                CONTROL_PLANE_VERSION,
            )
        return h

    def _discovery_headers(self) -> dict[str, str]:
        """Select one credential accepted by the cluster discovery route."""
        if self.worker_token:
            return self._headers_with_token(self.worker_token, worker=True)
        if self.control_token:
            return self._headers_with_token(self.control_token, worker=False)
        return self._headers_with_token(self.token, worker=False)

    def _auth_token(self, *, worker: bool = False) -> str | None:
        if worker:
            token = self.worker_token or self.token
            if token:
                return token
            if self.control_token:
                raise ValueError(
                    "worker-plane requests require worker_token or the shared token; "
                    "control_token cannot authorize worker operations"
                )
            return None

        token = self.control_token or self.token
        if token:
            return token
        if self.worker_token:
            raise ValueError(
                "control-plane requests require control_token or the shared token; "
                "worker_token cannot authorize control operations"
            )
        return None

    def _payload_context(
        self,
        *,
        kind: str,
        workflow_id: str | None = None,
        workflow_type: str | None = None,
        run_id: str | None = None,
        activity_name: str | None = None,
        signal_name: str | None = None,
        update_name: str | None = None,
        query_name: str | None = None,
        schedule_id: str | None = None,
        task_queue: str | None = None,
    ) -> serializer.PayloadSizeWarningContext:
        return serializer.PayloadSizeWarningContext(
            kind=kind,
            workflow_id=workflow_id,
            workflow_type=workflow_type,
            run_id=run_id,
            activity_name=activity_name,
            signal_name=signal_name,
            update_name=update_name,
            query_name=query_name,
            schedule_id=schedule_id,
            task_queue=task_queue,
            namespace=self.namespace,
        )

    def _payload_envelope(
        self,
        value: Any,
        *,
        kind: str,
        codec: str = serializer.AVRO_CODEC,
        workflow_id: str | None = None,
        workflow_type: str | None = None,
        run_id: str | None = None,
        activity_name: str | None = None,
        signal_name: str | None = None,
        update_name: str | None = None,
        query_name: str | None = None,
        schedule_id: str | None = None,
        task_queue: str | None = None,
        external_storage: ExternalStorageDriver | None = None,
        external_storage_threshold_bytes: int | None = None,
    ) -> dict[str, Any]:
        protection = None
        if self._payload_protection is not None:
            boundary = _PROTECTED_WRITE_BOUNDARIES.get(kind)
            if boundary is None:
                raise PayloadProtectionError("payload_envelope_unsupported")
            protection = self._bind_payload_protection(boundary)
        if kind in _ARGUMENT_PAYLOAD_KINDS and isinstance(value, list):
            # Dataclass and Enum arguments travel as their neutral values, the
            # bytes dataclasses.asdict() and .value give. The codec refuses
            # those values, so no existing caller depends on this conversion.
            value = to_payload_values(value)
        warning_context = self._payload_context(
            kind=kind,
            workflow_id=workflow_id,
            workflow_type=workflow_type,
            run_id=run_id,
            activity_name=activity_name,
            signal_name=signal_name,
            update_name=update_name,
            query_name=query_name,
            schedule_id=schedule_id,
            task_queue=task_queue,
        )
        if external_storage_threshold_bytes is not None and external_storage_threshold_bytes < 1:
            raise ValueError("external_storage_threshold_bytes must be at least 1 when provided")
        payload_storage = external_storage if external_storage is not None else self.external_storage
        payload_storage_threshold_bytes = (
            external_storage_threshold_bytes
            if external_storage_threshold_bytes is not None
            else self.external_storage_threshold_bytes
        )
        if payload_storage is not None and payload_storage_threshold_bytes is not None:
            return serializer.external_storage_envelope(
                value,
                external_storage=payload_storage,
                threshold_bytes=payload_storage_threshold_bytes,
                codec=codec,
                size_warning=self.payload_size_warning_config,
                warning_context=warning_context,
                protection=protection,
            )
        return serializer.envelope(
            value,
            codec=codec,
            size_warning=self.payload_size_warning_config,
            warning_context=warning_context,
            protection=protection,
        )

    def _bind_payload_protection(self, kind: BoundaryKind) -> BoundPayloadProtection | None:
        if self._payload_protection is None:
            return None
        return BoundPayloadProtection(self._payload_protection, ProtectionContext(self.namespace, kind))

    def _payload_protection_for_namespace(self) -> NamespacePayloadProtection | None:
        if self._payload_protection is None:
            return None
        return NamespacePayloadProtection(self._payload_protection, self.namespace)

    def _refuse_unprotected_payload_operation(self) -> None:
        if self._payload_protection is not None:
            raise PayloadProtectionError("payload_envelope_unsupported")

    def _validate_payload_response_namespace(self, response: Mapping[str, Any]) -> None:
        namespace = response.get("namespace")
        if namespace is not None and namespace != self.namespace:
            raise PayloadProtectionError("payload_authentication_failed")

    def _open_control_result(self, response: Any, kind: BoundaryKind) -> Any:
        if not isinstance(response, dict):
            raise PayloadProtectionError("payload_envelope_unsupported")
        self._validate_payload_response_namespace(response)
        projection = response.get("control_plane")
        if response.get("result") is not None or (
            isinstance(projection, dict) and projection.get("result") is not None
        ):
            raise PayloadProtectionError("payload_protection_required")
        envelope = response.get("result_envelope")
        if envelope is None:
            raise PayloadProtectionError("payload_protection_required")
        if not isinstance(envelope, dict):
            raise PayloadProtectionError("payload_envelope_unsupported")
        return {
            **response,
            "result": serializer.decode_envelope(
                envelope,
                external_storage=self.external_storage,
                external_storage_cache=self.external_storage_cache,
                protection=self._bind_payload_protection(kind),
            ),
        }

    def _warn_json_payload_size(
        self,
        value: Any,
        *,
        kind: str,
        workflow_id: str | None = None,
        schedule_id: str | None = None,
        task_queue: str | None = None,
    ) -> None:
        serializer.warn_if_json_payload_near_limit(
            value,
            size_warning=self.payload_size_warning_config,
            warning_context=self._payload_context(
                kind=kind,
                workflow_id=workflow_id,
                schedule_id=schedule_id,
                task_queue=task_queue,
            ),
        )

    def _failure_report_limit(self) -> int:
        limit = self.failure_report_limit_bytes
        limits = (self._cluster_info or {}).get("limits")
        advertised = limits.get("max_payload_bytes") if isinstance(limits, dict) else None
        if type(advertised) is int and advertised > 0:
            limit = min(limit, advertised)
        return limit

    async def _request(
        self,
        method: str,
        path: str,
        *,
        worker: bool = False,
        discovery: bool = False,
        json: Any = None,
        timeout: float | None = None,
        context: str = "",
        retry: bool = True,
        raise_for_status: Callable[..., None] = _raise_for_status,
        worker_protocol_version: str | None = None,
        protected_payload_slots: tuple[tuple[str | int, ...], ...] = (),
        expected_namespace: str | None = None,
        protected_completion: _ProtectedWorkerCompletion | None = None,
    ) -> Any:
        if worker and discovery:
            raise ValueError("a request cannot be both worker-plane and cluster discovery")
        if discovery and path != "/cluster/info":
            raise ValueError("cluster discovery credentials can only authorize /cluster/info")
        if expected_namespace is not None and self.namespace != expected_namespace:
            raise PayloadProtectionError("payload_authentication_failed")

        query_poll = worker and path == "/worker/query-tasks/poll"
        activity_poll = worker and path == "/worker/activity-tasks/poll"
        progress_poll = worker and method.upper() == "POST" and path in _POLL_PATHS
        if query_poll:
            current_query_authority.set(None)
        if activity_poll:
            current_activity_authority.set(None)
        activity_authority = current_activity_authority.get()
        if worker and activity_authority is not None and activity_authority.governs(self, self.namespace, path):
            activity_authority.remaining()
        request_json = prepare_failure_request(path, json)
        if worker:
            request_json = self._with_lease_credential(method, path, request_json)
            request_json = _avro_json_transport.with_registration_token(
                method, path, request_json, self._avro_json_response_tokens,
            )
        if self._payload_protection is not None:
            if protected_payload_slots:
                request_json = await self._prepare_protected_payloads(
                    request_json, protected_payload_slots, worker=worker, path=path,
                    protected_completion=protected_completion, expected_namespace=expected_namespace,
                )
        elif (
            not discovery
            and json is not None
            and _contains_direct_external_storage_envelope(request_json)
        ):
            await self._require_direct_external_storage_support()
        if (
            self._payload_protection is None
            and not discovery
            and json is not None
            and _contains_inline_payload_envelope(request_json)
        ):
            transport = await self._runtime_external_payload_transport()
            if transport is not None:
                request_json = await self._externalize_runtime_payloads(
                    request_json,
                    worker=worker,
                    transport=transport,
                    uploaded={},
                    completion=(
                        _payload_completion_context(path, json, allow_prepared=transport.prepared_completion_context)
                        if worker and transport.completion_context else None
                    ),
                )

        # Discovery/external payload references may change the known limit or
        # final envelope. Measure again after those transformations.
        request_json = bound_failure_request(path, request_json, self._failure_report_limit())
        # Avro JSON is chosen last, from the final binary envelopes, so a
        # binary resend after a codec refusal is exactly the binary request.
        wire_json, avro_json_member = await self._avro_json_request(method, path, request_json, discovery=discovery)
        start = time.perf_counter()
        route = _route_for_metrics(path)
        discovery_uses_worker_token = discovery and bool(self.worker_token)
        plane = "worker" if worker or discovery_uses_worker_token else "control"
        status_code = "none"
        outcome = "pending"
        request_started = time.monotonic()
        # The digest pair this request is sent with; its answer resolves against it.
        capabilities_digest = self._capabilities_digest.capture() if worker else None

        async def _do_request() -> httpx.Response:
            nonlocal request_started
            if expected_namespace is not None and self.namespace != expected_namespace:
                raise PayloadProtectionError("payload_authentication_failed")
            request_started = time.monotonic()
            request_timeout = self.timeout if timeout is None else timeout
            if worker and activity_authority is not None and activity_authority.governs(self, self.namespace, path):
                request_timeout = min(request_timeout, activity_authority.remaining())
            headers = self._discovery_headers() if discovery else self._headers(worker=worker)
            if worker and worker_protocol_version is not None:
                headers["X-Durable-Workflow-Protocol-Version"] = worker_protocol_version
            if capabilities_digest is not None:
                headers[CAPABILITIES_DIGEST_HEADER] = ServerCapabilitiesDigest.header(capabilities_digest)
            if progress_poll:
                headers["Accept"] = _POLL_ACCEPT
            pending = self._http.request(
                method,
                f"/api{path}",
                headers=headers,
                json=wire_json,
                timeout=request_timeout,
            )
            try:
                if progress_poll:
                    try:
                        resp = await asyncio.wait_for(pending, timeout=request_timeout)
                    except asyncio.TimeoutError as error:
                        raise httpx.ReadTimeout(
                            "Worker poll exceeded its absolute HTTP attempt deadline.",
                            request=self._http.build_request(method, f"/api{path}"),
                        ) from error
                    resp = _unwrap_poll_response(resp)
                else:
                    resp = await pending
                # Interpret negotiated late errors before the usual retry policy.
                resp.raise_for_status()
            except (httpx.TransportError, httpx.HTTPStatusError) as error:
                if progress_poll:
                    _warn_poll_cutoff(path, request_json, request_started, error)
                raise
            return resp

        async def _send() -> httpx.Response:
            nonlocal wire_json, avro_json_member
            try:
                return await self.retry_policy.execute(_do_request) if retry else await _do_request()
            except httpx.HTTPStatusError as error:
                if avro_json_member is None or not _avro_json_transport.unsupported_payload_codec(error.response):
                    raise
                # The answering instance has this switch off (a rolling deploy
                # or rollback). The refusal wrote nothing, so resend the same
                # request once as binary, under the same key or lease.
                log.info("%s refused Avro JSON payloads (%s); resending as binary", path, avro_json_member)
                self._avro_json_unavailable.add(avro_json_member)
                wire_json, avro_json_member = request_json, None
            return await self.retry_policy.execute(_do_request) if retry else await _do_request()

        async def _answer() -> httpx.Response:
            nonlocal status_code, outcome
            try:
                return await _send()
            except httpx.HTTPStatusError as exc:
                status_code = str(exc.response.status_code)
                outcome = "http_error"
                # Convert to our custom exception types
                try:
                    body = exc.response.json()
                except ValueError:
                    body = exc.response.text
                if capabilities_digest is not None and self._capabilities_digest.restore(
                    body, capabilities_digest, drop_unknown=True,
                ):
                    # The HTTP error is the answer; an unusable digest in it
                    # never replaces it. Ask for full capabilities next time.
                    self._capabilities_digest.forget()
                retry_after = response_retry_after(exc)
                try:
                    # The typed completion-size refusal carries the limit; the
                    # size is the encoded request body this client sent.
                    if raise_for_status is _raise_for_status:
                        raise_for_status(
                            exc.response.status_code, body, context=context,
                            request_bytes=_request_body_bytes(exc.request),
                        )
                    raise_for_status(exc.response.status_code, body, context=context)
                except DurableWorkflowError as typed:
                    if retry_after is not None:
                        typed.retry_after = retry_after
                    without_frames(exc)
                    raise
                raise  # unreachable, but keeps type checker happy

        try:
            resp = await _answer()
            status_code = str(resp.status_code)
            if resp.status_code == 204 or not resp.content:
                outcome = "ok"
                return None
            result = resp.json() if discovery else _binary_answer(resp.json())
            if capabilities_digest is not None:
                try:
                    self._capabilities_digest.restore(result, capabilities_digest)
                except ServerCapabilitiesDigestError as unknown:
                    if capabilities_digest[0] is None:
                        raise
                    # The answer named capabilities this worker does not hold.
                    # Forget the held pair so later requests send ``none``.
                    self._capabilities_digest.forget()
                    if not progress_poll:
                        # Never resend a non-idempotent request (a completion,
                        # failure or heartbeat) to recover capabilities: its
                        # resend can answer a duplicate without what the first
                        # answer carried. Keep this answer and read the
                        # capabilities from discovery instead.
                        result = await self._substitute_unknown_capabilities(
                            result, capabilities_digest, path, unknown.digest
                        )
                    else:
                        # A task poll is safe to repeat: ask again for the full object.
                        log.warning("worker poll answer from %s named unknown capabilities (%s); resending once "
                                    "for the full capabilities", path, unknown)
                        capabilities_digest = (None, None)
                        resp = await _answer()
                        status_code = str(resp.status_code)
                        if resp.status_code == 204 or not resp.content:
                            outcome = "ok"
                            return None
                        result = _binary_answer(resp.json())
                        self._capabilities_digest.restore(result, capabilities_digest)
            if (worker and activity_authority is not None
                    and activity_authority.governs(self, self.namespace, path)
                    and path.endswith("/heartbeat") and isinstance(result, dict)
                    and result.get("heartbeat_recorded") is True):
                activity_authority.acknowledge_progress(result, request_started)
            if activity_poll and _activity_delivery.required(result):
                result = await self._settle_activity_delivery(result, request_json["worker_id"], request_started)
                if result is None:
                    outcome = "ok"
                    return None
            if activity_poll and isinstance(result, dict) and isinstance(result.get("task"), dict):
                capabilities = result.get("server_capabilities")
                if isinstance(capabilities, dict) and capabilities.get("activity_lease_renewal") is True:
                    activity_authority = await ActivityLeaseAuthority.confirm_delivery(
                        self, self.namespace, result["task"], owner=request_json["worker_id"],
                        task_queue=request_json["task_queue"], server_time=result.get("server_time"),
                        poll_started=request_started,
                    )
                    current_activity_authority.set(activity_authority)
            query_authority = None
            if query_poll and isinstance(result, dict) and isinstance(result.get("task"), dict):
                query_authority = await self._query_delivery_authority(result["task"], request_json)
                current_query_authority.set(query_authority)
            if activity_authority is not None and activity_poll and _contains_runtime_payload_envelope(result):
                result = await activity_authority.run(
                    lambda: self._resolve_activity_claim_payloads(result, worker=worker),
                )
            elif not discovery and _contains_runtime_payload_envelope(result):
                transport = (await query_authority.run(self._runtime_external_payload_transport)
                             if query_authority is not None else await self._runtime_external_payload_transport())
                if transport is None:
                    raise ExternalPayloadUnsupported(
                        "runtime returned an external payload reference without advertising "
                        "the authenticated namespace transport"
                    )
                if query_authority is not None:
                    result = await query_authority.run(lambda: self._resolve_runtime_payloads(
                        result, worker=worker, transport=transport, resolved={},
                    ))
                else:
                    result = await self._resolve_workflow_claim_payloads(
                        result, worker=worker, transport=transport, path=path, request_json=request_json,
                    )
            if self._payload_protection is None:
                result = self._hydrate_result_envelopes(result)
            if activity_poll and activity_authority is not None:
                activity_authority.remaining()
            if query_authority is not None:
                await query_authority.confirm()
            outcome = "ok"
            return result
        except asyncio.CancelledError:
            outcome = "CancelledError"
            raise
        except Exception as exc:
            if outcome == "pending":
                outcome = type(exc).__name__
            raise
        finally:
            tags = {
                "method": method.upper(),
                "route": route,
                "plane": plane,
                "status_code": status_code,
                "outcome": outcome,
            }
            self.metrics.increment(CLIENT_REQUESTS, tags=tags)
            self.metrics.record(CLIENT_REQUEST_DURATION_SECONDS, time.perf_counter() - start, tags=tags)
            if worker and status_code != "none":
                for observe in tuple(self._worker_answer_observers.values()):
                    observe(route, int(status_code))

    async def _avro_json_request(
        self, method: str, path: str, body: Any, *, discovery: bool,
    ) -> tuple[Any, str | None]:
        """The request body to send and its Avro JSON member, or binary and ``None``."""
        if not self.avro_json or discovery or self._payload_protection is not None:
            return body, None
        selected = _avro_json_transport.route(method, path, body)
        if selected is None or not selected.slots or selected.member in self._avro_json_unavailable:
            return body, None
        info = self._cluster_info
        if info is None:
            try:
                info = await self._runtime_discovery(
                    operation="Avro JSON payloads", required_path=f"capabilities.{selected.member}",
                )
            except Exception:  # noqa: BLE001 - binary needs no discovery
                return body, None
        if not _avro_json_transport.ingress_advertised(info, selected.member):
            return body, None
        limit = _avro_json_transport.payload_limit(info)
        converted, count = _avro_json_transport.convert(body, selected, limit)
        if count == 0:
            return body, None
        budget = self._failure_report_limit() if path.endswith("/fail") else limit
        if not _avro_json_transport.fits(body, converted, budget):
            return body, None
        return converted, selected.member

    async def _resolve_activity_claim_payloads(self, value: Any, *, worker: bool) -> Any:
        transport = await self._runtime_external_payload_transport()
        if transport is None:
            raise ExternalPayloadUnsupported("activity payload reference has no authenticated runtime transport")
        return await self._resolve_runtime_payloads(value, worker=worker, transport=transport, resolved={})

    def _payload_policy_snapshot(self) -> tuple[int, int] | None:
        """The cached runtime payload policy as (threshold, max payload) bytes, if any."""
        transport = self._runtime_external_payload_transport_cache
        return (transport.threshold_bytes, transport.max_payload_bytes) if transport is not None else None

    def _forget_payload_policy(self) -> None:
        """Drop the cached payload policy so the next payload re-resolves it from discovery."""
        self._runtime_external_payload_transport_cache = None
        self._runtime_external_payload_transport_resolved = False

    async def _payload_policy_resolved_snapshot(self) -> tuple[int, int] | None:
        """Resolve the payload policy from the held discovery and snapshot it."""
        await self._runtime_external_payload_transport()
        return self._payload_policy_snapshot()

    async def _runtime_external_payload_transport(
        self,
    ) -> _RuntimeExternalPayloadTransport | None:
        if self._runtime_external_payload_transport_resolved:
            return self._runtime_external_payload_transport_cache

        info = await self._runtime_discovery(
            operation="Client external payload transport",
            required_path=_RUNTIME_EXTERNAL_PAYLOAD_DISCOVERY_PATH,
        )
        namespace = info.get("namespace")
        policy = (
            namespace.get("external_payload_storage")
            if isinstance(namespace, dict)
            else None
        )
        capabilities = info.get("worker_protocol")
        capabilities = (
            capabilities.get("server_capabilities")
            if isinstance(capabilities, dict)
            else None
        )
        advertised = (
            capabilities.get("runtime_external_payload_transport") is True
            if isinstance(capabilities, dict)
            else False
        )

        if not isinstance(policy, dict):
            self._runtime_external_payload_transport_resolved = True
            return None
        manifest = policy.get("transport")
        if not advertised and not (
            isinstance(manifest, dict)
            and manifest.get("schema") == _RUNTIME_EXTERNAL_PAYLOAD_TRANSPORT_SCHEMA
        ):
            self._runtime_external_payload_transport_resolved = True
            return None
        if not isinstance(manifest, dict):
            raise ExternalPayloadUnsupported(
                "runtime external payload capability is missing its transport manifest"
            )
        if manifest.get("schema") != _RUNTIME_EXTERNAL_PAYLOAD_TRANSPORT_SCHEMA:
            raise ExternalPayloadUnsupported(
                "runtime external payload transport schema is unsupported"
            )
        if manifest.get("version") != 1:
            raise ExternalPayloadUnsupported(
                "runtime external payload transport version is unsupported"
            )
        if manifest.get("reference_schema") != RUNTIME_EXTERNAL_PAYLOAD_REFERENCE_SCHEMA:
            raise ExternalPayloadUnsupported(
                "runtime external payload reference schema is unsupported"
            )
        if manifest.get("mode") != "authenticated_namespace_runtime":
            raise ExternalPayloadUnsupported(
                "runtime external payload transport mode is unsupported"
            )

        upload = manifest.get("upload")
        fetch = manifest.get("fetch")
        if not (
            isinstance(upload, dict)
            and upload.get("method") == "POST"
            and upload.get("path") == f"/api{_RUNTIME_EXTERNAL_PAYLOAD_UPLOAD_PATH}"
            and isinstance(fetch, dict)
            and fetch.get("method") == "GET"
            and fetch.get("path_template")
            == f"/api{_RUNTIME_EXTERNAL_PAYLOAD_FETCH_PATH_TEMPLATE}"
        ):
            raise ExternalPayloadUnsupported(
                "runtime external payload transport paths are unsupported"
            )

        threshold_bytes = policy.get("threshold_bytes")
        limits = manifest.get("limits")
        max_payload_bytes = (
            limits.get("max_payload_bytes") if isinstance(limits, dict) else None
        )
        request_timeout_seconds = (
            limits.get("request_timeout_seconds") if isinstance(limits, dict) else None
        )
        if type(threshold_bytes) is not int or threshold_bytes < 1:
            raise ExternalPayloadUnsupported(
                "runtime external payload threshold_bytes must be a positive integer"
            )
        if type(max_payload_bytes) is not int or max_payload_bytes < threshold_bytes:
            raise ExternalPayloadUnsupported(
                "runtime external payload max_payload_bytes must be at least threshold_bytes"
            )
        if (
            isinstance(request_timeout_seconds, bool)
            or not isinstance(request_timeout_seconds, int | float)
            or request_timeout_seconds <= 0
        ):
            raise ExternalPayloadUnsupported(
                "runtime external payload request timeout must be positive"
            )

        status = policy.get("status")
        completion = upload.get("completion_context")
        transport = _RuntimeExternalPayloadTransport(
            threshold_bytes=threshold_bytes,
            max_payload_bytes=max_payload_bytes,
            request_timeout_seconds=float(request_timeout_seconds),
            status=status if isinstance(status, str) else "unknown",
            completion_context=isinstance(completion, dict)
            and completion.get("schema") == _PAYLOAD_COMPLETION_SCHEMA
            and completion.get("header") == _PAYLOAD_COMPLETION_HEADER,
            prepared_completion_context=isinstance(completion, dict)
            and completion.get("prepared_schema") == _PREPARED_PAYLOAD_COMPLETION_SCHEMA
            and _supports_cooperative_cancellation_protocol(_protocol_version_from_env(
                "DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", PROTOCOL_VERSION,
            )),
        )
        self._runtime_external_payload_transport_cache = transport
        self._runtime_external_payload_transport_resolved = True
        return transport

    async def _require_direct_external_storage_support(self) -> None:
        info = await self._runtime_discovery(
            operation="Client direct external storage",
            required_path=(
                "namespace.external_payload_storage.direct_provider_adapters"
            ),
        )
        worker_protocol = info.get("worker_protocol")
        capabilities = (
            worker_protocol.get("server_capabilities")
            if isinstance(worker_protocol, dict)
            else None
        )
        if not (
            isinstance(capabilities, dict)
            and capabilities.get("runtime_external_payload_transport") is True
        ):
            # Pre-runtime-transport self-hosted servers negotiated direct
            # references through their legacy namespace storage policy.
            return

        namespace = info.get("namespace")
        policy = (
            namespace.get("external_payload_storage")
            if isinstance(namespace, dict)
            else None
        )
        direct = (
            policy.get("direct_provider_adapters")
            if isinstance(policy, dict)
            else None
        )
        if not isinstance(direct, dict) and isinstance(policy, dict):
            manifest = policy.get("transport")
            direct = (
                manifest.get("direct_provider_adapters")
                if isinstance(manifest, dict)
                else None
            )
        if not (
            isinstance(direct, dict)
            and direct.get("capability_negotiated") is True
            and direct.get("enabled") is True
        ):
            raise RuntimeCapabilityUnsupported(
                "Client direct external storage",
                "direct_provider_adapters",
                "the namespace runtime does not accept direct provider references; "
                "use its runtime-mediated external payload transport",
            )

    async def _prepare_protected_payloads(
        self,
        body: dict[str, Any],
        slots: tuple[tuple[str | int, ...], ...],
        *,
        worker: bool = False,
        path: str = "",
        protected_completion: _ProtectedWorkerCompletion | None = None,
        expected_namespace: str | None = None,
    ) -> dict[str, Any]:
        prepared = dict(body)
        control_uploads: dict[tuple[str, str, int], RuntimeExternalPayloadReference] = {}
        for slot in slots:
            container: Any = prepared
            for name in slot[:-1]:
                container[name] = copy.copy(container[name])
                container = container[name]
            field = slot[-1]
            if protected_completion is not None and slot in protected_completion.payloads:
                container[field] = protected_completion.payloads[slot]
                continue
            envelope = container[field]
            bare = isinstance(envelope, str)
            if bare:
                envelope = {"codec": serializer.AVRO_CODEC, "blob": envelope}
            if _contains_direct_external_storage_envelope(envelope):
                await self._require_direct_external_storage_support()
            elif _contains_inline_payload_envelope(envelope):
                transport = await self._runtime_external_payload_transport()
                if expected_namespace is not None and self.namespace != expected_namespace:
                    raise PayloadProtectionError("payload_authentication_failed")
                if transport is not None:
                    uploads = {} if protected_completion is not None else control_uploads
                    completion = (
                        _payload_completion_context(path, body) if worker and transport.completion_context else None
                    )
                    wire = await self._externalize_runtime_payloads(
                        envelope, worker=worker, transport=transport, uploaded=uploads,
                        completion=completion, slot=slot,
                    )
                    if not bare or "external_payload" in wire:
                        container[field] = wire
            if protected_completion is not None:
                protected_completion.payloads[slot] = container[field]
        return prepared

    async def _externalize_runtime_payloads(
        self,
        value: Any,
        *,
        worker: bool,
        transport: _RuntimeExternalPayloadTransport,
        uploaded: dict[tuple[str, str, int], RuntimeExternalPayloadReference],
        completion: dict[str, Any] | None = None,
        slot: tuple[str | int, ...] = (),
    ) -> Any:
        if isinstance(value, dict):
            command_type = value.get("type")
            blob_key = (
                {"record_side_effect": "result", "start_service_operation": "request_payload"}.get(command_type)
                if isinstance(command_type, str) else None
            )
            if blob_key is not None and isinstance(value.get(blob_key), str):
                normalized_command = dict(value)
                externalized_result = await self._externalize_runtime_payloads(
                    {"codec": value.get("payload_codec", serializer.AVRO_CODEC), "blob": value[blob_key]},
                    worker=worker,
                    transport=transport,
                    uploaded=uploaded,
                    completion=completion,
                    slot=(*slot, blob_key),
                )
                if "external_payload" in externalized_result:
                    normalized_command[blob_key] = externalized_result
                value = normalized_command

            if set(value) == {"codec", "blob"} and isinstance(value.get("blob"), str):
                codec = value.get("codec")
                if codec != serializer.AVRO_CODEC:
                    return dict(value)
                data = value["blob"].encode("utf-8")
                if len(data) <= transport.threshold_bytes:
                    return dict(value)
                if transport.status != "available":
                    raise ExternalPayloadUnavailable(
                        "runtime external payload storage is not available for this namespace"
                    )
                if len(data) > transport.max_payload_bytes:
                    raise ExternalPayloadOversized(
                        "encoded payload exceeds the runtime external payload limit"
                    )
                sha256 = hashlib.sha256(data).hexdigest()
                identity = (codec, sha256, len(data))
                reference = uploaded.get(identity)
                if reference is None:
                    reference = await self._upload_runtime_payload(
                        data,
                        codec=codec,
                        sha256=sha256,
                        worker=worker,
                        transport=transport,
                        completion={**completion, "slot": list(slot)} if completion is not None else None,
                    )
                    uploaded[identity] = reference
                return {"codec": codec, "external_payload": reference.to_dict()}

            externalized = {
                key: await self._externalize_runtime_payloads(
                    item,
                    worker=worker,
                    transport=transport,
                    uploaded=uploaded,
                    completion=completion,
                    slot=(*slot, key),
                )
                for key, item in value.items()
            }
            result_envelope = externalized.get("result_envelope")
            if (
                "result" in externalized
                and isinstance(result_envelope, dict)
                and "external_payload" in result_envelope
            ):
                # Query completion retains the legacy decoded result field for
                # inline compatibility. Once its canonical envelope is
                # externalized, sending that duplicate would defeat offload.
                externalized["result"] = None
            return externalized
        if isinstance(value, list):
            return [
                await self._externalize_runtime_payloads(
                    item,
                    worker=worker,
                    transport=transport,
                    uploaded=uploaded,
                    completion=completion,
                    slot=(*slot, index),
                )
                for index, item in enumerate(value)
            ]
        return value

    async def _upload_runtime_payload(
        self,
        data: bytes,
        *,
        codec: str,
        sha256: str,
        worker: bool,
        transport: _RuntimeExternalPayloadTransport,
        completion: dict[str, Any] | None = None,
    ) -> RuntimeExternalPayloadReference:
        headers = self._headers(worker=worker)
        headers.update({
            "Accept": "application/json",
            "Content-Type": "application/octet-stream",
            "X-Durable-Workflow-Payload-Codec": codec,
            "X-Durable-Workflow-Payload-Size": str(len(data)),
            "X-Durable-Workflow-Payload-SHA256": sha256,
        })

        async def _do_request() -> httpx.Response:
            attempt_headers = dict(headers)
            response = await self._http.request(
                "POST",
                f"/api{_RUNTIME_EXTERNAL_PAYLOAD_UPLOAD_PATH}",
                headers=attempt_headers,
                content=data,
                timeout=transport.request_timeout_seconds,
            )
            if (response.status_code == 503 and completion is not None
                    and len(response.content) <= _RUNTIME_EXTERNAL_PAYLOAD_ERROR_BODY_LIMIT):
                try:
                    refusal = response.json()
                except ValueError:
                    refusal = None
                context = json_module.dumps(completion, separators=(",", ":"))
                if (isinstance(refusal, dict) and refusal.get("reason") == "storage_pressure"
                        and refusal.get("storage_state") == "draining" and len(context.encode("utf-8")) <= 4096):
                    # Keep the same identity if the ordinary transport policy retries
                    # an ambiguous response; never rerun application activity code.
                    attempt_headers[_PAYLOAD_COMPLETION_HEADER] = context
                    response = await self._http.request(
                        "POST", f"/api{_RUNTIME_EXTERNAL_PAYLOAD_UPLOAD_PATH}", headers=attempt_headers,
                        content=data, timeout=transport.request_timeout_seconds,
                    )
            response.raise_for_status()
            return response

        try:
            response = await self.retry_policy.execute(_do_request)
        except httpx.HTTPStatusError as exc:
            self._raise_runtime_payload_response(exc.response)
            raise
        except httpx.TransportError as exc:
            raise ExternalPayloadUnavailable(
                f"runtime external payload upload failed: {exc}"
            ) from exc

        try:
            body = response.json()
        except ValueError as exc:
            raise ExternalPayloadUnsupported(
                "runtime external payload upload returned malformed JSON"
            ) from exc
        if not isinstance(body, dict):
            raise ExternalPayloadUnsupported(
                "runtime external payload upload response must be an object"
            )
        if (
            body.get("schema") != _RUNTIME_EXTERNAL_PAYLOAD_UPLOAD_SCHEMA
            or body.get("transport_version") != 1
        ):
            raise ExternalPayloadUnsupported(
                "runtime external payload upload response schema is unsupported"
            )
        reference = RuntimeExternalPayloadReference.from_dict(body.get("reference"))
        if (
            reference.codec != codec
            or reference.size_bytes != len(data)
            or reference.sha256 != sha256
        ):
            raise ExternalPayloadIntegrityMismatch(
                "runtime external payload upload returned conflicting integrity metadata",
                reference_id=reference.reference_id,
            )
        self.external_storage_cache.put(reference, data)
        return reference

    async def _resolve_workflow_claim_payloads(
        self,
        value: Any,
        *,
        worker: bool,
        transport: _RuntimeExternalPayloadTransport,
        path: str,
        request_json: Any,
    ) -> Any:
        lease: dict[str, Any] | None = None
        owner: Any = None
        is_poll = worker and path == "/worker/workflow-tasks/poll"
        history = re.fullmatch(r"/worker/workflow-tasks/([^/]+)/history", path) if worker else None
        if isinstance(request_json, dict) and isinstance(value, dict):
            if is_poll and isinstance(value.get("task"), dict):
                task = value["task"]
                if task.get("task_kind", "workflow") == "workflow":
                    lease = dict(task)
                    owner = request_json.get("worker_id")
            elif history is not None:
                lease = dict(value)
                lease.update({
                    "task_id": unquote(history.group(1)),
                    "lease_owner": request_json.get("lease_owner"),
                    "workflow_task_attempt": request_json.get("workflow_task_attempt"),
                })
                owner = request_json.get("lease_owner")
        observer = self._workflow_payload_observers.get(owner) if isinstance(owner, str) else None
        # Only a workflow claim's recorded payloads are refused in place.
        refuse = lease is not None
        if lease is None or observer is None:
            return await self._resolve_runtime_payloads(
                value, worker=worker, transport=transport, refuse_in_place=refuse,
            )
        if (not isinstance(lease.get("task_id"), str) or not lease["task_id"]
                or lease.get("lease_owner", owner) != owner
                or type(lease.get("workflow_task_attempt", 1)) is not int
                or lease.get("workflow_task_attempt", 1) < 1
                or lease.get("namespace", self.namespace) != self.namespace):
            raise ExternalPayloadUnsupported("workflow payload response has an invalid task ownership fence")
        lease.setdefault("lease_owner", owner)
        lease.setdefault("workflow_task_attempt", 1)

        async def confirm() -> None:
            await asyncio.wait_for(observer(lease), timeout=5.0)

        async def observe() -> None:
            while True:
                await asyncio.sleep(5.0)
                await confirm()

        # The poll body is now available, but application code cannot run until
        # its referenced bytes arrive and the same claim is confirmed again.
        await confirm()
        resolution = asyncio.create_task(self._resolve_runtime_payloads(
            value, worker=worker, transport=transport, refuse_in_place=True,
        ))
        observation = asyncio.create_task(observe())
        try:
            done, _ = await asyncio.wait({resolution, observation}, return_when=asyncio.FIRST_COMPLETED)
            if observation in done:
                await observation
                raise ExternalPayloadUnavailable("workflow payload lease observer stopped")
            result = await resolution
            observation.cancel()
            await asyncio.gather(observation, return_exceptions=True)
            await confirm()
            if isinstance(result, dict) and "cancellation_request" in lease:
                target = result.get("task") if is_poll else result
                if isinstance(target, dict):
                    target["cancellation_request"] = lease["cancellation_request"]
            return result
        finally:
            resolution.cancel()
            observation.cancel()
            await asyncio.gather(resolution, observation, return_exceptions=True)

    async def _resolve_runtime_payloads(
        self,
        value: Any,
        *,
        worker: bool,
        transport: _RuntimeExternalPayloadTransport,
        resolved: dict[tuple[str, str, int, str], str] | None = None,
        refuse_in_place: bool = False,
    ) -> Any:
        if isinstance(value, dict):
            if "external_payload" in value and refuse_in_place:
                try:
                    return await self._resolve_runtime_payloads(
                        value, worker=worker, transport=transport, resolved=resolved,
                    )
                except ExternalPayloadIntegrityMismatch as error:
                    # A workflow claim's recorded object no longer matches its
                    # reference. Keep the claim and let replay fault the workflow
                    # task at this event (.github#534) instead of failing the poll.
                    return serializer.refused_external_payload(value, error.codec_error)
            if "external_payload" in value:
                if set(value) != {"codec", "external_payload"}:
                    raise ExternalPayloadUnsupported(
                        "runtime external payload envelope must contain exactly codec and external_payload"
                    )
                reference = RuntimeExternalPayloadReference.from_dict(
                    value.get("external_payload")
                )
                if value.get("codec") != reference.codec:
                    raise ExternalPayloadIntegrityMismatch(
                        "runtime external payload envelope codec does not match its reference",
                        reference_id=reference.reference_id,
                    )
                identity = (reference.reference_id, reference.codec, reference.size_bytes, reference.sha256)
                if resolved is not None and identity in resolved:
                    return {"codec": reference.codec, "blob": resolved[identity]}
                data = await self._fetch_runtime_payload(
                    reference,
                    worker=worker,
                    transport=transport,
                )
                try:
                    blob = data.decode("utf-8")
                except UnicodeDecodeError as exc:
                    raise ExternalPayloadIntegrityMismatch(
                        "runtime external payload bytes are not a UTF-8 payload blob",
                        reference_id=reference.reference_id,
                    ) from exc
                if resolved is not None:
                    resolved[identity] = blob
                return {"codec": reference.codec, "blob": blob}
            return {
                key: await self._resolve_runtime_payloads(
                    item,
                    worker=worker,
                    transport=transport,
                    resolved=resolved,
                    refuse_in_place=refuse_in_place,
                )
                for key, item in value.items()
            }
        if isinstance(value, list):
            return [
                await self._resolve_runtime_payloads(
                    item,
                    worker=worker,
                    transport=transport,
                    resolved=resolved,
                    refuse_in_place=refuse_in_place,
                )
                for item in value
            ]
        return value

    async def _fetch_runtime_payload(
        self,
        reference: RuntimeExternalPayloadReference,
        *,
        worker: bool,
        transport: _RuntimeExternalPayloadTransport,
    ) -> bytes:
        if reference.size_bytes > transport.max_payload_bytes:
            raise ExternalPayloadOversized(
                "runtime external payload reference exceeds the advertised transport limit",
                reference_id=reference.reference_id,
            )
        cached = self.external_storage_cache.get(reference)
        if cached is not None:
            return cached

        headers = self._headers(worker=worker)
        headers.update({
            "Accept": "application/octet-stream",
            "X-Durable-Workflow-Payload-Codec": reference.codec,
            "X-Durable-Workflow-Payload-Size": str(reference.size_bytes),
            "X-Durable-Workflow-Payload-SHA256": reference.sha256,
        })
        path = _RUNTIME_EXTERNAL_PAYLOAD_FETCH_PATH_TEMPLATE.replace(
            "{referenceId}", _path_segment(reference.reference_id)
        )

        async def _do_request() -> tuple[httpx.Headers, bytes]:
            async with self._http.stream(
                "GET",
                f"/api{path}",
                headers=headers,
                timeout=transport.request_timeout_seconds,
            ) as response:
                if response.status_code >= 400:
                    body = await self._read_bounded_response(
                        response,
                        _RUNTIME_EXTERNAL_PAYLOAD_ERROR_BODY_LIMIT,
                    )
                    error_response = httpx.Response(
                        response.status_code,
                        headers=response.headers,
                        content=body,
                        request=response.request,
                    )
                    error_response.raise_for_status()

                data = await self._read_bounded_response(
                    response,
                    min(reference.size_bytes, transport.max_payload_bytes),
                )
                return response.headers, data

        try:
            response_headers, data = await self.retry_policy.execute(_do_request)
        except httpx.HTTPStatusError as exc:
            self._raise_runtime_payload_response(exc.response)
            raise
        except httpx.TransportError as exc:
            raise ExternalPayloadUnavailable(
                f"runtime external payload fetch failed: {exc}",
                reference_id=reference.reference_id,
            ) from exc

        expected_headers = {
            "X-Durable-Workflow-Payload-Codec": reference.codec,
            "X-Durable-Workflow-Payload-Size": str(reference.size_bytes),
            "X-Durable-Workflow-Payload-SHA256": reference.sha256,
        }
        if any(response_headers.get(key) != expected for key, expected in expected_headers.items()):
            raise ExternalPayloadIntegrityMismatch(
                "runtime external payload response metadata does not match its reference",
                reference_id=reference.reference_id,
            )
        if len(data) != reference.size_bytes:
            raise ExternalPayloadIntegrityMismatch(
                "runtime external payload size does not match its reference",
                reference_id=reference.reference_id, codec_error="external_payload_size_mismatch",
            )
        if hashlib.sha256(data).hexdigest() != reference.sha256:
            raise ExternalPayloadIntegrityMismatch(
                "runtime external payload hash does not match its reference",
                reference_id=reference.reference_id, codec_error="external_payload_sha256_mismatch",
            )
        self.external_storage_cache.put(reference, data)
        return data

    @staticmethod
    async def _read_bounded_response(response: httpx.Response, limit: int) -> bytes:
        chunks: list[bytes] = []
        size = 0
        async for chunk in response.aiter_bytes():
            size += len(chunk)
            if size > limit:
                raise ExternalPayloadIntegrityMismatch(
                    "runtime external payload response exceeded its declared bound"
                )
            chunks.append(chunk)
        return b"".join(chunks)

    @staticmethod
    def _raise_runtime_payload_response(response: httpx.Response) -> None:
        try:
            body: object = response.json()
        except ValueError:
            body = response.text
        _raise_for_status(response.status_code, body, context="external_payload")

    def _hydrate_result_envelopes(self, value: Any) -> Any:
        if isinstance(value, dict):
            hydrated = {
                key: self._hydrate_result_envelopes(item)
                for key, item in value.items()
            }
            result_envelope = hydrated.get("result_envelope")
            if (
                hydrated.get("result") is None
                and isinstance(result_envelope, dict)
                and (
                    "blob" in result_envelope
                    or "external_storage" in result_envelope
                )
            ):
                hydrated["result"] = serializer.decode_envelope(
                    result_envelope,
                    external_storage=self.external_storage,
                    external_storage_cache=self.external_storage_cache,
                )
            return hydrated
        if isinstance(value, list):
            return [self._hydrate_result_envelopes(item) for item in value]
        return value

    async def _request_bridge_outcome(self, path: str, *, json: Any = None, context: str = "") -> dict[str, Any]:
        start = time.perf_counter()
        route = _route_for_metrics(path)
        status_code = "none"
        outcome = "pending"

        async def _do_request() -> httpx.Response:
            resp = await self._http.request(
                "POST",
                f"/api{path}",
                headers=self._headers(worker=False),
                json=json,
            )
            if resp.status_code != 422:
                resp.raise_for_status()
            return resp

        try:
            try:
                resp = await self.retry_policy.execute(_do_request)
            except httpx.HTTPStatusError as exc:
                status_code = str(exc.response.status_code)
                outcome = "http_error"
                try:
                    body = exc.response.json()
                except ValueError:
                    body = exc.response.text
                _raise_for_status(exc.response.status_code, body, context=context)
                raise

            status_code = str(resp.status_code)
            if not resp.content:
                raise ServerError(
                    resp.status_code,
                    {"reason": "invalid_bridge_outcome", "message": "expected JSON object, got empty response"},
                )
            data = resp.json()
            if not isinstance(data, dict):
                raise ServerError(
                    resp.status_code,
                    {
                        "reason": "invalid_bridge_outcome",
                        "message": f"expected JSON object, got {type(data).__name__}",
                    },
                )
            outcome = "bridge_rejected" if resp.status_code == 422 else "ok"
            return data
        except asyncio.CancelledError:
            outcome = "CancelledError"
            raise
        except Exception as exc:
            if outcome == "pending":
                outcome = type(exc).__name__
            raise
        finally:
            tags = {
                "method": "POST",
                "route": route,
                "plane": "control",
                "status_code": status_code,
                "outcome": outcome,
            }
            self.metrics.increment(CLIENT_REQUESTS, tags=tags)
            self.metrics.record(CLIENT_REQUEST_DURATION_SECONDS, time.perf_counter() - start, tags=tags)

    async def _substitute_unknown_capabilities(
        self, result: Any, captured: Any, path: str, unknown_digest: str | None = None
    ) -> Any:
        """Replace an answer's unknown capabilities digest with discovery's object.

        Prefers ``worker_protocol.answer_capabilities`` from ``GET /api/cluster/info``,
        the object a digest string names (Native 3.72.0 and later), and holds its
        pair when ``answer_capabilities_digest`` matches the unresolved digest.
        Falls back to ``worker_protocol.server_capabilities`` on older Servers.
        If discovery is unavailable the field is dropped: no caller reads
        capabilities from a non-poll answer.
        """
        answer_digest: str | None = None
        capabilities: dict[str, Any] | None = None
        try:
            info = await self.get_cluster_info()
            protocol = info.get("worker_protocol")
            if isinstance(protocol, dict):
                answer = protocol.get("answer_capabilities")
                if isinstance(answer, dict):
                    capabilities = answer
                    candidate_digest = protocol.get("answer_capabilities_digest")
                    if well_formed_digest(candidate_digest):
                        answer_digest = candidate_digest
                else:
                    fallback = protocol.get("server_capabilities")
                    if isinstance(fallback, dict):
                        capabilities = fallback
            if capabilities is None:
                raise ServerCapabilitiesDigestError(
                    "discovery returned neither worker_protocol.answer_capabilities nor server_capabilities"
                )
        except Exception as error:
            log.warning("worker answer from %s named unknown capabilities and discovery failed (%r); "
                        "keeping the answer without them", path, error)
            self._capabilities_digest.restore(result, captured, drop_unknown=True)
            return result
        log.warning("worker answer from %s named unknown capabilities; kept the answer and read the "
                    "capabilities from cluster discovery", path)
        self._capabilities_digest.restore(result, captured, substitute=capabilities)
        if answer_digest is not None and answer_digest == unknown_digest:
            self._capabilities_digest.hold(answer_digest, capabilities)
        return result

    async def get_cluster_info(self) -> dict[str, Any]:
        """Fetch server build identity, capabilities, and protocol manifests.

        Cluster discovery accepts a worker-scoped, control-scoped, or shared
        credential. Other client methods continue to require the credential
        for their own protocol plane.
        """
        self._observability_capability = False
        result = await self._request("GET", "/cluster/info", discovery=True, context="get_cluster_info")
        if not isinstance(result, dict):
            raise ServerError(
                200,
                {"reason": "invalid_cluster_info", "message": f"expected JSON object, got {type(result).__name__}"},
            )
        self._cluster_info = result
        self._avro_json_unavailable.clear()
        self._observability_capability = observability_supported(result)
        return result

    def _with_observability_context(self, body: dict[str, Any]) -> dict[str, Any]:
        telemetry = self.telemetry or current_execution_telemetry()
        if telemetry is None or not self._observability_capability:
            return body
        carrier = telemetry.capture()
        return body if carrier is None else {**body, "observability_context": carrier}

    async def _runtime_discovery(
        self,
        *,
        operation: str,
        required_path: str,
    ) -> dict[str, Any]:
        if self._cluster_info is not None:
            return self._cluster_info

        async with self._cluster_info_lock:
            if self._cluster_info is not None:
                return self._cluster_info
            try:
                return await self.get_cluster_info()
            except Exception as error:
                problem = connection_problem(error, self.base_url)
                raise RuntimeDiscoveryUnavailable(
                    operation,
                    required_path,
                    problem or (
                        f"{operation} requires runtime discovery from GET /api/cluster/info, "
                        f"but discovery failed: {error}. Check discovery authorization and "
                        "Server availability before retrying."
                    ),
                    cause=error,
                ) from (without_frames(error) if problem else error)

    async def _require_query_support(self) -> None:
        info = await self._runtime_discovery(
            operation="Client.query_workflow",
            required_path=_QUERY_TASKS_DISCOVERY_PATH,
        )
        worker_protocol = info.get("worker_protocol")
        capabilities = (
            worker_protocol.get("server_capabilities")
            if isinstance(worker_protocol, dict)
            else None
        )
        query_tasks = (
            capabilities.get("query_tasks")
            if isinstance(capabilities, dict)
            else None
        )
        if query_tasks is False:
            raise RuntimeCapabilityUnsupported(
                "Client.query_workflow",
                _QUERY_TASKS_DISCOVERY_PATH,
                (
                    "Client.query_workflow is unsupported by this runtime because "
                    f"{_QUERY_TASKS_DISCOVERY_PATH} is false. Upgrade Server or use "
                    "a runtime that advertises worker-routed query tasks."
                ),
            )
        if query_tasks is not True:
            raise RuntimeDiscoveryUnavailable(
                "Client.query_workflow",
                _QUERY_TASKS_DISCOVERY_PATH,
                (
                    "Client.query_workflow is unavailable because GET /api/cluster/info "
                    f"did not advertise {_QUERY_TASKS_DISCOVERY_PATH}=true. Check Server "
                    "compatibility and discovery authorization before retrying."
                ),
            )

    async def _require_cooperative_cancellation_support(self) -> None:
        operation = "Client.request_workflow_cancellation"
        info = await self._runtime_discovery(
            operation=operation,
            required_path=_COOPERATIVE_CANCELLATION_DISCOVERY_PATH,
        )
        protocol = info.get("worker_protocol")
        capabilities = protocol.get("server_capabilities") if isinstance(protocol, dict) else None
        supported = capabilities.get("cooperative_cancellation") if isinstance(capabilities, dict) else None
        if supported is False:
            raise RuntimeCapabilityUnsupported(
                operation, _COOPERATIVE_CANCELLATION_DISCOVERY_PATH,
                "This runtime does not support cooperative cancellation. "
                "Existing cancel and terminate close immediately.",
            )
        if supported is not True:
            raise RuntimeDiscoveryUnavailable(
                operation, _COOPERATIVE_CANCELLATION_DISCOVERY_PATH,
                "Runtime discovery did not advertise cooperative cancellation support.",
            )
        if not isinstance(protocol, dict) or not _supports_cooperative_cancellation_protocol(protocol.get("version")):
            raise RuntimeDiscoveryUnavailable(
                operation, "worker_protocol.version",
                "Cooperative cancellation requires an advertised compatible worker protocol of at least 1.20.",
            )

    async def _require_update_wait_stage(self, wait_for: str) -> None:
        info = await self._runtime_discovery(
            operation="Client.update_workflow",
            required_path=_UPDATE_WAIT_STAGES_DISCOVERY_PATH,
        )
        control_plane = info.get("control_plane")
        request_contract = (
            control_plane.get("request_contract")
            if isinstance(control_plane, dict)
            else None
        )
        operations = (
            request_contract.get("operations")
            if isinstance(request_contract, dict)
            else None
        )
        update = operations.get("update") if isinstance(operations, dict) else None
        fields = update.get("fields") if isinstance(update, dict) else None
        wait_for_contract = (
            fields.get("wait_for") if isinstance(fields, dict) else None
        )
        raw_stages = (
            wait_for_contract.get("canonical_values")
            if isinstance(wait_for_contract, dict)
            else None
        )
        if (
            not isinstance(raw_stages, list)
            or not raw_stages
            or not all(
                isinstance(stage, str) and stage
                for stage in raw_stages
            )
        ):
            raise RuntimeDiscoveryUnavailable(
                "Client.update_workflow",
                _UPDATE_WAIT_STAGES_DISCOVERY_PATH,
                (
                    "Client.update_workflow is unavailable because GET /api/cluster/info "
                    "did not publish its supported update wait stages. Check Server "
                    "compatibility and discovery authorization before retrying."
                ),
            )

        supported_stages = tuple(raw_stages)
        if wait_for not in supported_stages:
            supported = ", ".join(repr(stage) for stage in supported_stages)
            raise RuntimeCapabilityUnsupported(
                "Client.update_workflow",
                f"update.wait_for={wait_for}",
                (
                    f"Client.update_workflow wait stage {wait_for!r} is unsupported by "
                    f"this runtime. Discovered stages: {supported}. Select a discovered "
                    "stage or upgrade Server."
                ),
                supported_values=supported_stages,
            )

    async def _require_update_outcome_reads(self, operation: str) -> None:
        info = await self._runtime_discovery(
            operation=operation,
            required_path=_UPDATE_OUTCOME_READS_DISCOVERY_PATH,
        )
        capabilities = info.get("capabilities")
        supported = capabilities.get("update_outcome_reads") if isinstance(capabilities, dict) else None
        if supported is not True:
            raise RuntimeCapabilityUnsupported(
                operation,
                _UPDATE_OUTCOME_READS_DISCOVERY_PATH,
                (
                    f"{operation} is unsupported by this runtime because GET /api/cluster/info "
                    f"does not advertise {_UPDATE_OUTCOME_READS_DISCOVERY_PATH}=true (native "
                    "Server 3.6.0 or later), so an update outcome cannot be read by id. The SDK "
                    "never resubmits an update in place of reading it. Upgrade Server, or retry "
                    "update_workflow() with the update's original request_id, which returns the "
                    "retained receipt instead of admitting another update."
                ),
            )

    async def _require_signal_with_start(self) -> None:
        operation = "Client.signal_with_start"
        info = await self._runtime_discovery(
            operation=operation,
            required_path=_SIGNAL_WITH_START_DISCOVERY_PATH,
        )
        capabilities = info.get("capabilities")
        supported = capabilities.get("signal_with_start") if isinstance(capabilities, dict) else None
        if supported is not True:
            raise RuntimeCapabilityUnsupported(
                operation,
                _SIGNAL_WITH_START_DISCOVERY_PATH,
                (
                    f"{operation} is unsupported by this runtime because GET /api/cluster/info "
                    f"does not advertise {_SIGNAL_WITH_START_DISCOVERY_PATH}=true. Separate "
                    "start_workflow(duplicate_policy='use-existing') and signal_workflow() calls "
                    "are not atomic: the run can close between them and the signal is then refused. "
                    "Upgrade to a native Server that serves signal-with-start."
                ),
            )

    def get_workflow_handle(
        self, workflow_id: str, *, run_id: str | None = None, workflow_type: str = ""
    ) -> WorkflowHandle:
        """Return a :class:`WorkflowHandle` bound to an existing workflow instance.

        Does not round-trip to the server. Pass ``run_id`` to pin the handle to
        a specific run, otherwise the handle resolves to whichever run is
        current at the time each method is called. ``workflow_type`` is
        optional and used only in error messages.
        """
        return WorkflowHandle(self, workflow_id=workflow_id, run_id=run_id, workflow_type=workflow_type)

    def _nexus_target_client(self, target_namespace: str | None) -> Client:
        if target_namespace is not None and not target_namespace.strip():
            raise ValueError("target_namespace must be nonempty")
        if target_namespace is None or target_namespace == self.namespace:
            return self
        self._auth_token(worker=False)
        scoped = copy.copy(self)
        scoped.namespace = target_namespace
        # Share the HTTP pool, never the caller's namespace discovery or
        # provider credentials. The worker keeps using the original client.
        scoped.worker_token = None
        scoped._cluster_info = None
        scoped._observability_capability = False
        scoped._cluster_info_lock = asyncio.Lock()
        scoped._runtime_external_payload_transport_cache = None
        scoped._runtime_external_payload_transport_resolved = False
        scoped._workflow_payload_observers = {}
        scoped._worker_answer_observers = {}
        scoped.external_storage = None
        scoped.external_storage_threshold_bytes = None
        scoped.external_storage_cache = ExternalPayloadCache()
        scoped._avro_json_unavailable = set()
        scoped._avro_json_response_tokens = {}
        return scoped

    async def execute_nexus_operation(
        self,
        endpoint_name: str,
        service_name: str,
        operation_name: str,
        arguments: Sequence[Any] | None = None,
        *,
        mode: str | None = None,
        wait_for: str | None = None,
        wait_timeout_seconds: int | None = None,
        idempotency_key: str | None = None,
        payload_codec: str | None = None,
        caller_namespace: str | None = None,
        target_namespace: str | None = None,
        caller_workflow_instance_id: str | None = None,
        caller_workflow_run_id: str | None = None,
        service_sdk_language: str | None = None,
        artifact_tuple: Mapping[str, Any] | None = None,
        published_artifact_worker_execution: bool | None = None,
        target_workflow_instance_id: str | None = None,
        target_workflow_run_id: str | None = None,
        connection: str | None = None,
        queue: str | None = None,
        business_key: str | None = None,
        labels: Mapping[str, Any] | None = None,
        memo: Mapping[str, Any] | None = None,
        search_attributes: Mapping[str, Any] | None = None,
        duplicate_start_policy: str | None = None,
        raise_on_failure: bool = True,
    ) -> NexusOperationResult:
        """Execute a Nexus service operation through the service-catalog API.

        Workflow code should normally yield
        :meth:`durable_workflow.workflow.WorkflowContext.call_nexus_service`;
        the worker uses this client method to make the single durable
        execute request and records the returned service-call surface into
        workflow history.

        ``target_namespace`` selects the service catalog and its payload
        storage. The caller identity and worker namespace are preserved.
        """
        self._refuse_unprotected_payload_operation()
        execution_client = self._nexus_target_client(target_namespace)
        request_body = nexus_request_payload(
            arguments=list(arguments) if arguments is not None else [],
            payload_codec=payload_codec,
            mode=mode,
            wait_for=wait_for,
            wait_timeout_seconds=wait_timeout_seconds,
            idempotency_key=idempotency_key,
            caller_namespace=caller_namespace or self.namespace,
            caller_workflow_instance_id=caller_workflow_instance_id,
            caller_workflow_run_id=caller_workflow_run_id,
            target_workflow_instance_id=target_workflow_instance_id,
            target_workflow_run_id=target_workflow_run_id,
            connection=connection,
            queue=queue,
            business_key=business_key,
            labels=labels,
            memo=memo,
            search_attributes=search_attributes,
            duplicate_start_policy=duplicate_start_policy,
        )
        path = (
            f"/service-endpoints/{_path_segment(endpoint_name)}"
            f"/services/{_path_segment(service_name)}"
            f"/operations/{_path_segment(operation_name)}/execute"
        )
        context = f"{endpoint_name}/{service_name}/{operation_name}"

        wire_body = request_body
        transport = await execution_client._runtime_external_payload_transport()
        if transport is not None:
            arguments_envelope = await execution_client._externalize_runtime_payloads(
                {"codec": request_body["payload_codec"], "blob": request_body["arguments"]},
                worker=False,
                transport=transport,
                uploaded={},
                slot=("arguments",),
            )
            if "external_payload" in arguments_envelope:
                wire_body = {**request_body, "arguments": arguments_envelope}

        try:
            data = await execution_client._request("POST", path, json=wire_body, context=context)
        except ServerError as exc:
            if exc.status != 409 or not isinstance(exc.body, dict):
                raise
            result = NexusOperationResult.from_response(
                exc.body,
                endpoint_name=endpoint_name,
                service_name=service_name,
                operation_name=operation_name,
                request_payload=request_body,
                target_namespace=target_namespace,
                service_sdk_language=service_sdk_language,
                artifact_tuple=artifact_tuple,
                published_artifact_worker_execution=published_artifact_worker_execution,
            )
            if raise_on_failure:
                raise result.to_failure() from exc
            return result

        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_nexus_operation_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )

        result = NexusOperationResult.from_response(
            data,
            endpoint_name=endpoint_name,
            service_name=service_name,
            operation_name=operation_name,
            request_payload=request_body,
            target_namespace=target_namespace,
            service_sdk_language=service_sdk_language,
            artifact_tuple=artifact_tuple,
            published_artifact_worker_execution=published_artifact_worker_execution,
        )
        if raise_on_failure and result.is_failure:
            raise result.to_failure()
        return result

    # ── Health ─────────────────────────────────────────────────────────
    async def health(self) -> dict[str, Any]:
        """Call the server's ``/api/health`` endpoint and return the JSON response."""
        result = await self._request("GET", "/health")
        if not isinstance(result, dict):
            raise ServerError(
                200,
                {"reason": "invalid_health_response", "message": f"expected JSON object, got {type(result).__name__}"},
            )
        return result

    # ── Namespaces ────────────────────────────────────────────────────
    async def list_namespaces(self) -> NamespaceList:
        """List namespaces visible to the current control-plane identity."""
        data = await self._request("GET", "/namespaces")
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_namespace_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        items = data.get("namespaces", [])
        return NamespaceList(
            namespaces=[
                NamespaceDescription.from_dict(item)
                for item in items
                if isinstance(item, dict)
            ],
        )

    async def describe_namespace(self, name: str) -> NamespaceDescription:
        """Return configuration and status for one namespace."""
        data = await self._request("GET", f"/namespaces/{_path_segment(name)}", context=name)
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_namespace_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return NamespaceDescription.from_dict(data)

    async def create_namespace(
        self,
        name: str,
        *,
        description: str | None = None,
        retention_days: int = 30,
        default_activity_start_to_close_timeout_seconds: int | None | _NamespaceActivityDeadline = (
            _NamespaceActivityDeadline.OMITTED
        ),
        max_workflow_execution_timeout_seconds: int | None | _NamespaceActivityDeadline = (
            _NamespaceActivityDeadline.OMITTED
        ),
        max_workflow_run_timeout_seconds: int | None | _NamespaceActivityDeadline = (
            _NamespaceActivityDeadline.OMITTED
        ),
    ) -> NamespaceDescription:
        """Create a namespace with an optional Native remote activity deadline.

        Pass a positive number of seconds for the default attempt deadline or
        ``None`` to use the Server default of 3,600 seconds (Native 3.35.0+).
        The workflow timeout maxima (Native 3.51.0+) supply an omitted execution
        or run timeout for new starts and clamp a larger one.
        """
        body: dict[str, Any] = {"name": name, "description": description, "retention_days": retention_days}
        if default_activity_start_to_close_timeout_seconds is not _NamespaceActivityDeadline.OMITTED:
            body["default_activity_start_to_close_timeout_seconds"] = default_activity_start_to_close_timeout_seconds
        _workflow_timeout_maxima(body, max_workflow_execution_timeout_seconds, max_workflow_run_timeout_seconds)
        data = await self._request("POST", "/namespaces", json=body, context=name)
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_namespace_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return NamespaceDescription.from_dict(data)

    async def update_namespace(
        self,
        name: str,
        *,
        description: str | None = None,
        retention_days: int | None = None,
        default_activity_start_to_close_timeout_seconds: int | None | _NamespaceActivityDeadline = (
            _NamespaceActivityDeadline.OMITTED
        ),
        max_workflow_execution_timeout_seconds: int | None | _NamespaceActivityDeadline = (
            _NamespaceActivityDeadline.OMITTED
        ),
        max_workflow_run_timeout_seconds: int | None | _NamespaceActivityDeadline = (
            _NamespaceActivityDeadline.OMITTED
        ),
    ) -> NamespaceDescription:
        """Update namespace metadata. Only provided fields are sent.

        Pass a positive number of seconds for the default remote activity
        attempt deadline or ``None`` to restore 3,600 seconds (Native 3.35.0+).
        Each workflow timeout maximum (Native 3.51.0+) is set by a number of
        seconds, cleared by ``None`` and left unchanged when omitted.
        """
        body: dict[str, Any] = {}
        if description is not None:
            body["description"] = description
        if retention_days is not None:
            body["retention_days"] = retention_days
        if default_activity_start_to_close_timeout_seconds is not _NamespaceActivityDeadline.OMITTED:
            body["default_activity_start_to_close_timeout_seconds"] = default_activity_start_to_close_timeout_seconds
        _workflow_timeout_maxima(body, max_workflow_execution_timeout_seconds, max_workflow_run_timeout_seconds)

        data = await self._request("PUT", f"/namespaces/{_path_segment(name)}", json=body, context=name)
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_namespace_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return NamespaceDescription.from_dict(data)

    async def delete_namespace(self, name: str) -> NamespaceDescription:
        """Delete a namespace through the server lifecycle surface."""
        data = await self._request("DELETE", f"/namespaces/{_path_segment(name)}", context=name)
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_namespace_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return NamespaceDescription.from_dict(data)

    async def set_namespace_external_storage(
        self,
        name: str | None = None,
        *,
        driver: str,
        enabled: bool = True,
        threshold_bytes: int | None = None,
        config: dict[str, Any] | None = None,
        namespace: str | None = None,
    ) -> NamespaceDescription:
        """Configure external payload storage for a namespace.

        Native stores external payloads only with the ``local`` driver, and
        from its ``config`` keeps only ``uri`` (a ``file://`` root on the
        Server's host), for example
        ``driver="local", config={"uri": "file:///var/lib/durable-workflow/payloads/billing"}``.
        Without a ``uri`` it uses its default directory for the namespace.

        ``driver`` and ``config`` are sent as given, not checked here, so the
        same call works against a runtime that accepts other drivers. Native
        refuses any other driver with ``422
        development_external_storage_driver_unqualified``, raised as
        :class:`~durable_workflow.errors.InvalidArgument`.

        The first positional argument is the namespace ``name``, matching
        :meth:`describe_namespace`, :meth:`create_namespace`, and
        :meth:`update_namespace`. The ``namespace=`` keyword is accepted as a
        deprecated alias from the 0.4.0 release and emits a
        :class:`DeprecationWarning`; it will be removed in a future release.
        """
        name = _resolve_namespace_name(
            name, namespace, method="set_namespace_external_storage"
        )
        body: dict[str, Any] = {
            "driver": driver,
            "enabled": enabled,
        }
        if threshold_bytes is not None:
            body["threshold_bytes"] = threshold_bytes
        if config is not None:
            body["config"] = config

        data = await self._request(
            "PUT",
            f"/namespaces/{_path_segment(name)}/external-storage",
            json=body,
            context=name,
        )
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_namespace_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return NamespaceDescription.from_dict(data)

    async def test_external_storage(
        self,
        *,
        driver: str | None = None,
        small_payload_bytes: int | None = None,
        large_payload_bytes: int | None = None,
    ) -> StorageTestResult:
        """Ask the server to verify its configured external payload storage.

        The Server writes, reads back and deletes a small and a large payload
        with the namespace's configured driver. ``driver`` names the driver to
        check and must match the configured one. Native checks only
        ``local``; any other driver is refused with ``422
        storage_driver_unavailable``, raised as
        :class:`~durable_workflow.errors.InvalidArgument`. As with
        :meth:`set_namespace_external_storage`, ``driver`` is sent as given.
        """
        body: dict[str, Any] = {}
        if small_payload_bytes is not None:
            body["small_payload_bytes"] = small_payload_bytes
        if large_payload_bytes is not None:
            body["large_payload_bytes"] = large_payload_bytes
        if driver is not None:
            body["driver"] = driver

        data = await self._request("POST", "/storage/test", json=body, context=driver or "storage")
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_storage_test_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return StorageTestResult.from_dict(data)

    # ── System maintenance ────────────────────────────────────────────
    async def repair_status(self) -> dict[str, Any]:
        """Return the current task repair policy and candidate snapshot.

        Mirrors ``dw system:repair-status``. Operator surface; the caller
        must be authenticated with admin scope.
        """
        data = await self._request("GET", "/system/repair", context="repair_status")
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_repair_status_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return data

    async def repair_pass(
        self,
        *,
        run_ids: list[str] | None = None,
        instance_id: str | None = None,
    ) -> dict[str, Any]:
        """Run one task repair sweep on the server.

        Mirrors ``dw system:repair-pass``. Without filters the server runs
        a full-scope pass; pass ``run_ids`` or ``instance_id`` to narrow
        the sweep. Operator surface; requires admin scope.
        """
        body: dict[str, Any] = {}
        if run_ids:
            body["run_ids"] = list(run_ids)
        if instance_id is not None:
            body["instance_id"] = instance_id

        data = await self._request("POST", "/system/repair/pass", json=body, context="repair_pass")
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_repair_pass_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return data

    async def retention_status(self) -> dict[str, Any]:
        """Return history-retention diagnostics for the current namespace.

        Mirrors ``dw system:retention-status``. The response reports the
        namespace retention window, the cutoff, and the run IDs currently
        eligible for pruning up to the server's scan limit. Operator
        surface; requires admin scope.
        """
        data = await self._request("GET", "/system/retention", context="retention_status")
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_retention_status_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return data

    async def retention_pass(
        self,
        *,
        run_ids: list[str] | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """Run one history-retention enforcement sweep on the server.

        Mirrors ``dw system:retention-pass``. Without filters the server
        prunes expired terminal runs from the namespace up to its scan
        limit; pass ``run_ids`` to narrow the sweep or ``limit`` to bound
        how many runs a single pass processes. Operator surface; requires
        admin scope.
        """
        body: dict[str, Any] = {}
        if run_ids:
            body["run_ids"] = list(run_ids)
        if limit is not None:
            body["limit"] = limit

        data = await self._request("POST", "/system/retention/pass", json=body, context="retention_pass")
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_retention_pass_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return data

    async def activity_timeout_status(self) -> dict[str, Any]:
        """Return activity-timeout diagnostics for the current namespace.

        Mirrors ``dw system:activity-timeout-status``. The response lists
        activity execution IDs that have passed their start-to-close or
        schedule-to-close deadline and are eligible for forced timeout.
        Operator surface; requires admin scope.
        """
        data = await self._request(
            "GET", "/system/activity-timeouts", context="activity_timeout_status"
        )
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_activity_timeout_status_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return data

    async def activity_timeout_pass(
        self,
        *,
        execution_ids: list[str] | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """Run one activity-timeout enforcement sweep on the server.

        Mirrors ``dw system:activity-timeout-pass``. Without filters the
        server enforces timeouts for any expired activity executions up
        to its scan limit; pass ``execution_ids`` to narrow the sweep or
        ``limit`` to bound how many executions a single pass processes.
        Operator surface; requires admin scope.
        """
        body: dict[str, Any] = {}
        if execution_ids:
            body["execution_ids"] = list(execution_ids)
        if limit is not None:
            body["limit"] = limit

        data = await self._request(
            "POST",
            "/system/activity-timeouts/pass",
            json=body,
            context="activity_timeout_pass",
        )
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_activity_timeout_pass_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return data

    # ── Task queues ────────────────────────────────────────────────────
    async def list_task_queues(self) -> TaskQueueList:
        """List task queues with server-side admission status.

        Admission data describes server budgets and observed backlog. Worker
        constructor limits remain local semaphores that are advertised during
        registration.
        """
        data = await self._request("GET", "/task-queues")
        items = data.get("task_queues", []) if isinstance(data, dict) else []
        return TaskQueueList(
            namespace=data.get("namespace") if isinstance(data, dict) else None,
            task_queues=[
                TaskQueueDescription.from_dict(item)
                for item in items
                if isinstance(item, dict)
            ],
        )

    async def workflow_version_usage(
        self,
        workflow_type: str,
        change_id: str,
        min_version: int,
        *,
        state: VersionUsageState | None = None,
        limit: int = _version_usage.DEFAULT_LIMIT,
        cursor: str | None = None,
    ) -> WorkflowVersionUsagePage:
        """Read one page of open-run version decisions for a proposed minimum version.

        For ``workflow_type`` and the change ID passed to
        :meth:`~durable_workflow.workflow.WorkflowContext.get_version` or
        ``patched``, the page counts the open runs that recorded a version
        below ``min_version`` (``legacy``: they still need an older branch),
        at or above it (``current``), or no usable decision (``unknown``,
        with ``unknown_reason`` ``marker_absent``, ``history_unavailable``
        or ``history_invalid``). Keep a branch while any run is legacy or
        unknown. ``counts`` cover every state; ``state`` filters only
        ``runs``, which come in run-ID order, at most ``limit`` (1 to 200,
        default 50) per page. While ``has_more`` is true, pass
        ``next_cursor`` back as ``cursor`` with the same filters.

        Each page is a live observation, not a snapshot or a deployment
        fence: runs that start, close or record a decision between pages
        change the counts. It needs a Server that advertises
        ``workflow_version_usage`` (native Server) and an operator or admin
        token. The PHP and Go clients have the same read.

        Raises :class:`ValueError` for a blank or oversized type or change
        ID, a minimum outside 32 bits, an unknown state, a limit outside 1 to
        200 or an empty cursor, before any request;
        :class:`~durable_workflow.errors.RuntimeCapabilityUnsupported` when
        the Server doesn't advertise the capability; and
        :class:`~durable_workflow.errors.InvalidVersionUsageResponse` when the
        answer doesn't match the query or doesn't hold together. A cursor the
        Server doesn't accept for this query is its HTTP 422.
        """
        _version_usage.validate_query(workflow_type, change_id, min_version, state, limit, cursor)
        operation = "Client.workflow_version_usage"
        required_path = f"capabilities.{_version_usage.CAPABILITY}"
        info = await self._runtime_discovery(operation=operation, required_path=required_path)
        capabilities = info.get("capabilities")
        if not isinstance(capabilities, dict) or capabilities.get(_version_usage.CAPABILITY) is not True:
            raise RuntimeCapabilityUnsupported(
                operation,
                required_path,
                (
                    f"{operation} is unsupported by this runtime because GET /api/cluster/info "
                    f"does not advertise {required_path}=true. Use a native Server that serves "
                    "workflow version usage."
                ),
            )
        query: dict[str, Any] = {
            "workflow_type": workflow_type, "change_id": change_id, "min_version": min_version, "limit": limit,
        }
        if state is not None:
            query["state"] = state
        if cursor is not None:
            query["cursor"] = cursor
        data = await self._request(
            "GET", f"/workflow-version-usage?{urlencode(query, quote_via=quote)}",
        )
        return _version_usage.read_page(
            data, namespace=self.namespace, workflow_type=workflow_type, change_id=change_id,
            min_version=min_version, state=state, limit=limit, cursor=cursor,
        )

    async def describe_task_queue(self, name: str) -> TaskQueueDescription:
        """Return backlog, poller, lease, and admission detail for ``name``."""
        data = await self._request("GET", f"/task-queues/{_path_segment(name)}", context=name)
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_task_queue_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return TaskQueueDescription.from_dict(data)

    async def list_task_queue_build_ids(self, task_queue: str) -> TaskQueueBuildIdRollout:
        """Return the build-id rollout snapshot for ``task_queue``.

        Use this before draining or removing an older build to confirm which
        build cohorts can still claim work on the queue. Unversioned workers
        are grouped under a cohort whose ``build_id`` is ``None``.
        """
        data = await self._request(
            "GET",
            f"/task-queues/{_path_segment(task_queue)}/build-ids",
            context=task_queue,
        )
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_task_queue_build_ids_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return TaskQueueBuildIdRollout.from_dict(data)

    async def drain_task_queue_build_id(
        self,
        task_queue: str,
        build_id: str | None,
    ) -> TaskQueueBuildIdRolloutState:
        """Mark a build-id cohort as draining so it stops claiming new tasks.

        Workers registered under ``build_id`` keep running their in-flight
        work but are blocked from claiming fresh tasks, and future workers
        that heartbeat under the same ``build_id`` land as draining too.
        Pass ``None`` to drain the unversioned cohort (workers registered
        without a build identifier). Idempotent: repeated drains do not
        shift the recorded ``drained_at`` timestamp.
        """
        return await self._mutate_task_queue_build_id_rollout(
            task_queue,
            build_id,
            action="drain",
        )

    async def promote_task_queue_build_id(
        self,
        task_queue: str,
        build_id: str | None,
    ) -> TaskQueueBuildIdRolloutState:
        """Select a build-id cohort for fresh workflow starts on a task queue.

        New workflow starts pin to ``build_id`` after promotion. Existing
        workflow runs keep their stamped compatibility marker and continue
        routing only to compatible workers. Pass ``None`` to promote the
        unversioned cohort.
        """
        return await self._mutate_task_queue_build_id_rollout(
            task_queue,
            build_id,
            action="promote",
        )

    async def resume_task_queue_build_id(
        self,
        task_queue: str,
        build_id: str | None,
    ) -> TaskQueueBuildIdRolloutState:
        """Revert a previous drain so a build-id cohort can claim work again.

        Resuming clears both ``drain_intent`` and ``drained_at`` for the
        cohort and flips any still-running workers back to ``active``.
        Pass ``None`` to resume the unversioned cohort. Idempotent:
        resuming an already-active cohort is a no-op.
        """
        return await self._mutate_task_queue_build_id_rollout(
            task_queue,
            build_id,
            action="resume",
        )

    async def _mutate_task_queue_build_id_rollout(
        self,
        task_queue: str,
        build_id: str | None,
        *,
        action: str,
    ) -> TaskQueueBuildIdRolloutState:
        data = await self._request(
            "POST",
            f"/task-queues/{_path_segment(task_queue)}/build-ids/{action}",
            json={"build_id": build_id},
            context=task_queue,
        )
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": f"invalid_task_queue_build_id_{action}_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return TaskQueueBuildIdRolloutState.from_dict(data)

    # ── Search attributes ─────────────────────────────────────────────
    async def list_search_attributes(self) -> SearchAttributeList:
        """List system and custom search attribute definitions for this namespace."""
        data = await self._request("GET", "/search-attributes")
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_search_attribute_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return SearchAttributeList.from_dict(data)

    async def create_search_attribute(self, name: str, attribute_type: str) -> dict[str, Any]:
        """Register a custom search attribute and return the server response."""
        data = await self._request(
            "POST",
            "/search-attributes",
            json={"name": name, "type": attribute_type},
            context=name,
        )
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_search_attribute_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return data

    async def delete_search_attribute(self, name: str) -> dict[str, Any]:
        """Remove a custom search attribute and return the server response."""
        data = await self._request("DELETE", f"/search-attributes/{_path_segment(name)}", context=name)
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_search_attribute_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return data

    # ── Workers ───────────────────────────────────────────────────────
    async def list_workers(
        self,
        *,
        task_queue: str | None = None,
        status: str | None = None,
    ) -> WorkerList:
        """List registered workers in the current namespace."""
        params: dict[str, str] = {}
        if task_queue is not None:
            params["task_queue"] = task_queue
        if status is not None:
            params["status"] = status

        path = "/workers"
        if params:
            path = f"{path}?{urlencode(params)}"

        data = await self._request("GET", path)
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_worker_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        items = data.get("workers", [])

        return WorkerList(
            namespace=data.get("namespace"),
            workers=[
                WorkerDescription.from_dict(item)
                for item in items
                if isinstance(item, dict)
            ],
            stale_after_seconds=(
                int(data["stale_after_seconds"])
                if isinstance(data.get("stale_after_seconds"), int)
                else None
            ),
        )

    async def describe_worker(self, worker_id: str) -> WorkerDescription:
        """Return runtime, capacity, heartbeat, and type support for one worker."""
        data = await self._request("GET", f"/workers/{_path_segment(worker_id)}", context=worker_id)
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_worker_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return WorkerDescription.from_dict(data, worker_id=worker_id)

    async def deregister_worker(self, worker_id: str) -> dict[str, Any]:
        """Remove a stale or retired worker from the server roster."""
        self._continue_as_new_target_workers.discard((self.namespace, worker_id))
        data = await self._request("DELETE", f"/workers/{_path_segment(worker_id)}", context=worker_id)
        if not isinstance(data, dict):
            raise ServerError(
                200,
                {
                    "reason": "invalid_worker_response",
                    "message": f"expected JSON object, got {type(data).__name__}",
                },
            )
        return data

    # ── Workflows ──────────────────────────────────────────────────────
    async def start_workflow(
        self,
        *,
        workflow_type: str,
        task_queue: str,
        workflow_id: str,
        input: list[Any] | None = None,
        execution_timeout_seconds: int | None = None,
        run_timeout_seconds: int | None = None,
        duplicate_policy: str | None = None,
        memo: dict[str, Any] | None = None,
        search_attributes: dict[str, Any] | None = None,
        priority: int | None = None,
        fairness_key: str | None = None,
        fairness_weight: int | None = None,
        build_id: str | None = None,
        compatibility: str | None = None,
        timeout_cleanup_seconds: int | None = None,
    ) -> WorkflowHandle:
        """Start a new workflow instance and return a handle bound to it.

        ``workflow_type`` is the language-neutral type key registered via
        :func:`durable_workflow.workflow.defn`. ``task_queue`` selects which
        worker pool picks up the workflow. ``workflow_id`` is the
        caller-supplied instance ID. The PHP Server start contract accepts
        ``duplicate_policy="fail"`` (also the default when omitted) or
        ``"use-existing"``. ``fail`` raises :class:`WorkflowAlreadyStarted`
        if the ID already exists. ``use-existing`` returns the original run
        only while it is pending, running or waiting. Both policies reject
        a closed instance. Neither replaces a run or changes its input or
        deadlines. Use a new workflow ID for a new independent execution.

        The SDK forwards the policy unchanged. ``reject``, ``allow`` and
        ``terminate_existing`` are not supported wire values. A resource-keyed
        workflow ID coordinates start admission; it does not revoke work
        already running in an external system.

        ``input`` is a list of positional arguments passed to the workflow's
        ``run`` method; the SDK encodes the list with the default payload
        codec (Avro). ``execution_timeout_seconds`` covers the entire workflow
        execution across all runs (including continue-as-new), while
        ``run_timeout_seconds`` applies to this single run only. Both default
        to ``None`` and are omitted from the request. A Server with configured
        namespace time limits can still set the effective deadlines.

        ``memo`` and ``search_attributes`` attach operator-facing metadata to
        the instance; see the main docs site for the key/value rules.

        ``priority`` is an integer in the range ``0..9`` (lower numbers run
        first when workers on a shared task queue are saturated; default
        ``5``). ``fairness_key`` tags the workload class — typically a
        tenant id, team name, or workflow type — so dispatch on a shared
        task queue can be rebalanced across declared classes under
        contention; tasks without a key share one class. ``fairness_weight``
        (``1..1000``, default ``1``) lets a class take a proportionally
        larger share of dispatch slots versus other classes on the same
        queue.

        ``build_id`` pins the new run to a specific worker build when
        multiple worker versions share a task queue. ``compatibility`` is an
        alias accepted by the server for SDK-neutral callers; when both are
        provided, the server gives ``build_id`` precedence.

        ``timeout_cleanup_seconds`` reserves the last part of the run's
        timeout for cleanup written in the workflow. When the execution or run
        timeout is that close, the Server raises
        :class:`~durable_workflow.errors.WorkflowTimeoutCleanupRequested` in
        workflow code instead of closing the run at once; the workflow runs
        its cleanup and re-raises, and the run still closes as timed out. It
        is a whole number of seconds from 1 to 86,400, needs an execution or
        run timeout, and must be shorter than each one that is set; anything
        else raises :class:`ValueError` before a request. It is sent only
        when set. If no live worker on ``task_queue`` advertises timeout
        cleanup (a worker with ``cooperative_cancellation`` enabled does),
        the Server starts nothing and the call raises
        :class:`~durable_workflow.errors.TimeoutCleanupNotSupported` naming
        the queue.
        """
        _timeout_cleanup.validate_allowance(
            timeout_cleanup_seconds,
            execution_timeout_seconds=execution_timeout_seconds,
            run_timeout_seconds=run_timeout_seconds,
        )
        body: dict[str, Any] = {
            "workflow_id": workflow_id,
            "workflow_type": workflow_type,
            "task_queue": task_queue,
            "input": self._payload_envelope(
                input if input is not None else [],
                kind="workflow_input",
                workflow_id=workflow_id,
                task_queue=task_queue,
            ),
        }
        if execution_timeout_seconds is not None:
            body["execution_timeout_seconds"] = execution_timeout_seconds
        if run_timeout_seconds is not None:
            body["run_timeout_seconds"] = run_timeout_seconds
        if duplicate_policy is not None:
            body["duplicate_policy"] = duplicate_policy
        if memo is not None:
            body["memo"] = memo
        if search_attributes is not None:
            self._warn_json_payload_size(
                search_attributes,
                kind="search_attributes",
                workflow_id=workflow_id,
                task_queue=task_queue,
            )
            body["search_attributes"] = search_attributes
        if priority is not None:
            body["priority"] = priority
        if fairness_key is not None:
            body["fairness_key"] = fairness_key
        if fairness_weight is not None:
            body["fairness_weight"] = fairness_weight
        if build_id is not None:
            body["build_id"] = build_id
        if compatibility is not None:
            body["compatibility"] = compatibility
        if timeout_cleanup_seconds is not None:
            body["timeout_cleanup_seconds"] = timeout_cleanup_seconds
        try:
            data = await self._request(
                "POST", "/workflows", json=self._with_observability_context(body), context=workflow_id,
                protected_payload_slots=(("input",),),
            )
        except TimeoutCleanupNotSupported as exc:
            _requested_queue_refusal(exc, task_queue)
            raise
        return WorkflowHandle(
            self,
            workflow_id=data["workflow_id"],
            run_id=data.get("run_id"),
            workflow_type=data["workflow_type"],
        )

    async def describe_workflow(self, workflow_id: str) -> WorkflowExecution:
        """Return the server's current view of a workflow instance.

        Resolves to the newest durable run in the instance's chain (including
        any continue-as-new runs). Decodes the recorded ``input`` and
        ``output`` envelopes when present.
        """
        return await self._describe_workflow_execution(workflow_id)

    async def _describe_workflow_execution(
        self, workflow_id: str, run_id: str | None = None,
    ) -> WorkflowExecution:
        path = f"/workflows/{_path_segment(workflow_id)}"
        if run_id is not None:
            path += f"/runs/{_path_segment(run_id)}"
        data = await self._request("GET", path, context=workflow_id)
        input_val = data.get("input")
        output_val = data.get("output")
        output_from_envelope = False
        if self._payload_protection is not None:
            self._validate_payload_response_namespace(data)
            input_val = self._open_workflow_description_payload(data, "input", "workflow_input")
            output_val = self._open_workflow_description_payload(data, "output", "workflow_result")
            output_from_envelope = data.get("output_envelope") is not None
        else:
            envelopes = [
                (field, data[f"{field}_envelope"])
                for field in ("input", "output") if data.get(f"{field}_envelope")
            ]
            if envelopes:
                decoded = serializer.decode_envelopes(
                    [envelope for _, envelope in envelopes],
                    external_storage=self.external_storage,
                    external_storage_cache=self.external_storage_cache,
                )
                for (field_name, _), value in zip(envelopes, decoded, strict=True):
                    if field_name == "input":
                        input_val = value
                    else:
                        output_val = value
                        output_from_envelope = True
        execution = WorkflowExecution(
            workflow_id=data.get("workflow_id", workflow_id),
            run_id=data.get("run_id"),
            workflow_type=data.get("workflow_type", ""),
            status=data.get("status"),
            namespace=data.get("namespace"),
            task_queue=data.get("task_queue"),
            input=input_val,
            output=output_val,
            payload_codec=data.get("payload_codec"),
            memo=data.get("memo") if isinstance(data.get("memo"), dict) else None,
            search_attributes=(
                data.get("search_attributes") if isinstance(data.get("search_attributes"), dict) else None
            ),
        )
        execution._output_from_envelope = output_from_envelope
        return execution

    def _open_workflow_description_payload(
        self, response: Mapping[str, Any], field: str, kind: BoundaryKind,
    ) -> Any:
        envelope = response.get(f"{field}_envelope")
        if envelope is None:
            if response.get(field) is not None:
                raise PayloadProtectionError("payload_protection_required")
            return None
        if not isinstance(envelope, dict):
            raise PayloadProtectionError("payload_envelope_unsupported")
        return serializer.decode_envelope(
            envelope,
            external_storage=self.external_storage,
            external_storage_cache=self.external_storage_cache,
            protection=self._bind_payload_protection(kind),
        )

    async def list_workflows(
        self,
        *,
        workflow_type: str | None = None,
        status: str | None = None,
        query: str | None = None,
        page_size: int | None = None,
        next_page_token: str | None = None,
    ) -> WorkflowList:
        """Page through workflow instances, optionally filtered by type, status, or query string.

        Pass the returned :attr:`WorkflowList.next_page_token` as
        ``next_page_token`` on the next call to fetch the following page; the
        token is ``None`` when there are no more pages.
        """
        params: dict[str, str] = {}
        if workflow_type is not None:
            params["workflow_type"] = workflow_type
        if status is not None:
            params["status"] = status
        if query is not None:
            params["query"] = query
        if page_size is not None:
            params["page_size"] = str(page_size)
        if next_page_token is not None:
            params["next_page_token"] = next_page_token

        qs = urlencode(params)
        path = f"/workflows?{qs}" if qs else "/workflows"
        data = await self._request("GET", path)
        items = data.get("workflows", [])
        executions = [
            WorkflowExecution(
                workflow_id=item.get("workflow_id", ""),
                run_id=item.get("run_id"),
                workflow_type=item.get("workflow_type", ""),
                status=item.get("status"),
                namespace=item.get("namespace"),
                task_queue=item.get("task_queue"),
                payload_codec=item.get("payload_codec"),
                memo=item.get("memo") if isinstance(item.get("memo"), dict) else None,
                search_attributes=(
                    item.get("search_attributes") if isinstance(item.get("search_attributes"), dict) else None
                ),
            )
            for item in items
        ]
        return WorkflowList(
            executions=executions,
            next_page_token=data.get("next_page_token"),
        )

    async def iter_workflows(
        self,
        *,
        workflow_type: str | None = None,
        status: str | None = None,
        query: str | None = None,
        page_size: int | None = None,
        next_page_token: str | None = None,
    ) -> AsyncIterator[WorkflowExecution]:
        """Yield workflow list results lazily, retaining no previous pages.

        Filters and namespace stay fixed across pages. An empty page with a
        continuation is followed; missing/empty continuation ends iteration.
        Cancellation, malformed/cyclic continuations and HTTP errors propagate,
        possibly after earlier results have been yielded. This is a traversal
        of Server pages, not a snapshot of concurrently changing workflows.
        """
        tokens = _PageTokens(next_page_token)
        namespace = self.namespace
        while True:
            if self.namespace != namespace:
                raise RuntimeError("client namespace changed during pagination")
            page = await self.list_workflows(
                workflow_type=workflow_type, status=status, query=query, page_size=page_size,
                next_page_token=tokens.current,
            )
            more = tokens.advance(page.next_page_token)
            for execution in page.executions:
                yield execution
            del page
            if not more:
                return

    async def get_history(
        self,
        workflow_id: str,
        run_id: str,
        *,
        page_size: int | None = None,
        next_page_token: str | None = None,
    ) -> Any:
        """Fetch one history page; pass its opaque next_page_token for the next page."""
        params: dict[str, str] = {}
        if page_size is not None:
            params["page_size"] = str(page_size)
        if next_page_token is not None:
            params["next_page_token"] = next_page_token
        query = urlencode(params)
        path = f"/workflows/{_path_segment(workflow_id)}/runs/{_path_segment(run_id)}/history"
        if query:
            path += f"?{query}"
        return await self._request(
            "GET", path, context=workflow_id
        )

    async def iter_history(
        self,
        workflow_id: str,
        run_id: str,
        *,
        page_size: int | None = None,
        next_page_token: str | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Yield run-history events in Server order, fetching one page at a time.

        Workflow/run/namespace identity and page size stay fixed. Stopping the
        iterator fetches no subsequent page. Empty continued pages are followed;
        malformed/cyclic continuations and HTTP errors propagate rather than
        appearing as a complete history. Already yielded events are not undone.
        """
        tokens = _PageTokens(next_page_token)
        namespace = self.namespace
        while True:
            if self.namespace != namespace:
                raise RuntimeError("client namespace changed during pagination")
            page = await self.get_history(
                workflow_id, run_id, page_size=page_size, next_page_token=tokens.current,
            )
            if (not isinstance(page, dict) or not isinstance(page.get("events"), list)
                    or any(not isinstance(event, dict) for event in page["events"])):
                raise RuntimeError("history pagination returned invalid events")
            more = tokens.advance(page.get("next_page_token"))
            for event in page["events"]:
                yield event
            del page
            if not more:
                return

    async def export_history(self, workflow_id: str, run_id: str, *, schema_version: int | None = None) -> Any:
        """Export one run's history. Request revision 3 to include recorded task turns.

        A run that retains activity failure causes is exported only as the
        portable envelope; this raises :class:`PortableHistoryExportRequired`
        for it. Use :meth:`export_portable_history` instead.
        """
        path = f"/workflows/{_path_segment(workflow_id)}/runs/{_path_segment(run_id)}/history/export"
        if schema_version is None:
            return await self._request("GET", path, context=workflow_id)
        if type(schema_version) is not int or schema_version not in (2, TRACKED_BUNDLE_SCHEMA_VERSION):
            raise ValueError("History export schema_version must be 2 or 3")
        bundle = await self._request("GET", f"{path}?schema_version={schema_version}", context=workflow_id)
        version = bundle.get("schema_version") if isinstance(bundle, dict) else None
        if type(version) is not int or version != schema_version:
            raise DurableWorkflowError(f"Server did not return history export schema version {schema_version}")
        return bundle

    async def export_portable_history(
        self, workflow_id: str, run_id: str, *, signing_key: str | None = None,
    ) -> dict[str, Any]:
        """Export one run as a verified revision-1 portable history envelope.

        Requests ``durable-workflow.portable.history-export`` revision 1, which
        carries retained activity failure causes, and verifies the envelope's
        four members and its outer integrity checksum (and signature, when
        present or when ``signing_key`` is given) before returning it. Pass the
        result unchanged to :meth:`Replayer.replay` or a Server import.
        """
        path = f"/workflows/{_path_segment(workflow_id)}/runs/{_path_segment(run_id)}/history/export"
        envelope = await self._request(
            "GET", f"{path}?schema={PORTABLE_BUNDLE_SCHEMA}&schema_version=1", context=workflow_id,
        )
        try:
            body = verified_portable_envelope_body(envelope, signing_key)
        except ValueError as error:
            raise DurableWorkflowError(f"Server returned an invalid portable history envelope: {error}") from error
        workflow = body.get("workflow")
        if not isinstance(workflow, dict) or workflow.get("run_id") != run_id:
            raise DurableWorkflowError("Server returned a portable history envelope for another run")
        return dict(envelope)

    async def list_workflow_runs(self, workflow_id: str) -> WorkflowRunList:
        """List all durable runs in one workflow execution chain, oldest first."""
        data = await self._request("GET", f"/workflows/{_path_segment(workflow_id)}/runs", context=workflow_id)
        runs = [
            WorkflowRun.from_dict(item, workflow_id=data.get("workflow_id", workflow_id))
            for item in data.get("runs", [])
        ]
        return WorkflowRunList(
            workflow_id=data.get("workflow_id", workflow_id),
            run_count=data.get("run_count", len(runs)),
            runs=runs,
        )

    async def get_run_activities(self, workflow_id: str, run_id: str) -> WorkflowActivityList:
        """Read typed activity/attempt metadata for this namespace and exact run.

        Missing optional metadata stays None. Diagnostic/unsupported states and
        unknown future status strings are preserved; this visibility snapshot
        does not grant attempt authority. Payloads are not fetched or decoded.
        """
        data = await self._request(
            "GET", f"/workflows/{_path_segment(workflow_id)}/runs/{_path_segment(run_id)}/activities",
            context=workflow_id,
        )
        if (not isinstance(data, dict) or data.get("workflow_id") != workflow_id
                or data.get("run_id") != run_id):
            raise RuntimeError("run activity response changed workflow/run identity")
        items = _run_activity_items(data, "activities", dict)
        if items is None:
            raise RuntimeError("run activity response omitted activities")
        return WorkflowActivityList(workflow_id, run_id, [WorkflowActivity.from_dict(item) for item in items])

    async def describe_workflow_run(self, workflow_id: str, run_id: str) -> WorkflowRun:
        """Return detailed status, payload, and actionability for one specific workflow run."""
        data = await self._request(
            "GET", f"/workflows/{_path_segment(workflow_id)}/runs/{_path_segment(run_id)}", context=workflow_id,
        )
        return WorkflowRun.from_dict(data, workflow_id=workflow_id, run_id=run_id)

    @staticmethod
    def _workflow_stream_path(workflow_id: str, run_id: str, stream_name: str | None = None) -> str:
        path = (
            f"/workflows/{_path_segment(workflow_id)}/runs/"
            f"{_path_segment(run_id)}/streams"
        )
        if stream_name is not None:
            path += f"/{_path_segment(stream_name)}"
        return path

    async def list_workflow_streams(
        self,
        workflow_id: str,
        run_id: str,
    ) -> list[WorkflowStreamDescription]:
        """List every service-mode output stream for one workflow run."""
        data = await self._request(
            "GET",
            self._workflow_stream_path(workflow_id, run_id),
            context=workflow_id,
        )
        response_workflow_id = str(data.get("workflow_id", workflow_id))
        response_run_id = str(data.get("workflow_run_id", run_id))
        return [
            WorkflowStreamDescription.from_dict(
                stream,
                workflow_id=response_workflow_id,
                run_id=response_run_id,
            )
            for stream in data.get("streams", [])
            if isinstance(stream, Mapping)
        ]

    async def describe_workflow_stream(
        self,
        workflow_id: str,
        run_id: str,
        stream_name: str,
    ) -> WorkflowStreamDescription:
        """Describe lifecycle, offsets, and pending count for one output stream."""
        data = await self._request(
            "GET",
            self._workflow_stream_path(workflow_id, run_id, stream_name),
            context=workflow_id,
        )
        stream = data.get("stream", data)
        if not isinstance(stream, Mapping):
            raise ValueError("workflow stream response must contain a stream object")
        return WorkflowStreamDescription.from_dict(
            stream,
            workflow_id=str(data.get("workflow_id", workflow_id)),
            run_id=str(data.get("workflow_run_id", run_id)),
        )

    async def subscribe_workflow_stream(
        self,
        workflow_id: str,
        run_id: str,
        stream_name: str,
        *,
        from_offset: int = 0,
        max_items: int = 100,
        wait_seconds: int = 0,
        cancel_event: asyncio.Event | None = None,
    ) -> WorkflowStreamPage:
        """Read a page from ``from_offset`` with bounded long polling.

        Delivery is at least once. Persist ``next_offset`` only after the
        page's effects are durable, and process redelivered items idempotently.
        Cancelling this coroutine, or setting ``cancel_event``, aborts the
        outstanding HTTP request.
        """
        self._refuse_unprotected_payload_operation()
        if from_offset < 0:
            raise ValueError("from_offset must be non-negative")
        if not 1 <= max_items <= 500:
            raise ValueError("max_items must be between 1 and 500")
        if not 0 <= wait_seconds <= 60:
            raise ValueError("wait_seconds must be between 0 and 60")

        query = urlencode(
            {
                "from": from_offset,
                "max_items": max_items,
                "wait_seconds": wait_seconds,
            }
        )
        path = f"{self._workflow_stream_path(workflow_id, run_id, stream_name)}/items?{query}"
        request_task = asyncio.create_task(
            self._request(
                "GET",
                path,
                timeout=max(float(wait_seconds) + _WORKER_POLL_HTTP_TIMEOUT_GRACE_SECONDS, 5.0),
                context=workflow_id,
            )
        )
        cancel_task: asyncio.Task[bool] | None = None
        try:
            if cancel_event is None:
                data = await request_task
            else:
                cancel_task = asyncio.create_task(cancel_event.wait())
                done, _ = await asyncio.wait(
                    {request_task, cancel_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if cancel_task in done:
                    request_task.cancel()
                    await asyncio.gather(request_task, return_exceptions=True)
                    raise asyncio.CancelledError
                data = await request_task
        finally:
            if not request_task.done():
                request_task.cancel()
                await asyncio.gather(request_task, return_exceptions=True)
            if cancel_task is not None:
                cancel_task.cancel()
                await asyncio.gather(cancel_task, return_exceptions=True)

        stream_data = data.get("stream")
        if not isinstance(stream_data, Mapping):
            raise ValueError("workflow stream response must contain a stream object")
        response_workflow_id = str(data.get("workflow_id", workflow_id))
        response_run_id = str(data.get("workflow_run_id", run_id))
        stream = WorkflowStreamDescription.from_dict(
            stream_data,
            workflow_id=response_workflow_id,
            run_id=response_run_id,
        )
        items: list[WorkflowStreamItem] = []
        for raw_item in data.get("items", []):
            if not isinstance(raw_item, Mapping):
                continue
            envelope = raw_item.get("payload")
            payload = envelope
            payload_reference = raw_item.get("payload_reference")
            if isinstance(envelope, Mapping) and (
                "blob" in envelope or "external_storage" in envelope
            ):
                if "external_storage" not in envelope or self.external_storage is not None:
                    payload = serializer.decode_envelope(
                        envelope,
                        external_storage=self.external_storage,
                        external_storage_cache=self.external_storage_cache,
                    )
                else:
                    payload = None
                external_reference = envelope.get("external_storage")
                if payload_reference is None and isinstance(external_reference, Mapping):
                    payload_reference = external_reference.get("uri")
            items.append(
                WorkflowStreamItem(
                    offset=int(raw_item.get("offset", 0)),
                    payload=payload,
                    payload_envelope=envelope if isinstance(envelope, Mapping) else None,
                    payload_reference=(
                        str(payload_reference) if payload_reference is not None else None
                    ),
                    payload_codec=raw_item.get("payload_codec"),
                    idempotency_key=raw_item.get("idempotency_key"),
                    item_type=raw_item.get("item_type"),
                    content_type=raw_item.get("content_type"),
                    origin=raw_item.get("origin"),
                    origin_reference=raw_item.get("origin_reference"),
                    emitted_at=raw_item.get("emitted_at"),
                    raw=dict(raw_item),
                )
            )
        return WorkflowStreamPage(
            stream=stream,
            items=items,
            next_offset=int(data.get("next_offset", from_offset + len(items))),
            terminal=bool(data.get("terminal", stream.terminal)),
            raw=dict(data),
        )

    async def iter_workflow_stream(
        self,
        workflow_id: str,
        run_id: str,
        stream_name: str,
        *,
        from_offset: int = 0,
        max_items: int = 100,
        wait_seconds: int = 30,
        cancel_event: asyncio.Event | None = None,
    ) -> AsyncIterator[WorkflowStreamItem]:
        """Yield items in offset order until the stream reaches a terminal state."""
        next_offset = from_offset
        while True:
            page = await self.subscribe_workflow_stream(
                workflow_id,
                run_id,
                stream_name,
                from_offset=next_offset,
                max_items=max_items,
                wait_seconds=wait_seconds,
                cancel_event=cancel_event,
            )
            for item in page.items:
                yield item
            next_offset = page.next_offset
            if page.terminal:
                return

    async def append_workflow_stream(
        self,
        workflow_id: str,
        run_id: str,
        stream_name: str,
        items: Sequence[WorkflowStreamAppendItem],
        *,
        max_pending_items: int | None = None,
    ) -> WorkflowStreamAppendResult:
        """Append typed items, using configured external storage when selected."""
        self._refuse_unprotected_payload_operation()
        if not items:
            raise ValueError("items must not be empty")
        body_items: list[dict[str, Any]] = []
        for item in items:
            wire_item: dict[str, Any] = {}
            if item.payload is not None or item.payload_reference is None:
                envelope = self._payload_envelope(
                    item.payload,
                    kind="workflow_stream_item",
                    workflow_id=workflow_id,
                    run_id=run_id,
                )
                wire_item["payload"] = envelope
                wire_item["payload_codec"] = serializer.AVRO_CODEC
                external_reference = envelope.get("external_storage")
                if item.payload_reference is None and isinstance(external_reference, Mapping):
                    wire_item["payload_reference"] = external_reference.get("uri")
            if item.payload_reference is not None:
                wire_item["payload_reference"] = item.payload_reference
                wire_item.setdefault("payload_codec", serializer.AVRO_CODEC)
            if item.idempotency_key is not None:
                wire_item["idempotency_key"] = item.idempotency_key
            if item.item_type is not None:
                wire_item["item_type"] = item.item_type
            if item.content_type is not None:
                wire_item["content_type"] = item.content_type
            body_items.append(wire_item)
        body: dict[str, Any] = {"items": body_items}
        if max_pending_items is not None:
            if max_pending_items < 1:
                raise ValueError("max_pending_items must be at least 1")
            body["max_pending_items"] = max_pending_items
        data = await self._request(
            "POST",
            f"{self._workflow_stream_path(workflow_id, run_id, stream_name)}/items",
            json=body,
            context=workflow_id,
        )
        stream_data = data.get("stream")
        if not isinstance(stream_data, Mapping):
            raise ValueError("workflow stream response must contain a stream object")
        return WorkflowStreamAppendResult(
            stream=WorkflowStreamDescription.from_dict(
                stream_data,
                workflow_id=str(data.get("workflow_id", workflow_id)),
                run_id=str(data.get("workflow_run_id", run_id)),
            ),
            accepted_offsets=[int(offset) for offset in data.get("accepted_offsets", [])],
            accepted_count=int(data.get("accepted", 0)),
            deduplicated_count=int(data.get("deduped", 0)),
            raw=dict(data),
        )

    async def close_workflow_stream(
        self,
        workflow_id: str,
        run_id: str,
        stream_name: str,
        *,
        error_reason: str | None = None,
        retention_seconds: int | None = None,
    ) -> WorkflowStreamDescription:
        """Close a stream, or mark it errored when ``error_reason`` is set."""
        body: dict[str, Any] = {}
        if error_reason is not None:
            if not error_reason:
                raise ValueError("error_reason must not be empty")
            body["error_reason"] = error_reason
        if retention_seconds is not None:
            if retention_seconds < 1:
                raise ValueError("retention_seconds must be at least 1")
            body["retention_seconds"] = retention_seconds
        data = await self._request(
            "POST",
            f"{self._workflow_stream_path(workflow_id, run_id, stream_name)}/close",
            json=body,
            context=workflow_id,
        )
        stream = data.get("stream", data)
        if not isinstance(stream, Mapping):
            raise ValueError("workflow stream response must contain a stream object")
        return WorkflowStreamDescription.from_dict(
            stream,
            workflow_id=str(data.get("workflow_id", workflow_id)),
            run_id=str(data.get("workflow_run_id", run_id)),
        )

    # ── Standalone Activities ─────────────────────────────────────────
    #
    # Activities can run as top-level durable jobs without a wrapper
    # workflow. The same activity definition registered via
    # ``@activity.defn(name=...)`` is reusable inside a workflow's
    # ``activity()`` invocation and as a standalone job — the server
    # handles dispatch, retry, deadline, cancellation, and history
    # projection through the existing activity infrastructure.

    async def start_activity(
        self,
        *,
        activity_type: str,
        task_queue: str,
        activity_id: str | None = None,
        activity_class: str | None = None,
        input: list[Any] | None = None,
        business_key: str | None = None,
        retry_policy: dict[str, Any] | None = None,
        start_to_close_timeout_seconds: int | None = None,
        schedule_to_start_timeout_seconds: int | None = None,
        schedule_to_close_timeout_seconds: int | None = None,
        heartbeat_timeout_seconds: int | None = None,
        duplicate_policy: str | None = None,
    ) -> StandaloneActivityHandle:
        """Start a standalone activity and return a handle bound to it.

        ``activity_type`` is the language-neutral activity type key
        registered via :func:`durable_workflow.activity.defn`. The same
        activity definition can be invoked inside a workflow with the
        worker's ``activity()`` call and also dispatched here as a
        top-level durable job — there is no separate "job activity"
        decorator. ``task_queue`` selects the worker pool that will run
        the activity.

        ``activity_id`` is an optional caller-supplied identifier (must be
        URL-safe; same character rules as ``workflow_id``). When omitted,
        the server generates one. ``activity_class`` is an optional
        free-form label that surfaces on the listing/show endpoints — it
        does not affect dispatch.

        Native Server 3.14.0 and later accept ``duplicate_policy="fail"``
        or ``"use-existing"`` for an active activity ID. Omission uses the
        Server's default, ``fail``, which raises
        :class:`~durable_workflow.errors.ActivityAlreadyStarted`. A
        ``use-existing`` start returns the original execution's handle and
        keeps its original arguments and type. A closed ID starts a new
        execution under either policy.

        ``input`` is a list of positional arguments passed to the
        activity, encoded with the default payload codec.
        ``retry_policy`` follows the same shape used inside a workflow
        (``max_attempts``, ``backoff_seconds``,
        ``non_retryable_error_types``). The four timeout knobs map
        one-to-one onto the same fields applied to activities scheduled
        from inside a workflow.

        Returns a :class:`StandaloneActivityHandle` so the caller can
        inspect the activity, await its result, or cancel it without
        having to know that the server records the work inside a host
        workflow run.
        """
        self._refuse_unprotected_payload_operation()
        body: dict[str, Any] = {
            "activity_type": activity_type,
            "task_queue": task_queue,
        }
        if activity_id is not None:
            body["activity_id"] = activity_id
        if activity_class is not None:
            body["activity_class"] = activity_class
        if business_key is not None:
            body["business_key"] = business_key
        if input is not None:
            body["input"] = self._payload_envelope(
                input,
                kind="activity_input",
                activity_name=activity_type,
                task_queue=task_queue,
            )
        if retry_policy is not None:
            body["retry_policy"] = retry_policy
        if start_to_close_timeout_seconds is not None:
            body["start_to_close_timeout_seconds"] = start_to_close_timeout_seconds
        if schedule_to_start_timeout_seconds is not None:
            body["schedule_to_start_timeout_seconds"] = schedule_to_start_timeout_seconds
        if schedule_to_close_timeout_seconds is not None:
            body["schedule_to_close_timeout_seconds"] = schedule_to_close_timeout_seconds
        if heartbeat_timeout_seconds is not None:
            body["heartbeat_timeout_seconds"] = heartbeat_timeout_seconds
        if duplicate_policy is not None:
            body["duplicate_policy"] = duplicate_policy

        data = await self._request(
            "POST",
            "/activities",
            json=body,
            context=activity_id or activity_type,
        )

        return StandaloneActivityHandle(
            self,
            activity_id=data.get("activity_id", activity_id or ""),
            workflow_run_id=data.get("workflow_run_id"),
            activity_execution_id=data.get("activity_execution_id"),
            workflow_type=data.get("workflow_type", ""),
            activity_type=data.get("activity_type", activity_type),
        )

    def get_activity_handle(
        self,
        activity_id: str,
        *,
        workflow_run_id: str | None = None,
        activity_execution_id: str | None = None,
        activity_type: str = "",
    ) -> StandaloneActivityHandle:
        """Return a :class:`StandaloneActivityHandle` bound to an existing
        standalone activity. Does not round-trip to the server.
        """
        return StandaloneActivityHandle(
            self,
            activity_id=activity_id,
            workflow_run_id=workflow_run_id,
            activity_execution_id=activity_execution_id,
            activity_type=activity_type,
        )

    async def describe_activity(self, activity_id: str) -> StandaloneActivityExecution:
        """Return the server's current view of one standalone activity.

        The returned ``result`` field is decoded from the server's payload
        envelope when the activity has completed; for not-yet-terminal
        activities it is ``None``.
        """
        self._refuse_unprotected_payload_operation()
        data = await self._request(
            "GET", f"/activities/{_path_segment(activity_id)}", context=activity_id
        )
        result_envelope = data.get("result")
        result_value: Any = None
        if (
            isinstance(result_envelope, dict)
            and (result_envelope.get("blob") is not None or result_envelope.get("external_storage") is not None)
        ):
            result_value = serializer.decode_envelope(
                result_envelope,
                codec=result_envelope.get("codec") or data.get("payload_codec"),
                external_storage=self.external_storage,
                external_storage_cache=self.external_storage_cache,
            )
        return StandaloneActivityExecution.from_dict(
            data,
            activity_id=activity_id,
            result=result_value,
        )

    async def list_activities(
        self,
        *,
        status: str | None = None,
        page_size: int | None = None,
        next_page_token: str | None = None,
    ) -> StandaloneActivityList:
        """Page through standalone activities visible to the calling namespace.

        ``status`` filters on the host-run status bucket and accepts
        ``running``, ``completed``, or ``failed``.
        """
        params: dict[str, str] = {}
        if status is not None:
            params["status"] = status
        if page_size is not None:
            params["page_size"] = str(page_size)
        if next_page_token is not None:
            params["next_page_token"] = next_page_token

        qs = urlencode(params)
        path = f"/activities?{qs}" if qs else "/activities"
        data = await self._request("GET", path)
        items = data.get("activities", [])
        executions = [
            StandaloneActivityExecution.from_dict(item)
            for item in items
        ]
        return StandaloneActivityList(
            activities=executions,
            activity_count=data.get("activity_count", len(executions)),
            next_page_token=data.get("next_page_token"),
        )

    async def get_activity_result(
        self,
        handle: StandaloneActivityHandle,
        *,
        poll_interval: float = 0.5,
        timeout: float = 30.0,
    ) -> Any:
        """Poll a standalone activity until it reaches a terminal outcome.

        Returns the decoded activity result on success, raises
        :class:`~durable_workflow.errors.WorkflowFailed` on failure (the
        host run carries the activity's failure as its terminal state),
        :class:`~durable_workflow.errors.WorkflowCancelled` /
        :class:`~durable_workflow.errors.WorkflowTerminated` for the
        respective lifecycle outcomes, or :class:`TimeoutError` if the
        activity is still running after ``timeout`` seconds. Like
        :meth:`get_result`, it outlasts an outage of the Server.
        """
        deadline = asyncio.get_running_loop().time() + timeout
        read = WaitingReads(self, f'standalone activity "{handle.activity_id}"', timeout)
        while True:
            desc = await read(partial(self.describe_activity, handle.activity_id))
            status = desc.status
            if status in ("completed", "failed", "terminated", "canceled", "cancelled"):
                if status == "completed":
                    return desc.result
                if status == "failed":
                    raise WorkflowFailed(
                        f"standalone activity {handle.activity_id} failed",
                    )
                if status == "terminated":
                    raise WorkflowTerminated(
                        desc.closed_reason or "standalone activity was terminated",
                    )
                raise WorkflowCancelled(
                    desc.closed_reason or "standalone activity was cancelled",
                )
            if asyncio.get_running_loop().time() > deadline:
                raise TimeoutError(
                    f"standalone activity {handle.activity_id} not terminal after {timeout}s "
                    f"(status={status})"
                )
            await asyncio.sleep(poll_interval)

    async def send_webhook_bridge_event(
        self,
        adapter: str,
        *,
        action: str,
        idempotency_key: str,
        target: dict[str, Any],
        input: dict[str, Any] | None = None,
        correlation: dict[str, Any] | None = None,
    ) -> BridgeAdapterOutcome:
        """Send one bounded webhook bridge event and return its contract outcome.

        The bridge endpoint intentionally returns machine-readable rejected
        outcomes as HTTP 422. This method returns those outcomes instead of
        raising :class:`InvalidArgument`, while auth and unexpected server
        failures still use the normal SDK exception mapping.
        """
        self._refuse_unprotected_payload_operation()
        body: dict[str, Any] = {
            "action": action,
            "idempotency_key": idempotency_key,
            "target": target,
        }
        if input is not None:
            body["input"] = input
        if correlation is not None:
            body["correlation"] = correlation

        data = await self._request_bridge_outcome(
            f"/bridge-adapters/webhook/{_path_segment(adapter)}",
            json=body,
            context=f"bridge adapter {adapter}",
        )
        return BridgeAdapterOutcome.from_dict(data)

    async def prepare_signal(
        self,
        workflow_id: str,
        signal_name: str,
        *,
        args: list[Any] | None = None,
        request_id: str | None = None,
        run_id: str | None = None,
    ) -> PreparedPayloadCommand:
        """Protect a signal once for later submission with :meth:`send_prepared_command`."""
        return await self._prepare_payload_command("signal", workflow_id, signal_name, args, request_id, run_id=run_id)

    async def prepare_update(
        self,
        workflow_id: str,
        update_name: str,
        *,
        args: list[Any] | None = None,
        request_id: str | None = None,
        wait_for: str | None = None,
        wait_timeout_seconds: int | None = None,
    ) -> PreparedPayloadCommand:
        """Protect an update once for later submission with :meth:`send_prepared_command`."""
        return await self._prepare_payload_command(
            "update", workflow_id, update_name, args, request_id,
            wait_for=wait_for, wait_timeout_seconds=wait_timeout_seconds,
        )

    async def _prepare_payload_command(
        self,
        operation: PreparedOperation,
        workflow_id: str,
        name: str,
        args: list[Any] | None,
        request_id: str | None,
        *,
        run_id: str | None = None,
        wait_for: str | None = None,
        wait_timeout_seconds: int | None = None,
    ) -> PreparedPayloadCommand:
        if self._payload_protection is None:
            raise PayloadProtectionError("payload_protection_required")
        namespace = self.namespace
        key = _command_request_id(request_id, operation)
        try:
            _validate_prepared_target(
                operation, namespace, workflow_id, name, key, run_id, wait_for, wait_timeout_seconds,
            )
            if operation == "update":
                await self._require_update_wait_stage(wait_for or "accepted")
            if self.namespace != namespace:
                raise PayloadProtectionError("payload_authentication_failed")
            envelope = self._payload_envelope(
                args if args is not None else [],
                kind=operation,
                workflow_id=workflow_id,
                run_id=run_id,
                signal_name=name if operation == "signal" else None,
                update_name=name if operation == "update" else None,
            )
            body = await self._prepare_protected_payloads(
                {"input": envelope}, (("input",),), expected_namespace=namespace,
            )
            if self.namespace != namespace:
                raise PayloadProtectionError("payload_authentication_failed")
            return PreparedPayloadCommand(
                operation=operation, namespace=namespace, workflow_id=workflow_id, name=name, request_id=key,
                _input=_parse_prepared_input(body["input"]), run_id=run_id,
                wait_for=wait_for, wait_timeout_seconds=wait_timeout_seconds,
            )
        except Exception as exc:
            _attach_request_id(exc, key)
            raise

    async def send_prepared_command(self, command: PreparedPayloadCommand) -> dict[str, Any]:
        """Submit a prepared command with the original protected bytes or references.

        Persist the command before calling this method. After an uncertain
        transport outcome, restore that record and resend it to the same
        runtime and namespace. The runtime's command retention determines
        whether a repeated submission returns the original admission receipt.
        """
        if not isinstance(command, PreparedPayloadCommand):
            raise TypeError("command must be a PreparedPayloadCommand")
        key = command.request_id
        try:
            if self._payload_protection is None:
                raise PayloadProtectionError("payload_protection_required")
            if self.namespace != command.namespace:
                raise PayloadProtectionError("payload_authentication_failed")
            if command.operation == "update":
                await self._require_update_wait_stage(command.wait_for or "accepted")

            envelope = command._input_envelope()
            body: dict[str, Any] = {"input": envelope, "request_id": key}
            if command.operation == "signal-with-start":
                await self._require_signal_with_start()
                signal = command._signal_envelope()
                await self._verify_prepared_atomic_input(envelope, "workflow_input", command.namespace)
                await self._verify_prepared_atomic_input(signal, "signal_input", command.namespace)
                body.update(command._start_options(), signal_input=signal)
            elif "external_storage" in envelope:
                await self._require_direct_external_storage_support()
            path = f"/workflows/{_path_segment(command.workflow_id)}"
            if command.run_id is not None:
                path += f"/runs/{_path_segment(command.run_id)}"
            path += f"/{command.operation}/{_path_segment(command.name)}"
            if command.wait_for is not None:
                body["wait_for"] = command.wait_for
            if command.wait_timeout_seconds is not None:
                body["wait_timeout_seconds"] = command.wait_timeout_seconds
            response: object = await self._request(
                "POST", path, json=self._with_observability_context(body), context=command.workflow_id,
                expected_namespace=command.namespace,
            )
            if self.namespace != command.namespace:
                raise PayloadProtectionError("payload_authentication_failed")
            if not isinstance(response, dict):
                raise PayloadProtectionError("payload_envelope_unsupported")
            self._validate_payload_response_namespace(response)
            if response.get("request_id") not in (None, key):
                raise PayloadProtectionError("payload_envelope_unsupported")
            receipt = self._open_update_result(response) if command.operation == "update" else response
            receipt["request_id"] = key
            return receipt
        except Exception as exc:
            if command.operation == "signal-with-start":
                _requested_queue_refusal(exc, command._start_options().get("task_queue"))
            failure = _command_request_failure(exc, command=command.operation, request_id=key)
            if failure is exc:
                raise
            raise failure from exc

    async def _verify_prepared_atomic_input(
        self, envelope: dict[str, Any], boundary: BoundaryKind, namespace: str,
    ) -> None:
        if self.namespace != namespace:
            raise PayloadProtectionError("payload_authentication_failed")
        if "external_payload" in envelope:
            transport = await self._runtime_external_payload_transport()
            if self.namespace != namespace:
                raise PayloadProtectionError("payload_authentication_failed")
            if transport is None:
                raise PayloadProtectionError("payload_envelope_unsupported")
            envelope = await self._resolve_runtime_payloads(envelope, worker=False, transport=transport)
        if "external_storage" in envelope:
            await self._require_direct_external_storage_support()
            if self.namespace != namespace:
                raise PayloadProtectionError("payload_authentication_failed")
            if self.external_storage is None:
                raise PayloadProtectionError("payload_envelope_unsupported")
            reference = ExternalPayloadReference.from_dict(envelope["external_storage"])
            data = fetch_external_payload(self.external_storage, reference, cache=self.external_storage_cache)
            try:
                blob = data.decode("ascii")
            except UnicodeDecodeError:
                raise PayloadProtectionError("payload_envelope_unsupported") from None
        else:
            blob = envelope["blob"]
        check_protected_frame(blob)
        protection = self._payload_protection
        assert protection is not None
        if not isinstance(protection.open(blob, ProtectionContext(namespace, boundary)), list):
            raise PayloadProtectionError("payload_envelope_unsupported")

    async def signal_workflow(
        self,
        workflow_id: str,
        signal_name: str,
        *,
        args: list[Any] | None = None,
        request_id: str | None = None,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        """Deliver an external signal to a running workflow.

        Signals are fire-and-forget: the server records the signal in durable
        history and returns immediately. They do not wait for the workflow to
        observe the signal. See the main docs for how to declare the allowed
        signal names on a workflow type.

        Pass ``run_id`` to target the original run. Omitting it targets the
        current run when the Server receives the request. A run-pinned
        :class:`WorkflowHandle` forwards its run identity automatically.

        ``request_id`` is the caller command key (1-255 opaque, case-sensitive
        Unicode characters). When omitted the client
        generates ``sdk-python-signal-<uuid>`` once per call, so the transport
        retry policy resends the same key. Resending the same key with the same
        signal name, arguments and run target returns the original receipt
        only when the runtime supports and applies command-key retention.
        A runtime without that retention can record repeated signals. Keep
        business-event processing idempotent and reconcile uncertain delivery.

        For protected arguments that you may need to resend after this call
        ends, persist a :meth:`prepare_signal` result before using
        :meth:`send_prepared_command`. Each new signal call protects its
        arguments with a fresh nonce.

        Returns the Server's admission receipt. ``request_id`` is always
        present (the key that was sent); a Server that retains command keys
        also reports ``retained`` (``True`` when an earlier admission was
        returned) and ``intent_verified``. Raises
        :class:`~durable_workflow.errors.SignalFailed` with
        ``reason == "request_id_conflict"`` when the key was already retained
        for a signal with a different intent; the retained command is described
        in its ``details``. ``reason == "request_id_ambiguous"`` means the key
        matches an ambiguous legacy retained identity: nothing was written and
        no receipt was selected. A legacy receipt retained before the Server
        recorded intent is returned with ``retained`` ``True`` and
        ``intent_verified`` ``False``; it is the original admission, not proof
        that this retry's intent matches. Every exception raised after the key was chosen,
        including transport errors, carries it as ``request_id``.
        """
        if run_id is not None and (not isinstance(run_id, str) or not run_id):
            raise ValueError("run_id must be a non-empty string when provided")
        if self._payload_protection is not None:
            prepared = await self.prepare_signal(
                workflow_id, signal_name, args=args, request_id=request_id, run_id=run_id,
            )
            return await self.send_prepared_command(prepared)
        path = f"/workflows/{_path_segment(workflow_id)}"
        if run_id is not None:
            path += f"/runs/{_path_segment(run_id)}"
        path += f"/signal/{_path_segment(signal_name)}"
        key = _command_request_id(request_id, "signal")
        body: dict[str, Any] = {}
        if args:
            body["input"] = self._payload_envelope(
                args,
                kind="signal",
                workflow_id=workflow_id,
                run_id=run_id,
                signal_name=signal_name,
            )
        body["request_id"] = key
        try:
            data = await self._request(
                "POST", path,
                json=self._with_observability_context(body), context=workflow_id,
            )
        except Exception as exc:
            failure = _command_request_failure(exc, command="signal", request_id=key)
            if failure is exc:
                raise
            raise failure from exc
        receipt: dict[str, Any] = data if isinstance(data, dict) else {}
        receipt.setdefault("request_id", key)
        return receipt

    async def signal_with_start(
        self,
        workflow_id: str,
        signal_name: str,
        *,
        workflow_type: str,
        task_queue: str,
        input: list[Any] | None = None,
        signal_args: list[Any] | None = None,
        request_id: str | None = None,
        duplicate_policy: str | None = None,
        closed_run_policy: str | None = None,
        execution_timeout_seconds: int | None = None,
        run_timeout_seconds: int | None = None,
        memo: dict[str, Any] | None = None,
        search_attributes: dict[str, Any] | None = None,
        business_key: str | None = None,
        priority: int | None = None,
        fairness_key: str | None = None,
        fairness_weight: int | None = None,
        timeout_cleanup_seconds: int | None = None,
    ) -> dict[str, Any]:
        """Start the workflow or reuse its open run, and signal it, atomically.

        One Server transaction either starts ``workflow_id`` (when it has no
        run) or reuses its open run, and records one ``signal_name`` signal on
        that run (native Server ``capabilities.signal_with_start``; the client
        checks discovery first and raises
        :class:`~durable_workflow.errors.RuntimeCapabilityUnsupported`
        otherwise). Unlike ``start_workflow(duplicate_policy="use-existing")``
        followed by ``signal_workflow()``, the run cannot close in between.

        - No run: a new run starts with ``input`` and the start options, and
          the receipt has ``start_outcome == "started_new"``.
        - An open run (including the newest run after continue-as-new): the
          signal joins it and ``start_outcome == "returned_existing_active"``.
          Its input, deadlines and history are unchanged; ``input`` and the
          timeouts are not applied. ``duplicate_policy`` defaults to
          ``"use-existing"``; ``"fail"`` refuses an open run with
          ``reason == "instance_already_started"``.
        - A closed run: refused with ``reason == "run_not_active"`` unless
          ``closed_run_policy="start_new_run"``, which starts a fresh run
          after it with this call's input and timeouts (the receipt names the
          closed run in ``closed_run_id``). The closed run keeps its outcome.

        ``workflow_type`` must be the instance's type and ``task_queue`` the
        open run's queue. ``signal_args`` are the signal's arguments, encoded
        like :meth:`signal_workflow`'s ``args``.

        Execution and run timeouts default to ``None`` and are omitted from
        the request. A Server with configured namespace time limits can still
        set the effective deadlines on a new run. ``timeout_cleanup_seconds``
        reserves cleanup time before those timeouts on a new run, with the
        rules of :meth:`start_workflow`; an open run keeps its own. When no
        live worker on ``task_queue`` advertises timeout cleanup, the call
        raises :class:`~durable_workflow.errors.TimeoutCleanupNotSupported`
        and nothing is started or signalled.

        ``request_id`` is the signal's command key (1-255 opaque,
        case-sensitive characters). When omitted the client generates
        ``sdk-python-signal-with-start-<uuid>`` once per call, so a transport
        retry resends it. A retry with the same key, signal name, arguments
        and workflow type returns the original receipt with ``retained``
        ``True``, even after the run closed or continued, and starts nothing.
        With payload protection, persist :meth:`prepare_signal_with_start`
        before sending so a new process can reuse the exact encrypted inputs.

        Returns the Server's receipt: the signal's ``command_id``,
        ``command_sequence``, ``run_id`` and ``outcome``, the start's
        ``start_command_id``, ``start_outcome`` and ``start_command_status``,
        ``intake_group_id`` and ``request_id``. Every refusal raises
        :class:`~durable_workflow.errors.SignalWithStartFailed` (a
        :class:`~durable_workflow.errors.SignalFailed`) with the Server's
        ``reason`` and nothing written; a malformed request raises
        :class:`~durable_workflow.errors.InvalidArgument`. An admitted signal
        is admitted once; effects it triggers still need their own
        idempotency.
        """
        if closed_run_policy is not None and closed_run_policy not in _CLOSED_RUN_POLICIES:
            raise ValueError("closed_run_policy must be 'reject' or 'start_new_run'")
        await self._require_signal_with_start()
        key = _command_request_id(request_id, "signal-with-start")
        body = self._atomic_signal_body(
            workflow_id, signal_name, workflow_type=workflow_type, task_queue=task_queue, key=key,
            input=input, signal_args=signal_args, duplicate_policy=duplicate_policy,
            closed_run_policy=closed_run_policy,
            execution_timeout_seconds=execution_timeout_seconds, run_timeout_seconds=run_timeout_seconds,
            memo=memo, search_attributes=search_attributes, business_key=business_key, priority=priority,
            fairness_key=fairness_key, fairness_weight=fairness_weight,
            timeout_cleanup_seconds=timeout_cleanup_seconds,
        )
        path = (
            f"/workflows/{_path_segment(workflow_id)}"
            f"/signal-with-start/{_path_segment(signal_name)}"
        )
        try:
            data = await self._request(
                "POST", path,
                json=self._with_observability_context(body), context=workflow_id,
                protected_payload_slots=(("input",), ("signal_input",)),
            )
        except Exception as exc:
            _requested_queue_refusal(exc, task_queue)
            failure = _command_request_failure(exc, command="signal-with-start", request_id=key)
            if failure is exc:
                raise
            raise failure from exc
        receipt: dict[str, Any] = data if isinstance(data, dict) else {}
        receipt.setdefault("request_id", key)
        return receipt

    def _atomic_signal_body(
        self,
        workflow_id: str,
        signal_name: str,
        *,
        workflow_type: str,
        task_queue: str,
        key: str,
        execution_timeout_seconds: int | None,
        run_timeout_seconds: int | None,
        input: list[Any] | None = None,
        signal_args: list[Any] | None = None,
        duplicate_policy: str | None = None,
        closed_run_policy: str | None = None,
        memo: dict[str, Any] | None = None,
        search_attributes: dict[str, Any] | None = None,
        business_key: str | None = None,
        priority: int | None = None,
        fairness_key: str | None = None,
        fairness_weight: int | None = None,
        timeout_cleanup_seconds: int | None = None,
    ) -> dict[str, Any]:
        if closed_run_policy is not None and closed_run_policy not in _CLOSED_RUN_POLICIES:
            raise ValueError("closed_run_policy must be 'reject' or 'start_new_run'")
        _timeout_cleanup.validate_allowance(
            timeout_cleanup_seconds,
            execution_timeout_seconds=execution_timeout_seconds,
            run_timeout_seconds=run_timeout_seconds,
        )
        body: dict[str, Any] = {
            "workflow_type": workflow_type,
            "task_queue": task_queue,
            "input": self._payload_envelope(
                input if input is not None else [],
                kind="workflow_input",
                workflow_id=workflow_id,
                task_queue=task_queue,
            ),
            "request_id": key,
        }
        if signal_args or self._payload_protection is not None:
            body["signal_input"] = self._payload_envelope(
                signal_args if signal_args is not None else [],
                kind="signal",
                workflow_id=workflow_id,
                signal_name=signal_name,
            )
        optional: dict[str, Any] = {
            "execution_timeout_seconds": execution_timeout_seconds,
            "run_timeout_seconds": run_timeout_seconds,
            "duplicate_policy": duplicate_policy,
            "closed_run_policy": closed_run_policy,
            "memo": memo,
            "business_key": business_key,
            "priority": priority,
            "fairness_key": fairness_key,
            "fairness_weight": fairness_weight,
            "timeout_cleanup_seconds": timeout_cleanup_seconds,
        }
        body.update({field: value for field, value in optional.items() if value is not None})
        if search_attributes is not None:
            self._warn_json_payload_size(
                search_attributes,
                kind="search_attributes",
                workflow_id=workflow_id,
                task_queue=task_queue,
            )
            body["search_attributes"] = search_attributes
        return body

    async def prepare_signal_with_start(
        self,
        workflow_id: str,
        signal_name: str,
        *,
        workflow_type: str,
        task_queue: str,
        request_id: str | None = None,
        execution_timeout_seconds: int | None = None,
        run_timeout_seconds: int | None = None,
        **options: Any,
    ) -> PreparedPayloadCommand:
        """Seal both arguments to an atomic start and signal for later admission.

        Takes the options from :meth:`signal_with_start`. Save the returned
        record and send it with :meth:`send_prepared_command` so retries use
        the original request key, both inputs, and the same start options.
        The prepared request includes timeouts and ``timeout_cleanup_seconds``
        only when you supply values.
        """
        if self._payload_protection is None:
            raise PayloadProtectionError("payload_protection_required")
        namespace = self.namespace
        key = _command_request_id(request_id, "signal-with-start")
        _validate_prepared_target("signal-with-start", namespace, workflow_id, signal_name, key, None, None, None)
        try:
            await self._require_signal_with_start()
            if self.namespace != namespace:
                raise PayloadProtectionError("payload_authentication_failed")
            body = self._atomic_signal_body(
                workflow_id, signal_name, workflow_type=workflow_type, task_queue=task_queue, key=key,
                execution_timeout_seconds=execution_timeout_seconds, run_timeout_seconds=run_timeout_seconds,
                **options,
            )
            body = await self._prepare_protected_payloads(
                body, (("input",), ("signal_input",)), expected_namespace=namespace,
            )
            if self.namespace != namespace:
                raise PayloadProtectionError("payload_authentication_failed")
            body.pop("request_id")
            return PreparedPayloadCommand(
                operation="signal-with-start", namespace=namespace, workflow_id=workflow_id,
                name=signal_name, request_id=key, _input=_parse_prepared_input(body.pop("input")),
                _signal_input=_parse_prepared_input(body.pop("signal_input")),
                _start=json.dumps(body, allow_nan=False),
            )
        except Exception as exc:
            _attach_request_id(exc, key)
            raise

    async def append_message_stream(
        self,
        workflow_id: str,
        stream_name: str,
        message_id: str,
        *,
        args: list[Any] | None = None,
    ) -> dict[str, Any]:
        """Append repeated input without requiring workflow-authored cursor bookkeeping."""
        self._refuse_unprotected_payload_operation()
        body: dict[str, Any] = {"message_id": message_id}
        if args is not None:
            body["input"] = self._payload_envelope(
                args,
                kind="message_stream",
                workflow_id=workflow_id,
            )
        result = await self._request(
            "POST",
            f"/workflows/{_path_segment(workflow_id)}/message-streams/{_path_segment(stream_name)}/messages",
            json=body,
            context=workflow_id,
        )
        return dict(result)

    async def query_workflow(
        self, workflow_id: str, query_name: str, *, args: list[Any] | None = None
    ) -> Any:
        """Execute a named read-only query and return the Server's receipt.

        Queries are synchronous and non-mutating. The server runs the named
        query handler inside the workflow process. The returned ``dict``
        includes workflow/run identities and ``query_name``; its ``result``
        member holds the decoded handler value, which may be ``None``.
        Read ``receipt["result"]`` to obtain that value.
        Raises :class:`~durable_workflow.errors.QueryFailed` if the
        query was rejected, the handler errored, or the original query timed
        out. A canonical query timeout is surfaced without automatically
        admitting another query.
        """
        await self._require_query_support()
        body: dict[str, Any] = {}
        if args or self._payload_protection is not None:
            body["input"] = self._payload_envelope(
                args if args is not None else [],
                kind="query",
                workflow_id=workflow_id,
                query_name=query_name,
            )
        path = f"/workflows/{_path_segment(workflow_id)}/query/{_path_segment(query_name)}"
        response = await self._request(
            "POST", path, json=body, context=workflow_id, protected_payload_slots=(("input",),),
        )
        if self._payload_protection is not None:
            return self._open_control_result(response, "query_result")
        return response

    async def request_workflow_cancellation(
        self,
        workflow_id: str,
        *,
        run_id: str | None = None,
        reason: str | None = None,
        cleanup_timeout_seconds: int | None = None,
    ) -> dict[str, Any]:
        """Request cancellation with bounded workflow-authored cleanup.

        Requires explicit runtime capability discovery and protocol 1.20.
        Repeated requests return Server's original request ID and cleanup
        deadline. No client-generated identity or deadline replaces them.
        ``run_id`` fences the request to that current run when supplied.
        """
        if not isinstance(workflow_id, str) or not workflow_id.strip():
            raise ValueError("workflow_id must be a non-empty string")
        if run_id is not None and (not isinstance(run_id, str) or not run_id.strip()):
            raise ValueError("run_id must be a non-empty string")
        if cleanup_timeout_seconds is not None and (
            type(cleanup_timeout_seconds) is not int or not 1 <= cleanup_timeout_seconds <= 3600
        ):
            raise ValueError("cleanup_timeout_seconds must be an integer from 1 to 3600")
        await self._require_cooperative_cancellation_support()
        path = f"/workflows/{_path_segment(workflow_id)}"
        if run_id is not None:
            path += f"/runs/{_path_segment(run_id)}"
        body: dict[str, Any] = {}
        if reason is not None:
            body["reason"] = reason
        if cleanup_timeout_seconds is not None:
            body["cleanup_timeout_seconds"] = cleanup_timeout_seconds
        result = await self._request("POST", f"{path}/request-cancellation", json=body, context=workflow_id)
        if (
            not isinstance(result, dict) or result.get("accepted") is not True
            or type(result.get("duplicate")) is not bool or result.get("workflow_id") != workflow_id
            or not isinstance(result.get("run_id"), str) or not result["run_id"].strip()
            or (run_id is not None and result["run_id"] != run_id)
            or not isinstance(result.get("cancellation_request"), dict)
        ):
            raise ServerError(200, {"reason": "invalid_cooperative_cancellation_response"})
        try:
            CancellationRequest.from_observation(result["cancellation_request"])
        except NonDeterministicReplayError as error:
            raise ServerError(200, {"reason": "invalid_cooperative_cancellation_response"}) from error
        return result

    async def cancel_workflow(self, workflow_id: str, *, reason: str | None = None) -> None:
        """Close the current run as cancelled immediately.

        Server cancels open tasks and timers; it does not resume workflow code
        to run saga or ``finally`` cleanup. :meth:`terminate_workflow` also
        closes immediately, with a distinct terminal outcome.
        For capable runtimes, :meth:`request_workflow_cancellation` separately
        requests bounded workflow-authored cleanup.
        """
        body: dict[str, Any] = {}
        if reason is not None:
            body["reason"] = reason
        await self._request(
            "POST", f"/workflows/{_path_segment(workflow_id)}/cancel",
            json=self._with_observability_context(body), context=workflow_id,
        )

    async def terminate_workflow(self, workflow_id: str, *, reason: str | None = None) -> None:
        """Close the current run as terminated immediately.

        Like :meth:`cancel_workflow`, this does not resume workflow code for
        cleanup. Use the distinct terminal outcome when termination is the
        appropriate operator action.
        """
        body: dict[str, Any] = {}
        if reason is not None:
            body["reason"] = reason
        await self._request(
            "POST", f"/workflows/{_path_segment(workflow_id)}/terminate", json=body, context=workflow_id,
        )

    async def repair_workflow(self, workflow_id: str) -> WorkflowCommandResult:
        """Ask the server to repair a stalled workflow, returning the command outcome."""
        data = await self._request(
            "POST", f"/workflows/{_path_segment(workflow_id)}/repair", json={}, context=workflow_id,
        )
        return WorkflowCommandResult.from_dict(data, workflow_id=workflow_id)

    async def redrive_workflow(
        self,
        workflow_id: str,
        failed_run_id: str,
        *,
        request_id: str | None = None,
    ) -> WorkflowCommandResult:
        """Continue a failed run, reusing its completed activity results."""
        body = {"request_id": request_id} if request_id is not None else {}
        data = await self._request(
            "POST",
            f"/workflows/{_path_segment(workflow_id)}/runs/{_path_segment(failed_run_id)}/redrive",
            json=body,
            context=workflow_id,
        )
        return WorkflowCommandResult.from_dict(data, workflow_id=workflow_id)

    async def archive_workflow(self, workflow_id: str, *, reason: str | None = None) -> WorkflowCommandResult:
        """Move a terminal workflow into the archive tier, returning the command outcome."""
        body: dict[str, Any] = {}
        if reason is not None:
            body["reason"] = reason
        data = await self._request(
            "POST", f"/workflows/{_path_segment(workflow_id)}/archive", json=body, context=workflow_id,
        )
        return WorkflowCommandResult.from_dict(data, workflow_id=workflow_id)

    async def update_workflow(
        self,
        workflow_id: str,
        update_name: str,
        *,
        args: list[Any] | None = None,
        wait_for: str | None = None,
        wait_timeout_seconds: int | None = None,
        request_id: str | None = None,
    ) -> Any:
        """Send an update to a running workflow and return the Server's receipt.

        Updates are request/response calls to a named handler on the workflow;
        the handler may mutate durable workflow state and return a value.
        ``wait_for`` selects how long the server waits before answering:
        ``"accepted"`` (the default when omitted) answers once the update is
        durably accepted and routed, and ``"completed"`` waits up to
        ``wait_timeout_seconds`` for the handler's outcome.
        When the workflow contract declares a validator, a capable Server does
        not return that accepted state until synchronous validation succeeds.
        Validator rejection and validation-routing failures remain typed and
        do not silently fall back to post-accept handler failure.

        The return value is the receipt ``dict``, not the decoded handler
        result. Its ``update_status`` says where the update is: ``"completed"``
        carries the decoded value in ``result`` (which may be ``None``) and the
        encoded ``result_envelope``; ``"accepted"`` means the update is still
        pending and has no result yet, even though ``result`` is ``None``, and
        ``wait_timed_out`` is ``True`` when a completion wait ran out. Keep the
        receipt's ``update_id`` to read the outcome later with
        :meth:`update_outcome`, which never admits another update.

        ``request_id`` is the caller command key (1-255 opaque, case-sensitive
        Unicode characters) that makes a retry of this update safe. When omitted the client
        generates ``sdk-python-update-<uuid>`` once per call, so the transport
        retry policy resends the same key. Resending the same key with the same
        update name, arguments and run target returns the original receipt
        (``retained`` is ``True`` on a Server that reports it) instead of
        admitting a second update. The returned response always carries the
        ``request_id`` that was sent.

        For protected arguments that you may need to resend after this call
        ends, persist a :meth:`prepare_update` result before using
        :meth:`send_prepared_command`. Each new update call protects its
        arguments with a fresh nonce.

        Raises :class:`~durable_workflow.errors.UpdateRejected` when the
        workflow's validator rejects the update, or
        :class:`~durable_workflow.errors.UpdateValidationFailed` when the
        declared validation boundary cannot be enforced. An accepted update
        whose handler fails raises :class:`~durable_workflow.errors.UpdateFailed`
        with the failure message, Server response and durable identities; the
        same type with ``reason == "request_id_conflict"`` reports a key that
        was already retained for an update with a different intent, described
        in its ``details``, and ``reason == "request_id_ambiguous"`` a key that
        matches an ambiguous legacy retained identity (nothing written, no
        receipt selected). A legacy receipt is returned with ``retained``
        ``True`` and ``intent_verified`` ``False``. Every exception raised after the key was chosen,
        including transport errors, carries it as ``request_id``.
        """
        if self._payload_protection is not None:
            prepared = await self.prepare_update(
                workflow_id, update_name, args=args, request_id=request_id,
                wait_for=wait_for, wait_timeout_seconds=wait_timeout_seconds,
            )
            return await self.send_prepared_command(prepared)
        await self._require_update_wait_stage(wait_for or "accepted")
        key = _command_request_id(request_id, "update")
        body: dict[str, Any] = {}
        if args:
            body["input"] = self._payload_envelope(
                args,
                kind="update",
                workflow_id=workflow_id,
                update_name=update_name,
            )
        if wait_for is not None:
            body["wait_for"] = wait_for
        if wait_timeout_seconds is not None:
            body["wait_timeout_seconds"] = wait_timeout_seconds
        body["request_id"] = key
        path = f"/workflows/{_path_segment(workflow_id)}/update/{_path_segment(update_name)}"
        try:
            data = await self._request(
                "POST", path,
                json=self._with_observability_context(body), context=workflow_id,
            )
        except Exception as exc:
            failure = _command_request_failure(exc, command="update", request_id=key)
            if failure is exc:
                raise
            raise failure from exc
        if isinstance(data, dict):
            data.setdefault("request_id", key)
        return data

    def _open_update_result(self, response: dict[str, Any]) -> dict[str, Any]:
        if response.get("update_status") == "completed":
            return cast(dict[str, Any], self._open_control_result(response, "update_result"))
        if response.get("result") is not None or response.get("result_envelope") is not None:
            raise PayloadProtectionError("payload_envelope_unsupported")
        return response

    async def update_outcome(
        self,
        workflow_id: str,
        update_id: str,
        *,
        wait_for: str = "completed",
        wait_timeout_seconds: int | None = None,
        result_type: Any = None,
    ) -> Any:
        """Read an accepted update's outcome later by its update id, without submitting it again.

        By default this waits for the outcome (``wait_for="completed"``) up to
        ``wait_timeout_seconds``, or the Server's update wait default. It
        returns the decoded result of a completed update, including ``None``.
        ``result_type`` opts in to decoding the result to that annotation, as
        :meth:`get_result` does.

        A still-pending update raises
        :class:`~durable_workflow.errors.UpdateStillPending` and is never
        returned as ``None``; call this again with the same ``update_id`` to
        keep waiting. A failed update raises
        :class:`~durable_workflow.errors.UpdateFailed`, a rejected one
        :class:`~durable_workflow.errors.UpdateRejected`, and an id with no
        retained update (including one pruned with its run)
        :class:`~durable_workflow.errors.UpdateNotFound`. A value is returned
        only from a completed receipt for the requested update; an answer that
        names another update or workflow, or has any other status, raises
        :class:`~durable_workflow.errors.UnrecognizedUpdateOutcome`.

        An empty, ``.`` or ``..`` workflow or update id, an unknown
        ``wait_for`` or a non-positive ``wait_timeout_seconds`` raises
        :class:`ValueError` before any request. With ``wait_timeout_seconds``
        the HTTP timeout becomes that wait plus 30 seconds when that exceeds
        the client's ``timeout``, so a long wait is not cut off. The wait
        outlasts an outage of the Server for as long, or for 5 minutes without
        ``wait_timeout_seconds``.

        The read follows the update across continue-as-new; the receipt's
        ``run_id`` names the run that owns it now. It needs a Server that
        advertises ``capabilities.update_outcome_reads`` (native 3.6.0 and
        later) and otherwise raises
        :class:`~durable_workflow.errors.RuntimeCapabilityUnsupported` without
        reading or resubmitting anything.
        """
        if result_type is not None:
            validate_annotation(result_type, "result_type")
        receipt = await self._read_update_outcome(
            "Client.update_outcome", workflow_id, update_id, wait_for, wait_timeout_seconds,
        )
        return _update_outcome_value(receipt, workflow_id=workflow_id, update_id=update_id, result_type=result_type)

    async def update_outcome_receipt(
        self,
        workflow_id: str,
        update_id: str,
        *,
        wait_for: str = "accepted",
        wait_timeout_seconds: int | None = None,
    ) -> dict[str, Any]:
        """Read an accepted update's Server receipt by its update id. It writes nothing.

        By default this answers at once (``wait_for="accepted"``); pass
        ``wait_for="completed"`` to wait for the outcome. The receipt is the
        same one :meth:`update_workflow` returns: ``update_status`` is
        ``"accepted"`` while the update is pending (``wait_timed_out`` says
        whether a completion wait ran out) and ``"completed"`` once it has a
        ``result``, which may be ``None``.

        Failed, rejected and unknown updates, invalid ids and receipts that do
        not match the request raise as in :meth:`update_outcome`, and long
        waits extend the HTTP timeout the same way. Without the Server's
        ``capabilities.update_outcome_reads`` this raises
        :class:`~durable_workflow.errors.RuntimeCapabilityUnsupported`;
        resubmitting the update is never a substitute for reading it.
        """
        return await self._read_update_outcome(
            "Client.update_outcome_receipt", workflow_id, update_id, wait_for, wait_timeout_seconds,
        )

    async def _read_update_outcome(
        self,
        operation: str,
        workflow_id: str,
        update_id: str,
        wait_for: str,
        wait_timeout_seconds: int | None,
    ) -> dict[str, Any]:
        if wait_for not in _UPDATE_OUTCOME_WAIT_STAGES:
            raise ValueError(f"{operation} wait_for must be 'accepted' or 'completed', not {wait_for!r}")
        # "." and ".." would resolve onto another route (".." reaches the workflow itself).
        for name, value in (("workflow id", workflow_id), ("update id", update_id)):
            if not isinstance(value, str) or not value.strip() or value in (".", ".."):
                raise ValueError(f"{operation} needs a non-empty {name} other than '.' or '..', not {value!r}")
        if wait_timeout_seconds is not None and (
            isinstance(wait_timeout_seconds, bool)
            or not isinstance(wait_timeout_seconds, int)
            or wait_timeout_seconds < 1
        ):
            raise ValueError(
                f"{operation} wait_timeout_seconds must be a positive integer, not {wait_timeout_seconds!r}"
            )
        path = f"/workflows/{_path_segment(workflow_id)}/updates/{_path_segment(update_id)}"
        clock = asyncio.get_running_loop().time
        started = clock()

        async def read() -> Any:
            await self._require_update_outcome_reads(operation)
            query: dict[str, Any] = {}
            timeout = None
            if wait_for == "completed":
                query["wait_for"] = wait_for
            if wait_timeout_seconds is not None:
                # A read after an outage waits only for the rest of the time.
                left = max(1, wait_timeout_seconds - int(clock() - started))
                query["wait_timeout_seconds"] = left
                timeout = max(self.timeout, left + _UPDATE_OUTCOME_WAIT_HEADROOM_SECONDS)
            return await self._request(
                "GET", f"{path}?{urlencode(query)}" if query else path, context=workflow_id, timeout=timeout,
                raise_for_status=_raise_for_update_outcome_read,
            )

        if wait_for == "completed":
            waiting = WaitingReads(self, f"update {update_id}", wait_timeout_seconds or LONGEST_OUTAGE_SECONDS)
            data = await waiting(read)
        else:
            data = await read()
        problem = None
        if not isinstance(data, dict):
            problem = f"is not a JSON object but {type(data).__name__}"
        elif data.get("update_id") != update_id:
            problem = f"names update {data.get('update_id')!r}"
        elif not isinstance(data.get("update_status"), str):
            problem = "carries no string update_status"
        elif data.get("workflow_id") is not None and data.get("workflow_id") != workflow_id:
            problem = f"names workflow {data.get('workflow_id')!r}"
        if problem is not None:
            raise UnrecognizedUpdateOutcome(
                f"{operation} asked for update {update_id} on workflow {workflow_id}, but the answer {problem}",
                workflow_id=workflow_id,
                update_id=update_id,
                body=data,
            )
        if self._payload_protection is not None:
            return self._open_update_result(data)
        return cast(dict[str, Any], data)

    async def _run_terminal_outcome(
        self, workflow_id: str, run_id: str, desc: WorkflowExecution, result_type: Any,
    ) -> tuple[str, Any]:
        """Read one run's terminal event from its history.

        Returns ``("result", value)`` for a completed run,
        ``("continued", successor_run_id)`` for a run that continued as new, or
        ``("no_terminal_event", None)``; raises the typed error of a failed,
        terminated, cancelled or timed-out run.
        """
        page_token: str | None = None
        seen_tokens: set[str] = set()
        while True:
            history = await self.get_history(workflow_id, run_id, page_size=1000, next_page_token=page_token)
            events = history.get("events", [])
            for ev in reversed(events):
                etype = ev.get("event_type")
                payload = ev.get("payload") or {}
                if etype == "WorkflowCompleted":
                    protection = self._bind_payload_protection("workflow_result")
                    if protection is not None and payload.get("output") is None:
                        raise PayloadProtectionError("payload_protection_required")
                    output = serializer.decode_envelope(
                        payload.get("output"),
                        codec=payload.get("payload_codec") or desc.payload_codec,
                        external_storage=self.external_storage,
                        external_storage_cache=self.external_storage_cache,
                        protection=protection,
                    )
                    if result_type is None:
                        return "result", output
                    return "result", decode_payload_value(output, result_type, "workflow result")
                if etype == "WorkflowFailed":
                    raise _workflow_failed(workflow_id, run_id, payload, events)
                if etype == "WorkflowTerminated":
                    raise WorkflowTerminated(payload.get("reason", "workflow was terminated"))
                if etype == "WorkflowCancelled":
                    raise WorkflowCancelled(payload.get("reason", "workflow was cancelled"))
                if etype == "WorkflowTimedOut":
                    raise WorkflowTimedOut()
                if etype == "WorkflowContinuedAsNew":
                    return "continued", payload.get("continued_to_run_id")
            page_token = history.get("next_page_token")
            if not page_token:
                return "no_terminal_event", None
            if page_token in seen_tokens:
                raise RuntimeError("history pagination repeated a page token")
            seen_tokens.add(page_token)

    async def get_result(
        self,
        handle: WorkflowHandle,
        *,
        poll_interval: float = 0.5,
        timeout: float = 30.0,
        result_type: Any = None,
    ) -> Any:
        """Poll a workflow until it reaches a terminal state and return its result.

        ``result_type`` opts in to decoding the result to that annotation
        (the types :func:`durable_workflow.activity.defn` lists for
        ``typed=True``); a mismatch raises
        :class:`~durable_workflow.errors.TypedValueError`, which names the
        field path but never the value. Without it the plain value is returned.

        Raises :class:`~durable_workflow.errors.WorkflowFailed`,
        :class:`~durable_workflow.errors.WorkflowCancelled`, or
        :class:`~durable_workflow.errors.WorkflowTerminated` if the workflow
        ended in a non-success state. A persisted execution or run deadline
        raises :class:`~durable_workflow.errors.WorkflowTimedOut`; a caller's
        :class:`TimeoutError` means ``timeout`` seconds elapsed while waiting.

        ``poll_interval`` is the longest delay between two reads; the first
        ones follow each other faster. When no worker can take the run's next
        task, a warning says so after 5 and 30 seconds, and the
        :class:`TimeoutError` repeats it.

        The wait outlasts an outage of the Server: a read without an answer, or
        with status 429, 502, 503 or 504, is repeated until ``timeout``. The
        :class:`TimeoutError` then says how long the Server was away.
        """
        if result_type is not None:
            validate_annotation(result_type, "result_type")
        deadline = asyncio.get_running_loop().time() + timeout
        selected_run_id = handle.run_id or None
        visited: set[str] = set()
        waiting = WaitingRun(self, handle.workflow_id, timeout)
        read = WaitingReads(self, f'workflow "{handle.workflow_id}"', timeout)
        delays = result_poll_delays(poll_interval)
        while True:
            if selected_run_id is None:
                desc = await read(partial(self.describe_workflow, handle.workflow_id))
            else:
                desc = await read(partial(self._describe_workflow_execution, handle.workflow_id, selected_run_id))
                if desc.run_id is not None and desc.run_id != selected_run_id:
                    raise WorkflowFailed("the server returned a different run from the selected workflow run")
            status = desc.status
            terminal = status in (
                "completed", "failed", "terminated", "canceled", "cancelled", "timed_out", "continued",
            )
            if terminal:
                run_id = selected_run_id or desc.run_id
                if (status == "completed" and desc._output_from_envelope and desc.run_id is not None
                        and desc.run_id == run_id):
                    # The status read already carries this run's decoded output;
                    # the history is only needed for a non-success outcome.
                    if result_type is None:
                        return desc.output
                    return decode_payload_value(desc.output, result_type, "workflow result")
                if run_id is None:
                    raise WorkflowFailed("no run_id available to fetch history")
                kind, value = await read(partial(
                    self._run_terminal_outcome, handle.workflow_id, run_id, desc, result_type,
                ))
                if kind == "result":
                    return value
                if kind == "no_terminal_event":
                    if status == "completed" and self._payload_protection is not None:
                        raise PayloadProtectionError("payload_protection_required")
                    return None
                visited.add(run_id)
                successor = value if isinstance(value, str) and value else (
                    await read(partial(self.describe_workflow, handle.workflow_id))
                ).run_id
                if successor is None or successor in visited:
                    raise WorkflowFailed(
                        f"workflow {handle.workflow_id} run {run_id} continued as new, but its "
                        "successor run could not be followed"
                    )
                selected_run_id = successor
            if asyncio.get_running_loop().time() > deadline:
                raise TimeoutError(waiting.explained(
                    f"workflow {handle.workflow_id} not terminal after {timeout}s (status={status})"
                ))
            if not terminal:
                await waiting.check(desc.run_id or selected_run_id)
                await asyncio.sleep(min(next(delays), waiting.next_check()))

    # ── Schedules ─────────────────────────────────────────────────────
    def get_schedule_handle(self, schedule_id: str) -> ScheduleHandle:
        """Return a :class:`ScheduleHandle` bound to an existing schedule.

        Does not round-trip to the server. Use :meth:`describe_schedule` via
        the handle when you need to verify the schedule actually exists.
        """
        return ScheduleHandle(self, schedule_id=schedule_id)

    def _schedule_action_payload(self, action: ScheduleAction, schedule_id: str | None) -> dict[str, Any]:
        def encode_input(value: list[Any]) -> dict[str, Any]:
            return self._payload_envelope(
                value,
                kind="schedule_input",
                workflow_type=action.workflow_type,
                schedule_id=schedule_id,
                task_queue=action.task_queue,
            )

        body = action.to_dict(input_encoder=encode_input)
        if action.input is None and self._payload_protection is not None:
            body["input"] = encode_input([])
        return body

    async def create_schedule(
        self,
        *,
        schedule_id: str | None = None,
        spec: ScheduleSpec,
        action: ScheduleAction,
        overlap_policy: str | None = None,
        jitter_seconds: int | None = None,
        max_runs: int | None = None,
        memo: dict[str, Any] | None = None,
        search_attributes: dict[str, Any] | None = None,
        paused: bool = False,
        note: str | None = None,
    ) -> ScheduleHandle:
        """Create a new schedule and return a handle bound to it.

        ``spec`` describes when the schedule fires (cron expressions,
        intervals, calendars); ``action`` describes what it starts (typically
        a workflow). ``overlap_policy`` controls what happens when a fire
        would overlap an already-running action — ``skip``, ``buffer_one``,
        ``buffer_all``, ``cancel_other``, or ``terminate_other``. Pass
        ``paused=True`` to create the schedule in a paused state and resume
        it later with :meth:`resume_schedule`.
        """
        body: dict[str, Any] = {
            "spec": spec.to_dict(),
            "action": self._schedule_action_payload(action, schedule_id),
        }
        if schedule_id is not None:
            body["schedule_id"] = schedule_id
        if overlap_policy is not None:
            body["overlap_policy"] = overlap_policy
        if jitter_seconds is not None:
            body["jitter_seconds"] = jitter_seconds
        if max_runs is not None:
            body["max_runs"] = max_runs
        if memo is not None:
            body["memo"] = memo
        if search_attributes is not None:
            self._warn_json_payload_size(
                search_attributes,
                kind="schedule_search_attributes",
                schedule_id=schedule_id,
            )
            body["search_attributes"] = search_attributes
        if paused:
            body["paused"] = True
        if note is not None:
            body["note"] = note
        data = await self._request("POST", "/schedules", json=body, protected_payload_slots=(("action", "input"),))
        sid = data.get("schedule_id", schedule_id or "")
        return ScheduleHandle(self, schedule_id=sid)

    async def list_schedules(
        self,
        *,
        status: str | None = None,
        workflow_type: str | None = None,
        query: str | None = None,
        page_size: int | None = None,
        next_page_token: str | None = None,
    ) -> ScheduleList:
        """Return one server-filtered schedule visibility page.

        Status, workflow type, and visibility-query filters combine with AND
        semantics. Continuation tokens are opaque: pass a non-null token back
        unchanged with the same namespace and filters. ``None`` terminates the
        traversal. The server validates page sizes, predicates, and cursors.
        """
        params: dict[str, str] = {}
        if status is not None:
            params["status"] = status
        if workflow_type is not None:
            params["workflow_type"] = workflow_type
        if query is not None:
            params["query"] = query
        if page_size is not None:
            params["page_size"] = str(page_size)
        if next_page_token is not None:
            params["next_page_token"] = next_page_token

        qs = urlencode(params)
        path = f"/schedules?{qs}" if qs else "/schedules"
        data = await self._request("GET", path, context="schedule.list")
        items = data.get("schedules", [])
        schedules = [
            ScheduleDescription(
                schedule_id=item.get("schedule_id", ""),
                status=item.get("status"),
                spec=item.get("spec"),
                action=item.get("action"),
                overlap_policy=item.get("overlap_policy"),
                note=item.get("note"),
                memo=item.get("memo") if isinstance(item.get("memo"), dict) else None,
                search_attributes=(
                    item.get("search_attributes")
                    if isinstance(item.get("search_attributes"), dict)
                    else None
                ),
                jitter_seconds=item.get("jitter_seconds"),
                max_runs=item.get("max_runs"),
                remaining_actions=item.get("remaining_actions"),
                fires_count=item.get("fires_count", 0),
                failures_count=item.get("failures_count", 0),
                next_fire_at=item.get("next_fire_at"),
                last_fired_at=item.get("last_fired_at"),
                latest_workflow_instance_id=item.get("latest_workflow_instance_id"),
                paused_at=item.get("paused_at"),
                created_at=item.get("created_at"),
                updated_at=item.get("updated_at"),
                info=item.get("info") if isinstance(item.get("info"), dict) else None,
            )
            for item in items
        ]
        return ScheduleList(
            schedules=schedules,
            next_page_token=data.get("next_page_token"),
        )

    async def describe_schedule(self, schedule_id: str) -> ScheduleDescription:
        """Return the server's current view of a schedule, including status and fire counters."""
        data = await self._request("GET", f"/schedules/{_path_segment(schedule_id)}", context=schedule_id)
        return ScheduleDescription(
            schedule_id=data.get("schedule_id", schedule_id),
            status=data.get("status"),
            spec=data.get("spec"),
            action=data.get("action"),
            overlap_policy=data.get("overlap_policy"),
            note=data.get("note"),
            memo=data.get("memo"),
            search_attributes=data.get("search_attributes"),
            jitter_seconds=data.get("jitter_seconds"),
            max_runs=data.get("max_runs"),
            remaining_actions=data.get("remaining_actions"),
            fires_count=data.get("fires_count", 0),
            failures_count=data.get("failures_count", 0),
            next_fire_at=data.get("next_fire_at"),
            last_fired_at=data.get("last_fired_at"),
            latest_workflow_instance_id=data.get("latest_workflow_instance_id"),
            paused_at=data.get("paused_at"),
            created_at=data.get("created_at"),
            updated_at=data.get("updated_at"),
            info=data.get("info"),
        )

    async def update_schedule(
        self,
        schedule_id: str,
        *,
        spec: ScheduleSpec | None = None,
        action: ScheduleAction | None = None,
        overlap_policy: str | None = None,
        jitter_seconds: int | None = None,
        max_runs: int | None = None,
        memo: dict[str, Any] | None = None,
        search_attributes: dict[str, Any] | None = None,
        note: str | None = None,
    ) -> None:
        """Update one or more fields of an existing schedule.

        Pass ``None`` for any field you don't want to change. Unknown fields
        are ignored by the server.
        """
        body: dict[str, Any] = {}
        if spec is not None:
            body["spec"] = spec.to_dict()
        if action is not None:
            body["action"] = self._schedule_action_payload(action, schedule_id)
        if overlap_policy is not None:
            body["overlap_policy"] = overlap_policy
        if jitter_seconds is not None:
            body["jitter_seconds"] = jitter_seconds
        if max_runs is not None:
            body["max_runs"] = max_runs
        if memo is not None:
            body["memo"] = memo
        if search_attributes is not None:
            self._warn_json_payload_size(
                search_attributes,
                kind="schedule_search_attributes",
                schedule_id=schedule_id,
            )
            body["search_attributes"] = search_attributes
        if note is not None:
            body["note"] = note
        await self._request(
            "PUT", f"/schedules/{_path_segment(schedule_id)}", json=body, context=schedule_id,
            protected_payload_slots=(("action", "input"),) if action is not None else (),
        )

    async def pause_schedule(self, schedule_id: str, *, note: str | None = None) -> None:
        """Pause a schedule so it stops firing until resumed.

        Optional ``note`` is recorded as operator metadata on the pause
        event. Pausing does not cancel workflows that are already running.
        """
        body: dict[str, Any] = {}
        if note is not None:
            body["note"] = note
        await self._request("POST", f"/schedules/{_path_segment(schedule_id)}/pause", json=body, context=schedule_id)

    async def resume_schedule(self, schedule_id: str, *, note: str | None = None) -> None:
        """Resume a paused schedule so it begins firing again."""
        body: dict[str, Any] = {}
        if note is not None:
            body["note"] = note
        await self._request("POST", f"/schedules/{_path_segment(schedule_id)}/resume", json=body, context=schedule_id)

    async def trigger_schedule(
        self, schedule_id: str, *, overlap_policy: str | None = None
    ) -> ScheduleTriggerResult:
        """Fire a schedule immediately, outside its normal schedule.

        The ``overlap_policy`` override applies only to this one manual fire.
        The returned :class:`ScheduleTriggerResult` reports whether the fire
        was accepted or skipped (e.g. due to overlap).
        """
        body: dict[str, Any] = {}
        if overlap_policy is not None:
            body["overlap_policy"] = overlap_policy
        data = await self._request(
            "POST", f"/schedules/{_path_segment(schedule_id)}/trigger", json=body, context=schedule_id,
        )
        return ScheduleTriggerResult(
            schedule_id=data.get("schedule_id", schedule_id),
            outcome=data.get("outcome", ""),
            workflow_id=data.get("workflow_id"),
            run_id=data.get("run_id"),
            reason=data.get("reason"),
            buffer_depth=data.get("buffer_depth"),
        )

    async def delete_schedule(self, schedule_id: str) -> None:
        """Delete a schedule. Running workflows the schedule already started are unaffected."""
        await self._request("DELETE", f"/schedules/{_path_segment(schedule_id)}", context=schedule_id)

    async def backfill_schedule(
        self,
        schedule_id: str,
        *,
        start_time: str,
        end_time: str,
        overlap_policy: str | None = None,
    ) -> ScheduleBackfillResult:
        """Fire a schedule for every would-have-been moment in ``[start_time, end_time)``.

        The start is inclusive and the end is exclusive. An occurrence equal
        to ``end_time`` is excluded and belongs to the next adjacent window.
        Times are ISO-8601 strings. Useful to replay a period the schedule
        was paused or to seed historical runs. The returned
        :class:`ScheduleBackfillResult` reports how many fires were attempted
        and the outcome of each.
        """
        body: dict[str, Any] = {
            "start_time": start_time,
            "end_time": end_time,
        }
        if overlap_policy is not None:
            body["overlap_policy"] = overlap_policy
        data = await self._request(
            "POST", f"/schedules/{_path_segment(schedule_id)}/backfill", json=body, context=schedule_id,
        )
        return ScheduleBackfillResult(
            schedule_id=data.get("schedule_id", schedule_id),
            outcome=data.get("outcome", ""),
            fires_attempted=data.get("fires_attempted", 0),
            results=data.get("results"),
        )

    async def get_schedule_history(
        self,
        schedule_id: str,
        *,
        limit: int | None = None,
        after_sequence: int | None = None,
    ) -> ScheduleHistoryPage:
        """Return one page of the audit history stream for a schedule.

        The page is ordered by ``sequence`` ascending. Use
        ``after_sequence=page.next_cursor`` to request the next page while
        ``page.has_more`` is ``True``, or call :meth:`iter_schedule_history`
        to walk every remaining event with paging hidden.

        History is available for deleted schedules: the audit stream
        records ``ScheduleDeleted`` and survives the schedule's removal
        exactly so operators can review what happened.

        ``limit`` is clamped by the server between 1 and 500 (default
        100). ``after_sequence`` must be a non-negative integer; invalid
        values raise :class:`~durable_workflow.errors.InvalidArgument`
        through the shared 4xx mapping.
        """
        if limit is not None and limit < 1:
            raise ValueError("limit must be >= 1")
        if after_sequence is not None and after_sequence < 0:
            raise ValueError("after_sequence must be >= 0")

        params: dict[str, str] = {}
        if limit is not None:
            params["limit"] = str(limit)
        if after_sequence is not None:
            params["after_sequence"] = str(after_sequence)

        path = f"/schedules/{_path_segment(schedule_id)}/history"
        if params:
            path = f"{path}?{urlencode(params)}"

        data = await self._request("GET", path, context=schedule_id)
        raw_events = data.get("events") or []
        events = [
            ScheduleHistoryEvent(
                sequence=int(item.get("sequence", 0)),
                event_type=item.get("event_type"),
                recorded_at=item.get("recorded_at"),
                workflow_instance_id=item.get("workflow_instance_id"),
                workflow_run_id=item.get("workflow_run_id"),
                payload=item.get("payload") if isinstance(item.get("payload"), dict) else None,
                id=item.get("id"),
            )
            for item in raw_events
        ]

        raw_cursor = data.get("next_cursor")
        next_cursor: int | None
        if raw_cursor is None:
            next_cursor = None
        else:
            try:
                next_cursor = int(raw_cursor)
            except (TypeError, ValueError):
                next_cursor = None

        return ScheduleHistoryPage(
            schedule_id=data.get("schedule_id", schedule_id),
            events=events,
            has_more=bool(data.get("has_more", False)),
            next_cursor=next_cursor,
            namespace=data.get("namespace"),
        )

    async def iter_schedule_history(
        self,
        schedule_id: str,
        *,
        limit: int | None = None,
        after_sequence: int | None = None,
    ) -> AsyncIterator[ScheduleHistoryEvent]:
        """Yield every audit event for a schedule, paging under the hood.

        Each element is a :class:`ScheduleHistoryEvent`. Paging stops once
        the server reports ``has_more=False``.
        """
        cursor = after_sequence
        while True:
            page = await self.get_schedule_history(
                schedule_id,
                limit=limit,
                after_sequence=cursor,
            )
            for event in page.events:
                yield event
            if not page.has_more or page.next_cursor is None:
                return
            cursor = page.next_cursor

    # ── Worker protocol ────────────────────────────────────────────────
    async def register_worker(
        self,
        *,
        worker_id: str,
        task_queue: str,
        supported_workflow_types: list[str] | None = None,
        workflow_definition_fingerprints: dict[str, str] | None = None,
        workflow_command_contracts: dict[str, dict[str, Any]] | None = None,
        supported_activity_types: list[str] | None = None,
        max_concurrent_workflow_tasks: int | None = None,
        max_concurrent_activity_tasks: int | None = None,
        max_concurrent_worker_sessions: int | None = None,
        runtime: str = "python",
        sdk_version: str | None = None,
        build_id: str | None = None,
        capabilities: list[str] | None = None,
        capability_manifest: dict[str, dict[str, Any]],
        task_slots: dict[str, int] | None = None,
        process_metrics: dict[str, Any] | None = None,
        heartbeat_interval_seconds: int | None = None,
        supported_patch_ids: Sequence[str] | None = None,
    ) -> Any:
        """Register this process with the server as a worker for ``task_queue``.

        Called by :class:`~durable_workflow.Worker` at startup. Most
        applications should not call this directly — create a
        :class:`~durable_workflow.Worker` instead.

        With ``avro_json=True``, a registration that lists workflow types also
        lists ``avro_json_workflow_task_responses_v2`` when discovery advertises
        it with version 2 (never ``_v1``). Once the acknowledgement confirms
        it, this client sends the
        registration's token on the polls, history pages and completions whose
        answers may carry Avro JSON.
        """
        if capability_manifest is None:
            raise ValueError("capability_manifest is required for worker registration")
        if sdk_version is None:
            sdk_version = DEFAULT_SDK_VERSION
        if max_concurrent_workflow_tasks is not None and max_concurrent_workflow_tasks < 1:
            raise ValueError("max_concurrent_workflow_tasks must be at least 1")
        if max_concurrent_activity_tasks is not None and max_concurrent_activity_tasks < 1:
            raise ValueError("max_concurrent_activity_tasks must be at least 1")
        if max_concurrent_worker_sessions is not None and max_concurrent_worker_sessions < 1:
            raise ValueError("max_concurrent_worker_sessions must be at least 1")
        if (
            capabilities
            and _MESSAGE_STREAMS_CAPABILITY in capabilities
            and not _worker_protocol_supports_message_streams()
        ):
            raise ValueError("message streams require worker protocol 1.15 or newer")

        body: dict[str, Any] = {
            "worker_id": worker_id,
            "task_queue": task_queue,
            "runtime": runtime,
            "sdk_version": sdk_version,
            "supported_workflow_types": supported_workflow_types or [],
            "supported_activity_types": supported_activity_types or [],
            "capability_manifest": capability_manifest,
        }
        if workflow_definition_fingerprints is not None:
            body["workflow_definition_fingerprints"] = workflow_definition_fingerprints
        if workflow_command_contracts is not None:
            body["workflow_command_contracts"] = workflow_command_contracts
        if capabilities is not None:
            body["capabilities"] = [capability for capability in capabilities if capability]
        avro_json_responses = await self._avro_json_responses_requested(supported_workflow_types)
        if avro_json_responses and _avro_json_transport.WORKFLOW_TASK_RESPONSES not in body.get("capabilities", []):
            body["capabilities"] = [*body.get("capabilities", []), _avro_json_transport.WORKFLOW_TASK_RESPONSES]
        delivery_requested = bool(supported_activity_types) and (
            _activity_delivery.CAPABILITY in body.get("capabilities", [])
        )
        avro_json_arguments = delivery_requested and await self._avro_json_arguments_requested()
        if avro_json_arguments and _avro_json_transport.ACTIVITY_ARGUMENTS not in body["capabilities"]:
            body["capabilities"] = [*body["capabilities"], _avro_json_transport.ACTIVITY_ARGUMENTS]
        if build_id is not None:
            body["build_id"] = build_id
        if max_concurrent_workflow_tasks is not None:
            body["max_concurrent_workflow_tasks"] = max_concurrent_workflow_tasks
        if max_concurrent_activity_tasks is not None:
            body["max_concurrent_activity_tasks"] = max_concurrent_activity_tasks
        if max_concurrent_worker_sessions is not None:
            body["max_concurrent_worker_sessions"] = max_concurrent_worker_sessions
        if task_slots is not None:
            body["task_slots"] = task_slots
        if process_metrics is not None:
            body["process_metrics"] = process_metrics
        if heartbeat_interval_seconds is not None:
            body["heartbeat_interval_seconds"] = heartbeat_interval_seconds
        if supported_patch_ids is not None:
            body["supported_patch_ids"] = list(supported_patch_ids)
        session = (self.namespace, worker_id)
        self._continue_as_new_target_workers.discard(session)
        ack = await self._request("POST", "/worker/register", worker=True, json=body)
        if _continue_as_new.registration_supports_target(ack, worker_id, self.namespace, task_queue):
            self._continue_as_new_target_workers.add(session)
        # Remember the registration token for this worker's later lease
        # requests when the server verifies it, so low-level callers prove
        # their leases the same way a Worker does.
        self._set_lease_registration_token(worker_id, _advertised_lease_token(ack, worker_id))
        avro_json_token = _avro_json_transport.registration_token(ack, worker_id) if avro_json_responses else None
        if avro_json_token is None:
            self._avro_json_response_tokens.pop(worker_id, None)
        else:
            self._avro_json_response_tokens[worker_id] = avro_json_token
        delivery_token = _activity_delivery.confirmed_token(
            ack, worker_id=worker_id, namespace=self.namespace, task_queue=task_queue,
        ) if delivery_requested else None
        if delivery_token is None:
            self._activity_delivery_tokens.pop(worker_id, None)
        else:
            self._activity_delivery_tokens[worker_id] = delivery_token
        flags = ack.get("capabilities") if isinstance(ack, dict) else None
        arguments_token = delivery_token if (
            avro_json_arguments and delivery_token is not None
            and _avro_json_transport.activity_arguments_advertised(ack.get("server_capabilities"))
            and (not isinstance(flags, list) or _avro_json_transport.ACTIVITY_ARGUMENTS in flags)
        ) else None
        if arguments_token is None:
            self._avro_json_argument_tokens.pop(worker_id, None)
        else:
            self._avro_json_argument_tokens[worker_id] = arguments_token
        return ack

    async def _avro_json_arguments_requested(self) -> bool:
        """Whether a provisional-delivery registration should ask for Avro JSON activity arguments.

        Only version 2 is requested, and only when discovery also advertises
        provisional delivery, which the projection is granted with.
        """
        if not self.avro_json or self._payload_protection is not None:
            return False
        info = self._cluster_info
        if info is None:
            try:
                info = await self._runtime_discovery(
                    operation="Avro JSON activity arguments",
                    required_path=f"worker_protocol.server_capabilities.{_avro_json_transport.ACTIVITY_ARGUMENTS}",
                )
            except Exception:  # noqa: BLE001 - binary needs no discovery
                return False
        return (_avro_json_transport.discovery_activity_arguments_advertised(info)
                and _activity_delivery.discovery_advertised(info))

    def activity_delivery_negotiated(self, worker_id: str) -> bool:
        """Whether ``worker_id``'s live registration negotiated provisional activity delivery.

        When it did, its activity polls may answer with a reserved delivery
        that :meth:`poll_activity_task` admits (or, while draining, releases)
        before returning it. See the server's activity delivery admission
        contract.
        """
        return worker_id in self._activity_delivery_tokens

    async def _avro_json_responses_requested(self, supported_workflow_types: list[str] | None) -> bool:
        """Whether a registration should ask for Avro JSON workflow-task responses."""
        if not self.avro_json or not supported_workflow_types or self._payload_protection is not None:
            return False
        info = self._cluster_info
        if info is None:
            try:
                info = await self._runtime_discovery(
                    operation="Avro JSON workflow-task responses",
                    required_path=f"worker_protocol.server_capabilities.{_avro_json_transport.WORKFLOW_TASK_RESPONSES}",
                )
            except Exception:  # noqa: BLE001 - binary needs no discovery
                return False
        return _avro_json_transport.discovery_responses_advertised(info)

    async def create_worker_session(
        self, worker_id: str, options: WorkerSessionOptions
    ) -> dict[str, Any]:
        return cast(dict[str, Any], await self._request(
            "POST", "/worker/sessions", worker=True,
            json={"worker_id": worker_id, **options.to_wire()},
        ))

    async def renew_worker_session(
        self, worker_id: str, session_id: str, lease_seconds: int
    ) -> dict[str, Any]:
        if lease_seconds < 1:
            raise ValueError("worker session lease_seconds must be positive")
        return cast(dict[str, Any], await self._request(
            "POST", f"/worker/sessions/{_path_segment(session_id)}/heartbeat", worker=True,
            json={"worker_id": worker_id, "lease_seconds": lease_seconds},
        ))

    async def close_worker_session(
        self, worker_id: str, session_id: str, reason: str = "worker_shutdown"
    ) -> dict[str, Any]:
        return cast(dict[str, Any], await self._request(
            "DELETE", f"/worker/sessions/{_path_segment(session_id)}", worker=True,
            json={"worker_id": worker_id, "reason": reason},
        ))

    async def deregister_worker_registration(
        self, worker_id: str, *, registration_token: str | None = None, timeout: float | None = None,
        expected_namespace: str | None = None,
    ) -> dict[str, Any]:
        """Remove this runtime's successful worker-plane registration.

        Called by :class:`~durable_workflow.Worker` after its pollers and
        in-flight tasks have drained. This is distinct from the operator-only
        :meth:`deregister_worker` control-plane management operation. Returns
        the worker deregistration envelope, including recovered workflow-task
        count. With a registration token, use the runtime's generation-fenced
        receipt endpoint. Each call makes one attempt: Worker owns safe retries
        and the remaining shutdown budget. An unfenced DELETE cannot safely be
        repeated after an uncertain response because the worker ID may be reused.
        ``expected_namespace`` is a local registration-scope precondition, not
        a namespace override.
        """
        if expected_namespace is not None and self.namespace != expected_namespace:
            raise RuntimeError("worker registration namespace changed; registration removal is unconfirmed")
        if registration_token is None:
            # A worker that proves its leases is released only through the
            # fenced route, which checks the token this client holds for it.
            registration_token = self._lease_registration_tokens.get(worker_id)
        if registration_token is not None and (
            not isinstance(registration_token, str) or re.fullmatch(r"[a-f0-9]{32}", registration_token) is None
        ):
            raise ValueError("registration_token must contain exactly 32 lowercase hexadecimal characters")
        self._continue_as_new_target_workers.discard((self.namespace, worker_id))
        fenced = registration_token is not None
        try:
            data = await self._request(
                "POST" if fenced else "DELETE",
                f"/worker/registrations/{_path_segment(worker_id)}" + ("/deregister" if fenced else ""),
                worker=True,
                context=worker_id,
                json={"registration_token": registration_token} if fenced else None,
                timeout=timeout,
                retry=False,
            )
        except ServerError as error:
            if not fenced and error.status == 404 and error.reason() == "worker_not_found":
                return {
                    "worker_id": worker_id,
                    "outcome": "already_deregistered",
                    "recovered_workflow_task_count": 0,
                }
            raise
        if not self._valid_worker_deregistration_response(data, worker_id, registration_token):
            raise ServerError(
                200,
                {
                    "reason": "invalid_worker_deregistration_response",
                    "message": "expected a deregistration receipt for this worker registration",
                },
            )
        if self._lease_registration_tokens.get(worker_id) == registration_token:
            self._set_lease_registration_token(worker_id, None)
        for tokens in (self._avro_json_response_tokens, self._activity_delivery_tokens,
                       self._avro_json_argument_tokens):
            if tokens.get(worker_id) == registration_token:
                tokens.pop(worker_id, None)
        return cast(dict[str, Any], data)

    @staticmethod
    def _valid_worker_deregistration_response(data: Any, worker_id: str, token: str | None) -> bool:
        if not isinstance(data, dict):
            return False
        count = data.get("recovered_workflow_task_count")
        return (
            data.get("worker_id") == worker_id
            and data.get("outcome") == "deregistered"
            and type(count) is int and count >= 0
            and (token is None or data.get("registration_token") == token)
        )

    async def heartbeat_worker(
        self,
        *,
        worker_id: str,
        task_slots: dict[str, int] | None = None,
        process_metrics: dict[str, Any] | None = None,
        heartbeat_interval_seconds: int | None = None,
    ) -> Any:
        """Send a worker-fleet heartbeat to refresh liveness and report state.

        Workers should call this on a steady cadence (default 60s, advertised
        by the server in the register/heartbeat acknowledgement) so operators
        can answer "what workers are polling task queue X right now, what's
        their slot capacity, when did each last check in" via the worker
        management API, the CLI worker listing, and the operator Worker
        Status view.

        ``task_slots`` is an optional dict with any subset of
        ``workflow_available``, ``activity_available``, ``session_available``
        — the count of currently free slots for each family. The server
        clamps each value into ``[0, max_concurrent_*]``.

        ``process_metrics`` is an optional dict with any subset of
        ``cpu_percent``, ``memory_bytes``, ``process_uptime_seconds``,
        ``process_id``, ``process_started_at``, and ``host`` — the SDK
        reports only what it has cheap access to, and the server records
        exactly what was reported.

        Returns the server acknowledgement, which includes the advertised
        ``heartbeat_interval_seconds`` and ``stale_after_seconds`` so the
        worker can adapt its cadence on the fly.

        Most applications create a :class:`~durable_workflow.Worker`, which
        runs this on a background asyncio task — call this directly only when
        driving the worker protocol by hand (smoke tests, custom runtimes).
        """
        body: dict[str, Any] = {"worker_id": worker_id}
        if task_slots:
            body["task_slots"] = task_slots
        if process_metrics:
            body["process_metrics"] = process_metrics
        if heartbeat_interval_seconds is not None:
            body["heartbeat_interval_seconds"] = heartbeat_interval_seconds
        return await self._request("POST", "/worker/heartbeat", worker=True, json=body)

    async def poll_workflow_task_response(
        self,
        *,
        worker_id: str,
        task_queue: str,
        timeout: float = 35.0,
        build_id: str | None = None,
        history_page_size: int | None = None,
        poll_request_id: str | None = None,
        task_kinds: Sequence[str] | None = None,
        worker_protocol_version: str | None = None,
    ) -> dict[str, Any]:
        """Long-poll for the next workflow task on ``task_queue``.

        Returns the full worker-protocol response envelope, including
        ``poll_status`` when the server has no task to lease. Worker-plane
        endpoint — most applications use :class:`~durable_workflow.Worker`
        rather than calling this directly. ``timeout`` controls the server
        long-poll window; the HTTP request uses a small grace margin.

        ``task_kinds`` opts into the Server's multiplexed workflow-work poll
        contract. Validator-capable workers pass ``("workflow",
        "update_validation")`` so one admission reservation and one long poll
        can discover either kind without leasing more work than the worker can
        execute. Servers advertise this additive request shape through
        ``worker_protocol.server_capabilities.synchronous_update_validation``.
        """
        body: dict[str, Any] = {
            "worker_id": worker_id,
            "task_queue": task_queue,
            "poll_request_id": poll_request_id or f"wf-poll-{uuid.uuid4().hex}",
        }
        timeout_seconds = _worker_poll_timeout_seconds(timeout)
        if timeout_seconds is not None:
            body["timeout_seconds"] = timeout_seconds
        if build_id:
            body["build_id"] = build_id
        if history_page_size is not None:
            body["history_page_size"] = history_page_size
        if task_kinds is not None:
            if isinstance(task_kinds, str):
                raise ValueError("task_kinds must be a sequence of task-kind strings")
            normalized_task_kinds = list(task_kinds)
            if not normalized_task_kinds or any(
                not isinstance(task_kind, str) or task_kind == ""
                for task_kind in normalized_task_kinds
            ):
                raise ValueError("task_kinds must contain at least one non-empty string")
            if len(set(normalized_task_kinds)) != len(normalized_task_kinds):
                raise ValueError("task_kinds must not contain duplicates")
            body["task_kinds"] = normalized_task_kinds
        http_timeout = _worker_poll_http_timeout(timeout)

        for _ in range(2):
            try:
                data = await self._request(
                    "POST",
                    "/worker/workflow-tasks/poll",
                    worker=True,
                    json=body,
                    timeout=http_timeout,
                    worker_protocol_version=worker_protocol_version,
                )
            except httpx.TimeoutException:
                continue

            return data if isinstance(data, dict) else {}

        return {"task": None, "poll_status": "timeout"}

    async def poll_workflow_task(
        self,
        *,
        worker_id: str,
        task_queue: str,
        timeout: float = 35.0,
        build_id: str | None = None,
        history_page_size: int | None = None,
        poll_request_id: str | None = None,
        task_kinds: Sequence[str] | None = None,
        worker_protocol_version: str | None = None,
    ) -> Any:
        """Long-poll for the next workflow task on ``task_queue``.

        Returns the task payload, or ``None`` on poll timeout. Worker-plane
        endpoint — most applications use :class:`~durable_workflow.Worker`
        rather than calling this directly. ``timeout`` controls the server
        long-poll window; the HTTP request uses a small grace margin.
        """
        data = await self.poll_workflow_task_response(
            worker_id=worker_id,
            task_queue=task_queue,
            timeout=timeout,
            build_id=build_id,
            history_page_size=history_page_size,
            poll_request_id=poll_request_id,
            task_kinds=task_kinds,
            **({"worker_protocol_version": worker_protocol_version} if worker_protocol_version is not None else {}),
        )

        return data.get("task")

    async def complete_workflow_task(
        self,
        *,
        task_id: str,
        lease_owner: str,
        workflow_task_attempt: int,
        commands: list[dict[str, Any]],
        message_stream_cursors: list[dict[str, Any]] | None = None,
        message_stream_waits: list[dict[str, Any]] | None = None,
        sticky_cache: dict[str, Any] | None = None,
        condition_wait_resolution_clock_wait_id: str | None = None,
        _protected_completion: _ProtectedWorkerCompletion | None = None,
        worker_protocol_version: str | None = None,
    ) -> Any:
        """Report successful execution of a workflow task with its emitted commands.

        Worker-plane endpoint, called by :class:`~durable_workflow.Worker`.
        ``commands`` is the list of serialized commands the workflow yielded
        for this task. An empty list acknowledges waiting for already scheduled
        history without reporting a workflow failure or scheduling another operation.
        ``condition_wait_resolution_clock_wait_id`` confirms the marked
        condition wait this task first ran past (server#1424). With it, an
        empty list is still sent as a completion that carries the
        confirmation, so the satisfaction is recorded.
        """
        protected_slots: tuple[tuple[str | int, ...], ...] = ()
        expected_namespace = None
        if self._payload_protection is not None:
            if message_stream_cursors or message_stream_waits:
                raise PayloadProtectionError("payload_envelope_unsupported")
            protected_slots = _protected_workflow_payload_slots(commands)
            expected_namespace = _protected_completion.namespace if _protected_completion else self.namespace
            if self.namespace != expected_namespace:
                raise PayloadProtectionError("payload_authentication_failed")
        if (message_stream_cursors or message_stream_waits) and not _worker_protocol_supports_message_streams():
            raise ValueError("message stream completion metadata requires worker protocol 1.15 or newer")

        if not commands and condition_wait_resolution_clock_wait_id is None:
            if message_stream_cursors or message_stream_waits:
                raise ValueError("Message stream completion metadata requires nonempty commands.")
            return await self.fail_workflow_task(
                task_id=task_id,
                lease_owner=lease_owner,
                workflow_task_attempt=workflow_task_attempt,
                message="Workflow task waiting for scheduled history.",
                failure_type="WorkflowTaskWaitingForHistory",
                worker_protocol_version=worker_protocol_version,
            )

        supports_target = (self.namespace, lease_owner) in self._continue_as_new_target_workers
        continuation_protocol = None
        for command in commands:
            is_continuation = command.get("type") == "continue_as_new"
            if "target_build" in command:
                if not is_continuation or not _continue_as_new.valid_target(command["target_build"]):
                    raise ValueError("invalid_target_build: use the exact inherited or promoted continuation target")
                if not supports_target:
                    raise ContinueAsNewTargetUnsupported()
            if is_continuation and supports_target:
                continuation_protocol = _continue_as_new.WORKER_PROTOCOL

        body: dict[str, Any] = {
            "lease_owner": lease_owner,
            "workflow_task_attempt": workflow_task_attempt,
            "commands": [
                self._with_observability_context(command)
                if command.get("type") in {"start_child_workflow", "continue_as_new"} else command
                for command in commands
            ] if self._observability_capability else commands,
        }
        if message_stream_cursors:
            body["message_stream_cursors"] = message_stream_cursors
        if message_stream_waits:
            body["message_stream_waits"] = message_stream_waits
        if sticky_cache is not None:
            body["sticky_cache"] = sticky_cache
        if condition_wait_resolution_clock_wait_id is not None:
            body["condition_wait_resolution_clock_wait_id"] = condition_wait_resolution_clock_wait_id
        return await self._request(
            "POST", f"/worker/workflow-tasks/{_path_segment(task_id)}/complete", worker=True, json=body,
            context="task_completion",
            worker_protocol_version=worker_protocol_version or continuation_protocol,
            protected_payload_slots=protected_slots,
            protected_completion=_protected_completion,
            expected_namespace=expected_namespace,
        )

    async def fail_workflow_task(
        self,
        *,
        task_id: str,
        lease_owner: str,
        workflow_task_attempt: int,
        message: str,
        failure_type: str | None = None,
        stack_trace: str | None = None,
        failure_reason: str | None = None,
        failure_sequence: int | None = None,
        failure_codec_error: str | None = None,
        worker_protocol_version: str | None = None,
    ) -> Any:
        """Report a workflow task failure without closing the run.

        Worker-plane endpoint. Task failures (e.g. non-determinism) are
        distinct from workflow failures (``FailWorkflow`` commands).
        The runtime may block incompatible replay until compatible code and
        a supported repair are available instead of automatically retrying it.
        ``failure_codec_error`` is a fixed lower-case code that names a payload
        decode failure, such as ``value_kind_mismatch``.
        """
        continuation_protocol = None
        if failure_reason == _continue_as_new.PROMOTED_BUILD_UNAVAILABLE:
            if (self.namespace, lease_owner) not in self._continue_as_new_target_workers:
                raise ContinueAsNewTargetUnsupported()
            continuation_protocol = _continue_as_new.WORKER_PROTOCOL
        failure: dict[str, Any] = {"message": message}
        if failure_type is not None:
            failure["type"] = failure_type
        if failure_reason is not None:
            failure["reason"] = failure_reason
        if failure_sequence is not None:
            # The history sequence of the event the failure concerns.
            if type(failure_sequence) is not int or not 0 < failure_sequence <= 2**63 - 1:
                raise ValueError("failure_sequence must be a history sequence from 1 to 2**63 - 1")
            failure["sequence"] = failure_sequence
        if failure_codec_error is not None:
            if type(failure_codec_error) is not str or _CODEC_ERROR_CODE.fullmatch(failure_codec_error) is None:
                raise ValueError("failure_codec_error must be a lower-case code of at most 64 characters")
            failure["codec_error"] = failure_codec_error
        if stack_trace is not None:
            failure["stack_trace"] = stack_trace
        body: dict[str, Any] = {
            "lease_owner": lease_owner,
            "workflow_task_attempt": workflow_task_attempt,
            "failure": failure,
        }
        return await self._request(
            "POST", f"/worker/workflow-tasks/{_path_segment(task_id)}/fail", worker=True, json=body,
            worker_protocol_version=worker_protocol_version or continuation_protocol,
        )

    async def heartbeat_workflow_task(
        self,
        *,
        task_id: str,
        lease_owner: str,
        workflow_task_attempt: int,
    ) -> Any:
        """Renew a leased workflow task while in-process work is running."""
        return await self._request(
            "POST",
            f"/worker/workflow-tasks/{_path_segment(task_id)}/heartbeat",
            worker=True,
            json={
                "lease_owner": lease_owner,
                "workflow_task_attempt": workflow_task_attempt,
            },
        )

    async def _release_unsupported_workflow_patch(
        self, *, kind: Literal["workflow", "query", "update_validation"], task_id: str,
        lease_owner: str, attempt: int, registration_token: str,
        change_id: str, recorded_version: int, run_id: str | None = None,
    ) -> bool:
        family, action, id_field, attempt_field = {
            "workflow": ("workflow-tasks", "fail", "task_id", "workflow_task_attempt"),
            "query": ("query-tasks", "fail", "query_task_id", "query_task_attempt"),
            "update_validation": (
                "update-validation-tasks", "reject", "update_validation_task_id", "update_validation_attempt",
            ),
        }[kind]
        receipt = await self._request(
            "POST", f"/worker/{family}/{_path_segment(task_id)}/{action}", worker=True,
            worker_protocol_version=TURN_PROTOCOL if kind == "workflow" else None,
            json={
                "lease_owner": lease_owner,
                attempt_field: attempt,
                "registration_token": registration_token,
                "failure": {
                    "type": "worker_incompatibility",
                    "message": "Worker lacks support for this patch.",
                    "reason": "unsupported_workflow_patch",
                    "change_id": change_id,
                    "recorded_version": recorded_version,
                },
            },
        )
        return (
            isinstance(receipt, dict) and receipt.get(id_field) == task_id and receipt.get(attempt_field) == attempt
            and receipt.get("outcome") == "released" and receipt.get("recorded") is True
            and receipt.get("reason") == "unsupported_workflow_patch"
            and (kind != "workflow" or receipt.get("run_id") == run_id)
        )

    async def _release_unsupported_sdk_behavior_flag(
        self, *, task_id: str, lease_owner: str, attempt: int, registration_token: str,
        flag_id: str, turn_sequence: int, run_id: str | None,
    ) -> bool:
        """Release a workflow claim whose effective SDK behaviour flag is unknown.

        Worker protocol 1.24 (sdk-python#516). The report carries no
        ``failure``, so the Server consumes no application retry and keeps
        the turn for a worker that knows the flag.
        """
        receipt = await self._request(
            "POST", f"/worker/workflow-tasks/{_path_segment(task_id)}/fail", worker=True,
            worker_protocol_version=TURN_PROTOCOL,
            json={
                "lease_owner": lease_owner,
                "workflow_task_attempt": attempt,
                "registration_token": registration_token,
                "sdk_behavior_flag_incompatibility": {"flag_id": flag_id, "turn_sequence": turn_sequence},
            },
        )
        return (
            isinstance(receipt, dict) and receipt.get("task_id") == task_id
            and receipt.get("run_id") == run_id and receipt.get("workflow_task_attempt") == attempt
            and receipt.get("outcome") == "released" and receipt.get("recorded") is True
            and receipt.get("reason") == "unsupported_sdk_behavior_flag"
        )

    async def deliver_workflow_cancellation(
        self,
        *,
        task_id: str,
        lease_owner: str,
        workflow_task_attempt: int,
        request_id: str,
        sequence: int,
        call_kind: str,
        sequence_span: int = 1,
        operation_sequence: int | None = None,
        operation_sequence_span: int = 1,
    ) -> dict[str, Any]:
        """Commit delivery at one authored call using the current task lease.

        Requires worker protocol 1.20 and a capable recorded claim. Retry
        with the same request, attempt and operation range after a lost
        acknowledgment, then reload canonical history before cleanup replay.
        A child wait may explicitly release the claim. Return to polling and
        replay the boundary on the successor claim when the child finishes.
        Successful delivery does not release or renew the lease.
        """
        version = _protocol_version_from_env("DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", PROTOCOL_VERSION)
        if not _supports_cooperative_cancellation_protocol(version):
            raise ValueError("cooperative cancellation delivery requires worker protocol 1.20 or newer")
        if not isinstance(task_id, str) or not task_id.strip():
            raise ValueError("task_id must be a non-empty string")
        if not isinstance(lease_owner, str) or not lease_owner.strip():
            raise ValueError("lease_owner must be a non-empty string")
        if type(workflow_task_attempt) is not int or workflow_task_attempt < 1:
            raise ValueError("workflow_task_attempt must be a positive integer")
        try:
            delivery = CancellationDelivery.from_payload({
                "workflow_command_id": request_id, "sequence": sequence, "call_kind": call_kind,
                "sequence_span": sequence_span, "operation_sequence": operation_sequence,
                "operation_sequence_span": operation_sequence_span,
            })
        except NonDeterministicReplayError as error:
            raise ValueError("cancellation delivery must name a valid authored call and operation range") from error
        body: dict[str, Any] = {
            "lease_owner": lease_owner, "workflow_task_attempt": workflow_task_attempt,
            "request_id": delivery.request_id, "sequence": delivery.sequence,
            "call_kind": delivery.call_kind, "sequence_span": delivery.sequence_span,
        }
        if delivery.operation_sequence is not None:
            body["operation_sequence"] = delivery.operation_sequence
            body["operation_sequence_span"] = delivery.operation_sequence_span
        result = await self._request(
            "POST", f"/worker/workflow-tasks/{_path_segment(task_id)}/deliver-cancellation",
            worker=True, json=body,
        )
        if (
            isinstance(result, dict)
            and result.get("delivered") is False
            and (
                (result.get("reason") == "cancellation_waiting_for_child"
                 and delivery.call_kind in {"child", "parallel", "selection_handle"})
                or (result.get("reason") == "cancellation_waiting_for_activity"
                    and delivery.call_kind in {"activity", "local_activity", "parallel", "selection_handle"})
            )
            and result.get("claim_released") is True
            and result.get("task_id") == task_id
            and all(result.get(field) is None for field in (
                "request_id", "sequence", "call_kind", "sequence_span",
                "operation_sequence", "operation_sequence_span",
            ))
        ):
            return result
        if not isinstance(result, dict) or result.get("delivered") is not True or result.get("task_id") != task_id:
            raise ServerError(200, {"reason": "invalid_cooperative_cancellation_delivery"})
        try:
            recorded = CancellationDelivery.from_payload({
                "workflow_command_id": result.get("request_id"),
                "sequence": result.get("sequence"), "call_kind": result.get("call_kind"),
                "sequence_span": result.get("sequence_span"),
                "operation_sequence": result.get("operation_sequence"),
                "operation_sequence_span": result.get("operation_sequence_span"),
            })
        except NonDeterministicReplayError as error:
            raise ServerError(200, {"reason": "invalid_cooperative_cancellation_delivery"}) from error
        if recorded != delivery:
            raise ServerError(200, {"reason": "invalid_cooperative_cancellation_delivery"})
        return result

    async def open_cancellation_scope_on_claim(
        self,
        *,
        task_id: str,
        run_id: str,
        lease_owner: str,
        workflow_task_attempt: int,
        sequence: int,
        parent_scope_id: str = "root",
        shield_parent: bool = False,
        timeout_seconds: float = 5.0,
    ) -> CancellationScopeOpenReceipt:
        """Prove a scope opening using complete history on its original claim.

        Requires explicit candidate worker protocol 1.20. All retries and
        history pages share one bounded request budget. The returned proof
        preserves the Server's scope identity and does not advertise scoped
        cancellation execution support.
        """
        if not _supports_cooperative_cancellation_protocol(_protocol_version_from_env(
            "DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", PROTOCOL_VERSION,
        )):
            raise ValueError("cancellation scope opening requires explicit worker protocol 1.20")
        if not all(scope_identity(value) for value in (task_id, run_id, lease_owner, parent_scope_id, self.namespace)):
            raise ValueError("scope opening requires bounded nonempty original claim, run and parent identities")
        if any(type(value) is not int or not 1 <= value <= 2**63 - 1 for value in (workflow_task_attempt, sequence)):
            raise ValueError("scope opening requires a positive original attempt and authored sequence")
        if type(shield_parent) is not bool:
            raise ValueError("scope shielding must be boolean")
        if (
            isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, int | float)
            or not math.isfinite(timeout_seconds) or not 0 < timeout_seconds <= 5
        ):
            raise ValueError("scope opening budget must be positive, finite and at most five seconds")
        expected = {
            "task_id": task_id, "workflow_run_id": run_id, "lease_owner": lease_owner,
            "workflow_task_attempt": workflow_task_attempt, "sequence": sequence,
            "parent_scope_id": parent_scope_id, "shield_parent": shield_parent, "namespace": self.namespace,
        }
        path = f"/worker/workflow-tasks/{_path_segment(task_id)}"
        authority = {"lease_owner": lease_owner, "workflow_task_attempt": workflow_task_attempt}

        async def prove() -> CancellationScopeOpenReceipt:
            receipt = await self._request(
                "POST", path + "/cancellation-scopes/open", worker=True, timeout=timeout_seconds,
                json={**authority, "sequence": sequence, "parent_scope_id": parent_scope_id,
                      "shield_parent": shield_parent},
            )
            token: str | None = CancellationScopeOpenReceipt.acknowledge(receipt, expected)
            history: list[dict[str, Any]] = []
            seen: set[str] = set()
            while token is not None:
                if token in seen:
                    raise ServerError(200, {"reason": "invalid_cancellation_scope_history_page"})
                seen.add(token)
                page = await self._request(
                    "POST", path + "/history", worker=True, timeout=timeout_seconds,
                    json={**authority, "next_history_page_token": token},
                )
                if (
                    not isinstance(page, dict) or page.get("task_id") != task_id
                    or type(page.get("workflow_task_attempt")) is not int
                    or page["workflow_task_attempt"] != workflow_task_attempt
                    or not isinstance(page.get("history_events"), list)
                    or any(not isinstance(event, dict) for event in page["history_events"])
                    or "next_history_page_token" not in page
                    or (page["next_history_page_token"] is not None and (
                        not isinstance(page["next_history_page_token"], str)
                        or not page["next_history_page_token"].strip()
                    ))
                ):
                    raise ServerError(200, {"reason": "invalid_cancellation_scope_history_page"})
                history.extend(page["history_events"])
                token = page["next_history_page_token"]
            return CancellationScopeOpenReceipt.from_history(receipt, history, expected)

        return await asyncio.wait_for(prove(), timeout=timeout_seconds)

    async def checkpoint_cancellation_scope_prefix_on_claim(
        self,
        *,
        task_id: str,
        run_id: str,
        lease_owner: str,
        workflow_task_attempt: int,
        start_sequence: int,
        commands: list[dict[str, Any]],
        timeout_seconds: float = 5.0,
        _protected_completion: _ProtectedWorkerCompletion | None = None,
    ) -> dict[str, Any]:
        """Commit a workflow task's earlier steps before it opens or cancels a scope.

        Worker-plane endpoint, called by :class:`~durable_workflow.Worker`. The
        task keeps its lease. Repeating the same request returns the original
        receipt, so a lost answer never records a step twice.
        """
        if not all(scope_identity(value) for value in (task_id, run_id, lease_owner)):
            raise ValueError("a scope checkpoint requires the original task, run and worker identities")
        if any(type(value) is not int or value < 1 for value in (workflow_task_attempt, start_sequence)):
            raise ValueError("a scope checkpoint requires a positive attempt and sequence")
        slots: tuple[tuple[str | int, ...], ...] = ()
        expected_namespace = None
        if self._payload_protection is not None:
            slots = _protected_workflow_payload_slots(commands)
            expected_namespace = _protected_completion.namespace if _protected_completion else self.namespace
            if self.namespace != expected_namespace:
                raise PayloadProtectionError("payload_authentication_failed")
        checkpoint_id = f"python-scope-prefix-{start_sequence}"
        receipt = await asyncio.wait_for(
            self._request(
                "POST", f"/worker/workflow-tasks/{_path_segment(task_id)}/cancellation-scopes/checkpoint",
                worker=True, timeout=timeout_seconds,
                json={
                    "lease_owner": lease_owner, "workflow_task_attempt": workflow_task_attempt,
                    "checkpoint_id": checkpoint_id, "start_sequence": start_sequence,
                    "commands": [
                        self._with_observability_context(command)
                        if command.get("type") == "start_child_workflow" else command
                        for command in commands
                    ] if self._observability_capability else commands,
                },
                protected_payload_slots=slots, protected_completion=_protected_completion,
                expected_namespace=expected_namespace,
            ),
            timeout=timeout_seconds,
        )
        expected = {
            "checkpointed": True, "reason": None, "task_id": task_id, "workflow_run_id": run_id,
            "lease_owner": lease_owner, "workflow_task_attempt": workflow_task_attempt,
            "checkpoint_id": checkpoint_id, "start_sequence": start_sequence,
            "next_sequence": start_sequence + len(commands),
        }
        if not isinstance(receipt, dict) or any(
            key not in receipt or receipt[key] != value for key, value in expected.items()
        ):
            raise ServerError(200, {"reason": "invalid_cancellation_scope_checkpoint_receipt"})
        return receipt

    async def cancellation_scope_boundary_on_claim(
        self, *, task_id: str, run_id: str, workflow_id: str, lease_owner: str,
        workflow_task_attempt: int, scope_id: str, boundary: CancellationDelivery, phase: str,
        preparation: CancellationScopeDeliveryReceipt | None = None,
        budget: CancellationScopeBudget | None = None, enforce_authority_deadline: bool = False,
    ) -> CancellationScopeDeliveryReceipt:
        """Prove preparation or delivery on the original candidate worker claim.

        Every retry and history page shares the original bounded budget.
        Delivery requires an earlier proved preparation and does not advertise
        scope execution or grant callback authority.
        """
        if not _supports_cooperative_cancellation_protocol(_protocol_version_from_env(
            "DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", PROTOCOL_VERSION,
        )):
            raise ValueError("scope boundaries require explicit worker protocol 1.20")
        delivering = phase == "deliver"
        if (not all(scope_identity(value) for value in (
            task_id, run_id, workflow_id, lease_owner, scope_id, boundary.request_id, self.namespace,
        )) or scope_id == "root" or type(workflow_task_attempt) is not int or workflow_task_attempt < 1
            or phase not in {"prepare", "deliver"} or delivering != (preparation is not None)
            or boundary.call_kind not in {
                "activity", "local_activity", "timer", "condition", "child", "parallel", "selection_handle",
            }
            or boundary.call_kind != "parallel" and boundary.sequence_span != 1
            # Only a selection handle names an operation range (Server #1808).
            or (boundary.operation_sequence is not None) != (boundary.call_kind == "selection_handle")
            or boundary.operation_sequence is None and boundary.operation_sequence_span != 1):
            raise ValueError("scope boundaries require their original claim, authored call and proved preparation")
        # Also validate directly constructed internal boundary values.
        body = {
            "scope_id": scope_id, "request_id": boundary.request_id, "sequence": boundary.sequence,
            "call_kind": boundary.call_kind, "sequence_span": boundary.sequence_span,
            "operation_sequence": boundary.operation_sequence,
            "operation_sequence_span": boundary.operation_sequence_span,
        }
        CancellationDelivery.from_payload({**body, "workflow_command_id": boundary.request_id})
        if preparation is not None and (
            preparation.preparation.context.workflow_run_id != run_id
            or preparation.preparation.context.workflow_instance_id != workflow_id
            or preparation.preparation.context.scope_id != scope_id or preparation.preparation.boundary != boundary
        ):
            raise ValueError("scope delivery cannot borrow another verified preparation")
        if budget is None:
            raise ValueError("scope preparation and delivery require an explicit shared request budget")
        budget.remaining()
        expected = {
            "task_id": task_id, "workflow_run_id": run_id, "workflow_instance_id": workflow_id,
            "lease_owner": lease_owner, "workflow_task_attempt": workflow_task_attempt,
            "namespace": self.namespace, **body,
        }
        path = f"/worker/workflow-tasks/{_path_segment(task_id)}"
        authority = {"lease_owner": lease_owner, "workflow_task_attempt": workflow_task_attempt}

        async def prove() -> CancellationScopeDeliveryReceipt:
            while True:
                proved, pending = await prove_reply()
                if not pending:
                    return proved
                # Allow the activity supervisor to stop and acknowledge the
                # callback without renewing this workflow's original budget.
                await asyncio.sleep(0.1)

        async def prove_reply() -> tuple[CancellationScopeDeliveryReceipt, bool]:
            receipt = await self._request(
                "POST", path + "/cancellation-scopes/" + phase, worker=True,
                timeout=budget.remaining(), json={**authority, **body},
            )
            try:
                pending = (delivering and isinstance(receipt, dict)
                           and receipt.get("reason") == "cancellation_scope_activity_stop_not_acknowledged")
                if pending:
                    if "history_event_id" in receipt or preparation is None:
                        raise ValueError("pending scope stop cannot claim a committed delivery")
                    # Reuse only the already proved preparation event. This
                    # internal frame grants no delivery or cleanup authority.
                    receipt = {**receipt, "reason": None,
                               "history_event_id": preparation.preparation.event["id"]}
                committed = delivering and not pending
                token: str | None = CancellationScopeDeliveryReceipt.acknowledge(
                    receipt, expected, delivering=committed,
                )
                if enforce_authority_deadline:
                    budget.restrict(scope_timestamp(receipt["authority_deadline_at"]))
                history: list[dict[str, Any]] = []
                seen: set[str] = set()
                while token is not None:
                    if token in seen:
                        raise ValueError("scope history repeated its opaque cursor")
                    seen.add(token)
                    page = await self._request(
                        "POST", path + "/history", worker=True, timeout=budget.remaining(),
                        json={**authority, "next_history_page_token": token},
                    )
                    if (not isinstance(page, dict) or page.get("task_id") != task_id
                        or type(page.get("workflow_task_attempt")) is not int
                        or page["workflow_task_attempt"] != workflow_task_attempt
                        or not isinstance(page.get("history_events"), list)
                        or any(not isinstance(event, dict) for event in page["history_events"])
                        or "next_history_page_token" not in page
                        or (page["next_history_page_token"] is not None and (
                            not isinstance(page["next_history_page_token"], str)
                            or not page["next_history_page_token"].strip()
                        ))):
                        raise ValueError("scope history page changes its original claim or complete shape")
                    history.extend(page["history_events"])
                    token = page["next_history_page_token"]
                proved = CancellationScopeDeliveryReceipt.from_history(
                    receipt, history, expected, delivering=committed,
                )
                if preparation is not None:
                    proved.assert_original_preparation(preparation)
                budget.remaining()
                return proved, pending
            except (ValueError, TypeError, KeyError, NonDeterministicReplayError) as error:
                raise ServerError(200, {"reason": "invalid_cancellation_scope_boundary"}) from error

        return await asyncio.wait_for(prove(), timeout=budget.remaining())

    async def workflow_task_history(
        self,
        *,
        task_id: str,
        next_history_page_token: str | None = None,
        page_token: str | None = None,
        lease_owner: str,
        workflow_task_attempt: int,
        worker_protocol_version: str | None = None,
    ) -> Any:
        """Page through extra history events while the worker is executing a long task.

        Worker-plane endpoint. The first page of history is delivered inline
        with the workflow task; this endpoint fetches subsequent pages.
        """
        if next_history_page_token is None:
            next_history_page_token = page_token
        elif page_token is not None and page_token != next_history_page_token:
            raise ValueError("page_token must match next_history_page_token when both are provided")
        if next_history_page_token is None:
            raise ValueError("next_history_page_token is required")

        body: dict[str, Any] = {
            "next_history_page_token": next_history_page_token,
            "lease_owner": lease_owner,
            "workflow_task_attempt": workflow_task_attempt,
        }
        return await self._request(
            "POST", f"/worker/workflow-tasks/{_path_segment(task_id)}/history", worker=True, json=body,
            worker_protocol_version=worker_protocol_version,
        )

    async def tracked_workflow_task_history(
        self,
        claim: Mapping[str, Any],
        *,
        cached_prefix: Sequence[dict[str, Any]] = (),
        refresh_page_token: str | None = None,
    ) -> TrackedWorkflowTaskHistory:
        """Read the complete event and turn streams for a negotiated protocol 1.24 claim.

        Supply the retained prefix for a sticky suffix. A refresh token starts
        a fresh snapshot for the same attempt and returns the full event stream.
        """
        claim = dict(claim)
        owner = claim.get("lease_owner")
        if not isinstance(owner, str) or not owner:
            raise ValueError("Tracked workflow history requires the claim's lease owner")

        async def fetch_page(token: str) -> Any:
            return await self.workflow_task_history(
                task_id=claim["task_id"],
                next_history_page_token=token,
                lease_owner=owner,
                workflow_task_attempt=claim["workflow_task_attempt"],
                worker_protocol_version=TURN_PROTOCOL,
            )

        return await read_tracked_history(
            claim, fetch_page, cached_prefix=cached_prefix, refresh_page_token=refresh_page_token,
        )

    async def _query_delivery_authority(self, task: dict[str, Any], request: Any) -> QueryTaskAuthority:
        # Worker registration establishes discovery before it polls. Advanced
        # callers without discovery retain only the exposed local lease checks.
        info = self._cluster_info or {}
        protocol = info.get("worker_protocol")
        capabilities = protocol.get("server_capabilities") if isinstance(protocol, dict) else None
        observed = (isinstance(capabilities, dict) and capabilities.get("query_task_authority") is True
                    and _supports_cooperative_cancellation_protocol(_protocol_version_from_env(
                        "DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", PROTOCOL_VERSION)))
        request = request if isinstance(request, dict) else {}
        authority = QueryTaskAuthority.delivery(self, self.namespace, task, owner=request.get("worker_id", ""),
                                               task_queue=request.get("task_queue", ""), observed=observed)
        if observed:
            authority.observer = lambda: self.query_task_status(query_task_id=authority.task_id,
                lease_owner=authority.owner, query_task_attempt=authority.attempt)
        await authority.confirm()
        return authority

    async def query_task_status(self, *, query_task_id: str, lease_owner: str,
                                query_task_attempt: int) -> Any:
        """Observe a protocol 1.20 query claim without renewing it.

        Requires ``query_task_authority=true`` discovery. A positive observation
        does not reserve authority for later execution or completion.
        """
        if not _supports_cooperative_cancellation_protocol(_protocol_version_from_env(
            "DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", PROTOCOL_VERSION,
        )):
            raise ValueError("query task observation requires worker protocol 1.20")
        capability_path = "worker_protocol.server_capabilities.query_task_authority"
        info = await self._runtime_discovery(operation="Client.query_task_status", required_path=capability_path)
        protocol = info.get("worker_protocol")
        capabilities = protocol.get("server_capabilities") if isinstance(protocol, dict) else None
        supported = capabilities.get("query_task_authority") if isinstance(capabilities, dict) else None
        if supported is not True:
            error_type = RuntimeCapabilityUnsupported if supported is False else RuntimeDiscoveryUnavailable
            raise error_type("Client.query_task_status", capability_path,
                             "Query task observation requires Server query_task_authority=true discovery.")
        query = urlencode({"lease_owner": lease_owner, "query_task_attempt": query_task_attempt})
        return await self._request("GET", f"/worker/query-tasks/{_path_segment(query_task_id)}/status?{query}",
                                   worker=True, timeout=5.0)

    async def poll_query_task(
        self,
        *,
        worker_id: str,
        task_queue: str,
        timeout: float = 35.0,
        build_id: str | None = None,
        poll_request_id: str | None = None,
    ) -> Any:
        """Long-poll for the next workflow query task on ``task_queue``.

        Query tasks are ephemeral worker-plane requests created when the server
        must route a control-plane query to a non-PHP workflow runtime.
        ``timeout`` controls the server long-poll window; the HTTP request
        uses a small grace margin.

        Worker registration establishes capability discovery. Custom workers
        should call ``get_cluster_info()`` first to enable advertised query
        status checks; without discovery only supplied local lease bounds apply.
        """
        body: dict[str, Any] = {
            "worker_id": worker_id,
            "task_queue": task_queue,
            "poll_request_id": poll_request_id or f"query-poll-{uuid.uuid4().hex}",
        }
        timeout_seconds = _worker_poll_timeout_seconds(timeout)
        if timeout_seconds is not None:
            body["timeout_seconds"] = timeout_seconds
        if build_id:
            body["build_id"] = build_id
        http_timeout = _worker_poll_http_timeout(timeout)

        for _ in range(2):
            try:
                data = await self._request(
                    "POST",
                    "/worker/query-tasks/poll",
                    worker=True,
                    json=body,
                    timeout=http_timeout,
                )
            except httpx.TimeoutException:
                continue

            if (data or {}).get("poll_status") == "stale_worker_registration":
                # The Server answers at once and with status 200. Other polls get
                # a 409 for a registration that no longer counts.
                raise ServerError(409, {**data, "reason": "stale_worker_registration"})
            return (data or {}).get("task")

        return None

    async def complete_query_task(
        self,
        *,
        query_task_id: str,
        lease_owner: str,
        query_task_attempt: int,
        result: Any,
        codec: str = serializer.AVRO_CODEC,
        workflow_id: str | None = None,
        run_id: str | None = None,
        query_name: str | None = None,
        external_storage: ExternalStorageDriver | None = None,
        external_storage_threshold_bytes: int | None = None,
        _protected_completion: _ProtectedWorkerCompletion | None = None,
    ) -> Any:
        """Submit a query result through the Avro payload envelope."""
        expected_namespace = None
        if self._payload_protection is not None:
            expected_namespace = _protected_completion.namespace if _protected_completion else self.namespace
            if self.namespace != expected_namespace:
                raise PayloadProtectionError("payload_authentication_failed")
        if codec != serializer.AVRO_CODEC:
            raise ValueError(
                "unsupported_payload_codec: workflow payload codec "
                f"{codec!r} is not supported by Durable Workflow 2.0; use codec='avro' "
                "with the fixed Avro Value schema and single-object framing. JSON remains "
                "the HTTP document transport, not a workflow payload codec."
            )
        body: dict[str, Any] = {
            "lease_owner": lease_owner,
            "query_task_attempt": query_task_attempt,
            "result_envelope": self._payload_envelope(
                result,
                codec=codec,
                kind="query_result",
                workflow_id=workflow_id,
                run_id=run_id,
                query_name=query_name,
                external_storage=external_storage,
                external_storage_threshold_bytes=external_storage_threshold_bytes,
            ),
        }
        # The envelope is authoritative. The optional plain projection must
        # not impose a JSON-only restriction on valid Avro values such as bytes.
        if self._payload_protection is None:
            try:
                json.dumps(result, allow_nan=False)
            except (TypeError, ValueError):
                pass
            else:
                body["result"] = result
        return await self._request(
            "POST", f"/worker/query-tasks/{_path_segment(query_task_id)}/complete", worker=True, json=body,
            protected_payload_slots=(("result_envelope",),), expected_namespace=expected_namespace,
            protected_completion=_protected_completion,
        )

    async def fail_query_task(
        self,
        *,
        query_task_id: str,
        lease_owner: str,
        query_task_attempt: int,
        message: str,
        reason: str = "query_rejected",
        failure_type: str | None = None,
        stack_trace: str | None = None,
    ) -> Any:
        """Report a failed worker-routed query task."""
        failure: dict[str, Any] = {"message": message, "reason": reason}
        if failure_type is not None:
            failure["type"] = failure_type
        if stack_trace is not None:
            failure["stack_trace"] = stack_trace
        body: dict[str, Any] = {
            "lease_owner": lease_owner,
            "query_task_attempt": query_task_attempt,
            "failure": failure,
        }
        return await self._request(
            "POST", f"/worker/query-tasks/{_path_segment(query_task_id)}/fail", worker=True, json=body,
        )

    async def poll_update_validation_task(
        self,
        *,
        worker_id: str,
        task_queue: str,
        timeout: float = 35.0,
    ) -> Any:
        """Long-poll for a synchronous pre-accept update validation task."""
        body: dict[str, Any] = {
            "worker_id": worker_id,
            "task_queue": task_queue,
        }
        timeout_seconds = _worker_poll_timeout_seconds(timeout)
        if timeout_seconds is not None:
            body["timeout_seconds"] = timeout_seconds
        http_timeout = _worker_poll_http_timeout(timeout)

        for _ in range(2):
            try:
                data = await self._request(
                    "POST",
                    "/worker/update-validation-tasks/poll",
                    worker=True,
                    json=body,
                    timeout=http_timeout,
                )
            except httpx.TimeoutException:
                continue

            return (data or {}).get("task")

        return None

    async def approve_update_validation_task(
        self,
        *,
        update_validation_task_id: str,
        lease_owner: str,
        update_validation_attempt: int,
        registration_token: str | None = None,
    ) -> Any:
        """Approve one leased update validation task."""
        return await self._request(
            "POST",
            f"/worker/update-validation-tasks/{_path_segment(update_validation_task_id)}/approve",
            worker=True,
            json={
                "lease_owner": lease_owner,
                "update_validation_attempt": update_validation_attempt,
                **({"registration_token": registration_token} if registration_token is not None else {}),
            },
        )

    async def reject_update_validation_task(
        self,
        *,
        update_validation_task_id: str,
        lease_owner: str,
        update_validation_attempt: int,
        message: str,
        reason: str,
        failure_type: str | None = None,
        stack_trace: str | None = None,
        validation_errors: dict[str, Any] | None = None,
        registration_token: str | None = None,
    ) -> Any:
        """Return a typed validator rejection or validation execution failure."""
        failure: dict[str, Any] = {"message": message, "reason": reason}
        if failure_type is not None:
            failure["type"] = failure_type
        if stack_trace is not None:
            failure["stack_trace"] = stack_trace
        if validation_errors is not None:
            failure["validation_errors"] = validation_errors
        return await self._request(
            "POST",
            f"/worker/update-validation-tasks/{_path_segment(update_validation_task_id)}/reject",
            worker=True,
            json={
                "lease_owner": lease_owner,
                "update_validation_attempt": update_validation_attempt,
                "failure": failure,
                **({"registration_token": registration_token} if registration_token is not None else {}),
            },
        )

    async def poll_activity_task(
        self,
        *,
        worker_id: str,
        task_queue: str,
        timeout: float = 35.0,
        build_id: str | None = None,
        poll_request_id: str | None = None,
        release_provisional: Callable[[], bool] | None = None,
    ) -> Any:
        """Long-poll for the next activity task on ``task_queue``.

        Returns the task payload, or ``None`` on poll timeout. Worker-plane
        endpoint — typically used by :class:`~durable_workflow.Worker`.
        ``timeout`` controls the server long-poll window; the HTTP request
        uses a small grace margin.

        When ``worker_id``'s registration negotiated provisional activity
        delivery (``activity_delivery_release_v1``), a reserved delivery is
        admitted before it is returned, so the returned task is a started
        attempt as before. If ``release_provisional`` returns true when the
        delivery arrives (the worker is draining), the delivery is released
        back to its queue instead, and the poll returns ``None``. A delivery
        whose reservation ended first, or that the server refused to admit,
        also returns ``None``: nothing ran, and the server returns it to the
        queue without recording a failure or a retry. A repeated
        ``poll_request_id`` replays a reservation the server already made
        for it.
        """
        body: dict[str, Any] = {
            "worker_id": worker_id,
            "task_queue": task_queue,
            "poll_request_id": poll_request_id or f"activity-poll-{uuid.uuid4().hex}",
        }
        arguments_token = self._avro_json_argument_tokens.get(worker_id)
        if arguments_token is not None:
            # The Avro JSON argument projection is granted only on a poll that
            # names its live registration (avro-json-activity-poll.md).
            body["registration_token"] = arguments_token
        timeout_seconds = _worker_poll_timeout_seconds(timeout)
        if timeout_seconds is not None:
            body["timeout_seconds"] = timeout_seconds
        if build_id:
            body["build_id"] = build_id
        http_timeout = _worker_poll_http_timeout(timeout)

        draining = _activity_delivery_draining.set(release_provisional)
        try:
            for _ in range(2):
                try:
                    data = await self._request(
                        "POST",
                        "/worker/activity-tasks/poll",
                        worker=True,
                        json=body,
                        timeout=http_timeout,
                    )
                except httpx.TimeoutException:
                    continue

                return _capture_activity_checkpoint(data or {}, self.namespace, worker_id, task_queue)
        finally:
            _activity_delivery_draining.reset(draining)

        return None

    async def _settle_activity_delivery(self, answer: dict[str, Any], owner: str,
                                        requested: float) -> dict[str, Any] | None:
        """Admit, or while draining release, a reserved activity delivery.

        Returns the answer with the admitted lease and deadlines in place of
        the reservation's, or ``None`` when nothing may run: the delivery was
        released, its reservation ended, or the server refused it. Native
        returns an unadmitted delivery to its queue on release, expiry or
        fenced deregistration, without a failure or a retry.
        """
        token = self._activity_delivery_tokens.get(owner)
        try:
            if token is None:
                raise _activity_delivery.InvalidDelivery("no registration of this worker negotiated it")
            delivery = _activity_delivery.Delivery.from_answer(answer, owner)
        except (_activity_delivery.InvalidDelivery, KeyError) as error:
            # Nothing was admitted; the reservation expires on the server.
            log.error("activity delivery for %s cannot be admitted (%s); leaving it to expire", owner, error)
            return None
        release_provisional = _activity_delivery_draining.get()
        release = release_provisional is not None and release_provisional()
        operation, outcome = ("release", "released") if release else ("admit", "admitted")

        def refused(status: int, body: object, **_: Any) -> None:
            raise ServerError(status, body)

        # The Server may have started the attempt already, so giving up early
        # would cost the attempt: an ambiguous answer is repeated until the
        # reservation ends. A stopping worker asks twice.
        receipt: Any = None
        tries = 0

        async def again() -> bool:
            nonlocal tries
            tries += 1
            stopping = release_provisional is not None and release_provisional()
            if tries > 1 and stopping:
                return False
            left = delivery.seconds_left(requested, time.monotonic())
            await asyncio.sleep(max(0.0, min(left, 4.0, 0.25 * 2 ** min(tries - 1, 4))))
            return True

        while True:
            remaining = delivery.seconds_left(requested, time.monotonic())
            if remaining <= 0:
                log.info("activity delivery %s reservation ended before it could be %s",
                         delivery.task_id, outcome)
                return None
            try:
                # The same fence and registration on a resend: an admit that
                # already succeeded reports its existing grant.
                receipt = await self._request(
                    "POST", f"/worker/activity-tasks/{_path_segment(delivery.task_id)}/{operation}",
                    worker=True, json=delivery.body(token),
                    timeout=min(remaining, _activity_delivery.ADMIT_TIMEOUT_SECONDS),
                    retry=False, raise_for_status=refused,
                )
                break
            except ServerError as error:
                if (error.status >= 500 or error.status == 429) and await again():
                    continue
                # 409: the reservation expired, was replaced, or the activity's
                # deadline or cancellation won. Nothing ran.
                log.info("activity delivery %s was not %s: %s", delivery.task_id, outcome,
                         error.reason() or error.status)
                return None
            except (httpx.TransportError, asyncio.TimeoutError) as error:
                if await again():
                    continue
                log.warning("activity delivery %s %s outcome is unknown (%r); its reservation expires",
                            delivery.task_id, operation, error)
                return None
        if not delivery.acknowledged(receipt, outcome):
            log.error("activity delivery %s: invalid %s receipt", delivery.task_id, operation)
            return None
        if release:
            log.info("released activity delivery %s while draining", delivery.task_id)
            return None
        try:
            expires, deadlines = delivery.grant(receipt)
            reference = delivery.lease_reference(answer["task"], deadlines)
        except _activity_delivery.InvalidDelivery as error:
            log.error("activity delivery %s: invalid admission grant (%s)", delivery.task_id, error)
            return None
        task = {key: value for key, value in answer["task"].items() if key != "admission_required"}
        task["lease_expires_at"] = expires
        task["deadlines"] = deadlines
        if reference is None:
            return {**answer, "task": task}
        return {**answer, "task": task, "server_time": reference}

    async def complete_activity_task(
        self,
        *,
        task_id: str,
        activity_attempt_id: str,
        lease_owner: str,
        result: Any,
        codec: str = serializer.AVRO_CODEC,
        activity_name: str | None = None,
        external_storage: ExternalStorageDriver | None = None,
        external_storage_threshold_bytes: int | None = None,
        _protected_completion: _ProtectedWorkerCompletion | None = None,
    ) -> Any:
        """Report successful activity execution and submit the encoded result."""
        expected_namespace = None
        if self._payload_protection is not None:
            expected_namespace = _protected_completion.namespace if _protected_completion else self.namespace
            if self.namespace != expected_namespace:
                raise PayloadProtectionError("payload_authentication_failed")
        envelope = _protected_completion.activity_result if _protected_completion else None
        if envelope is None:
            envelope = self._payload_envelope(
                result, codec=codec, kind="activity_result", activity_name=activity_name,
                external_storage=external_storage, external_storage_threshold_bytes=external_storage_threshold_bytes,
            )
            if _protected_completion is not None:
                _protected_completion.activity_result = envelope
        body: dict[str, Any] = {
            "activity_attempt_id": activity_attempt_id,
            "lease_owner": lease_owner,
            "result": envelope,
        }
        return await self._request(
            "POST", f"/worker/activity-tasks/{_path_segment(task_id)}/complete", worker=True, json=body,
            protected_payload_slots=(("result",),), protected_completion=_protected_completion,
            expected_namespace=expected_namespace,
        )

    async def fail_activity_task(
        self,
        *,
        task_id: str,
        activity_attempt_id: str,
        lease_owner: str,
        message: str,
        failure_type: str | None = None,
        failure_class: str | None = None,
        failure_code: int | None = None,
        stack_trace: str | None = None,
        non_retryable: bool = False,
        details: Any | None = None,
        codec: str = serializer.AVRO_CODEC,
        activity_name: str | None = None,
        causes: Sequence[Mapping[str, str]] | None = None,
    ) -> Any:
        """Report a failed activity attempt.

        Pass ``non_retryable=True`` to signal that this class of error will
        not be fixed by retrying — the server then surfaces the failure to
        the workflow immediately instead of scheduling another attempt.

        ``causes`` is the optional v1 portable cause list, immediate cause
        first, as ``{"type", "message"}`` records. Send it only when the
        Server advertises ``activity_failure_cause_chain`` version 1 and the
        list fits its bounds. A refusal raises
        :class:`ActivityFailureCausesRefused`; nothing was recorded, so report
        the failure again without ``causes``.
        """
        if details is not None:
            self._refuse_unprotected_payload_operation()
        failure: dict[str, Any] = {"message": message}
        if failure_type is not None:
            failure["type"] = failure_type
        if failure_class is not None:
            failure["class"] = failure_class
        if failure_code is not None:
            failure["code"] = failure_code
        if stack_trace is not None:
            failure["stack_trace"] = stack_trace
        if non_retryable:
            failure["non_retryable"] = True
        if causes is not None:
            if not causes:
                raise ValueError("omit causes instead of sending an empty list")
            failure["causes"] = [{"type": cause["type"], "message": cause["message"]} for cause in causes]
        if details is not None:
            # Inspect the official inline encoding before an optional storage
            # driver uploads diagnostics that the failure budget will omit.
            try:
                inline_details: Any = serializer.envelope(details, codec=codec, size_warning=None)
            except (TypeError, ValueError, RecursionError):
                if codec != serializer.AVRO_CODEC:
                    raise
                inline_details = UNENCODABLE_DETAILS
            failure["details"] = (
                self._payload_envelope(
                    details, codec=codec, kind="activity_failure_details", activity_name=activity_name,
                )
                if isinstance(inline_details, dict) and len(encoded_json(inline_details)) <= DETAIL_BYTES
                else inline_details
            )
        body: dict[str, Any] = {
            "activity_attempt_id": activity_attempt_id,
            "lease_owner": lease_owner,
            "failure": failure,
        }
        return await self._request(
            "POST", f"/worker/activity-tasks/{_path_segment(task_id)}/fail", worker=True, json=body
        )

    async def renew_activity_task_lease(
        self,
        *,
        task_id: str,
        activity_attempt_id: str,
        lease_owner: str,
        timeout: float = 5.0,
    ) -> Any:
        """Renew one live activity claim without recording application progress.

        Requires affirmative ``activity_lease_renewal`` discovery. The caller
        must validate the returned original identity and grant before using it.
        This neither revives an expired claim nor extends business timeouts.
        Discovery, retries and transport share the supplied bounded window.
        """
        for field, value in (
            ("task_id", task_id), ("activity_attempt_id", activity_attempt_id), ("lease_owner", lease_owner),
        ):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field} must be a non-empty string")
        if type(timeout) not in (int, float) or not math.isfinite(timeout) or not 0 < timeout <= 5:
            raise ValueError("activity lease renewal timeout must be greater than zero and at most five seconds")

        async def renew() -> Any:
            operation = "Client.renew_activity_task_lease"
            path = "worker_protocol.server_capabilities.activity_lease_renewal"
            info = await self._runtime_discovery(operation=operation, required_path=path)
            protocol = info.get("worker_protocol")
            capabilities = protocol.get("server_capabilities") if isinstance(protocol, dict) else None
            supported = capabilities.get("activity_lease_renewal") if isinstance(capabilities, dict) else None
            if supported is False:
                raise RuntimeCapabilityUnsupported(operation, path, f"This runtime does not support {path}.")
            if supported is not True:
                raise RuntimeDiscoveryUnavailable(operation, path, f"Runtime discovery must advertise {path}=true.")

            return await self._request(
                "POST", f"/worker/activity-tasks/{_path_segment(task_id)}/renew-lease", worker=True,
                json={"activity_attempt_id": activity_attempt_id, "lease_owner": lease_owner}, timeout=timeout,
            )

        return await asyncio.wait_for(renew(), timeout=timeout)

    async def activity_task_status(
        self,
        *,
        task_id: str,
        activity_attempt_id: str,
        lease_owner: str,
    ) -> Any:
        """Observe one cooperative activity claim without recording progress.

        Requires explicit worker protocol 1.20. This readonly observation does
        not renew the activity lease or its heartbeat deadline. A positive reply
        is not a reservation of ownership for a subsequent completion.
        """
        if not _supports_cooperative_cancellation_protocol(_protocol_version_from_env(
            "DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", PROTOCOL_VERSION,
        )):
            raise ValueError("activity ownership observation requires explicit worker protocol 1.20")
        return await asyncio.wait_for(self._request(
            "POST", f"/worker/activity-tasks/{_path_segment(task_id)}/status", worker=True,
            json={"activity_attempt_id": activity_attempt_id, "lease_owner": lease_owner}, timeout=5.0,
        ), timeout=5.0)

    async def acknowledge_activity_cancellation(
        self,
        *,
        task_id: str,
        activity_attempt_id: str,
        lease_owner: str,
        request_id: str,
    ) -> dict[str, Any]:
        """Report that the original owner's remote callback has stopped.

        The caller must stop and join the callback before calling this method.
        The receipt records diagnostic evidence and does not renew a lease,
        heartbeat, publication authority or cleanup budget. Requires explicit
        worker protocol 1.20. Retries share one five-second transport budget.
        """
        if not _supports_cooperative_cancellation_protocol(_protocol_version_from_env(
            "DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", PROTOCOL_VERSION,
        )):
            raise ValueError("activity cancellation acknowledgment requires explicit worker protocol 1.20")
        identities = {
            "task_id": task_id,
            "activity_attempt_id": activity_attempt_id,
            "lease_owner": lease_owner,
            "request_id": request_id,
        }
        if any(
            not isinstance(value, str) or not value.strip() or len(value.encode("utf-8")) > 255
            for value in identities.values()
        ):
            raise ValueError(
                "activity cancellation acknowledgment requires bounded, nonempty claim and request identities"
            )
        result = await asyncio.wait_for(self._request(
            "POST", f"/worker/activity-tasks/{_path_segment(task_id)}/acknowledge-cancellation",
            worker=True,
            json={"activity_attempt_id": activity_attempt_id, "lease_owner": lease_owner, "request_id": request_id},
            timeout=5.0,
        ), timeout=5.0)
        if (
            not isinstance(result, dict)
            or any(result.get(key) != value for key, value in identities.items())
            or result.get("acknowledged") is not True
            or not isinstance(result.get("duplicate"), bool)
            or result.get("reason") is not None
            or result.get("heartbeat_recorded") is not False
            or not isinstance(result.get("history_event_id"), str)
            or not result["history_event_id"].strip()
        ):
            raise ServerError(200, {"reason": "invalid_activity_cancellation_acknowledgement"})
        return result

    async def prepared_local_activity_operation(
        self,
        *,
        task_id: str,
        lease_owner: str,
        workflow_task_attempt: int,
        operation: str,
        body: Mapping[str, Any] | None = None,
        activity_attempt_id: str | None = None,
        timeout_seconds: float = 5.0,
    ) -> dict[str, Any]:
        """Perform one prepared-local operation on its original workflow claim.

        Source protocol 1.20 only. This transport does not grant permission to
        invoke a callback. The worker must discover the installed bridge and
        validate its original admission receipt, deadlines and canonical history.
        Every retry and payload transfer shares this total authority budget.
        """
        self._refuse_unprotected_payload_operation()
        if not _supports_cooperative_cancellation_protocol(_protocol_version_from_env(
            "DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", PROTOCOL_VERSION,
        )):
            raise ValueError("prepared local operations require explicit worker protocol 1.20")
        admission = {"checkpoint", "checkpoint-group", "prepare", "recover"}
        attempts = {"control", "heartbeat", "outcome", "acknowledge-cancellation"}
        if operation not in admission | attempts:
            raise ValueError("unsupported prepared local operation")
        identifiers = [task_id, lease_owner]
        if operation in attempts:
            if activity_attempt_id is None:
                raise ValueError("prepared local attempt operation requires its original backend attempt identity")
            identifiers.append(activity_attempt_id)
        elif activity_attempt_id is not None:
            raise ValueError("prepared local admission cannot carry an activity attempt identity")
        if any(not isinstance(value, str) or not value.strip() or len(value.encode("utf-8")) > 255
               for value in identifiers):
            raise ValueError("prepared local operations require bounded nonempty original claim identities")
        if type(workflow_task_attempt) is not int or workflow_task_attempt < 1:
            raise ValueError("prepared local operations require a positive original workflow task epoch")
        if (isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, int | float)
                or not math.isfinite(timeout_seconds) or not 0 < timeout_seconds <= 5):
            raise ValueError("prepared local authority budget must be positive, finite and at most five seconds")
        if body is not None and not isinstance(body, Mapping):
            raise TypeError("prepared local operation body must be an object")
        payload = dict(body or {})
        if "lease_owner" in payload or "workflow_task_attempt" in payload:
            raise ValueError("prepared local operation body cannot replace original workflow claim authority")
        payload = {"lease_owner": lease_owner, "workflow_task_attempt": workflow_task_attempt, **payload}
        json_module.dumps(payload, allow_nan=False)
        path = f"/worker/workflow-tasks/{_path_segment(task_id)}/local-activities/"
        if activity_attempt_id is not None:
            path += _path_segment(activity_attempt_id) + "/"
        result = await asyncio.wait_for(
            self._request("POST", path + operation, worker=True, json=payload, timeout=timeout_seconds),
            timeout=timeout_seconds,
        )
        if not isinstance(result, dict):
            raise ServerError(200, {"reason": "invalid_prepared_local_activity_receipt"})
        return result

    async def heartbeat_activity_task(
        self,
        *,
        task_id: str,
        activity_attempt_id: str,
        lease_owner: str,
        details: dict[str, Any] | None = None,
    ) -> Any:
        """Send a liveness heartbeat for a running activity attempt.

        Worker-plane endpoint. Most code calls
        :meth:`~durable_workflow.ActivityContext.heartbeat` instead, which
        additionally raises :class:`~durable_workflow.errors.ActivityCancelled`
        for cancellation or :class:`~durable_workflow.errors.ActivityWorkerLost`
        with the original reason when execution cannot continue.
        """
        if details is not None:
            self._refuse_unprotected_payload_operation()
        body: dict[str, Any] = {
            "activity_attempt_id": activity_attempt_id,
            "lease_owner": lease_owner,
        }
        if details is not None:
            body["details"] = details
        return await self._request(
            "POST", f"/worker/activity-tasks/{_path_segment(task_id)}/heartbeat", worker=True, json=body
        )
