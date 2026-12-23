"""Long-polling worker that runs workflow and activity tasks.

:class:`Worker` registers itself with the server for a given task queue, then
spawns poll loops for both workflow tasks and activity tasks. Each received
task is dispatched to the registered workflow class or activity function,
results are serialized, and success/failure commands are sent back to the
server. Workers stop their pollers, drain in-flight tasks on shutdown up to a
configurable ``shutdown_timeout``, and remove successful worker registrations.

Most applications create one :class:`Worker` per task queue and pass it the
same :class:`~durable_workflow.Client` used for control-plane calls, plus
lists of workflow classes and activity callables registered via
:func:`durable_workflow.workflow.defn` and :func:`durable_workflow.activity.defn`.
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import dataclasses
import functools
import hashlib
import inspect
import json
import logging
import math
import os
import pickle
import random
import sys
import threading
import time
import traceback
import types
import uuid
from collections.abc import Awaitable, Callable, Coroutine, Iterable, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import datetime, timezone
from functools import wraps
from types import FunctionType, TracebackType
from typing import (
    Annotated,
    Any,
    Concatenate,
    Literal,
    ParamSpec,
    TypedDict,
    TypeVar,
    Union,
    get_args,
    get_origin,
    get_type_hints,
)

import httpx

from . import (
    _activity_delivery,
    _argument_comparison,
    _behavior_flags,
    _clock_warning,
    _condition_input_order,
    _condition_resolution_clock,
    _continue_as_new,
    _late_signal_sequence,
    _parallel_group_policy,
    _refused_token,
    _timeout_cleanup,
    serializer,
)
from ._activity_lease import (
    ACTIVITY_LEASE_RENEWAL_EXHAUSTED,
    ActivityLeaseAuthority,
    activity_lease_renewal_supported,
    current_activity_authority,
    release_worker_lost,
)
from ._activity_process import (
    ACTIVITY_SPAWN_READINESS_TIMEOUT,
    ACTIVITY_SPAWN_TIMEOUT_ENV,
    DEFAULT_SPAWN_READINESS_TIMEOUT,
    CallbackFailure,
    CallbackInvocation,
    CallbackProcessLost,
    CallbackSpawnTimeout,
    SupervisedCallback,
    refuse_in_starting_process,
    release_when_stopped,
    validate_spawn_readiness_timeout,
)
from ._cancellation_scope import CancellationScopeCapability
from ._cancellation_scope import read_capability as read_cancellation_scope_capability
from ._cancellation_scope_history import (
    CancellationScopeBudget,
    CancellationScopeBudgetExceeded,
    CancellationScopeDeliveryReceipt,
)
from ._cooperative_cancellation import CancellationRequest, read_cancellation_history
from ._failure_reporting import (
    CAUSE_READER_CAPABILITY,
    REQUEST_BYTES,
    CauseChainBounds,
    bounded_failure_causes,
    cause_chain_bounds,
    classify_activity_failure,
    exception_message,
    failure_cause_candidates,
    failure_stack_trace,
    normalize_local_failure,
    protected_decoder_text,
)
from ._payload_protection import (
    BoundPayloadProtection,
    NamespacePayloadProtection,
    PayloadProtection,
    check_protected_frame,
)
from ._prepared_local_activity import PreparedAttempt, PreparedCancellationObserved, PreparedLocalRunner
from ._query_task_authority import QueryTaskAuthority, current_query_authority
from ._sticky_workflow_cache import CacheKey, StickyWorkflowCache, complete_history
from ._stop_signals import stop_signals
from ._typed_values import diagnostics_protected, protected_diagnostics, to_payload_value
from ._unyielded import StepNeverYielded
from ._waiting import WaitingReads, WaitingRun
from ._workflow_task_history import (
    TURN_CAPABILITIES,
    TURN_PROTOCOL,
    TrackedWorkflowTaskHistory,
    read_observation_history,
    supports_staged_turns,
)
from ._workflow_turn_replay import UnsupportedStagedWorkflowPatch, WorkflowTurnReplay, validated_patch_ids
from .activity import ActivityContext, ActivityInfo, _set_context
from .cancellation import CancellationContext
from .client import (
    DEFAULT_SDK_VERSION,
    MINIMUM_WORKER_PROTOCOL_VERSION,
    PORTABLE_WORKER_AFFINITY_CAPABILITY_MANIFEST,
    PROTOCOL_VERSION,
    Client,
    WorkflowExecution,
    _ProtectedWorkerCompletion,
    _protocol_version_from_env,
    _supports_cooperative_cancellation_protocol,
    _worker_poll_http_timeout,
)
from .errors import (
    ACTIVITY_FAILURE_CAUSES_INVALID,
    ActivityCancelled,
    ActivityFailed,
    ActivityFailureCauseReaderRequired,
    ActivityFailureCausesRefused,
    ActivityWorkerLost,
    AvroNotInstalledError,
    CancellationScopeNotSupported,
    ContinueAsNewTargetUnsupported,
    DuplicateRegistrationError,
    DurableWorkflowError,
    ExternalPayloadError,
    ExternalPayloadOversized,
    FailureReportTooLarge,
    InvalidArgument,
    NonDeterministicReplayError,
    NonRetryableError,
    PayloadProtectionError,
    PayloadTypeMismatch,
    QueryFailed,
    QueryTaskAuthorityLost,
    ServerError,
    SignalHandlerFailed,
    SignalHandlerUnavailable,
    TypedValueError,
    Unauthorized,
    UnsupportedSdkBehaviorFlag,
    UpdateHandlerUnavailable,
    UpdateRejected,
    UpdateValidationFailed,
    WorkerTokenRefused,
    WorkflowEntryArgumentsMismatchError,
    WorkflowTaskCompletionTooLarge,
    connection_problem,
)
from .external_storage import ExternalPayloadCache, ExternalStorageDriver, store_external_payload
from .interceptors import (
    ActivityInterceptorContext,
    QueryTaskInterceptorContext,
    WorkerInterceptor,
    WorkflowTaskInterceptorContext,
)
from .metrics import (
    NOOP_METRICS,
    WORKER_POLL_DURATION_SECONDS,
    WORKER_POLLS,
    WORKER_TASK_DURATION_SECONDS,
    WORKER_TASK_SCHEDULE_TO_START_SECONDS,
    WORKER_TASKS,
    MetricsRecorder,
)
from .retry_policy import _worker_storage_admission_stop
from .telemetry import ExecutionTelemetry, current_execution_telemetry
from .telemetry_carrier import identity as observability_identity
from .worker_session import WorkerSession, WorkerSessionOptions
from .worker_status import (
    DEFAULT_EVENT_LOOP_STALL_SECONDS,
    EVENT_LOOP_TICK_SECONDS,
    WorkerStatus,
    _WorkerStatusTracker,
)
from .workflow import (
    CancelledScopeLoop,
    Command,
    CompleteUpdate,
    FailWorkflow,
    LocalActivityExecutionAborted,
    PreparedLocalActivityCall,
    RecordLocalActivity,
    RecordSideEffect,
    ReplayOutcome,
    ScheduleActivity,
    SignalExternalWorkflow,
    StartChildWorkflow,
    UpsertMemo,
    _prepare_query_state,
    _prepare_update_validation,
    _UpdateValidationReplayOptions,
    _validate_workflow_entrypoint,
    _workflow_handler_registries,
    apply_update,
    commands_to_server_commands,
    replay,
)

log = logging.getLogger("durable_workflow.worker")

QUERY_TASKS_CAPABILITY = "query_tasks"
_PROTECTED_QUERY_TASKS_CAPABILITY = "protected_query_tasks_v1"
_PROTECTED_UPDATE_TASKS_CAPABILITY = "protected_update_tasks_v1"
_PROTECTED_SIGNAL_VALIDATION_CAPABILITY = "protected_signal_validation_v1"
WORKFLOW_HISTORY_PAGE_SIZE = 500
UPDATE_VALIDATION_TASKS_CAPABILITY = "update_validation_tasks"
WORKFLOW_UPDATES_CAPABILITY = "workflow_updates"
MESSAGE_STREAMS_CAPABILITY = "message_streams"
MEMO_UPSERTS_CAPABILITY = "memo_upserts"
TYPED_SEARCH_ATTRIBUTES_CAPABILITY = "typed_search_attributes"
DURABLE_SELECTION_CAPABILITY = "durable_selection"
LOCAL_ACTIVITIES_CAPABILITY = "local_activities"

# Base capabilities implemented by every high-level Python worker. Keep this
# advertisement explicit: worker capabilities are not inferred from runtime,
# SDK, or protocol-version metadata.
_WORKFLOW_COMMAND_CAPABILITIES = (
    MEMO_UPSERTS_CAPABILITY,
    TYPED_SEARCH_ATTRIBUTES_CAPABILITY,
    DURABLE_SELECTION_CAPABILITY,
    LOCAL_ACTIVITIES_CAPABILITY,
    "workflow_entry_arguments_validation",
    "activity_heartbeat_resume",
)

LEASE_REGISTRATION_TOKEN_CAPABILITY = "lease_registration_token"
ACTIVITY_DELIVERY_CAPABILITY = _activity_delivery.CAPABILITY


def _server_supports_lease_registration_token(ack: Any) -> bool:
    """Whether a registration acknowledgement advertises lease tokens."""
    if not isinstance(ack, Mapping):
        return False
    capabilities = ack.get("server_capabilities")
    if not isinstance(capabilities, Mapping):
        return False
    descriptor = capabilities.get(LEASE_REGISTRATION_TOKEN_CAPABILITY)
    return (
        isinstance(descriptor, Mapping)
        and descriptor.get("supported") is True
        and descriptor.get("field") == "registration_token"
    )

_WORKFLOW_WORK_TASK_KINDS = ("workflow", "update_validation")
_MULTIPLEXED_WORKFLOW_POLL_ENDPOINT = "/worker/workflow-tasks/poll"

_TERMINAL_WORKFLOW_STATUSES = {"completed", "failed", "terminated", "canceled", "cancelled"}

# The typed refusal for late activity work on a run whose own code closed it
# (server#1193, workflow#1117). The run settled the activity at close, or left
# it running under the abandon policy, and nothing is ever appended after the
# terminal event, so the refusal is final: never retried or reported again.
_RUN_CLOSED_REFUSAL = "run_closed"


def _run_closed_refusal(error: BaseException) -> bool:
    """Whether a claim or outcome request was refused because its run closed."""
    if isinstance(error, ActivityWorkerLost):
        return error.reason == _RUN_CLOSED_REFUSAL
    return isinstance(error, ServerError) and error.reason() == _RUN_CLOSED_REFUSAL


def _run_closed_completion_kept(error: BaseException) -> bool | None:
    """Classify a completion refused with ``run_closed``, as the PHP worker does.

    ``True``: an abandon-policy activity its run left running at close, whose
    own outcome closed it (``activity_status`` completed or failed); nothing
    is recorded on the closed run. ``False``: the close cancelled the activity
    and its outcome was dropped. ``None``: not a ``run_closed`` refusal with
    ``recorded: false``.
    """
    if not isinstance(error, ServerError) or error.status != 409 or error.reason() != _RUN_CLOSED_REFUSAL:
        return None
    body = error.body
    if not isinstance(body, dict) or body.get("recorded") is not False:
        return None
    return body.get("activity_status") in ("completed", "failed")
_QUERY_TASK_FINAL_REJECTION_REASONS = {
    "lease_expired",
    "query_task_not_found",
    "query_task_not_leased",
    "query_task_timed_out",
}
_UPDATE_VALIDATION_FINAL_REJECTION_REASONS = {
    "duplicate_update_validation_completion",
    "stale_update_validation_completion",
    "update_validation_lease_expired",
    "update_validation_task_not_found",
    "update_validation_task_not_leased",
    "update_validator_worker_lost",
}
# The Server reads this reason first. It names no replay failure, so the run is
# never blocked: the task is retried with a growing delay. Without a reason the
# Server searches the type and the message for words such as "InvalidArgument".
WORKFLOW_TASK_COMPLETION_REFUSED = "workflow_task_completion_refused"
# A run whose cleanup time is unknown gets this long for a stop confirmation: the default cleanup time.
_STOP_CONFIRMATION_SECONDS = 600.0
_WORKFLOW_TASK_COMPLETION_AMBIGUOUS_REJECTION_REASONS = {
    "conflicting_completion",
    "lease_expired",
    "lease_owner_mismatch",
    "run_already_closed",
    "run_closed",
    "task_not_found",
    "task_not_leased",
    "workflow_task_attempt_mismatch",
}
_WORKFLOW_TASK_COMPLETION_MAX_ATTEMPTS = 3
_WORKFLOW_TASK_COMPLETION_RETRY_DELAYS = (0.05, 0.2)
_LOCAL_ACTIVITY_REPORT_LIMIT = 1000
_WORKER_WORKFLOW_FINGERPRINTS: dict[tuple[str, str], str] = {}
_P = ParamSpec("_P")
_R = TypeVar("_R")


class _RemoteActivityExecutionAborted(Exception):
    """Ownership cannot authorize another remote callback boundary."""


class _RemoteActivityClaimUnanswered(_RemoteActivityExecutionAborted):
    """The Server didn't say whether the claim still holds, for example during an outage."""


# Not Avro-encodable, so Client.fail_activity_task reports these details as
# unencodable, exactly as for a direct activity whose details cannot encode.
_UNENCODABLE_FAILURE_DETAILS = object()


#: Replay faults reported as a fenced workflow-task failure with fixed text, a
#: typed ``reason`` and the history ``sequence``. None of them blocks replay.
_FIXED_TEXT_TASK_FAULTS = (PayloadTypeMismatch, UpdateHandlerUnavailable, SignalHandlerUnavailable, SignalHandlerFailed)
#: Bytes of signal handler detail a workflow-task failure carries in its stack trace.
SIGNAL_HANDLER_TRACE_BYTES = 4096


def _signal_handler_raised(error: BaseException) -> bool:
    """Whether *error* reports a signal handler that raised: first or recorded application."""
    return isinstance(error, SignalHandlerFailed) or (
        isinstance(error, NonDeterministicReplayError) and error.recorded_signal_application
    )


def _signal_handler_stack_trace(error: BaseException) -> str:
    """The handler's exception, bounded, for a signal handler that raised.

    Under payload protection the handler's text can quote a decrypted
    argument, so only its exception class is named.
    """
    cause = error.__cause__
    if cause is None:
        return type(error).__name__
    if diagnostics_protected():
        return f"the signal handler raised {type(cause).__name__}; the protected value is not shown"
    text = f"{type(cause).__name__}: {cause}\n" + "".join(
        traceback.format_exception(type(cause), cause, cause.__traceback__),
    )
    return text.encode("utf-8")[:SIGNAL_HANDLER_TRACE_BYTES].decode("utf-8", "ignore")


_SCOPE_DELIVERY_WAITS = frozenset({
    "cancellation_scope_child_completion_not_established",
    "cancellation_scope_descendant_delivery_pending",
})


def _protected_diagnostics_scope(method: Callable[..., Awaitable[_R]]) -> Callable[..., Awaitable[_R]]:
    """Run a task method with value-free decode diagnostics if the client protects payloads."""

    @functools.wraps(method)
    async def wrapper(self: Worker, *args: Any, **kwargs: Any) -> _R:
        with protected_diagnostics(isinstance(getattr(self.client, "_payload_protection", None), PayloadProtection)):
            return await method(self, *args, **kwargs)

    return wrapper


def _cause_reader_required(task: Mapping[str, Any]) -> LocalActivityExecutionAborted:
    """Fatal to the task: Server refused a history page that retains causes (server#1477)."""
    log.error("workflow task %s: Server refused its history because the run retains activity failure causes "
              "and this worker's registration is not a cause reader; abandoning the task",
              task.get("task_id"))
    return LocalActivityExecutionAborted("history requires the activity failure cause reader")


class _RemoteActivityApplicationFailure(Exception):
    def __init__(self, failure: CallbackFailure) -> None:
        super().__init__(failure.message)
        self.failure = failure


class _LocalActivityTimedOut(Exception):
    def __init__(self, kind: str) -> None:
        super().__init__(f"local activity {kind} timeout elapsed")
        self.kind = kind


class _CooperativeCancellationObserved(LocalActivityExecutionAborted):
    """Return transport observation to the worker, never to authored cleanup."""


class _ConditionClockRequiresCompletion(LocalActivityExecutionAborted):
    """The engine refused retained-claim work until the task's confirmation completes."""


def _requires_completion(error: BaseException | None) -> bool:
    """Whether a refusal (or its cause) is ``condition_wait_resolution_clock_requires_completion``."""
    seen: set[int] = set()
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        if isinstance(error, _ConditionClockRequiresCompletion) or (
            isinstance(error, ServerError) and error.reason() == _condition_resolution_clock.REQUIRES_COMPLETION
        ):
            return True
        error = error.__cause__ or error.__context__
    return False


class _WorkflowClaimDeferred(LocalActivityExecutionAborted):
    """Server released this claim until cancellation acknowledgments resolve."""


class _WorkflowClaimRequestFailed(Exception):
    """A request for this workflow task got no usable answer; the run's code is not at fault."""


def _refusal_hint(error: Exception) -> str:
    """What to change in the workflow, when the Server's reason alone doesn't say it."""
    if isinstance(error, ServerError) and error.reason() == "development_selection_shape_unqualified":
        return (
            ". ctx.select() can only race the pairs of steps that the Server lists in selection_member_pairs. "
            "Two activities or two timers aren't among them."
        )
    return ""


async def _claim_request(request: Awaitable[_R]) -> _R:
    """Await a request of a claimed task, and tell a lost connection from a replay failure (sdk-python#635)."""
    try:
        return await request
    except Exception as error:
        if isinstance(error, (TimeoutError, asyncio.TimeoutError)) or _outlasted_by_the_lease(error):
            raise _WorkflowClaimRequestFailed(
                "a request of this workflow task got no usable answer; the Server gives the task out again",
            ) from error
        raise


class _InvalidLocalActivityReport(NonRetryableError):
    pass


def _with_storage_admission_retries(
    fn: Callable[Concatenate[Worker, _P], Coroutine[Any, Any, _R]],
) -> Callable[Concatenate[Worker, _P], Coroutine[Any, Any, _R]]:
    @wraps(fn)
    async def run(self: Worker, /, *args: _P.args, **kwargs: _P.kwargs) -> _R:
        token = _worker_storage_admission_stop.set(self._stop.is_set)
        try:
            return await fn(self, *args, **kwargs)
        finally:
            _worker_storage_admission_stop.reset(token)
    return run


def _from_application(trace: TracebackType | None) -> TracebackType | None:
    """The traceback from the first frame outside the SDK on, or all of it if there is none."""
    sdk = os.path.dirname(os.path.abspath(__file__)) + os.sep
    frame = trace
    while frame is not None and os.path.abspath(frame.tb_frame.f_code.co_filename).startswith(sdk):
        frame = frame.tb_next
    return frame or trace


def _is_storage_admission_error(error: BaseException) -> bool:
    return isinstance(error, ServerError) and error.reason() in (
        "storage_pressure", "storage_admission_unavailable",
    )


# Retry schedule after a transient runtime failure, the same in every SDK:
# uniform(0, min(MAX, BASE * 2**(n - 1))) for the n-th consecutive failure.
_TRANSIENT_RETRY_BASE_SECONDS = 0.25
_TRANSIENT_RETRY_MAX_SECONDS = 4.0
# Statuses that are transient when they carry no protocol ``reason``: an
# upstream proxy, or an unclassified Server error (for example the HTTP 500
# a Server answered while its database failed over, cloud#752).
_UPSTREAM_UNAVAILABLE_STATUSES = (500, 502, 503, 504)
# Upper bound on a Server ``Retry-After`` the worker honours, in seconds.
_RETRY_AFTER_MAX_SECONDS = 60.0
# Retry bound for an activity outcome whose lease end is unknown.
_UNKNOWN_LEASE_OUTCOME_RETRY_SECONDS = 60.0
# How long a stopping worker still sends the report of a finished activity, even
# if its shutdown time is over, and how long one request may stay unanswered
# (durable-workflow/.github#933).
_REPORT_GRACE_SECONDS = 5.0
_STOPPING_REQUEST_SECONDS = 10.0
# The claimed activity task this dispatch publishes outcomes for.
_current_activity_claim: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar(
    "durable_workflow_activity_claim", default=None,
)
# Commands that only a workflow task's completion can carry.
_COMPLETION_ONLY_COMMANDS = frozenset({
    "record_local_activity", "open_condition_wait", "open_signal_wait", "complete_workflow", "fail_workflow",
    "continue_as_new", "cancel_selection_operation", "signal_external_workflow", "request_scope_cancellation",
})
# If the Server forgets a worker again this soon after it registered, the worker waits
# before it registers once more: 1 s, then twice as long each time, up to the maximum.
_REGISTER_AGAIN_MEMORY_SECONDS = 180.0
_REGISTER_AGAIN_MAX_SECONDS = 60.0
_TRANSIENT_UNAVAILABLE_REASONS = ("storage_unavailable", "backend_unavailable")


def _transient_runtime_error(error: BaseException) -> bool:
    """Whether a failed request may succeed unchanged once the runtime recovers.

    Transient: a refused, reset or timed-out connection; a 500, 502, 503 or
    504 without a protocol ``reason`` (an upstream proxy, or an unclassified
    Server error such as a database failover); a 503 whose reason is
    ``storage_unavailable`` or ``backend_unavailable`` (native Server answers
    every storage failure with that body, for example during warm-up); and
    any 5xx or 429 that says ``retryable: true``. Never ``retryable: false``,
    a 5xx with any other typed ``reason``, authentication or authorization
    failures, or other protocol refusals.
    """
    if isinstance(error, httpx.TransportError):
        return True
    if not isinstance(error, ServerError):
        return False
    body = error.body if isinstance(error.body, Mapping) else None
    retryable = body.get("retryable") if body is not None else None
    if retryable is False or not (error.status >= 500 or error.status == 429):
        return False
    if retryable is True:
        return True
    if error.status == 503 and error.reason() in _TRANSIENT_UNAVAILABLE_REASONS:
        return True
    # An untyped 5xx, or the Server's generic `server_error` (what a database
    # failover returns, durable-workflow/cloud#752), is an outage; a typed reason is not.
    return error.status in _UPSTREAM_UNAVAILABLE_STATUSES and (
        body is None or body.get("reason") in (None, "server_error")
    )


def _outlasted_by_the_lease(error: BaseException) -> bool:
    """Whether a claimed task's request is worth repeating while the lease lasts.

    A running worker also rides out a refused token (see ``_refused_token``),
    so a short refusal doesn't lose the outcome of finished work.
    """
    return _transient_runtime_error(error) or _auth_refusal(error)


def _unanswered(error: BaseException) -> bool:
    """Whether a request about a claimed activity got no answer about the claim itself."""
    return isinstance(error, (asyncio.TimeoutError, TimeoutError)) or _outlasted_by_the_lease(error)


def _transient_discovery_error(error: BaseException) -> bool:
    """Whether a failed cluster-info read may succeed once the runtime recovers.

    The read is a side-effect-free GET, so every connection failure and every
    5xx or 429 is transient unless the Server says ``retryable: false``.
    Authentication, authorization and other typed refusals are not.
    """
    if _transient_runtime_error(error):
        return True
    if not isinstance(error, ServerError) or not (error.status >= 500 or error.status == 429):
        return False
    body = error.body if isinstance(error.body, Mapping) else None
    return body is None or body.get("retryable") is not False


# Poll retries use the same full jitter with a 10 s cap, so a poller recovers
# quickly after an outage. A long outage escalates from warnings to errors.
_POLL_RETRY_MAX_SECONDS = 10.0
# With provisional activity delivery, shutdown lets the in-flight activity
# poll answer for this long before cancelling it, so a reservation already on
# its way is released rather than left to fenced deregistration or expiry.
_PROVISIONAL_POLL_SETTLE_SECONDS = 2.0
_POLL_OUTAGE_ERROR_AFTER_SECONDS = 60.0
_POLL_OUTAGE_ERROR_EVERY_SECONDS = 300.0


def _transient_retry_delay(failures: int) -> float:
    exponent = min(max(failures - 1, 0), 16)
    return random.uniform(0.0, min(_TRANSIENT_RETRY_MAX_SECONDS, _TRANSIENT_RETRY_BASE_SECONDS * 2 ** exponent))


def _retry_after_delay(error: BaseException) -> float:
    """The Server's ``Retry-After`` for this failure, capped, or 0 when it sent none."""
    retry_after = getattr(error, "retry_after", None)
    if not isinstance(retry_after, (int, float)) or not _positive_seconds(retry_after):
        return 0.0
    return min(float(retry_after), _RETRY_AFTER_MAX_SECONDS)


def _transient_backoff(failures: int, error: BaseException) -> float:
    """The shared jittered backoff, lengthened to a bounded Server ``Retry-After``."""
    return max(_transient_retry_delay(failures), _retry_after_delay(error))


def _lease_seconds_left(expires: object) -> float | None:
    """Seconds until an ISO-8601 ``lease_expires_at``, or ``None`` when it is unknown."""
    try:
        deadline = datetime.fromisoformat(str(expires).replace("Z", "+00:00"))
    except ValueError:
        return None
    if deadline.tzinfo is None:
        return None
    return (deadline - datetime.now(timezone.utc)).total_seconds()


def _positive_seconds(value: object) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value > 0
    )


#: Failure type and class of an activity attempt whose result cannot be
#: delivered under the Server's payload limits (the same in PHP and Rust).
ACTIVITY_RESULT_TOO_LARGE = "ActivityResultTooLarge"


def _activity_result_too_large_message(error: BaseException) -> str | None:
    """The failure message for an undeliverable oversized result, or ``None``."""
    if _payload_too_large(error):
        # _payload_too_large established a ServerError with a mapping body.
        limit = getattr(error, "body", {}).get("limit")
        limit_text = (f"the Server's payload limit of {limit} bytes" if type(limit) is int
                      else "the Server's payload limit")
        return f"activity result exceeds {limit_text} and cannot be stored externally under the current policy"
    if isinstance(error, ExternalPayloadOversized):
        return f"activity result exceeds the Server's external payload limit: {error}"
    return None


def _payload_too_large(error: BaseException) -> bool:
    """A ``413 payload_too_large`` request-size refusal (refused before processing)."""
    return (isinstance(error, ServerError) and error.status == 413 and isinstance(error.body, Mapping)
            and error.body.get("reason") == "payload_too_large")


def _auth_refusal(error: BaseException) -> bool:
    return isinstance(error, Unauthorized) or isinstance(error, ServerError) and error.status in (401, 403)


def _committed_own_activity_completion(error: BaseException, task_id: str, attempt_id: str, worker_id: str) -> bool:
    """Whether a refusal answers a resend of a completion this worker already committed.

    After a transient hid a committed completion, native Server answers the
    resend with ``409 stale_attempt``, ``recorded: false``, the same task,
    attempt and lease owner, and activity, attempt and task all ``completed``
    (the same rule as PHP's ``Worker::isCommittedActivityCompletion``). Any
    other ``stale_attempt`` is a closed attempt, not this worker's completion.
    """
    if not isinstance(error, ServerError) or error.status != 409 or not isinstance(error.body, Mapping):
        return False
    body = error.body
    return (body.get("reason") == "stale_attempt" and body.get("recorded") is False
            and body.get("outcome") == "completed" and body.get("task_id") == task_id
            and body.get("activity_attempt_id") == attempt_id and body.get("lease_owner") == worker_id
            and all(body.get(key) == "completed" for key in ("activity_status", "attempt_status", "task_status")))


def _registration_unknown(error: BaseException) -> bool:
    return isinstance(error, ServerError) and error.reason() == "worker_not_registered"


def _query_poll_lost_registration(error: BaseException) -> bool:
    """Whether the workflow poll or the heartbeat has to say what became of the registration.

    Servers before 3.76.0 answer a query poll with ``stale_worker_registration``
    also when they don't know the worker at all. The answer comes at once, so the
    caller waits before it asks again.
    """
    return _registration_unknown(error) or (
        isinstance(error, ServerError) and error.reason() == "stale_worker_registration"
    )


def _closed_activity_attempt(error: BaseException, attempt_id: str) -> bool:
    """A ``409 stale_attempt`` for this attempt: it is settled, so resending cannot record anything."""
    return (isinstance(error, ServerError) and error.status == 409 and isinstance(error.body, Mapping)
            and error.body.get("reason") == "stale_attempt" and error.body.get("activity_attempt_id") == attempt_id)


def _poll_error_summary(error: BaseException) -> str:
    error_class = type(error).__name__
    if isinstance(error, Unauthorized) or isinstance(error, ServerError) and error.status == 401:
        return f"{error_class}: authentication failed (HTTP 401); check the worker credentials"
    if isinstance(error, ServerError) and error.status == 403:
        return f"{error_class}: authorization failed (HTTP 403); check the worker credentials and permissions"
    if not isinstance(error, ServerError):
        # Transport messages may be empty or contain private URLs/credentials.
        return error_class
    reason = error.reason()
    if not isinstance(reason, str) or not reason:
        return f"{error_class}: server returned {error.status}"
    return f"{error_class}: server returned {error.status} reason={reason[:64]!r}"


#: How long this worker holds a run's re-delivered workflow task after it
#: reported a fault for that run: ``min(5 s, 1 s * 2**(n - 1))`` plus up to
#: 10 % jitter, where ``n`` counts consecutive faults with the same fence.
#:
#: This is a bounded client-side guard against a hot fault loop. The real
#: backoff belongs to the Server, which can delay the retry's availability for
#: every worker alike. A held task is leased to this worker, so a compatible
#: worker can't take the run meanwhile. The short cap keeps that window to a
#: few seconds: once the hold ends the task runs, faults again, and is
#: re-created for whichever worker polls next.
_TASK_FAULT_BACKOFF_BASE_SECONDS = 1.0
_TASK_FAULT_BACKOFF_MAX_SECONDS = 5.0
_TASK_FAULT_BACKOFF_JITTER = 0.1
#: A run that has not faulted for this long starts again at ``n = 1``.
_TASK_FAULT_BACKOFF_TTL_SECONDS = 600.0
_TASK_FAULT_BACKOFF_MAX_RUNS = 4096
#: A held task's lease is renewed at least every 20 s, and before half of a
#: shorter lease (or its last 10 s) has passed.
_TASK_FAULT_BACKOFF_RENEW_SECONDS = 20.0
_TASK_FAULT_BACKOFF_LEASE_MARGIN_SECONDS = 10.0


@dataclasses.dataclass
class _TaskFaultStreak:
    fence: tuple[str, int | None]
    faults: int
    ready_at: float
    recorded_at: float


class _WorkflowTaskFaultBackoff:
    """Consecutive workflow-task faults per run, and when the run may run again.

    The streak is keyed by run ID and failure fence (reason and history
    sequence): a fault with a different fence starts a new streak at one.
    A successful completion clears the run. Streaks expire after the TTL, and
    the oldest are dropped beyond ``max_runs``.
    """

    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.monotonic,
        jitter: Callable[[], float] | None = None,
        ttl: float = _TASK_FAULT_BACKOFF_TTL_SECONDS,
        max_runs: int = _TASK_FAULT_BACKOFF_MAX_RUNS,
    ) -> None:
        self._clock = clock
        self._jitter = jitter
        self._ttl = ttl
        self._max_runs = max_runs
        self._streaks: dict[str, _TaskFaultStreak] = {}

    def __len__(self) -> int:
        return len(self._streaks)

    def faults(self, run_id: str) -> int:
        streak = self._streaks.get(run_id)
        return streak.faults if streak is not None else 0

    def record_fault(self, run_id: str, fence: tuple[str, int | None]) -> float:
        """Count a reported fault and return how long the run now waits."""
        now = self._clock()
        self._expire(now)
        previous = self._streaks.pop(run_id, None)
        faults = previous.faults + 1 if previous is not None and previous.fence == fence else 1
        delay = min(_TASK_FAULT_BACKOFF_MAX_SECONDS, _TASK_FAULT_BACKOFF_BASE_SECONDS * 2.0 ** min(faults - 1, 16))
        jitter = self._jitter() if self._jitter is not None else random.uniform(0.0, 1.0)
        delay *= 1.0 + _TASK_FAULT_BACKOFF_JITTER * min(max(jitter, 0.0), 1.0)
        # Re-inserted last, so the dict stays ordered oldest fault first.
        self._streaks[run_id] = _TaskFaultStreak(fence, faults, now + delay, now)
        while len(self._streaks) > self._max_runs:
            del self._streaks[next(iter(self._streaks))]
        return delay

    def remaining(self, run_id: str) -> float:
        streak = self._streaks.get(run_id)
        return max(0.0, streak.ready_at - self._clock()) if streak is not None else 0.0

    def reset(self, run_id: str) -> None:
        self._streaks.pop(run_id, None)

    def _expire(self, now: float) -> None:
        while self._streaks:
            run_id = next(iter(self._streaks))
            if now - self._streaks[run_id].recorded_at < self._ttl:
                return
            del self._streaks[run_id]


@dataclasses.dataclass
class _WorkflowTaskReport:
    """What one workflow-task dispatch reported: a fault fence or a completion."""

    fault: tuple[str, int | None] | None = None
    completed: bool = False


_WORKFLOW_TASK_REPORT: contextvars.ContextVar[_WorkflowTaskReport | None] = contextvars.ContextVar(
    "durable_workflow_workflow_task_report", default=None,
)


class _ServerLink:
    """What one worker logs about a Server that it can't reach (.github#954).

    One line when it loses the Server and one when the Server answers again,
    however many pollers notice it. A long outage is repeated as an error, after
    a minute and then every five minutes. The query poller has its own thread.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._lost_at: float | None = None
        self._last_error_at: float | None = None

    def failed(self, what: str, summary: str) -> None:
        now = time.monotonic()
        with self._lock:
            first = self._lost_at is None
            if self._lost_at is None:
                self._lost_at = now
            lasted = now - self._lost_at
            repeats = lasted >= _POLL_OUTAGE_ERROR_AFTER_SECONDS and (
                self._last_error_at is None or now - self._last_error_at >= _POLL_OUTAGE_ERROR_EVERY_SECONDS
            )
            if repeats:
                self._last_error_at = now
        if first:
            log.warning("%s: %s; it tries again until the Server answers", what, summary)
        elif repeats:
            log.error("the Server hasn't answered the worker for %.0f s: %s; it still tries again", lasted, summary)

    def answered(self) -> None:
        if self._lost_at is None:
            return
        with self._lock:
            lost_at, self._lost_at, self._last_error_at = self._lost_at, None, None
        if lost_at is not None:
            log.info("the Server answers the worker again, after %.1f s", time.monotonic() - lost_at)


class _PollFailureBackoff:
    """One failure streak per poller, independent of durable retry policies."""

    def __init__(self, link: _ServerLink | None = None) -> None:
        self._link = link or _ServerLink()
        self._forget()

    def reset(self) -> None:
        self._link.answered()
        self._forget()

    def _forget(self) -> None:
        self._failures = 0
        self._last_summary: str | None = None
        self._last_warning_at = 0.0

    def retry_delay(self, error: Exception, task_kind: str, *, minimum_delay: float = 0.0) -> float:
        # Full jitter up to 10 s: uniform(0, min(10, 0.25 * 2**(n - 1))). A
        # bounded Server retry delay (minimum_delay) is still honoured.
        self._failures += 1
        exponent = min(self._failures - 1, 16)
        delay = max(minimum_delay, random.uniform(
            0.0, min(_POLL_RETRY_MAX_SECONDS, _TRANSIENT_RETRY_BASE_SECONDS * 2 ** exponent),
        ))
        summary = _poll_error_summary(error)
        now = time.monotonic()
        if _auth_refusal(error):
            # Every refusal is loud. The poller still retries so rotated
            # credentials recover without a restart, until the worker's
            # refused_token_timeout.
            log.error(
                "%s poll error: %s; route=/worker/%s-tasks/poll; retrying in %.2f s so rotated credentials "
                "can recover", task_kind, summary, task_kind, delay,
            )
            self._last_summary = summary
            self._last_warning_at = now
        elif _server_lost(error):
            self._link.failed("the worker lost the Server", _outage_summary(error, f"{task_kind}-tasks/poll"))
        elif summary != self._last_summary or now - self._last_warning_at >= 60.0:
            log.warning(
                "%s poll error: %s; route=/worker/%s-tasks/poll; retrying in %.2f s",
                task_kind, summary, task_kind, delay,
            )
            self._last_summary = summary
            self._last_warning_at = now
        return delay


def _server_lost(error: BaseException) -> bool:
    """Whether the Server gave no complete answer, or it or a proxy in front of it can't answer now."""
    return isinstance(error, httpx.TransportError) or (
        isinstance(error, ServerError) and error.status >= 500 and _transient_discovery_error(error)
    )


def _outage_summary(error: Exception, route: str) -> str:
    return f"{_poll_error_summary(error)}; route=/worker/{route}"


def _poll_capacity_delay(error: BaseException, task_kind: str, task_queue: str) -> int | None:
    if not isinstance(error, ServerError):
        return None
    return error.poll_capacity_backpressure_delay(task_kind, task_queue)


def _backend_lock_poll_delay(
    error: Exception, task_kind: str, task_queue: str, namespace: object,
) -> int | None:
    if not isinstance(error, ServerError) or error.status != 503:
        return None
    body = error.body
    if (
        not isinstance(body, dict) or not isinstance(namespace, str) or not namespace
        or body.get("reason") != "backend_lock_pressure"
        or body.get("poll_status") != "backend_lock_pressure"
        or "task" not in body or body["task"] is not None
        or body.get("task_kind") != task_kind + "_task"
        or body.get("task_queue") != task_queue or body.get("namespace") != namespace
        or ("retryable" in body and body["retryable"] is not True)
        or ("request_admitted" in body and body["request_admitted"] is not False)
        or type(body.get("retry_after_seconds")) is not int
        or not 0 < body["retry_after_seconds"] <= 60
    ):
        return None
    return int(body["retry_after_seconds"])


def _command_payload_codec(codec: object) -> str:
    if codec is None:
        return serializer.AVRO_CODEC
    return _validate_payload_codec(codec)


def _validate_payload_codec(codec: object) -> str:
    if isinstance(codec, str) and codec == serializer.AVRO_CODEC:
        return codec
    raise _unsupported_payload_codec(codec)


def _unsupported_payload_codec(codec: object) -> ValueError:
    return ValueError(
        "unsupported_payload_codec: workflow payload codec "
        f"{codec!r} is not supported by Durable Workflow 2.0; use codec='avro' "
        "with the fixed Avro Value schema and single-object framing. JSON remains "
        "the HTTP document transport, not a workflow payload codec."
    )


def _activity_name(fn: Callable[..., Any]) -> str:
    return getattr(fn, "__activity_name__", fn.__name__)


def _workflow_name(cls: type) -> str:
    return getattr(cls, "__workflow_name__", cls.__name__)


def _string_or_none(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


def _exception_class_name(error: BaseException | type[BaseException]) -> str:
    cls = error if isinstance(error, type) else type(error)
    return f"{cls.__module__}.{cls.__qualname__}"


def _exception_code(error: BaseException) -> int | None:
    code = getattr(error, "code", None)
    return code if isinstance(code, int) else None


def _is_missing_payload_placeholder(value: Any) -> bool:
    return value is None or (isinstance(value, str) and value == "")


def _is_final_query_task_rejection(error: BaseException) -> bool:
    return (
        isinstance(error, ServerError)
        and error.status in {404, 409}
        and error.reason() in _QUERY_TASK_FINAL_REJECTION_REASONS
    )


def _resolution_clock_refusal(error: BaseException | None) -> bool:
    """Whether a refusal (or its cause) is a ``condition_wait_resolution_clock_*`` decision.

    Native records any workflow-task failure report as a replay failure that
    blocks the run until repair, so these refusals are never reported: the
    claim is left to its lease and the task is delivered again.
    """
    seen: set[int] = set()
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        if isinstance(error, _ConditionClockRequiresCompletion):
            return True
        if isinstance(error, ServerError):
            reason = error.reason()
            if isinstance(reason, str) and "condition_wait_resolution_clock" in reason:
                return True
        if isinstance(error, InvalidArgument) and (
            "condition_wait_resolution_clock" in str(error)
            or (isinstance(error.errors, Mapping)
                and any("condition_wait_resolution_clock" in str(key) for key in error.errors))
        ):
            return True
        error = error.__cause__ or error.__context__
    return False


# sdk-python#561: Native before 3.62.0 records a `record_side_effect` that
# carries a `workflow_stream` directive and drops the directive (server#1870),
# so stream items emitted from workflow code would be lost without an error.
# Only a Server whose cluster info advertises `workflow_stream_directives`
# applies them; on any other, the workflow task fails before the command is
# sent and is retried once the Server is upgraded.
WORKFLOW_STREAM_DIRECTIVES_UNAVAILABLE = (
    "workflow_stream_directives_unavailable: the Server does not apply workflow stream directives; "
    "upgrade it to a release that advertises workflow_stream_directives (Native 3.62.0 or later)"
)


def _supports_workflow_stream_directives(info: Mapping[str, Any]) -> bool:
    capabilities = info.get("capabilities")
    return isinstance(capabilities, Mapping) and capabilities.get("workflow_stream_directives") is True


def _should_fail_workflow_task_after_completion_error(error: BaseException) -> bool:
    if _resolution_clock_refusal(error):
        return False
    # The run already failed with a structural-limit failure. A workflow-task
    # failure would retry the same oversized completion or block replay.
    if isinstance(error, WorkflowTaskCompletionTooLarge):
        return False
    if isinstance(error, ExternalPayloadError):
        return False
    if isinstance(error, InvalidArgument):
        return True

    if isinstance(error, ServerError):
        if error.status >= 500 or error.status == 429:
            return False

        return error.reason() not in _WORKFLOW_TASK_COMPLETION_AMBIGUOUS_REJECTION_REASONS

    return isinstance(error, DurableWorkflowError)


def _bare_confirmation_refused(error: BaseException) -> bool:
    """Native's validation refusal of an empty-commands completion (422 ``errors.commands``)."""
    if isinstance(error, InvalidArgument):
        errors: Any = error.errors
    elif isinstance(error, ServerError) and error.status == 422 and isinstance(error.body, Mapping):
        errors = error.body.get("errors")
    else:
        return False
    return isinstance(errors, Mapping) and "commands" in errors


def _should_retry_workflow_task_completion_error(error: BaseException) -> bool:
    if _is_storage_admission_error(error):
        return False
    if isinstance(error, ExternalPayloadError):
        return error.retryable
    if _auth_refusal(error):
        return True
    if isinstance(error, ServerError):
        return error.status >= 500 or error.status == 429

    return not isinstance(error, DurableWorkflowError)


def _signal_arguments_envelope_from_export(
    signal: Mapping[str, Any],
    *,
    default_codec: str | None,
) -> dict[str, Any] | None:
    raw_arguments = signal.get("arguments")
    if raw_arguments is None:
        return None

    codec = signal.get("payload_codec")
    if not isinstance(codec, str) or codec == "":
        codec = default_codec or serializer.AVRO_CODEC

    if isinstance(raw_arguments, str):
        if raw_arguments == "":
            return None
        return {"codec": codec, "blob": raw_arguments}

    if not isinstance(raw_arguments, Mapping):
        return None

    envelope = dict(raw_arguments)
    if "blob" not in envelope and "external_storage" not in envelope:
        return None
    envelope.setdefault("codec", codec)
    return envelope


def _suffix_continues(events: list[dict[str, Any]], after: int, last: Any) -> bool:
    """Whether ``events`` run gap-free from ``after + 1`` and end at ``last``."""
    if type(last) is not int or last < after:
        return False
    if any(not isinstance(event, dict) for event in events):
        return False
    sequences = [event.get("sequence") for event in events]
    if any(type(sequence) is not int for sequence in sequences):
        return False
    return sequences == list(range(after + 1, last + 1))


def _history_events_from_query_export(history: Any, history_export: Any) -> Any:
    if isinstance(history, list) and history:
        return history
    if not isinstance(history_export, Mapping):
        return history

    raw_events = history_export.get("history_events")
    if not isinstance(raw_events, list):
        return history

    events: list[Any] = []
    changed = False
    for raw_event in raw_events:
        if not isinstance(raw_event, Mapping):
            events.append(raw_event)
            continue

        event = dict(raw_event)
        if "event_type" not in event:
            export_type = event.get("type")
            if isinstance(export_type, str) and export_type:
                event["event_type"] = export_type
                changed = True
        events.append(event)

    if events:
        return events
    return history if isinstance(history, list) or not changed else events


def _activity_result_by_sequence_from_export(
    history_export: Mapping[str, Any],
) -> dict[int, Mapping[str, Any]]:
    raw_activities = history_export.get("activities")
    if not isinstance(raw_activities, list):
        return {}

    results: dict[int, Mapping[str, Any]] = {}
    for raw_activity in raw_activities:
        if not isinstance(raw_activity, Mapping):
            continue
        sequence = raw_activity.get("sequence")
        if isinstance(sequence, str) and sequence.isdigit():
            sequence = int(sequence)
        if not isinstance(sequence, int):
            continue
        if _is_missing_payload_placeholder(raw_activity.get("result")):
            continue
        results.setdefault(sequence, raw_activity)

    return results


def _query_history_with_export_signal_arguments(
    history: Any,
    history_export: Any,
    *,
    default_codec: str | None,
) -> Any:
    # Query-task history may be omitted or compact when the server routes a
    # completed/in-flight query to a fresh worker. The attached export remains
    # the durable source for replay payloads needed to rebuild workflow state.
    history = _history_events_from_query_export(history, history_export)
    if not isinstance(history, list) or not isinstance(history_export, Mapping):
        return history

    raw_signals = history_export.get("signals")
    if not isinstance(raw_signals, list):
        raw_signals = []

    export_payloads = history_export.get("payloads")
    export_codec = (
        export_payloads.get("codec")
        if isinstance(export_payloads, Mapping)
        else None
    )
    signal_default_codec = default_codec
    if signal_default_codec is None and isinstance(export_codec, str) and export_codec:
        signal_default_codec = export_codec

    signals_by_id: dict[str, Mapping[str, Any]] = {}
    signals_by_command_id: dict[str, Mapping[str, Any]] = {}
    signals_by_name: dict[str, list[Mapping[str, Any]]] = {}
    for raw_signal in raw_signals:
        if not isinstance(raw_signal, Mapping):
            continue
        envelope = _signal_arguments_envelope_from_export(raw_signal, default_codec=signal_default_codec)
        if envelope is None:
            continue
        signal_id = raw_signal.get("id")
        if isinstance(signal_id, str) and signal_id:
            signals_by_id[signal_id] = raw_signal
        command_id = raw_signal.get("command_id")
        if isinstance(command_id, str) and command_id:
            signals_by_command_id[command_id] = raw_signal
        name = raw_signal.get("name")
        if isinstance(name, str) and name:
            signals_by_name.setdefault(name, []).append(raw_signal)

    signals_available = bool(signals_by_id or signals_by_command_id or signals_by_name)

    activity_results_by_sequence = _activity_result_by_sequence_from_export(history_export)

    name_offsets: dict[str, int] = {}
    enriched: list[Any] = []
    changed = False
    for raw_event in history:
        if not isinstance(raw_event, Mapping):
            enriched.append(raw_event)
            continue
        event_type = raw_event.get("event_type") or raw_event.get("type")
        base_event = dict(raw_event)
        if "event_type" not in base_event and isinstance(event_type, str) and event_type:
            base_event["event_type"] = event_type
            changed = True
        raw_event = base_event
        raw_payload = raw_event.get("payload")
        if not isinstance(raw_payload, Mapping):
            enriched.append(raw_event)
            continue

        if event_type == "ActivityCompleted":
            payload = dict(raw_payload)
            sequence = payload.get("sequence") or payload.get("workflow_sequence")
            if isinstance(sequence, str) and sequence.isdigit():
                sequence = int(sequence)
            activity = activity_results_by_sequence.get(sequence) if isinstance(sequence, int) else None
            if activity is not None:
                payload_changed = False
                if (
                    _is_missing_payload_placeholder(payload.get("result"))
                    and not _is_missing_payload_placeholder(activity.get("result"))
                ):
                    payload["result"] = activity["result"]
                    payload_changed = True
                if not (
                    isinstance(payload.get("payload_codec"), str)
                    and payload.get("payload_codec")
                ) and isinstance(activity.get("payload_codec"), str):
                    payload["payload_codec"] = activity["payload_codec"]
                    payload_changed = True
                if not (
                    isinstance(payload.get("activity_type"), str)
                    and payload.get("activity_type")
                ) and isinstance(activity.get("activity_type"), str):
                    payload["activity_type"] = activity["activity_type"]
                    payload_changed = True
                if payload_changed:
                    event = dict(raw_event)
                    event["payload"] = payload
                    enriched.append(event)
                    changed = True
                    continue
            enriched.append(raw_event)
            continue

        if event_type != "SignalReceived":
            enriched.append(raw_event)
            continue
        if not signals_available:
            enriched.append(raw_event)
            continue
        signal: Mapping[str, Any] | None = None
        signal_id = raw_payload.get("signal_id")
        if isinstance(signal_id, str) and signal_id:
            signal = signals_by_id.get(signal_id)
        if signal is None:
            command_id = raw_payload.get("workflow_command_id") or raw_event.get("workflow_command_id")
            if isinstance(command_id, str) and command_id:
                signal = signals_by_command_id.get(command_id)
        if signal is None:
            signal_name = raw_payload.get("signal_name")
            if isinstance(signal_name, str) and signal_name:
                candidates = signals_by_name.get(signal_name, [])
                offset = name_offsets.get(signal_name, 0)
                if offset < len(candidates):
                    signal = candidates[offset]
                    name_offsets[signal_name] = offset + 1
        if signal is None:
            enriched.append(dict(raw_event))
            continue

        payload = dict(raw_payload)
        payload_changed = False
        workflow_sequence = signal.get("workflow_sequence")
        if isinstance(workflow_sequence, int) and not isinstance(payload.get("workflow_sequence"), int):
            payload["workflow_sequence"] = workflow_sequence
            payload_changed = True
        elif (
            isinstance(workflow_sequence, str)
            and workflow_sequence.isdigit()
            and not isinstance(payload.get("workflow_sequence"), int)
        ):
            payload["workflow_sequence"] = int(workflow_sequence)
            payload_changed = True

        envelope = _signal_arguments_envelope_from_export(signal, default_codec=signal_default_codec)
        if envelope is not None:
            if _is_missing_payload_placeholder(payload.get("arguments")):
                payload["arguments"] = envelope
                payload_changed = True
            if not (
                isinstance(payload.get("payload_codec"), str)
                and payload.get("payload_codec")
            ):
                payload["payload_codec"] = envelope.get("codec")
                payload_changed = True

        if not payload_changed:
            enriched.append(raw_event)
            continue

        event = dict(raw_event)
        event["payload"] = payload
        enriched.append(event)
        changed = True

    return enriched if changed else history


def _query_history_events(
    history: Any,
    history_export: Any,
    *,
    default_codec: str | None,
    namespace: Any = None,
) -> Any:
    events = history if isinstance(history, list) else []

    if isinstance(history_export, Mapping):
        export_events = history_export.get("history_events")
        if isinstance(export_events, list) and len(export_events) > len(events):
            events = export_events

    events = _query_history_with_export_signal_arguments(
        events,
        history_export,
        default_codec=default_codec,
    )
    # Native's query and update-validation task history omits each event's
    # namespace, which scope replay checks. The task was claimed in the
    # worker's namespace, so its events belong to it (sdk-python#548).
    if isinstance(namespace, str) and namespace and isinstance(events, list) and any(
        isinstance(event, Mapping) and event.get("event_type") == "CancellationScopeOpened" for event in events
    ):
        events = [
            {**event, "namespace": namespace} if isinstance(event, Mapping) and "namespace" not in event else event
            for event in events
        ]
    return events


def _callable_fingerprint_payload(value: object) -> str:
    if isinstance(value, staticmethod | classmethod):
        value = value.__func__
    if not isinstance(value, FunctionType):
        return repr(value)

    try:
        return inspect.getsource(value)
    except (OSError, TypeError):
        code = value.__code__
        return repr(
            (
                code.co_argcount,
                code.co_posonlyargcount,
                code.co_kwonlyargcount,
                code.co_code,
                code.co_consts,
                code.co_names,
                code.co_varnames,
            )
        )


def _workflow_definition_fingerprint(cls: type) -> str:
    h = hashlib.sha256()
    h.update(b"durable-workflow-python.workflow-definition.v1\0")
    h.update(f"{cls.__module__}.{cls.__qualname__}\0".encode())
    h.update(f"{_workflow_name(cls)}\0".encode())

    for registry_name in (
        "__workflow_signals__",
        "__workflow_queries__",
        "__workflow_updates__",
        "__workflow_update_validators__",
    ):
        registry = getattr(cls, registry_name, {}) or {}
        h.update(registry_name.encode())
        h.update(repr(sorted(registry.items())).encode())

    try:
        h.update(inspect.getsource(cls).encode())
    except (OSError, TypeError):
        for attr, value in sorted(cls.__dict__.items()):
            if attr.startswith("__") and attr.endswith("__"):
                continue
            h.update(attr.encode())
            h.update(_callable_fingerprint_payload(value).encode())

    return f"sha256:{h.hexdigest()}"


def _string_annotation_type(annotation: str) -> tuple[str | None, bool]:
    value = annotation.strip().replace("typing.", "")
    if (
        (value.startswith("Optional[") or value.startswith("Union["))
        and value.endswith("]")
    ):
        inner = value[value.index("[") + 1 : -1]
        separator = "," if value.startswith("Union[") else None
        members = inner.split(separator) if separator is not None else [inner, "None"]
        return _union_annotation_type(members)
    if "|" in value:
        return _union_annotation_type(value.split("|"))

    base = value.split("[", 1)[0].strip().lower()
    protocol_type = {
        "any": "mixed",
        "bool": "bool",
        "callable": "callable",
        "dict": "array",
        "float": "float",
        "frozenset": "array",
        "int": "int",
        "iterable": "array",
        "list": "array",
        "mapping": "array",
        "none": "null",
        "nonetype": "null",
        "object": "mixed",
        "sequence": "array",
        "set": "array",
        "str": "string",
        "tuple": "array",
    }.get(base)
    if protocol_type is None:
        return None, True
    return protocol_type, protocol_type in {"mixed", "null"}


def _union_annotation_type(annotations: Iterable[Any]) -> tuple[str, bool]:
    types_seen: list[str] = []
    allows_null = False
    for annotation in annotations:
        protocol_type, member_allows_null = _command_parameter_type(annotation)
        if protocol_type is None or protocol_type == "mixed":
            return "mixed", True
        if protocol_type == "null":
            allows_null = True
        if protocol_type not in types_seen:
            types_seen.append(protocol_type)
        allows_null = allows_null or member_allows_null

    if not types_seen:
        return "mixed", True
    return "|".join(types_seen), allows_null


def _command_parameter_type(annotation: Any) -> tuple[str | None, bool]:
    if annotation is inspect.Parameter.empty:
        return None, True
    if isinstance(annotation, str):
        return _string_annotation_type(annotation)
    if annotation is Any or annotation is object:
        return "mixed", True
    if annotation is None or annotation is type(None):
        return "null", True

    origin = get_origin(annotation)
    if origin is Annotated:
        arguments = get_args(annotation)
        return _command_parameter_type(arguments[0]) if arguments else ("mixed", True)
    if origin in {Union, types.UnionType}:
        return _union_annotation_type(get_args(annotation))
    if origin is Literal:
        return _union_annotation_type(type(value) if value is not None else None for value in get_args(annotation))

    scalar_type = {
        bool: "bool",
        float: "float",
        int: "int",
        str: "string",
    }.get(annotation)
    if scalar_type is not None:
        return scalar_type, False
    if annotation in {datetime, uuid.UUID}:
        return "string", False

    candidate = origin or annotation
    if candidate is Callable:
        return "callable", False
    if isinstance(candidate, type):
        try:
            if issubclass(candidate, Mapping) or (
                issubclass(candidate, Iterable) and not issubclass(candidate, str | bytes)
            ):
                return "array", False
        except TypeError:
            pass

    # Custom Python objects do not have a language-neutral admission type.
    # Keep their arguments permissive and let the SDK serializer/handler
    # perform the language-specific conversion and validation.
    return None, True


def _command_handler_contract(
    workflow_cls: type,
    command_name: str,
    attribute_name: str,
) -> dict[str, Any]:
    descriptor = inspect.getattr_static(workflow_cls, attribute_name)
    is_static = isinstance(descriptor, staticmethod)
    if isinstance(descriptor, staticmethod | classmethod):
        handler = descriptor.__func__
    else:
        handler = getattr(workflow_cls, attribute_name)

    signature = inspect.signature(handler)
    try:
        type_hints = get_type_hints(handler)
    except (NameError, TypeError):
        type_hints = {}

    signature_parameters = list(signature.parameters.values())
    if not is_static and signature_parameters:
        signature_parameters = signature_parameters[1:]

    parameters: list[dict[str, Any]] = []
    for position, parameter in enumerate(signature_parameters):
        if parameter.kind in {
            inspect.Parameter.KEYWORD_ONLY,
            inspect.Parameter.VAR_KEYWORD,
        }:
            raise TypeError(
                f"Workflow command handler {workflow_cls.__name__}.{attribute_name} "
                f"uses unsupported parameter {parameter.name!r}; handlers must accept positional arguments."
            )

        default_available = parameter.default is not inspect.Parameter.empty
        default: Any = None
        if default_available:
            default = parameter.default
            try:
                json.dumps(default, allow_nan=False)
            except (TypeError, ValueError) as exc:
                raise TypeError(
                    f"Workflow command handler {workflow_cls.__name__}.{attribute_name} "
                    f"has a non-serializable default for parameter {parameter.name!r}."
                ) from exc

        parameter_type, allows_null = _command_parameter_type(
            type_hints.get(parameter.name, parameter.annotation)
        )
        variadic = parameter.kind is inspect.Parameter.VAR_POSITIONAL
        parameters.append(
            {
                "name": parameter.name,
                "position": position,
                "required": not default_available and not variadic,
                "variadic": variadic,
                "default_available": default_available,
                "default": default,
                "type": parameter_type,
                "allows_null": allows_null,
            }
        )

    return {
        "name": command_name,
        "parameters": parameters,
    }


def _workflow_command_contract(cls: type) -> dict[str, Any]:
    contract: dict[str, Any] = {}
    for plural, singular, registry_name in (
        ("queries", "query", "__workflow_queries__"),
        ("signals", "signal", "__workflow_signals__"),
        ("updates", "update", "__workflow_updates__"),
    ):
        registry = getattr(cls, registry_name, {}) or {}
        names = sorted(registry)
        contract[plural] = names
        contract[f"{singular}_contracts"] = [_command_handler_contract(cls, name, registry[name]) for name in names]
    validators = getattr(cls, "__workflow_update_validators__", {}) or {}
    contract["update_validators"] = sorted(validators)
    return contract


class _ProtectedCommandArgumentsError(ValueError):
    pass


def _command_array(value: Any) -> bool:
    if isinstance(value, list):
        return True
    if not isinstance(value, dict) or not value:
        return False

    def integer_key(key: str) -> bool:
        if not key or len(key) > 20:
            return False
        try:
            number = int(key)
        except ValueError:
            return False
        return str(number) == key and -(2**63) <= number < 2**63

    return not any(integer_key(key) for key in value)


def _protected_command_parameter_matches(parameter: dict[str, Any], value: Any) -> bool:
    if value is None:
        return parameter["allows_null"] is True
    types = (parameter["type"] or "mixed").split("|")
    return any(kind == "mixed" or (
        kind == "bool" and type(value) is bool
        or kind == "int" and type(value) is int
        or kind == "float" and type(value) in {int, float}
        or kind == "string" and isinstance(value, str)
        or kind == "array" and _command_array(value)
    ) for kind in types)


def _protected_command_arguments(
    values: Any, recorded: Any, local: dict[str, Any] | None,
) -> list[Any]:
    # Protected SDK command requests carry positional arguments. Match the
    # durable contract before running any code from the workflow definition.
    if not isinstance(values, list) or (recorded is not None and recorded != local):
        raise _ProtectedCommandArgumentsError("Protected argument contract mismatch")
    if recorded is None:
        return values
    normalized = []
    consumed = 0
    for parameter in recorded["parameters"]:
        if parameter["variadic"]:
            arguments = values[consumed:]
            consumed = len(values)
        elif consumed < len(values):
            arguments = values[consumed:consumed + 1]
            consumed += 1
        elif parameter["default_available"]:
            normalized.append(parameter["default"])
            continue
        else:
            raise _ProtectedCommandArgumentsError("Missing protected argument")
        if not all(_protected_command_parameter_matches(parameter, value) for value in arguments):
            raise _ProtectedCommandArgumentsError("Invalid protected argument type")
        normalized.extend(arguments)
    if consumed < len(values):
        raise _ProtectedCommandArgumentsError("Too many protected arguments")
    return normalized


def _open_positional_protected_command(
    envelope: Any, *, protection: BoundPayloadProtection | None, codec: str,
) -> Any:
    if protection is None:
        raise PayloadProtectionError("payload_protection_required")
    blob = envelope.get("blob") if isinstance(envelope, dict) else None
    if not isinstance(blob, str):
        raise PayloadProtectionError("payload_envelope_unsupported")
    check_protected_frame(blob)
    return serializer.decode_envelope(envelope, codec=codec, protection=protection)


def _guard_worker_workflow_fingerprints(worker_id: str, fingerprints: dict[str, str]) -> None:
    for workflow_type, fingerprint in fingerprints.items():
        key = (worker_id, workflow_type)
        previous = _WORKER_WORKFLOW_FINGERPRINTS.get(key)
        if previous is not None and previous != fingerprint:
            raise RuntimeError(
                "Workflow definition changed for worker "
                f"{worker_id!r} and workflow type {workflow_type!r}; "
                "restart the worker process before re-registering this workflow type."
            )
        _WORKER_WORKFLOW_FINGERPRINTS[key] = fingerprint


def _manifest_version(manifest: Any) -> str:
    if isinstance(manifest, dict):
        value = manifest.get("version")
        if isinstance(value, str | int):
            return str(value)
    return "missing"


def _parse_protocol_version(value: str) -> tuple[int, int] | None:
    """Parse "MAJOR.MINOR" into a tuple. Returns None for malformed inputs."""
    if not isinstance(value, str):
        return None
    parts = value.split(".")
    if len(parts) != 2:
        return None
    try:
        return int(parts[0]), int(parts[1])
    except ValueError:
        return None


def _server_protocol_compatible(server_version: str, sdk_version: str) -> bool:
    """A server's worker_protocol.version is compatible with this SDK when
    they share a major and the server's minor is at least the SDK's minor.

    Per workflow:v2's WorkerProtocolVersion contract, MINOR bumps are
    additive (new optional fields, new non-terminal command types) and
    therefore safe for older SDKs to talk to newer servers — they just
    will not exercise the new optional shapes. MAJOR bumps are breaking
    and must always be rejected.
    """
    server = _parse_protocol_version(server_version)
    sdk = _parse_protocol_version(sdk_version)
    if server is None or sdk is None:
        return server_version == sdk_version
    if server[0] != sdk[0]:
        return False
    return server[1] >= sdk[1]


def _validate_server_compatibility(info: dict[str, Any]) -> None:
    """Refuse a Server only if this worker can't talk to it.

    That depends on the worker protocol alone. The worker calls no control plane
    route, so it doesn't look at what the Server says about that one.
    """
    requested_protocol = _protocol_version_from_env(
        "DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", PROTOCOL_VERSION,
    )
    if requested_protocol not in (MINIMUM_WORKER_PROTOCOL_VERSION, PROTOCOL_VERSION):
        raise RuntimeError(
            "Server compatibility error: sdk-python supports worker protocol "
            f"{MINIMUM_WORKER_PROTOCOL_VERSION} or protocol {PROTOCOL_VERSION}; "
            f"requested {requested_protocol!r}."
        )

    worker_protocol = info.get("worker_protocol")
    if not isinstance(worker_protocol, dict):
        raise RuntimeError(
            "Server compatibility error: missing worker_protocol manifest; "
            f"sdk-python requires worker_protocol.version {requested_protocol}."
        )

    worker_protocol_version = _manifest_version(worker_protocol)
    if not _server_protocol_compatible(worker_protocol_version, requested_protocol):
        raise RuntimeError(
            "Server compatibility error: incompatible worker_protocol.version "
            f"{worker_protocol_version!r}; sdk-python requires major-equal and "
            f"minor>={requested_protocol!r}."
        )


def _server_supports_query_tasks(info: dict[str, Any]) -> bool:
    worker_protocol = info.get("worker_protocol")
    if not isinstance(worker_protocol, dict):
        return False
    capabilities = worker_protocol.get("server_capabilities")
    return isinstance(capabilities, dict) and capabilities.get("query_tasks") is True


def _server_supports_workflow_memo_updates(info: dict[str, Any]) -> bool:
    worker_protocol = info.get("worker_protocol")
    if not isinstance(worker_protocol, dict):
        return False
    capabilities = worker_protocol.get("server_capabilities")
    if not isinstance(capabilities, dict):
        return False
    memo = capabilities.get("workflow_memo_updates")
    supported_commands = capabilities.get("supported_workflow_task_commands")
    return (
        isinstance(memo, dict)
        and memo.get("supported") is True
        and isinstance(supported_commands, list)
        and "upsert_memo" in supported_commands
    )


def _server_supports_signal_external_workflow(info: dict[str, Any]) -> bool:
    """Whether the Server advertises the signal_external_workflow command (server#1134)."""
    worker_protocol = info.get("worker_protocol")
    if not isinstance(worker_protocol, dict):
        return False
    capabilities = worker_protocol.get("server_capabilities")
    if not isinstance(capabilities, dict) or capabilities.get("signal_external_workflow") is not True:
        return False
    supported_commands = capabilities.get("supported_workflow_task_commands")
    return supported_commands is None or (
        isinstance(supported_commands, list) and "signal_external_workflow" in supported_commands
    )


def _server_supports_child_workflow_explicit_id(info: dict[str, Any]) -> bool:
    """Whether the Server takes a child's explicit ``workflow_id`` (sdk-python#600).

    Native advertises ``child_workflow_explicit_id`` in the worker
    ``server_capabilities``.
    """
    worker_protocol = info.get("worker_protocol")
    if not isinstance(worker_protocol, dict):
        return False
    capabilities = worker_protocol.get("server_capabilities")
    if not isinstance(capabilities, dict):
        return False
    advertised = capabilities.get("child_workflow_explicit_id")
    return advertised is True or (isinstance(advertised, dict) and advertised.get("supported") is True)


def _server_supports_service_operations(info: dict[str, Any]) -> bool:
    """Whether the Server runs authored Nexus calls (sdk-python#517).

    Like the PHP SDK, read only the worker-protocol command list. Cluster-info
    ``capabilities.nexus`` covers more than the workflow command.
    """
    worker_protocol = info.get("worker_protocol")
    if not isinstance(worker_protocol, dict):
        return False
    capabilities = worker_protocol.get("server_capabilities")
    if not isinstance(capabilities, dict):
        return False
    supported_commands = capabilities.get("supported_workflow_task_commands")
    return isinstance(supported_commands, list) and "start_service_operation" in supported_commands


def _server_supports_update_validation_tasks(info: dict[str, Any]) -> bool:
    worker_protocol = info.get("worker_protocol")
    if not isinstance(worker_protocol, dict):
        return False
    capabilities = worker_protocol.get("server_capabilities")
    if not isinstance(capabilities, dict) or capabilities.get("update_validation_tasks") is not True:
        return False
    semantics = capabilities.get("synchronous_update_validation")
    task_poll = semantics.get("task_poll") if isinstance(semantics, dict) else None
    task_kinds = task_poll.get("task_kinds") if isinstance(task_poll, dict) else None
    return (
        isinstance(semantics, dict)
        and semantics.get("supported") is True
        and semantics.get("acceptance_boundary") == "validator_approved"
        and semantics.get("worker_capability") == UPDATE_VALIDATION_TASKS_CAPABILITY
        and semantics.get("workflow_contract_field") == "update_validators"
        and isinstance(task_poll, dict)
        and task_poll.get("strategy") == "multiplexed"
        and task_poll.get("endpoint") == _MULTIPLEXED_WORKFLOW_POLL_ENDPOINT
        and task_poll.get("request_field") == "task_kinds"
        and task_poll.get("response_discriminator") == "task.task_kind"
        and isinstance(task_kinds, list)
        and all(task_kind in task_kinds for task_kind in _WORKFLOW_WORK_TASK_KINDS)
    )


RECORD_PARALLEL_FAILURE_ORDER_ENV = "DURABLE_WORKFLOW_RECORD_PARALLEL_FAILURE_ORDER"


def _activity_spawn_timeout_from_environment() -> float:
    """The cooperative callback readiness wait from the environment, refused when malformed."""
    raw = os.environ.get(ACTIVITY_SPAWN_TIMEOUT_ENV, "").strip()
    if not raw:
        return DEFAULT_SPAWN_READINESS_TIMEOUT
    try:
        value = float(raw)
    except ValueError:
        raise ValueError(f"{ACTIVITY_SPAWN_TIMEOUT_ENV} must be a positive, finite number of seconds") from None
    return validate_spawn_readiness_timeout(value, ACTIVITY_SPAWN_TIMEOUT_ENV)


def _record_parallel_failure_order(value: bool | None) -> bool:
    """The worker's failure-order recording setting, refused when malformed."""
    if value is None:
        raw = os.environ.get(RECORD_PARALLEL_FAILURE_ORDER_ENV, "true")
        setting = raw.strip().lower()
        if setting in ("", "false", "0"):
            return False
        if setting in ("true", "1"):
            return True
        raise ValueError(f"{RECORD_PARALLEL_FAILURE_ORDER_ENV} must be true or false")
    if type(value) is not bool:
        raise ValueError("record_parallel_failure_order must be a bool or None")
    return value


class _WorkflowProtocolOptions(TypedDict, total=False):
    worker_protocol_version: str


class Worker:
    """Polls workflow and activity tasks and dispatches them to Python callables."""

    # Replaces ``asyncio.sleep`` for retry backoffs after Server and transport
    # failures (polls, outcomes, workflow-task completions), so tests can
    # observe the waits without spending them.
    _retry_sleep: Callable[[float], Awaitable[None]] | None = None
    # Replaces ``asyncio.sleep`` while a re-delivered workflow task waits out
    # its run's task-fault backoff, so tests can observe the waits.
    _task_fault_backoff_sleep: Callable[[float], Awaitable[None]] | None = None

    def __init__(
        self,
        client: Client,
        *,
        task_queue: str,
        workflows: Iterable[type] = (),
        activities: Iterable[Callable[..., Any]] = (),
        capabilities: Iterable[str] = (),
        worker_id: str | None = None,
        build_id: str | None = None,
        poll_timeout: float = 35.0,
        max_concurrent_workflow_tasks: int = 10,
        max_concurrent_activity_tasks: int = 10,
        max_concurrent_worker_sessions: int = 10,
        sticky_cache_capacity: int = 0,
        sticky_cache_max_bytes: int = 16 * 1024 * 1024,
        sticky_cache_ttl_seconds: int = 300,
        shutdown_timeout: float = 30.0,
        heartbeat_interval: float = 60.0,
        metrics: MetricsRecorder | None = None,
        interceptors: Iterable[WorkerInterceptor] = (),
        external_storage: ExternalStorageDriver | None = None,
        external_storage_threshold_bytes: int | None = None,
        external_storage_cache: ExternalPayloadCache | None = None,
        require_query_task_authority: bool = False,
        record_parallel_failure_order: bool | None = None,
        parallel_group_policies: Iterable[_parallel_group_policy.ParallelFailurePolicy] = (),
        supported_patch_ids: Iterable[str] | None = None,
        refused_token_timeout: float = _refused_token.DEFAULT_REFUSED_TOKEN_TIMEOUT_SECONDS,
        changed_arguments: str = "off",
    ) -> None:
        """Create a worker.

        ``record_parallel_failure_order`` lets new runs record the parallel
        failure-order marker before their first all-group, so their groups
        raise the first recorded member failure (sdk-python#307). ``None``
        reads ``DURABLE_WORKFLOW_RECORD_PARALLEL_FAILURE_ORDER`` (``true`` or
        ``false``, default ``true``). Before using this default, upgrade every
        worker on the task queue to SDK 2.21.0 or later. Set ``False`` to keep
        recording off. Workers on 2.21.0 and later follow a marker that a run
        already recorded regardless of the setting.

        ``parallel_group_policies`` enables the listed version 1 policies when
        the server also advertises them. Workers with the same task queue and
        workflow types should enable the same policies before those types
        author explicit groups.

        Supply staged patch IDs through ``supported_patch_ids`` to register
        support for those decisions on servers that negotiate logical turns
        and staged patches at protocol 1.24.

        ``refused_token_timeout`` is how many seconds the running worker keeps
        trying while the Server refuses one kind of its requests with 401 or
        403. After that, :meth:`run` raises ``WorkerTokenRefused``. ``0`` stops
        at the first refusal.

        ``changed_arguments`` says what a replay does when the workflow gives
        a recorded activity other arguments than history has: ``"off"``
        doesn't compare them, ``"warn"`` logs a warning for the step and goes
        on, and ``"block"`` fails the workflow task, so the Server holds the
        run until it is repaired.
        """
        self.client = client
        self._changed_arguments = _argument_comparison.ChangedArgumentsSetting(changed_arguments)
        self._refused_token = _refused_token.RefusedToken(_refused_token.refused_token_timeout(refused_token_timeout))
        self._refused_token_error: WorkerTokenRefused | None = None
        self._refused_token_seen = asyncio.Event()
        self._register_again_lock = asyncio.Lock()
        self._registered_again_at: float | None = None
        self._register_again_waits = 0
        self._registration_refused = False
        self._said_started = False
        self._server_link = _ServerLink()
        self._supported_patch_ids = None if supported_patch_ids is None else validated_patch_ids(supported_patch_ids)
        self._staged_patch_ids = frozenset(self._supported_patch_ids or ())
        self._staged_turns_registered = False
        self._flag_reader_registered = False
        self._requested_parallel_group_policies = _parallel_group_policy.canonical_policies(parallel_group_policies)
        self._parallel_group_policies: tuple[_parallel_group_policy.ParallelFailurePolicy, ...] = ()
        self.record_parallel_failure_order = _record_parallel_failure_order(record_parallel_failure_order)
        self.require_query_task_authority = require_query_task_authority
        self._query_authority_supported = False
        self.task_queue = task_queue
        self.workflows: dict[str, type] = {}
        for definition in workflows:
            _validate_workflow_entrypoint(definition)
            _workflow_handler_registries(definition)
            name = _workflow_name(definition)
            if name in self.workflows:
                raise DuplicateRegistrationError("workflow", name, self.workflows[name], definition)
            self.workflows[name] = definition
            _clock_warning.check(definition)
        self.workflow_definition_fingerprints = {
            workflow_type: _workflow_definition_fingerprint(workflow_cls)
            for workflow_type, workflow_cls in self.workflows.items()
        }
        self.workflow_command_contracts = {
            workflow_type: _workflow_command_contract(workflow_cls)
            for workflow_type, workflow_cls in self.workflows.items()
        }
        self.activities: dict[str, Callable[..., Any]] = {}
        for activity_definition in activities:
            name = _activity_name(activity_definition)
            if name in self.activities:
                raise DuplicateRegistrationError("activity", name, self.activities[name], activity_definition)
            self.activities[name] = activity_definition
        self.capabilities = tuple(dict.fromkeys(capability.strip() for capability in capabilities))
        if _parallel_group_policy.CAPABILITY in self.capabilities:
            raise ValueError("set parallel_group_policies to enable explicit parallel group policies")
        self._sticky_cache = StickyWorkflowCache(
            sticky_cache_capacity, sticky_cache_max_bytes, sticky_cache_ttl_seconds,
        )
        # Registration turns this off if the Server doesn't support it.
        self._sticky_execution_active = self._sticky_cache.enabled
        self._warned_about_sticky_execution = False
        if "sticky_execution" in self.capabilities and not self._sticky_cache.enabled:
            raise ValueError("sticky_execution requires a positive sticky_cache_capacity")
        self._cooperative_cancellation_supported = False
        self._nexus_cooperative_cancellation_supported = False
        self._workflow_stream_directives_supported = False
        self._prepared_local_activities_supported = False
        self._prepared_local_activity_groups_supported = False
        self._allow_cancellation_scope_authoring = False
        self._allow_cancellation_scope_delivery = False
        self._cancellation_scope_capability: CancellationScopeCapability | None = None
        self._local_activity_cancellation_policies: tuple[str, ...] = ()
        if "prepared_local_activity_cancellation_policies" in self.capabilities and (
            "prepared_local_activities" not in self.capabilities
        ):
            raise ValueError("prepared local cancellation policies require prepared_local_activities capability")
        if "prepared_local_activity_groups" in self.capabilities and (
            "prepared_local_activities" not in self.capabilities
        ):
            raise ValueError("prepared local groups require prepared_local_activities capability")
        if "prepared_local_activities" in self.capabilities and "cooperative_cancellation" not in self.capabilities:
            raise ValueError("prepared local activities require cooperative_cancellation capability")
        if ("nexus_cooperative_cancellation" in self.capabilities
                and "cooperative_cancellation" not in self.capabilities):
            raise ValueError("Nexus cooperative cancellation requires cooperative_cancellation capability")
        if _timeout_cleanup.CAPABILITY in self.capabilities and "cooperative_cancellation" not in self.capabilities:
            raise ValueError("timeout cleanup requires cooperative_cancellation capability")
        if any(not capability for capability in self.capabilities):
            raise ValueError("worker capabilities must be non-empty strings")
        self.worker_id = worker_id or f"py-worker-{uuid.uuid4().hex[:8]}"
        if build_id is not None:
            if not isinstance(build_id, str) or build_id.strip() == "":
                raise ValueError("build_id must be a non-empty string when provided")
            self.build_id: str | None = build_id
        else:
            self.build_id = None
        _guard_worker_workflow_fingerprints(self.worker_id, self.workflow_definition_fingerprints)
        if max_concurrent_workflow_tasks < 1:
            raise ValueError("max_concurrent_workflow_tasks must be at least 1")
        if max_concurrent_activity_tasks < 1:
            raise ValueError("max_concurrent_activity_tasks must be at least 1")
        if max_concurrent_worker_sessions < 1:
            raise ValueError("max_concurrent_worker_sessions must be at least 1")
        if heartbeat_interval <= 0:
            raise ValueError("heartbeat_interval must be positive")

        # Client supplies HTTP grace separately from this requested poll window.
        self._poll_timeout = poll_timeout
        self.max_concurrent_workflow_tasks = max_concurrent_workflow_tasks
        self.max_concurrent_activity_tasks = max_concurrent_activity_tasks
        self.max_concurrent_worker_sessions = max_concurrent_worker_sessions
        self._worker_sessions: dict[str, WorkerSession] = {}
        self._stop = asyncio.Event()
        self._local_activity_shutdown = asyncio.Event()
        self._local_activity_executor: ThreadPoolExecutor | None = None
        self._remote_activity_executor: ThreadPoolExecutor | None = None
        self._remote_activity_threads: set[Future[Any]] = set()
        self._remote_activity_processes: set[SupervisedCallback] = set()
        # Attempts whose supervised callback has returned and stopped, until
        # their outcome is settled: whether the Server refused the outcome.
        self._returned_remote_callbacks: dict[str, bool] = {}
        self._prepared_local_activity_processes: set[SupervisedCallback] = set()
        self._abandoned_prepared_local_claims: set[str] = set()
        self._remote_activity_thread_slots = asyncio.Semaphore(max_concurrent_activity_tasks)
        self._wf_semaphore = asyncio.Semaphore(max_concurrent_workflow_tasks)
        self._act_semaphore = asyncio.Semaphore(max_concurrent_activity_tasks)
        self._shutdown_timeout = shutdown_timeout
        self._in_flight: set[asyncio.Task[Any]] = set()
        # What a stopping worker names: running activities, and finished ones
        # whose outcome the Server has not taken.
        self._running_activities: dict[str, str] = {}
        self._pending_reports: dict[str, tuple[float, str]] = {}
        self._undelivered_reports: list[str] = []
        self._task_fault_backoff = _WorkflowTaskFaultBackoff()
        self._poller_tasks: set[asyncio.Task[Any]] = set()
        self._activity_poller: asyncio.Task[Any] | None = None
        self._registered = False
        self._deregistration_fenced = False
        self._continue_as_new_target_build_supported = False
        self._sticky_history_suffix_supported = False
        self._failure_cause_bounds: CauseChainBounds | None = None
        self._registration_token: str | None = None
        self._registration_worker_id: str | None = None
        self._registration_namespace: object = None
        self._run_started = False
        self._registration_done = asyncio.Event()
        self._shutdown_task: asyncio.Task[None] | None = None
        self._query_tasks_supported = False
        self._workflow_memo_updates_supported = False
        self._signal_external_workflow_supported = False
        self._child_workflow_explicit_id_supported = False
        self._service_operations_supported = False
        self._ordered_condition_inputs_supported = False
        self._condition_deadlines_supported = False
        self._update_validation_tasks_supported = False
        self._query_thread_stop = threading.Event()
        self._query_thread: threading.Thread | None = None
        self._query_thread_loop: asyncio.AbstractEventLoop | None = None
        self._query_thread_task: asyncio.Task[None] | None = None
        self._status = _WorkerStatusTracker()
        self._status_tick_task: asyncio.Task[None] | None = None
        # In-flight slot accounting feeds the periodic heartbeat so operators
        # see free-slot counts without the worker having to re-derive them at
        # shutdown. A workflow reservation covers the multiplexed long poll,
        # any resulting lease, and execution through completion. Validator
        # work shares the same reservation counter and capacity.
        self._workflow_reserved = 0
        self._workflow_inflight = 0
        self._activity_inflight = 0
        self._heartbeat_interval = float(heartbeat_interval)
        self._process_started_at = time.time()
        self._process_started_at_iso = (
            datetime.fromtimestamp(self._process_started_at, timezone.utc)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
        )
        # CPU sampling baseline. The heartbeat reports an *instantaneous*
        # cpu_percent — CPU time burned in the interval since the previous
        # heartbeat, divided by that interval — rather than the lifetime
        # average. ``_last_cpu_sample_at`` is None until the first sample
        # has been taken; subsequent samples diff against it.
        self._last_cpu_sample_at: float | None = None
        self._last_cpu_total_seconds: float = 0.0
        configured_metrics = metrics if metrics is not None else getattr(client, "metrics", NOOP_METRICS)
        self.metrics: MetricsRecorder = configured_metrics if configured_metrics is not None else NOOP_METRICS
        self.interceptors = tuple(interceptors)
        self.external_storage = (
            external_storage
            if external_storage is not None
            else getattr(client, "external_storage", None)
        )
        if external_storage_threshold_bytes is not None and external_storage_threshold_bytes < 1:
            raise ValueError("external_storage_threshold_bytes must be at least 1 when provided")
        client_external_storage_threshold_bytes = getattr(client, "external_storage_threshold_bytes", None)
        self.external_storage_threshold_bytes = (
            external_storage_threshold_bytes
            if external_storage_threshold_bytes is not None
            else (
                client_external_storage_threshold_bytes
                if isinstance(client_external_storage_threshold_bytes, int)
                else None
            )
        )
        client_external_storage_cache = getattr(client, "external_storage_cache", None)
        self.external_storage_cache = (
            external_storage_cache
            if external_storage_cache is not None
            else (
                client_external_storage_cache
                if client_external_storage_cache is not None
                else ExternalPayloadCache()
            )
        )

    def _record_poll_metrics(self, task_kind: str, outcome: str, duration: float) -> None:
        tags = {"task_kind": task_kind, "task_queue": self.task_queue, "outcome": outcome}
        self.metrics.increment(WORKER_POLLS, tags=tags)
        self.metrics.record(WORKER_POLL_DURATION_SECONDS, duration, tags=tags)

    def _record_task_metrics(self, task_kind: str, outcome: str, duration: float) -> None:
        tags = {"task_kind": task_kind, "task_queue": self.task_queue, "outcome": outcome}
        self.metrics.increment(WORKER_TASKS, tags=tags)
        self.metrics.record(WORKER_TASK_DURATION_SECONDS, duration, tags=tags)

    def _record_task_schedule_to_start(self, task_kind: str, task: dict[str, Any]) -> None:
        # Use discovery cached by registration, as activity lease renewal does.
        info = getattr(self.client, "_cluster_info", None)
        protocol = info.get("worker_protocol") if isinstance(info, Mapping) else None
        capabilities = protocol.get("server_capabilities") if isinstance(protocol, Mapping) else None
        if not isinstance(capabilities, Mapping) or capabilities.get("claimed_task_ready_age") is not True:
            return
        if "ready_age_ms" not in task:
            return
        ready_age_ms = task["ready_age_ms"]
        if type(ready_age_ms) is not int or not 0 <= ready_age_ms <= 9007199254740991:
            log.warning("invalid claimed task ready_age_ms; schedule-to-start sample omitted")
            return
        self.metrics.record(
            WORKER_TASK_SCHEDULE_TO_START_SECONDS, ready_age_ms / 1000,
            tags={"task_kind": task_kind, "task_queue": self.task_queue},
        )

    def _payload_size_warning_config(self) -> serializer.PayloadSizeWarningConfig | None:
        config = getattr(self.client, "payload_size_warning_config", serializer.DEFAULT_PAYLOAD_SIZE_WARNING)
        if config is None or isinstance(config, serializer.PayloadSizeWarningConfig):
            return config
        return serializer.DEFAULT_PAYLOAD_SIZE_WARNING

    def _external_storage_completion_kwargs(self) -> dict[str, Any]:
        if self.external_storage is None or self.external_storage_threshold_bytes is None:
            return {}
        return {
            "external_storage": self.external_storage,
            "external_storage_threshold_bytes": self.external_storage_threshold_bytes,
        }

    def _workflow_payload_warning_context(
        self,
        task: dict[str, Any],
        *,
        kind: str,
        update_name: str | None = None,
    ) -> serializer.PayloadSizeWarningContext:
        namespace = getattr(self.client, "namespace", None)
        return serializer.PayloadSizeWarningContext(
            kind=kind,
            workflow_id=_string_or_none(task.get("workflow_id")),
            run_id=_string_or_none(task.get("run_id")),
            update_name=update_name,
            task_queue=self.task_queue,
            namespace=namespace if isinstance(namespace, str) else None,
        )

    def _update_name_for_id(self, history: list[dict[str, Any]], update_id: str | None) -> str | None:
        if not update_id:
            return None
        for event in reversed(history):
            if event.get("event_type") not in {"UpdateAccepted", "UpdateApplied"}:
                continue
            payload = event.get("payload")
            if not isinstance(payload, dict) or payload.get("update_id") != update_id:
                continue
            update_name = payload.get("update_name")
            return update_name if isinstance(update_name, str) and update_name else None
        return None

    async def _register(self) -> None:
        self._staged_turns_registered = False
        self._flag_reader_registered = False
        try:
            info = await self.client.get_cluster_info()
        except Exception as e:
            problem = connection_problem(e, getattr(self.client, "base_url", None))
            raise RuntimeError(
                problem or f"Server compatibility error: unable to read /api/cluster/info: {e}"
            ) from e

        _validate_server_compatibility(info)
        self._workflow_stream_directives_supported = _supports_workflow_stream_directives(info)
        protocol = info.get("worker_protocol")
        server_capabilities = protocol.get("server_capabilities") if isinstance(protocol, Mapping) else None
        offer_staged = self._supported_patch_ids is not None and supports_staged_turns(server_capabilities)
        # sdk-python#516: read recorded SDK behaviour flags wherever this worker
        # replays logical turns. Without turns it stays a non-reader, and the
        # Server keeps flagged runs away from it.
        offer_flag_reader = offer_staged and _behavior_flags.supports_reader(server_capabilities)
        self._parallel_group_policies = ()
        negotiated_policies: tuple[_parallel_group_policy.ParallelFailurePolicy, ...] = ()
        group_capability = _parallel_group_policy.CAPABILITY
        if (self._requested_parallel_group_policies and isinstance(server_capabilities, Mapping)
            and group_capability in server_capabilities):
            offered = _parallel_group_policy.read_descriptor(server_capabilities[group_capability])
            negotiated_policies = tuple(policy for policy in self._requested_parallel_group_policies
                                        if policy in offered)
        deregistration = (
            server_capabilities.get("worker_deregistration_fencing")
            if isinstance(server_capabilities, Mapping) else None
        )
        self._deregistration_fenced = (
            isinstance(deregistration, Mapping)
            and deregistration.get("supported") is True
            and deregistration.get("schema") == "durable-workflow.v2.worker-deregistration.v1"
        )
        sticky_support = (
            server_capabilities.get("sticky_execution") if isinstance(server_capabilities, Mapping) else None
        )
        self._sticky_execution_active = (
            self._sticky_cache.enabled
            and isinstance(sticky_support, Mapping) and sticky_support.get("supported") is True
        )
        if self._sticky_cache.enabled and not self._sticky_execution_active and not self._warned_about_sticky_execution:
            # A worker registers again after an outage. Once is enough.
            self._warned_about_sticky_execution = True
            log.warning(
                "This Server doesn't support sticky execution. The worker runs without its workflow cache."
            )
        # Server #1017: a sticky worker may take only the history after its cached sequence.
        suffix_support = (
            server_capabilities.get("sticky_history_suffix") if isinstance(server_capabilities, Mapping) else None
        )
        self._sticky_history_suffix_supported = (
            self._sticky_execution_active and isinstance(suffix_support, Mapping)
            and suffix_support.get("supported") is True and suffix_support.get("version") == 1
        )
        self._cooperative_cancellation_supported = (
            "cooperative_cancellation" in self.capabilities
            and isinstance(protocol, Mapping)
            and isinstance(server_capabilities, Mapping)
            and server_capabilities.get("cooperative_cancellation") is True
            and _supports_cooperative_cancellation_protocol(protocol.get("version"))
            and _supports_cooperative_cancellation_protocol(_protocol_version_from_env(
                "DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", PROTOCOL_VERSION,
            ))
        )
        if "cooperative_cancellation" in self.capabilities and not self._cooperative_cancellation_supported:
            raise RuntimeError("cooperative cancellation requires explicit compatible runtime and worker protocol 1.20")
        # sdk-python#545: Native's cancellation_scopes v1 enables scope
        # authoring and delivery on a cooperative registration. The private
        # candidate switches still turn the preview on for qualification.
        was_native = self._cancellation_scope_capability is not None
        candidate_authoring = self._allow_cancellation_scope_authoring and not was_native
        candidate_delivery = self._allow_cancellation_scope_delivery and not was_native
        self._cancellation_scope_capability = (
            read_cancellation_scope_capability(server_capabilities)
            if self._cooperative_cancellation_supported else None
        )
        native_scopes = self._cancellation_scope_capability is not None
        self._allow_cancellation_scope_authoring = candidate_authoring or native_scopes
        self._allow_cancellation_scope_delivery = candidate_delivery or native_scopes
        self._nexus_cooperative_cancellation_supported = (
            self._cooperative_cancellation_supported
            and isinstance(server_capabilities, Mapping)
            and server_capabilities.get("nexus_cooperative_cancellation") is True
            and isinstance(server_capabilities.get("nexus_cooperative_cancellation_binding_kinds"), list)
            and "workflow_run" in server_capabilities["nexus_cooperative_cancellation_binding_kinds"]
        )
        if "nexus_cooperative_cancellation" in self.capabilities and not self._nexus_cooperative_cancellation_supported:
            raise RuntimeError(
                "nexus_cooperative_cancellation_not_supported: Server must advertise its installed workflow_run bridge",
            )
        self._prepared_local_activities_supported = (
            "prepared_local_activities" in self.capabilities and self._cooperative_cancellation_supported
            and isinstance(server_capabilities, Mapping)
            and server_capabilities.get("prepared_local_activities") is True
        )
        if "prepared_local_activities" in self.capabilities and not self._prepared_local_activities_supported:
            raise RuntimeError(
                "prepared_local_activity_not_supported: Server must advertise its installed admission bridge",
            )
        self._prepared_local_activity_groups_supported = (
            "prepared_local_activity_groups" in self.capabilities and self._prepared_local_activities_supported
            and isinstance(server_capabilities, Mapping)
            and server_capabilities.get("prepared_local_activity_groups") is True
        )
        if "prepared_local_activity_groups" in self.capabilities and not self._prepared_local_activity_groups_supported:
            raise RuntimeError("prepared_local_group_not_supported: Server must advertise its installed atomic bridge")
        policies = (
            server_capabilities.get("prepared_local_activity_cancellation_policies")
            if isinstance(server_capabilities, Mapping) else None
        )
        self._local_activity_cancellation_policies = tuple(
            policy for policy in ("try_cancel", "wait_cancellation_completed")
            if isinstance(policies, list) and policy in policies
        ) if self._prepared_local_activities_supported else ()
        if "prepared_local_activity_cancellation_policies" in self.capabilities and (
            not self._local_activity_cancellation_policies
        ):
            raise RuntimeError(
                "prepared_local_activity_cancellation_policy_not_supported: "
                "Server must advertise installed prepared policies",
            )
        self._validate_cooperative_activity_handlers()
        self._query_tasks_supported = _server_supports_query_tasks(info)
        self._query_authority_supported = (
            isinstance(server_capabilities, Mapping) and server_capabilities.get("query_task_authority") is True
            and _supports_cooperative_cancellation_protocol(_protocol_version_from_env(
                "DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", PROTOCOL_VERSION))
        )
        if self.require_query_task_authority and not self._query_authority_supported:
            raise RuntimeError("query_task_authority_unavailable: require worker protocol 1.20 and "
                               "Server query_task_authority=true before registration")
        self._workflow_memo_updates_supported = _server_supports_workflow_memo_updates(info)
        self._signal_external_workflow_supported = _server_supports_signal_external_workflow(info)
        self._child_workflow_explicit_id_supported = _server_supports_child_workflow_explicit_id(info)
        self._service_operations_supported = _server_supports_service_operations(info)
        self._ordered_condition_inputs_supported = (
            isinstance(server_capabilities, Mapping) and _condition_input_order.marked(server_capabilities)
        )
        self._condition_deadlines_supported = (
            isinstance(server_capabilities, Mapping)
            and server_capabilities.get("condition_wait_occurrence_deadline") is True
        )
        has_update_validators = any(
            contract["update_validators"] for contract in self.workflow_command_contracts.values()
        )
        has_updates = any(contract["updates"] for contract in self.workflow_command_contracts.values())
        protection = getattr(self.client, "_payload_protection", None)
        can_write_protected = isinstance(protection, PayloadProtection) and protection._active_key_id is not None
        server_supports_update_validation_tasks = _server_supports_update_validation_tasks(info)
        protected_updates = (
            has_updates and can_write_protected and server_supports_update_validation_tasks
            and isinstance(server_capabilities, Mapping)
            and server_capabilities.get(_PROTECTED_UPDATE_TASKS_CAPABILITY) is True
        )
        protected_signals = (
            can_write_protected and server_supports_update_validation_tasks
            and isinstance(server_capabilities, Mapping)
            and server_capabilities.get(_PROTECTED_SIGNAL_VALIDATION_CAPABILITY) is True
            and any(contract["signal_contracts"] for contract in self.workflow_command_contracts.values())
        )
        self._update_validation_tasks_supported = (
            has_update_validators and server_supports_update_validation_tasks
            or protected_updates or protected_signals
        )
        if has_update_validators and not server_supports_update_validation_tasks:
            raise RuntimeError(
                "Server compatibility error: this worker declares update validators, but the "
                "server does not advertise synchronous pre-accept update validation with atomic "
                "multiplexed workflow/update-validation polling. Refusing registration so validated "
                "updates cannot be accepted without validator approval or exceed worker capacity."
            )
        log.debug(
            "server compatibility accepted: app_version=%s control_plane=%s worker_protocol=%s",
            info.get("version", "unknown"),
            _manifest_version(info.get("control_plane")),
            _manifest_version(info.get("worker_protocol")),
        )

        capabilities = list(_WORKFLOW_COMMAND_CAPABILITIES)
        if self._query_tasks_supported:
            capabilities.append(QUERY_TASKS_CAPABILITY)
            if can_write_protected:
                capabilities.append(_PROTECTED_QUERY_TASKS_CAPABILITY)
        if self._update_validation_tasks_supported:
            capabilities.append(UPDATE_VALIDATION_TASKS_CAPABILITY)
        if protected_updates:
            capabilities.append(_PROTECTED_UPDATE_TASKS_CAPABILITY)
        if protected_signals:
            capabilities.append(_PROTECTED_SIGNAL_VALIDATION_CAPABILITY)
        if has_updates:
            capabilities.append(WORKFLOW_UPDATES_CAPABILITY)
        capabilities.append(MESSAGE_STREAMS_CAPABILITY)
        if self._ordered_condition_inputs_supported:
            capabilities.append(_condition_input_order.CAPABILITY)
        # This worker authors, confirms and replays resolution clocks (server#1424).
        capabilities.append(_condition_resolution_clock.CAPABILITY)
        # This worker proves its lease requests with its registration token
        # when the server advertises support.
        capabilities.append(LEASE_REGISTRATION_TOKEN_CAPABILITY)
        if self.activities:
            # Provisional activity delivery (server activity-delivery-admission
            # contract): a reserved activity is admitted before it runs, and a
            # draining worker releases it instead. It is in force only when the
            # registration reply confirms it; other polls keep the old protocol.
            capabilities.append(ACTIVITY_DELIVERY_CAPABILITY)
        if self.workflows:
            # Workflow replay keeps exception.causes on retained activity
            # failures and exposes them as ActivityFailed.causes (server#1477).
            capabilities.append(CAUSE_READER_CAPABILITY)
        capabilities.extend(
            capability for capability in self.capabilities
            if capability not in {
                _PROTECTED_QUERY_TASKS_CAPABILITY, _PROTECTED_UPDATE_TASKS_CAPABILITY,
                _PROTECTED_SIGNAL_VALIDATION_CAPABILITY,
            }
        )
        if self._nexus_cooperative_cancellation_supported and "nexus_cooperative_cancellation" not in capabilities:
            capabilities.append("nexus_cooperative_cancellation")
        # Timeout cleanup is delivered through cooperative cancellation (server#1201).
        if self._cooperative_cancellation_supported and _timeout_cleanup.CAPABILITY not in capabilities:
            capabilities.append(_timeout_cleanup.CAPABILITY)
        if (
            self._local_activity_cancellation_policies
            and "prepared_local_activity_cancellation_policies" not in capabilities
        ):
            capabilities.append("prepared_local_activity_cancellation_policies")
        if PORTABLE_WORKER_AFFINITY_CAPABILITY_MANIFEST["worker_sessions"]["supported"]:
            capabilities.append("worker_sessions")
        affinity_manifest: dict[str, dict[str, Any]] = {
            name: dict(entry) for name, entry in PORTABLE_WORKER_AFFINITY_CAPABILITY_MANIFEST.items()
        }
        if self._sticky_cache.enabled and not self._sticky_execution_active:
            capabilities = [name for name in capabilities if not name.startswith("sticky_")]
        if self._sticky_execution_active:
            if "sticky_execution" not in capabilities:
                capabilities.append("sticky_execution")
            affinity_manifest["sticky_execution"] = {
                "supported": True,
                "minimum_protocol_version": "1.18",
                "implementation": "bounded_durable_history_cache",
            }
            if "sticky_history_suffix" not in capabilities:
                capabilities.append("sticky_history_suffix")
            affinity_manifest["sticky_history_suffix"] = {
                "supported": True, "minimum_protocol_version": "1.18", "version": 1,
            }

        if negotiated_policies:
            capabilities.append(group_capability)
            affinity_manifest[group_capability] = {
                "supported": True, "version": 1, "policies": list(negotiated_policies),
            }

        self._continue_as_new_target_build_supported = False
        registration: dict[str, Any] = dict(
            worker_id=self.worker_id,
            task_queue=self.task_queue,
            supported_workflow_types=list(self.workflows),
            workflow_definition_fingerprints=self.workflow_definition_fingerprints,
            workflow_command_contracts=self.workflow_command_contracts,
            supported_activity_types=list(self.activities),
            max_concurrent_workflow_tasks=self.max_concurrent_workflow_tasks,
            max_concurrent_activity_tasks=self.max_concurrent_activity_tasks,
            max_concurrent_worker_sessions=self.max_concurrent_worker_sessions,
            build_id=self.build_id,
            capabilities=capabilities,
            capability_manifest={
                **affinity_manifest,
                _continue_as_new.CAPABILITY: {
                    "supported": True, "minimum_protocol_version": _continue_as_new.WORKER_PROTOCOL,
                },
                **({"nexus_cooperative_cancellation": {
                    "supported": True, "minimum_protocol_version": "1.20",
                    "implementation": "owned_workflow_run_canonical_delivery",
                    "binding_kinds": ["workflow_run"],
                }} if self._nexus_cooperative_cancellation_supported else {}),
                **({_timeout_cleanup.CAPABILITY: _timeout_cleanup.manifest_entry()}
                   if self._cooperative_cancellation_supported else {}),
                **({"prepared_local_activities": {
                    "supported": True, "minimum_protocol_version": "1.20",
                    "implementation": "durable_sequential_admission",
                }} if self._prepared_local_activities_supported else {}),
                **({"prepared_local_activity_groups": {
                    "supported": True, "minimum_protocol_version": "1.20",
                    "implementation": "durable_atomic_all_admission",
                }} if self._prepared_local_activity_groups_supported else {}),
                **({"prepared_local_activity_cancellation_policies": {
                    "supported": True, "minimum_protocol_version": "1.20",
                    "implementation": "prepared_local_policy_admission_and_replay",
                }} if self._local_activity_cancellation_policies else {}),
            },
            task_slots=self._current_task_slots(),
            process_metrics=self._current_process_metrics(),
        )
        if offer_staged:
            ack = await self.client.register_worker(**{
                **registration,
                "supported_patch_ids": list(self._supported_patch_ids or ()),
                "capability_manifest": {
                    **registration["capability_manifest"],
                    **{
                        name: {"supported": True, "minimum_protocol_version": TURN_PROTOCOL}
                        for name in TURN_CAPABILITIES
                    },
                    **({_behavior_flags.CAPABILITY: {
                        "supported": True, "minimum_protocol_version": _behavior_flags.PROTOCOL,
                    }} if offer_flag_reader else {}),
                },
            })
            namespace = ack.get("namespace") if isinstance(ack, Mapping) else None
            if (
                not isinstance(ack, Mapping) or ack.get("registered") is not True
                or ack.get("worker_id") != self.worker_id or ack.get("task_queue") != self.task_queue
                or ack.get("runtime") != "python" or not isinstance(namespace, str)
                or namespace.lower() != self.client.namespace.lower()
            ):
                raise RuntimeError("Server returned an invalid acknowledgement for staged workflow registration")
            staged_confirmed = (
                ack.get("protocol_version") == TURN_PROTOCOL and supports_staged_turns(ack.get("server_capabilities"))
            )
            if not staged_confirmed:
                log.warning("Server declined staged workflow patches; registering with the baseline worker protocol")
                ack = await self.client.register_worker(**registration)
            elif offer_flag_reader and not _behavior_flags.supports_reader(ack.get("server_capabilities")):
                raise RuntimeError(
                    "sdk_behavior_flags_reader_registration_mismatch: Server did not acknowledge the "
                    "SDK behavior flag reader this worker offered"
                )
        else:
            ack = await self.client.register_worker(**registration)
            staged_confirmed = False
        if negotiated_policies:
            manifest = ack.get("capability_manifest") if isinstance(ack, Mapping) else None
            flags = ack.get("capabilities") if isinstance(ack, Mapping) else None
            if (not isinstance(ack, Mapping) or ack.get("registered") is not True
                or ack.get("worker_id") != self.worker_id or ack.get("task_queue") != self.task_queue
                or ack.get("namespace") != self.client.namespace or not isinstance(flags, list)
                or group_capability not in flags or not isinstance(manifest, Mapping)
                or _parallel_group_policy.read_descriptor(manifest.get(group_capability)) != negotiated_policies):
                raise RuntimeError("server did not acknowledge negotiated parallel group policies")
            self._parallel_group_policies = negotiated_policies
        self._continue_as_new_target_build_supported = _continue_as_new.registration_supports_target(
            ack, self.worker_id, getattr(self.client, "namespace", None), self.task_queue,
        )
        lease_token_supported = _server_supports_lease_registration_token(ack)
        # Producers send failure.causes only under the advertised v1 descriptor.
        ack_capabilities = ack.get("server_capabilities") if isinstance(ack, Mapping) else None
        self._failure_cause_bounds = cause_chain_bounds(
            ack_capabilities if isinstance(ack_capabilities, Mapping) else server_capabilities,
        )
        if self._deregistration_fenced or staged_confirmed or lease_token_supported:
            token = ack.get("registration_token") if isinstance(ack, dict) else None
            if (
                not isinstance(token, str) or len(token) != 32
                or any(character not in "0123456789abcdef" for character in token)
                or ack.get("worker_id") != self.worker_id or ack.get("registered") is not True
            ):
                raise RuntimeError(
                    "Server returned an invalid registration_token acknowledgement; "
                    "registration may remain active and unfenced cleanup is unsafe"
                )
            self._registration_token = token
        self._set_client_lease_token(self._registration_token if lease_token_supported else None)
        self._registration_worker_id = self.worker_id
        self._registration_namespace = getattr(self.client, "namespace", None)
        self._registered = True
        self._staged_turns_registered = staged_confirmed
        self._flag_reader_registered = staged_confirmed and offer_flag_reader
        # Adapt to the server-advertised cadence when present so a cluster
        # can pin the worker fleet's heartbeat beat without each worker
        # passing the cadence explicitly. Falls back to the constructor
        # value when the server has not advertised a cadence.
        if isinstance(ack, dict):
            advertised = ack.get("heartbeat_interval_seconds")
            if isinstance(advertised, int) and advertised > 0:
                self._heartbeat_interval = float(advertised)
        self._status.registered()
        log.info("worker %s registered on %s", self.worker_id, self.task_queue)

    def _set_client_lease_token(self, token: str | None) -> None:
        setter = getattr(self.client, "_set_lease_registration_token", None)
        if callable(setter):
            setter(self.worker_id, token)

    def _clear_client_lease_token(self, token: str | None) -> None:
        # A replacement registration of the same worker ID may share this
        # client; forget the token only while it is still this worker's.
        tokens = getattr(self.client, "_lease_registration_tokens", None)
        if isinstance(tokens, dict) and token is not None and tokens.get(self.worker_id) == token:
            self._set_client_lease_token(None)

    def _workflow_protocol_options(self) -> _WorkflowProtocolOptions:
        return {"worker_protocol_version": TURN_PROTOCOL} if self._staged_turns_registered else {}

    def _validation_protocol_options(self) -> dict[str, Any]:
        if self._staged_turns_registered and self._registration_token is not None:
            return {"registration_token": self._registration_token}
        return {}

    def _observation_turns(
        self, task: dict[str, Any], task_id: str, attempt: int,
    ) -> WorkflowTurnReplay | None:
        if "workflow_task_turns" not in task and "workflow_task_turn_inputs" not in task:
            return None
        if not self._staged_turns_registered:
            raise ValueError("Tracked workflow observations require a negotiated staged registration")
        history = task.get("history_events")
        if not isinstance(history, list):
            raise ValueError("Tracked workflow observations require the original event stream")
        snapshot = read_observation_history(task, task_id=task_id, attempt=attempt, events=history)
        return WorkflowTurnReplay(snapshot, None, self._supported_patch_ids or ())

    async def _release_workflow_patch(
        self, kind: Literal["workflow", "query", "update_validation"], task: dict[str, Any],
        task_id: str, attempt: int, error: UnsupportedStagedWorkflowPatch, *, client: Client | None = None,
    ) -> bool:
        if task.get("lease_owner") != self.worker_id or self._registration_token is None:
            log.warning("staged patch release for %s lacks this worker's claim fence", task_id)
            return False
        try:
            acknowledged = await (client or self.client)._release_unsupported_workflow_patch(
                kind=kind, task_id=task_id, lease_owner=self.worker_id, attempt=attempt,
                registration_token=self._registration_token, change_id=error.change_id,
                recorded_version=error.recorded_version, run_id=task.get("run_id"),
            )
        except Exception as transport_error:
            log.warning("staged patch release for %s failed: %s", task_id, _poll_error_summary(transport_error))
            return False
        if not acknowledged:
            log.warning("staged patch release for %s lacks a matching acknowledgement", task_id)
        return acknowledged

    async def _release_behavior_flag(
        self, task: dict[str, Any], task_id: str, attempt: int, error: UnsupportedSdkBehaviorFlag,
    ) -> bool:
        """Release a claim whose effective flag this SDK does not know (sdk-python#516).

        Nothing ran. The Server keeps the turn and its retry budget, and a
        worker that knows the flag resumes it. An unconfirmed release is left
        to the lease; it never becomes an ordinary task failure.
        """
        snapshot = task.get("_tracked_turn_history")
        if (
            not self._flag_reader_registered or task.get("lease_owner") != self.worker_id
            or self._registration_token is None or not isinstance(snapshot, TrackedWorkflowTaskHistory)
        ):
            log.warning("SDK behavior flag release for %s lacks this worker's reader claim fence", task_id)
            return False
        turn = snapshot.current_turn.turn_sequence
        log.info("releasing workflow task %s at logical turn %d: %s", task_id, turn, error)
        try:
            acknowledged = await self.client._release_unsupported_sdk_behavior_flag(
                task_id=task_id, lease_owner=self.worker_id, attempt=attempt,
                registration_token=self._registration_token, flag_id=error.flag_id, turn_sequence=turn,
                run_id=task.get("run_id"),
            )
        except Exception as transport_error:
            log.warning("SDK behavior flag release for %s failed: %s", task_id, _poll_error_summary(transport_error))
            return False
        if not acknowledged:
            log.warning("SDK behavior flag release for %s lacks a matching acknowledgement", task_id)
        return acknowledged

    @_protected_diagnostics_scope
    async def _run_workflow_task(self, task: dict[str, Any]) -> list[dict[str, Any]] | None:
        codec = task.get("payload_codec")
        try:
            _validate_payload_codec(codec)
        except ValueError as e:
            task_id: str = task["task_id"]
            attempt: int = task.get("workflow_task_attempt", 1)
            log.exception("task %s start input decode failed (codec=%r)", task_id, codec)
            try:
                await self._fail_workflow_task(
                    task_id=task_id,
                    lease_owner=self.worker_id,
                    workflow_task_attempt=attempt,
                    message=(
                        f"cannot decode workflow start input with codec {codec!r}: {e}. "
                        "Verify the start input bytes match the declared codec and writer schema."
                    ),
                    failure_type=type(e).__name__,
                    stack_trace=traceback.format_exc(),
                )
            except Exception as failure_error:
                log.warning("failed to report start input decode failure: %s", failure_error)
            return None

        context = WorkflowTaskInterceptorContext(
            worker_id=self.worker_id,
            task_queue=self.task_queue,
            task=task,
            namespace=getattr(self.client, "namespace", None),
            defer_observability=getattr(self.client, "_observability_capability", False) is True,
        )

        async def call_core(ctx: WorkflowTaskInterceptorContext) -> list[dict[str, Any]] | None:
            return await self._run_workflow_task_core(ctx.task)

        handler = call_core
        for interceptor in reversed(self.interceptors):
            next_handler = handler

            async def call_interceptor(
                ctx: WorkflowTaskInterceptorContext,
                *,
                interceptor: WorkerInterceptor = interceptor,
                next_handler: Callable[
                    [WorkflowTaskInterceptorContext],
                    Awaitable[list[dict[str, Any]] | None],
                ] = next_handler,
            ) -> list[dict[str, Any]] | None:
                return await interceptor.execute_workflow_task(ctx, next_handler)

            handler = call_interceptor

        return await handler(context)

    async def _renew_workflow_payload_lease(self, task: dict[str, Any]) -> None:
        if self._stop.is_set() or self._local_activity_shutdown.is_set():
            raise LocalActivityExecutionAborted("worker shutdown stopped its workflow payload transfer")
        response = await self.client.heartbeat_workflow_task(
            task_id=task["task_id"], lease_owner=self.worker_id,
            workflow_task_attempt=task["workflow_task_attempt"],
        )
        if self._stop.is_set() or self._local_activity_shutdown.is_set():
            raise LocalActivityExecutionAborted("worker shutdown stopped its workflow payload transfer")
        if not isinstance(response, Mapping) or any((
            response.get("task_id") != task["task_id"],
            response.get("lease_owner") != self.worker_id,
            response.get("workflow_task_attempt") != task["workflow_task_attempt"],
            response.get("renewed") is not True,
        )):
            raise LocalActivityExecutionAborted("workflow payload lease was not fenced and acknowledged")
        observation = response.get("cancellation_request")
        if observation is not None:
            # Preserve the observation for the normal canonical delivery path.
            # Hydrating a payload does not deliver or acknowledge cancellation.
            self._observe_workflow_cancellation(task, observation)

    async def _renew_local_workflow_lease(self, task: dict[str, Any]) -> None:
        if self._cooperative_cancellation_supported and self._local_activity_shutdown.is_set():
            raise LocalActivityExecutionAborted("worker shutdown abandoned its local workflow claim")
        task_id = str(task["task_id"])
        attempt = int(task.get("workflow_task_attempt", 1))
        try:
            response = await self.client.heartbeat_workflow_task(
                task_id=task_id,
                lease_owner=self.worker_id,
                workflow_task_attempt=attempt,
            )
        except Exception as exc:
            raise LocalActivityExecutionAborted("workflow task lease renewal failed") from exc
        if self._cooperative_cancellation_supported and self._local_activity_shutdown.is_set():
            raise LocalActivityExecutionAborted("worker shutdown abandoned its local workflow claim")
        if not isinstance(response, Mapping) or any((
            response.get("task_id") != task_id,
            response.get("lease_owner") != self.worker_id,
            response.get("workflow_task_attempt") != attempt,
            response.get("renewed") is not True,
        )):
            raise LocalActivityExecutionAborted("workflow task lease renewal was not fenced and acknowledged")
        observation = response.get("cancellation_request")
        if observation is not None:
            self._observe_workflow_cancellation(task, observation)
            # A replay that knew of the request runs a local activity only where the cancellation
            # doesn't reach: in a shield, or in a cleanup after a scope took it.
            if task.get("_replayed_cancellation_request_id") != task["cancellation_request"]["request_id"]:
                raise _CooperativeCancellationObserved("cooperative request observed on the actual task heartbeat")

    def _observe_workflow_cancellation(self, task: dict[str, Any], observation: Any) -> CancellationRequest:
        if not self._cooperative_cancellation_supported or not isinstance(observation, Mapping):
            raise LocalActivityExecutionAborted("workflow cancellation observation is not negotiated")
        try:
            current = CancellationRequest.from_observation(observation)
            previous = task.get("cancellation_request")
            if previous is not None and not isinstance(previous, Mapping):
                raise ValueError("previous observation is not an object")
            original = CancellationRequest.from_observation(previous) if previous is not None else None
        except Exception as error:
            raise LocalActivityExecutionAborted("workflow cancellation observation is malformed") from error
        if original is not None and (original.request_id, original.requested_at, original.cleanup_deadline_at) != (
            current.request_id, current.requested_at, current.cleanup_deadline_at,
        ):
            raise LocalActivityExecutionAborted("workflow cancellation observation changed its original identity")
        task["cancellation_request"] = dict(observation)
        return current

    async def _load_workflow_claim_history(
        self, task: dict[str, Any], *, first_page_token: str | None = None,
    ) -> list[dict[str, Any]]:
        if "workflow_task_turn" in task:
            if not self._staged_turns_registered:
                raise LocalActivityExecutionAborted("Tracked workflow claims require a negotiated registration")
            prefix: list[dict[str, Any]] = []
            key = self._sticky_cache_key(task)
            after = task.get("history_after_sequence", 0)
            if first_page_token is None and type(after) is int and after > 0:
                cached = self._sticky_cache.lookup(key) if key is not None else None
                if cached is None or len(cached[0]) != after:
                    first_page_token = self._tracked_refresh_token(task)
                    self._sticky_cache.record_replay(hit=False, forced=True)
                else:
                    prefix = cached[0]
            try:
                snapshot = await self.client.tracked_workflow_task_history(
                    task, cached_prefix=prefix, refresh_page_token=first_page_token,
                )
                if prefix:
                    # Server #1878: bring the cached receipts up to this snapshot.
                    events = _late_signal_sequence.refresh_retained(
                        snapshot.events, retained=len(prefix), appended=len(prefix),
                        inputs={application.history_sequence for application in snapshot.applications},
                    )
                    self._sticky_cache.record_replay(hit=events is not None, forced=events is None)
                    if events is not None:
                        snapshot = dataclasses.replace(snapshot, events=tuple(events))
                    else:
                        if key is not None:
                            self._sticky_cache.discard(key)
                        snapshot = await self.client.tracked_workflow_task_history(
                            task, refresh_page_token=self._tracked_refresh_token(task),
                        )
            except ActivityFailureCauseReaderRequired as error:
                raise _cause_reader_required(task) from error
            task["_tracked_turn_history"] = snapshot
            return list(snapshot.events)
        if first_page_token is not None:
            return await self._fetch_workflow_claim_history_pages(task, [], first_page_token)
        after = task.get("history_after_sequence")
        if type(after) is int and after > 0:
            return await self._load_suffix_history(task, after)
        inline = list(task.get("history_events", []))
        key = self._sticky_cache_key(task)
        mode = task.get("sticky_replay_mode")
        cached = self._sticky_cache.lookup(key) if key is not None and mode == "sticky_hit_expected" else None
        if cached is not None and key is not None:
            prefix, resume_token, resume_offset = cached
            overlap = min(len(inline), len(prefix))
            # Published Server responses also express the boundary as an event count.
            # Retained histories are contiguous from sequence 1, so the two agree.
            raw_last_sequence = task.get("last_history_sequence", task.get("total_history_events"))
            last_sequence = raw_last_sequence if isinstance(raw_last_sequence, int) else -1
            anchored = (
                complete_history(inline) and _late_signal_sequence.same_events(prefix[:overlap], inline[:overlap])
                and type(raw_last_sequence) is int and last_sequence >= len(prefix)
            )
            if anchored:
                if resume_token is not None and resume_offset >= len(inline) and len(inline) < len(prefix):
                    try:
                        tail = await self._fetch_workflow_claim_history_pages(task, [], resume_token)
                    except (InvalidArgument, LocalActivityExecutionAborted):
                        tail = []
                    except ServerError as error:
                        if error.status != 400 or error.reason() != "invalid_page_token":
                            raise
                        tail = []
                    refreshed = (
                        # The tail starts at the resume offset: bring the cached
                        # receipts before it up to date (Server #1878).
                        _late_signal_sequence.refresh_retained(
                            prefix[:resume_offset] + tail, retained=resume_offset, appended=len(prefix),
                        )
                        if _late_signal_sequence.same_events(prefix[resume_offset:], tail[:len(prefix) - resume_offset])
                        else None
                    )
                    if refreshed is not None:
                        history = refreshed
                        if complete_history(history) and len(history) >= last_sequence:
                            # Paging measured the offset within the tail; retain its absolute boundary.
                            task["_sticky_resume_offset"] += resume_offset
                            self._sticky_cache.record_replay(hit=True)
                            return history
                else:
                    history = await self._fetch_workflow_claim_history_pages(
                        task, inline, task.get("next_history_page_token"),
                    )
                    if (
                        complete_history(history) and _late_signal_sequence.same_events(prefix, history[:len(prefix)])
                        and len(history) >= last_sequence
                    ):
                        self._sticky_cache.record_replay(hit=True)
                        return history
            # A cached prefix must never replace an inconsistent authoritative page.
            self._sticky_cache.discard(key)
        if key is not None:
            self._sticky_cache.record_replay(
                hit=False, forced=mode in {"sticky_hit_expected", "forced_cold_replay"},
            )
        if mode in {"sticky_hit_expected", "forced_cold_replay"} and not complete_history(inline):
            history = await self._fetch_workflow_claim_history_pages(task, [], "MA==")
            if not complete_history(history):
                raise LocalActivityExecutionAborted("cold replay lacks a complete canonical history prefix")
            return history
        return await self._fetch_workflow_claim_history_pages(task, inline, task.get("next_history_page_token"))

    @staticmethod
    def _tracked_refresh_token(task: dict[str, Any]) -> str:
        refresh = task.get("history_refresh_page_token")
        # Native accepts the start cursor for a fresh, full snapshot of the
        # same leased turn at protocol 1.24.
        return refresh if isinstance(refresh, str) and refresh else "MA=="

    async def _load_suffix_history(self, task: dict[str, Any], after: int) -> list[dict[str, Any]]:
        """Replay a sticky_history_suffix v1 answer (server#1017) or refetch full history.

        A suffix is used only on a sticky hit whose cached history ends at exactly
        ``after`` and whose events run gap-free from ``after + 1`` to
        ``history_last_sequence``. It is never treated as a complete history.
        """
        key = self._sticky_cache_key(task)
        suffix = list(task.get("history_events", []))
        token = task.get("next_history_page_token")
        if token is not None:
            suffix = await self._fetch_workflow_claim_history_pages(task, suffix, token)
        last = task.get("history_last_sequence")
        cached = (
            self._sticky_cache.lookup(key)
            if key is not None and self._sticky_history_suffix_supported
            and task.get("sticky_replay_mode") == "sticky_hit_expected" else None
        )
        if cached is not None:
            prefix = cached[0]
            if prefix and prefix[-1].get("sequence") == after and _suffix_continues(suffix, after, last):
                # The suffix starts after the cache: bring the cached receipts
                # up to date with it (Server #1878).
                refreshed = _late_signal_sequence.refresh_retained(
                    prefix + suffix, retained=len(prefix), appended=len(prefix),
                )
                if refreshed is not None and complete_history(refreshed):
                    history = refreshed
                    task["_sticky_resume_token"] = None
                    task["_sticky_resume_offset"] = 0
                    self._sticky_cache.record_replay(hit=True)
                    return history
        if key is not None:
            self._sticky_cache.discard(key)
            self._sticky_cache.record_replay(hit=False, forced=True)
        history = await self._fetch_workflow_claim_history_pages(task, [], "MA==")
        if not complete_history(history):
            raise LocalActivityExecutionAborted("cold replay lacks a complete canonical history prefix")
        return history

    async def _fetch_workflow_claim_history_pages(
        self, task: dict[str, Any], history: list[dict[str, Any]], token: Any,
    ) -> list[dict[str, Any]]:
        task["_sticky_resume_token"] = None
        task["_sticky_resume_offset"] = 0
        seen: set[str] = set()
        while token is not None:
            if not isinstance(token, str) or not token or token in seen:
                raise LocalActivityExecutionAborted("workflow history paging did not advance its opaque token")
            seen.add(token)
            try:
                page = await self.client.workflow_task_history(
                    task_id=task["task_id"], next_history_page_token=token,
                    lease_owner=self.worker_id, workflow_task_attempt=task.get("workflow_task_attempt", 1),
                )
            except ActivityFailureCauseReaderRequired as error:
                raise _cause_reader_required(task) from error
            if not isinstance(page, Mapping) or not isinstance(page.get("history_events"), list):
                raise LocalActivityExecutionAborted("workflow history page was not acknowledged")
            if any(not isinstance(event, dict) for event in page["history_events"]):
                raise LocalActivityExecutionAborted("workflow history page contains a malformed event")
            task["_sticky_resume_token"] = token
            task["_sticky_resume_offset"] = len(history)
            history.extend(page["history_events"])
            token = page.get("next_history_page_token")
        return history

    def _sticky_cache_key(self, task: dict[str, Any]) -> CacheKey | None:
        if not self._sticky_execution_active:
            return None
        workflow_id, run_id = task.get("workflow_id"), task.get("run_id")
        if not isinstance(workflow_id, str) or not workflow_id or not isinstance(run_id, str) or not run_id:
            return None
        return workflow_id, run_id, self.build_id.strip() if self.build_id is not None else DEFAULT_SDK_VERSION

    def _sticky_cache_claim(
        self, task: dict[str, Any], history: list[dict[str, Any]], commands: list[dict[str, Any]],
    ) -> dict[str, Any] | None:
        key = self._sticky_cache_key(task)
        if key is None:
            return None
        if any(command.get("type") in {"complete_workflow", "fail_workflow", "continue_as_new"}
               for command in commands):
            self._sticky_cache.discard(key)
            return None
        if not self._sticky_cache.remember(
            key, history, resume_token=task.get("_sticky_resume_token"),
            resume_offset=task.get("_sticky_resume_offset", 0),
        ):
            return None
        claim: dict[str, Any] = {
            "worker_id": self.worker_id, "workflow_id": key[0], "run_id": key[1], "build_id": key[2],
            "ttl_seconds": self._sticky_cache.ttl_seconds,
            "metrics": {name: self._sticky_cache.metrics()[name]
                        for name in ("hit", "miss", "eviction", "forced_cold_replay")},
        }
        if self._sticky_history_suffix_supported:
            # sticky_history_suffix v1: the Server sends the next suffix after exactly this sequence.
            claim["history_last_sequence"] = history[-1]["sequence"]
        return claim

    def sticky_cache_metrics(self) -> dict[str, int]:
        """Return replay counters, retained entries and encoded history bytes."""
        return self._sticky_cache.metrics()

    async def _refresh_cancellation_history(
        self, task: dict[str, Any], observed: CancellationRequest,
    ) -> list[dict[str, Any]]:
        try:
            return await self._load_workflow_claim_history(task, first_page_token=observed.history_refresh_page_token)
        except Exception as error:
            raise LocalActivityExecutionAborted(
                "canonical cancellation history could not be loaded on this claim",
            ) from error

    async def _replay_workflow_claim(
        self, cls: type, task: dict[str, Any], history: list[dict[str, Any]], start_input: list[Any],
        *, payload_codec: str | None, execute_local: Callable[[RecordLocalActivity], Any],
        payload_protection: NamespacePayloadProtection | None = None,
    ) -> tuple[ReplayOutcome, list[dict[str, Any]]]:
        pending_condition_input: tuple[int | None] | None = None
        if _condition_input_order.PENDING_INPUT in task:
            raw_sequence = task[_condition_input_order.PENDING_INPUT]
            sequence = _condition_input_order.positive_sequence(raw_sequence)
            if raw_sequence is not None and sequence is None:
                raise LocalActivityExecutionAborted("invalid ordered condition input snapshot")
            pending_condition_input = (sequence,)
        observation = task.get("cancellation_request")
        if observation is not None:
            observed = self._observe_workflow_cancellation(task, observation)
            history = await self._refresh_cancellation_history(task, observed)
        delivery_attempts = 0
        scope_claims: dict[str, tuple[CancellationScopeBudget, CancellationScopeDeliveryReceipt | None, bool]] = {}
        for _ in range(1000):
            snapshot = task.get("_tracked_turn_history")
            tracked_turns = (
                WorkflowTurnReplay(snapshot, task, self._supported_patch_ids or ())
                if isinstance(snapshot, TrackedWorkflowTaskHistory) else None
            )
            state = read_cancellation_history(
                history, run_id=task.get("run_id", ""), observation=task.get("cancellation_request"),
            )
            if state.request is not None and not self._cooperative_cancellation_supported:
                raise LocalActivityExecutionAborted("canonical cancellation requires a negotiated capable worker")
            if state.delivery is not None:
                task["_delivered_cancellation_request_id"] = state.delivery.request_id
            if state.request is not None:
                task["_replayed_cancellation_request_id"] = state.request.request_id
            inline_local = task.get(_condition_resolution_clock.INLINE_LOCAL_ACTIVITIES) is True
            try:
                outcome = await asyncio.to_thread(
                    replay, cls, history, start_input, workflow_id=task.get("workflow_id"),
                    run_id=task.get("run_id", ""),
                    workflow_command_id=(
                        _string_or_none(task.get("workflow_command_id")) or _string_or_none(task.get("task_id"))
                    ),
                    payload_codec=payload_codec, external_storage=self.external_storage,
                    external_storage_cache=self.external_storage_cache,
                    payload_protection=payload_protection,
                    cancel_requested=bool(task.get("cancel_requested", False)) and state.request is None,
                    cancellation_request=task.get("cancellation_request"), local_activity_executor=execute_local,
                    prepare_local_activities=self._prepared_local_activities_supported and not inline_local,
                    prepare_local_activity_groups=(
                        self._prepared_local_activity_groups_supported and not inline_local
                    ),
                    local_activity_cancellation_policies=self._local_activity_cancellation_policies,
                    parallel_group_policies=self._parallel_group_policies,
                    allow_cancellation_scope_authoring=self._allow_cancellation_scope_authoring,
                    allow_cancellation_scope_delivery=self._allow_cancellation_scope_delivery,
                    cancellation_scope_capability=self._cancellation_scope_capability,
                    record_parallel_failure_order=self.record_parallel_failure_order,
                    allow_continue_as_new_target_build=self._continue_as_new_target_build_supported,
                    allow_ordered_condition_inputs=self._ordered_condition_inputs_supported,
                    allow_condition_deadlines=self._condition_deadlines_supported,
                    author_ordered_condition_inputs=task.get(_condition_input_order.AUTHORING) is True,
                    pending_condition_input=pending_condition_input,
                    replay_clock_entry=task.get("replay_clock"),
                    condition_resolution_task=task,
                    tracked_turns=tracked_turns,
                    staged_patch_ids=self._staged_patch_ids,
                    service_operations_supported=self._service_operations_supported,
                    history_budget_task=task,
                    argument_check=self._argument_check(task, payload_protection),
                )
                if outcome.condition_wait_resolution_clock_wait_id is not None:
                    # Later passes on this claim keep the decision after it commits work.
                    confirmed = outcome.condition_wait_resolution_clock_wait_id
                    task[_condition_resolution_clock.CONFIRMED_ON_CLAIM] = confirmed
                scope_boundary = (
                    outcome.cancellation_scope_delivery.boundary if outcome.cancellation_scope_delivery is not None
                    else outcome.cancellation_scope_opening
                )
                if outcome.commands and scope_boundary is not None:
                    committed_prefix = await self._checkpoint_scope_prefix(
                        task, outcome, scope_boundary.sequence, payload_codec, payload_protection,
                    )
                    if committed_prefix is None:
                        return outcome, history
                    history = committed_prefix
                    continue
                if outcome.cancellation_scope_delivery is not None:
                    if not self._cooperative_cancellation_supported:
                        raise LocalActivityExecutionAborted("scope delivery requires a negotiated original 1.20 claim")
                    scope_intent = outcome.cancellation_scope_delivery
                    key = scope_intent.context.scope_id
                    if key not in scope_claims:
                        budget = CancellationScopeBudget.start()
                        budget.restrict(scope_intent.context.deadline)
                        scope_claims[key] = (budget, None, False)
                    budget, prepared, delivered = scope_claims[key]
                    budget.remaining()
                    if delivered:
                        raise LocalActivityExecutionAborted(
                            "scope replay did not consume its original committed delivery",
                        )
                    if prepared is not None:
                        if scope_intent.preparation is None:
                            raise LocalActivityExecutionAborted(
                                "scope delivery requires replay of its proved preparation",
                            )
                        replayed_receipt = CancellationScopeDeliveryReceipt(
                            scope_intent.preparation, None, tuple(history),
                        )
                        replayed_receipt.assert_original_preparation(prepared)
                    try:
                        receipt = await _claim_request(self.client.cancellation_scope_boundary_on_claim(
                            task_id=task["task_id"], run_id=task["run_id"], workflow_id=task["workflow_id"],
                            lease_owner=self.worker_id, workflow_task_attempt=task.get("workflow_task_attempt", 1),
                            scope_id=key, boundary=scope_intent.boundary,
                            phase="prepare" if prepared is None else "deliver", preparation=prepared,
                            budget=budget, enforce_authority_deadline=True,
                        ))
                    except ServerError as error:
                        if prepared is None or error.status != 409 or error.reason() not in _SCOPE_DELIVERY_WAITS:
                            raise
                        # A waited child (or an earlier descendant delivery)
                        # holds the barrier. Its receipts are recorded; the
                        # child's close wakes this run, and that task
                        # delivers again (server#1800).
                        log.info("workflow task %s waits for scope %s delivery: %s", task["task_id"], key,
                                 error.reason())
                        return ReplayOutcome([]), history
                    if receipt.preparation.context != scope_intent.context:
                        raise LocalActivityExecutionAborted("scope receipt changes its selected original request")
                    budget.restrict(receipt.preparation.authority_deadline)
                    history = list(receipt.history)
                    scope_claims[key] = (budget, receipt, prepared is not None)
                    continue
                if outcome.cancellation_scope_opening is not None:
                    if not self._cooperative_cancellation_supported:
                        raise LocalActivityExecutionAborted(
                            "candidate scope opening requires an original protocol 1.20 claim",
                        )
                    opening = outcome.cancellation_scope_opening
                    try:
                        opening_receipt = await _claim_request(self.client.open_cancellation_scope_on_claim(
                            task_id=task["task_id"], run_id=task["run_id"], lease_owner=self.worker_id,
                            workflow_task_attempt=task.get("workflow_task_attempt", 1), sequence=opening.sequence,
                            parent_scope_id=opening.parent_scope_id, shield_parent=opening.shield_parent,
                        ))
                    except Exception as error:
                        if (not _requires_completion(error)
                                or outcome.condition_wait_resolution_clock_wait_id is None):
                            raise
                        # Complete the confirmation alone; its follow-up task
                        # opens the scope on a claim with no open marked wait.
                        log.info("workflow task %s confirms its condition wait before opening a scope",
                                 task["task_id"])
                        return ReplayOutcome(
                            [], condition_wait_resolution_clock_wait_id=(
                                outcome.condition_wait_resolution_clock_wait_id
                            ),
                        ), history
                    history = list(opening_receipt.history)
                    continue
                if outcome.prepared_local_activity_group is not None or outcome.prepared_local_activity is not None:
                    try:
                        if outcome.prepared_local_activity_group is not None:
                            history = await self._execute_prepared_local_activity_group(task, history, outcome)
                        else:
                            history = await self._execute_prepared_local_activity(task, history, outcome)
                    except LocalActivityExecutionAborted as error:
                        if (not _requires_completion(error)
                                or outcome.condition_wait_resolution_clock_wait_id is None or inline_local):
                            raise
                        # The engine prepares nothing before this claim's
                        # confirmation completes: run the local work inline
                        # and send it with the confirmation in one completion.
                        log.info("workflow task %s runs local activities inline to complete its confirmation",
                                 task["task_id"])
                        task[_condition_resolution_clock.INLINE_LOCAL_ACTIVITIES] = True
                    continue
            except PreparedCancellationObserved as error:
                # Control carries the root request time. Workflow observations
                # carry this run's local admission time, which can be later in a
                # cascade. Read the actual task observation instead of replacing
                # either timestamp with the other.
                expected = CancellationContext.from_dict(task["_prepared_cancellation_context"])
                with contextlib.suppress(_CooperativeCancellationObserved):
                    await self._renew_local_workflow_lease(task)
                observed = self._observe_workflow_cancellation(task, task.get("cancellation_request"))
                if observed.request_id != expected.request_id or datetime.fromisoformat(
                    observed.cleanup_deadline_at.replace("Z", "+00:00"),
                ) != expected.deadline:
                    raise LocalActivityExecutionAborted(
                        "prepared stop changed the original request or deadline",
                    ) from error
                history = await self._refresh_cancellation_history(task, observed)
                committed = read_cancellation_history(history, run_id=task.get("run_id", ""),
                                                       observation=task.get("cancellation_request"))
                if committed.request is None or committed.request.context != expected:
                    raise LocalActivityExecutionAborted(
                        "prepared stop context differs from canonical request history",
                    ) from error
                continue
            except _CooperativeCancellationObserved:
                observed = self._observe_workflow_cancellation(task, task.get("cancellation_request"))
                history = await self._refresh_cancellation_history(task, observed)
                continue
            intent = outcome.cancellation_delivery
            if intent is None or outcome.commands:
                # Earlier authored commands must commit on this claim first.
                # Completion releases the claim; a successor replays their durable results.
                return outcome, history
            if intent.call_kind == "service_operation" and not self._nexus_cooperative_cancellation_supported:
                raise LocalActivityExecutionAborted(
                    "nexus_cooperative_cancellation_not_supported: "
                    "delivery requires installed Server discovery and a cooperative protocol 1.20 worker",
                )
            delivery_attempts += 1
            if delivery_attempts > 3:
                raise LocalActivityExecutionAborted("cancellation replay did not converge on its canonical delivery")
            observed = self._observe_workflow_cancellation(task, task.get("cancellation_request"))
            delivery_error: Exception | None = None
            try:
                delivery_reply = await self.client.deliver_workflow_cancellation(
                    task_id=task["task_id"], lease_owner=self.worker_id,
                    workflow_task_attempt=task.get("workflow_task_attempt", 1),
                    request_id=intent.request_id, sequence=intent.sequence, call_kind=intent.call_kind,
                    sequence_span=intent.sequence_span, operation_sequence=intent.operation_sequence,
                    operation_sequence_span=intent.operation_sequence_span,
                )
                if delivery_reply.get("delivered") is False:
                    pending_reasons = {
                        "service_operation": {"cancellation_waiting_for_service_operation"},
                        "child": {"cancellation_waiting_for_child"},
                        "activity": {"cancellation_waiting_for_activity"},
                        "local_activity": {"cancellation_waiting_for_activity"},
                        "parallel": {"cancellation_waiting_for_child", "cancellation_waiting_for_activity"},
                        "selection_handle": {"cancellation_waiting_for_child", "cancellation_waiting_for_activity"},
                    }.get(intent.call_kind, set())
                    if (delivery_reply.get("reason") not in pending_reasons
                            or delivery_reply.get("claim_released") is not True
                            or delivery_reply.get("task_id") != task["task_id"]
                            or delivery_reply.get("workflow_run_id") != task["run_id"]):
                        raise LocalActivityExecutionAborted("pending cancellation lacks this claim's release receipt")
                    raise _WorkflowClaimDeferred("pending cancellation: target cleanup continues on a new claim")
            except _WorkflowClaimDeferred:
                raise
            except Exception as error:
                delivery_error = error
            history = await self._refresh_cancellation_history(task, observed)
            committed = read_cancellation_history(
                history, run_id=task.get("run_id", ""), observation=task.get("cancellation_request"),
            )
            if committed.delivery != intent:
                raise LocalActivityExecutionAborted(
                    "delivery was not proved by matching canonical history",
                ) from delivery_error
        raise LocalActivityExecutionAborted("workflow exceeded the prepared local replay admission limit")

    async def _refresh_prepared_local_history(
        self, task: dict[str, Any], receipt: Mapping[str, Any],
    ) -> list[dict[str, Any]]:
        token = receipt.get("history_refresh_page_token")
        if not isinstance(token, str) or not token.strip():
            raise LocalActivityExecutionAborted("prepared operation lacks a Server-issued canonical history cursor")
        return await self._load_workflow_claim_history(task, first_page_token=token)

    async def _execute_prepared_local_activity(
        self, task: dict[str, Any], history: list[dict[str, Any]], outcome: ReplayOutcome,
    ) -> list[dict[str, Any]]:
        call = outcome.prepared_local_activity
        if call is None:
            raise LocalActivityExecutionAborted("prepared replay did not identify its authored local call")
        task_id = task["task_id"]
        epoch = task.get("workflow_task_attempt", 1)
        codec = _validate_payload_codec(task.get("payload_codec")) or serializer.AVRO_CODEC
        try:
            if outcome.commands:
                return await self._checkpoint_prepared_prefix(task, outcome.commands, call.sequence, codec)
            descriptor = call.descriptor(codec)
            if call.recover:
                original = next((event.get("payload", {}) for event in reversed(history)
                                 if event.get("event_type", event.get("type")) == "ActivityStarted"
                                 and event.get("payload", {}).get("sequence", event.get("payload", {}).get(
                                     "workflow_sequence")) == call.sequence), None)
                receipt = await self.client.prepared_local_activity_operation(
                    task_id=task_id, lease_owner=self.worker_id, workflow_task_attempt=epoch,
                    operation="recover", body={"sequence": call.sequence, "descriptor": descriptor},
                )
                kind = receipt.get("event_type")
                retry = bool(kind == "ActivityRetryScheduled")
                created = receipt.get("created_task_ids")
                if (receipt.get("recovered") is not True or type(receipt.get("duplicate")) is not bool
                        or "reason" not in receipt or receipt["reason"] is not None
                        or receipt.get("workflow_task_id") != task_id or original is None
                        or not isinstance(receipt.get("activity_execution_id"), str)
                        or not receipt["activity_execution_id"].strip()
                        or not isinstance(receipt.get("activity_attempt_id"), str)
                        or not receipt["activity_attempt_id"].strip()
                        or receipt["activity_execution_id"] != original.get("activity_execution_id")
                        or receipt["activity_attempt_id"] != original.get("activity_attempt_id")
                        or receipt.get("callback_stop_state") != "unknown"
                        or kind not in {"ActivityRetryScheduled", "ActivityFailed", "ActivityTimedOut"}
                        or receipt.get("claim_released") is not retry
                        or not isinstance(created, list) or len(created) != int(retry)
                        or any(not isinstance(value, str) or not value.strip() for value in created)
                        or not isinstance(receipt.get("event_id"), str) or not receipt["event_id"].strip()):
                    raise LocalActivityExecutionAborted("prepared recovery lacks its canonical unknown-stop receipt")
                if retry:
                    raise _WorkflowClaimDeferred("durable prepared local retry released the original workflow claim")
                refreshed = await self._refresh_prepared_local_history(task, receipt)
                event = next((event for event in refreshed if event.get("id") == receipt["event_id"]), None)
                payload = event.get("payload", {}) if event is not None else {}
                recovery = payload.get("local_recovery", {})
                if (event is None or event.get("event_type", event.get("type")) != kind
                        or payload.get("sequence", payload.get("workflow_sequence")) != call.sequence
                        or payload.get("activity_execution_id") != receipt["activity_execution_id"]
                        or payload.get("activity_attempt_id") != receipt["activity_attempt_id"]
                        or recovery.get("workflow_task_id") != task_id or recovery.get("workflow_task_attempt") != epoch
                        or recovery.get("lease_owner") != self.worker_id
                        or recovery.get("callback_stop_state") != "unknown"):
                    raise LocalActivityExecutionAborted(
                        "prepared recovery is absent from this claim's canonical history",
                    )
                return refreshed
            runner, invocation = await self._prepare_local_callback(task, call, codec)
            attempt = runner.attempt
            try:
                receipt = await runner.execute(invocation, self._prepared_local_activity_processes)
            finally:
                if runner.callback is not None and runner.callback in self._prepared_local_activity_processes:
                    self._abandoned_prepared_local_claims.add(task_id)
            if receipt["claim_released"]:
                raise _WorkflowClaimDeferred("durable prepared local retry released the original workflow claim")
            refreshed = await self._refresh_prepared_local_history(task, receipt)
            event = next((event for event in refreshed if event.get("id") == receipt["event_id"]), None)
            payload = event.get("payload", {}) if event is not None else {}
            if (event is None or event.get("event_type", event.get("type")) != receipt["event_type"]
                    or payload.get("sequence", payload.get("workflow_sequence")) != call.sequence
                    or payload.get("activity_execution_id") != attempt.execution_id
                    or payload.get("activity_attempt_id") != attempt.attempt_id):
                raise LocalActivityExecutionAborted("prepared outcome is absent from this claim's canonical history")
            return refreshed
        except (_WorkflowClaimDeferred, LocalActivityExecutionAborted):
            raise
        except ServerError as error:
            if error.reason() == "cancellation_requested":
                await self._renew_local_workflow_lease(task)
            raise LocalActivityExecutionAborted("prepared operation has an unknown or refused outcome") from error
        except Exception as error:
            raise LocalActivityExecutionAborted(
                "prepared operation could not validate its original authority",
            ) from error

    async def _checkpoint_scope_prefix(
        self, task: dict[str, Any], outcome: ReplayOutcome, next_sequence: int, payload_codec: str | None,
        payload_protection: NamespacePayloadProtection | None,
    ) -> list[dict[str, Any]] | None:
        """Commit the steps before a scope opening or delivery, and return the history with them.

        Without this the task would complete with the steps alone. Steps that
        start no work, such as a side effect, bring the run no new task, so it
        would wait forever (sdk-python#638). ``None`` means that these commands
        belong to a completion, whose own follow-up task goes on.
        """
        commands = list(outcome.commands)[:100]
        if (outcome.condition_wait_resolution_clock_wait_id is not None
                or any(isinstance(command, UpsertMemo) for command in commands)
                and not self._workflow_memo_updates_supported
                or any(isinstance(command, StartChildWorkflow) and command.workflow_id is not None
                       for command in commands) and not self._child_workflow_explicit_id_supported
                or any(isinstance(command, RecordSideEffect) and command.workflow_stream is not None
                       for command in commands) and not self._workflow_stream_directives_supported):
            return None
        wire = commands_to_server_commands(
            commands, self.task_queue,
            payload_codec=_command_payload_codec(_validate_payload_codec(payload_codec) or serializer.AVRO_CODEC),
            size_warning=self._payload_size_warning_config(),
            warning_context=self._workflow_payload_warning_context(task, kind="workflow_command"),
            external_storage=self.external_storage,
            external_storage_threshold_bytes=self.external_storage_threshold_bytes,
            payload_protection=payload_protection,
        )
        start = next_sequence - len(outcome.commands)
        if start < 1 or any(
            command["type"] in _COMPLETION_ONLY_COMMANDS
            or command["type"] == "start_child_workflow" and command.get("await") == "started"
            for command in wire
        ):
            return None
        receipt = await _claim_request(self.client.checkpoint_cancellation_scope_prefix_on_claim(
            task_id=task["task_id"], run_id=task["run_id"], lease_owner=self.worker_id,
            workflow_task_attempt=task.get("workflow_task_attempt", 1), start_sequence=start, commands=wire,
            _protected_completion=(
                _ProtectedWorkerCompletion(payload_protection.namespace) if payload_protection else None
            ),
        ))
        token = receipt.get("history_refresh_page_token")
        history = await _claim_request(self._load_workflow_claim_history(
            task, first_page_token=token if isinstance(token, str) and token.strip() else "MA==",
        ))
        recorded = {event.get("payload", {}).get("sequence") for event in history}
        if any(sequence not in recorded for sequence in range(start, start + len(wire))):
            raise LocalActivityExecutionAborted("scope checkpoint history omits a step that it committed")
        return history

    async def _checkpoint_prepared_prefix(
        self, task: dict[str, Any], commands: list[Command], next_sequence: int, codec: str,
    ) -> list[dict[str, Any]]:
        wire = commands_to_server_commands(commands, self.task_queue, payload_codec=codec)
        if any(command["type"] not in {
            "record_side_effect", "record_version_marker", "upsert_memo", "upsert_search_attributes",
        } for command in wire):
            raise LocalActivityExecutionAborted("prepared prefix has no supported authored sequence range")
        if any(command["type"] == "upsert_memo" for command in wire) and not self._workflow_memo_updates_supported:
            raise LocalActivityExecutionAborted("prepared memo prefix requires negotiated workflow memo updates")
        receipt = await self._checkpoint_prepared_commands(task, wire, next_sequence)
        return await self._refresh_prepared_local_history(task, receipt)

    async def _checkpoint_prepared_commands(
        self, task: dict[str, Any], commands: list[dict[str, Any]], next_sequence: int, *, group: bool = False,
    ) -> dict[str, Any]:
        if not self._workflow_stream_directives_supported and any("workflow_stream" in command for command in commands):
            raise LocalActivityExecutionAborted(WORKFLOW_STREAM_DIRECTIVES_UNAVAILABLE)
        task_id = task["task_id"]
        epoch = task.get("workflow_task_attempt", 1)
        start = next_sequence - len(commands)
        if start < 1:
            raise LocalActivityExecutionAborted("prepared checkpoint has no authored sequence range")
        checkpoint = hashlib.sha256(json.dumps(
            [task_id, self.worker_id, epoch, start, commands], sort_keys=True, allow_nan=False,
        ).encode()).hexdigest()
        receipt = await self.client.prepared_local_activity_operation(
            task_id=task_id, lease_owner=self.worker_id, workflow_task_attempt=epoch,
            operation="checkpoint-group" if group else "checkpoint",
            body={"checkpoint_id": checkpoint, "start_sequence": start, "commands": commands},
        )
        if receipt.get("reason") == _condition_resolution_clock.REQUIRES_COMPLETION:
            raise _ConditionClockRequiresCompletion("the engine requires this claim's confirmation to complete first")
        if (receipt.get("checkpointed") is not True or type(receipt.get("duplicate")) is not bool
                or receipt.get("checkpoint_id") != checkpoint
                or receipt.get("task_id") != task_id or receipt.get("workflow_run_id") != task["run_id"]
                or type(receipt.get("workflow_task_attempt")) is not int
                or receipt["workflow_task_attempt"] != epoch or receipt.get("lease_owner") != self.worker_id
                or type(receipt.get("start_sequence")) is not int or receipt["start_sequence"] != start
                or type(receipt.get("next_sequence")) is not int or receipt["next_sequence"] != next_sequence
                or "reason" not in receipt or receipt["reason"] is not None):
            raise LocalActivityExecutionAborted("prepared checkpoint lacks an original-claim receipt")
        return receipt

    async def _prepare_local_callback(
        self, task: dict[str, Any], call: PreparedLocalActivityCall, codec: str,
    ) -> tuple[PreparedLocalRunner, CallbackInvocation]:
        task_id = task["task_id"]
        epoch = task.get("workflow_task_attempt", 1)
        nonce = hashlib.sha256(json.dumps(
            [task_id, task["run_id"], self.worker_id, epoch, call.sequence],
        ).encode()).hexdigest()
        started = time.monotonic()
        receipt = await self.client.prepared_local_activity_operation(
            task_id=task_id, lease_owner=self.worker_id, workflow_task_attempt=epoch, operation="prepare",
            body={"sequence": call.sequence, "worker_attempt_id": nonce, "descriptor": call.descriptor(codec)},
        )
        if receipt.get("reason") == _condition_resolution_clock.REQUIRES_COMPLETION:
            raise _ConditionClockRequiresCompletion("the engine requires this claim's confirmation to complete first")
        attempt = PreparedAttempt.admitted(
            receipt, task_id=task_id, run_id=task["run_id"], owner=self.worker_id, epoch=epoch, nonce=nonce,
            heartbeat_timeout=call.command.heartbeat_timeout, cleanup=call.cleanup, request_started=started,
        )
        handler = self.activities.get(call.command.activity_type)
        if handler is None:
            raise LocalActivityExecutionAborted("prepared local activity has no registered handler")

        def observe(value: Mapping[str, Any]) -> None:
            previous = task.get("_prepared_cancellation_context")
            if previous is not None and CancellationContext.from_dict(previous) != CancellationContext.from_dict(value):
                raise LocalActivityExecutionAborted("prepared group members observed different cancellation authority")
            task["_prepared_cancellation_context"] = dict(value)

        runner = PreparedLocalRunner(self.client, attempt, shutdown=self._local_activity_shutdown, observe=observe,
                                     spawn_timeout=self.activity_spawn_timeout)
        telemetry = current_execution_telemetry()
        invocation = CallbackInvocation(
            handler, tuple(call.command.arguments), ActivityInfo(
                task_id, call.command.activity_type, attempt.attempt_id, attempt.attempt_number,
                self.task_queue, self.worker_id,
                task_metadata={"workflow_id": task.get("workflow_id"), "run_id": task.get("run_id"),
                               "activity_execution_id": attempt.execution_id},
            ), {**task, "activity_attempt_id": attempt.attempt_id}, self.interceptors,
            namespace=getattr(self.client, "namespace", None),
            execution_context=telemetry.capture() if telemetry is not None else None,
        )
        return runner, invocation

    async def _execute_prepared_local_activity_group(
        self, task: dict[str, Any], history: list[dict[str, Any]], outcome: ReplayOutcome,
    ) -> list[dict[str, Any]]:
        group = outcome.prepared_local_activity_group
        if group is None or not self._prepared_local_activity_groups_supported:
            raise LocalActivityExecutionAborted("prepared group lacks negotiated atomic admission")
        codec = _validate_payload_codec(task.get("payload_codec")) or serializer.AVRO_CODEC
        members: list[tuple[PreparedLocalRunner, CallbackInvocation]] = []
        executions: dict[asyncio.Task[dict[str, Any]], int] = {}
        receipts: dict[int, dict[str, Any]] = {}
        try:
            if outcome.commands:
                return await self._checkpoint_prepared_prefix(task, outcome.commands, group.base_sequence, codec)
            if not group.committed:
                calls = {call.sequence: call for call in group.calls}
                commands: list[dict[str, Any]] = []
                for sequence, command in enumerate(group.commands, group.base_sequence):
                    if sequence in calls:
                        commands.append({**calls[sequence].descriptor(codec), "type": "prepare_local_activity"})
                    else:
                        commands.extend(commands_to_server_commands([command], self.task_queue, payload_codec=codec))
                receipt = await self._checkpoint_prepared_commands(
                    task, commands, group.base_sequence + group.size, group=True,
                )
                locals_ = receipt.get("local_activities")
                identities: set[str] = set()
                executions_by_sequence: dict[int, str] = {}
                if not isinstance(locals_, list) or len(locals_) != len(group.calls):
                    raise LocalActivityExecutionAborted("atomic checkpoint omitted an authored local member")
                for call, local in zip(group.calls, locals_, strict=True):
                    identity = local.get("activity_execution_id") if isinstance(local, Mapping) else None
                    if (not isinstance(local, Mapping) or type(local.get("sequence")) is not int
                            or local["sequence"] != call.sequence or not isinstance(identity, str)
                            or not identity.strip() or identity in identities):
                        raise LocalActivityExecutionAborted("atomic checkpoint changed its authored local members")
                    identities.add(identity)
                    executions_by_sequence[call.sequence] = identity
                # Replay the entire canonical batch before preparing any callback.
                refreshed = await self._refresh_prepared_local_history(task, receipt)
                opening_kinds = {
                    "prepare_local_activity": {"ActivityScheduled"}, "schedule_activity": {"ActivityScheduled"},
                    "start_timer": {"TimerScheduled"},
                    "start_child_workflow": {"ChildWorkflowScheduled", "ChildRunStarted"},
                }
                for sequence, wire_command in enumerate(commands, group.base_sequence):
                    opening = next((event for event in refreshed
                                    if event.get("event_type", event.get("type")) in opening_kinds[wire_command["type"]]
                                    and event.get("payload", {}).get("sequence", event.get("payload", {}).get(
                                        "workflow_sequence")) == sequence), None)
                    payload = opening.get("payload", {}) if opening is not None else {}
                    if opening is None or payload.get("parallel_group_path") != wire_command["parallel_group_path"]:
                        raise LocalActivityExecutionAborted("atomic checkpoint is absent from canonical group history")
                    if sequence in calls and payload.get("activity_execution_id") != executions_by_sequence[sequence]:
                        raise LocalActivityExecutionAborted(
                            "atomic checkpoint changed canonical local execution identity",
                        )
                return refreshed
            for call in group.calls:
                if call.recover:
                    return await self._execute_prepared_local_activity(
                        task, history, ReplayOutcome([], prepared_local_activity=call),
                    )
            for call in group.calls:
                members.append(await self._prepare_local_callback(task, call, codec))
            for index, (runner, invocation) in enumerate(members):
                execution = asyncio.create_task(runner.execute(invocation, self._prepared_local_activity_processes))
                executions[execution] = index
            pending = set(executions)
            while pending:
                done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                for execution in done:
                    receipt = await execution
                    if receipt["claim_released"]:
                        raise _WorkflowClaimDeferred("Native released the group claim for a durable local retry")
                    receipts[executions[execution]] = receipt
            # A cursor from a later-settled receipt includes all prior commits.
            last = next(reversed(receipts.values()))
            refreshed = await self._refresh_prepared_local_history(task, last)
            for index, receipt in receipts.items():
                call = group.calls[index]
                attempt = members[index][0].attempt
                event = next((event for event in refreshed if event.get("id") == receipt["event_id"]), None)
                payload = event.get("payload", {}) if event is not None else {}
                if (event is None or event.get("event_type", event.get("type")) != receipt["event_type"]
                        or payload.get("sequence", payload.get("workflow_sequence")) != call.sequence
                        or payload.get("activity_execution_id") != attempt.execution_id
                        or payload.get("activity_attempt_id") != attempt.attempt_id):
                    raise LocalActivityExecutionAborted("prepared group outcome is absent from canonical history")
            return refreshed
        except PreparedCancellationObserved:
            # Stop every sibling first, including admitted members that did not
            # spawn. Only then report their canonical cancellation fences.
            await self._join_prepared_group(executions, members, task)
            for execution, index in executions.items():
                if not execution.cancelled() and execution.exception() is None:
                    receipts[index] = execution.result()
            for index, (runner, _) in enumerate(members):
                if index in receipts or runner.stop_acknowledged:
                    continue
                try:
                    await runner.control()
                except PreparedCancellationObserved:
                    await runner.acknowledge_stop()
                    continue
                raise LocalActivityExecutionAborted(
                    "joined group member lacks its canonical cancellation fence",
                ) from None
            raise
        except ServerError as error:
            await self._join_prepared_group(executions, members, task)
            if error.reason() == "cancellation_requested":
                # No group process can start until all admissions have validated.
                for runner, _ in members:
                    try:
                        await runner.control()
                    except PreparedCancellationObserved:
                        await runner.acknowledge_stop()
                await self._renew_local_workflow_lease(task)
            raise LocalActivityExecutionAborted(
                f"prepared group operation was refused: {error.reason() or 'unknown'}",
            ) from error
        except (_WorkflowClaimDeferred, LocalActivityExecutionAborted):
            raise
        except Exception as error:
            raise LocalActivityExecutionAborted("prepared group could not validate original authority") from error
        finally:
            await self._join_prepared_group(executions, members, task)

    async def _join_prepared_group(
        self, executions: Mapping[asyncio.Task[dict[str, Any]], int],
        members: list[tuple[PreparedLocalRunner, CallbackInvocation]], task: dict[str, Any],
    ) -> None:
        for execution in executions:
            if not execution.done():
                execution.cancel()
        await asyncio.gather(*executions, return_exceptions=True)
        if any(runner.callback is not None and runner.callback in self._prepared_local_activity_processes
               for runner, _ in members):
            self._abandoned_prepared_local_claims.add(task["task_id"])
            raise LocalActivityExecutionAborted("prepared group callback stop remains unconfirmed")

    def _maybe_externalize_local_payload(self, envelope: dict[str, str]) -> dict[str, Any]:
        storage = self.external_storage
        threshold = self.external_storage_threshold_bytes
        if storage is None or threshold is None:
            return envelope
        data = envelope["blob"].encode("utf-8")
        if len(data) <= threshold:
            return envelope
        reference = store_external_payload(storage, data, codec=envelope["codec"])
        return {"codec": envelope["codec"], "external_storage": reference.to_dict()}

    async def _wait_local_retry_backoff(self, task: dict[str, Any], seconds: float) -> None:
        """Wait a local retry backoff while keeping the workflow task leased.

        A backoff, such as the generated 60-second default cap, can be as long
        as the Server's workflow-task lease (60 seconds by default on native
        Server). Renew at the cooperative lease observer's cadence so the
        Server never reclaims the claim and reruns the local activity from its
        first attempt (.github#219). The full backoff is never shortened.
        """
        remaining = float(seconds)
        while remaining > 0:
            step = min(remaining, 5.0, self._heartbeat_interval)
            await asyncio.sleep(step)
            remaining -= step
            if remaining > 0:
                await self._renew_local_workflow_lease(task)

    async def _execute_cooperative_local_callable(
        self, task: dict[str, Any], command: RecordLocalActivity, handler: Callable[..., Any],
        attempt_state: dict[str, Any],
    ) -> Any:
        async def observe_lease() -> None:
            while True:
                await asyncio.sleep(min(5.0, self._heartbeat_interval))
                await self._renew_local_workflow_lease(task)

        invocation = asyncio.create_task(self._execute_activity_callable(
            task, command.activity_type, tuple(command.arguments), handler, run_sync_in_thread=True,
        ))
        observation = asyncio.create_task(observe_lease())
        shutdown = asyncio.create_task(self._local_activity_shutdown.wait())
        try:
            done, _ = await asyncio.wait([invocation, observation, shutdown], return_when=asyncio.FIRST_COMPLETED)
            if shutdown in done:
                raise LocalActivityExecutionAborted("worker shutdown abandoned its local workflow claim")
            if observation in done:
                await observation  # Propagate transport observation or lost lease, never a workflow cancellation.
                raise LocalActivityExecutionAborted("local lease observer stopped without an acknowledgment")
            return await invocation
        finally:
            shutdown.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await shutdown
            observation.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await observation
            if not invocation.done():
                attempt_state["lease_aborted"] = True
                invocation.cancel()

                def discard_late_result(future: asyncio.Task[Any]) -> None:
                    if not future.cancelled():
                        future.exception()

                # Python cannot forcibly stop a synchronous thread or a callable
                # that suppresses cancellation. Its attempt is fenced and its
                # eventual result cannot become a durable command.
                invocation.add_done_callback(discard_late_result)

    async def _execute_local_activity(
        self,
        task: dict[str, Any],
        command: RecordLocalActivity,
        *,
        payload_codec: str,
    ) -> Any:
        inline_arguments = serializer.envelope(command.arguments, codec=payload_codec)
        arguments_envelope = self._maybe_externalize_local_payload(inline_arguments)
        pre_execution = {
            "type": "record_local_activity",
            "activity_type": command.activity_type,
            "execution_mode": "local",
            "arguments": arguments_envelope,
            "retry_policy": command.retry_policy,
            "start_to_close_timeout": command.start_to_close_timeout,
            "schedule_to_close_timeout": command.schedule_to_close_timeout,
            "heartbeat_timeout": command.heartbeat_timeout,
        }
        json.dumps(pre_execution, allow_nan=False).encode("utf-8")
        command.arguments_envelope = arguments_envelope

        retry_policy = command.retry_policy or {}
        max_attempts = int(retry_policy.get("max_attempts", 1))
        backoff = retry_policy.get("backoff_seconds", [])
        non_retryable_types = set(retry_policy.get("non_retryable_error_types", []))
        started_at = time.monotonic()
        attempts: list[dict[str, Any]] = []
        total_heartbeats = 0

        def terminal_failure(
            status: str,
            message: str,
            exception_type: str,
            *,
            non_retryable: bool,
            timeout_kind: str | None = None,
        ) -> ActivityFailed:
            command.outcome = {
                "outcome": status,
                "message": message,
                "exception_type": exception_type,
                "non_retryable": non_retryable,
                "attempts": attempts,
            }
            if timeout_kind is not None:
                command.outcome["timeout_kind"] = timeout_kind
            known_limit = getattr(self.client, "_failure_report_limit", None)
            limit = known_limit() if callable(known_limit) else REQUEST_BYTES
            if type(limit) is not int:
                limit = REQUEST_BYTES
            try:
                normalized = normalize_local_failure(
                    command.to_server_command(self.task_queue, payload_codec=payload_codec),
                    lease_owner=self.worker_id, workflow_task_attempt=task["workflow_task_attempt"], limit=limit,
                )
            except FailureReportTooLarge as error:
                raise LocalActivityExecutionAborted(
                    "local failure report cannot fit before workflow observation",
                ) from error
            command.outcome = {key: normalized[key] for key in command.outcome}
            return ActivityFailed(
                command.outcome["message"],
                activity_type=command.activity_type,
                exception_type=exception_type,
                non_retryable=non_retryable,
            )

        for attempt_number in range(1, max_attempts + 1):
            await self._renew_local_workflow_lease(task)
            attempt_started_at = time.monotonic()
            heartbeats: list[dict[str, Any]] = []
            attempt_state: dict[str, Any] = {
                "last_heartbeat_at": attempt_started_at,
                "heartbeats": heartbeats,
                "lease_aborted": False,
            }
            attempt_id = hashlib.sha256("\0".join((
                str(task["task_id"]),
                command.activity_type,
                str(attempt_number),
                inline_arguments["blob"],
            )).encode("utf-8")).hexdigest()

            def check_boundary(
                state: dict[str, Any] = attempt_state,
                started: float = attempt_started_at,
            ) -> None:
                now = time.monotonic()
                if state["lease_aborted"]:
                    raise LocalActivityExecutionAborted("local activity lost its workflow task lease")
                if self._cooperative_cancellation_supported and self._local_activity_shutdown.is_set():
                    state["lease_aborted"] = True
                    raise LocalActivityExecutionAborted("worker shutdown abandoned its local workflow claim")
                if (self._stop.is_set() and not self._cooperative_cancellation_supported) or (
                    task.get("cancel_requested") is True and task.get("cancellation_request") is None
                    and task.get("_delivered_cancellation_request_id") is None
                ):
                    raise ActivityCancelled("local activity cancelled")
                if (
                    command.heartbeat_timeout is not None
                    and now - state["last_heartbeat_at"] > command.heartbeat_timeout
                ):
                    raise _LocalActivityTimedOut("heartbeat")
                if command.start_to_close_timeout is not None and now - started > command.start_to_close_timeout:
                    raise _LocalActivityTimedOut("start_to_close")
                if (
                    command.schedule_to_close_timeout is not None
                    and now - started_at > command.schedule_to_close_timeout
                ):
                    raise _LocalActivityTimedOut("schedule_to_close")

            async def heartbeat(
                details: dict[str, Any] | None,
                state: dict[str, Any] = attempt_state,
                started: float = attempt_started_at,
                boundary: Callable[[], None] = check_boundary,
            ) -> None:
                nonlocal total_heartbeats
                boundary()
                reports: list[dict[str, Any]] = state["heartbeats"]
                if len(reports) >= _LOCAL_ACTIVITY_REPORT_LIMIT or total_heartbeats >= _LOCAL_ACTIVITY_REPORT_LIMIT:
                    raise _InvalidLocalActivityReport("local activity heartbeat report limit exceeded")
                if details is not None:
                    if not isinstance(details, dict):
                        raise _InvalidLocalActivityReport("local activity heartbeat details must be an object")
                    try:
                        serializer.encode(details, codec=payload_codec)
                        json.dumps(details, allow_nan=False).encode("utf-8")
                    except (TypeError, ValueError, UnicodeError) as exc:
                        raise _InvalidLocalActivityReport("local activity heartbeat details are not portable") from exc
                try:
                    await self._renew_local_workflow_lease(task)
                except LocalActivityExecutionAborted:
                    state["lease_aborted"] = True
                    raise
                now = time.monotonic()
                elapsed_ms = max(0, round((now - started) * 1000))
                reports.append({
                    "elapsed_ms": max(elapsed_ms, reports[-1]["elapsed_ms"] if reports else 0),
                    **({"details": details} if details is not None else {}),
                })
                total_heartbeats += 1
                state["last_heartbeat_at"] = now

            try:
                check_boundary()
                handler = self.activities.get(command.activity_type)
                if handler is None:
                    raise NonRetryableError(f"no local activity handler registered for {command.activity_type!r}")
                info = ActivityInfo(
                    task_id=str(task["task_id"]),
                    activity_type=command.activity_type,
                    activity_attempt_id=attempt_id,
                    attempt_number=attempt_number,
                    task_queue=self.task_queue,
                    worker_id=self.worker_id,
                    task_metadata={"workflow_id": task.get("workflow_id"), "run_id": task.get("run_id")},
                )
                _set_context(ActivityContext(info=info, client=self.client, heartbeat_callback=heartbeat))
                try:
                    if self._cooperative_cancellation_supported:
                        result = await self._execute_cooperative_local_callable(task, command, handler, attempt_state)
                    else:
                        result = await self._execute_activity_callable(
                            task, command.activity_type, tuple(command.arguments), handler,
                        )
                finally:
                    _set_context(None)
                if self._cooperative_cancellation_supported:
                    await self._renew_local_workflow_lease(task)
                check_boundary()
                attempts.append({
                    "attempt_id": attempt_id,
                    "attempt_number": attempt_number,
                    "outcome": "completed",
                    "duration_ms": max(0, round((time.monotonic() - attempt_started_at) * 1000)),
                    "heartbeats": heartbeats,
                })
                # The workflow receives the same neutral value on this first
                # run as on replay of the recorded result.
                result = to_payload_value(result)
                try:
                    inline_result = serializer.envelope(result, codec=payload_codec)
                except Exception:
                    message = "local activity result could not be encoded with the avro payload codec"
                    attempts[-1].update({
                        "outcome": "failed",
                        "message": message,
                        "exception_type": "InvalidLocalActivityReport",
                        "non_retryable": True,
                    })
                    return terminal_failure("failed", message, "InvalidLocalActivityReport", non_retryable=True)
                try:
                    command.result_envelope = self._maybe_externalize_local_payload(inline_result)
                except Exception as exc:
                    raise LocalActivityExecutionAborted("local activity result upload failed before commit") from exc
                command.outcome = {"outcome": "completed", "attempts": attempts}
                return result
            except LocalActivityExecutionAborted:
                raise
            except (Exception, ActivityCancelled) as exc:
                timed_out = isinstance(exc, _LocalActivityTimedOut)
                cancelled = isinstance(exc, ActivityCancelled)
                # Local outcomes have no details carrier yet (server#1460); the
                # type, message and retry flag follow the same nested rule.
                classification = classify_activity_failure(exc)
                exception_type = classification.failure_type
                callback_non_retryable = classification.non_retryable
                message = (protected_decoder_text(classification.source)
                           or str(classification.source).strip() or f"local activity failed with {exception_type}")
                try:
                    if len(exception_type.encode("utf-8")) > 255:
                        raise ValueError("local activity failure type exceeds the wire limit")
                except ValueError as error:
                    raise LocalActivityExecutionAborted(
                        "local activity failure type cannot cross the HTTP boundary",
                    ) from error
                non_retryable = cancelled or callback_non_retryable or exception_type in non_retryable_types
                retry = not non_retryable and attempt_number < max_attempts
                # Once the list runs out, keep the final entry, as Server-scheduled
                # activities do (.github#219). The list already carries the
                # policy's maximum-interval cap.
                backoff_seconds = backoff[min(attempt_number, len(backoff)) - 1] if retry and backoff else 0
                if (
                    retry and command.schedule_to_close_timeout is not None
                    and time.monotonic() - started_at + backoff_seconds >= command.schedule_to_close_timeout
                ):
                    retry = False
                    backoff_seconds = 0
                status = "cancelled" if cancelled else "timed_out" if timed_out else "failed"
                attempt_report: dict[str, Any] = {
                    "attempt_id": attempt_id,
                    "attempt_number": attempt_number,
                    "outcome": status,
                    "duration_ms": max(0, round((time.monotonic() - attempt_started_at) * 1000)),
                    "message": message,
                    "exception_type": exception_type,
                    "non_retryable": non_retryable,
                    "heartbeats": heartbeats,
                }
                timeout_kind = exc.kind if isinstance(exc, _LocalActivityTimedOut) else None
                if timeout_kind is not None:
                    attempt_report["timeout_kind"] = timeout_kind
                if retry:
                    attempt_report["retry_reason"] = "timeout" if timed_out else "failure"
                    attempt_report["backoff_seconds"] = backoff_seconds
                attempts.append(attempt_report)
                if retry:
                    if backoff_seconds:
                        await self._wait_local_retry_backoff(task, backoff_seconds)
                    continue
                return terminal_failure(
                    status, message, exception_type,
                    non_retryable=non_retryable, timeout_kind=timeout_kind,
                )

        raise AssertionError("local activity retry loop has no terminal outcome")

    def _observability_claim(self, task: dict[str, Any], kind: str, *, client: Client | None = None) -> bool:
        client = client or self.client
        if getattr(client, "_observability_capability", False) is not True:
            return False
        task_id = task.get("query_task_id") if kind == "query" else task.get("task_id")
        epoch = task.get({"workflow": "workflow_task_attempt", "activity": "attempt_number",
                          "query": "query_task_attempt"}[kind])
        if (not all(observability_identity(value) for value in (
                task_id, task.get("workflow_id"), task.get("run_id"), getattr(client, "namespace", None)))
                or task.get("lease_owner") != self.worker_id
                or type(epoch) is not int or not 0 < epoch <= 2**63 - 1):
            return False
        if "task_queue" in task and task["task_queue"] != self.task_queue:
            return False
        if "build_id" in task and task["build_id"] != self.build_id:
            return False
        return self._observability_registered(task, kind) and self._observability_deadline(task)

    def _observability_registered(self, task: dict[str, Any], kind: str) -> bool:
        if kind == "activity":
            return (isinstance(task.get("activity_type"), str) and task["activity_type"] in self.activities
                    and observability_identity(task.get("activity_attempt_id") or task.get("attempt_id")))
        return isinstance(task.get("workflow_type"), str) and task["workflow_type"] in self.workflows

    @staticmethod
    def _observability_deadline(task: dict[str, Any]) -> bool:
        # Preserve any original delivery deadline. Telemetry never renews it.
        if "lease_expires_at" not in task:
            return True
        try:
            deadline = datetime.fromisoformat(task["lease_expires_at"].replace("Z", "+00:00"))
            return deadline.tzinfo is not None and deadline > datetime.now(timezone.utc)
        except (AttributeError, TypeError, ValueError):
            return False

    def _argument_check(
        self, task: Mapping[str, Any], payload_protection: NamespacePayloadProtection | None,
    ) -> _argument_comparison.ArgumentCheck | None:
        return self._changed_arguments.check(
            str(task.get("workflow_id") or ""), str(task.get("run_id") or ""),
            external_storage=self.external_storage, external_storage_cache=self.external_storage_cache,
            payload_protection=payload_protection,
        )

    async def _run_workflow_task_core(self, task: dict[str, Any]) -> list[dict[str, Any]] | None:
        try:
            history = await self._load_workflow_claim_history(task)
        except LocalActivityExecutionAborted as error:
            log.warning("abandoning workflow task %s: %s", task.get("task_id"), error)
            return None

        async def loaded(ctx: WorkflowTaskInterceptorContext) -> list[dict[str, Any]] | None:
            return await self._run_workflow_task_with_history(ctx.task, history)

        if not self._observability_claim(task, "workflow"):
            return await self._run_workflow_task_with_history(task, history)
        context = WorkflowTaskInterceptorContext(self.worker_id, self.task_queue, task,
                                                  namespace=self.client.namespace, observability_supported=True)
        handler = loaded
        for interceptor in reversed(self.interceptors):
            if isinstance(interceptor, ExecutionTelemetry):
                next_handler = handler

                async def instrumented(
                    ctx: WorkflowTaskInterceptorContext, *, telemetry: ExecutionTelemetry = interceptor,
                    next: Callable[
                        [WorkflowTaskInterceptorContext], Awaitable[list[dict[str, Any]] | None],
                    ] = next_handler,
                ) -> list[dict[str, Any]] | None:
                    return await telemetry.execute_workflow_task(ctx, next)

                handler = instrumented
        return await handler(context)

    def _task_payload_protection(
        self, task: Mapping[str, Any], *, client: Client | None = None,
    ) -> NamespacePayloadProtection | None:
        client = client or self.client
        if not isinstance(getattr(client, "_payload_protection", None), PayloadProtection):
            return None
        protection = client._payload_protection_for_namespace()
        assert protection is not None
        namespace = task.get("namespace")
        if namespace is not None and namespace != protection.namespace:
            raise PayloadProtectionError("payload_authentication_failed")
        return protection

    async def _run_workflow_task_with_history(
        self, task: dict[str, Any], history: list[dict[str, Any]],
    ) -> list[dict[str, Any]] | None:
        task_id: str = task["task_id"]
        attempt: int = task.get("workflow_task_attempt", 1)
        wf_type: str = task.get("workflow_type", "")

        start_input: list[Any] = []
        codec = task.get("payload_codec")
        raw_args = task.get("arguments")
        try:
            payload_protection = self._task_payload_protection(task)
            codec = _validate_payload_codec(codec)
            decoded = serializer.decode_envelope(
                raw_args,
                codec=codec,
                external_storage=self.external_storage,
                external_storage_cache=self.external_storage_cache,
                protection=payload_protection.bind("workflow_input") if payload_protection else None,
            )
            if decoded is not None:
                start_input = decoded if isinstance(decoded, list) else [decoded]
        except AvroNotInstalledError as e:
            log.exception("task %s start input Avro decode failed (avro dependency unavailable)", task_id)
            try:
                await self._fail_workflow_task(
                    task_id=task_id,
                    lease_owner=self.worker_id,
                    workflow_task_attempt=attempt,
                    message=(
                        f"cannot decode workflow start input with codec 'avro': {e}. "
                        f"Reinstall durable-workflow with its runtime dependencies."
                    ),
                    failure_type=type(e).__name__,
                    stack_trace=traceback.format_exc(),
                )
            except Exception as fe:
                log.warning("failed to report Avro-missing start input failure: %s", fe)
            return None
        except (ValueError, TypeError) as e:
            log.exception("task %s start input decode failed (codec=%r)", task_id, codec)
            message = (
                f"cannot decode workflow start input with codec {codec!r}: {e}. "
                f"Verify the start input bytes match the declared codec and writer schema."
            )
            stack_trace = traceback.format_exc()
            if diagnostics_protected():
                # Codec text and tracebacks can quote decrypted plaintext. Keep
                # the error type and a protection error's fixed code only. The
                # message prefix is unchanged, so the Server still classifies
                # the failure as a replay block.
                code = f" ({e})" if isinstance(e, PayloadProtectionError) else ""
                message = (f"cannot decode workflow start input with codec {codec!r}: "
                           f"{type(e).__name__}{code}; the protected value is not shown")
                stack_trace = message
            try:
                await self._fail_workflow_task(
                    task_id=task_id,
                    lease_owner=self.worker_id,
                    workflow_task_attempt=attempt,
                    message=message,
                    failure_type=type(e).__name__,
                    stack_trace=stack_trace,
                )
            except Exception as fe:
                log.warning("failed to report start input decode failure: %s", fe)
            return None

        run_id: str = task.get("run_id", "")
        command_codec = _command_payload_codec(codec)

        cls = self.workflows.get(wf_type)
        if cls is None:
            log.warning("no workflow registered for %s; failing task", wf_type)
            try:
                await self._fail_workflow_task(
                    task_id=task_id,
                    lease_owner=self.worker_id,
                    workflow_task_attempt=attempt,
                    message=f"no workflow registered for type {wf_type!r}",
                )
            except Exception as e:
                log.warning("failed to report unknown workflow type: %s", e)
            return None

        update_id = task.get("workflow_update_id")
        if isinstance(update_id, str) and update_id:
            try:
                snapshot = task.get("_tracked_turn_history")
                tracked_turns = (
                    WorkflowTurnReplay(dataclasses.replace(snapshot, pending_input=None), None,
                                       self._supported_patch_ids or ())
                    if isinstance(snapshot, TrackedWorkflowTaskHistory) else None
                )
                update_command = apply_update(
                    cls,
                    history,
                    start_input,
                    update_id,
                    workflow_id=task.get("workflow_id"),
                    run_id=run_id,
                    payload_codec=codec,
                    external_storage=self.external_storage,
                    external_storage_cache=self.external_storage_cache,
                    payload_protection=payload_protection,
                    prepare_local_activities=self._prepared_local_activities_supported,
                    prepare_local_activity_groups=self._prepared_local_activity_groups_supported,
                    local_activity_cancellation_policies=self._local_activity_cancellation_policies,
                    parallel_group_policies=self._parallel_group_policies,
                    replay_clock_entry=task.get("replay_clock"),
                    tracked_turns=tracked_turns,
                    staged_patch_ids=self._staged_patch_ids,
                    service_operations_supported=self._service_operations_supported,
                    cancellation_scope_capability=self._cancellation_scope_capability,
                    argument_check=self._argument_check(task, payload_protection),
                )
            except UnsupportedStagedWorkflowPatch as error:
                await self._release_workflow_patch("workflow", task, task_id, attempt, error)
                return None
            except UnsupportedSdkBehaviorFlag as error:
                await self._release_behavior_flag(task, task_id, attempt, error)
                return None
            except (CancellationScopeNotSupported, CancelledScopeLoop, StepNeverYielded) as error:
                await self._fail_refused_step(task_id, attempt, error)
                return None
            except (
                NonDeterministicReplayError, PayloadTypeMismatch, UpdateHandlerUnavailable, SignalHandlerUnavailable,
                SignalHandlerFailed,
            ) as exc:
                log.exception("workflow update task %s replay failed for run %s", task_id, run_id)
                mismatch: dict[str, Any] = {}
                update_message = f"workflow replay failed before update {update_id!r}: {exc}"
                update_failure_type = type(exc).__name__
                update_stack_trace: str | None = None
                if isinstance(exc, NonDeterministicReplayError) and exc.reason is not None:
                    mismatch["failure_reason"] = exc.reason
                    if exc.history_sequence is not None:
                        mismatch["failure_sequence"] = exc.history_sequence
                    if _signal_handler_raised(exc):
                        update_stack_trace = _signal_handler_stack_trace(exc)
                if isinstance(exc, _FIXED_TEXT_TASK_FAULTS):
                    # Fixed text only; the update ID and binding details are
                    # application-controlled and go in the unscanned trace.
                    update_message = exc.task_failure_message()
                    update_failure_type = exc.task_failure_type
                    update_stack_trace = (
                        _signal_handler_stack_trace(exc) if _signal_handler_raised(exc)
                        else protected_decoder_text(exc) or f"before update {update_id!r}\n" + traceback.format_exc()
                    )
                    mismatch["failure_reason"] = exc.reason
                    if exc.history_sequence is not None:
                        mismatch["failure_sequence"] = exc.history_sequence
                    if isinstance(exc, PayloadTypeMismatch):
                        mismatch["failure_codec_error"] = exc.codec_error
                try:
                    await self._fail_workflow_task(
                        task_id=task_id,
                        lease_owner=self.worker_id,
                        workflow_task_attempt=attempt,
                        message=update_message,
                        failure_type=update_failure_type,
                        stack_trace=update_stack_trace,
                        **mismatch,
                    )
                except Exception as failure_error:
                    log.warning("failed to report update replay failure: %s", failure_error)
                return None
            # An update handler's scope requests go ahead of its
            # complete_update in the same completion (sdk-python#548).
            scope_requests = update_command.scope_requests if isinstance(update_command, CompleteUpdate) else ()
            commands = commands_to_server_commands(
                [*scope_requests, update_command],
                self.task_queue,
                payload_codec=command_codec,
                size_warning=self._payload_size_warning_config(),
                warning_context=self._workflow_payload_warning_context(
                    task,
                    kind="workflow_command",
                    update_name=self._update_name_for_id(history, update_id),
                ),
                external_storage=self.external_storage,
                external_storage_threshold_bytes=self.external_storage_threshold_bytes,
                payload_protection=payload_protection,
            )
            log.info(
                "completing workflow update task %s for update %s with %s",
                task_id,
                update_id,
                ", ".join(command["type"] for command in commands),
            )
            try:
                await self._complete_workflow_task_with_retry(
                    task_id=task_id,
                    attempt=attempt,
                    commands=commands,
                    sticky_cache=self._sticky_cache_claim(task, history, commands),
                    lease_expires_at=task.get("lease_expires_at"),
                    payload_protection=payload_protection,
                )
            except Exception as e:
                if _registration_unknown(e):
                    raise
                log.warning("failed to complete workflow update task %s: %s", task_id, e)
                if _is_storage_admission_error(e) or isinstance(e, WorkflowTaskCompletionTooLarge):
                    return None
                if _should_fail_workflow_task_after_completion_error(e):
                    await self._report_workflow_task_after_completion_error(task_id, attempt, e)
                    return None
            return commands

        loop = asyncio.get_running_loop()

        def execute_local(command: RecordLocalActivity) -> Any:
            future = asyncio.run_coroutine_threadsafe(
                self._execute_local_activity(task, command, payload_codec=command_codec),
                loop,
            )
            return future.result()

        try:
            outcome, history = await self._replay_workflow_claim(
                cls, task, history, start_input, payload_codec=codec, execute_local=execute_local,
                payload_protection=payload_protection,
            )
        except _WorkflowClaimDeferred:
            log.info("workflow task %s released for durable successor work", task_id)
            return None
        except UnsupportedStagedWorkflowPatch as error:
            await self._release_workflow_patch("workflow", task, task_id, attempt, error)
            return None
        except UnsupportedSdkBehaviorFlag as error:
            await self._release_behavior_flag(task, task_id, attempt, error)
            return None
        except ContinueAsNewTargetUnsupported as error:
            log.info("workflow task %s left on its original claim: %s", task_id, error)
            return None
        except LocalActivityExecutionAborted as e:
            log.warning("abandoning workflow task %s before local activity commit: %s", task_id, e)
            return None
        except (_WorkflowClaimRequestFailed, CancellationScopeBudgetExceeded) as e:
            # Not a replay failure, which would block the run until a repair.
            # If this report is lost too, the task's lease ends into a retry.
            log.warning("workflow task %s will be retried: %s: %r", task_id, e, e.__cause__)
            try:
                await self._fail_workflow_task(
                    task_id=task_id, lease_owner=self.worker_id, workflow_task_attempt=attempt,
                    message=str(e), failure_type="WorkflowTaskRequestFailed",
                    failure_reason="workflow_task_request_failed",
                )
            except Exception as fe:
                log.warning("failed to report an unanswered workflow task request: %s", fe)
            return None
        except (CancellationScopeNotSupported, CancelledScopeLoop, StepNeverYielded) as e:
            await self._fail_refused_step(task_id, attempt, e)
            return None
        except AvroNotInstalledError as e:
            log.exception("replay failed: Avro dependency unavailable")
            try:
                await self._fail_workflow_task(
                    task_id=task_id,
                    lease_owner=self.worker_id,
                    workflow_task_attempt=attempt,
                    message=(
                        f"cannot replay workflow history with codec 'avro': {e}. "
                        f"Reinstall durable-workflow with its runtime dependencies."
                    ),
                    failure_type=type(e).__name__,
                    stack_trace=traceback.format_exc(),
                )
            except Exception as fe:
                log.warning("failed to report replay Avro-missing failure: %s", fe)
            return None
        except Exception as e:
            if _resolution_clock_refusal(e):
                # Claim work refused by the resolution clock fence: never a
                # replay failure, which Native would block until repair.
                log.warning("abandoning workflow task %s to its lease after a condition wait resolution clock "
                            "refusal: %s", task_id, e)
                return None
            if isinstance(e, (ServerError, InvalidArgument)):
                # The Server refused a request of this task, for example to open
                # a scope. The run's code is not at fault, so the task is retried.
                log.warning("workflow task %s will be retried: the Server refused a request: %s", task_id, e)
                try:
                    await self._fail_workflow_task(
                        task_id=task_id, lease_owner=self.worker_id, workflow_task_attempt=attempt,
                        message=f"The Server refused a request of this workflow task: {e}",
                        failure_type="WorkflowTaskRequestFailed", stack_trace=traceback.format_exc(),
                        failure_reason="workflow_task_request_failed",
                    )
                except Exception as fe:
                    log.warning("failed to report a refused workflow task request: %s", fe)
                return None
            log.exception("replay failed")
            failure_details: dict[str, Any] = (
                {"failure_reason": e.reason}
                if isinstance(e, WorkflowEntryArgumentsMismatchError)
                or isinstance(e, NonDeterministicReplayError) and e.reason is not None
                else {}
            )
            if isinstance(e, NonDeterministicReplayError) and e.history_sequence is not None:
                failure_details["failure_sequence"] = e.history_sequence
            protected = protected_decoder_text(e)
            message = f"replay failed: {protected or e}"
            failure_type = type(e).__name__
            replay_stack_trace: str | None = (
                None if isinstance(e, NonDeterministicReplayError) else protected or traceback.format_exc()
            )
            if _signal_handler_raised(e):
                # The handler's detail goes only in the bounded stack trace.
                replay_stack_trace = _signal_handler_stack_trace(e)
            if isinstance(e, _FIXED_TEXT_TASK_FAULTS):
                # Fenced task fault: the run waits for a compatible worker.
                # Servers scan the failure type and message for replay-block
                # phrases and would hold the run for repair instead of an
                # ordinary retry (durable-workflow/.github#546). Both are fixed
                # SDK text; type names, field paths and decoder text are
                # application-controlled and stay in the unscanned stack trace.
                message = e.task_failure_message()
                failure_type = e.task_failure_type
                failure_details = {"failure_reason": e.reason}
                if e.history_sequence is not None:
                    failure_details["failure_sequence"] = e.history_sequence
                if isinstance(e, PayloadTypeMismatch):
                    failure_details["failure_codec_error"] = e.codec_error
            try:
                await self._fail_workflow_task(
                    task_id=task_id,
                    lease_owner=self.worker_id,
                    workflow_task_attempt=attempt,
                    message=message,
                    failure_type=failure_type,
                    stack_trace=replay_stack_trace,
                    **failure_details,
                )
            except Exception as fe:
                log.warning("failed to report replay failure: %s", fe)
            return None

        workflow_commands = list(outcome.commands)
        if not self._cooperative_cancellation_supported:
            # Only a worker that advertised timeout_cleanup may send its marker (server#1201).
            workflow_commands = [
                dataclasses.replace(command, interruption=None)
                if isinstance(command, FailWorkflow) and command.interruption is not None else command
                for command in workflow_commands
            ]
        if (not workflow_commands and _condition_input_order.PENDING_INPUT in task
                and outcome.condition_wait_resolution_clock_wait_id is None):
            await self._fail_workflow_task(
                task_id=task_id,
                lease_owner=self.worker_id,
                workflow_task_attempt=attempt,
                message="Workflow task waiting for scheduled history.",
                failure_type="WorkflowTaskWaitingForHistory",
            )
            return None

        if (
            any(isinstance(command, UpsertMemo) for command in workflow_commands)
            and not self._workflow_memo_updates_supported
        ):
            message = (
                "workflow_memo_updates_unavailable: the connected runtime did not advertise "
                "workflow memo update support"
            )
            try:
                await self._fail_workflow_task(
                    task_id=task_id,
                    lease_owner=self.worker_id,
                    workflow_task_attempt=attempt,
                    message=message,
                    failure_type="RuntimeCapabilityUnsupported",
                )
            except Exception as failure_error:
                log.warning("failed to report workflow memo capability failure: %s", failure_error)
            return None

        if (
            any(isinstance(command, SignalExternalWorkflow) for command in workflow_commands)
            and not self._signal_external_workflow_supported
        ):
            # Refuse before submitting: a Server without the command fails the
            # task anyway, and the signal must never be sent outside history.
            message = (
                "signal_external_workflow_unavailable: the connected runtime did not advertise "
                "signal_external_workflow support; run this workflow against a Server that does"
            )
            try:
                await self._fail_workflow_task(
                    task_id=task_id,
                    lease_owner=self.worker_id,
                    workflow_task_attempt=attempt,
                    message=message,
                    failure_type="RuntimeCapabilityUnsupported",
                )
            except Exception as failure_error:
                log.warning("failed to report signal_external_workflow capability failure: %s", failure_error)
            return None

        if (
            any(
                isinstance(command, StartChildWorkflow) and command.workflow_id is not None
                for command in workflow_commands
            )
            and not self._child_workflow_explicit_id_supported
        ):
            # A Server without the capability would start the child under an
            # ID of its own, so refuse before submitting (sdk-python#600).
            message = (
                "child_workflow_explicit_id_unavailable: the connected runtime did not advertise "
                "child_workflow_explicit_id, so a child workflow cannot be given a workflow_id"
            )
            try:
                await self._fail_workflow_task(
                    task_id=task_id,
                    lease_owner=self.worker_id,
                    workflow_task_attempt=attempt,
                    message=message,
                    failure_type="RuntimeCapabilityUnsupported",
                )
            except Exception as failure_error:
                log.warning("failed to report child_workflow_explicit_id capability failure: %s", failure_error)
            return None

        if not self._cooperative_cancellation_supported and any(
            isinstance(command, ScheduleActivity) and command.cancellation_policy is not None
            for command in workflow_commands
        ):
            message = (
                f"activity_cancellation_policy_not_supported: Python worker {self.worker_id} requires "
                "cooperative_cancellation capability, worker protocol 1.20 and a compatible Server/Native backend"
            )
            try:
                await self._fail_workflow_task(
                    task_id=task_id, lease_owner=self.worker_id, workflow_task_attempt=attempt,
                    message=message, failure_type="RuntimeCapabilityUnsupported",
                )
            except Exception as failure_error:
                log.warning("failed to report activity cancellation policy capability failure: %s", failure_error)
            return None

        if not self._cooperative_cancellation_supported and any(
            isinstance(command, StartChildWorkflow) and (
                command.parent_close_policy == "request_cancellation"
                or command.cancellation_policy in ("try_cancel", "wait_cancellation_completed")
            )
            for command in workflow_commands
        ):
            message = (
                f"child_cancellation_policy_not_supported: Python worker {self.worker_id} requires "
                "cooperative_cancellation capability, worker protocol 1.20 and a compatible Server/Native backend"
            )
            try:
                await self._fail_workflow_task(
                    task_id=task_id, lease_owner=self.worker_id, workflow_task_attempt=attempt,
                    message=message, failure_type="RuntimeCapabilityUnsupported",
                )
            except Exception as failure_error:
                log.warning("failed to report child cancellation policy capability failure: %s", failure_error)
            return None

        if not self._workflow_stream_directives_supported and any(
            isinstance(command, RecordSideEffect) and command.workflow_stream is not None
            for command in workflow_commands
        ):
            try:
                await self._fail_workflow_task(
                    task_id=task_id, lease_owner=self.worker_id, workflow_task_attempt=attempt,
                    message=WORKFLOW_STREAM_DIRECTIVES_UNAVAILABLE, failure_type="RuntimeCapabilityUnsupported",
                )
            except Exception as failure_error:
                log.warning("failed to report workflow stream directives capability failure: %s", failure_error)
            return None

        def serialize_commands(source: list[Command]) -> list[dict[str, Any]]:
            return commands_to_server_commands(
                source,
                self.task_queue,
                payload_codec=command_codec,
                size_warning=self._payload_size_warning_config(),
                warning_context=self._workflow_payload_warning_context(
                    task,
                    kind="workflow_command",
                ),
                external_storage=self.external_storage,
                external_storage_threshold_bytes=self.external_storage_threshold_bytes,
                payload_protection=payload_protection,
            )

        try:
            commands = serialize_commands(workflow_commands)
        except ExternalPayloadError as error:
            log.warning("abandoning workflow task %s before commit: %s", task_id, error)
            return None
        except Exception as error:
            last_local = max(
                (index for index, command in enumerate(workflow_commands)
                 if isinstance(command, RecordLocalActivity) and command.outcome is not None),
                default=-1,
            )
            if last_local < 0:
                raise
            commands = serialize_commands([
                *workflow_commands[:last_local + 1],
                FailWorkflow(
                    "workflow command after local activity could not be encoded",
                    exception_type=type(error).__name__,
                    non_retryable=True,
                ),
            ])
        log.info(
            "completing workflow task %s with %d command(s): %s",
            task_id,
            len(commands),
            [c["type"] for c in commands],
        )
        try:
            await self._complete_workflow_task_with_retry(
                task_id=task_id,
                attempt=attempt,
                commands=commands,
                message_stream_cursors=outcome.message_stream_cursors,
                message_stream_waits=outcome.message_stream_waits,
                sticky_cache=self._sticky_cache_claim(task, history, commands),
                lease_expires_at=task.get("lease_expires_at"),
                payload_protection=payload_protection,
                condition_wait_resolution_clock_wait_id=outcome.condition_wait_resolution_clock_wait_id,
            )
        except ContinueAsNewTargetUnsupported as error:
            log.info("workflow task %s left on its original claim: %s", task_id, error)
            return None
        except Exception as e:
            if _registration_unknown(e):
                raise
            if (
                isinstance(e, ServerError)
                and e.status == 409
                and e.reason() == _continue_as_new.PROMOTED_BUILD_UNAVAILABLE
                and isinstance(e.body, dict)
                and e.body.get("retryable") is True
                and e.body.get("request_admitted") is False
                and any(
                    command.get("type") == "continue_as_new" and command.get("target_build") == "promoted"
                    for command in commands
                )
            ):
                log.info("workflow task %s will retry after promoted build admission was refused", task_id)
                await self._report_workflow_task_after_completion_error(
                    task_id, attempt, e, failure_reason=_continue_as_new.PROMOTED_BUILD_UNAVAILABLE,
                )
                return None
            if not commands and _bare_confirmation_refused(e):
                # A Server before server#1424 rule 6 refuses an empty completion
                # that carries a confirmation. Acknowledge the task the way that
                # Server expects; the wait stays open until a later task.
                log.warning(
                    "workflow task %s: the Server refused a condition wait confirmation with no commands "
                    "(it predates bare confirmations, server#1424); reporting waiting for history instead",
                    task_id,
                )
                try:
                    await self._fail_workflow_task(
                        task_id=task_id, lease_owner=self.worker_id, workflow_task_attempt=attempt,
                        message="Workflow task waiting for scheduled history.",
                        failure_type="WorkflowTaskWaitingForHistory",
                    )
                except Exception as report_error:
                    log.warning("failed to report workflow task %s waiting for history: %s", task_id, report_error)
                return None
            if _resolution_clock_refusal(e):
                log.warning("abandoning workflow task %s to its lease after a condition wait resolution clock "
                            "refusal: %s", task_id, e)
                return None
            log.warning("failed to complete workflow task %s: %s", task_id, e)
            if _is_storage_admission_error(e) or isinstance(e, WorkflowTaskCompletionTooLarge):
                return None
            if _should_fail_workflow_task_after_completion_error(e):
                await self._report_workflow_task_after_completion_error(task_id, attempt, e)
                return None
        return commands

    async def _complete_workflow_task_with_retry(
        self,
        *,
        task_id: str,
        attempt: int,
        commands: list[dict[str, Any]],
        message_stream_cursors: list[dict[str, Any]] | None = None,
        message_stream_waits: list[dict[str, Any]] | None = None,
        sticky_cache: dict[str, Any] | None = None,
        lease_expires_at: object = None,
        payload_protection: NamespacePayloadProtection | None = None,
        condition_wait_resolution_clock_wait_id: str | None = None,
    ) -> None:
        try:
            await self._send_workflow_task_completion(
                task_id=task_id,
                attempt=attempt,
                commands=commands,
                message_stream_cursors=message_stream_cursors,
                message_stream_waits=message_stream_waits,
                sticky_cache=sticky_cache,
                lease_expires_at=lease_expires_at,
                payload_protection=payload_protection,
                condition_wait_resolution_clock_wait_id=condition_wait_resolution_clock_wait_id,
            )
        except WorkflowTaskCompletionTooLarge as error:
            if _payload_too_large(error) and await self._refresh_payload_policy(f"workflow task {task_id} completion"):
                # The policy was stale: resend once, re-encoded under it.
                try:
                    await self._send_workflow_task_completion(
                        task_id=task_id,
                        attempt=attempt,
                        commands=commands,
                        message_stream_cursors=message_stream_cursors,
                        message_stream_waits=message_stream_waits,
                        sticky_cache=sticky_cache,
                        lease_expires_at=lease_expires_at,
                        payload_protection=payload_protection,
                        condition_wait_resolution_clock_wait_id=condition_wait_resolution_clock_wait_id,
                    )
                    return
                except WorkflowTaskCompletionTooLarge as still_too_large:
                    error = still_too_large
            await self._fail_run_for_oversized_completion(
                task_id, attempt, error, payload_protection=payload_protection,
            )
            raise error

    async def _fail_run_for_oversized_completion(
        self,
        task_id: str,
        attempt: int,
        error: WorkflowTaskCompletionTooLarge,
        *,
        payload_protection: NamespacePayloadProtection | None = None,
    ) -> None:
        """Fail the run once with a structural-limit failure (.github#228).

        The refused completion is never resent: a replay produces the same
        commands. The same leased task completes with one small
        ``fail_workflow`` command instead, which the Server records with the
        ``structural_limit`` failure category. If that completion also fails,
        the typed error is raised again with the follow-up's error as its
        cause, so the caller never reports a workflow-task failure (``/fail``)
        on this path: the Server would retry the task into the same 413 or
        block replay. A history-transaction budget refusal
        (:class:`WorkflowTaskHistoryLimitExceeded`, a 409) takes this path too.
        """
        message = error.structural_limit_message()
        log.error(
            "workflow task %s completion refused by the server: %s (limit_kind=%s, measured=%s, "
            "limit=%s); failing the run instead of resending it",
            task_id,
            message,
            error.limit_kind,
            error.size,
            error.limit,
        )
        command = FailWorkflow(
            message,
            exception_type=type(error).__name__,
            non_retryable=True,
        ).to_server_command(self.task_queue)
        try:
            await self._send_workflow_task_completion(
                task_id=task_id, attempt=attempt, commands=[command], payload_protection=payload_protection,
            )
        except Exception as fail_error:
            log.warning(
                "failed to record the structural-limit failure for workflow task %s: %s",
                task_id,
                fail_error,
            )
            raise error from fail_error

    async def _send_workflow_task_completion(
        self,
        *,
        task_id: str,
        attempt: int,
        commands: list[dict[str, Any]],
        message_stream_cursors: list[dict[str, Any]] | None = None,
        message_stream_waits: list[dict[str, Any]] | None = None,
        sticky_cache: dict[str, Any] | None = None,
        lease_expires_at: object = None,
        payload_protection: NamespacePayloadProtection | None = None,
        condition_wait_resolution_clock_wait_id: str | None = None,
    ) -> None:
        """Send a workflow-task completion, resending it through Server failures.

        Every resend is the same request: the same task, lease owner, attempt
        and commands, so the Server fences it exactly like the first send. A
        lease or attempt refusal of a resend is never reported as a
        workflow-task failure, so a completion a transient hid stays intact.

        A transient runtime failure (``_transient_runtime_error``, such as
        an HTTP 500 or 503 during a database failover) is resent with the
        shared backoff, honouring a bounded ``Retry-After``, while the task's
        ``lease_expires_at`` still covers the next wait (60 seconds when the
        lease is unknown). Other retryable failures keep the short
        three-attempt budget.
        """
        started = time.monotonic()
        transient_failures = 0
        other_failures = 0
        protected_completion = _ProtectedWorkerCompletion(payload_protection.namespace) if payload_protection else None
        while True:
            try:
                completion_kwargs: dict[str, Any] = {"sticky_cache": sticky_cache} if sticky_cache is not None else {}
                if condition_wait_resolution_clock_wait_id is not None:
                    completion_kwargs["condition_wait_resolution_clock_wait_id"] = (
                        condition_wait_resolution_clock_wait_id
                    )
                if protected_completion is not None:
                    completion_kwargs["_protected_completion"] = protected_completion
                await self.client.complete_workflow_task(
                    task_id=task_id,
                    lease_owner=self.worker_id,
                    workflow_task_attempt=attempt,
                    commands=commands,
                    message_stream_cursors=message_stream_cursors,
                    message_stream_waits=message_stream_waits,
                    **completion_kwargs,
                    **self._workflow_protocol_options(),
                )
                report = _WORKFLOW_TASK_REPORT.get()
                if report is not None:
                    report.completed = True
                return
            except Exception as error:
                if not _should_retry_workflow_task_completion_error(error):
                    raise
                if _outlasted_by_the_lease(error):
                    transient_failures += 1
                    delay = _transient_backoff(transient_failures, error)
                    window = _lease_seconds_left(lease_expires_at)
                    if window is None:
                        window = _UNKNOWN_LEASE_OUTCOME_RETRY_SECONDS - (time.monotonic() - started)
                    if window <= delay:
                        log.error(
                            "workflow task %s completion not delivered after %d transient failures (%s): its "
                            "lease ran out; the Server delivers the task again when the lease expires",
                            task_id, transient_failures, _poll_error_summary(error),
                        )
                        raise
                    log.warning(
                        "workflow task %s completion failed transiently (%s); retrying in %.2f s",
                        task_id, _poll_error_summary(error), delay,
                    )
                else:
                    other_failures += 1
                    if other_failures >= _WORKFLOW_TASK_COMPLETION_MAX_ATTEMPTS:
                        raise
                    delay = _WORKFLOW_TASK_COMPLETION_RETRY_DELAYS[
                        min(other_failures - 1, len(_WORKFLOW_TASK_COMPLETION_RETRY_DELAYS) - 1)
                    ]
                    log.warning(
                        "retrying workflow task %s completion after attempt %d/%d failed: %s",
                        task_id,
                        other_failures,
                        _WORKFLOW_TASK_COMPLETION_MAX_ATTEMPTS,
                        error,
                    )
                await self._sleep_before_retry(delay)

    async def _report_workflow_task_after_completion_error(
        self,
        task_id: str,
        attempt: int,
        error: Exception,
        *,
        failure_reason: str | None = None,
    ) -> None:
        promoted_unavailable = failure_reason == _continue_as_new.PROMOTED_BUILD_UNAVAILABLE
        try:
            await self._fail_workflow_task(
                task_id=task_id,
                lease_owner=self.worker_id,
                workflow_task_attempt=attempt,
                message=(
                    "The promoted build is unavailable for the successor workflow." if promoted_unavailable
                    else f"The Server refused the workflow task's completion: {error}{_refusal_hint(error)}"
                ),
                failure_type="PromotedBuildUnavailable" if promoted_unavailable else "WorkflowTaskCompletionRefused",
                stack_trace=None if promoted_unavailable else traceback.format_exc(),
                failure_reason=failure_reason or WORKFLOW_TASK_COMPLETION_REFUSED,
            )
        except Exception as fail_error:
            log.warning(
                "failed to report workflow task %s completion failure: %s",
                task_id,
                fail_error,
            )

    def _validate_cooperative_activity_handlers(self) -> None:
        if not self._cooperative_cancellation_supported:
            return
        for activity_type, handler in self.activities.items():
            try:
                pickle.dumps((handler, self.interceptors), protocol=pickle.HIGHEST_PROTOCOL)
            except Exception as error:
                raise RuntimeError(
                    f"worker {self.worker_id!r} cannot supervise cooperative activity {activity_type!r}: "
                    "handler and interceptors must be importable and spawn-compatible"
                ) from error

    async def _acknowledge_stopped_remote_activity(self, task: dict[str, Any]) -> None:
        # The callback's processes have ended. Observation
        # binds only this original claim to canonical cancellation metadata.
        task_id = task["task_id"]
        attempt_id = task.get("activity_attempt_id") or task.get("attempt_id", "")
        try:
            status = await self._until_answered(lambda: asyncio.wait_for(self.client.activity_task_status(
                task_id=task_id, activity_attempt_id=attempt_id, lease_owner=self.worker_id,
            ), timeout=5.0), _STOP_CONFIRMATION_SECONDS)
            receipt = status.get("cancellation_acknowledgement") if isinstance(status, Mapping) else None
            if (not isinstance(status, Mapping) or status.get("task_id") != task_id
                    or status.get("activity_attempt_id") != attempt_id or status.get("lease_owner") != self.worker_id
                    or status.get("can_continue") is not False or status.get("cancel_requested") is not True
                    or status.get("heartbeat_recorded") is not False or not isinstance(receipt, Mapping)
                    or receipt.get("callback_state") not in ("unknown", "stopped")):
                return
            for field in ("request_id", "root_request_id", "cleanup_deadline_at", "cancellation_history_event_id"):
                if not isinstance(receipt.get(field), str) or not receipt[field].strip():
                    return
            # The run waits for this confirmation until its cleanup time is over.
            cleanup = datetime.fromisoformat(receipt["cleanup_deadline_at"].replace("Z", "+00:00"))
            reply = await self._until_answered(lambda: asyncio.wait_for(self.client.acknowledge_activity_cancellation(
                task_id=task_id, activity_attempt_id=attempt_id, lease_owner=self.worker_id,
                request_id=receipt["request_id"],
            ), timeout=5.0), (cleanup - datetime.now(timezone.utc)).total_seconds())
            if (not isinstance(reply, Mapping) or reply.get("task_id") != task_id
                    or reply.get("activity_attempt_id") != attempt_id or reply.get("lease_owner") != self.worker_id
                    or reply.get("request_id") != receipt["request_id"] or reply.get("acknowledged") is not True
                    or not isinstance(reply.get("duplicate"), bool) or reply.get("reason") is not None
                    or reply.get("heartbeat_recorded") is not False
                    or not isinstance(reply.get("history_event_id"), str) or not reply["history_event_id"].strip()):
                raise _RemoteActivityExecutionAborted("Server did not prove the original callback-stop receipt")
            log.info("remote activity %s callback stopped for request %s, root %s, deadline %s",
                     task_id, receipt["request_id"], receipt["root_request_id"], receipt["cleanup_deadline_at"])
        except Exception as error:
            log.warning("remote activity %s stopped but its cancellation receipt failed: %s", task_id, error)

    async def _until_answered(self, request: Callable[[], Awaitable[Any]], seconds: float) -> Any:
        """Repeat ``request`` for ``seconds`` while the Server gives no usable answer.

        A worker that stops asks once.
        """
        deadline, delay = time.monotonic() + seconds, 0.5
        while True:
            try:
                return await request()
            except Exception as error:
                if (not _unanswered(error) or self._local_activity_shutdown.is_set()
                        or time.monotonic() + delay >= deadline):
                    raise
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._local_activity_shutdown.wait(), timeout=delay)
            delay = min(delay * 2, 5.0)

    async def _assert_remote_activity_claim(self, task: dict[str, Any]) -> datetime:
        """Confirm the claim, and return when it ends if nothing renews it."""
        try:
            if self._local_activity_shutdown.is_set():
                raise _RemoteActivityExecutionAborted("worker shutdown abandoned its remote activity claim")
            reply = await self.client.activity_task_status(
                task_id=task["task_id"],
                activity_attempt_id=task.get("activity_attempt_id") or task.get("attempt_id", ""),
                lease_owner=self.worker_id,
            )
            if (not isinstance(reply, Mapping)
                    or reply.get("task_id") != task["task_id"]
                    or reply.get("activity_attempt_id") != (
                        task.get("activity_attempt_id") or task.get("attempt_id", ""))
                    or reply.get("lease_owner") != self.worker_id
                    or reply.get("can_continue") is not True
                    or reply.get("cancel_requested") is not False
                    or reply.get("heartbeat_recorded") is not False
                    or reply.get("reason") is not None):
                raise _RemoteActivityExecutionAborted("remote activity observation refused its ownership fence")
            bounds = [reply.get("lease_expires_at")]
            deadlines = reply.get("deadlines")
            if deadlines is not None:
                if not isinstance(deadlines, Mapping):
                    raise _RemoteActivityExecutionAborted("remote activity observation returned invalid deadlines")
                bounds.extend(deadlines[kind] for kind in ("heartbeat", "start_to_close", "schedule_to_close")
                              if deadlines.get(kind) is not None)
            session = reply.get("worker_session")
            if session is not None:
                if (not isinstance(session, Mapping) or session.get("status") != "active"
                        or session.get("lease_owner") != self.worker_id):
                    raise _RemoteActivityExecutionAborted("remote activity observation lost its worker session")
                bounds.extend([session.get("lease_expires_at"), session.get("ttl_expires_at")])
            deadlines_at = []
            for bound in bounds:
                if not isinstance(bound, str) or "T" not in bound:
                    raise _RemoteActivityExecutionAborted("remote activity observation returned an invalid deadline")
                deadline = datetime.fromisoformat(bound.replace("Z", "+00:00"))
                if deadline.tzinfo is None or deadline <= datetime.now(timezone.utc):
                    raise _RemoteActivityExecutionAborted("remote activity ownership or execution deadline elapsed")
                deadlines_at.append(deadline)
            if self._local_activity_shutdown.is_set():
                raise _RemoteActivityExecutionAborted("worker shutdown abandoned its remote activity claim")
            return min(deadlines_at)
        except _RemoteActivityExecutionAborted:
            raise
        except Exception as error:
            if _unanswered(error):
                raise _RemoteActivityClaimUnanswered("the Server didn't confirm the claim before it ended") from error
            raise _RemoteActivityExecutionAborted("remote activity ownership observation failed") from error

    async def _execute_cooperative_remote_callable(
        self, task: dict[str, Any], handler: Callable[..., Any], args: tuple[Any, ...], info: ActivityInfo,
    ) -> Any:
        claimed_until: datetime | None = None
        with contextlib.suppress(KeyError, TypeError, ValueError, AttributeError):
            granted = datetime.fromisoformat(task["lease_expires_at"].replace("Z", "+00:00"))
            claimed_until = granted if granted.tzinfo is not None else None
        unanswered_since: float | None = None

        async def confirm_claim() -> None:
            # An outage of the Server says nothing about the claim, which holds
            # until the last confirmed lease or deadline ends.
            nonlocal claimed_until, unanswered_since
            try:
                claimed_until = await self._assert_remote_activity_claim(task)
            except _RemoteActivityClaimUnanswered as error:
                if (self._local_activity_shutdown.is_set() or claimed_until is None
                        or claimed_until <= datetime.now(timezone.utc)):
                    raise
                if unanswered_since is None:
                    unanswered_since = time.monotonic()
                    log.warning("the Server doesn't answer for remote activity %s, which goes on while its claim "
                                "lasts, until %s: %s", info.task_id, claimed_until.isoformat(), error.__cause__)
            else:
                if unanswered_since is not None:
                    log.info("the Server answers for remote activity %s again after %.0f s",
                             info.task_id, time.monotonic() - unanswered_since)
                    unanswered_since = None

        async def send_heartbeat(details: dict[str, Any] | None) -> None:
            await confirm_claim()
            try:
                reply = await asyncio.wait_for(self.client.heartbeat_activity_task(
                    task_id=info.task_id, activity_attempt_id=info.activity_attempt_id,
                    lease_owner=self.worker_id, details=details,
                ), timeout=5.0)
                if (not isinstance(reply, Mapping) or reply.get("task_id") != info.task_id
                        or reply.get("activity_attempt_id") != info.activity_attempt_id
                        or reply.get("lease_owner") != self.worker_id or reply.get("can_continue") is not True
                        or reply.get("cancel_requested") is not False):
                    raise _RemoteActivityExecutionAborted("remote activity heartbeat lost its ownership fence")
            except Exception as error:
                if not _unanswered(error):
                    raise _RemoteActivityExecutionAborted("remote activity user heartbeat failed") from error
                log.warning("a heartbeat of remote activity %s was lost: %s", info.task_id, error)
            await confirm_claim()

        async def observe_ownership() -> None:
            while True:
                await asyncio.sleep(1.0)
                await confirm_claim()

        await confirm_claim()
        callback = SupervisedCallback(CallbackInvocation(
            handler, args, info, task, self.interceptors, namespace=getattr(self.client, "namespace", None),
            observability_supported=self._observability_claim(task, "activity"), remote=True,
        ), readiness_timeout=self.activity_spawn_timeout)
        self._remote_activity_processes.add(callback)
        claim = current_activity_authority.get()
        if claim is not None:
            claim.track(callback)
        invocation: asyncio.Task[Any] | None = None
        starting: asyncio.Task[None] | None = None
        abandoned = False
        observation = asyncio.create_task(observe_ownership())
        shutdown = asyncio.create_task(self._local_activity_shutdown.wait())
        try:
            # A slow start on a busy host still yields to claim loss and shutdown.
            starting = asyncio.create_task(callback.start())
            done, _ = await asyncio.wait([starting, observation, shutdown], return_when=asyncio.FIRST_COMPLETED)
            if starting not in done:
                starting.cancel()
                await asyncio.gather(starting, return_exceptions=True)
                if shutdown in done:
                    raise _RemoteActivityExecutionAborted("worker shutdown abandoned its remote activity claim")
                await observation
                raise _RemoteActivityExecutionAborted("remote ownership observer stopped without a response")
            await starting
            invocation = asyncio.create_task(callback.result(send_heartbeat))
            done, _ = await asyncio.wait([invocation, observation, shutdown], return_when=asyncio.FIRST_COMPLETED)
            if shutdown in done:
                raise _RemoteActivityExecutionAborted("worker shutdown abandoned its remote activity claim")
            if observation in done:
                await observation
                raise _RemoteActivityExecutionAborted("remote ownership observer stopped without a response")
            try:
                outcome = await invocation
            except CallbackProcessLost as error:
                raise _RemoteActivityExecutionAborted("remote callback supervisor lost stop authority") from error
            await confirm_claim()
            if outcome.failure is not None:
                raise _RemoteActivityApplicationFailure(outcome.failure)
            return outcome.value
        except (CallbackProcessLost, _RemoteActivityExecutionAborted, asyncio.CancelledError):
            abandoned = True
            raise
        finally:
            backgrounds = [background for background in (starting, invocation, observation, shutdown)
                           if background is not None]
            for background in backgrounds:
                if not background.done():
                    background.cancel()
            await asyncio.gather(*backgrounds, return_exceptions=True)
            try:
                if not callback.stopped:
                    await callback.stop()
            except Exception as error:
                log.warning("remote activity %s callback stop remains unconfirmed: %s", info.task_id, error)
            if callback.stopped:
                self._remote_activity_processes.discard(callback)
                if abandoned:
                    await self._acknowledge_stopped_remote_activity(task)
                else:
                    self._returned_remote_callbacks[info.activity_attempt_id] = False
            else:
                # An unconfirmed callback keeps its slot and reports nothing
                # until its processes have ended.
                async def acknowledge() -> None:
                    await self._acknowledge_stopped_remote_activity(task)

                release_when_stopped(self._remote_activity_processes, callback, acknowledge)

    @_protected_diagnostics_scope
    async def _run_activity_task(self, task: dict[str, Any]) -> str:
        attempt_id = task.get("activity_attempt_id") or task.get("attempt_id", "")
        try:
            status = await self._run_claimed_activity_task(task)
        finally:
            refused = self._returned_remote_callbacks.pop(attempt_id, None)
        if refused or (refused is False and status == "claim_aborted"):
            # The callback returned without having noticed the cancellation of
            # its attempt. The Server drops its outcome and holds the run's
            # cancellation until it knows that the callback has stopped.
            await self._acknowledge_stopped_remote_activity(task)
        return status

    async def _run_claimed_activity_task(self, task: dict[str, Any]) -> str:
        authority = current_activity_authority.get()
        if authority is None and not activity_lease_renewal_supported(self.client):
            return await self._run_activity_task_body(task)
        if authority is None or not authority.matches(
            self.client, self.client.namespace, task, self.worker_id, self.task_queue,
        ):
            log.warning("activity task %s has no original lease authority", task.get("task_id"))
            return "claim_aborted"
        try:
            return await authority.run(lambda: self._run_activity_task_body(task))
        except ActivityWorkerLost as error:
            if error.reason == ACTIVITY_LEASE_RENEWAL_EXHAUSTED:
                return await self._fail_unrenewable_activity_claim(task, authority, error)
            log.warning("activity claim abandoned: %s", error)
            return "claim_aborted"

    async def _fail_unrenewable_activity_claim(self, task: dict[str, Any], authority: ActivityLeaseAuthority,
                                               error: ActivityWorkerLost) -> str:
        """Release, never silently drop, a claim whose lease could not be renewed.

        Renewal kept failing transiently until only the release reserve of the
        lease was left (sdk-php#445). The release is sent only after every
        execution of the claim is confirmed stopped inside the lease. A Python
        thread cannot be killed: it is asked to stop (its next heartbeat raises
        ``ActivityWorkerLost``) and awaited until the first half of the reserve
        is used. If it is still running, nothing is sent and the Server settles
        the claim at lease expiry, so two executions never overlap.
        """
        task_id = str(task["task_id"])
        attempt_id = task.get("activity_attempt_id") or task.get("attempt_id", "")
        stop_deadline = authority.lease_until - authority.report_reserve() / 2
        if not await authority.confirm_stopped(stop_deadline):
            log.warning("activity claim %s not released: its execution did not stop before the lease deadline; "
                        "the Server settles it when the lease expires (%s)", task_id, error.reason)
            return "claim_aborted"
        window = authority.lease_until - time.monotonic()
        # The authority fences its own publications once lost. This release is
        # the deliberate exception, bounded by the lease that is still left.
        fence = current_activity_authority.set(None)
        try:
            released = await release_worker_lost(
                self.client, task_id=task_id, activity_attempt_id=attempt_id, lease_owner=self.worker_id,
                cause=error.reason, timeout=window,
            )
        finally:
            current_activity_authority.reset(fence)
        if not released:
            return "claim_aborted"
        log.warning("activity claim %s released as worker_lost: %s", task_id, error.reason)
        return "failed"

    async def _release_unready_remote_activity(self, task_id: str, attempt_id: str,
                                               error: CallbackSpawnTimeout) -> str:
        # The callback never reported readiness, and its supervisor (which
        # reaps the callback) was joined before this error was raised, so
        # nothing of this attempt still runs. Release the claim as a
        # retryable worker condition, not an activity failure.
        log.warning("remote activity %s did not start: %s", task_id, error)
        released = await release_worker_lost(
            self.client, task_id=task_id, activity_attempt_id=attempt_id, lease_owner=self.worker_id,
            cause=ACTIVITY_SPAWN_READINESS_TIMEOUT, timeout=5.0,
            message=f"activity worker released the claim: {error}",
        )
        return "failed" if released else "claim_aborted"

    async def _run_activity_task_body(self, task: dict[str, Any]) -> str:
        self._track_worker_session_from_task(task)
        task_id: str = task["task_id"]
        attempt_id: str = task.get("activity_attempt_id") or task.get("attempt_id", "")
        activity_type: str = task.get("activity_type", "")
        attempt_number: int = task.get("attempt_number", 1)
        decoded = await self._decode_activity_arguments(task)
        if decoded is None:
            return "decode_error"
        result_codec, args, payload_protection = decoded

        fn = self.activities.get(activity_type)
        if fn is None:
            await self._report_activity_task_failure(
                task_id, attempt_id, "unknown activity type", message=f"no activity registered for {activity_type!r}",
            )
            return "no_handler"

        act_ctx = ActivityContext(
            info=ActivityInfo(
                task_id=task_id,
                activity_type=activity_type,
                activity_attempt_id=attempt_id,
                attempt_number=attempt_number,
                task_queue=self.task_queue,
                worker_id=self.worker_id,
                task_metadata=task,
                task_namespace=getattr(self.client, "namespace", None),
            ),
            client=self.client,
        )
        _set_context(act_ctx)
        try:
            try:
                result = await self._invoke_remote_activity(task, activity_type, fn, args, act_ctx.info)
            finally:
                # A caught heartbeat refusal cannot restore outcome authority,
                # including when user code subsequently raises another error.
                act_ctx._raise_if_cannot_continue()
        except ActivityWorkerLost as error:
            log.warning("activity %s cannot continue after heartbeat: %s", task_id, error.reason)
            return "claim_aborted"
        except _RemoteActivityExecutionAborted as error:
            log.warning("remote activity %s claim abandoned: %s", task_id, error)
            return "claim_aborted"
        except CallbackSpawnTimeout as error:
            return await self._release_unready_remote_activity(task_id, attempt_id, error)
        except CallbackProcessLost as error:
            log.warning("remote activity %s supervision failed: %s", task_id, error)
            return "claim_aborted"
        except _RemoteActivityApplicationFailure as error:
            failure = error.failure
            reported: dict[str, Any] = {}
            if not failure.cancelled:
                details = self._activity_failure_details(
                    _UNENCODABLE_FAILURE_DETAILS if failure.details_unencodable else failure.details,
                )
                if details is not None:
                    reported["details"] = details
                reported["causes"] = bounded_failure_causes(failure.causes, self._failure_cause_bounds)
            await self._report_activity_task_failure(
                task_id, attempt_id, "remote activity failure",
                message="activity cancelled" if failure.cancelled else failure.message,
                failure_type=failure.failure_type, failure_class=failure.failure_class,
                failure_code=failure.failure_code, stack_trace=failure.stack_trace,
                non_retryable=failure.non_retryable or failure.cancelled, **reported,
            )
            return self._remote_activity_failure_status(failure)
        except ActivityCancelled:
            log.info("activity %s cancelled via heartbeat", task_id)
            await self._report_activity_task_failure(
                task_id, attempt_id, "activity cancellation", message="activity cancelled",
                failure_type="ActivityCancelled", failure_class=_exception_class_name(ActivityCancelled),
                non_retryable=True,
            )
            return "cancelled"
        except Exception as e:
            return await self._handle_activity_exception(task_id, attempt_id, e)
        finally:
            _set_context(None)

        result = to_payload_value(result)
        completion_options = self._external_storage_completion_kwargs()
        protected_completion = None
        if payload_protection is not None:
            log.info("completing activity task %s (%s)", task_id, activity_type)
            protected_completion = _ProtectedWorkerCompletion(payload_protection.namespace)
            completion_options["_protected_completion"] = protected_completion
        else:
            log.info("completing activity task %s (%s) -> %r", task_id, activity_type, result)
        try:
            await self._deliver_activity_outcome(
                task_id, attempt_id, "completed", lambda: self.client.complete_activity_task(
                    task_id=task_id,
                    activity_attempt_id=attempt_id,
                    lease_owner=self.worker_id,
                    result=result,
                    codec=result_codec,
                    activity_name=activity_type,
                    **completion_options,
                ),
                protected_completion=protected_completion,
            )
        except Exception as e:
            kept = _run_closed_completion_kept(e)
            if kept is True:
                # The run left this activity running under the abandon policy:
                # its outcome closed it, and nothing is appended to the run.
                log.info(
                    "activity task %s completed; its workflow run closed, so the outcome is not recorded on the run",
                    task_id,
                )
                return "completed"
            if kept is False:
                # The run's close cancelled this activity: the outcome is
                # dropped, and the refusal is final, never retried.
                log.warning(
                    "activity task %s outcome not recorded: its workflow run closed and cancelled the activity",
                    task_id,
                )
                return "claim_aborted"
            too_large = _activity_result_too_large_message(e)
            if too_large is not None:
                # The result cannot be delivered under the Server's current
                # policy (still too large after rediscovery, no external
                # storage, or over the upload limit). Report it as a
                # non-retryable failure, as PHP and Rust do, instead of
                # letting the attempt expire silently.
                log.error("activity task %s result is too large to deliver: %s", task_id, too_large)
                await self._report_activity_task_failure(
                    task_id, attempt_id, "oversized activity result", message=too_large,
                    failure_type=ACTIVITY_RESULT_TOO_LARGE, failure_class=ACTIVITY_RESULT_TOO_LARGE,
                    non_retryable=True,
                )
                return "failed_non_retryable"
            log.warning("failed to complete activity task %s: %s", task_id, e)
            return "complete_error"
        return "completed"

    async def _handle_activity_exception(self, task_id: str, attempt_id: str, error: Exception) -> str:
        if _is_storage_admission_error(error):
            raise error
        classification = classify_activity_failure(error)
        non_retryable = classification.non_retryable
        claim = _current_activity_claim.get() or {}
        log.error(
            "activity %s failed in attempt %s (%s)", claim.get("activity_type", task_id),
            claim.get("attempt_number", "?"),
            "non-retryable" if non_retryable else "it runs again if its retry policy allows it",
            exc_info=(type(error), error, _from_application(error.__traceback__)),
        )
        failure: dict[str, Any] = {}
        details = self._activity_failure_details(classification.details)
        if details is not None:
            failure["details"] = details
        if classification.classified:
            failure["non_retryable"] = non_retryable
        # The portable type, message and details come from the innermost
        # classified layer. The raised class, code and full chained stack stay
        # language-local diagnostics.
        await self._report_activity_task_failure(
            task_id, attempt_id, "activity failure", message=exception_message(classification.source),
            failure_type=classification.failure_type,
            failure_class=_exception_class_name(error), failure_code=_exception_code(error),
            stack_trace=failure_stack_trace(error),
            causes=bounded_failure_causes(failure_cause_candidates(classification.source), self._failure_cause_bounds),
            **failure,
        )
        return "failed_non_retryable" if non_retryable else "failed"

    def _activity_failure_details(self, details: Any) -> Any:
        if details is None:
            return None
        if getattr(self.client, "_payload_protection", None) is not None:
            # Failure details have no protected carrier. Report the failure
            # itself rather than letting the refusal drop the whole report.
            log.warning("activity failure details omitted: the namespace requires payload protection")
            return None
        if details is _UNENCODABLE_FAILURE_DETAILS:
            return details
        try:
            return to_payload_value(details)
        except Exception:
            # Optional details never cost the failure itself. A value that
            # cannot even be converted (for example a cycle) is reported as
            # unencodable, so the request omits it and records the omission.
            log.warning("activity failure details could not be converted; reporting the failure without them")
            return _UNENCODABLE_FAILURE_DETAILS

    async def _decode_activity_arguments(
        self, task: dict[str, Any],
    ) -> tuple[str, list[Any], NamespacePayloadProtection | None] | None:
        task_id: str = task["task_id"]
        attempt_id: str = task.get("activity_attempt_id") or task.get("attempt_id", "")
        codec = task.get("payload_codec")
        try:
            payload_protection = self._task_payload_protection(task)
            if payload_protection is not None and (
                task.get("local_activity") is True or task.get("execution_mode") not in (None, "remote")
                or task.get("workflow_type") == "dw.standalone_activity"
                or task.get("last_heartbeat_details") is not None
            ):
                raise PayloadProtectionError("payload_envelope_unsupported")
            codec = _validate_payload_codec(codec)
            args = serializer.decode_envelope(
                task.get("arguments"), codec=codec, external_storage=self.external_storage,
                external_storage_cache=self.external_storage_cache,
                protection=payload_protection.bind("activity_input") if payload_protection else None,
            ) or []
        except AvroNotInstalledError as error:
            log.exception("activity %s arguments Avro decode failed (avro dependency unavailable)", task_id)
            await self._report_activity_task_failure(
                task_id, attempt_id, "Avro-missing activity decode failure",
                message=(f"cannot decode activity arguments with codec 'avro': {error}. "
                         "Reinstall durable-workflow with its runtime dependencies."),
                failure_type=type(error).__name__, failure_class=_exception_class_name(error),
                failure_code=_exception_code(error), stack_trace=traceback.format_exc(), non_retryable=True,
            )
            return None
        except (ValueError, TypeError) as error:
            log.exception("activity %s arguments decode failed (codec=%r)", task_id, codec)
            message = (f"cannot decode activity arguments with codec {codec!r}: {error}. "
                       "Verify the argument bytes match the declared codec and writer schema.")
            stack_trace = traceback.format_exc()
            if diagnostics_protected():
                # Codec text and tracebacks can quote decrypted plaintext. Keep
                # the error type and a protection error's fixed code only.
                code = f" ({error})" if isinstance(error, PayloadProtectionError) else ""
                message = (f"cannot decode protected activity arguments with codec {codec!r}: "
                           f"{type(error).__name__}{code}; the protected value is not shown")
                stack_trace = message
            await self._report_activity_task_failure(
                task_id, attempt_id, "activity decode failure",
                message=message,
                failure_type=type(error).__name__, failure_class=_exception_class_name(error),
                failure_code=_exception_code(error), stack_trace=stack_trace, non_retryable=True,
            )
            return None
        return codec, args if isinstance(args, list) else [args], payload_protection

    def _activity_outcome_window(self, task_id: str) -> float | None:
        """Seconds of lease left for publishing this attempt's outcome, if known."""
        authority = current_activity_authority.get()
        if authority is not None and authority.task_id == task_id:
            try:
                return authority.remaining()
            except ActivityWorkerLost:
                return 0.0
        claim = _current_activity_claim.get()
        expires = claim.get("lease_expires_at") if claim is not None and claim.get("task_id") == task_id else None
        return _lease_seconds_left(expires)

    async def _deliver_activity_outcome(self, task_id: str, attempt_id: str, outcome: str,
                                        publish: Callable[[], Awaitable[Any]], *,
                                        protected_completion: _ProtectedWorkerCompletion | None = None) -> None:
        """Publish an activity outcome, repeating it through transients while the lease lasts.

        A transient never turns the outcome into another one. A resend answered
        as a duplicate of this worker's own recorded outcome counts as
        delivered. Once the lease cannot cover another attempt the last
        failure is logged as an error and raised; the Server then settles the
        attempt at lease expiry, and the result is never dropped silently.
        """
        failures = 0
        started = time.monotonic()
        policy_refreshed = False
        while True:
            try:
                await self._publish_activity_outcome(attempt_id, started, publish)
                self._pending_reports.pop(attempt_id, None)
                return
            except Exception as error:
                if _payload_too_large(error) and not policy_refreshed:
                    # The request was refused before it was processed. A
                    # cached payload policy may be stale (the Server lowered
                    # its limit): rediscover it and resend once, re-encoded.
                    policy_refreshed = True
                    if await self._refresh_payload_policy(
                        f"activity task {task_id} {outcome}", lambda: self._activity_outcome_window(task_id),
                    ):
                        if protected_completion is not None:
                            protected_completion.payloads.clear()
                        continue
                    raise
                # The client's own transport retry can resend too, so this
                # holds on the first round as well.
                if outcome == "completed" and _committed_own_activity_completion(
                    error, task_id, attempt_id, self.worker_id,
                ):
                    self._pending_reports.pop(attempt_id, None)
                    log.info("activity task %s: the Server had already committed this worker's completion "
                             "(resend answered 409 stale_attempt)", task_id)
                    return
                if _closed_activity_attempt(error, attempt_id):
                    # Not provably this worker's outcome: report the closed attempt as it is.
                    self._pending_reports.pop(attempt_id, None)
                    if attempt_id in self._returned_remote_callbacks:
                        self._returned_remote_callbacks[attempt_id] = True
                    log.warning("activity task %s %s outcome resend found the attempt already closed: %s",
                                task_id, outcome, _poll_error_summary(error))
                    raise
                if not _outlasted_by_the_lease(error):
                    self._pending_reports.pop(attempt_id, None)
                    raise
                failures += 1
                delay = _transient_backoff(failures, error)
                window = self._activity_outcome_window(task_id)
                if window is None:
                    window = _UNKNOWN_LEASE_OUTCOME_RETRY_SECONDS - (time.monotonic() - started)
                summary = _poll_error_summary(error)
                if window <= delay:
                    log.error("activity task %s %s outcome not delivered after %d transient failures (%s): "
                              "its lease ran out; the Server settles the attempt when the lease expires",
                              task_id, outcome, failures, summary)
                    raise
                log.warning("activity task %s %s outcome failed transiently (%s); retrying in %.2f s",
                            task_id, outcome, summary, delay)
                await self._sleep_before_retry(delay)

    async def _publish_activity_outcome(self, attempt_id: str, started: float,
                                        publish: Callable[[], Awaitable[Any]]) -> None:
        """Send one report. A stopping worker gives a finished activity time for it."""
        _, failure = self._pending_reports.get(attempt_id, (started, "the Server did not answer"))
        self._pending_reports[attempt_id] = (started, failure)
        request = asyncio.ensure_future(publish())
        stopping = asyncio.ensure_future(self._stop.wait())
        try:
            await asyncio.wait({request, stopping}, return_when=asyncio.FIRST_COMPLETED)
            if not request.done():
                await asyncio.wait({request}, timeout=_STOPPING_REQUEST_SECONDS)
            if not request.done():
                raise httpx.ReadTimeout("the Server did not answer while the worker stops")
            request.result()
        except Exception as error:
            silent = isinstance(error, httpx.TimeoutException)
            self._pending_reports[attempt_id] = (
                started, "the Server did not answer" if silent else _poll_error_summary(error))
            raise
        finally:
            for waiting in (request, stopping):
                if not waiting.done():
                    waiting.cancel()
            await asyncio.gather(request, stopping, return_exceptions=True)

    def _report_grace(self) -> float:
        """Seconds that a stopping worker still waits for the reports of finished activities."""
        now = time.monotonic()
        ends = [started + _REPORT_GRACE_SECONDS for started, _ in self._pending_reports.values()]
        return max(ends, default=now) - now

    def _name_activities_after_drain(self) -> None:
        for attempt_id, activity in self._running_activities.items():
            if attempt_id not in self._pending_reports:
                log.warning("the shutdown time is over and %s still runs; it is stopped, and it runs again if its "
                            "retry policy allows it", activity)

    def _undelivered(self, attempt_id: str, activity: str) -> None:
        _, failure = self._pending_reports.pop(attempt_id)
        message = (f"the worker stopped before the Server took the outcome of {activity}: {failure}. The activity has "
                   "finished, and it runs again if its retry policy allows it")
        log.error("%s", message)
        self._undelivered_reports.append(message)

    def _raise_undelivered(self, cause: Exception | None) -> None:
        """A lost outcome matters more than what else went wrong while the worker stopped."""
        if self._undelivered_reports:
            raise RuntimeError("; ".join(self._undelivered_reports)) from cause

    async def _rediscover_cluster_info(self, context: str, window: Callable[[], float | None] | None) -> None:
        """Read cluster info again, raising the discovery error if retries end."""
        failures = 0
        started = time.monotonic()
        while True:
            try:
                await self.client.get_cluster_info()
                return
            except Exception as error:
                if not _transient_discovery_error(error) or self._stop.is_set():
                    log.warning("%s: payload policy rediscovery failed: %s", context, _poll_error_summary(error))
                    raise
                failures += 1
                delay = _transient_retry_delay(failures)
                left = window() if window is not None else None
                if left is None:
                    left = _UNKNOWN_LEASE_OUTCOME_RETRY_SECONDS - (time.monotonic() - started)
                if left <= delay:
                    log.exception("%s: payload policy rediscovery failed %d times (%s) and no time is left",
                                  context, failures, _poll_error_summary(error))
                    raise
                log.warning("%s: payload policy rediscovery failed transiently (%s); retrying in %.2f s",
                            context, _poll_error_summary(error), delay)
                await asyncio.sleep(delay)

    async def _refresh_payload_policy(self, context: str,
                                      window: Callable[[], float | None] | None = None) -> bool:
        """Rediscover the payload policy after a ``413 payload_too_large``.

        Returns whether the policy changed, so a re-encoded resend could fit.
        Discovery outages are retried with the shared backoff while ``window``
        (seconds left, ``None`` when unknown) allows; the held discovery is
        replaced only by a successful read. A discovery error propagates so
        callers do not record a permanent size failure on an unknown policy.
        """
        client = self.client
        before = getattr(client, "_payload_policy_snapshot", lambda: None)()
        await self._rediscover_cluster_info(context, window)
        forget = getattr(client, "_forget_payload_policy", None)
        if forget is not None:
            forget()
        after = await client._payload_policy_resolved_snapshot() if hasattr(
            client, "_payload_policy_resolved_snapshot") else None
        changed = after != before
        log.warning("%s refused as payload_too_large; payload policy %s (%s -> %s)%s",
                    context, "changed" if changed else "unchanged", before, after,
                    "; resending once re-encoded" if changed else "")
        return changed

    async def _report_activity_task_failure(self, task_id: str, attempt_id: str, context: str, *,
                                            causes: list[dict[str, str]] | None = None, **failure: Any) -> None:
        def publish(listed: list[dict[str, str]] | None) -> Callable[[], Awaitable[Any]]:
            report: dict[str, Any] = {**failure, "causes": listed} if listed else failure
            return lambda: self.client.fail_activity_task(
                task_id=task_id, activity_attempt_id=attempt_id, lease_owner=self.worker_id, **report,
            )

        try:
            try:
                await self._deliver_activity_outcome(task_id, attempt_id, "failed", publish(causes))
            except ActivityFailureCausesRefused as refusal:
                if not causes:
                    raise
                # Server recorded nothing. Retry classification never depends
                # on causes, so the same failure is reported once without them.
                if refusal.reason() == ACTIVITY_FAILURE_CAUSES_INVALID:
                    log.error("activity task %s: Server refused the failure causes (rule %s at %s), a bug in "
                              "this worker's encoding; reporting the failure without causes",
                              task_id, refusal.rule, refusal.path)
                else:
                    log.warning("activity task %s: no cause reader is registered for the workflow; "
                                "reporting the failure without causes", task_id)
                await self._deliver_activity_outcome(task_id, attempt_id, "failed", publish(None))
        except Exception as error:
            if _run_closed_refusal(error):
                log.info("%s for activity task %s not recorded: its workflow run closed", context, task_id)
                return
            log.warning("failed to report %s: %s", context, error)

    async def _invoke_remote_activity(self, task: dict[str, Any], activity_type: str,
                                      fn: Callable[..., Any], args: list[Any], info: ActivityInfo) -> Any:
        if self._cooperative_cancellation_supported:
            return await self._execute_cooperative_remote_callable(task, fn, tuple(args), info)
        claim = current_activity_authority.get()
        if claim is not None and not inspect.iscoroutinefunction(fn):
            # A worker_lost release must wait until this thread has stopped.
            fn = claim.guard_thread(fn)
        return await self._execute_activity_callable(
            task, activity_type, tuple(args), fn, run_sync_in_thread=True, remote=True,
        )

    @staticmethod
    def _remote_activity_failure_status(failure: CallbackFailure) -> str:
        if failure.cancelled:
            return "cancelled"
        if failure.non_retryable:
            return "failed_non_retryable"
        return "failed"

    async def _execute_activity_callable(
        self,
        task: dict[str, Any],
        activity_type: str,
        args: tuple[Any, ...],
        fn: Callable[..., Any],
        *, run_sync_in_thread: bool = False, remote: bool = False,
    ) -> Any:
        context = ActivityInterceptorContext(
            worker_id=self.worker_id,
            task_queue=self.task_queue,
            task=task,
            activity_type=activity_type,
            args=args,
            namespace=getattr(self.client, "namespace", None),
            observability_supported=remote and self._observability_claim(task, "activity"),
            remote=remote,
        )

        async def call_activity(ctx: ActivityInterceptorContext) -> Any:
            if run_sync_in_thread and not inspect.iscoroutinefunction(fn):
                if remote:
                    await self._remote_activity_thread_slots.acquire()
                    if self._remote_activity_executor is None:
                        self._remote_activity_executor = ThreadPoolExecutor(
                            max_workers=self.max_concurrent_activity_tasks, thread_name_prefix="dw-remote-activity",
                        )
                    owner_loop = asyncio.get_running_loop()
                    try:
                        future = self._remote_activity_executor.submit(contextvars.copy_context().run, fn, *ctx.args)
                    except BaseException:
                        self._remote_activity_thread_slots.release()
                        raise
                    self._remote_activity_threads.add(future)

                    def thread_finished(completed: Future[Any]) -> None:
                        def release_capacity() -> None:
                            self._remote_activity_threads.discard(completed)
                            self._remote_activity_thread_slots.release()
                        with contextlib.suppress(RuntimeError):
                            owner_loop.call_soon_threadsafe(release_capacity)

                    # Cancellation of the await cannot release a running thread's
                    # slot. Only actual completion or cancellation before start can.
                    future.add_done_callback(thread_finished)
                    result = await asyncio.wrap_future(future)
                else:
                    if self._local_activity_executor is None:
                        # Replay threads wait for local results, so sharing their pool can deadlock.
                        self._local_activity_executor = ThreadPoolExecutor(
                            max_workers=self.max_concurrent_workflow_tasks, thread_name_prefix="dw-local-activity",
                        )
                    result = await asyncio.get_running_loop().run_in_executor(
                        self._local_activity_executor, contextvars.copy_context().run, fn, *ctx.args,
                    )
            else:
                result = fn(*ctx.args)
            if asyncio.iscoroutine(result):
                return await result
            return result

        handler = call_activity
        for interceptor in reversed(self.interceptors):
            next_handler = handler

            async def call_interceptor(
                ctx: ActivityInterceptorContext,
                *,
                interceptor: WorkerInterceptor = interceptor,
                next_handler: Callable[[ActivityInterceptorContext], Awaitable[Any]] = next_handler,
            ) -> Any:
                return await interceptor.execute_activity(ctx, next_handler)

            handler = call_interceptor

        return await handler(context)

    @_protected_diagnostics_scope
    async def _run_query_task(self, task: dict[str, Any], *, client: Client | None = None) -> str:
        client = client or self.client
        token = None
        try:
            namespace = getattr(client, "namespace", "default")
            authority = current_query_authority.get()
            if authority is None:
                authority = QueryTaskAuthority.delivery(client, namespace, task, owner=self.worker_id,
                    task_queue=self.task_queue, observed=self._query_authority_supported)
                if authority.observed:
                    authority.observer = lambda: client.query_task_status(query_task_id=authority.task_id,
                        lease_owner=authority.owner, query_task_attempt=authority.attempt)
                token = current_query_authority.set(authority)
            if not authority.matches(client, namespace, task, self.worker_id):
                raise QueryTaskAuthorityLost(str(task.get("query_task_id", "")), "invalid_query_claim")
            await authority.confirm()
            return await self._run_authorized_query_task(task, client=client)
        except QueryTaskAuthorityLost as error:
            log.info("query delivery suppressed: %s", error)
            return "expired"
        finally:
            if token is not None:
                current_query_authority.reset(token)

    async def _run_authorized_query_task(self, task: dict[str, Any], *, client: Client) -> str:
        client = client or self.client
        codec = task.get("payload_codec")
        try:
            _validate_payload_codec(codec)
        except ValueError as e:
            await self._fail_query_task(
                task["query_task_id"],
                task.get("query_task_attempt", 1),
                f"cannot decode query payload with codec {codec!r}: {e}.",
                reason="query_payload_decode_failed",
                failure_type=type(e).__name__,
                stack_trace=traceback.format_exc(),
                client=client,
            )
            return "failed"

        context = QueryTaskInterceptorContext(
            worker_id=self.worker_id,
            task_queue=self.task_queue,
            task=task,
            namespace=getattr(client, "namespace", None),
            observability_supported=self._observability_claim(task, "query", client=client),
        )

        async def call_core(ctx: QueryTaskInterceptorContext) -> str:
            return await self._run_query_task_core(ctx.task, client=client)

        handler = call_core
        for interceptor in reversed(self.interceptors):
            next_handler = handler

            async def call_interceptor(
                ctx: QueryTaskInterceptorContext,
                *,
                interceptor: WorkerInterceptor = interceptor,
                next_handler: Callable[[QueryTaskInterceptorContext], Awaitable[str]] = next_handler,
            ) -> str:
                return await interceptor.execute_query_task(ctx, next_handler)

            handler = call_interceptor

        return await handler(context)

    async def _run_query_task_core(self, task: dict[str, Any], *, client: Client | None = None) -> str:
        client = client or self.client
        authority = current_query_authority.get()
        if authority is None or not authority.matches(client, getattr(client, "namespace", "default"),
                                                     task, self.worker_id):
            raise QueryTaskAuthorityLost(str(task.get("query_task_id", "")), "invalid_query_claim")
        await authority.confirm()
        query_task_id: str = task["query_task_id"]
        attempt: int = task.get("query_task_attempt", 1)
        wf_type: str = task.get("workflow_type", "")
        query_name: str = task.get("query_name", "")
        protected_query = task.get("protected_query")
        protected = isinstance(protected_query, dict)
        private = protected or isinstance(getattr(client, "_payload_protection", None), PayloadProtection)

        async def fail_query_task(
            message: str, *, reason: str,
            failure_type: str | None = None, stack_trace: str | None = None,
        ) -> None:
            if private:
                message = "Protected query execution failed."
                failure_type = None
                stack_trace = None
            await self._fail_query_task(query_task_id, attempt, message, reason=reason,
                                        failure_type=failure_type, stack_trace=stack_trace, client=client)

        codec = task.get("payload_codec")
        try:
            codec = _validate_payload_codec(codec)
        except ValueError as e:
            await fail_query_task(
                f"cannot decode query payload with codec {codec!r}: {e}.",
                reason="query_payload_decode_failed",
                failure_type=type(e).__name__,
                stack_trace=traceback.format_exc(),
            )
            return "failed"

        result_codec = _command_payload_codec(codec)
        cls = self.workflows.get(wf_type)
        if cls is None:
            await fail_query_task(
                f"no workflow registered for type {wf_type!r}",
                reason="query_workflow_type_not_registered",
                failure_type="WorkflowTypeNotRegistered",
            )
            return "failed"

        try:
            tracked_turns = self._observation_turns(task, query_task_id, attempt)
            history = task["history_events"] if tracked_turns is not None else _query_history_events(
                task.get("history_events", []), task.get("history_export"), default_codec=codec,
                namespace=getattr(client, "namespace", None),
            )
            payload_protection = self._task_payload_protection(task, client=client)
            start_input = self._decode_list_payload(
                task.get("workflow_arguments"),
                codec=codec,
                context="workflow query start input",
                protection=payload_protection.bind("workflow_input") if payload_protection else None,
            )
            if isinstance(protected_query, dict):
                decoded = _open_positional_protected_command(
                    task.get("query_arguments"), codec=codec,
                    protection=payload_protection.bind("query_input") if payload_protection else None,
                )
                local_contract = next(
                    (entry for entry in self.workflow_command_contracts[wf_type]["query_contracts"]
                     if entry["name"] == query_name), None,
                )
                query_args = _protected_command_arguments(decoded, protected_query.get("contract"), local_contract)
            else:
                query_args = self._decode_list_payload(
                    task.get("query_arguments"),
                    codec=codec,
                    context="workflow query arguments",
                    protection=payload_protection.bind("query_input") if payload_protection else None,
                )
            invoke = _prepare_query_state(
                cls,
                history,
                start_input,
                query_name,
                query_args,
                workflow_id=task.get("workflow_id"),
                run_id=task.get("run_id", ""),
                payload_codec=codec,
                external_storage=self.external_storage,
                external_storage_cache=self.external_storage_cache,
                payload_protection=payload_protection,
                prepare_local_activities=self._prepared_local_activities_supported,
                prepare_local_activity_groups=self._prepared_local_activity_groups_supported,
                local_activity_cancellation_policies=self._local_activity_cancellation_policies,
                parallel_group_policies=self._parallel_group_policies,
                replay_clock_entry=task.get("replay_clock"),
                replay_clock_attested="replay_clock" in task,
                tracked_turns=tracked_turns,
                staged_patch_ids=self._staged_patch_ids,
                service_operations_supported=self._service_operations_supported,
                cancellation_scope_capability=self._cancellation_scope_capability,
            )
            await authority.confirm()
            async def execute() -> Any:
                value = invoke()
                return await value if inspect.isawaitable(value) else value

            result = await authority.run(execute)
        except QueryTaskAuthorityLost:
            raise
        except UnsupportedStagedWorkflowPatch as error:
            released = await authority.run(
                functools.partial(self._release_workflow_patch, "query", task, query_task_id, attempt,
                                  error, client=client),
                observe=False, confirm_after=False,
            )
            return "released" if released else "expired"
        except UnsupportedSdkBehaviorFlag as error:
            # Refused before any workflow code; the run's lease is untouched.
            await fail_query_task(str(error), reason=error.reason, failure_type=type(error).__name__)
            return "failed"
        except _ProtectedCommandArgumentsError:
            await fail_query_task(
                "Protected query argument validation failed.",
                reason="invalid_query_arguments",
            )
            return "failed"
        except PayloadProtectionError as error:
            await fail_query_task(
                "Protected query payload could not be decoded." if protected else str(error),
                reason="query_payload_decode_failed" if protected else "query_rejected",
                failure_type=type(error).__name__,
                stack_trace=None if private else traceback.format_exc(),
            )
            return "failed"
        except AvroNotInstalledError as e:
            await fail_query_task(
                (
                    "cannot execute query with codec 'avro': "
                    f"{e}. Reinstall durable-workflow with its runtime dependencies."
                ),
                reason="query_payload_decode_failed",
                failure_type=type(e).__name__,
                stack_trace=traceback.format_exc(),
            )
            return "failed"
        except QueryFailed as e:
            message = exception_message(e)
            if "unknown query" in message:
                reason = "rejected_unknown_query"
            elif message.startswith("workflow replay failed before query:"):
                reason = "query_workflow_state_unavailable"
            else:
                reason = "query_rejected"
            await fail_query_task(
                message,
                reason=reason,
                failure_type=type(e).__name__,
                stack_trace=traceback.format_exc(),
            )
            return "failed"
        except Exception as e:
            await fail_query_task(
                exception_message(e, fallback="query execution failed"),
                reason="query_rejected",
                failure_type=type(e).__name__,
                stack_trace=traceback.format_exc(),
            )
            return "failed"

        try:
            completion_options = self._external_storage_completion_kwargs()
            if payload_protection is not None:
                completion_options["_protected_completion"] = _ProtectedWorkerCompletion(payload_protection.namespace)
            await authority.run(lambda: client.complete_query_task(
                query_task_id=query_task_id,
                lease_owner=self.worker_id,
                query_task_attempt=attempt,
                result=result,
                codec=result_codec,
                workflow_id=task.get("workflow_id"),
                run_id=task.get("run_id"),
                query_name=query_name,
                **completion_options,
            ), observe=False, confirm_after=False)
        except QueryTaskAuthorityLost:
            raise
        except ServerError as e:
            if _is_storage_admission_error(e):
                log.warning("query task %s acknowledgement paused: %s", query_task_id, e)
                return "complete_error"
            if _is_final_query_task_rejection(e):
                log.info(
                    "query task %s completion was rejected after the task ended server-side: %s",
                    query_task_id,
                    e.reason(),
                )
                return "expired"
            server_reason = e.reason()
            await fail_query_task(
                exception_message(e, fallback="query result completion was rejected by the server"),
                reason=server_reason if server_reason else "query_result_completion_failed",
                failure_type=type(e).__name__,
                stack_trace=traceback.format_exc(),
            )
            return "failed"
        except AvroNotInstalledError as e:
            await fail_query_task(
                (
                    "cannot encode query result with codec 'avro': "
                    f"{e}. Reinstall durable-workflow with its runtime dependencies."
                ),
                reason="query_result_encode_failed",
                failure_type=type(e).__name__,
                stack_trace=traceback.format_exc(),
            )
            return "failed"
        except (TypeError, ValueError) as e:
            await fail_query_task(
                f"cannot encode query result with codec {result_codec!r}: {e}",
                reason="query_result_encode_failed",
                failure_type=type(e).__name__,
                stack_trace=traceback.format_exc(),
            )
            return "failed"
        except Exception as e:
            await fail_query_task(
                exception_message(e, fallback="query result completion failed"),
                reason="query_result_completion_failed",
                failure_type=type(e).__name__,
                stack_trace=traceback.format_exc(),
            )
            return "failed"

        return "completed"

    def _decode_list_payload(
        self, raw: Any, *, codec: Any, context: str, protection: BoundPayloadProtection | None = None,
    ) -> list[Any]:
        try:
            decoded = serializer.decode_envelope(
                raw,
                codec=codec,
                external_storage=self.external_storage,
                external_storage_cache=self.external_storage_cache,
                protection=protection,
            )
        except Exception:
            log.exception("%s decode failed", context)
            raise

        if decoded is None:
            return []
        return decoded if isinstance(decoded, list) else [decoded]

    async def _fail_query_task(
        self,
        query_task_id: str,
        attempt: int,
        message: str,
        *,
        reason: str,
        failure_type: str | None = None,
        stack_trace: str | None = None,
        client: Client | None = None,
    ) -> None:
        client = client or self.client
        authority = current_query_authority.get()
        if authority is not None:
            if (authority.client is not client or authority.task_id != query_task_id or authority.attempt != attempt
                    or authority.owner != self.worker_id):
                raise QueryTaskAuthorityLost(query_task_id, "invalid_query_claim")
            await authority.confirm()
        try:
            await client.fail_query_task(
                query_task_id=query_task_id,
                lease_owner=self.worker_id,
                query_task_attempt=attempt,
                message=message,
                reason=reason,
                failure_type=failure_type,
                stack_trace=stack_trace,
            )
        except ServerError as e:
            if _is_final_query_task_rejection(e):
                log.info(
                    "query task %s failure report was rejected after the task ended server-side: %s",
                    query_task_id,
                    e.reason(),
                )
                return
            log.warning("failed to report query task failure %s: %s", query_task_id, e)
        except Exception as e:
            log.warning("failed to report query task failure %s: %s", query_task_id, e)

    async def _fail_refused_step(self, task_id: str, attempt: int, error: Exception) -> None:
        """Fail a task whose workflow asks for a step that this worker can't run.

        It isn't a replay failure, which would block the run until a repair: the
        Server retries the task, and a worker that can run the step goes on with
        the run (durable-workflow/.github#917).
        """
        log.error("workflow task %s will be retried: this worker can't run the workflow's next step: %s",
                  task_id, error)
        try:
            await self._fail_workflow_task(
                task_id=task_id, lease_owner=self.worker_id, workflow_task_attempt=attempt,
                message=str(error), failure_type=type(error).__name__,
            )
        except Exception as failure:
            log.warning("failed to report a refused workflow step: %s", failure)

    async def _fail_workflow_task(self, **report: Any) -> Any:
        """Report a workflow-task failure and note its fence for the run's backoff.

        A waiting-for-history acknowledgement is not a fault. A report that
        raises is not noted: the Server keeps the task leased until it expires.
        """
        response = await self.client.fail_workflow_task(**report, **self._workflow_protocol_options())
        dispatch = _WORKFLOW_TASK_REPORT.get()
        if dispatch is not None and report.get("failure_type") != "WorkflowTaskWaitingForHistory":
            reason = report.get("failure_reason") or report.get("failure_type") or "workflow_task_failed"
            sequence = report.get("failure_sequence")
            dispatch.fault = (str(reason), sequence if type(sequence) is int else None)
        return response

    def _settle_task_fault_backoff(self, task: dict[str, Any], report: _WorkflowTaskReport) -> None:
        run_id = _string_or_none(task.get("run_id"))
        if run_id is None:
            return
        if report.fault is not None:
            delay = self._task_fault_backoff.record_fault(run_id, report.fault)
            log.warning(
                "workflow task %s for run %s failed (%s, fault %d in a row); if the Server sends the run's "
                "next workflow task, this worker waits for up to %.2f s before running it",
                task.get("task_id"), run_id, report.fault[0], self._task_fault_backoff.faults(run_id), delay,
            )
        elif report.completed:
            self._task_fault_backoff.reset(run_id)

    def _admit_or_hold_workflow_work(
        self,
        task: dict[str, Any],
        task_kind: Literal["workflow", "update_validation"],
    ) -> asyncio.Task[Any]:
        """Admit polled workflow work, holding a backed-off run's task first.

        The caller's workflow capacity reservation covers the hold and the
        dispatch that follows it, so a worker never holds more tasks than its
        ``max_concurrent_workflow_tasks`` and the task runs as soon as its
        hold ends, with no unrenewed wait for a slot.
        """
        run_id = _string_or_none(task.get("run_id")) if task_kind == "workflow" else None
        delay = self._task_fault_backoff.remaining(run_id) if run_id is not None else 0.0
        if run_id is None or delay <= 0:
            return self._admit_workflow_work(task, task_kind)
        log.info(
            "holding workflow task %s for run %s for %.2f s after the run's last task fault",
            task.get("task_id"), run_id, delay,
        )
        return self._admit_workflow_work(task, task_kind, hold_run_id=run_id)

    async def _dispatch_held_workflow_task(
        self, task: dict[str, Any], run_id: str,
    ) -> list[dict[str, Any]] | None:
        if not await self._hold_workflow_task_through_backoff(task, run_id):
            return None
        return await self._dispatch_workflow_task(task)

    async def _hold_workflow_task_through_backoff(self, task: dict[str, Any], run_id: str) -> bool:
        """Keep the leased task until the run's capped backoff ends; ``False`` on shutdown.

        The caller's slot reservation covers the hold, so the task is
        dispatched as soon as it returns ``True``. The lease is renewed until
        then, so the Server neither re-delivers the task nor records a lost
        lease. If renewal fails or a cancellation is observed, the task runs at
        once instead.
        """
        while True:
            remaining = self._task_fault_backoff.remaining(run_id)
            if remaining <= 0:
                return True
            # Renew at least every 20 s, earlier for a shorter lease, but never
            # more often than once a second, even when clocks disagree.
            renew_in = _TASK_FAULT_BACKOFF_RENEW_SECONDS
            lease_left = _lease_seconds_left(task["lease_expires_at"]) if task.get("lease_expires_at") else None
            if lease_left is not None:
                margin = min(_TASK_FAULT_BACKOFF_LEASE_MARGIN_SECONDS, lease_left / 2)
                renew_in = min(renew_in, max(1.0, lease_left - margin))
            if remaining <= renew_in:
                if not await self._sleep_task_fault_backoff(remaining):
                    return False
                continue
            if not await self._sleep_task_fault_backoff(renew_in):
                return False
            if not await self._renew_held_workflow_task(task):
                return True

    async def _sleep_task_fault_backoff(self, delay: float) -> bool:
        """Sleep, ending early on shutdown; ``False`` when the worker is stopping."""
        if self._stop.is_set():
            return False
        sleep = self._task_fault_backoff_sleep if self._task_fault_backoff_sleep is not None else asyncio.sleep
        sleeper = asyncio.ensure_future(sleep(delay))
        stopping = asyncio.ensure_future(self._stop.wait())
        try:
            await asyncio.wait({sleeper, stopping}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for waiter in (sleeper, stopping):
                waiter.cancel()
            await asyncio.gather(sleeper, stopping, return_exceptions=True)
        return not self._stop.is_set()

    async def _renew_held_workflow_task(self, task: dict[str, Any]) -> bool:
        task_id = task.get("task_id")
        attempt = task.get("workflow_task_attempt", 1)
        try:
            response = await self.client.heartbeat_workflow_task(
                task_id=str(task_id), lease_owner=self.worker_id, workflow_task_attempt=attempt,
            )
        except Exception as error:
            log.warning("workflow task %s lease renewal failed during its fault backoff (%s); running it now",
                        task_id, _poll_error_summary(error))
            return False
        if not isinstance(response, Mapping) or any((
            response.get("task_id") != task_id,
            response.get("lease_owner") != self.worker_id,
            response.get("workflow_task_attempt") != attempt,
            response.get("renewed") is not True,
        )):
            log.warning("workflow task %s lease renewal was not acknowledged during its fault backoff; "
                        "running it now", task_id)
            return False
        if response.get("cancellation_request") is not None:
            # A cancellation is delivered by running the task, not after the backoff.
            return False
        expires = response.get("lease_expires_at")
        if isinstance(expires, str) and expires:
            task["lease_expires_at"] = expires
        return True

    async def _sleep_before_retry(self, delay: float) -> None:
        """Wait out a retry backoff; tests inject ``_retry_sleep`` to observe it."""
        sleep = self._retry_sleep if self._retry_sleep is not None else asyncio.sleep
        await sleep(delay)

    def _track(self, coro: Any) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)
        self._in_flight.add(task)
        task.add_done_callback(self._in_flight.discard)
        return task

    async def _reserve_workflow_capacity(self) -> None:
        await self._wf_semaphore.acquire()
        self._workflow_reserved += 1

    def _release_workflow_capacity(self) -> None:
        if self._workflow_reserved < 1:
            raise RuntimeError("workflow capacity released without an active reservation")
        self._workflow_reserved -= 1
        self._wf_semaphore.release()

    def _workflow_poll_task_kinds(self) -> tuple[str, ...] | None:
        return _WORKFLOW_WORK_TASK_KINDS if self._update_validation_tasks_supported else None

    def _polled_workflow_task_kind(self, task: dict[str, Any]) -> Literal["workflow", "update_validation"]:
        task_kind = task.get("task_kind")
        if task_kind is None and not self._update_validation_tasks_supported:
            return "workflow"
        if task_kind == "workflow":
            return "workflow"
        if task_kind == "update_validation":
            return "update_validation"
        raise RuntimeError(
            "multiplexed workflow poll returned a task without a supported task.task_kind "
            "discriminator"
        )

    def _admit_workflow_work(
        self,
        task: dict[str, Any],
        task_kind: Literal["workflow", "update_validation"],
        *,
        hold_run_id: str | None = None,
    ) -> asyncio.Task[Any]:
        if task_kind == "update_validation":
            dispatched = self._track(self._dispatch_update_validation_task(task))
        elif hold_run_id is not None:
            dispatched = self._track(self._dispatch_held_workflow_task(task, hold_run_id))
        else:
            dispatched = self._track(self._dispatch_workflow_task(task))

        # The callback owns the reservation so cancellation releases capacity
        # even when the dispatch coroutine is cancelled before it first runs.
        dispatched.add_done_callback(lambda _: (
            self._release_workflow_capacity()
            if task_kind != "workflow" or task.get("task_id") not in self._abandoned_prepared_local_claims else None
        ))
        return dispatched

    async def _poll_workflow_tasks(self) -> None:
        failures = _PollFailureBackoff(self._server_link)
        while not self._stop.is_set():
            await self._reserve_workflow_capacity()
            if self._stop.is_set():
                self._release_workflow_capacity()
                return
            try:
                poll_start = time.perf_counter()
                self._status.request_started("workflow_poll")
                task = await self.client.poll_workflow_task(
                    worker_id=self.worker_id,
                    task_queue=self.task_queue,
                    timeout=self._poll_timeout,
                    build_id=self.build_id,
                    task_kinds=self._workflow_poll_task_kinds(),
                    history_page_size=WORKFLOW_HISTORY_PAGE_SIZE,
                    **self._workflow_protocol_options(),
                )
            except asyncio.CancelledError:
                self._status.request_abandoned("workflow_poll")
                self._release_workflow_capacity()
                raise
            except Exception as e:
                self._release_workflow_capacity()
                if self._stop.is_set():
                    self._status.request_abandoned("workflow_poll")
                    return
                delay = _poll_capacity_delay(e, "workflow_task", self.task_queue)
                self._record_poll_status("workflow_poll", e, answered=delay is not None)
                if _is_storage_admission_error(e):
                    raise
                if delay is not None:
                    self._record_poll_metrics("workflow", "backpressure", time.perf_counter() - poll_start)
                    log.debug("workflow poll capacity backpressure; retrying in %d s", delay)
                    await asyncio.sleep(delay)
                    continue
                self._record_poll_metrics("workflow", "error", time.perf_counter() - poll_start)
                if await self._registered_again(e, poll_start):
                    failures.reset()
                    continue
                await self._sleep_before_retry(
                    failures.retry_delay(e, "workflow", minimum_delay=_retry_after_delay(e)),
                )
                continue
            failures.reset()
            self._status.request_succeeded("workflow_poll")
            if task is None:
                self._release_workflow_capacity()
                self._record_poll_metrics("workflow", "empty", time.perf_counter() - poll_start)
                if self._stop.is_set():
                    return
                await asyncio.sleep(0)
                continue
            if self._stop.is_set():
                self._release_workflow_capacity()
                return
            try:
                task_kind = self._polled_workflow_task_kind(task)
            except Exception:
                self._release_workflow_capacity()
                raise
            self._record_poll_metrics(task_kind, "task", time.perf_counter() - poll_start)
            self._admit_or_hold_workflow_work(task, task_kind)

    @_protected_diagnostics_scope
    async def _dispatch_workflow_task(
        self, task: dict[str, Any]
    ) -> list[dict[str, Any]] | None:
        self._record_task_schedule_to_start("workflow", task)
        task_start = time.perf_counter()
        outcome = "error"
        commands: list[dict[str, Any]] | None = None
        self._workflow_inflight += 1
        report = _WorkflowTaskReport()
        report_token = _WORKFLOW_TASK_REPORT.set(report)
        try:
            commands = await self._run_workflow_task(task)
            outcome = "completed" if commands is not None else "failed"
        except Exception as exc:
            # A Server that doesn't know this worker would refuse a report too. The
            # next poll registers it again, and the Server sends the task again.
            if not _registration_unknown(exc):
                log.exception("unhandled error in workflow task execution")
                await self._report_unhandled_workflow_task_error(task, exc)
            outcome = "failed"
        finally:
            _WORKFLOW_TASK_REPORT.reset(report_token)
            self._settle_task_fault_backoff(task, report)
            self._workflow_inflight = max(0, self._workflow_inflight - 1)
            self._record_task_metrics("workflow", outcome, time.perf_counter() - task_start)
        return commands

    async def _report_unhandled_workflow_task_error(
        self,
        task: dict[str, Any],
        error: Exception,
    ) -> None:
        task_id = _string_or_none(task.get("task_id"))
        if task_id is None:
            return

        attempt = task.get("workflow_task_attempt", 1)
        if not isinstance(attempt, int) or attempt < 1:
            attempt = 1

        # Under payload protection a decode failure is reported by structure
        # only; everything else is reported exactly as before.
        protected = (
            protected_decoder_text(error) if isinstance(error, TypedValueError | PayloadTypeMismatch) else None
        )
        try:
            await self._fail_workflow_task(
                task_id=task_id,
                lease_owner=self.worker_id,
                workflow_task_attempt=attempt,
                message=(
                    "unhandled workflow task execution error: "
                    f"{protected or str(error) or type(error).__name__}"
                ),
                failure_type=type(error).__name__,
                stack_trace=failure_stack_trace(error),
            )
        except Exception as report_error:
            log.warning(
                "failed to report unhandled workflow task error for %s: %s",
                task_id,
                report_error,
            )

    async def _poll_activity_tasks(self) -> None:
        failures = _PollFailureBackoff(self._server_link)
        while not self._stop.is_set():
            self._validate_cooperative_activity_handlers()
            if (len(self._remote_activity_threads) + len(self._remote_activity_processes)
                    >= self.max_concurrent_activity_tasks):
                await asyncio.sleep(0.1)
                continue
            await self._act_semaphore.acquire()
            if self._stop.is_set():
                self._act_semaphore.release()
                return
            try:
                poll_start = time.perf_counter()
                self._status.request_started("activity_poll")
                task = await self.client.poll_activity_task(
                    worker_id=self.worker_id,
                    task_queue=self.task_queue,
                    timeout=self._poll_timeout,
                    build_id=self.build_id,
                    release_provisional=self._stop.is_set,
                )
            except asyncio.CancelledError:
                self._status.request_abandoned("activity_poll")
                self._act_semaphore.release()
                raise
            except Exception as e:
                self._act_semaphore.release()
                if self._stop.is_set():
                    self._status.request_abandoned("activity_poll")
                    return
                if _run_closed_refusal(e):
                    # The claim's run closed before it started: the Server
                    # settled that task, so this answered poll is no failure.
                    log.info("activity claim refused because its workflow run closed: %s", e)
                    failures.reset()
                    self._status.request_succeeded("activity_poll")
                    self._record_poll_metrics("activity", "empty", time.perf_counter() - poll_start)
                    continue
                delay = _poll_capacity_delay(e, "activity_task", self.task_queue)
                self._record_poll_status("activity_poll", e, answered=delay is not None)
                if _is_storage_admission_error(e):
                    raise
                if delay is not None:
                    self._record_poll_metrics("activity", "backpressure", time.perf_counter() - poll_start)
                    log.debug("activity poll capacity backpressure; retrying in %d s", delay)
                    await asyncio.sleep(delay)
                    continue
                self._record_poll_metrics("activity", "error", time.perf_counter() - poll_start)
                if await self._registered_again(e, poll_start):
                    failures.reset()
                    continue
                await self._sleep_before_retry(
                    failures.retry_delay(e, "activity", minimum_delay=_retry_after_delay(e)),
                )
                continue
            failures.reset()
            self._status.request_succeeded("activity_poll")
            if task is None:
                self._act_semaphore.release()
                self._record_poll_metrics("activity", "empty", time.perf_counter() - poll_start)
                if self._stop.is_set():
                    return
                await asyncio.sleep(0)
                continue
            self._record_poll_metrics("activity", "task", time.perf_counter() - poll_start)
            if self._stop.is_set() and not self._activity_delivery_negotiated():
                self._act_semaphore.release()
                return
            # A delivery admitted before the drain began has started its
            # attempt (ActivityStarted is recorded), so the drain runs it.
            self._track(self._dispatch_activity_task(task))

    async def _settle_activity_poll(self, pollers: list[asyncio.Task[Any]], deadline: float) -> None:
        """Let the in-flight activity poll answer before shutdown cancels it.

        With provisional delivery, a draining worker releases a reserved
        activity instead of admitting it, but only if it reads the poll reply
        that carries it. Stop is already set, so the poller makes no new poll:
        it ends when its current one answers. After a short wait it is
        cancelled as before; an unread reservation is then returned to the
        queue by fenced deregistration or when it expires.
        """
        poller = self._activity_poller
        if poller is None or poller not in pollers or poller.done() or not self._activity_delivery_negotiated():
            return
        settle = min(_PROVISIONAL_POLL_SETTLE_SECONDS, self._remaining_shutdown_time(deadline))
        if settle > 0:
            await asyncio.wait({poller}, timeout=settle)

    def _activity_delivery_negotiated(self) -> bool:
        tokens = getattr(self.client, "_activity_delivery_tokens", None)
        return isinstance(tokens, dict) and self.worker_id in tokens

    async def _dispatch_activity_task(self, task: dict[str, Any]) -> None:
        claim = _current_activity_claim.set(task)
        try:
            await self._dispatch_claimed_activity_task(task)
        finally:
            _current_activity_claim.reset(claim)

    @_protected_diagnostics_scope
    async def _dispatch_claimed_activity_task(self, task: dict[str, Any]) -> None:
        self._record_task_schedule_to_start("activity", task)
        task_start = time.perf_counter()
        outcome = "error"
        self._activity_inflight += 1
        attempt_id = str(task.get("activity_attempt_id") or task.get("attempt_id", ""))
        activity = (f"activity {task.get('activity_type')} (workflow {task.get('workflow_id')}, "
                    f"attempt {task.get('attempt_number')}, task {task.get('task_id')})")
        self._running_activities[attempt_id] = activity
        try:
            outcome = await self._run_activity_task(task)
        except Exception:
            log.exception("unhandled error in activity task execution")
        finally:
            self._running_activities.pop(attempt_id, None)
            if attempt_id in self._pending_reports and self._stop.is_set():
                self._undelivered(attempt_id, activity)
            self._pending_reports.pop(attempt_id, None)
            self._activity_inflight = max(0, self._activity_inflight - 1)
            self._record_task_metrics("activity", outcome, time.perf_counter() - task_start)
            self._act_semaphore.release()

    async def _poll_query_tasks(self, *, client: Client | None = None, track_tasks: bool = True) -> None:
        failures = _PollFailureBackoff(self._server_link)
        query_thread_stop = self._query_thread_stop if client is not None else None
        client = client or self.client
        while not self._stop.is_set() and (
            query_thread_stop is None or not query_thread_stop.is_set()
        ):
            try:
                poll_start = time.perf_counter()
                self._status.request_started("query_poll")
                task = await client.poll_query_task(
                    worker_id=self.worker_id,
                    task_queue=self.task_queue,
                    timeout=self._poll_timeout,
                    build_id=self.build_id,
                )
            except asyncio.CancelledError:
                self._status.request_abandoned("query_poll")
                raise
            except Exception as e:
                if self._stop.is_set() or (
                    query_thread_stop is not None and query_thread_stop.is_set()
                ):
                    self._status.request_abandoned("query_poll")
                    return
                delay = _poll_capacity_delay(e, "query_task", self.task_queue)
                self._record_poll_status("query_poll", e, answered=delay is not None)
                if _is_storage_admission_error(e):
                    raise
                if delay is not None:
                    self._record_poll_metrics("query", "backpressure", time.perf_counter() - poll_start)
                    log.debug("query poll capacity backpressure; retrying in %d s", delay)
                    await asyncio.sleep(delay)
                    continue
                self._record_poll_metrics("query", "error", time.perf_counter() - poll_start)
                if _query_poll_lost_registration(e):
                    # The workflow poll or the heartbeat registers the worker again.
                    await self._sleep_before_retry(1.0)
                    continue
                await self._sleep_before_retry(
                    failures.retry_delay(e, "query", minimum_delay=_retry_after_delay(e)),
                )
                continue
            failures.reset()
            self._status.request_succeeded("query_poll")
            if task is None:
                self._record_poll_metrics("query", "empty", time.perf_counter() - poll_start)
                if self._stop.is_set() or (
                    query_thread_stop is not None and query_thread_stop.is_set()
                ):
                    return
                await asyncio.sleep(0)
                continue
            self._record_poll_metrics("query", "task", time.perf_counter() - poll_start)
            if self._stop.is_set() or (
                query_thread_stop is not None and query_thread_stop.is_set()
            ):
                return
            if track_tasks:
                self._track(self._dispatch_query_task(task, client=client))
            else:
                await self._dispatch_query_task(task, client=client)

    @_protected_diagnostics_scope
    async def _dispatch_query_task(self, task: dict[str, Any], *, client: Client | None = None) -> None:
        task_start = time.perf_counter()
        outcome = "error"
        try:
            outcome = await self._run_query_task(task, client=client)
        except Exception:
            log.exception("unhandled error in query task execution")
        finally:
            self._record_task_metrics("query", outcome, time.perf_counter() - task_start)

    @_protected_diagnostics_scope
    async def _run_update_validation_task(self, task: dict[str, Any]) -> str:
        task_id = _string_or_none(task.get("update_validation_task_id"))
        attempt = task.get("update_validation_attempt", 1)
        workflow_type = _string_or_none(task.get("workflow_type"))
        update_name = _string_or_none(task.get("update_name"))
        if task_id is None or not isinstance(attempt, int) or attempt < 1:
            log.warning("received malformed validation task")
            return "failed"

        if "protected_signal" in task:
            return await self._run_protected_signal_validation(task, task_id, attempt)

        protected_update = task.get("protected_update")

        async def reject(reason: str, error: Exception) -> str:
            if isinstance(protected_update, dict):
                return await self._reject_update_validation_task(
                    task_id, attempt, "Protected update validation failed.", reason=reason,
                )
            fallback = None if reason == "update_validation_worker_failed" else "update validator rejected the request"
            return await self._reject_update_validation_task(
                task_id, attempt, exception_message(error, fallback=fallback),
                reason=reason,
                failure_type=(error.exception_type if isinstance(error, UpdateRejected) else None)
                or type(error).__name__,
                validation_errors=error.validation_errors if isinstance(error, UpdateRejected) else None,
                stack_trace=traceback.format_exc(),
            )

        try:
            if workflow_type is None or update_name is None:
                raise UpdateValidationFailed("update validation task is missing workflow type or update name")
            workflow_cls = self.workflows.get(workflow_type)
            if workflow_cls is None:
                raise UpdateValidationFailed(f"no workflow registered for type {workflow_type!r}")
            codec = _validate_payload_codec(task.get("payload_codec"))
            payload_protection = self._task_payload_protection(task)
            tracked_turns = self._observation_turns(task, task_id, attempt)
            history = task["history_events"] if tracked_turns is not None else _query_history_events(
                task.get("history_events", []), task.get("history_export"), default_codec=codec,
                namespace=getattr(self.client, "namespace", None),
            )
            start_input = self._decode_list_payload(
                task.get("workflow_arguments"),
                codec=codec,
                context="workflow update validation start input",
                protection=payload_protection.bind("workflow_input") if payload_protection else None,
            )
            if isinstance(protected_update, dict):
                decoded = _open_positional_protected_command(
                    task.get("update_arguments"), codec=codec,
                    protection=payload_protection.bind("update_input") if payload_protection else None,
                )
                declaration = self.workflow_command_contracts[workflow_type]
                local_contract = next((entry for entry in declaration["update_contracts"]
                                       if entry["name"] == update_name), None)
                requires_validator = protected_update.get("require_validator")
                if (local_contract is None or type(requires_validator) is not bool
                        or requires_validator != (update_name in declaration["update_validators"])):
                    raise UpdateValidationFailed("protected update validator declaration mismatch")
                update_args = _protected_command_arguments(decoded, protected_update.get("contract"), local_contract)
            else:
                requires_validator = True
                update_args = self._decode_list_payload(
                    task.get("update_arguments"), codec=codec,
                    context="workflow update validation arguments",
                    protection=payload_protection.bind("update_input") if payload_protection else None,
                )
            if requires_validator:
                invoke = _prepare_update_validation(
                    workflow_cls,
                    history,
                    start_input,
                    update_name,
                    update_args,
                    replay_options=_UpdateValidationReplayOptions(
                        workflow_id=task.get("workflow_id"),
                        run_id=task.get("run_id", ""),
                        payload_codec=codec,
                        external_storage=self.external_storage,
                        external_storage_cache=self.external_storage_cache,
                        payload_protection=payload_protection,
                        prepare_local_activities=self._prepared_local_activities_supported,
                        prepare_local_activity_groups=self._prepared_local_activity_groups_supported,
                        local_activity_cancellation_policies=self._local_activity_cancellation_policies,
                        parallel_group_policies=self._parallel_group_policies,
                        replay_clock_entry=task.get("replay_clock"),
                        replay_clock_attested="replay_clock" in task,
                        tracked_turns=tracked_turns,
                        staged_patch_ids=self._staged_patch_ids,
                        service_operations_supported=self._service_operations_supported,
                        cancellation_scope_capability=self._cancellation_scope_capability,
                    ),
                )
                result = invoke()
                if inspect.isawaitable(result):
                    result = await result
                if result is False:
                    raise UpdateRejected(
                        f"update validator {update_name!r} returned false",
                        exception_type="ValueError",
                    )
        except _ProtectedCommandArgumentsError as error:
            return await reject("invalid_update_arguments", error)
        except UnsupportedStagedWorkflowPatch as error:
            released = await self._release_workflow_patch("update_validation", task, task_id, attempt, error)
            return "released" if released else "expired"
        except UnsupportedSdkBehaviorFlag as error:
            # Refused before any validator runs, so the update is not admitted.
            return await reject(error.reason, error)
        except UpdateValidationFailed as error:
            return await reject("update_validation_worker_failed", error)
        except PayloadProtectionError as error:
            reason = (
                "update_validation_worker_failed" if isinstance(protected_update, dict) else "update_validator_rejected"
            )
            return await reject(reason, error)
        except Exception as error:
            return await reject("update_validator_rejected", error)

        return await self._approve_update_validation_task(task_id, attempt)

    async def _run_protected_signal_validation(
        self, task: dict[str, Any], task_id: str, attempt: int,
    ) -> str:
        try:
            protection = self._task_payload_protection(task)
            signal = task["protected_signal"]
            name = task.get("signal_name")
            declaration = self.workflow_command_contracts.get(task.get("workflow_type", ""), {})
            local = next((entry for entry in declaration.get("signal_contracts", ())
                          if entry["name"] == name), None)
            if (protection is None or task.get("namespace") != protection.namespace
                    or task.get("lease_owner") != self.worker_id
                    or "protected_update" in task or "update_arguments" in task
                    or not isinstance(signal, dict) or local is None or signal.get("contract") is None):
                raise PayloadProtectionError("payload_authentication_failed")
            codec = _validate_payload_codec(task.get("payload_codec"))
            arguments = _open_positional_protected_command(
                task.get("signal_arguments"), codec=codec, protection=protection.bind("signal_input"),
            )
            _protected_command_arguments(arguments, signal["contract"], local)
        except _ProtectedCommandArgumentsError:
            return await self._reject_update_validation_task(
                task_id, attempt, "Protected signal argument validation failed.", reason="invalid_signal_arguments",
            )
        except Exception:
            return await self._reject_update_validation_task(
                task_id, attempt, "Protected signal validation failed.", reason="protected_signal_validation_failed",
            )
        return await self._approve_update_validation_task(task_id, attempt)

    async def _approve_update_validation_task(self, task_id: str, attempt: int) -> str:
        try:
            await self.client.approve_update_validation_task(
                update_validation_task_id=task_id,
                lease_owner=self.worker_id,
                update_validation_attempt=attempt,
                **self._validation_protocol_options(),
            )
        except ServerError as exc:
            if exc.reason() in _UPDATE_VALIDATION_FINAL_REJECTION_REASONS:
                log.info(
                    "update validation task %s approval was fenced: %s",
                    task_id,
                    exc.reason(),
                )
                return "expired"
            log.warning("failed to approve update validation task %s: %s", task_id, exc)
            return "failed"
        except Exception as exc:
            log.warning("failed to approve update validation task %s: %s", task_id, exc)
            return "failed"

        return "approved"

    async def _reject_update_validation_task(
        self,
        task_id: str,
        attempt: int,
        message: str,
        *,
        reason: str,
        failure_type: str | None = None,
        stack_trace: str | None = None,
        validation_errors: dict[str, Any] | None = None,
    ) -> str:
        try:
            await self.client.reject_update_validation_task(
                update_validation_task_id=task_id,
                lease_owner=self.worker_id,
                update_validation_attempt=attempt,
                message=message,
                reason=reason,
                failure_type=failure_type,
                stack_trace=stack_trace,
                validation_errors=validation_errors,
                **self._validation_protocol_options(),
            )
        except ServerError as exc:
            if exc.reason() in _UPDATE_VALIDATION_FINAL_REJECTION_REASONS:
                log.info(
                    "update validation task %s rejection was fenced: %s",
                    task_id,
                    exc.reason(),
                )
                return "expired"
            log.warning("failed to reject update validation task %s: %s", task_id, exc)
            return "failed"
        except Exception as exc:
            log.warning("failed to reject update validation task %s: %s", task_id, exc)
            return "failed"

        return "rejected" if reason in {
            "update_validator_rejected", "invalid_update_arguments", "invalid_signal_arguments",
        } else "failed"

    def _admit_update_validation_task(self, task: dict[str, Any]) -> asyncio.Task[Any]:
        return self._admit_workflow_work(task, "update_validation")

    @_protected_diagnostics_scope
    async def _dispatch_update_validation_task(self, task: dict[str, Any]) -> None:
        task_start = time.perf_counter()
        outcome = "error"
        self._workflow_inflight += 1
        try:
            outcome = await self._run_update_validation_task(task)
        except Exception:
            log.exception("unhandled error in update validation task execution")
        finally:
            self._workflow_inflight = max(0, self._workflow_inflight - 1)
            self._record_task_metrics("update_validation", outcome, time.perf_counter() - task_start)

    def _clone_client_for_query_tasks(self) -> Client:
        warning_config = self._payload_size_warning_config()

        client = Client(
            self.client.base_url,
            token=self.client.token,
            control_token=self.client.control_token,
            worker_token=self.client.worker_token,
            namespace=self.client.namespace,
            timeout=getattr(self.client, "timeout", 60.0),
            tls_context=self.client.tls_context,
            retry_policy=self.client.retry_policy,
            metrics=self.metrics,
            payload_size_limit_bytes=(
                warning_config.limit_bytes if warning_config is not None else serializer.DEFAULT_PAYLOAD_SIZE_BYTES
            ),
            payload_size_warning_threshold_percent=(
                warning_config.threshold_percent
                if warning_config is not None
                else serializer.DEFAULT_WARNING_THRESHOLD_PERCENT
            ),
            payload_size_warnings=warning_config is not None,
            failure_report_limit_bytes=self.client.failure_report_limit_bytes,
            external_storage=self.external_storage,
            external_storage_threshold_bytes=self.external_storage_threshold_bytes,
            external_storage_cache=self.external_storage_cache,
            payload_protection=self.client._payload_protection,
            telemetry=self.client.telemetry,
            avro_json=self.client.avro_json,
        )
        client._worker_answer_observers = self.client._worker_answer_observers
        client._cluster_info = self.client._cluster_info
        client._observability_capability = self.client._observability_capability
        # Query completions prove the lease with the worker's registration
        # token; share the mapping so later registrations reach this thread.
        client._lease_registration_tokens = self.client._lease_registration_tokens
        client._avro_json_response_tokens = self.client._avro_json_response_tokens
        return client

    def _can_clone_client_for_query_tasks(self) -> bool:
        return type(self.client) is Client

    def _start_query_task_thread(self) -> None:
        if self._query_thread is not None and self._query_thread.is_alive():
            return

        self._query_thread_stop.clear()
        self._query_thread = threading.Thread(
            target=self._run_query_task_thread,
            name=f"durable-workflow-query-poller-{self.worker_id}",
            daemon=True,
        )
        self._query_thread.start()

    def _run_query_task_thread(self) -> None:
        try:
            asyncio.run(self._query_task_thread_main())
        except asyncio.CancelledError:
            if not self._query_thread_stop.is_set():
                log.exception("query task poller thread was cancelled unexpectedly")
        except Exception:
            log.exception("query task poller thread stopped unexpectedly")
        finally:
            self._status.role_exited("query_poll")

    @_with_storage_admission_retries
    async def _query_task_thread_main(self) -> None:
        loop = asyncio.get_running_loop()
        task = asyncio.current_task()
        self._query_thread_loop = loop
        self._query_thread_task = task
        try:
            async with self._clone_client_for_query_tasks() as client:
                await self._poll_query_tasks(client=client, track_tasks=False)
        finally:
            if self._query_thread_task is task:
                self._query_thread_task = None
                self._query_thread_loop = None

    def _request_query_task_thread_stop(self) -> None:
        if self._query_thread_stop.is_set():
            return
        self._query_thread_stop.set()
        loop = self._query_thread_loop
        task = self._query_thread_task
        if loop is not None and task is not None and not task.done():
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(task.cancel)

    async def _stop_query_task_thread(self, *, deadline: float) -> None:
        self._request_query_task_thread_stop()
        thread = self._query_thread

        if thread is None or not thread.is_alive():
            return

        await asyncio.to_thread(thread.join, self._remaining_shutdown_time(deadline))
        if thread.is_alive():
            raise RuntimeError(
                "worker shutdown timed out while stopping the query poller thread; "
                "the worker registration remains active"
            )

    @_with_storage_admission_retries
    async def run(self) -> None:
        """Register the worker and poll until `stop()` is called or the task is cancelled.

        SIGTERM and SIGINT (Ctrl+C) stop the worker as `stop()` does: it
        finishes its running tasks for up to `shutdown_timeout` seconds and
        then returns. A second signal ends the process at once. This holds for
        a worker on the main thread, unless the application handles the
        signal itself.
        """
        with stop_signals.watch(self) as stopped_by_signal:
            self._begin_run()
            try:
                await self._register_for_run()
            except Exception as error:
                if not stopped_by_signal():
                    raise
                log.debug("worker %s stopped before it was registered: %s", self.worker_id, error)
                await self.stop()
                return
            await self._run_registered()

    async def _run_registered(self) -> None:

        try:
            if self._stop.is_set():
                return
            loops = [*self._start_run_pollers(), self._follow_worker_answers()]
            self._poller_tasks.update(loops)

            try:
                await asyncio.gather(*loops)
            except asyncio.CancelledError:
                if not self._stop.is_set():
                    raise
        finally:
            primary_error = sys.exc_info()[1]
            primary_traceback = primary_error.__traceback__ if primary_error is not None else None
            if isinstance(primary_error, Exception):
                self._status.failed("runtime")
            try:
                await self.stop()
            except BaseException as shutdown_error:
                if primary_error is not None:
                    raise primary_error.with_traceback(primary_traceback) from shutdown_error
                raise

    def _follow_worker_answers(self) -> asyncio.Task[None]:
        loop = asyncio.get_running_loop()

        def answered(route: str, status: int) -> None:
            error = self._refused_token.answered(route, status)
            if error is not None and self._refused_token_error is None:
                self._refused_token_error = error
                # The query thread's loop answers here too, also while this one closes.
                with contextlib.suppress(RuntimeError):
                    loop.call_soon_threadsafe(self._refused_token_seen.set)

        observers = getattr(self.client, "_worker_answer_observers", None)
        if not isinstance(observers, dict):
            observers = {}
        observers[self.worker_id] = answered
        return asyncio.create_task(self._stop_at_refused_token(observers))

    async def _stop_at_refused_token(self, observers: dict[str, Callable[[str, int], None]]) -> None:
        waits = [asyncio.create_task(self._stop.wait()), asyncio.create_task(self._refused_token_seen.wait())]
        try:
            await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
        finally:
            observers.pop(self.worker_id, None)
            for wait in waits:
                wait.cancel()
            await asyncio.gather(*waits, return_exceptions=True)
        if self._refused_token_error is not None and not self._stop.is_set():
            log.error("worker %s stopping: %s", self.worker_id, self._refused_token_error)
            raise self._refused_token_error

    async def _register_through_transients(self) -> None:
        """Register, repeating through transient runtime failures (sdk-php#448).

        A runtime that is warming up or briefly unavailable (for example
        native Server's ``503 storage_unavailable``) must not end the worker.
        Discovery and registration are repeated whole with the shared backoff;
        any other failure is raised. Shutdown interrupts the wait and surfaces
        the last failure.
        """
        failures = 0
        while True:
            try:
                await self._register()
                self._server_link.answered()
                self._say_started()
                return
            except Exception as error:
                # Discovery failures arrive wrapped as a compatibility error;
                # a cluster-info read is transient on any 5xx or connection error.
                cause = error.__cause__ if isinstance(error, RuntimeError) else None
                if not (_transient_runtime_error(error) or cause is not None and _transient_discovery_error(cause)):
                    raise
                if self._stop.is_set():
                    raise
                failures += 1
                delay = _transient_backoff(failures, cause if cause is not None else error)
                failed = cause if cause is not None else error
                summary = (connection_problem(failed, getattr(self.client, "base_url", None))
                           or _poll_error_summary(failed))
                self._server_link.failed("the worker can't register yet", summary)
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self._stop.wait(), timeout=delay)
                if self._stop.is_set():
                    raise

    async def _registered_again(self, error: Exception, asked_at: float) -> bool:
        """Whether this worker is registered again, if `error` says that the Server doesn't know it.

        That happens when the Server starts with another database, or deletes a registration
        without heartbeats, for example of a computer that slept for a day. No other process
        holds the worker ID then. A Server that refuses the new registration ends the worker,
        as it does at the start. `asked_at` is the refused request's `time.perf_counter()`.
        """
        if not _registration_unknown(error):
            return False
        async with self._register_again_lock:
            last = self._registered_again_at
            if last is not None and asked_at <= last:
                return True  # Another request of this worker has done it since.
            again = last is not None and time.perf_counter() - last < _REGISTER_AGAIN_MEMORY_SECONDS
            self._register_again_waits = self._register_again_waits + 1 if again else 0
            delay = min(_REGISTER_AGAIN_MAX_SECONDS, 2.0 ** (self._register_again_waits - 1)) if again else 0.0
            if self._stop.is_set() or self._registration_refused:
                return False
            log.warning("the Server no longer knows worker %s; the worker registers again%s",
                        self.worker_id, f" in {delay:.0f} s" if delay else "")
            if delay:
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self._stop.wait(), timeout=delay)
                    return False
            # The Server can have an empty database, and then none of the runs.
            self._sticky_cache.clear()
            try:
                await self._register_through_transients()
            except Exception as refusal:
                if self._stop.is_set():
                    return False
                self._registration_refused = True
                log.error("worker %s stopping: the Server refused to register it again: %s",
                          self.worker_id, _poll_error_summary(refusal))
                raise
            self._registered_again_at = time.perf_counter()
        return True

    async def _register_for_run(self) -> None:
        try:
            await self._register_through_transients()
        except BaseException as error:
            if isinstance(error, Exception):
                self._status.failed("registration")
                if not self._stop.is_set():
                    summary = (_poll_error_summary(error)
                               if isinstance(error, ServerError | Unauthorized | httpx.TransportError)
                               else f"{type(error).__name__}: {error}")
                    log.error("worker %s stopping: registration failed with a non-retryable error: %s",
                              self.worker_id, summary)
            if self._shutdown_task is None:
                # run() leaves no shutdown behind a failed registration.
                self._cancel_status_tick()
            raise
        finally:
            self._registration_done.set()

    def _say_started(self) -> None:
        """Tell the person who starts this worker that it runs, and for what."""
        if self._said_started:
            return
        self._said_started = True
        message = (
            f"worker {self.worker_id} started and waits for tasks: task queue {self.task_queue}, "
            f"workflows {sorted(self.workflows)}, activities {sorted(self.activities)}"
        )
        log.info(message)
        if not log.hasHandlers():
            # Python shows only warnings until the application configures logging.
            print(message, file=sys.stderr, flush=True)

    def _start_run_pollers(self) -> list[asyncio.Task[None]]:
        roles: list[tuple[str, Coroutine[Any, Any, None] | None]] = [("heartbeat", self._heartbeat_loop())]
        if self.workflows:
            roles.append(("workflow_poll", self._poll_workflow_tasks()))
        if self.activities:
            roles.append(("activity_poll", self._poll_activity_tasks()))
        query_thread = False
        if self.workflows and self._query_tasks_supported:
            query_thread = self._can_clone_client_for_query_tasks()
            roles.append(("query_poll", None if query_thread else self._poll_query_tasks()))
        self._status.roles_started(role for role, _ in roles)
        loops = []
        for role, loop in roles:
            if loop is not None:
                loops.append(self._start_status_role(role, loop))
                if role == "activity_poll":
                    self._activity_poller = loops[-1]
        if query_thread:
            self._start_query_task_thread()
        return loops

    async def _heartbeat_loop(self) -> None:
        """Periodically refresh the server-side worker registration.

        Reports current task-slot availability and basic process-level
        metrics so the worker management API, CLI worker listing, and
        Waterline Worker Status view can show free-slot counts and
        process health alongside ``last_heartbeat_at``. Cadence is the
        server-advertised ``heartbeat_interval_seconds`` (default 60s,
        bounded to [1s, 1h] cluster-wide) so workers stop being
        considered for task dispatch when they miss enough heartbeats.
        """
        while not self._stop.is_set():
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=self._heartbeat_interval)
            if self._stop.is_set():
                return
            ack = await self._send_heartbeat()
            if isinstance(ack, dict):
                advertised = ack.get("heartbeat_interval_seconds")
                if isinstance(advertised, int) and advertised > 0:
                    self._heartbeat_interval = float(advertised)

    async def _send_heartbeat(self) -> Any:
        """Send one heartbeat; return its acknowledgement, or ``None`` after a logged failure."""
        self._status.request_started("heartbeat")
        asked_at = time.perf_counter()
        try:
            ack = await self.client.heartbeat_worker(
                worker_id=self.worker_id,
                task_slots=self._current_task_slots(),
                process_metrics=self._current_process_metrics(),
            )
        except asyncio.CancelledError:
            self._status.request_abandoned("heartbeat")
            raise
        except Exception as e:
            if self._stop.is_set():
                self._status.request_abandoned("heartbeat")
            else:
                self._status.request_failed("heartbeat", e)
            if _is_storage_admission_error(e) and not self._stop.is_set():
                raise
            if await self._registered_again(e, asked_at):
                return None
            if _server_lost(e):
                self._server_link.failed("the worker lost the Server", _outage_summary(e, "heartbeat"))
            else:
                log.log(logging.ERROR if _auth_refusal(e) else logging.WARNING,
                        "worker heartbeat failed: %s", _poll_error_summary(e))
            return None
        self._status.request_succeeded("heartbeat")
        return ack

    def _current_task_slots(self) -> dict[str, int]:
        return {
            "workflow_available": max(
                0, self.max_concurrent_workflow_tasks - self._workflow_reserved
            ),
            "activity_available": max(
                0, min(self.max_concurrent_activity_tasks - self._activity_inflight,
                       self.max_concurrent_activity_tasks - len(self._remote_activity_threads)
                       - len(self._remote_activity_processes)),
            ),
            "session_available": max(
                0, self.max_concurrent_worker_sessions
                - sum(session.active for session in self._worker_sessions.values())
            ),
        }

    def _current_process_metrics(self) -> dict[str, Any]:
        import os
        import socket

        now = time.time()
        metrics: dict[str, Any] = {
            "process_uptime_seconds": int(now - self._process_started_at),
            "process_id": os.getpid(),
            "process_started_at": self._process_started_at_iso,
        }

        # ``memory_bytes`` is the *current* resident set size, not the
        # lifetime peak. ``resource.getrusage().ru_maxrss`` is the high-
        # water mark since the process started, which masks freed memory
        # and never decreases — wrong shape for a heartbeat metric meant
        # to show what the worker is using right now. On Linux we read
        # the second field of ``/proc/self/statm`` (resident pages) and
        # multiply by the page size. Platforms without ``/proc`` get no
        # ``memory_bytes`` field rather than a misleading lifetime peak.
        if sys.platform.startswith("linux"):
            try:
                with open("/proc/self/statm") as statm:
                    fields = statm.read().split()
                if len(fields) >= 2:
                    metrics["memory_bytes"] = int(fields[1]) * os.sysconf("SC_PAGE_SIZE")
            except (OSError, ValueError):
                pass

        # ``cpu_percent`` is the share of wall time the process spent on
        # CPU during the interval since the previous heartbeat — not the
        # lifetime average, which converges to a fixed value and stops
        # tracking live load. The first sample bootstraps from process
        # start so the very first heartbeat still has a number.
        try:
            import resource

            usage = resource.getrusage(resource.RUSAGE_SELF)
            cpu_seconds = float(usage.ru_utime) + float(usage.ru_stime)
            if self._last_cpu_sample_at is None:
                interval = max(0.001, now - self._process_started_at)
                delta_cpu = max(0.0, cpu_seconds)
            else:
                interval = max(0.001, now - self._last_cpu_sample_at)
                delta_cpu = max(0.0, cpu_seconds - self._last_cpu_total_seconds)
            metrics["cpu_percent"] = max(
                0.0, min(100.0, round((delta_cpu / interval) * 100.0, 2))
            )
            self._last_cpu_sample_at = now
            self._last_cpu_total_seconds = cpu_seconds
        except (ImportError, OSError):
            # ``resource`` is POSIX-only — Windows skips the CPU sample
            # but still reports pid + uptime + host so the operator
            # surface stays populated.
            pass

        try:
            host = socket.gethostname()
        except Exception:
            host = ""
        if isinstance(host, str) and host != "":
            metrics["host"] = host[:255]

        return metrics

    @_with_storage_admission_retries
    async def run_until(
        self,
        *,
        workflow_id: str,
        timeout: float = 60.0,
        poll_interval: float = 0.5,
    ) -> WorkflowExecution:
        """Run this worker until a workflow reaches a terminal state.

        This is intended for examples, smoke tests, and single-workflow scripts.
        Long-running workers should call :meth:`run` and coordinate shutdown from
        their process supervisor. ``timeout`` includes registration and runtime
        admission pauses; shutdown retains its separate drain timeout.
        """
        background_tasks: list[asyncio.Task[Any]] = []
        deadline = asyncio.get_running_loop().time() + timeout
        startup_completed = False
        waiting = WaitingRun(self.client, workflow_id, timeout)

        self._begin_run()
        try:
            await self._register_within(timeout)

            startup_completed = True
            if self._stop.is_set():
                raise asyncio.CancelledError
            background_tasks.extend(self._start_run_until_background())
            self._poller_tasks.update(background_tasks)
            run_until_loop = asyncio.create_task(
                self._run_until_loop(
                    workflow_id=workflow_id,
                    timeout=timeout,
                    poll_interval=poll_interval,
                )
            )
            self._poller_tasks.add(run_until_loop)
            background_tasks.append(asyncio.create_task(self._explain_wait(waiting)))
            self._poller_tasks.add(background_tasks[-1])
            return await asyncio.wait_for(
                run_until_loop, timeout=max(0.0, deadline - asyncio.get_running_loop().time()),
            )
        except asyncio.TimeoutError as error:
            if not startup_completed:
                raise TimeoutError(
                    f"worker {self.worker_id} startup did not finish within the "
                    f"{timeout}s workflow wait budget for {workflow_id}"
                ) from error
            raise TimeoutError(
                waiting.explained(f"workflow {workflow_id} not terminal after {timeout}s")
            ) from error
        finally:
            primary_error = sys.exc_info()[1]
            primary_traceback = primary_error.__traceback__ if primary_error is not None else None
            try:
                await self.stop()
            except BaseException as shutdown_error:
                if primary_error is not None:
                    raise primary_error.with_traceback(primary_traceback) from shutdown_error
                raise

    async def _register_within(self, timeout: float) -> None:
        try:
            await asyncio.wait_for(self._register_through_transients(), timeout=timeout)
        except Exception:
            self._status.failed("registration")
            raise
        finally:
            self._registration_done.set()

    def _start_run_until_background(self) -> list[asyncio.Task[None]]:
        query_tasks = bool(self.workflows and self._query_tasks_supported)
        query_thread = query_tasks and self._can_clone_client_for_query_tasks()
        self._status.roles_started(("heartbeat", "query_poll") if query_tasks else ("heartbeat",))
        tasks = [self._start_status_role("heartbeat", self._heartbeat_loop())]
        if query_thread:
            self._start_query_task_thread()
        elif query_tasks:
            tasks.append(self._start_status_role("query_poll", self._poll_query_tasks()))
        return tasks

    @staticmethod
    async def _explain_wait(waiting: WaitingRun) -> None:
        while (delay := waiting.next_check()) != float("inf"):
            await asyncio.sleep(delay)
            await waiting.check()

    async def _run_until_loop(
        self,
        *,
        workflow_id: str,
        timeout: float,
        poll_interval: float,
    ) -> WorkflowExecution:
        """Poll the registered task lanes concurrently until the workflow is terminal.

        The workflow and activity lanes each keep their own long-poll open, as
        :meth:`run` does. A lane that waited on the other would leave an
        activity retry, which schedules no workflow task, behind a full empty
        workflow poll window (sdk-python#416). The workflow is described before
        the first poll and again after each poll returns. A lane polls again
        only after a description that started after its own poll result, so no
        lane polls past a terminal workflow. It is also described about once a
        second while both polls are open, because another worker on the queue
        can take the workflow's tasks and complete it.
        """
        deadline = time.monotonic() + timeout
        failures = {kind: _PollFailureBackoff(self._server_link) for kind in ("workflow", "activity")}
        # One condition guards two monotonic counters. A lane takes the next
        # report ticket; the loop snapshots the latest ticket before each
        # description and publishes it afterwards. No signal is ever cleared,
        # so a report cannot be lost between rounds.
        rounds = asyncio.Condition()
        state = {"reported": 0, "described": 0, "closed": 0}

        async def report_progress() -> None:
            # Python < 3.12 wait_for() can swallow a cancellation that races a
            # completed wait, so a lane also stops on its own when the worker
            # stops or this loop has exited.
            if self._stop.is_set():
                raise asyncio.CancelledError
            async with rounds:
                state["reported"] += 1
                ticket = state["reported"]
                rounds.notify_all()
                await rounds.wait_for(lambda: state["described"] >= ticket or state["closed"] == 1)
            if state["closed"] or self._stop.is_set():
                raise asyncio.CancelledError

        async def wait_for_report() -> None:
            async with rounds:
                await rounds.wait_for(lambda: state["reported"] > state["described"])

        read = WaitingReads(self.client, f'workflow "{workflow_id}"', deadline - time.monotonic())

        async def terminal_description() -> WorkflowExecution | None:
            desc = await read(functools.partial(self.client.describe_workflow, workflow_id))
            if self._stop.is_set():
                raise asyncio.CancelledError
            if (desc.status or "").lower() in _TERMINAL_WORKFLOW_STATUSES:
                return desc
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"workflow {workflow_id} not terminal after {timeout}s (status={desc.status})"
                )
            return None

        async def workflow_lane() -> None:
            while not self._stop.is_set():
                await self._reserve_workflow_capacity()
                try:
                    poll_start = time.perf_counter()
                    task = await self.client.poll_workflow_task(
                        worker_id=self.worker_id,
                        task_queue=self.task_queue,
                        timeout=self._poll_timeout,
                        build_id=self.build_id,
                        task_kinds=self._workflow_poll_task_kinds(),
                        history_page_size=WORKFLOW_HISTORY_PAGE_SIZE,
                        **self._workflow_protocol_options(),
                    )
                except BaseException as error:
                    self._release_workflow_capacity()
                    if isinstance(error, Exception) and await self._retry_run_until_poll_refusal(
                        error, "workflow", poll_start, deadline, failures["workflow"],
                    ):
                        await report_progress()
                        continue
                    raise
                failures["workflow"].reset()
                if self._stop.is_set():
                    self._release_workflow_capacity()
                    raise asyncio.CancelledError
                if task is None:
                    self._release_workflow_capacity()
                    self._record_poll_metrics(
                        "workflow",
                        "empty",
                        time.perf_counter() - poll_start,
                    )
                    await report_progress()
                    await asyncio.sleep(poll_interval)
                    continue

                try:
                    workflow_task_kind = self._polled_workflow_task_kind(task)
                except Exception:
                    self._release_workflow_capacity()
                    raise
                self._record_poll_metrics(
                    workflow_task_kind,
                    "task",
                    time.perf_counter() - poll_start,
                )
                dispatched = self._admit_or_hold_workflow_work(task, workflow_task_kind)
                await asyncio.shield(dispatched)
                await report_progress()
            raise asyncio.CancelledError

        async def activity_lane() -> None:
            while not self._stop.is_set():
                self._validate_cooperative_activity_handlers()
                if len(self._remote_activity_processes) >= self.max_concurrent_activity_tasks:
                    await asyncio.sleep(poll_interval)
                    continue
                poll_start = time.perf_counter()
                try:
                    task = await self.client.poll_activity_task(
                        worker_id=self.worker_id,
                        task_queue=self.task_queue,
                        timeout=self._poll_timeout,
                        build_id=self.build_id,
                        release_provisional=self._stop.is_set,
                    )
                except Exception as error:
                    if await self._retry_run_until_poll_refusal(
                        error, "activity", poll_start, deadline, failures["activity"],
                    ):
                        await report_progress()
                        continue
                    raise
                failures["activity"].reset()
                if self._stop.is_set():
                    raise asyncio.CancelledError
                self._record_poll_metrics(
                    "activity",
                    "task" if task is not None else "empty",
                    time.perf_counter() - poll_start,
                )
                if task is None:
                    await report_progress()
                    await asyncio.sleep(poll_interval)
                    continue

                await asyncio.shield(self._track(self._run_until_activity_task(task)))
                await report_progress()
            raise asyncio.CancelledError

        desc = await terminal_description()
        if desc is not None:
            return desc
        lanes: list[asyncio.Task[None]] = []
        if self.workflows:
            lanes.append(asyncio.create_task(workflow_lane()))
        if self.activities:
            lanes.append(asyncio.create_task(activity_lane()))
        try:
            while not self._stop.is_set():
                if lanes:
                    waiter = asyncio.create_task(wait_for_report())
                    try:
                        done, _ = await asyncio.wait(
                            [waiter, *lanes], timeout=max(poll_interval, 1.0), return_when=asyncio.FIRST_COMPLETED,
                        )
                    finally:
                        waiter.cancel()
                    for lane in lanes:
                        if lane in done:
                            # A lane ends only by raising: a poll failure, the
                            # caller's deadline, or stop.
                            lane.result()
                            raise asyncio.CancelledError
                else:
                    await asyncio.sleep(poll_interval)
                async with rounds:
                    # Every report up to this ticket arrived before this
                    # description starts; later reports wait for the next one.
                    round_ticket = state["reported"]
                desc = await terminal_description()
                if desc is not None:
                    return desc
                async with rounds:
                    state["described"] = max(state["described"], round_ticket)
                    rounds.notify_all()
            raise asyncio.CancelledError
        finally:
            state["closed"] = 1
            for lane in lanes:
                lane.cancel()
            if lanes:
                async with rounds:
                    rounds.notify_all()
                await asyncio.gather(*lanes, return_exceptions=True)

    async def _retry_run_until_poll_refusal(
        self, error: Exception, kind: str, poll_start: float, deadline: float,
        failures: _PollFailureBackoff,
    ) -> bool:
        delay = _backend_lock_poll_delay(
            error, kind, self.task_queue, getattr(self.client, "namespace", None),
        )
        if delay is None:
            if not _transient_runtime_error(error):
                return False
            delay = 0
        self._record_poll_metrics(kind, "error", time.perf_counter() - poll_start)
        backoff = failures.retry_delay(error, kind, minimum_delay=delay)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise asyncio.TimeoutError
        # Both the public caller timer and this local wait retain their original
        # deadline. Stop interrupts the backoff without another poll or dispatch.
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self._stop.wait(), timeout=min(backoff, remaining))
        if time.monotonic() >= deadline:
            raise asyncio.TimeoutError
        return True

    @_protected_diagnostics_scope
    async def _run_until_activity_task(self, task: dict[str, Any]) -> None:
        # run_until() dispatches activities here instead of through
        # _dispatch_activity_task, so record the Server-computed age too (#188).
        self._record_task_schedule_to_start("activity", task)
        task_start = time.perf_counter()
        outcome = "error"
        self._activity_inflight += 1
        claim = _current_activity_claim.set(task)
        try:
            outcome = await self._run_activity_task(task)
        finally:
            _current_activity_claim.reset(claim)
            self._activity_inflight = max(0, self._activity_inflight - 1)
            self._record_task_metrics("activity", outcome, time.perf_counter() - task_start)

    @property
    def activity_spawn_timeout(self) -> float:
        """Seconds a cooperative activity callback process may take to report readiness.

        A cooperative worker runs each activity in a supervised spawn-context
        process. The default is 30 seconds, or
        ``DURABLE_WORKFLOW_ACTIVITY_SPAWN_TIMEOUT`` when set. Assign a
        positive number before running the worker to change it. A start that
        misses the wait had not reported its handler started: the worker stops
        and joins the process, then releases the claim as a retryable
        ``worker_lost`` failure.
        """
        configured: float | None = getattr(self, "_activity_spawn_timeout", None)
        if configured is None:
            configured = _activity_spawn_timeout_from_environment()
            self._activity_spawn_timeout = configured
        return configured

    @activity_spawn_timeout.setter
    def activity_spawn_timeout(self, value: float) -> None:
        self._activity_spawn_timeout = validate_spawn_readiness_timeout(value)

    def _begin_run(self) -> None:
        refuse_in_starting_process()
        if self._run_started:
            raise RuntimeError("worker is already running or has already run: create a new Worker")
        if self._stop.is_set():
            raise RuntimeError("worker cannot run after stop() has been called")
        # Refuse a malformed environment setting before claiming any work.
        _ = self.activity_spawn_timeout
        self._run_started = True
        self._status.run_started()
        self._status_tick_task = asyncio.get_running_loop().create_task(self._status_tick_loop())
        payload_observers = getattr(self.client, "_workflow_payload_observers", None)
        if isinstance(payload_observers, dict):
            payload_observers[self.worker_id] = self._renew_workflow_payload_lease

    def status(
        self,
        *,
        event_loop_stall_seconds: float = DEFAULT_EVENT_LOOP_STALL_SECONDS,
        request_overdue_seconds: float | None = None,
        request_stall_seconds: float | None = None,
    ) -> WorkerStatus:
        """Return a read-only readiness and liveness snapshot of this worker.

        The snapshot performs no network I/O, claims no tasks, renews no leases
        and does not wait on the worker's event loop, so a health endpoint may
        call it from any thread, including while the event loop is stalled.

        Readiness follows this worker's own registration: it becomes ready
        once the Server acknowledges the registration, while every configured
        poller is running, the latest Server exchange of every role succeeded
        and no outstanding request is older than ``request_overdue_seconds``.
        A transient Server or network failure makes the worker unready; the
        next successful exchange of that role restores readiness. Liveness
        reports local progress: the event loop advanced within
        ``event_loop_stall_seconds``, no configured poller has exited, and no
        outstanding Server request is older than ``request_stall_seconds``.
        Idle long polls, Server outages within the transport retry budget and
        long-running activity handlers keep the worker live. Draining workers
        stay live but are not ready; stopped and failed workers are neither.

        Args:
            event_loop_stall_seconds: Maximum age of the event loop's progress
                tick before the worker is reported not live.
            request_overdue_seconds: Maximum age of one outstanding poll or
                heartbeat before the worker is reported not ready. Defaults to
                one HTTP attempt deadline: the larger of the client request
                timeout and the poll's absolute HTTP deadline.
            request_stall_seconds: Maximum age of one outstanding poll or
                heartbeat before the worker is reported not live. Defaults to
                twice the client's complete transport retry budget for one
                such request.

        Returns:
            A :class:`~durable_workflow.WorkerStatus` snapshot.
        """
        if not _positive_seconds(event_loop_stall_seconds):
            raise ValueError("event_loop_stall_seconds must be a positive finite number")
        if request_overdue_seconds is None:
            request_overdue_seconds = self._request_attempt_deadline_seconds()
        elif not _positive_seconds(request_overdue_seconds):
            raise ValueError("request_overdue_seconds must be a positive finite number")
        if request_stall_seconds is None:
            request_stall_seconds = self._default_request_stall_seconds()
        elif not _positive_seconds(request_stall_seconds):
            raise ValueError("request_stall_seconds must be a positive finite number")
        namespace = self._registration_namespace if self._registration_worker_id is not None else getattr(
            self.client, "namespace", None
        )
        return self._status.snapshot(
            worker_id=self.worker_id,
            namespace=namespace if isinstance(namespace, str) else None,
            task_queue=self.task_queue,
            event_loop_stall_seconds=float(event_loop_stall_seconds),
            request_overdue_seconds=float(request_overdue_seconds),
            request_stall_seconds=float(request_stall_seconds),
        )

    def _request_attempt_deadline_seconds(self) -> float:
        client_timeout = getattr(self.client, "timeout", None)
        request_timeout = (
            float(client_timeout)
            if isinstance(client_timeout, (int, float)) and _positive_seconds(client_timeout)
            else 60.0
        )
        poll_deadline = _worker_poll_http_timeout(self._poll_timeout) or 0.0
        return max(request_timeout, poll_deadline)

    def _default_request_stall_seconds(self) -> float:
        # One logical request may retry transport failures; only a request
        # outliving twice that complete budget indicates a local stall.
        policy = getattr(self.client, "retry_policy", None)
        attempts = getattr(policy, "max_attempts", 3)
        backoff = getattr(policy, "max_backoff_seconds", 5.0)
        attempts = attempts if isinstance(attempts, int) and attempts >= 1 else 3
        backoff = float(backoff) if isinstance(backoff, (int, float)) and _positive_seconds(backoff) else 5.0
        budget = attempts * self._request_attempt_deadline_seconds() + (attempts - 1) * backoff
        return 2.0 * budget

    async def _status_tick_loop(self) -> None:
        while True:
            self._status.loop_tick()
            await asyncio.sleep(EVENT_LOOP_TICK_SECONDS)

    def _start_status_role(self, role: str, loop: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        task = asyncio.create_task(loop)
        task.add_done_callback(lambda _: self._status.role_exited(role))
        return task

    def _record_poll_status(self, role: str, error: Exception, *, answered: bool) -> None:
        # Capacity backpressure is a Server answer for an admitted worker.
        if answered:
            self._status.request_succeeded(role)
        else:
            self._status.request_failed(role, error)

    def worker_session(self, options: WorkerSessionOptions) -> WorkerSession:
        """Return a typed lease handle held by this worker until shutdown."""
        existing = self._worker_sessions.get(options.session_id)
        if existing is not None:
            if existing.options != options:
                raise ValueError("worker session id already has different options")
            return existing
        session = WorkerSession(self.client, self.worker_id, options)
        self._worker_sessions[options.session_id] = session
        return session

    def _track_worker_session_from_task(self, task: dict[str, Any]) -> None:
        raw = task.get("worker_session")
        if not isinstance(raw, dict) or not isinstance(raw.get("session_id"), str):
            return
        try:
            options = WorkerSessionOptions.from_wire(raw)
            session = self._worker_sessions.get(options.session_id)
            if session is None:
                session = self.worker_session(options)
            session._track_leased_task()
        except (ValueError, TypeError) as error:
            log.warning("worker session metadata is invalid: %s", error)

    async def stop(self) -> None:
        """Stop polling, drain tasks, and remove the worker registration.

        Repeated calls share one shutdown result. Generation-fenced recovery
        stays within the original shutdown deadline. Unfenced deregistration
        makes one attempt and does not retry an uncertain outcome.
        """
        self._status.draining()
        self._stop.set()
        if self._shutdown_task is None:
            self._shutdown_task = asyncio.create_task(self._shutdown_and_record_status())
        await asyncio.shield(self._shutdown_task)

    async def _shutdown_and_record_status(self) -> None:
        try:
            await self._shutdown()
            self._raise_undelivered(None)
        except Exception as error:
            self._status.failed("shutdown")
            self._raise_undelivered(error)
            raise
        except BaseException:
            self._status.failed("shutdown")
            raise
        else:
            self._status.stopped()
        finally:
            self._cancel_status_tick()

    def _cancel_status_tick(self) -> None:
        tick = self._status_tick_task
        if tick is not None and not tick.done():
            tick.cancel()

    async def _shutdown(self) -> None:
        if self._run_started and not self._registration_done.is_set():
            await self._registration_done.wait()

        deadline = asyncio.get_running_loop().time() + max(0.0, self._shutdown_timeout)
        self._request_query_task_thread_stop()
        current_task = asyncio.current_task()
        pollers = [task for task in self._poller_tasks if task is not current_task]
        await self._settle_activity_poll(pollers, deadline)
        for task in pollers:
            if not task.done():
                task.cancel()
        if pollers:
            await asyncio.sleep(0)
            _, pending_pollers = await asyncio.wait(
                pollers,
                timeout=self._remaining_shutdown_time(deadline),
            )
            if pending_pollers:
                raise RuntimeError(
                    "worker shutdown timed out while stopping "
                    f"{len(pending_pollers)} async poller(s); "
                    "the worker registration remains active"
                )
            await asyncio.gather(*pollers, return_exceptions=True)

        await self._stop_query_task_thread(deadline=deadline)
        if self._in_flight:
            log.info("draining %d in-flight task(s)…", len(self._in_flight))
            in_flight = set(self._in_flight)
            _, pending = await asyncio.wait(
                in_flight,
                timeout=self._remaining_shutdown_time(deadline),
            )
            if pending and self._pending_reports:
                while pending and (grace := self._report_grace()) > 0:
                    await asyncio.wait(pending, timeout=grace, return_when=asyncio.FIRST_COMPLETED)
                    pending = {task for task in pending if not task.done()}
                # The Server still has to learn that this worker ends.
                deadline = max(deadline, asyncio.get_running_loop().time() + _REPORT_GRACE_SECONDS)
            if pending:
                self._name_activities_after_drain()
                self._local_activity_shutdown.set()
            for t in pending:
                t.cancel()
            if pending:
                log.warning("cancelled %d task(s) after shutdown timeout", len(pending))
                # A cancelled request needs a moment to close.
                await asyncio.wait(pending, timeout=1.0)
            still_running = {task for task in pending if not task.done()}
            if still_running and (self._remote_activity_processes or self._prepared_local_activity_processes):
                # Application drain has ended. Allow bounded process reaping and
                # stop-report transport without granting more callback work or
                # extending the run's original cancellation deadline.
                _, still_running = await asyncio.wait(still_running, timeout=15.0)
            if still_running:
                raise RuntimeError(
                    "worker shutdown timed out while cancelling "
                    f"{len(still_running)} in-flight task(s); "
                    "the worker registration remains active"
                )
            await asyncio.gather(*in_flight, return_exceptions=True)

        # Cancelling the asyncio await cannot stop a running Python thread.
        # Keep registration and capacity until the actual callback has returned.
        while any(not future.done() for future in self._remote_activity_threads):
            remaining = self._remaining_shutdown_time(deadline)
            if remaining <= 0:
                raise RuntimeError(
                    "worker shutdown has unconfirmed activity thread stop(s); "
                    "the worker registration remains active"
                )
            await asyncio.sleep(min(0.01, remaining))

        if self._local_activity_executor is not None:
            self._local_activity_executor.shutdown(wait=False, cancel_futures=True)
        if self._remote_activity_executor is not None:
            self._remote_activity_executor.shutdown(wait=False, cancel_futures=True)

        if self._remote_activity_processes or self._prepared_local_activity_processes:
            kind = "remote" if self._remote_activity_processes else "prepared local"
            raise RuntimeError(
                f"worker shutdown has unconfirmed {kind} callback stop(s); "
                "the worker registration remains active"
            )

        for session in self._worker_sessions.values():
            if not session.active:
                continue
            try:
                await asyncio.wait_for(
                    session.close("worker_shutdown"),
                    timeout=self._remaining_shutdown_time(deadline),
                )
            except Exception as error:
                log.warning("worker session %s close failed: %s", session.options.session_id, error)

        if self._registered:
            await self._deregister_before_deadline(deadline)
            self._registered = False
            self._clear_client_lease_token(self._registration_token)
            self._registration_token = None
            log.info("worker %s deregistered", self.worker_id)
        self._sticky_cache.clear()
        payload_observers = getattr(self.client, "_workflow_payload_observers", None)
        if (isinstance(payload_observers, dict)
                and payload_observers.get(self.worker_id) == self._renew_workflow_payload_lease):
            payload_observers.pop(self.worker_id)

    @staticmethod
    def _remaining_shutdown_time(deadline: float) -> float:
        return max(0.0, deadline - asyncio.get_running_loop().time())

    def _check_deregistration_identity(self) -> None:
        if self._deregistration_fenced and self._registration_token is None:
            raise RuntimeError("worker registration token is missing; registration removal is unconfirmed")
        if self._registration_worker_id is not None and (
            self.worker_id != self._registration_worker_id
            or getattr(self.client, "namespace", None) != self._registration_namespace
        ):
            raise RuntimeError("worker registration identity changed; registration removal is unconfirmed")

    async def _deregistration_attempt(self, remaining: float) -> tuple[float | None, Exception] | None:
        kwargs: dict[str, Any] = {}
        if self._deregistration_fenced:
            kwargs = {"registration_token": self._registration_token, "timeout": remaining}
        if isinstance(self._registration_namespace, str):
            kwargs["expected_namespace"] = self._registration_namespace
        try:
            await asyncio.wait_for(
                self.client.deregister_worker_registration(self.worker_id, **kwargs),
                timeout=remaining,
            )
        except asyncio.TimeoutError as error:
            raise RuntimeError(
                "worker shutdown timed out during deregistration; registration removal is unconfirmed"
            ) from error
        except ServerError as error:
            retry_delay = (
                error.worker_deregistration_retry_delay(self.worker_id, self._registration_token)
                if self._deregistration_fenced and self._registration_token is not None else None
            )
            if retry_delay is None:
                raise
            return float(retry_delay), error
        except (httpx.NetworkError, httpx.TimeoutException, httpx.RemoteProtocolError) as error:
            if not self._deregistration_fenced:
                raise
            return None, error
        return None

    async def _deregister_before_deadline(self, deadline: float) -> None:
        attempt = 0
        while True:
            self._check_deregistration_identity()
            remaining = self._remaining_shutdown_time(deadline)
            if remaining <= 0:
                raise RuntimeError("worker shutdown deadline exhausted; registration removal is unconfirmed")
            retry = await self._deregistration_attempt(remaining)
            if retry is None:
                return
            retry_delay, failure = retry
            delay = min(1.0, 0.1 * 2 ** min(attempt, 4)) if retry_delay is None else retry_delay
            if delay >= self._remaining_shutdown_time(deadline):
                raise RuntimeError(
                    "worker shutdown cannot retry within its deadline; registration removal is unconfirmed"
                ) from failure
            if attempt == 0:
                log.warning("worker deregistration is unconfirmed; retrying the fenced request within its deadline")
            attempt += 1
            await asyncio.sleep(delay)
