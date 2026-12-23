"""Workflow authoring primitives: decorators, context, commands, and replayer.

A workflow is a Python class registered with :func:`defn`. Its ``run`` method
is a generator that yields command dataclasses (``ScheduleActivity``,
``StartTimer``, ``StartChildWorkflow``, …) — the worker's replayer drives the
generator forward by resolving each yielded command against the current
history of the workflow run. Yield a *list* of commands to run them in
parallel.

Determinism-sensitive helpers live on the :class:`WorkflowContext` passed to
``run``: :meth:`WorkflowContext.random`, :meth:`WorkflowContext.uuid4`,
:meth:`WorkflowContext.uuid7`, :meth:`WorkflowContext.now`,
:meth:`WorkflowContext.patched`, :meth:`WorkflowContext.deprecate_patch`, and
:meth:`WorkflowContext.side_effect` all produce values that are recorded on
first execution and replayed verbatim on every subsequent replay of the same
history.
"""

from __future__ import annotations

import base64
import contextlib
import functools
import hashlib
import inspect
import json
import logging
import math
import random
import re
import uuid
import weakref
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping, Sequence
from contextvars import ContextVar
from copy import copy, deepcopy
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from pathlib import PureWindowsPath
from typing import Any, TypeVar, cast

from . import (
    _argument_comparison,
    _behavior_flags,
    _condition_input_order,
    _condition_reading,
    _condition_resolution_clock,
    _decided_selection,
    _reopened_member,
    _signal_view,
    _timeout_cleanup,
    _unyielded,
    replay_clock,
    serializer,
)
from ._cancellation_scope import DEFAULT_DELIVERY_CALL_KINDS as _SCOPE_DELIVERY_CALL_KINDS
from ._cancellation_scope import (
    CancellationScopeCapability,
    CancellationScopeHistory,
    opened_scopes,
    scope_identity,
    update_scope_requests,
    waited_scope,
)
from ._cancellation_scope import offline_capability as _offline_scope_capability
from ._cancellation_scope_history import (
    CancellationScopeDeliveryIntent,
    CommittedCancellationScopeHistory,
    ScopeBoundary,
    scoped_wait_cancellation,
)
from ._condition_fingerprint import fingerprint as _stable_condition_fingerprint
from ._condition_fingerprint import fingerprint_verdict, is_legacy
from ._continue_as_new import ContinueAsNewTargetBuild
from ._continue_as_new import valid_target as _valid_continue_as_new_target
from ._cooperative_cancellation import CancellationDelivery, read_cancellation_history
from ._failure_reporting import exception_message
from ._history_export import (
    BUNDLE_SCHEMA,
    PORTABLE_BUNDLE_SCHEMA,
    SUPPORTED_BUNDLE_SCHEMA_VERSIONS,
    TRACKED_BUNDLE_SCHEMA_VERSION,
)
from ._parallel_group_policy import POLICIES as _PARALLEL_FAILURE_POLICIES
from ._parallel_group_policy import ParallelFailurePolicy
from ._payload_protection import (
    PROTECTED_WORKFLOW_PAYLOADS,
    BoundaryKind,
    BoundPayloadProtection,
    NamespacePayloadProtection,
    PayloadProtection,
)
from ._typed_values import decode_payload_value, to_payload_value, to_payload_values, validate_annotation
from ._workflow_task_history import read_observation_history
from ._workflow_turn_replay import WorkflowTurnReplay, validated_patch_ids
from .cancellation import (
    CancellationContext,
    CancellationPolicy,
    ParentClosePolicy,
    ScopedCancellationContext,
    _canonical_activity_policy,
    _canonical_child_policies,
    _timestamp,
)
from .client import WorkflowStreamAppendItem
from .errors import (
    ActivityFailed,
    ActivityFailureCause,
    AvroNotInstalledError,
    CancellationScopeCancelled,
    CancellationScopeNotSupported,
    ChildWorkflowCancelled,
    ChildWorkflowFailed,
    ChildWorkflowTerminated,
    ContinueAsNewTargetUnsupported,
    DuplicateRegistrationError,
    DurableOperationCancelled,
    InvalidWorkflowDefinition,
    NexusOperationFailed,
    NonDeterministicReplayError,
    PayloadProtectionError,
    PayloadTypeMismatch,
    QueryFailed,
    ReplayClockUnavailable,
    SagaCompensationFailed,
    ServiceOperationsUnavailable,
    SignalHandlerFailed,
    SignalHandlerUnavailable,
    TypedValueError,
    UpdateHandlerUnavailable,
    WorkflowCancelled,
    WorkflowEntryArgumentsMismatchError,
    WorkflowPayloadDecodeError,
    WorkflowSourceLocation,
    WorkflowTimeoutCleanupRequested,
    _cancellation_requested,
    validate_signal_name,
)
from .external_storage import ExternalPayloadCache, ExternalStorageDriver
from .history_bundle_verify import _verified_portable_replay_body
from .nexus import NexusOperationResult, stable_nexus_idempotency_key
from .worker_session import WorkerSessionOptions

_WorkflowT = TypeVar("_WorkflowT")

#: How many steps a workflow can start in cancelled scopes without other progress.
_MAX_CANCELLED_SCOPE_STEPS = 1000


class CancelledScopeLoop(RuntimeError):
    """The workflow keeps starting steps in a cancelled scope. The task fails."""


def _authored_cancellation_scope() -> str:
    context = _ACTIVE_WORKFLOW_REPLAY.get()
    return context._cancellation_scope_id if context is not None else "root"


def _authored_shieldable_scope() -> str:
    """The scope of a step that the Server admits in no cancelled scope, not even as cleanup."""
    context = _ACTIVE_WORKFLOW_REPLAY.get()
    if context is None:
        return "root"
    if context._cancellation_shield_depth > context._cancellation_scope_shield_depth:
        return context._uncancelled_scope(context._cancellation_scope_id)
    return context._cancellation_scope_id


def _authored_scope_cleanup() -> dict[str, str] | None:
    context = _ACTIVE_WORKFLOW_REPLAY.get()
    if context is None or context._cancellation_shield_depth < 1:
        return None
    cancellation = context._cancellation_context
    if not isinstance(cancellation, ScopedCancellationContext):
        return None
    proof = context._scope_cleanup_proofs.get(cancellation.scope_id)
    if proof is None:
        raise LocalActivityExecutionAborted("scoped cleanup requires its consumed original delivery")
    return dict(proof)


_REGISTRY: dict[str, type] = {}

MESSAGE_STREAM_SIGNAL = "__durable_workflow_message_stream"
MESSAGE_STREAM_SCHEMA = "durable-workflow.v2.message-stream.message"
MESSAGE_STREAM_CURSOR_SCHEMA = "durable-workflow.v2.message-stream.cursor"
MESSAGE_STREAM_MAX_BATCH = 100


def _validate_workflow_entrypoint(cls: type) -> None:
    entrypoint = getattr(cls, "run", None)
    if not callable(entrypoint):
        return
    targets = [inspect.unwrap(entrypoint)]
    if not inspect.isroutine(targets[0]):
        targets.append(inspect.unwrap(targets[0].__call__))
    if any(inspect.iscoroutinefunction(target) or inspect.isasyncgenfunction(target) for target in targets):
        name = getattr(cls, "__workflow_name__", cls.__name__)
        raise InvalidWorkflowDefinition(
            f"unsupported_workflow_entrypoint: workflow {name!r} ({cls.__qualname__}.run) "
            "must use a synchronous function or generator; yield durable commands instead of async def."
        )


def _validate_workflow_result(value: Any, cls: type) -> None:
    if inspect.isawaitable(value) or inspect.isasyncgen(value):
        if inspect.iscoroutine(value):
            value.close()
        raise InvalidWorkflowDefinition(
            f"unsupported_workflow_result: {cls.__qualname__}.run returned an async value; "
            "use a synchronous result or yield durable commands."
        )


def _workflow_handler_registries(
    cls: type,
) -> tuple[dict[str, str], dict[str, str], dict[str, str], dict[str, str]]:
    handlers: dict[str, dict[str, str]] = {kind: {} for kind in ("signal", "query", "update", "update_validator")}
    for attr in dir(cls):
        if attr.startswith("_"):
            continue
        member = getattr(cls, attr, None)
        for kind, registry in handlers.items():
            wire_name = getattr(member, f"__{kind}_name__", None)
            if not isinstance(wire_name, str) or not wire_name:
                continue
            if not callable(member):
                raise InvalidWorkflowDefinition(f"workflow {cls.__qualname__}.{attr} handler must be callable")
            target = inspect.unwrap(member)
            if not inspect.isroutine(target) and callable(target):
                target = inspect.unwrap(target.__call__)
            if (
                (inspect.iscoroutinefunction(target) and kind not in {"query", "update_validator"})
                or inspect.isasyncgenfunction(target)
                or inspect.isgeneratorfunction(target)
            ):
                name = getattr(cls, "__workflow_name__", cls.__name__)
                raise InvalidWorkflowDefinition(
                    f"unsupported_workflow_handler: workflow {name!r} ({cls.__qualname__}.{attr}) "
                    f"{kind} handler {wire_name!r} must be synchronous; yield durable commands from run()."
                )
            if kind == "signal" and wire_name == MESSAGE_STREAM_SIGNAL:
                raise ValueError(f"signal name {wire_name!r} is reserved by the workflow runtime")
            if wire_name in registry:
                owner = f"{cls.__module__}.{cls.__qualname__}"
                raise DuplicateRegistrationError(
                    kind, wire_name, f"{owner}.{registry[wire_name]}", f"{owner}.{attr}",
                )
            registry[wire_name] = attr
    return handlers["signal"], handlers["query"], handlers["update"], handlers["update_validator"]


def _invoke_workflow_handler(
    handler: Callable[..., Any], args: list[Any], cls: type, method: str, *, allow_async: bool = False,
) -> Any:
    return _validate_workflow_handler_result(handler(*args), cls, method, allow_async=allow_async)


def _bind_handler_arguments(handler: Callable[..., Any], args: list[Any]) -> tuple[Callable[..., Any], list[Any]]:
    """Convert a typed handler's arguments before calling it.

    Returns the undecorated bound method and its converted arguments, so a
    :class:`TypedValueError` raised here means the arguments do not bind, never
    that the handler body failed. Untyped handlers are returned unchanged.
    """
    convert = getattr(handler, "__typed_workflow_convert__", None)
    original = getattr(handler, "__typed_workflow_method__", None)
    owner = getattr(handler, "__self__", None)
    if convert is None or original is None or owner is None:
        return handler, list(args)
    return original.__get__(owner), convert(tuple(args))


def _validate_workflow_handler_result(result: Any, cls: type, method: str, *, allow_async: bool = False) -> Any:
    if (
        (inspect.isawaitable(result) and not allow_async)
        or inspect.isasyncgen(result)
        or inspect.isgenerator(result)
    ):
        if inspect.iscoroutine(result) or inspect.isgenerator(result):
            result.close()
        name = getattr(cls, "__workflow_name__", cls.__name__)
        raise InvalidWorkflowDefinition(
            f"unsupported_workflow_handler_result: workflow {name!r} ({cls.__qualname__}.{method}) "
            "returned an async or generator value; handlers must return synchronous values."
        )
    return result


_TYPED_HANDLER_KINDS = ("signal", "query", "update", "update_validator")


def _type_workflow_methods(cls: type) -> None:
    """Wrap run and every handler so their arguments decode to annotations."""
    from ._typed_values import typed_method

    entrypoint = getattr(cls, "run", None)
    if inspect.isfunction(entrypoint):
        cls.run = typed_method(entrypoint, 2)  # type: ignore[attr-defined]
    for attr in dir(cls):
        if attr.startswith("_"):
            continue
        member = getattr(cls, attr, None)
        if not any(isinstance(getattr(member, f"__{kind}_name__", None), str) for kind in _TYPED_HANDLER_KINDS):
            continue
        if isinstance(inspect.getattr_static(cls, attr), staticmethod | classmethod):
            raise TypeError(
                f"typed workflow {cls.__qualname__}.{attr}: handlers must be instance methods to decode arguments"
            )
        if inspect.isfunction(member):
            setattr(cls, attr, typed_method(member, 1))


def defn(*, name: str, typed: bool = False) -> Callable[[type[_WorkflowT]], type[_WorkflowT]]:
    """Register a class as a workflow type under a language-neutral name.

    Scans the class for ``@signal``, ``@query``, and ``@update`` decorated
    methods and builds registries at decoration time so worker-side dispatch
    can use stable receiver names without re-inspecting the class on every
    history event or control-plane request.

    With ``typed=True``, the arguments of ``run`` (after ``ctx``) and of every
    signal, query, update and update-validator handler are decoded to their
    annotations, with the rules :func:`durable_workflow.activity.defn`
    documents for ``typed=True``. A mismatch raises
    :class:`~durable_workflow.errors.TypedValueError` when the method is
    called. Without it, methods keep receiving plain values.
    """

    def wrap(cls: type[_WorkflowT]) -> type[_WorkflowT]:
        if typed:
            _type_workflow_methods(cls)
        cls.__workflow_name__ = name  # type: ignore[attr-defined]
        _validate_workflow_entrypoint(cls)
        signals, queries, updates, update_validators = _workflow_handler_registries(cls)
        cls.__workflow_signals__ = signals  # type: ignore[attr-defined]
        cls.__workflow_queries__ = queries  # type: ignore[attr-defined]
        cls.__workflow_updates__ = updates  # type: ignore[attr-defined]
        cls.__workflow_update_validators__ = update_validators  # type: ignore[attr-defined]
        _REGISTRY[name] = cls
        return cls

    return wrap


def signal(name: str) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Mark a workflow method as the handler for an external signal.

    Example::

        @workflow.defn(name="approval")
        class ApprovalWorkflow:
            def __init__(self) -> None:
                self.approved: bool = False

            @workflow.signal("approve")
            def on_approve(self, by: str) -> None:
                self.approved = True

    The decorated method is called by the replayer when a matching
    ``SignalReceived`` history event is observed, with the signal's
    decoded arguments unpacked into positional parameters. Handler return
    values are ignored; to expose state back to the workflow's main run
    loop, mutate ``self.*`` attributes (as ``on_approve`` does above) and
    yield the usual commands from ``run()``.
    """

    if name == MESSAGE_STREAM_SIGNAL:
        raise ValueError(f"signal name {name!r} is reserved by the workflow runtime")

    def wrap(method: Callable[..., Any]) -> Callable[..., Any]:
        method.__signal_name__ = name  # type: ignore[attr-defined]
        return method

    return wrap


def query(name: str) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Mark a workflow method as a read-only query handler.

    Query methods are invoked against replayed workflow state. They must not
    mutate ``self`` or perform I/O. The server-routed worker query path uses
    this decorator's receiver metadata and :func:`query_state` to select and
    invoke the handler after replaying durable history.

    Workers advertise ``query_tasks`` only after Server discovery reports
    ``worker_protocol.server_capabilities.query_tasks: true``. Clients check
    the same capability before dispatch and raise a typed capability or
    discovery error when the query path is unavailable.
    """

    def wrap(method: Callable[..., Any]) -> Callable[..., Any]:
        method.__query_name__ = name  # type: ignore[attr-defined]
        return method

    return wrap


def update(name: str) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Mark a workflow method as an update handler.

    The returned function also exposes ``.validator`` for the common pattern::

        @workflow.update("approve")
        def approve(self, approved: bool) -> dict: ...

        @approve.validator
        def validate_approve(self, approved: bool) -> None: ...

    The worker advertises validator metadata during registration and refuses
    to register validator-bearing workflows against a server that cannot
    enforce synchronous validation before acceptance.
    """

    def wrap(method: Callable[..., Any]) -> Callable[..., Any]:
        method.__update_name__ = name  # type: ignore[attr-defined]

        def validator(validator_method: Callable[..., Any]) -> Callable[..., Any]:
            validator_method.__update_validator_name__ = name  # type: ignore[attr-defined]
            return validator_method

        method.validator = validator  # type: ignore[attr-defined]
        return method

    return wrap


def update_validator(name: str) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Mark a workflow method as the validator for an update name."""

    def wrap(method: Callable[..., Any]) -> Callable[..., Any]:
        method.__update_validator_name__ = name  # type: ignore[attr-defined]
        return method

    return wrap


def registry() -> dict[str, type]:
    """Return a copy of workflow types registered in this process."""
    return dict(_REGISTRY)


# ── Commands yielded from a workflow ──────────────────────────────────
@dataclass
class ActivityRetryPolicy:
    """Retry policy applied to one scheduled activity call.

    The policy is snapped onto the durable activity execution when the
    workflow task completes, so later code deploys do not change the retry
    budget for an already-scheduled activity. It is a server-side durable
    retry policy, not the SDK HTTP transport retry policy.

    ``initial_interval_seconds`` and ``maximum_interval_seconds`` accept
    fractional seconds. Each generated interval is capped first, then rounded
    up to a whole second for the durable command. For example, an initial
    interval of ``0.1`` becomes one second. The explicit ``backoff_seconds``
    list instead takes integer seconds. This resolution does not guarantee
    when a worker will start the next attempt.

    ``non_retryable_error_types`` names failure types that should bypass this
    retry budget. An activity worker can also report ``non_retryable=True`` on
    a failure to stop retrying that activity execution.

    Use :meth:`exponential` for generated backoff with a finite default cap.
    The legacy constructor preserves its original omission behavior: no
    maximum is applied when ``maximum_interval_seconds`` is ``None``.
    """

    max_attempts: int = 3
    initial_interval_seconds: float = 1.0
    backoff_coefficient: float = 2.0
    maximum_interval_seconds: float | None = None
    non_retryable_error_types: list[str] = field(default_factory=list)
    backoff_seconds: list[int] | None = None

    @classmethod
    def exponential(
        cls,
        *,
        max_attempts: int = 3,
        initial_interval_seconds: float = 1.0,
        backoff_coefficient: float = 2.0,
        maximum_interval_seconds: float = 60.0,
        non_retryable_error_types: list[str] | None = None,
    ) -> ActivityRetryPolicy:
        """Generate capped backoff, counting the first attempt in ``max_attempts``.

        The maximum defaults to 60 seconds and must be finite and non-negative.
        Generated fractional intervals retain the constructor's rounding to
        whole command seconds. This factory does not change existing policies
        or the legacy constructor's defaults.
        """
        if type(max_attempts) is not int or max_attempts < 1:
            raise ValueError("max_attempts must be an integer >= 1")
        for name, value, minimum in (
            ("initial_interval_seconds", initial_interval_seconds, 0),
            ("backoff_coefficient", backoff_coefficient, 1),
            ("maximum_interval_seconds", maximum_interval_seconds, 0),
        ):
            try:
                valid = (
                    isinstance(value, (int, float)) and not isinstance(value, bool)
                    and math.isfinite(value) and value >= minimum
                )
            except OverflowError:
                valid = False
            if not valid:
                raise ValueError(f"{name} must be a finite number >= {minimum}")
        return cls(
            max_attempts=max_attempts,
            initial_interval_seconds=initial_interval_seconds,
            backoff_coefficient=backoff_coefficient,
            maximum_interval_seconds=maximum_interval_seconds,
            non_retryable_error_types=list(non_retryable_error_types or []),
        )

    def to_dict(self) -> dict[str, Any]:
        """Return the server command shape for this activity retry policy."""
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if self.initial_interval_seconds < 0:
            raise ValueError("initial_interval_seconds must be >= 0")
        if self.backoff_coefficient < 1:
            raise ValueError("backoff_coefficient must be >= 1")
        if self.maximum_interval_seconds is not None and self.maximum_interval_seconds < 0:
            raise ValueError("maximum_interval_seconds must be >= 0")

        return {
            "max_attempts": self.max_attempts,
            "backoff_seconds": self._backoff_seconds(),
            "non_retryable_error_types": [
                value.strip()
                for value in self.non_retryable_error_types
                if isinstance(value, str) and value.strip()
            ],
        }

    def _backoff_seconds(self) -> list[int]:
        if self.backoff_seconds is not None:
            return [max(0, int(seconds)) for seconds in self.backoff_seconds]

        seconds: list[int] = []
        current = self.initial_interval_seconds
        maximum = self.maximum_interval_seconds
        for _ in range(max(0, self.max_attempts - 1)):
            value = current if maximum is None else min(current, maximum)
            seconds.append(max(0, int(math.ceil(value))))
            current *= self.backoff_coefficient
        return seconds


ActivityRetryPolicyInput = ActivityRetryPolicy | Mapping[str, Any]
PayloadWarningContext = serializer.PayloadSizeWarningContext | Mapping[str, Any] | None


def _payload_warning_context(
    base: PayloadWarningContext,
    *,
    kind: str,
    task_queue: str | None = None,
    activity_name: str | None = None,
    update_name: str | None = None,
) -> dict[str, str]:
    if isinstance(base, serializer.PayloadSizeWarningContext):
        context: dict[str, str] = base.to_log_context()
    elif base is None:
        context = {}
    else:
        context = {
            str(key): str(value)
            for key, value in base.items()
            if value is not None
        }

    context["kind"] = kind
    if task_queue is not None:
        context["task_queue"] = task_queue
    if activity_name is not None:
        context["activity_name"] = activity_name
    if update_name is not None:
        context["update_name"] = update_name
    return context


def _should_use_external_storage(
    external_storage: ExternalStorageDriver | None,
    external_storage_threshold_bytes: int | None,
) -> bool:
    return external_storage is not None and external_storage_threshold_bytes is not None


def _payload_envelope(
    value: Any,
    *,
    payload_codec: str,
    size_warning: serializer.PayloadSizeWarningConfig | None,
    warning_context: PayloadWarningContext,
    external_storage: ExternalStorageDriver | None = None,
    external_storage_threshold_bytes: int | None = None,
    protection: BoundPayloadProtection | None = None,
) -> dict[str, Any]:
    if _should_use_external_storage(external_storage, external_storage_threshold_bytes):
        assert external_storage is not None
        assert external_storage_threshold_bytes is not None
        return serializer.external_storage_envelope(
            value,
            external_storage=external_storage,
            threshold_bytes=external_storage_threshold_bytes,
            codec=payload_codec,
            size_warning=size_warning,
            warning_context=warning_context,
            protection=protection,
        )
    return serializer.envelope(
        value,
        codec=payload_codec,
        size_warning=size_warning,
        warning_context=warning_context,
        protection=protection,
    )


def _payload_envelopes(
    values: Sequence[Any],
    *,
    payload_codec: str,
    size_warning: serializer.PayloadSizeWarningConfig | None,
    warning_contexts: Sequence[PayloadWarningContext],
    external_storage: ExternalStorageDriver | None = None,
    external_storage_threshold_bytes: int | None = None,
) -> list[dict[str, Any]]:
    if _should_use_external_storage(external_storage, external_storage_threshold_bytes):
        assert external_storage is not None
        assert external_storage_threshold_bytes is not None
        return serializer.external_storage_envelope_many(
            values,
            external_storage=external_storage,
            threshold_bytes=external_storage_threshold_bytes,
            codec=payload_codec,
            size_warning=size_warning,
            warning_context=warning_contexts,
        )
    return serializer.envelope_many(
        values,
        codec=payload_codec,
        size_warning=size_warning,
        warning_context=warning_contexts,
    )


def _payload_blob_or_external_envelope(
    value: Any,
    *,
    payload_codec: str,
    size_warning: serializer.PayloadSizeWarningConfig | None,
    warning_context: PayloadWarningContext,
    external_storage: ExternalStorageDriver | None = None,
    external_storage_threshold_bytes: int | None = None,
    protection: BoundPayloadProtection | None = None,
) -> str | dict[str, Any]:
    if _should_use_external_storage(external_storage, external_storage_threshold_bytes):
        assert external_storage is not None
        assert external_storage_threshold_bytes is not None
        envelope = serializer.external_storage_envelope(
            value,
            external_storage=external_storage,
            threshold_bytes=external_storage_threshold_bytes,
            codec=payload_codec,
            size_warning=size_warning,
            warning_context=warning_context,
            protection=protection,
        )
        if "external_storage" in envelope:
            return envelope
        blob = envelope.get("blob")
        return blob if isinstance(blob, str) else str(blob)

    return serializer.encode(
        value,
        codec=payload_codec,
        size_warning=size_warning,
        warning_context=warning_context,
        protection=protection,
    )


def _payload_blobs_or_external_envelopes(
    values: Sequence[Any],
    *,
    payload_codec: str,
    size_warning: serializer.PayloadSizeWarningConfig | None,
    warning_contexts: Sequence[PayloadWarningContext],
    external_storage: ExternalStorageDriver | None = None,
    external_storage_threshold_bytes: int | None = None,
) -> list[str | dict[str, Any]]:
    if _should_use_external_storage(external_storage, external_storage_threshold_bytes):
        assert external_storage is not None
        assert external_storage_threshold_bytes is not None
        envelopes = serializer.external_storage_envelope_many(
            values,
            external_storage=external_storage,
            threshold_bytes=external_storage_threshold_bytes,
            codec=payload_codec,
            size_warning=size_warning,
            warning_context=warning_contexts,
        )
        payloads: list[str | dict[str, Any]] = []
        for envelope in envelopes:
            if "external_storage" in envelope:
                payloads.append(envelope)
                continue
            blob = envelope.get("blob")
            payloads.append(blob if isinstance(blob, str) else str(blob))
        return payloads

    encoded_payloads: list[str | dict[str, Any]] = []
    encoded_payloads.extend(
        serializer.encode_many(
            values,
            codec=payload_codec,
            size_warning=size_warning,
            warning_context=warning_contexts,
        )
    )
    return encoded_payloads


@dataclass
class ChildWorkflowRetryPolicy(ActivityRetryPolicy):
    """Retry policy applied to one started child workflow call.

    This is recorded with the child workflow command and controls durable
    server-side child attempts. It is separate from SDK HTTP transport retry
    and from activity retry.
    """


ChildWorkflowRetryPolicyInput = ChildWorkflowRetryPolicy | ActivityRetryPolicy | Mapping[str, Any]


def _validate_positive_timeout(name: str, value: int | None) -> None:
    if value is None:
        return
    if value < 1:
        raise ValueError(f"{name} must be >= 1 second")


@dataclass
class ScheduleActivity:
    """Command requesting an activity task.

    Timeout fields are activity budgets, not HTTP request timeouts:
    ``start_to_close_timeout`` limits one activity attempt,
    ``schedule_to_start_timeout`` limits queue wait before an attempt starts,
    ``schedule_to_close_timeout`` limits the whole activity execution including
    retries, and ``heartbeat_timeout`` limits the gap between activity
    heartbeats.
    """

    activity_type: str
    arguments: list[Any]
    queue: str | None = None
    retry_policy: ActivityRetryPolicyInput | None = None
    start_to_close_timeout: int | None = None
    schedule_to_start_timeout: int | None = None
    schedule_to_close_timeout: int | None = None
    heartbeat_timeout: int | None = None
    worker_session: WorkerSessionOptions | None = None
    cancellation_policy: str | CancellationPolicy | None = None
    # Opt-in local decoding of the completed result. It is never encoded into
    # the command, compared, or written to history.
    result_type: Any = field(default=None, repr=False, compare=False)
    _cancellation_scope_id: str = field(
        default_factory=_authored_shieldable_scope, init=False, repr=False, compare=False,
    )
    _parallel_group_path: list[dict[str, Any]] | None = field(
        default=None,
        init=False,
        repr=False,
        compare=False,
    )

    def __post_init__(self) -> None:
        # Dataclass and Enum arguments travel as their neutral values, the
        # bytes dataclasses.asdict() and .value give. The codec refuses those
        # values, so no existing history depends on this conversion.
        self.arguments = to_payload_values(list(self.arguments))
        if self.result_type is not None:
            validate_annotation(self.result_type, "result_type")
        self._validate_cancellation_policy()

    def _validate_cancellation_policy(self) -> None:
        self.cancellation_policy = _canonical_activity_policy(self.cancellation_policy)
        if self.cancellation_policy == CancellationPolicy.ABANDON.value and (
            not isinstance(self.schedule_to_close_timeout, int)
            or isinstance(self.schedule_to_close_timeout, bool)
            or self.schedule_to_close_timeout < 1
        ):
            raise ValueError("remote activity Abandon requires a finite positive schedule_to_close_timeout")

    __hash__ = _unyielded.refuse_hash

    def to_server_command(
        self,
        task_queue: str,
        *,
        payload_codec: str = serializer.AVRO_CODEC,
        size_warning: serializer.PayloadSizeWarningConfig | None = serializer.DEFAULT_PAYLOAD_SIZE_WARNING,
        warning_context: PayloadWarningContext = None,
        external_storage: ExternalStorageDriver | None = None,
        external_storage_threshold_bytes: int | None = None,
    ) -> dict[str, Any]:
        self._validate_cancellation_policy()
        self._validate_timeouts()

        command: dict[str, Any] = {
            "type": "schedule_activity",
            "activity_type": self.activity_type,
            "arguments": _payload_envelope(
                self.arguments,
                payload_codec=payload_codec,
                size_warning=size_warning,
                warning_context=_payload_warning_context(
                    warning_context,
                    kind="activity_input",
                    task_queue=self.queue or task_queue,
                    activity_name=self.activity_type,
                ),
                external_storage=external_storage,
                external_storage_threshold_bytes=external_storage_threshold_bytes,
            ),
            "queue": self.queue or task_queue,
        }
        if self.retry_policy is not None:
            command["retry_policy"] = (
                self.retry_policy.to_dict()
                if isinstance(self.retry_policy, ActivityRetryPolicy)
                else dict(self.retry_policy)
            )
        if self.start_to_close_timeout is not None:
            command["start_to_close_timeout"] = self.start_to_close_timeout
        if self.schedule_to_start_timeout is not None:
            command["schedule_to_start_timeout"] = self.schedule_to_start_timeout
        if self.schedule_to_close_timeout is not None:
            command["schedule_to_close_timeout"] = self.schedule_to_close_timeout
        if self.heartbeat_timeout is not None:
            command["heartbeat_timeout"] = self.heartbeat_timeout
        if self.worker_session is not None:
            command["worker_session"] = self.worker_session.to_wire()
        if self.cancellation_policy is not None:
            command["cancellation_policy"] = _canonical_activity_policy(self.cancellation_policy)
        return command

    def _validate_timeouts(self) -> None:
        timeouts = {
            "start_to_close_timeout": self.start_to_close_timeout,
            "schedule_to_start_timeout": self.schedule_to_start_timeout,
            "schedule_to_close_timeout": self.schedule_to_close_timeout,
            "heartbeat_timeout": self.heartbeat_timeout,
        }
        for name, value in timeouts.items():
            _validate_positive_timeout(name, value)

        if (
            self.heartbeat_timeout is not None
            and self.start_to_close_timeout is not None
            and self.heartbeat_timeout > self.start_to_close_timeout
        ):
            raise ValueError("heartbeat_timeout must be <= start_to_close_timeout")

        if self.schedule_to_close_timeout is None:
            return

        if (
            self.start_to_close_timeout is not None
            and self.start_to_close_timeout > self.schedule_to_close_timeout
        ):
            raise ValueError("start_to_close_timeout must be <= schedule_to_close_timeout")

        if (
            self.schedule_to_start_timeout is not None
            and self.schedule_to_start_timeout > self.schedule_to_close_timeout
        ):
            raise ValueError("schedule_to_start_timeout must be <= schedule_to_close_timeout")


#: The start-to-close timeout of a local activity that sets no start-to-close,
#: schedule-to-close or heartbeat timeout. It matches Native's default for a
#: remote activity, so every new activity has a finite deadline
#: (durable-workflow/.github#528).
DEFAULT_LOCAL_ACTIVITY_START_TO_CLOSE_TIMEOUT = 3600


@dataclass
class RecordLocalActivity:
    """Run an activity in the workflow worker and record its terminal outcome.

    Without any timeout, an attempt gets
    :data:`DEFAULT_LOCAL_ACTIVITY_START_TO_CLOSE_TIMEOUT`; an explicit timeout of
    any kind replaces that default.
    """

    activity_type: str
    arguments: list[Any]
    retry_policy: Mapping[str, Any] | None = None
    start_to_close_timeout: int | None = None
    schedule_to_close_timeout: int | None = None
    heartbeat_timeout: int | None = None
    cancellation_policy: str | CancellationPolicy | None = None
    _cancellation_scope_id: str = field(
        default_factory=_authored_cancellation_scope, init=False, repr=False, compare=False,
    )
    outcome: dict[str, Any] | None = field(default=None, init=False, repr=False)
    _cancellation_cleanup: dict[str, str] | None = field(
        default_factory=_authored_scope_cleanup, init=False, repr=False, compare=False,
    )
    arguments_envelope: dict[str, Any] | None = field(default=None, init=False, repr=False)
    result_envelope: dict[str, Any] | None = field(default=None, init=False, repr=False)
    _parallel_group_path: list[dict[str, Any]] | None = field(default=None, init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        try:
            self.cancellation_policy = _canonical_activity_policy(self.cancellation_policy)
        except ValueError as error:
            raise ValueError("local activity cancellation_policy must be a supported prepared policy") from error
        if self.cancellation_policy == CancellationPolicy.ABANDON.value:
            raise ValueError("local activity abandon is not supported by prepared callback ownership")
        if not isinstance(self.activity_type, str):
            raise TypeError("local activity type must be a string")
        self.activity_type = self.activity_type.strip()
        if not self.activity_type:
            raise ValueError("local activity type must be a non-empty string")
        self.arguments = _as_it_is_now(list(self.arguments))
        for name in ("start_to_close_timeout", "schedule_to_close_timeout", "heartbeat_timeout"):
            value = getattr(self, name)
            if value is not None and (type(value) is not int or value < 1):
                raise ValueError(f"local activity {name} must be a positive integer")
        if (
            self.start_to_close_timeout is None
            and self.schedule_to_close_timeout is None
            and self.heartbeat_timeout is None
        ):
            self.start_to_close_timeout = DEFAULT_LOCAL_ACTIVITY_START_TO_CLOSE_TIMEOUT
        if (
            self.start_to_close_timeout is not None
            and self.schedule_to_close_timeout is not None
            and self.start_to_close_timeout > self.schedule_to_close_timeout
        ):
            raise ValueError("local activity schedule_to_close_timeout must be >= start_to_close_timeout")
        if (
            self.start_to_close_timeout is not None
            and self.heartbeat_timeout is not None
            and self.heartbeat_timeout > self.start_to_close_timeout
        ):
            raise ValueError("local activity heartbeat_timeout must be <= start_to_close_timeout")
        if self.retry_policy is not None:
            self.retry_policy = _canonical_local_retry_policy(self.retry_policy)

    __hash__ = _unyielded.refuse_hash

    def to_server_command(
        self,
        task_queue: str,
        *,
        payload_codec: str = serializer.AVRO_CODEC,
        size_warning: serializer.PayloadSizeWarningConfig | None = serializer.DEFAULT_PAYLOAD_SIZE_WARNING,
        warning_context: PayloadWarningContext = None,
    ) -> dict[str, Any]:
        if self.cancellation_policy is not None:
            raise LocalActivityExecutionAborted(
                "prepared_local_activity_cancellation_policy_not_supported: "
                "explicit policies require prepared admission",
            )
        if self.outcome is None or self.arguments_envelope is None:
            raise ValueError("local activity has no recorded terminal outcome")
        status = self.outcome.get("outcome")
        if status == "completed" and self.result_envelope is None:
            raise ValueError("completed local activity has no encoded result")
        command: dict[str, Any] = {
            "type": "record_local_activity",
            "activity_type": self.activity_type,
            "execution_mode": "local",
            "arguments": self.arguments_envelope,
            **self.outcome,
        }
        command.pop("result", None)
        if status == "completed":
            command["result"] = self.result_envelope
        if self.retry_policy is not None:
            command["retry_policy"] = dict(self.retry_policy)
        for name in ("start_to_close_timeout", "schedule_to_close_timeout", "heartbeat_timeout"):
            value = getattr(self, name)
            if value is not None:
                command[name] = value
        return command


@dataclass(frozen=True)
class PreparedLocalActivityCall:
    """An authored local call awaiting admission, with no application execution."""

    command: RecordLocalActivity
    sequence: int
    recover: bool = False
    cleanup: Mapping[str, str] | None = None

    def descriptor(self, payload_codec: str) -> dict[str, Any]:
        command = self.command
        descriptor: dict[str, Any] = {
            "type": "record_local_activity", "activity_type": command.activity_type,
            "execution_mode": "local", "arguments": serializer.envelope(command.arguments, codec=payload_codec),
            "payload_codec": payload_codec,
        }
        if command.retry_policy is not None:
            descriptor["retry_policy"] = dict(command.retry_policy)
        if command.cancellation_policy is not None:
            descriptor["cancellation_policy"] = command.cancellation_policy
        for name in ("start_to_close_timeout", "schedule_to_close_timeout", "heartbeat_timeout"):
            value = getattr(command, name)
            if value is not None:
                descriptor[name] = value
        if self.cleanup is not None:
            descriptor["cancellation_cleanup"] = {
                "request_id": self.cleanup["request_id"],
                "delivery_history_event_id": self.cleanup["delivery_history_event_id"],
            }
            if "scope_id" in self.cleanup:
                descriptor["cancellation_cleanup"]["scope_id"] = self.cleanup["scope_id"]
        _apply_parallel_group_metadata(command, descriptor)
        return descriptor


@dataclass(frozen=True)
class PreparedLocalActivityGroup:
    """A complete ordinary parallel group, with only unresolved local calls."""

    base_sequence: int
    size: int
    commands: tuple[Command, ...]
    calls: tuple[PreparedLocalActivityCall, ...]
    committed: bool

    def __post_init__(self) -> None:
        sequences = [call.sequence for call in self.calls]
        if (
            self.base_sequence < 1 or not 1 <= self.size <= 100 or not self.calls
            or len(self.commands) != (0 if self.committed else self.size)
            or len(set(sequences)) != len(sequences)
            or any(not self.base_sequence <= call.sequence < self.base_sequence + self.size
                   or not call.command._parallel_group_path for call in self.calls)
        ):
            raise LocalActivityExecutionAborted("prepared group lacks complete bounded authored membership")


class LocalActivityExecutionAborted(Exception):
    """The workflow task lease could not be trusted after local execution began."""


def _canonical_local_retry_policy(policy: Mapping[str, Any]) -> dict[str, Any]:
    if not isinstance(policy, Mapping):
        raise TypeError("local activity retry_policy must be an object")
    allowed = {"max_attempts", "backoff_seconds", "non_retryable_error_types"}
    unknown = {str(key) for key in policy if not isinstance(key, str) or key not in allowed}
    if unknown:
        raise ValueError(f"local activity retry_policy does not accept {sorted(unknown)!r}")
    max_attempts = policy.get("max_attempts", 1)
    if type(max_attempts) is not int or not 1 <= max_attempts <= 100:
        raise ValueError("local activity max_attempts must be an integer from 1 to 100")
    backoff = policy.get("backoff_seconds", [])
    if not isinstance(backoff, list) or any(type(value) is not int or value < 0 for value in backoff):
        raise ValueError("local activity backoff_seconds must be a list of non-negative integers")
    if len(backoff) > max_attempts - 1:
        raise ValueError("local activity backoff_seconds exceeds possible retries")
    error_types = policy.get("non_retryable_error_types", [])
    if not isinstance(error_types, list) or any(
        not isinstance(value, str) or not value.strip() for value in error_types
    ):
        raise ValueError("local activity non_retryable_error_types must be a list of non-empty strings")
    canonical: dict[str, Any] = {}
    if "max_attempts" in policy:
        canonical["max_attempts"] = max_attempts
    if "backoff_seconds" in policy:
        canonical["backoff_seconds"] = list(backoff)
    if "non_retryable_error_types" in policy:
        canonical["non_retryable_error_types"] = list(dict.fromkeys(value.strip() for value in error_types))
    return canonical


@dataclass
class StartTimer:
    """Command requesting a durable timer."""

    delay_seconds: int
    _cancellation_scope_id: str = field(
        default_factory=_authored_cancellation_scope, init=False, repr=False, compare=False,
    )
    _cancellation_cleanup: dict[str, str] | None = field(
        default_factory=_authored_scope_cleanup, init=False, repr=False, compare=False,
    )
    _parallel_group_path: list[dict[str, Any]] | None = field(
        default=None,
        init=False,
        repr=False,
        compare=False,
    )

    __hash__ = _unyielded.refuse_hash

    def to_server_command(
        self,
        task_queue: str,
        *,
        payload_codec: str = serializer.AVRO_CODEC,
        size_warning: serializer.PayloadSizeWarningConfig | None = serializer.DEFAULT_PAYLOAD_SIZE_WARNING,
        warning_context: PayloadWarningContext = None,
    ) -> dict[str, Any]:
        return {
            "type": "start_timer",
            "delay_seconds": self.delay_seconds,
        }


@dataclass
class CompleteWorkflow:
    """Command completing a workflow with a payload result."""

    result: Any

    def to_server_command(
        self,
        task_queue: str,
        *,
        payload_codec: str = serializer.AVRO_CODEC,
        size_warning: serializer.PayloadSizeWarningConfig | None = serializer.DEFAULT_PAYLOAD_SIZE_WARNING,
        warning_context: PayloadWarningContext = None,
        external_storage: ExternalStorageDriver | None = None,
        external_storage_threshold_bytes: int | None = None,
    ) -> dict[str, Any]:
        return {
            "type": "complete_workflow",
            "result": _payload_envelope(
                to_payload_value(self.result),
                payload_codec=payload_codec,
                size_warning=size_warning,
                warning_context=_payload_warning_context(
                    warning_context,
                    kind="workflow_result",
                    task_queue=task_queue,
                ),
                external_storage=external_storage,
                external_storage_threshold_bytes=external_storage_threshold_bytes,
            ),
        }


@dataclass
class FailWorkflow:
    """Command failing a workflow with diagnostic metadata."""

    message: str
    exception_type: str | None = None
    exception_class: str | None = None
    exception: dict[str, Any] | None = None
    non_retryable: bool = False
    failed_step_sequence: int | None = None
    failed_activity_execution_id: str | None = None
    interruption: str | None = None
    """``"timeout_cleanup"`` when the delivered timeout interruption escaped workflow code (server#1201)."""

    def to_server_command(
        self,
        task_queue: str,
        *,
        payload_codec: str = serializer.AVRO_CODEC,
        size_warning: serializer.PayloadSizeWarningConfig | None = serializer.DEFAULT_PAYLOAD_SIZE_WARNING,
        warning_context: PayloadWarningContext = None,
    ) -> dict[str, Any]:
        cmd: dict[str, Any] = {
            "type": "fail_workflow",
            "message": self.message,
        }
        if self.exception_type is not None:
            cmd["exception_type"] = self.exception_type
        if self.exception_class is not None:
            cmd["exception_class"] = self.exception_class
        if self.exception is not None:
            cmd["exception"] = self.exception
        if self.non_retryable:
            cmd["non_retryable"] = True
        if self.failed_step_sequence is not None and self.failed_activity_execution_id is not None:
            cmd["failed_step_sequence"] = self.failed_step_sequence
            cmd["failed_activity_execution_id"] = self.failed_activity_execution_id
        if self.interruption is not None:
            cmd["failure"] = {"interruption": self.interruption}
        return cmd


@dataclass
class CompleteUpdate:
    """Worker command completing an accepted workflow update.

    ``scope_requests`` holds the scope cancellations the update handler
    requested with :meth:`WorkflowContext.request_scope_cancellation`. The
    worker sends them ahead of ``complete_update`` in the same completion.
    """

    update_id: str
    result: Any
    scope_requests: tuple[RequestScopeCancellation, ...] = ()

    def to_server_command(
        self,
        task_queue: str,
        *,
        payload_codec: str = serializer.AVRO_CODEC,
        size_warning: serializer.PayloadSizeWarningConfig | None = serializer.DEFAULT_PAYLOAD_SIZE_WARNING,
        warning_context: PayloadWarningContext = None,
        external_storage: ExternalStorageDriver | None = None,
        external_storage_threshold_bytes: int | None = None,
    ) -> dict[str, Any]:
        return {
            "type": "complete_update",
            "update_id": self.update_id,
            "result": _payload_envelope(
                to_payload_value(self.result),
                payload_codec=payload_codec,
                size_warning=size_warning,
                warning_context=_payload_warning_context(
                    warning_context,
                    kind="update_result",
                    task_queue=task_queue,
                ),
                external_storage=external_storage,
                external_storage_threshold_bytes=external_storage_threshold_bytes,
            ),
        }


@dataclass
class FailUpdate:
    """Worker command failing an accepted workflow update."""

    update_id: str
    message: str
    exception_type: str | None = None
    exception_class: str | None = None
    non_retryable: bool = True

    def to_server_command(
        self,
        task_queue: str,
        *,
        payload_codec: str = serializer.AVRO_CODEC,
        size_warning: serializer.PayloadSizeWarningConfig | None = serializer.DEFAULT_PAYLOAD_SIZE_WARNING,
        warning_context: PayloadWarningContext = None,
        external_storage: ExternalStorageDriver | None = None,
        external_storage_threshold_bytes: int | None = None,
    ) -> dict[str, Any]:
        cmd: dict[str, Any] = {
            "type": "fail_update",
            "update_id": self.update_id,
            "message": self.message,
        }
        if self.exception_type is not None:
            cmd["exception_type"] = self.exception_type
        if self.exception_class is not None:
            cmd["exception_class"] = self.exception_class
        if self.non_retryable:
            cmd["non_retryable"] = True
        return cmd


@dataclass
class ContinueAsNew:
    """Workflow return value that starts a new run with fresh history."""

    workflow_type: str | None = None
    arguments: list[Any] = field(default_factory=list)
    task_queue: str | None = None
    target_build: ContinueAsNewTargetBuild | None = None

    def __post_init__(self) -> None:
        if self.target_build is not None and not _valid_continue_as_new_target(self.target_build):
            raise ValueError("invalid_target_build: use the exact inherited or promoted target")
        context = _ACTIVE_WORKFLOW_REPLAY.get()
        if self.target_build is not None and context is not None and not context._allow_continue_as_new_target_build:
            raise ContinueAsNewTargetUnsupported()

    def to_server_command(
        self,
        task_queue: str,
        *,
        payload_codec: str = serializer.AVRO_CODEC,
        size_warning: serializer.PayloadSizeWarningConfig | None = serializer.DEFAULT_PAYLOAD_SIZE_WARNING,
        warning_context: PayloadWarningContext = None,
        external_storage: ExternalStorageDriver | None = None,
        external_storage_threshold_bytes: int | None = None,
    ) -> dict[str, Any]:
        cmd: dict[str, Any] = {"type": "continue_as_new"}
        if self.target_build is not None:
            cmd["target_build"] = self.target_build
        if self.workflow_type is not None:
            cmd["workflow_type"] = self.workflow_type
        cmd["arguments"] = _payload_envelope(
            to_payload_values(list(self.arguments)),
            payload_codec=payload_codec,
            size_warning=size_warning,
            warning_context=_payload_warning_context(
                warning_context,
                kind="continue_as_new_input",
                task_queue=self.task_queue or task_queue,
            ),
            external_storage=external_storage,
            external_storage_threshold_bytes=external_storage_threshold_bytes,
        )
        cmd["queue"] = self.task_queue or task_queue
        return cmd


def _as_it_is_now(value: Any) -> Any:
    """Copy a value that history records.

    Commands are encoded when the workflow task ends. If the workflow changes
    the value until then, history must not record the changed one: a replay
    would get it and change it again. A value that can't be copied can't be
    encoded either, and the codec says why.
    """
    try:
        return deepcopy(value)
    except Exception:
        return value


@dataclass
class RecordSideEffect:
    """Command recording the result of a non-deterministic function."""

    result: Any
    workflow_stream: dict[str, Any] | None = None
    _effect: Callable[[], Any] | None = field(default=None, repr=False, compare=False)

    def to_server_command(
        self,
        task_queue: str,
        *,
        payload_codec: str = serializer.AVRO_CODEC,
        size_warning: serializer.PayloadSizeWarningConfig | None = serializer.DEFAULT_PAYLOAD_SIZE_WARNING,
        warning_context: PayloadWarningContext = None,
        external_storage: ExternalStorageDriver | None = None,
        external_storage_threshold_bytes: int | None = None,
    ) -> dict[str, Any]:
        command = {
            "type": "record_side_effect",
            "result": _payload_blob_or_external_envelope(
                self.result,
                payload_codec=payload_codec,
                size_warning=size_warning,
                warning_context=_payload_warning_context(
                    warning_context,
                    kind="side_effect_result",
                    task_queue=task_queue,
                ),
                external_storage=external_storage,
                external_storage_threshold_bytes=external_storage_threshold_bytes,
            ),
        }
        if self.workflow_stream is not None:
            command["workflow_stream"] = self.workflow_stream
        return command


HISTORY_BUDGET_RECORD_TYPE = "durable-workflow.history-budget"
_HISTORY_BUDGET_PRESSURES = ("ok", "approaching", "continue_as_new_recommended")
_HISTORY_BUDGET_DIMENSIONS = ("event_count", "size_bytes", "fan_out")
_HISTORY_BUDGET_FIELDS = frozenset({
    "type", "event_count", "size_bytes", "fan_out", "continue_as_new_recommended", "pressure",
    "pressure_dimensions",
})


def _budget_count(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None


@dataclass(frozen=True)
class HistoryBudget:
    """The Server's history budget for a run, as :meth:`WorkflowContext.history_budget` recorded it.

    The figures describe the run's history when the workflow task that first
    made the reading began: ``event_count`` events, ``size_bytes`` of history
    and ``fan_out`` open children and other fan-out. ``pressure`` is ``"ok"``,
    ``"approaching"`` (at or past a warning threshold) or
    ``"continue_as_new_recommended"`` (at or past a hard threshold), and
    ``pressure_dimensions`` names the dimensions that caused it:
    ``"event_count"``, ``"size_bytes"`` or ``"fan_out"``. A Server that sends
    no budget leaves ``size_bytes``, ``fan_out`` and ``pressure`` ``None``,
    ``continue_as_new_recommended`` false, and counts the history the worker
    received. The PHP SDK's ``HistoryBudget`` records the same value.
    """

    event_count: int
    size_bytes: int | None = None
    fan_out: int | None = None
    continue_as_new_recommended: bool = False
    pressure: str | None = None
    pressure_dimensions: tuple[str, ...] = ()

    @classmethod
    def _from_task(cls, task: Mapping[str, Any], history: Sequence[Mapping[str, Any]]) -> HistoryBudget:
        """Read a workflow task's figures; missing or malformed ones fall back to the received history.

        Native sends ``total_history_events``, ``history_size_bytes``,
        ``history_fan_out``, ``continue_as_new_recommended``,
        ``history_budget_pressure`` and ``history_budget_pressure_dimensions``.
        """
        recorded_total = task.get("total_history_events")
        count = _budget_count(recorded_total if recorded_total is not None else task.get("last_history_sequence"))
        if count is None:
            count = len(history)
            for event in history:
                sequence = _budget_count(event.get("sequence"))
                if sequence is not None and sequence > count:
                    count = sequence
        pressure = task.get("history_budget_pressure")
        dimensions = task.get("history_budget_pressure_dimensions")
        return cls(
            event_count=count,
            size_bytes=_budget_count(task.get("history_size_bytes")),
            fan_out=_budget_count(task.get("history_fan_out")),
            continue_as_new_recommended=task.get("continue_as_new_recommended") is True,
            pressure=pressure if pressure in _HISTORY_BUDGET_PRESSURES else None,
            pressure_dimensions=tuple(
                dimension for dimension in dimensions if dimension in _HISTORY_BUDGET_DIMENSIONS
            ) if isinstance(dimensions, list | tuple) else (),
        )

    def _to_record(self) -> dict[str, Any]:
        """The value recorded in history, the same shape every SDK records."""
        return {
            "type": HISTORY_BUDGET_RECORD_TYPE,
            "event_count": self.event_count,
            "size_bytes": self.size_bytes,
            "fan_out": self.fan_out,
            "continue_as_new_recommended": self.continue_as_new_recommended,
            "pressure": self.pressure,
            "pressure_dimensions": list(self.pressure_dimensions),
        }

    @classmethod
    def _from_record(cls, record: object) -> HistoryBudget | None:
        """Read a recorded value back, or ``None`` when a budget reading never records it."""
        if not isinstance(record, Mapping) or set(record) != _HISTORY_BUDGET_FIELDS:
            return None
        event_count = _budget_count(record["event_count"])
        dimensions = record["pressure_dimensions"]
        if (
            record["type"] != HISTORY_BUDGET_RECORD_TYPE or event_count is None
            or not all(record[key] is None or _budget_count(record[key]) is not None
                       for key in ("size_bytes", "fan_out"))
            or not isinstance(record["continue_as_new_recommended"], bool)
            or not (record["pressure"] is None or record["pressure"] in _HISTORY_BUDGET_PRESSURES)
            or not isinstance(dimensions, list)
            or not all(dimension in _HISTORY_BUDGET_DIMENSIONS for dimension in dimensions)
        ):
            return None
        return cls(
            event_count=event_count, size_bytes=record["size_bytes"], fan_out=record["fan_out"],
            continue_as_new_recommended=record["continue_as_new_recommended"], pressure=record["pressure"],
            pressure_dimensions=tuple(dimensions),
        )


@dataclass
class RecordHistoryBudget(RecordSideEffect):
    """A side effect that records the run's :class:`HistoryBudget`.

    It travels and replays as an ordinary ``record_side_effect`` command;
    yielding it returns a :class:`HistoryBudget` instead of the raw record.
    """


_REQUESTED_CHILD_ID = "requested_child_id"
_CHILD_WORKFLOW_ID_MAX_LENGTH = 128
_CHILD_WORKFLOW_ID_CHARACTERS = frozenset(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._:-"
)


def _validate_child_workflow_id(workflow_id: object) -> None:
    """Apply the Server's explicit workflow ID rule to a child's ``workflow_id``.

    The ID is 1 to 128 ASCII letters, digits or ``._:-`` and not ``.`` or
    ``..``, so it survives as one HTTP path segment (server ``start_request``).
    """
    if workflow_id is None:
        return
    if (
        not isinstance(workflow_id, str)
        or not 1 <= len(workflow_id) <= _CHILD_WORKFLOW_ID_MAX_LENGTH
        or workflow_id in {".", ".."}
        or not set(workflow_id) <= _CHILD_WORKFLOW_ID_CHARACTERS
    ):
        raise ValueError(
            f"child workflow_id {workflow_id!r} must be 1 to 128 ASCII letters, digits or ._:- "
            "and not . or .."
        )


def _shown_child_id(workflow_id: object) -> str:
    return "a Server-assigned ID" if workflow_id is None else repr(workflow_id)


@dataclass
class StartChildWorkflow:
    """Command requesting a child workflow run.

    ``execution_timeout_seconds`` limits the overall child workflow execution.
    ``run_timeout_seconds`` limits one child run. These budgets are durable
    server-side workflow budgets and are separate from client HTTP timeouts.
    ``workflow_id`` names the child instead of letting the Server assign an
    ID, and ``timeout_cleanup_seconds`` reserves cleanup time before the
    child's own timeouts; see :meth:`WorkflowContext.start_child_workflow`.
    """

    workflow_type: str
    arguments: list[Any] = field(default_factory=list)
    task_queue: str | None = None
    parent_close_policy: str | ParentClosePolicy | None = None
    retry_policy: ChildWorkflowRetryPolicyInput | None = None
    execution_timeout_seconds: int | None = None
    run_timeout_seconds: int | None = None
    cancellation_policy: str | CancellationPolicy | None = None
    # Opt-in local decoding of the child's result; never sent or compared.
    result_type: Any = field(default=None, repr=False, compare=False)
    workflow_id: str | None = None
    # Not recorded on ChildWorkflowScheduled, so replay doesn't compare it.
    timeout_cleanup_seconds: int | None = None
    _cancellation_scope_id: str = field(
        default_factory=_authored_shieldable_scope, init=False, repr=False, compare=False,
    )
    _parallel_group_path: list[dict[str, Any]] | None = field(
        default=None,
        init=False,
        repr=False,
        compare=False,
    )

    def __post_init__(self) -> None:
        # Dataclass and Enum arguments travel as their neutral values.
        self.arguments = to_payload_values(list(self.arguments))
        if self.result_type is not None:
            validate_annotation(self.result_type, "result_type")
        _canonical_child_policies({
            "parent_close_policy": self.parent_close_policy,
            "cancellation_policy": self.cancellation_policy,
        })
        _validate_child_workflow_id(self.workflow_id)
        self._validate_timeout_cleanup()

    def _validate_timeout_cleanup(self) -> None:
        _timeout_cleanup.validate_allowance(
            self.timeout_cleanup_seconds,
            execution_timeout_seconds=self.execution_timeout_seconds,
            run_timeout_seconds=self.run_timeout_seconds,
            subject="child timeout_cleanup_seconds",
        )

    __hash__ = _unyielded.refuse_hash

    def to_server_command(
        self,
        task_queue: str,
        *,
        payload_codec: str = serializer.AVRO_CODEC,
        size_warning: serializer.PayloadSizeWarningConfig | None = serializer.DEFAULT_PAYLOAD_SIZE_WARNING,
        warning_context: PayloadWarningContext = None,
        external_storage: ExternalStorageDriver | None = None,
        external_storage_threshold_bytes: int | None = None,
    ) -> dict[str, Any]:
        self._validate_timeouts()

        cmd: dict[str, Any] = {
            "type": "start_child_workflow",
            "workflow_type": self.workflow_type,
            "arguments": _payload_envelope(
                self.arguments,
                payload_codec=payload_codec,
                size_warning=size_warning,
                warning_context=_payload_warning_context(
                    warning_context,
                    kind="child_workflow_input",
                    task_queue=self.task_queue or task_queue,
                ),
                external_storage=external_storage,
                external_storage_threshold_bytes=external_storage_threshold_bytes,
            ),
        }
        if self.task_queue is not None:
            cmd["queue"] = self.task_queue
        else:
            cmd["queue"] = task_queue
        cmd.update(_canonical_child_policies({
            "parent_close_policy": self.parent_close_policy,
            "cancellation_policy": self.cancellation_policy,
        }))
        if self.retry_policy is not None:
            cmd["retry_policy"] = (
                self.retry_policy.to_dict()
                if isinstance(self.retry_policy, ActivityRetryPolicy)
                else dict(self.retry_policy)
            )
        if self.execution_timeout_seconds is not None:
            cmd["execution_timeout_seconds"] = self.execution_timeout_seconds
        if self.run_timeout_seconds is not None:
            cmd["run_timeout_seconds"] = self.run_timeout_seconds
        if self.workflow_id is not None:
            cmd["workflow_id"] = self.workflow_id
        if self.timeout_cleanup_seconds is not None:
            cmd["timeout_cleanup_seconds"] = self.timeout_cleanup_seconds
        return cmd

    def _validate_timeouts(self) -> None:
        _validate_positive_timeout("execution_timeout_seconds", self.execution_timeout_seconds)
        _validate_positive_timeout("run_timeout_seconds", self.run_timeout_seconds)

        if (
            self.execution_timeout_seconds is not None
            and self.run_timeout_seconds is not None
            and self.run_timeout_seconds > self.execution_timeout_seconds
        ):
            raise ValueError("run_timeout_seconds must be <= execution_timeout_seconds")
        self._validate_timeout_cleanup()


@dataclass
class NexusServiceCall:
    """Command requesting a durable Nexus service operation from workflow code.

    Admission is committed with the leased workflow task. Completion waits
    resume from durable service history, including on a replacement worker.
    """

    endpoint_name: str
    service_name: str
    operation_name: str
    arguments: list[Any] = field(default_factory=list)
    idempotency_key: str | None = None
    payload_codec: str | None = None
    mode: str | None = "sync"
    wait_for: str | None = "completed"
    wait_timeout_seconds: int | None = None
    caller_namespace: str | None = None
    service_sdk_language: str | None = None
    artifact_tuple: dict[str, Any] | None = None
    published_artifact_worker_execution: bool | None = None
    target_workflow_instance_id: str | None = None
    target_workflow_run_id: str | None = None
    connection: str | None = None
    queue: str | None = None
    business_key: str | None = None
    labels: dict[str, Any] | None = None
    memo: dict[str, Any] | None = None
    search_attributes: dict[str, Any] | None = None
    duplicate_start_policy: str | None = None
    target_namespace: str | None = None

    def to_server_command(
        self,
        task_queue: str,
        *,
        payload_codec: str = serializer.AVRO_CODEC,
        size_warning: serializer.PayloadSizeWarningConfig | None = serializer.DEFAULT_PAYLOAD_SIZE_WARNING,
        warning_context: PayloadWarningContext = None,
        external_storage: ExternalStorageDriver | None = None,
        external_storage_threshold_bytes: int | None = None,
    ) -> dict[str, Any]:
        codec = self.payload_codec or payload_codec
        metadata = {
            "caller_sdk_language": "sdk-python",
            **{key: value for key, value in {
                "target_namespace": self.target_namespace,
                "service_sdk_language": self.service_sdk_language,
                "artifact_tuple": self.artifact_tuple,
                "published_artifact_worker_execution": self.published_artifact_worker_execution,
            }.items() if value is not None},
        }
        return {
            "type": "start_service_operation",
            "endpoint_name": self.endpoint_name,
            "service_name": self.service_name,
            "operation_name": self.operation_name,
            "payload_codec": codec,
            "request_payload": _payload_blob_or_external_envelope(
                self.arguments, payload_codec=codec, size_warning=size_warning,
                warning_context=_payload_warning_context(warning_context, kind="nexus_input", task_queue=task_queue),
                external_storage=external_storage,
                external_storage_threshold_bytes=external_storage_threshold_bytes,
            ),
            "metadata": metadata,
            **{key: value for key, value in {
                "namespace": self.target_namespace,
                "caller_namespace": self.caller_namespace,
                "idempotency_key": self.idempotency_key,
                "mode_override": self.mode,
                "wait_for": self.wait_for,
                "wait_timeout_seconds": self.wait_timeout_seconds,
                "target_workflow_instance_id": self.target_workflow_instance_id,
                "target_workflow_run_id": self.target_workflow_run_id,
                "connection": self.connection, "queue": self.queue,
                "business_key": self.business_key, "labels": self.labels,
                "memo": self.memo, "search_attributes": self.search_attributes,
                "duplicate_start_policy": self.duplicate_start_policy,
            }.items() if value is not None},
        }

    def expected_recorded_metadata(self) -> dict[str, Any]:
        return {
            "endpoint_name": self.endpoint_name,
            "service_name": self.service_name,
            "operation_name": self.operation_name,
            "idempotency_key": self.idempotency_key,
            "target_namespace": self.target_namespace,
        }

    def recorded_result(self, value: Any) -> NexusOperationResult:
        return NexusOperationResult.from_recorded_payload(
            value,
            expected=self.expected_recorded_metadata(),
        )


EXTERNAL_SIGNAL_DELIVERED = "delivered"
EXTERNAL_SIGNAL_TARGET_NOT_FOUND = "target_not_found"
EXTERNAL_SIGNAL_TARGET_CLOSED = "target_closed"
EXTERNAL_SIGNAL_REJECTED = "rejected"
EXTERNAL_SIGNAL_OUTCOMES = frozenset({
    EXTERNAL_SIGNAL_DELIVERED,
    EXTERNAL_SIGNAL_TARGET_NOT_FOUND,
    EXTERNAL_SIGNAL_TARGET_CLOSED,
    EXTERNAL_SIGNAL_REJECTED,
})
_EXTERNAL_SIGNAL_RESOLUTIONS = frozenset({"ExternalSignalDelivered", "ExternalSignalFailed"})


@dataclass(frozen=True)
class ExternalSignalResult:
    """Recorded outcome of :meth:`WorkflowContext.signal_external_workflow`.

    ``outcome`` is one of ``"delivered"``, ``"target_not_found"``,
    ``"target_closed"`` or ``"rejected"``. A failed outcome is a value, not an
    exception: the Server records it in the sender's history and workflow code
    decides what to do. ``reason`` names why a signal was not delivered (for
    example ``"instance_not_found"``, ``"run_not_active"`` or
    ``"unknown_signal"``) and is ``None`` when it was delivered.

    ``target_run_id`` is the run that received the signal, or, for a failed
    outcome, the run that refused it (``None`` when no run was resolved).
    ``target_command_id`` is the signal command the target recorded, when it
    recorded one. ``retained`` is true when the Server returned an earlier
    delivery of the same command key instead of delivering again.
    """

    outcome: str
    reason: str | None
    target_workflow_id: str
    target_run_id: str | None
    signal_name: str
    target_command_id: str | None = None
    target_signal_id: str | None = None
    message: str | None = None
    request_id: str | None = None
    retained: bool = False

    @property
    def delivered(self) -> bool:
        """``True`` when the target run admitted the signal."""
        return self.outcome == EXTERNAL_SIGNAL_DELIVERED

    @classmethod
    def from_history_payload(cls, event_type: str, payload: Mapping[str, Any]) -> ExternalSignalResult:
        """Read an ``ExternalSignalDelivered`` or ``ExternalSignalFailed`` payload."""
        if event_type not in _EXTERNAL_SIGNAL_RESOLUTIONS:
            raise ValueError(f"{event_type!r} does not resolve an external signal")
        outcome = payload.get("outcome")
        if event_type == "ExternalSignalDelivered":
            if outcome not in (None, EXTERNAL_SIGNAL_DELIVERED):
                raise ValueError(f"ExternalSignalDelivered records outcome {outcome!r}")
            outcome = EXTERNAL_SIGNAL_DELIVERED
        elif outcome not in EXTERNAL_SIGNAL_OUTCOMES - {EXTERNAL_SIGNAL_DELIVERED}:
            raise ValueError(f"ExternalSignalFailed records unsupported outcome {outcome!r}")
        target = payload.get("target_workflow_instance_id")
        signal_name = payload.get("signal_name")
        if not isinstance(target, str) or not target or not isinstance(signal_name, str) or not signal_name:
            raise ValueError(f"{event_type} must name its target workflow and signal")
        return cls(
            outcome=cast(str, outcome),
            reason=_optional_str(payload.get("reason")) if outcome != EXTERNAL_SIGNAL_DELIVERED else None,
            target_workflow_id=target,
            target_run_id=_optional_str(payload.get("target_workflow_run_id")),
            signal_name=signal_name,
            target_command_id=_optional_str(payload.get("target_command_id")),
            target_signal_id=_optional_str(payload.get("target_signal_id")),
            message=_optional_str(payload.get("message")),
            request_id=_optional_str(payload.get("request_id")),
            retained=payload.get("retained") is True,
        )


@dataclass
class SignalExternalWorkflow:
    """Command signalling another workflow from workflow code.

    Yielding it records the signal once in this run's history and resumes
    with an :class:`ExternalSignalResult`. Replay returns the recorded outcome
    and never sends the signal again. Create it with
    :meth:`WorkflowContext.signal_external_workflow`.
    """

    workflow_id: str
    signal_name: str
    arguments: list[Any] = field(default_factory=list)
    run_id: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.workflow_id, str) or not self.workflow_id.strip():
            raise ValueError("signal_external_workflow requires a non-blank target workflow_id")
        if len(self.workflow_id) > 191:
            raise ValueError("signal_external_workflow workflow_id must be at most 191 characters")
        if self.run_id is not None and (not isinstance(self.run_id, str) or not self.run_id.strip()):
            raise ValueError("signal_external_workflow run_id must be None or a non-blank string")
        # Refused here, in workflow code, rather than as a 422 that fails the task.
        validate_signal_name(self.signal_name)
        # Dataclass and Enum arguments travel as their neutral values.
        self.arguments = to_payload_values(list(self.arguments))

    def to_server_command(
        self,
        task_queue: str,
        *,
        payload_codec: str = serializer.AVRO_CODEC,
        size_warning: serializer.PayloadSizeWarningConfig | None = serializer.DEFAULT_PAYLOAD_SIZE_WARNING,
        warning_context: PayloadWarningContext = None,
        **_: Any,
    ) -> dict[str, Any]:
        # The contract takes an inline Avro envelope whatever the worker's
        # command codec, and no external payload reference.
        return {
            "type": "signal_external_workflow",
            "workflow_id": self.workflow_id,
            "run_id": self.run_id,
            "signal_name": self.signal_name,
            "arguments": serializer.envelope(
                self.arguments,
                codec=serializer.AVRO_CODEC,
                size_warning=size_warning,
                warning_context=_payload_warning_context(
                    warning_context, kind="external_signal_input", task_queue=task_queue,
                ),
            ),
        }

    def _recorded_mismatch(
        self, recorded: Mapping[str, Any] | None, sequence: int = 0,
        argument_check: _argument_comparison.ArgumentCheck | None = None,
    ) -> str | None:
        """Compare this command with its recorded ``ExternalSignalRequested``."""
        if recorded is None:
            return "external_signal_request_missing: the outcome has no ExternalSignalRequested event"
        if recorded.get("workflow_id") != self.workflow_id:
            return (
                f"external_signal_target_changed: recorded target {recorded.get('workflow_id')!r}, "
                f"but current workflow signals {self.workflow_id!r}"
            )
        if recorded.get("run_id") != self.run_id:
            return (
                f"external_signal_target_changed: recorded target run {recorded.get('run_id')!r}, "
                f"but current workflow signals run {self.run_id!r}"
            )
        if recorded.get("signal_name") != self.signal_name:
            return (
                f"external_signal_name_changed: recorded signal {recorded.get('signal_name')!r}, "
                f"but current workflow sends {self.signal_name!r}"
            )
        try:
            raw = recorded.get("arguments")
            recorded_arguments = [] if raw is None else serializer.decode_envelope(
                raw, codec=_optional_str(recorded.get("payload_codec")) or serializer.AVRO_CODEC,
            )
            found = tuple(_argument_comparison.differences(
                recorded_arguments, _argument_comparison.as_recorded(self.arguments),
            ))
        except Exception as error:
            return f"external_signal_arguments_changed: recorded arguments cannot be compared: {error}"
        if argument_check is not None and argument_check.signals:
            argument_check.compared("signal", self.signal_name, sequence, found)
        elif found:
            return (
                "external_signal_arguments_changed: recorded arguments differ from the workflow command at "
                + _argument_comparison.paths(found)
            )
        return None


@dataclass
class RecordVersionMarker:
    """Command recording a workflow code-version marker."""

    change_id: str
    version: int
    min_supported: int
    max_supported: int
    result_kind: str = "version"

    def __bool__(self) -> bool:
        return _unyielded.used_as_truth_value(self, _ACTIVE_WORKFLOW_REPLAY.get())

    def to_server_command(
        self,
        task_queue: str,
        *,
        payload_codec: str = serializer.AVRO_CODEC,
        size_warning: serializer.PayloadSizeWarningConfig | None = serializer.DEFAULT_PAYLOAD_SIZE_WARNING,
        warning_context: PayloadWarningContext = None,
    ) -> dict[str, Any]:
        return {
            "type": "record_version_marker",
            "change_id": self.change_id,
            "version": self.version,
            "min_supported": self.min_supported,
            "max_supported": self.max_supported,
        }


@dataclass
class UpsertSearchAttributes:
    """Command updating workflow search attributes."""

    attributes: dict[str, Any]

    def to_server_command(
        self,
        task_queue: str,
        *,
        payload_codec: str = serializer.AVRO_CODEC,
        size_warning: serializer.PayloadSizeWarningConfig | None = serializer.DEFAULT_PAYLOAD_SIZE_WARNING,
        warning_context: PayloadWarningContext = None,
    ) -> dict[str, Any]:
        serializer.warn_if_json_payload_near_limit(
            self.attributes,
            size_warning=size_warning,
            warning_context=_payload_warning_context(
                warning_context,
                kind="search_attributes",
                task_queue=task_queue,
            ),
        )
        return {
            "type": "upsert_search_attributes",
            "attributes": self.attributes,
        }


_MEMO_KEY_PATTERN = re.compile(r"^(?!-?[0-9]+$)[A-Za-z0-9_.:-]{1,64}$")
_MAX_MEMO_ENTRIES = 100
_MAX_MEMO_VALUE_SIZE_BYTES = 10_240
_MAX_MEMO_TOTAL_SIZE_BYTES = 65_536


def _canonical_memo_value(value: Any) -> Any:
    value = serializer.to_avro_payload_value(value)
    if isinstance(value, Mapping):
        normalized: dict[str, Any] = {}
        for key, nested in value.items():
            if not isinstance(key, str):
                raise ValueError("workflow memo map keys must be strings")
            normalized[key] = _canonical_memo_value(nested)
        return {key: normalized[key] for key in sorted(normalized)}
    if isinstance(value, list):
        return [_canonical_memo_value(item) for item in value]
    serializer.encode(value, size_warning=None)
    return value


def _memo_avro_bytes(value: Any) -> bytes:
    return base64.b64decode(serializer.encode(value, size_warning=None), validate=True)


def _memo_replay_identity(value: Mapping[str, Any]) -> str:
    return serializer.encode(_canonical_memo_entries(value), size_warning=None)


# Core's UpsertSearchAttributesCall, which the Server applies before storing
# SearchAttributesUpserted. Replay compares the canonical forms exactly and
# refuses anything outside this portable value domain.
_SEARCH_ATTRIBUTE_KEY_PATTERN = re.compile(r"[A-Za-z0-9_.:-]{1,64}")
_SEARCH_ATTRIBUTE_TRIM = " \t\n\r\0\x0b"
_SEARCH_ATTRIBUTE_MAX_STRING_LENGTH = 2048
_SEARCH_ATTRIBUTE_MAX_KEYWORD_LENGTH = 255
_SEARCH_ATTRIBUTE_TYPES = frozenset({"string", "keyword", "keyword_list", "int", "float", "bool", "datetime"})
_INT64_MIN, _INT64_MAX = -(2**63), 2**63 - 1


def _json_type_name(value: Any) -> str:
    """A diagnostic-safe name for a value's JSON type; never the value itself."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list | tuple):
        return "array"
    if isinstance(value, Mapping):
        return "object"
    return "unsupported value"


def _canonical_search_attributes(attributes: Any, *, authored: bool = False) -> dict[str, tuple[str, Any]]:
    """Return the type-tagged canonical form of a search-attribute update.

    Raises ValueError for any value Core's UpsertSearchAttributesCall rejects.
    The type tag keeps distinct values distinct (1, 1.0, True and "1"). An
    authored tuple is sent as the same JSON list, so it is checked as a list.
    """
    if not isinstance(attributes, Mapping) or not attributes:
        raise ValueError("search attributes must be a non-empty object")
    canonical: dict[str, tuple[str, Any]] = {}
    for key, value in attributes.items():
        if not isinstance(key, str) or _SEARCH_ATTRIBUTE_KEY_PATTERN.fullmatch(key) is None:
            # Name only the type: an invalid key may carry arbitrary data.
            raise ValueError(f"a search attribute key ({_json_type_name(key)}) is not 1-64 URL-safe characters")
        if authored and type(value) is tuple:
            value = list(value)
        if value is None:
            canonical[key] = ("null", None)
        elif isinstance(value, bool):
            canonical[key] = ("bool", value)
        elif isinstance(value, int):
            if not _INT64_MIN <= value <= _INT64_MAX:
                raise ValueError(f"search attribute [{key}] integer is outside the 64-bit range")
            canonical[key] = ("int", value)
        elif isinstance(value, float):
            if not math.isfinite(value):
                raise ValueError(f"search attribute [{key}] must be a finite number")
            canonical[key] = ("float", value)
        elif isinstance(value, str):
            trimmed = value.strip(_SEARCH_ATTRIBUTE_TRIM)
            if len(trimmed) > _SEARCH_ATTRIBUTE_MAX_STRING_LENGTH:
                raise ValueError(f"search attribute [{key}] exceeds {_SEARCH_ATTRIBUTE_MAX_STRING_LENGTH} characters")
            canonical[key] = ("string", trimmed) if trimmed else ("null", None)
        elif type(value) is list or isinstance(value, Mapping) and not value:
            # PHP decodes an empty JSON object as an empty list.
            items: list[str] = []
            for item in value:
                if not isinstance(item, str):
                    raise ValueError(f"search attribute [{key}] list values must contain only strings")
                trimmed = item.strip(_SEARCH_ATTRIBUTE_TRIM)
                if len(trimmed) > _SEARCH_ATTRIBUTE_MAX_KEYWORD_LENGTH:
                    raise ValueError(
                        f"search attribute [{key}] list values exceed {_SEARCH_ATTRIBUTE_MAX_KEYWORD_LENGTH} characters"
                    )
                items.append(trimmed)
            canonical[key] = ("list", tuple(items))
        else:
            raise ValueError(f"search attribute [{key}] must be a string, number, boolean, string list or null")
    return canonical


def _search_attribute_type_choices(value: Any) -> frozenset[str]:
    """Every type a Server can record for one value of this SDK's untyped upsert.

    The SDK declares no types, but native Server 3.0.x resolves each key as
    registered, then declared, then inferred from the raw value
    (rust/src/runtime/search_attribute_upserts.rs:254-289, recorded at :856),
    and the PHP Server fills registered types into the command the same way
    (SearchAttributeValueValidator.php:93, WorkerController.php:2734). The SDK
    cannot see the namespace registry, so this returns the union of the
    inferred type and every registered type the Server accepts for the value.
    Any string is treated as possibly registered datetime. The check refuses
    only a recorded type that cannot hold the value at all.
    """
    if isinstance(value, bool):
        return frozenset({"bool"})
    if isinstance(value, int):
        return frozenset({"int", "float"})
    if isinstance(value, float):
        return frozenset({"float"})
    if isinstance(value, str):
        return frozenset({"keyword", "string", "datetime"})
    return frozenset({"keyword_list"})


def _search_attribute_types_mismatch(recorded: Any, authored: Mapping[str, Any]) -> str | None:
    if isinstance(recorded, list) and not recorded:
        recorded = {}  # PHP serializes an empty map as a JSON list.
    if not isinstance(recorded, Mapping):
        return "recorded attribute_types is not an object"
    # A null value has no type. Both Servers type every other raw value,
    # including a blank string that is stored as null.
    typed = {key for key, value in authored.items() if value is not None}
    if not all(isinstance(key, str) for key in recorded) or set(recorded) != typed:
        return "recorded attribute_types names different keys from the current update"
    for key in sorted(recorded):
        kind = recorded[key]
        if not isinstance(kind, str) or kind not in _SEARCH_ATTRIBUTE_TYPES:
            return f"recorded attribute type for [{key}] is not a search attribute type"
        if kind not in _search_attribute_type_choices(authored[key]):
            return f"recorded attribute type {kind!r} for [{key}] cannot hold the current value"
    return None


def _canonical_memo_entries(entries: Mapping[str, Any], *, require_entries: bool = True) -> dict[str, Any]:
    if require_entries and not entries:
        raise ValueError("workflow memo updates require at least one entry")
    if len(entries) > _MAX_MEMO_ENTRIES:
        raise ValueError(f"workflow memo updates may contain at most {_MAX_MEMO_ENTRIES} entries")

    normalized: dict[str, Any] = {}
    for key, value in entries.items():
        if not isinstance(key, str) or _MEMO_KEY_PATTERN.fullmatch(key) is None:
            raise ValueError("workflow memo keys must match ^(?!-?[0-9]+$)[A-Za-z0-9_.:-]{1,64}$")
        canonical = _canonical_memo_value(value)
        if len(_memo_avro_bytes(canonical)) > _MAX_MEMO_VALUE_SIZE_BYTES:
            raise ValueError(
                f"workflow memo value {key!r} exceeds the {_MAX_MEMO_VALUE_SIZE_BYTES}-byte limit"
            )
        normalized[key] = canonical

    normalized = {key: normalized[key] for key in sorted(normalized)}
    if len(_memo_avro_bytes(normalized)) > _MAX_MEMO_TOTAL_SIZE_BYTES:
        raise ValueError(
            f"workflow memo update exceeds the {_MAX_MEMO_TOTAL_SIZE_BYTES}-byte total limit"
        )
    return normalized


@dataclass
class UpsertMemo:
    """Merge non-indexed workflow memo metadata through durable history.

    ``None`` deletes a key. The SDK encodes the complete patch in the public
    Avro payload envelope consumed by Server and Cloud runtimes.
    """

    entries: dict[str, Any]

    def __post_init__(self) -> None:
        self.entries = _canonical_memo_entries(self.entries)

    def to_server_command(
        self,
        task_queue: str,
        *,
        payload_codec: str = serializer.AVRO_CODEC,
        size_warning: serializer.PayloadSizeWarningConfig | None = serializer.DEFAULT_PAYLOAD_SIZE_WARNING,
        warning_context: PayloadWarningContext = None,
    ) -> dict[str, Any]:
        return {
            "type": "upsert_memo",
            "entries": serializer.envelope(
                self.entries,
                codec=payload_codec,
                size_warning=size_warning,
                warning_context=_payload_warning_context(
                    warning_context,
                    kind="workflow_memo_entries",
                    task_queue=task_queue,
                ),
            ),
        }


@dataclass
class WaitCondition:
    """Command that yields execution until a workflow-defined predicate becomes true.

    The replayer evaluates ``predicate`` locally against in-memory workflow state
    (typically mutated by signal/update handlers). The server records a
    ``ConditionWaitOpened`` history event and re-drives the workflow when any
    signal arrives or, if ``timeout_seconds`` is provided, when the timeout
    elapses (a ``TimerFired`` history event with ``timer_kind=condition_timeout``).
    """

    predicate: Callable[[], bool]
    condition_key: str | None = None
    condition_definition_fingerprint: str | None = None
    timeout_seconds: int | None = None
    condition_wait_occurrence_id: str | None = None
    _ordered_inputs: bool = field(default=False, init=False, repr=False, compare=False)
    _resolution_clock: bool = field(default=False, init=False, repr=False, compare=False)
    # The authored time limit, when the Server keeps the first opening's deadline.
    _deadline_budget: int | None = field(default=None, init=False, repr=False, compare=False)
    _cancellation_scope_id: str = field(
        default_factory=_authored_shieldable_scope, init=False, repr=False, compare=False,
    )
    _parallel_group_path: list[dict[str, Any]] | None = field(
        default=None,
        init=False,
        repr=False,
        compare=False,
    )

    def __bool__(self) -> bool:
        return _unyielded.used_as_truth_value(self, _ACTIVE_WORKFLOW_REPLAY.get())

    def to_server_command(
        self,
        task_queue: str,
        *,
        payload_codec: str = serializer.AVRO_CODEC,
        size_warning: serializer.PayloadSizeWarningConfig | None = serializer.DEFAULT_PAYLOAD_SIZE_WARNING,
        warning_context: PayloadWarningContext = None,
    ) -> dict[str, Any]:
        cmd: dict[str, Any] = {"type": "open_condition_wait"}
        if self.condition_key is not None:
            cmd["condition_key"] = self.condition_key
        if self.condition_definition_fingerprint is not None:
            cmd["condition_definition_fingerprint"] = self.condition_definition_fingerprint
        if self.timeout_seconds is not None:
            cmd["timeout_seconds"] = self.timeout_seconds
            budget = self._deadline_budget
            if self._ordered_inputs:
                cmd[_condition_input_order.CAPABILITY] = _condition_input_order.ORDER
                budget = self.timeout_seconds
            if budget is not None:
                cmd["deadline_policy"] = "occurrence"
                cmd["condition_wait_timeout_budget_seconds"] = budget
        if self.condition_wait_occurrence_id is not None:
            cmd["condition_wait_occurrence_id"] = self.condition_wait_occurrence_id
        if self._resolution_clock and _condition_resolution_clock.authorable(self):
            cmd[_condition_resolution_clock.POLICY_FIELD] = _condition_resolution_clock.POLICY
        return cmd


@dataclass(frozen=True)
class SelectGroup:
    """A durable first-completion group.

    Yield this value to start every member and resume with a
    :class:`SelectionResult` when Server commits the first eligible winner.
    Members that do not win remain durable and addressable through the
    returned handles.
    """

    operations: tuple[tuple[int | str, Any], ...]


@dataclass(frozen=True)
class DurableOperationHandle:
    """Stable reference to one member of a durable selection group."""

    key: int | str
    index: int
    kind: str
    identity: str
    base_sequence: int
    size: int
    selection_group_id: str
    operation: Any = field(compare=False, repr=False)
    _unstarted: _decided_selection.UnstartedMember | None = field(default=None, compare=False, repr=False)

    def await_result(self) -> DurableOperationHandle:
        """Return the yieldable handle used to await this member later."""
        return self

    def cancel(self) -> CancelDurableOperation:
        """Return the void/unit cancellation request yieldable.

        Only ``SelectionOperationCancelled`` history proves cancellation won;
        awaiting a member that completed first still returns that completion.
        """
        return CancelDurableOperation(self)


def _decided_selection_result(
    group: SelectGroup, winner_index: int, start: Callable[[Any], Any], kind: Callable[[Any], str],
) -> SelectionResult:
    """The result of a selection whose condition at ``winner_index`` held when it began."""
    handles: dict[int | str, DurableOperationHandle] = {}
    for index, (key, operation) in enumerate(group.operations):
        member = _decided_selection.UnstartedMember(functools.partial(start, operation))
        if index == winner_index:
            member.settle(True, failed=False)
        handles[key] = DurableOperationHandle(
            key=key,
            index=index,
            kind="group" if isinstance(operation, list) else kind(operation),
            identity=getattr(operation, "condition_wait_occurrence_id", None) or f"not-started:{index}",
            base_sequence=0,
            size=_decided_selection.leaf_count(operation),
            selection_group_id="",
            operation=operation,
            _unstarted=member,
        )
    winner = handles[group.operations[winner_index][0]]
    return SelectionResult(
        key=winner.key,
        index=winner.index,
        kind=winner.kind,
        identity=winner.identity,
        value=True,
        failure=None,
        winner=winner,
        handles=handles,
    )


@dataclass(frozen=True)
class ParallelOutcome:
    """One member's result or failure from a parallel group using ``settle``."""

    value: Any = None
    failure: ActivityFailed | ChildWorkflowFailed | None = None

    @property
    def succeeded(self) -> bool:
        return self.failure is None

    def result(self) -> Any:
        """Return the member's value or raise its recorded failure."""
        if self.failure is not None:
            raise self.failure
        return self.value


@dataclass(frozen=True)
class _ParallelGroup:
    operations: tuple[Any, ...]
    on_failure: ParallelFailurePolicy


@dataclass(frozen=True)
class SelectionResult:
    """The one winner committed for a durable selection group."""

    key: int | str
    index: int
    kind: str
    identity: str
    value: Any
    failure: BaseException | None
    winner: DurableOperationHandle
    handles: Mapping[int | str, DurableOperationHandle]

    @property
    def succeeded(self) -> bool:
        return self.failure is None

    def result(self) -> Any:
        if self.failure is not None:
            raise self.failure
        return self.value

    def remaining(self) -> dict[int | str, DurableOperationHandle]:
        return {key: handle for key, handle in self.handles.items() if key != self.key}


@dataclass(frozen=True)
class CancelDurableOperation:
    """Explicitly cancel one still-running durable selection member."""

    handle: DurableOperationHandle

    def to_server_command(
        self,
        task_queue: str,
        **_: Any,
    ) -> dict[str, Any]:
        return {
            "type": "cancel_selection_operation",
            "selection_group_id": self.handle.selection_group_id,
            "member_key": self.handle.key,
            "member_index": self.handle.index,
            "member_base_sequence": self.handle.base_sequence,
            "member_size": self.handle.size,
            "operation_kind": self.handle.kind,
            "operation_identity": self.handle.identity,
        }


@dataclass(frozen=True)
class _ResolveConditionWait:
    wait_id: str
    satisfied: bool
    receipt: int | None
    competing_resolution_event_id: str | None = None

    def to_server_command(self, task_queue: str, **_: Any) -> dict[str, Any]:
        command: dict[str, Any] = {
            "type": "resolve_condition_wait", "condition_wait_id": self.wait_id, "satisfied": self.satisfied,
        }
        if self.receipt is not None:
            command["input_receipt_sequence"] = self.receipt
        if self.competing_resolution_event_id is not None:
            command["competing_resolution_event_id"] = self.competing_resolution_event_id
        return command


def _condition_predicate_fingerprint(predicate: Callable[[], bool]) -> str | None:
    """The stable v2 predicate fingerprint, or None without source (#258)."""
    return _stable_condition_fingerprint(predicate)



_MAX_SCOPE_REASON_LENGTH = 1000
#: An activity's outcomes, as an abandoned scoped member records them.
_ACTIVITY_OUTCOMES = frozenset({"ActivityCompleted", "ActivityFailed", "ActivityTimedOut", "ActivityCancelled"})


@dataclass(frozen=True)
class RequestScopeCancellation:
    """Yieldable request to cancel a cancellation scope (``request_scope_cancellation``).

    Build it with :meth:`CancellationScope.cancel`. Yielding it records the
    request in history at the next authored sequence and resumes with ``None``.
    The cancellation itself is raised later, as
    :class:`~durable_workflow.errors.CancellationScopeCancelled`, at the call
    inside the scope that is waiting when Server delivers it.
    """

    scope_id: str
    reason: str | None = None
    cleanup_timeout_seconds: int | None = None

    def __post_init__(self) -> None:
        if not scope_identity(self.scope_id) or self.scope_id == "root":
            raise ValueError("scope cancellation needs an opened scope; cancel the run to cancel root")
        if self.reason is not None and (
            not isinstance(self.reason, str) or len(self.reason) > _MAX_SCOPE_REASON_LENGTH
        ):
            raise ValueError("scope cancellation reason must be a string of at most 1000 characters")
        timeout = self.cleanup_timeout_seconds
        if timeout is not None and (type(timeout) is not int or not 1 <= timeout <= 3600):
            raise ValueError("scope cleanup_timeout_seconds must be an integer from 1 to 3600")

    def to_server_command(self, task_queue: str, **_: Any) -> dict[str, Any]:
        command: dict[str, Any] = {"type": "request_scope_cancellation", "scope_id": self.scope_id}
        if self.reason is not None:
            command["reason"] = self.reason
        if self.cleanup_timeout_seconds is not None:
            command["cleanup_timeout_seconds"] = self.cleanup_timeout_seconds
        return command


@dataclass(frozen=True)
class CancellationScope:
    """A durable cancellation scope opened by :meth:`WorkflowContext.cancellation_scope`.

    Activities, timers, child workflows and, on Native 3.63.0 and later,
    condition waits started while the scope's body runs belong to it.
    ``yield scope.cancel(reason)`` asks Server to cancel them; the workflow
    itself keeps running.
    """

    scope_id: str
    parent_scope_id: str
    shield_parent: bool

    def cancel(
        self, reason: str | None = None, *, cleanup_timeout_seconds: int | None = None,
    ) -> RequestScopeCancellation:
        """Return the yieldable request to cancel this scope.

        ``cleanup_timeout_seconds`` (1 to 3600, default 30 on Server) bounds
        how long the scope's members may take to clean up. The request
        is recorded when the workflow task completes. Server then fences the
        scope's activities, timers and open condition waits and asks its
        child workflows to cancel under their ``cancellation_policy``. The
        next call that waits inside the scope raises
        :class:`~durable_workflow.errors.CancellationScopeCancelled`.
        """
        return RequestScopeCancellation(self.scope_id, reason, cleanup_timeout_seconds)


Command = (
    ScheduleActivity | RecordLocalActivity | StartTimer | CompleteWorkflow | FailWorkflow
    | CompleteUpdate | FailUpdate | ContinueAsNew | RecordSideEffect | StartChildWorkflow
    | NexusServiceCall | RecordVersionMarker | UpsertMemo | UpsertSearchAttributes | WaitCondition
    | CancelDurableOperation | SignalExternalWorkflow | _ResolveConditionWait | RequestScopeCancellation
)

def _apply_parallel_group_metadata(
    command: Command,
    server_command: dict[str, Any],
) -> None:
    scope_id = getattr(command, "_cancellation_scope_id", "root")
    if scope_id != "root":
        server_command["cancellation_scope_id"] = scope_id
    cleanup = getattr(command, "_cancellation_cleanup", None)
    if cleanup is not None:
        server_command["cancellation_cleanup"] = dict(cleanup)
    path = getattr(command, "_parallel_group_path", None)
    if not path:
        return

    server_command.update(path[-1])
    server_command["parallel_group_path"] = [dict(entry) for entry in path]


def commands_to_server_commands(
    commands: Sequence[Command],
    task_queue: str,
    *,
    payload_codec: str = serializer.AVRO_CODEC,
    size_warning: serializer.PayloadSizeWarningConfig | None = serializer.DEFAULT_PAYLOAD_SIZE_WARNING,
    warning_context: PayloadWarningContext = None,
    external_storage: ExternalStorageDriver | None = None,
    external_storage_threshold_bytes: int | None = None,
    payload_protection: NamespacePayloadProtection | None = None,
) -> list[dict[str, Any]]:
    """Encode the next commands at the admission boundary, outside workflow replay."""
    server_commands: list[dict[str, Any]] = []
    envelope_jobs: list[tuple[int, str, Any, dict[str, str]]] = []
    encode_jobs: list[tuple[int, str, Any, dict[str, str]]] = []

    for command in commands:
        if payload_protection is not None and (
            isinstance(command, RecordLocalActivity | NexusServiceCall | SignalExternalWorkflow)
            or isinstance(command, RecordSideEffect) and command.workflow_stream is not None
        ):
            raise PayloadProtectionError("payload_envelope_unsupported")
        if isinstance(command, ScheduleActivity):
            command._validate_cancellation_policy()
            queue = command.queue or task_queue
            server_command: dict[str, Any] = {
                "type": "schedule_activity",
                "activity_type": command.activity_type,
                "queue": queue,
            }
            envelope_jobs.append((
                len(server_commands),
                "arguments",
                command.arguments,
                _payload_warning_context(
                    warning_context,
                    kind="activity_input",
                    task_queue=queue,
                    activity_name=command.activity_type,
                ),
            ))
            if command.retry_policy is not None:
                server_command["retry_policy"] = (
                    command.retry_policy.to_dict()
                    if isinstance(command.retry_policy, ActivityRetryPolicy)
                    else dict(command.retry_policy)
                )
            if command.start_to_close_timeout is not None:
                server_command["start_to_close_timeout"] = command.start_to_close_timeout
            if command.schedule_to_start_timeout is not None:
                server_command["schedule_to_start_timeout"] = command.schedule_to_start_timeout
            if command.schedule_to_close_timeout is not None:
                server_command["schedule_to_close_timeout"] = command.schedule_to_close_timeout
            if command.heartbeat_timeout is not None:
                server_command["heartbeat_timeout"] = command.heartbeat_timeout
            if command.worker_session is not None:
                server_command["worker_session"] = command.worker_session.to_wire()
            if command.cancellation_policy is not None:
                server_command["cancellation_policy"] = _canonical_activity_policy(command.cancellation_policy)
            server_commands.append(server_command)
            continue

        if isinstance(command, CompleteWorkflow):
            server_commands.append({"type": "complete_workflow"})
            envelope_jobs.append((
                len(server_commands) - 1,
                "result",
                to_payload_value(command.result),
                _payload_warning_context(
                    warning_context,
                    kind="workflow_result",
                    task_queue=task_queue,
                ),
            ))
            continue

        if isinstance(command, CompleteUpdate):
            server_commands.append({"type": "complete_update", "update_id": command.update_id})
            envelope_jobs.append((
                len(server_commands) - 1,
                "result",
                to_payload_value(command.result),
                _payload_warning_context(
                    warning_context,
                    kind="update_result",
                    task_queue=task_queue,
                ),
            ))
            continue

        if isinstance(command, ContinueAsNew):
            queue = command.task_queue or task_queue
            server_command = {"type": "continue_as_new", "queue": queue}
            if command.target_build is not None:
                server_command["target_build"] = command.target_build
            if command.workflow_type is not None:
                server_command["workflow_type"] = command.workflow_type
            server_commands.append(server_command)
            envelope_jobs.append((
                len(server_commands) - 1,
                "arguments",
                to_payload_values(list(command.arguments)),
                _payload_warning_context(
                    warning_context,
                    kind="continue_as_new_input",
                    task_queue=queue,
                ),
            ))
            continue

        if isinstance(command, RecordSideEffect):
            server_command = {"type": "record_side_effect"}
            if command.workflow_stream is not None:
                server_command["workflow_stream"] = command.workflow_stream
            server_commands.append(server_command)
            encode_jobs.append((
                len(server_commands) - 1,
                "result",
                command.result,
                _payload_warning_context(
                    warning_context,
                    kind="side_effect_result",
                    task_queue=task_queue,
                ),
            ))
            continue

        if isinstance(command, StartChildWorkflow):
            queue = command.task_queue or task_queue
            server_command = {
                "type": "start_child_workflow",
                "workflow_type": command.workflow_type,
                "queue": queue,
            }
            envelope_jobs.append((
                len(server_commands),
                "arguments",
                command.arguments,
                _payload_warning_context(
                    warning_context,
                    kind="child_workflow_input",
                    task_queue=queue,
                ),
            ))
            server_command.update(_canonical_child_policies({
                "parent_close_policy": command.parent_close_policy,
                "cancellation_policy": command.cancellation_policy,
            }))
            if command.retry_policy is not None:
                server_command["retry_policy"] = (
                    command.retry_policy.to_dict()
                    if isinstance(command.retry_policy, ActivityRetryPolicy)
                    else dict(command.retry_policy)
                )
            if command.execution_timeout_seconds is not None:
                server_command["execution_timeout_seconds"] = command.execution_timeout_seconds
            if command.run_timeout_seconds is not None:
                server_command["run_timeout_seconds"] = command.run_timeout_seconds
            if command.workflow_id is not None:
                server_command["workflow_id"] = command.workflow_id
            if command.timeout_cleanup_seconds is not None:
                server_command["timeout_cleanup_seconds"] = command.timeout_cleanup_seconds
            server_commands.append(server_command)
            continue

        if isinstance(command, NexusServiceCall):
            server_commands.append(command.to_server_command(
                task_queue, payload_codec=payload_codec, size_warning=size_warning,
                warning_context=warning_context, external_storage=external_storage,
                external_storage_threshold_bytes=external_storage_threshold_bytes,
            ))
            continue

        server_commands.append(command.to_server_command(
            task_queue,
            payload_codec=payload_codec,
            size_warning=size_warning,
            warning_context=warning_context,
        ))

    if payload_protection is not None:
        for index, key, value, context in envelope_jobs:
            _, boundary = PROTECTED_WORKFLOW_PAYLOADS[server_commands[index]["type"]]
            server_commands[index][key] = _payload_envelope(
                value,
                payload_codec=payload_codec,
                size_warning=size_warning,
                warning_context=context,
                external_storage=external_storage,
                external_storage_threshold_bytes=external_storage_threshold_bytes,
                protection=payload_protection.bind(boundary),
            )
        for index, key, value, context in encode_jobs:
            server_commands[index][key] = _payload_blob_or_external_envelope(
                value,
                payload_codec=payload_codec,
                size_warning=size_warning,
                warning_context=context,
                external_storage=external_storage,
                external_storage_threshold_bytes=external_storage_threshold_bytes,
                protection=payload_protection.bind("side_effect_result"),
            )
    elif envelope_jobs:
        envelopes = _payload_envelopes(
            [value for _, _, value, _ in envelope_jobs],
            payload_codec=payload_codec,
            size_warning=size_warning,
            warning_contexts=[context for _, _, _, context in envelope_jobs],
            external_storage=external_storage,
            external_storage_threshold_bytes=external_storage_threshold_bytes,
        )
        for (index, key, _, _), envelope_value in zip(envelope_jobs, envelopes, strict=True):
            server_commands[index][key] = envelope_value

    if payload_protection is None and encode_jobs:
        blobs = _payload_blobs_or_external_envelopes(
            [value for _, _, value, _ in encode_jobs],
            payload_codec=payload_codec,
            size_warning=size_warning,
            warning_contexts=[context for _, _, _, context in encode_jobs],
            external_storage=external_storage,
            external_storage_threshold_bytes=external_storage_threshold_bytes,
        )
        for (index, key, _, _), blob in zip(encode_jobs, blobs, strict=True):
            server_commands[index][key] = blob

    for command, server_command in zip(commands, server_commands, strict=True):
        _apply_parallel_group_metadata(command, server_command)

    return server_commands


# ── Context passed to the workflow's run() ───────────────────────────

_REPLAY_LOGGER = logging.getLogger("durable_workflow.workflow.replay")


class _ReplayLogger:
    """Logger that is silent when replaying committed history."""

    def __init__(self, inner: logging.Logger) -> None:
        self._inner = inner
        self._replaying = True

    def _set_replaying(self, replaying: bool) -> None:
        self._replaying = replaying

    def debug(self, msg: str, *args: Any, **kwargs: Any) -> None:
        if not self._replaying:
            self._inner.debug(msg, *args, **kwargs)

    def info(self, msg: str, *args: Any, **kwargs: Any) -> None:
        if not self._replaying:
            self._inner.info(msg, *args, **kwargs)

    def warning(self, msg: str, *args: Any, **kwargs: Any) -> None:
        if not self._replaying:
            self._inner.warning(msg, *args, **kwargs)

    def error(self, msg: str, *args: Any, **kwargs: Any) -> None:
        if not self._replaying:
            self._inner.error(msg, *args, **kwargs)


@dataclass(frozen=True)
class MessageStreamMessage:
    """One server-ordered message consumed from a durable named stream."""

    stream_name: str
    message_id: str
    position: int
    arguments: list[Any]


class MessageStream:
    """Replay-safe receiver for repeated, ordered workflow input."""

    def __init__(self, context: WorkflowContext, name: str) -> None:
        self._context = context
        self.name = name

    def receive(self, max_items: int = 1) -> Generator[Command, Any, list[MessageStreamMessage]]:
        """Wait for one message, then return a bounded currently-available batch."""
        if (
            not isinstance(max_items, int)
            or isinstance(max_items, bool)
            or not 1 <= max_items <= MESSAGE_STREAM_MAX_BATCH
        ):
            raise ValueError(f"max_items must be between 1 and {MESSAGE_STREAM_MAX_BATCH}")

        while not self._context._message_stream_pending(self.name):
            cursor = self._context._message_stream_cursor(self.name)
            self._context._message_stream_waits[self.name] = cursor
            yield self._context.wait_condition(
                lambda: self._context._message_stream_pending(self.name),
                key=f"message-stream:{self.name}:{cursor}",
            )

        self._context._message_stream_waits.pop(self.name, None)
        queue = self._context._message_stream_messages.setdefault(self.name, [])
        batch = queue[:max_items]
        del queue[: len(batch)]
        if batch:
            self._context._message_stream_cursors[self.name] = batch[-1].position
        return batch

    def receive_one(self) -> Generator[Command, Any, MessageStreamMessage]:
        """Wait for and return the next message."""
        batch = yield from self.receive(1)
        return batch[0]


@dataclass(frozen=True)
class _SagaCompensation:
    command: ScheduleActivity
    registration_order: int


class Saga:
    """Deterministic reverse-order activity compensation helper.

    Register a compensation only after its corresponding forward step has
    completed. :meth:`run` compensates on ordinary workflow failure or
    cooperative cancellation, using regular activity commands so replay uses
    the existing command/history protocol.
    """

    def __init__(self, context: WorkflowContext) -> None:
        self._context = context
        self._compensations: list[_SagaCompensation] = []
        self._closed = False

    def add_compensation(
        self,
        activity_type: str,
        arguments: list[Any] | None = None,
        *,
        queue: str | None = None,
        retry_policy: ActivityRetryPolicyInput | None = None,
        start_to_close_timeout: int | None = None,
        schedule_to_start_timeout: int | None = None,
        schedule_to_close_timeout: int | None = None,
        heartbeat_timeout: int | None = None,
    ) -> Saga:
        """Register one compensation at the current deterministic position."""
        if self._closed:
            raise RuntimeError("cannot register a compensation after saga compensation has started")
        if not isinstance(activity_type, str) or not activity_type.strip():
            raise ValueError("compensation activity_type must be a non-empty string")
        command = self._context.schedule_activity(
            activity_type,
            list(arguments or []),
            queue=queue,
            retry_policy=retry_policy,
            start_to_close_timeout=start_to_close_timeout,
            schedule_to_start_timeout=schedule_to_start_timeout,
            schedule_to_close_timeout=schedule_to_close_timeout,
            heartbeat_timeout=heartbeat_timeout,
        )
        self._compensations.append(_SagaCompensation(command=command, registration_order=len(self._compensations) + 1))
        return self

    def compensate(self, initiating_failure: BaseException) -> Any:
        """Yield registered compensations in reverse order.

        Compensation stops at the first compensation failure and raises
        :class:`SagaCompensationFailed`, preserving both typed causes.
        """
        if self._closed:
            raise RuntimeError("a saga instance can only compensate once")
        self._closed = True
        with self._context.cancellation_shield():
            for compensation in reversed(self._compensations):
                try:
                    yield compensation.command
                except (Exception, WorkflowCancelled) as compensation_failure:
                    raise SagaCompensationFailed(
                        initiating_failure,
                        compensation_failure,
                        compensation_activity_type=compensation.command.activity_type,
                        compensation_registration_order=compensation.registration_order,
                    ) from compensation_failure

    def run(self, forward: Callable[[Saga], Any]) -> Any:
        """Run ``forward`` and compensate if it fails or is cancelled."""
        if self._closed:
            raise RuntimeError("a saga instance can only be run once")
        try:
            result = forward(self)
            if hasattr(result, "send"):
                value = yield from result
                self._closed = True
                return value
            self._closed = True
            return result
        except (Exception, WorkflowCancelled) as initiating_failure:
            yield from self.compensate(initiating_failure)
            raise


_ACTIVE_WORKFLOW_REPLAY: ContextVar[WorkflowContext | None] = ContextVar("active_workflow_replay", default=None)


@dataclass(frozen=True)
class CancellationScopeOpening:
    """An authored opening awaiting proof on the current workflow claim."""

    sequence: int
    parent_scope_id: str
    shield_parent: bool


@dataclass(frozen=True)
class _OpenCancellationScope:
    parent_scope_id: str
    shield_parent: bool
    # Whether the workflow left the flag out and a shield set it.
    opened_in_shield: bool = False


@dataclass
class _HandlerScopeAccess:
    """What an update or query handler may do with the run's scopes (sdk-python#548).

    ``history`` is the committed history the handler sees. ``kind`` is
    ``"update"`` for an update running now, ``"replayed_update"`` for a
    recorded update that replay reproduces, or ``"query"``, which is read-only.
    """

    kind: str
    history: Sequence[dict[str, Any]]
    run_id: str
    requests: list[RequestScopeCancellation] = field(default_factory=list)
    # Set when this worker can't do what the handler asked for: the task fails.
    refusal: CancellationScopeNotSupported | None = None


@dataclass(frozen=True)
class ScheduleOrigin:
    """The schedule fire that started a run, read from its ``ScheduleTriggered`` event.

    ``occurrence_time`` is the time the scheduler evaluated: the jittered fire
    time for a tick, or the enumerated time for a backfill. It is not the run's
    actual start time. It is ``None`` for a fire recorded without an occurrence,
    such as a manual trigger.
    """

    schedule_id: str
    occurrence_time: datetime | None
    trigger_number: int | None


def _schedule_origin(events: Iterable[Mapping[str, Any]]) -> ScheduleOrigin | None:
    """The run's own schedule origin from recorded history, or ``None``."""
    for event in events:
        if _history_event_type(event) != "ScheduleTriggered":
            continue
        payload = event.get("payload")
        if not isinstance(payload, Mapping):
            return None
        schedule_id = payload.get("schedule_id")
        if not isinstance(schedule_id, str) or schedule_id == "":
            return None
        occurrence: datetime | None = None
        recorded = payload.get("occurrence_time")
        if isinstance(recorded, str):
            with contextlib.suppress(ValueError):
                parsed = datetime.fromisoformat(recorded.replace("Z", "+00:00"))
                if parsed.utcoffset() is not None:
                    occurrence = parsed
        trigger = payload.get("trigger_number")
        return ScheduleOrigin(
            schedule_id=schedule_id,
            occurrence_time=occurrence,
            trigger_number=trigger if type(trigger) is int and trigger > 0 else None,
        )
    return None


def _no_behavior_flag(flag_id: str) -> bool:
    return False


def _body_takes_scope(body: Callable[..., Any]) -> bool:
    """Whether a scope body accepts the :class:`CancellationScope` positionally."""
    try:
        parameters = inspect.signature(body).parameters.values()
    except (TypeError, ValueError):
        return False
    return any(
        parameter.kind is inspect.Parameter.VAR_POSITIONAL or (
            parameter.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
            and parameter.default is inspect.Parameter.empty
        )
        for parameter in parameters
    )


class WorkflowContext:
    """Replay-safe helper surface passed to workflow ``run`` methods."""

    def __init__(
        self,
        *,
        workflow_id: str = "",
        run_id: str = "",
        current_time: datetime | None = None,
        external_storage: ExternalStorageDriver | None = None,
        external_storage_cache: ExternalPayloadCache | None = None,
        workflow_command_id: str | None = None,
        cancel_requested: bool = False,
        allow_cancellation_scope_authoring: bool = False,
        _allow_wall_clock: bool = True,
        _protected_payloads: bool = False,
        allow_continue_as_new_target_build: bool = False,
    ) -> None:
        self._workflow_id = workflow_id
        self._run_id = run_id
        self._protected_payloads = _protected_payloads
        self._current_time = current_time
        if self._current_time is None and _allow_wall_clock:
            self._current_time = datetime.now(timezone.utc)
        self._replay_clock_error: str | None = None
        self._business_clock = replay_clock.BusinessReplayClock(
            [], workflow_id, run_id, sequence_claim=_workflow_sequence,
        )
        self._workflow_command_id = workflow_command_id or run_id or workflow_id
        # The workflow task's history budget figures (sdk-python#599).
        self._task_history_budget: HistoryBudget | None = None
        self._cancel_requested = bool(cancel_requested)
        self._cancellation_request_id: str | None = None
        self._cancellation_context: CancellationContext | ScopedCancellationContext | None = None
        # Timeout interruptions this runtime raised, compared by identity (server#1201).
        self._delivered_timeout_interruptions: list[WorkflowCancelled] = []
        self._scope_cancellation_states: dict[str, ScopedCancellationContext] = {}
        self._cancellation_scope_parents: dict[str, str] = {}
        self._scope_cleanup_proofs: dict[str, dict[str, str]] = {}
        self._cancellation_replay_time: datetime | None = None
        self._cancellation_replay_time_available = False
        self._cancellation_shield_depth = 0
        # The depth at which the current scope opened. Shields above it are the scope's own.
        self._cancellation_scope_shield_depth = 0
        self._allow_cancellation_scope_authoring = allow_cancellation_scope_authoring
        # Native's discovered scope contract; None in candidate replay tests.
        self._cancellation_scope_capability: CancellationScopeCapability | None = None
        self._allow_continue_as_new_target_build = allow_continue_as_new_target_build
        self._cancellation_scope_id = "root"
        # Set while an update or query handler runs (sdk-python#548).
        self._handler_scope_access: _HandlerScopeAccess | None = None
        seed = int(hashlib.sha256(run_id.encode()).hexdigest()[:16], 16)
        self._rng = random.Random(seed)
        self._uuid7_counter = 0
        self._nexus_call_counter = 0
        self._condition_wait_counter = 0
        # Set by replay over recorded logical turns (sdk-python#516).
        self._behavior_flag: Callable[[str], bool] = _no_behavior_flag
        self._message_stream_messages: dict[str, list[MessageStreamMessage]] = {}
        self._message_stream_cursors: dict[str, int] = {}
        self._message_stream_waits: dict[str, int] = {}
        self._external_storage = external_storage
        self._external_storage_cache = external_storage_cache
        self._workflow_stream_command_counter = 0
        self._schedule_origin: ScheduleOrigin | None = None
        self.logger = _ReplayLogger(_REPLAY_LOGGER)
        # Set by replay while the workflow's code runs past its recorded steps.
        self._beyond_history = False
        # The replay of a query failed before the last recorded step.
        self._recorded_steps_left = False
        self._unyielded_steps: list[_unyielded.StepOrigin] = []
        # The steps created before `run` returned its generator. A `run` without
        # `yield` returns its result instead, so none of them was yielded.
        self._entry_steps: list[tuple[Any, _unyielded.StepOrigin]] | None = None
        # The latest step of each class, for an error that names the class.
        self._latest_steps: dict[str, _unyielded.StepOrigin] = {}

    @property
    def workflow_id(self) -> str:
        """Original workflow identity, retained across continue-as-new runs."""
        return self._workflow_id

    @property
    def run_id(self) -> str:
        """Current run identity, stable on replay and new after continue-as-new."""
        return self._run_id

    @property
    def schedule_origin(self) -> ScheduleOrigin | None:
        """The schedule fire that started this run, or ``None`` if no schedule did.

        It comes from the run's recorded ``ScheduleTriggered`` history event, so
        it is available on the first workflow task and identical on replay.
        """
        return self._schedule_origin

    def cancellation_scope(
        self, body: Callable[..., Any], *, shield_parent: bool = False,
    ) -> Generator[Any, Any, Any]:
        """Run ``body`` inside a durable cancellation scope, using ``yield from``.

        Activities, timers, child workflows and condition waits that ``body``
        starts belong to the scope. A body that takes one positional
        parameter receives the :class:`CancellationScope`;
        ``yield scope.cancel(reason)`` asks Server
        to cancel the scope's members while the workflow keeps running. The
        call in the scope that is waiting when Server delivers the
        cancellation raises :class:`~durable_workflow.errors.CancellationScopeCancelled`.
        Catch it to continue after the scope.

        Scopes nest. ``shield_parent=True`` opens a scope that a cancellation
        of its parent (or of the run) does not reach, for cleanup work. A scope
        opened inside ``cancellation_shield()`` is always opened like that.

        A condition wait joins the scope when the Server lists
        ``condition_wait`` in the capability's ``member_kinds`` (Native 3.63.0
        and later); its timeout joins with it. Otherwise the workflow
        task fails, as for a local activity in a scope.

        A scoped activity may use the ``abandon`` policy when the Server lists
        ``abandon`` in ``activity_cancellation_policies`` (Native 3.67.0 and
        later); otherwise the workflow task fails. The
        scope's cancellation leaves it running. Awaiting its selection handle
        after the delivery returns a result recorded before the delivery, and
        otherwise raises the scoped cancellation.

        Scopes need a Server that advertises ``cancellation_scopes`` version 1
        and a worker registered with ``cooperative_cancellation``. Otherwise the
        workflow task fails with
        :class:`~durable_workflow.errors.CancellationScopeNotSupported`, which
        the workflow's code can't catch: the Server retries the task, and a worker
        that supports scopes goes on with the run. The body starts only after
        replay proves the scope's recorded opening.

        After the scope's cancellation arrived, no new step starts in it: each
        one raises the same ``CancellationScopeCancelled`` at once. Run cleanup
        after the scope, or inside ``cancellation_shield()``.
        """
        if _ACTIVE_WORKFLOW_REPLAY.get() is not self:
            raise CancellationScopeNotSupported(
                "cancellation_scope_execution_not_supported",
                "a cancellation scope can only be opened by the code of a running workflow",
            )
        if type(shield_parent) is not bool or not callable(body):
            raise TypeError("cancellation_scope requires a callable body and boolean shield_parent")
        takes_scope = _body_takes_scope(body)
        parent = self._cancellation_scope_id
        prior = (self._cancel_requested, self._cancellation_request_id, self._cancellation_context)
        # A shield holds back what comes from outside it, so the Server mustn't pass the
        # cancellation of the parent or of the run on to a scope opened inside it.
        shielded = self._cancellation_shield_depth > self._cancellation_scope_shield_depth
        # The Server opens nothing in a cancelled scope, so a shielded scope belongs further out.
        opening_parent = self._uncancelled_scope(parent) if shield_parent or shielded else parent
        scope_id = yield _OpenCancellationScope(
            opening_parent, shield_parent or shielded, shielded and not shield_parent,
        )
        if not scope_identity(scope_id) or scope_id == "root":
            raise LocalActivityExecutionAborted("scope body requires its original canonical opening identity")
        self._cancellation_scope_parents[scope_id] = opening_parent
        outer_shield_depth = self._cancellation_scope_shield_depth
        self._cancellation_scope_shield_depth = self._cancellation_shield_depth
        self._cancellation_scope_id = scope_id
        scoped_context = self._scope_cancellation_states.get(scope_id)
        self._cancel_requested = scoped_context is not None
        self._cancellation_request_id = scoped_context.request_id if scoped_context is not None else None
        self._cancellation_context = scoped_context
        try:
            result = body(CancellationScope(scope_id, opening_parent, shield_parent)) if takes_scope else body()
            if isinstance(result, Generator):
                return (yield from result)
            return result
        finally:
            self._cancellation_scope_shield_depth = outer_shield_depth
            self._cancellation_scope_id = parent
            parent_context = self._scope_cancellation_states.get(parent)
            if parent_context is None:
                self._cancel_requested, self._cancellation_request_id, self._cancellation_context = prior
            else:
                self._cancel_requested = True
                self._cancellation_request_id = parent_context.request_id
                self._cancellation_context = parent_context

    def _uncancelled_scope(self, scope_id: str) -> str:
        """The nearest scope, from ``scope_id`` outwards, whose cancellation wasn't delivered."""
        while scope_id in self._scope_cancellation_states:
            scope_id = self._cancellation_scope_parents.get(scope_id, "root")
        return scope_id

    def cancellation_scope_id(self) -> str | None:
        """The scope of the operation the run is waiting on, from an update or query handler.

        That is the scope of the run's latest activity, timer, child workflow
        or condition wait that has not closed. Returns ``None`` when that
        operation runs outside every scope, or when nothing is open. Pass the
        identity to :meth:`request_scope_cancellation` to cancel the scope.

        Workflow code knows its scope from :meth:`cancellation_scope`, so
        calling this from ``run()`` or a signal handler raises
        ``RuntimeError``.
        """
        access = self._handler_scope_access
        if access is None:
            raise RuntimeError(
                "cancellation_scope_id() is available in update and query handlers; workflow code receives "
                "its CancellationScope from ctx.cancellation_scope()",
            )
        return waited_scope(access.history, access.run_id)

    def request_scope_cancellation(
        self, scope_id: str, reason: str | None = None, *, cleanup_timeout_seconds: int | None = None,
    ) -> None:
        """Request the cancellation of a scope this run opened, from an update handler.

        The worker sends ``request_scope_cancellation`` in the same workflow
        task completion as the update's ``complete_update``. Server delivers
        the cancellation on a later workflow task, exactly as for
        ``yield scope.cancel(...)``: the call waiting inside the scope raises
        :class:`~durable_workflow.errors.CancellationScopeCancelled`. If the
        handler raises, the update fails and no request is sent.

        ``reason`` and ``cleanup_timeout_seconds`` (1 to 3600) are validated as
        :meth:`CancellationScope.cancel` validates them. A scope the run did
        not open raises ``ValueError``. Without a Server that advertises
        ``cancellation_scopes`` version 1 to a worker registered with
        ``cooperative_cancellation``, the workflow task fails with
        :class:`~durable_workflow.errors.CancellationScopeNotSupported`, and
        the Server retries it. Query handlers
        are read-only and get ``RuntimeError``, as do ``run()`` and signal
        handlers: workflow code yields :meth:`CancellationScope.cancel`.
        """
        access = self._handler_scope_access
        if access is None or access.kind == "query":
            raise RuntimeError(
                "only an update handler can request a cancellation scope's cancellation; query handlers are "
                "read-only, and workflow code yields scope.cancel()",
            )
        if self._cancellation_scope_capability is None:
            access.refusal = CancellationScopeNotSupported(
                "cancellation_scope_execution_not_supported",
                "cancelling a scope needs a Server that advertises cancellation_scopes version 1 and a worker "
                "registered with cooperative_cancellation",
            )
            raise access.refusal
        request = RequestScopeCancellation(scope_id, reason, cleanup_timeout_seconds)
        if scope_id not in opened_scopes(access.history, access.run_id):
            raise ValueError(f"an update handler can only cancel a scope this run opened; {scope_id!r} is not one")
        access.requests.append(request)

    def message_stream(self, name: str) -> MessageStream:
        """Open an instance-scoped durable input stream by its portable name."""
        self._require_unprotected_payloads()
        if not isinstance(name, str) or not name or len(name) > 128:
            raise ValueError("message stream name must contain 1-128 characters")
        allowed = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._:-"
        if any(character not in allowed for character in name):
            raise ValueError("message stream name contains unsupported characters")
        return MessageStream(self, name)

    def _require_unprotected_payloads(self) -> None:
        if self._protected_payloads:
            raise PayloadProtectionError("payload_envelope_unsupported")

    def _message_stream_pending(self, name: str) -> bool:
        return bool(self._message_stream_messages.get(name))

    def _message_stream_cursor(self, name: str) -> int:
        return self._message_stream_cursors.get(name, 0)

    def _accept_message_stream(self, arguments: list[Any]) -> None:
        if len(arguments) != 1 or not isinstance(arguments[0], Mapping):
            return
        envelope = arguments[0]
        stream_name = envelope.get("stream_name")
        if (
            envelope.get("schema") == MESSAGE_STREAM_CURSOR_SCHEMA
            and isinstance(stream_name, str)
            and isinstance(envelope.get("through_position"), int)
            and not isinstance(envelope.get("through_position"), bool)
            and envelope["through_position"] >= 0
        ):
            through_position = envelope["through_position"]
            self._message_stream_cursors[stream_name] = max(
                through_position,
                self._message_stream_cursor(stream_name),
            )
            queue = self._message_stream_messages.setdefault(stream_name, [])
            self._message_stream_messages[stream_name] = [
                message for message in queue if message.position > through_position
            ]
            return

        message_id = envelope.get("message_id")
        position = envelope.get("position")
        payload_envelope = envelope.get("payload_envelope")
        if (
            envelope.get("schema") != MESSAGE_STREAM_SCHEMA
            or not isinstance(stream_name, str)
            or not isinstance(message_id, str)
            or not isinstance(position, int)
            or isinstance(position, bool)
            or position < 1
            or not isinstance(payload_envelope, Mapping)
        ):
            return
        try:
            values = serializer.decode_envelope(
                dict(payload_envelope),
                external_storage=self._external_storage,
                external_storage_cache=self._external_storage_cache,
            )
        except (TypeError, ValueError):
            return
        if not isinstance(values, list):
            return
        if position <= self._message_stream_cursor(stream_name):
            return
        queue = self._message_stream_messages.setdefault(stream_name, [])
        if any(message.position == position or message.message_id == message_id for message in queue):
            return
        queue.append(MessageStreamMessage(stream_name, message_id, position, list(values)))
        queue.sort(key=lambda message: message.position)

    @property
    def is_cancellation_requested(self) -> bool:
        """Whether cancellation has reached this replay's authored boundary.

        Transport observation alone does not set this flag. Server's terminal
        ``/cancel`` route does not deliver a cooperative workflow exception.
        """
        return self._cancel_requested

    def throw_if_cancellation_requested(self) -> None:
        """Raise :class:`WorkflowCancelled` at an explicit safe point."""
        if self._cancel_requested and self._cancellation_shield_depth == 0:
            raise self._delivered_cancellation(
                "workflow cancellation was requested", request_id=self._cancellation_request_id,
                context=self._cancellation_context,
            )

    def _delivered_cancellation(
        self, message: str, *, request_id: str | None,
        context: CancellationContext | ScopedCancellationContext | None,
    ) -> WorkflowCancelled:
        """The exception the runtime raises for a delivered request, remembered when it is a timeout."""
        exception = _cancellation_requested(message, request_id=request_id, context=context)
        if isinstance(exception, WorkflowTimeoutCleanupRequested):
            self._delivered_timeout_interruptions.append(exception)
        return exception

    def _workflow_failure(self, exception: BaseException) -> FailWorkflow:
        """The ``fail_workflow`` command for an exception that escaped workflow code."""
        command = _fail_workflow_from_exception(exception)
        command.interruption = _timeout_cleanup.failure_interruption(
            exception, delivered=self._delivered_timeout_interruptions, run_id=self._run_id,
        )
        return command

    @property
    def cancellation_context(self) -> CancellationContext | ScopedCancellationContext | None:
        """Original metadata, visible only at committed cancellation delivery."""
        return self._cancellation_context

    def _observe_cancellation_replay_time(self, event: Mapping[str, Any] | None) -> None:
        payload = event.get("payload") if event is not None else None
        # A step reused by redrive keeps the time it was first recorded, as in
        # Core's RedriveReplayClock::recordedAt; it overrides the event's own time.
        if isinstance(payload, Mapping) and isinstance(payload.get("reused_recorded_at"), str):
            timestamp: Any = payload["reused_recorded_at"]
        else:
            timestamp = event.get("timestamp") if event is not None else None
            if timestamp is None and event is not None:
                timestamp = event.get("recorded_at")
        self._cancellation_replay_time_available = False
        if not isinstance(timestamp, str):
            return
        try:
            recorded_time = _timestamp(timestamp)
        except ValueError:
            return
        if self._cancellation_replay_time is None or recorded_time > self._cancellation_replay_time:
            self._cancellation_replay_time = recorded_time
        self._cancellation_replay_time_available = True

    def _bind_cancellation_context(
        self, context: CancellationContext | ScopedCancellationContext, *, authority_deadline: datetime | None = None,
    ) -> CancellationContext | ScopedCancellationContext:
        reference = weakref.ref(self)

        def replay_time() -> datetime:
            active = reference()
            if active is None or _ACTIVE_WORKFLOW_REPLAY.get() is not active:
                raise RuntimeError("cancellation remaining time requires active workflow replay")
            if not active._cancellation_replay_time_available or active._cancellation_replay_time is None:
                raise RuntimeError("cancellation replay boundary requires a recorded timestamp")
            return active._cancellation_replay_time

        if isinstance(context, ScopedCancellationContext):
            return context._with_replay_clock(replay_time, authority_deadline)
        return context._with_replay_clock(replay_time)

    @contextlib.contextmanager
    def cancellation_shield(self) -> Generator[None, None, None]:
        """Hold back the run's cancellation while its body runs, for cleanup work.

        The cancellation arrives at the first call after the shield. A scope
        opened inside the shield isn't reached by it either, but takes its own
        cancellation at once. The cancellation of a scope *around* the shield
        still arrives inside it. A step that starts in a shield after that
        belongs to the nearest scope that isn't cancelled, or to the run. Timers
        and prepared local activities stay in the cancelled scope as its cleanup.

        The Server still enforces the original cleanup deadline, task lease
        and termination fence. This scope does not extend any of them.
        """
        self._cancellation_shield_depth += 1
        try:
            yield
        finally:
            self._cancellation_shield_depth -= 1

    def saga(self) -> Saga:
        """Create a deterministic reverse-order compensation scope."""
        return Saga(self)

    @_unyielded.step
    def schedule_activity(
        self,
        activity_type: str,
        arguments: list[Any],
        *,
        queue: str | None = None,
        retry_policy: ActivityRetryPolicyInput | None = None,
        start_to_close_timeout: int | None = None,
        schedule_to_start_timeout: int | None = None,
        schedule_to_close_timeout: int | None = None,
        heartbeat_timeout: int | None = None,
        worker_session: WorkerSessionOptions | None = None,
        cancellation_policy: str | CancellationPolicy | None = None,
        result_type: Any = None,
    ) -> ScheduleActivity:
        """Yield an activity request.

        Dataclass and ``Enum`` arguments are sent as their neutral values.
        ``result_type`` opts in to decoding the completed result to that
        annotation (the types :func:`durable_workflow.activity.defn` lists for
        ``typed=True``), in single calls, parallel groups and selections. It
        changes only the value this workflow receives; history keeps the
        neutral payload. A recorded result that does not match is never
        delivered to workflow code: the workflow task faults with
        :class:`~durable_workflow.errors.PayloadTypeMismatch` (reason
        ``payload_type_mismatch``) and the run waits for a worker whose
        ``result_type`` accepts the value. Declare ``T | None`` or ``Any`` for
        results that are legitimately optional or vary in shape.
        """
        return ScheduleActivity(
            activity_type=activity_type,
            arguments=list(arguments),
            queue=queue,
            retry_policy=retry_policy,
            start_to_close_timeout=start_to_close_timeout,
            schedule_to_start_timeout=schedule_to_start_timeout,
            schedule_to_close_timeout=schedule_to_close_timeout,
            heartbeat_timeout=heartbeat_timeout,
            worker_session=worker_session,
            cancellation_policy=cancellation_policy,
            result_type=result_type,
        )

    @_unyielded.step
    def local_activity(
        self,
        activity_type: str,
        arguments: list[Any],
        *,
        retry_policy: Mapping[str, Any] | None = None,
        start_to_close_timeout: int | None = None,
        schedule_to_close_timeout: int | None = None,
        heartbeat_timeout: int | None = None,
        cancellation_policy: str | CancellationPolicy | None = None,
    ) -> RecordLocalActivity:
        """Yield an activity executed in this workflow worker process."""
        self._require_unprotected_payloads()
        return RecordLocalActivity(
            activity_type,
            list(arguments),
            retry_policy=retry_policy,
            start_to_close_timeout=start_to_close_timeout,
            schedule_to_close_timeout=schedule_to_close_timeout,
            heartbeat_timeout=heartbeat_timeout,
            cancellation_policy=cancellation_policy,
        )

    @_unyielded.step
    def start_timer(self, seconds: int) -> StartTimer:
        """Yield a durable timer that resolves after ``seconds`` seconds."""
        return StartTimer(delay_seconds=seconds)

    @_unyielded.step
    def sleep(self, seconds: float) -> StartTimer:
        """Sleep for ``seconds`` seconds of durable wall time.

        Sugar over :meth:`start_timer` that accepts a float and rounds up to
        the next whole second (the server stores timer deadlines as integer
        seconds). The call is still a single yield of a durable command —
        use ``yield ctx.sleep(60)`` or bare ``yield ctx.sleep(60)`` from the
        workflow ``run`` method.
        """
        return StartTimer(delay_seconds=max(0, math.ceil(seconds)))

    @_unyielded.step
    def wait_condition(
        self,
        predicate: Callable[[], bool],
        *,
        key: str | None = None,
        timeout: float | None = None,
    ) -> WaitCondition:
        """Yield execution until ``predicate()`` returns truthy.

        A wait whose predicate already holds returns ``True`` at once and
        records nothing in history.

        The predicate is evaluated against the workflow's in-memory state on
        every replay tick — typically mutated by ``@signal`` / ``@update``
        handlers as external events arrive. If ``timeout`` is provided and
        elapses before the predicate becomes true, the yield resolves to
        ``False`` (otherwise ``True``). The fractional ``timeout`` is rounded
        up to the next whole second to match the server's integer-second
        timer resolution.

        The deadline is fixed when the wait first opens. A signal that leaves
        the predicate false re-drives the workflow, and the wait reopens with
        only the time left before that deadline, so signals never extend it.

        Each authored call gets a deterministic occurrence ID. Reopens keep
        the first recorded ID, including its absence in legacy histories.
        """
        timeout_seconds: int | None = None
        if timeout is not None:
            timeout_seconds = max(0, math.ceil(timeout))
        occurrence_id = self._next_condition_wait_occurrence()
        return WaitCondition(
            predicate=predicate,
            condition_key=key,
            condition_definition_fingerprint=_condition_predicate_fingerprint(predicate),
            timeout_seconds=timeout_seconds,
            condition_wait_occurrence_id=occurrence_id,
        )

    def _next_condition_wait_occurrence(self) -> str:
        occurrence_id = f"python:condition-wait:{self._condition_wait_counter}"
        self._condition_wait_counter += 1
        return occurrence_id

    @_unyielded.step
    def parallel(
        self,
        operations: Sequence[Any],
        *,
        on_failure: ParallelFailurePolicy = "propagate",
    ) -> _ParallelGroup:
        """Yield a group with an explicit failure policy.

        ``propagate`` raises the first recorded failure and leaves siblings
        running. ``cancel_remaining`` raises the same failure after the server
        records sibling cancellations. ``settle`` waits for all members and
        returns a :class:`ParallelOutcome` per member in authored order.
        """
        if on_failure not in _PARALLEL_FAILURE_POLICIES:
            raise ValueError(f"unknown parallel group failure policy {on_failure!r}")
        members = tuple(operations)
        if not members:
            raise ValueError("explicit parallel groups require at least one operation")
        return _ParallelGroup(members, on_failure)

    @_unyielded.step
    def select(
        self,
        operations: Mapping[int | str, Any] | Sequence[Any],
    ) -> SelectGroup:
        """Start independent durable operations and wait for one winner.

        A mapping preserves application-defined member keys. A sequence uses
        stable integer indexes. Supported members are activities, child
        workflows, timers, conditions, and nested ordinary parallel lists.

        A condition that already holds wins at once, the first one in the list,
        and no member is started: when the signal has already arrived, the
        activity doesn't start. If it has to run in any case, call it after the
        race. Awaiting the handle of such a member starts it too.
        """
        entries = tuple(operations.items()) if isinstance(operations, Mapping) else tuple(enumerate(operations))
        if not entries:
            raise ValueError("durable selection requires at least one operation")
        keys = [key for key, _ in entries]
        if any(isinstance(key, bool) or not isinstance(key, int | str) for key in keys):
            raise TypeError("durable selection member keys must be strings or integers")
        if any(not _valid_selection_key(key) for key in keys):
            raise ValueError(
                "durable selection member keys must be non-empty strings or non-negative integers"
            )
        if len(set(keys)) != len(keys):
            raise ValueError("durable selection member keys must be unique")
        return SelectGroup(entries)

    @_unyielded.step
    def side_effect(self, fn: Callable[[], Any]) -> RecordSideEffect:
        return RecordSideEffect(result=None, _effect=fn)

    def history_budget(self) -> RecordHistoryBudget:
        """Yield a replay-safe reading of the run's history budget.

        ``budget = yield ctx.history_budget()`` returns a
        :class:`HistoryBudget`: the Server's event count, history size,
        fan-out and pressure for the run when the current workflow task
        began. The first run records the reading as a side effect, so replay
        returns the same figures instead of the history's current ones, and
        the workflow can branch on it, for example to continue as new::

            budget = yield ctx.history_budget()
            if budget.continue_as_new_recommended:
                return ctx.continue_as_new(state)

        Each call records its own reading. Replay that finds another side
        effect at this position, or a record that isn't a budget reading,
        raises :class:`~durable_workflow.errors.NonDeterministicReplayError`
        with ``history_budget_record_mismatch``. Without Server figures, such
        as in offline replay that authors a new reading or a Server that sends
        none, ``event_count`` counts the history the worker received and the
        other figures are ``None``. It records the same value as the PHP
        SDK's ``WorkflowContext::historyBudget()``.
        """
        budget = self._task_history_budget or HistoryBudget._from_task({}, ())
        return RecordHistoryBudget(result=None, _effect=budget._to_record)

    def append_workflow_stream(
        self,
        stream_name: str,
        items: Sequence[WorkflowStreamAppendItem],
        *,
        max_pending_items: int | None = None,
    ) -> RecordSideEffect:
        """Append output items at a replay-safe workflow command boundary.

        Each typed item accepts a payload value or explicit ``payload_reference``
        plus optional ``item_type`` and ``content_type`` fields. The durable
        workflow command identity is used to derive stable per-item idempotency
        keys.
        """
        self._require_unprotected_payloads()
        if not stream_name:
            raise ValueError("stream_name must not be empty")
        if not items:
            raise ValueError("items must not be empty")

        command_ordinal = self._workflow_stream_command_counter
        self._workflow_stream_command_counter += 1
        identity = self._workflow_command_id
        wire_items: list[dict[str, Any]] = []
        for item_index, item in enumerate(items):
            if not isinstance(item, WorkflowStreamAppendItem):
                raise TypeError("workflow stream items must be WorkflowStreamAppendItem instances")
            wire_item: dict[str, Any] = {}
            if item.payload is not None or item.payload_reference is None:
                wire_item["payload"] = serializer.envelope(item.payload)
                wire_item["payload_codec"] = serializer.AVRO_CODEC
            if item.payload_reference is not None:
                wire_item["payload_reference"] = item.payload_reference
                wire_item.setdefault("payload_codec", serializer.AVRO_CODEC)
            if item.item_type is not None:
                wire_item["item_type"] = item.item_type
            if item.content_type is not None:
                wire_item["content_type"] = item.content_type
            wire_item["idempotency_key"] = f"dw-stream:{identity}:{command_ordinal}:{item_index}"
            wire_items.append(wire_item)

        directive: dict[str, Any] = {
            "operation": "append",
            "stream_name": stream_name,
            "command_identity": identity,
            "command_ordinal": command_ordinal,
            "items": wire_items,
        }
        if max_pending_items is not None:
            if max_pending_items < 1:
                raise ValueError("max_pending_items must be at least 1")
            directive["max_pending_items"] = max_pending_items
        return RecordSideEffect(result=None, workflow_stream=directive)

    def close_workflow_stream(
        self,
        stream_name: str,
        *,
        retention_seconds: int | None = None,
    ) -> RecordSideEffect:
        """Close a run-scoped output stream at a replay-safe boundary."""
        return self._finish_workflow_stream(
            stream_name,
            error_reason=None,
            retention_seconds=retention_seconds,
        )

    def error_workflow_stream(
        self,
        stream_name: str,
        error_reason: str,
        *,
        retention_seconds: int | None = None,
    ) -> RecordSideEffect:
        """Mark a run-scoped output stream errored at a replay-safe boundary."""
        if not error_reason:
            raise ValueError("error_reason must not be empty")
        return self._finish_workflow_stream(
            stream_name,
            error_reason=error_reason,
            retention_seconds=retention_seconds,
        )

    def _finish_workflow_stream(
        self,
        stream_name: str,
        *,
        error_reason: str | None,
        retention_seconds: int | None,
    ) -> RecordSideEffect:
        self._require_unprotected_payloads()
        if not stream_name:
            raise ValueError("stream_name must not be empty")
        if retention_seconds is not None and retention_seconds < 1:
            raise ValueError("retention_seconds must be at least 1")
        command_ordinal = self._workflow_stream_command_counter
        self._workflow_stream_command_counter += 1
        directive: dict[str, Any] = {
            "operation": "error" if error_reason is not None else "close",
            "stream_name": stream_name,
            "command_identity": self._workflow_command_id,
            "command_ordinal": command_ordinal,
        }
        if error_reason is not None:
            directive["error_reason"] = error_reason
        if retention_seconds is not None:
            directive["retention_seconds"] = retention_seconds
        return RecordSideEffect(result=None, workflow_stream=directive)

    @_unyielded.step
    def start_child_workflow(
        self,
        workflow_type: str,
        arguments: list[Any] | None = None,
        *,
        task_queue: str | None = None,
        parent_close_policy: str | ParentClosePolicy | None = None,
        cancellation_policy: str | CancellationPolicy | None = None,
        retry_policy: ChildWorkflowRetryPolicyInput | None = None,
        execution_timeout_seconds: int | None = None,
        run_timeout_seconds: int | None = None,
        result_type: Any = None,
        workflow_id: str | None = None,
        timeout_cleanup_seconds: int | None = None,
    ) -> StartChildWorkflow:
        """Yield a child workflow start.

        Dataclass and ``Enum`` arguments are sent as their neutral values.
        ``result_type`` opts in to decoding the child's result, with the same
        rules and failure behavior as ``schedule_activity(result_type=...)``.

        ``workflow_id`` gives the child that workflow ID instead of one the
        Server assigns, so other code can address it by a business-derived ID
        such as ``"order-42-shipment"``. It is 1 to 128 ASCII letters, digits
        or ``._:-``, and not ``.`` or ``..``, as for a client start; any other
        value raises :class:`ValueError` before anything is sent. The child
        runs in the parent's namespace and keeps the ID across retries and
        continue-as-new.

        The Server must advertise ``child_workflow_explicit_id``, as Native
        does. Otherwise the Worker fails the workflow task with
        ``child_workflow_explicit_id_unavailable`` before submitting anything.
        An ID that already names a workflow in the namespace, open or closed,
        is refused with HTTP 409 ``child_workflow_id_unavailable``: the
        Server rolls back the whole workflow task completion, so nothing is
        recorded; the Worker fails that workflow task and keeps running, and
        the retried task meets the same conflict. Use IDs that are unique to
        the call.

        Replay compares the ID with the ``requested_child_id`` recorded on
        ``ChildWorkflowScheduled``, so adding, removing or changing the ID of
        a child that history already records fails with
        ``child_workflow_id_changed``. Guard such a change with
        :meth:`patched`.

        ``timeout_cleanup_seconds`` gives the child its own cleanup
        allowance before its own timeouts, with the rules of
        :meth:`~durable_workflow.client.Client.start_workflow`: 1 to 86,400
        seconds, with an ``execution_timeout_seconds`` or
        ``run_timeout_seconds`` that is longer. Any other value raises
        :class:`ValueError` here. Native refuses the workflow task
        completion when no live worker on the child's queue advertises
        timeout cleanup, so run such a worker there first. The allowance
        isn't recorded on ``ChildWorkflowScheduled``, so adding or changing
        it doesn't affect replay.
        """
        return StartChildWorkflow(
            workflow_type=workflow_type,
            arguments=list(arguments) if arguments is not None else [],
            task_queue=task_queue,
            parent_close_policy=parent_close_policy,
            cancellation_policy=cancellation_policy,
            retry_policy=retry_policy,
            execution_timeout_seconds=execution_timeout_seconds,
            run_timeout_seconds=run_timeout_seconds,
            result_type=result_type,
            workflow_id=workflow_id,
            timeout_cleanup_seconds=timeout_cleanup_seconds,
        )

    @_unyielded.step
    def call_nexus_service(
        self,
        endpoint_name: str,
        service_name: str,
        operation_name: str,
        arguments: Sequence[Any] | None = None,
        *,
        idempotency_key: str | None = None,
        payload_codec: str | None = None,
        mode: str | None = "sync",
        wait_for: str | None = "completed",
        wait_timeout_seconds: int | None = None,
        caller_namespace: str | None = None,
        target_namespace: str | None = None,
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
    ) -> NexusServiceCall:
        """Yield a durable Nexus service operation and resume with its result.

        If the service reports a typed failure, replay raises
        :class:`~durable_workflow.errors.NexusOperationFailed` at the yield
        point so workflow code can compensate or let the workflow fail.

        ``target_namespace`` addresses a service in another namespace and
        participates in the durable call identity and replay checks.
        """
        self._require_unprotected_payloads()
        if target_namespace is not None and not target_namespace.strip():
            raise ValueError("target_namespace must be nonempty")
        args = list(arguments) if arguments is not None else []
        if idempotency_key is None:
            idempotency_key = stable_nexus_idempotency_key(
                workflow_id=self._workflow_id,
                run_id=self._run_id,
                ordinal=self._nexus_call_counter,
                endpoint_name=endpoint_name,
                service_name=service_name,
                operation_name=operation_name,
                arguments=args,
                target_namespace=target_namespace,
            )
        self._nexus_call_counter += 1
        return NexusServiceCall(
            endpoint_name=endpoint_name,
            service_name=service_name,
            operation_name=operation_name,
            arguments=args,
            idempotency_key=idempotency_key,
            payload_codec=payload_codec,
            mode=mode,
            wait_for=wait_for,
            wait_timeout_seconds=wait_timeout_seconds,
            caller_namespace=caller_namespace,
            target_namespace=target_namespace,
            service_sdk_language=service_sdk_language,
            artifact_tuple=dict(artifact_tuple) if artifact_tuple is not None else None,
            published_artifact_worker_execution=published_artifact_worker_execution,
            target_workflow_instance_id=target_workflow_instance_id,
            target_workflow_run_id=target_workflow_run_id,
            connection=connection,
            queue=queue,
            business_key=business_key,
            labels=dict(labels) if labels is not None else None,
            memo=dict(memo) if memo is not None else None,
            search_attributes=dict(search_attributes) if search_attributes is not None else None,
            duplicate_start_policy=duplicate_start_policy,
        )

    @_unyielded.step
    def start_nexus_operation(
        self,
        endpoint_name: str,
        service_name: str,
        operation_name: str,
        arguments: Sequence[Any] | None = None,
        **kwargs: Any,
    ) -> NexusServiceCall:
        """Yield an async Nexus service operation and resume when it is accepted."""
        kwargs.setdefault("mode", "async")
        kwargs.setdefault("wait_for", "accepted")
        return self.call_nexus_service(
            endpoint_name,
            service_name,
            operation_name,
            arguments,
            **kwargs,
        )

    @_unyielded.step
    def signal_external_workflow(
        self,
        workflow_id: str,
        signal_name: str,
        args: Sequence[Any] | None = None,
        *,
        run_id: str | None = None,
    ) -> SignalExternalWorkflow:
        """Yield a durable signal to another workflow and resume with its outcome.

        ``workflow_id`` names the target workflow instance in this workflow's
        namespace. Without ``run_id`` the signal goes to the instance's
        current run; with it, only to that run. ``args`` are the signal
        handler's arguments, encoded like child workflow arguments.

        The yield resumes with an :class:`ExternalSignalResult`. A target that
        does not exist, has closed or refuses the signal is a recorded outcome
        (``target_not_found``, ``target_closed`` or ``rejected``), not an
        exception, so workflow code decides what to do. The signal is
        recorded once in this run's history; replay returns the recorded
        outcome and never sends it again.

        The connected Server must advertise ``signal_external_workflow``.
        Otherwise the Worker fails the workflow task with
        ``signal_external_workflow_unavailable`` before submitting the command.
        The command must be yielded on its own, not in a parallel group or
        selection.
        """
        self._require_unprotected_payloads()
        return SignalExternalWorkflow(
            workflow_id=workflow_id,
            signal_name=signal_name,
            arguments=list(args) if args is not None else [],
            run_id=run_id,
        )

    @_unyielded.step
    def get_version(
        self, change_id: str, min_supported: int, max_supported: int
    ) -> RecordVersionMarker:
        return RecordVersionMarker(
            change_id=change_id,
            version=max_supported,
            min_supported=min_supported,
            max_supported=max_supported,
        )

    @_unyielded.step
    def patched(self, change_id: str) -> RecordVersionMarker:
        """Record or read a patch marker and resolve to ``True`` for patched runs.

        New runs record version ``1`` for ``change_id`` and replay as ``True``.
        Older runs that reached this code without a marker resolve the legacy
        default version ``-1`` and replay as ``False``.
        """
        return RecordVersionMarker(
            change_id=change_id,
            version=1,
            min_supported=-1,
            max_supported=1,
            result_kind="patched",
        )

    @_unyielded.step
    def deprecate_patch(self, change_id: str) -> RecordVersionMarker:
        """Keep a patch marker alive after the old branch has been removed."""
        return RecordVersionMarker(
            change_id=change_id,
            version=1,
            min_supported=-1,
            max_supported=1,
            result_kind="deprecate_patch",
        )

    @_unyielded.step
    def upsert_search_attributes(self, attributes: dict[str, Any]) -> UpsertSearchAttributes:
        return UpsertSearchAttributes(attributes=_as_it_is_now(dict(attributes)))

    @_unyielded.step
    def upsert_memo(self, entries: Mapping[str, Any]) -> UpsertMemo:
        """Return a replayable memo merge command with structural validation."""
        return UpsertMemo(entries=dict(entries))

    @_unyielded.step
    def continue_as_new(
        self,
        *args: Any,
        workflow_type: str | None = None,
        task_queue: str | None = None,
        target_build: ContinueAsNewTargetBuild | None = None,
    ) -> ContinueAsNew:
        """Start the successor on the inherited build or opt into the promotion."""
        if target_build is not None and not _valid_continue_as_new_target(target_build):
            raise ValueError("invalid_target_build: use the exact inherited or promoted target")
        if target_build is not None and not self._allow_continue_as_new_target_build:
            raise ContinueAsNewTargetUnsupported()
        return ContinueAsNew(
            workflow_type=workflow_type, arguments=list(args), task_queue=task_queue, target_build=target_build,
        )

    @property
    def start_time(self) -> datetime:
        """The time this run started, in UTC. It never changes.

        For the workflow's current time, use :meth:`replay_now`.
        """
        if self._current_time is None:
            raise NonDeterministicReplayError(
                0, "persisted workflow-start clock", [],
                detail=self._replay_clock_error or "Workflow replay clock unavailable: missing persisted start time",
            )
        return self._current_time

    def now(self) -> datetime:
        """Return :attr:`start_time`, not the current time.

        The name misleads, so a worker and the test environment give a
        :class:`FutureWarning` for a workflow that calls it. Use
        :attr:`start_time`, or :meth:`replay_now` for the current time.
        """
        return self.start_time

    def replay_now(self) -> datetime:
        """Return the proved UTC instant of the supported consumed boundary.

        This additive clock supports scalar persisted activities, timers and
        children, explicit redrive start, validated selection decisions, and
        remote groups of activities, timers and children, including mixed
        groups. A selection uses its recorded decision instant. A satisfied
        ``wait_condition`` keeps the value read before the wait, unless the
        wait carries the condition wait resolution clock: then it reads the
        instant the Server fixed for the resuming task (server#1424), and
        invalid recorded evidence is unavailable. A
        condition timeout reads its recorded condition-timeout timer fire.
        Group success
        retains the selected event's full precision;
        matching caught failure uses canonical-v1 integer milliseconds.
        Ordinary entry reads the run's canonical start from the workflow
        task's ``replay_clock`` carrier (``WorkerReplayClock`` v1). Entry is
        unavailable without that carrier, including offline replay that
        omits it. A query or update-validation rebuild whose task has no
        ``replay_clock`` key fails when the workflow reads entry time, even
        if it catches the error. Other groups,
        inline/local operations, unproved times and group-only query time
        remain unavailable. Reads are stable,
        and proved boundaries may move backwards. Adopt
        business-time decisions through normal workflow versioning. ``start_time``
        is the fixed start of the run, and timestamps are not order IDs.
        """
        if self._cancellation_context is not None or self._cancellation_scope_id != "root":
            raise ReplayClockUnavailable()
        return replay_clock.read(self)

    def random(self) -> random.Random:
        return self._rng

    def uuid4(self) -> uuid.UUID:
        rand_bytes = self._rng.getrandbits(128).to_bytes(16, "big")
        return uuid.UUID(bytes=rand_bytes, version=4)

    def uuid7(self) -> uuid.UUID:
        timestamp_ms = int(self.start_time.timestamp() * 1000)
        if timestamp_ms < 0 or timestamp_ms >= (1 << 48):
            raise ValueError("ctx.uuid7() requires ctx.start_time within the UUIDv7 timestamp range")

        rand_a = self._uuid7_counter & 0xFFF
        self._uuid7_counter += 1
        rand_b = self._rng.getrandbits(62)

        value = (
            (timestamp_ms << 80)
            | (0x7 << 76)
            | (rand_a << 64)
            | (0x2 << 62)
            | rand_b
        )
        return uuid.UUID(int=value)


# ── Replay ───────────────────────────────────────────────────────────
_ReplayCommandT = TypeVar("_ReplayCommandT", bound=Command)


def _snapshot_command(command: _ReplayCommandT) -> _ReplayCommandT:
    """Detach payload containers while preserving predicates and group metadata."""
    snapshot = copy(command)
    for name, value in vars(command).items():
        if isinstance(value, dict | list | tuple | set | bytearray):
            object.__setattr__(snapshot, name, deepcopy(value))
    return snapshot


def _snapshot_local_call(call: PreparedLocalActivityCall) -> PreparedLocalActivityCall:
    return replace(call, command=_snapshot_command(call.command), cleanup=deepcopy(call.cleanup))


class _ReplayLifetime:
    """Own one suspended replay until its result or handler is consumed."""

    def __init__(self, logger: _ReplayLogger) -> None:
        self.logger = logger
        self.generator: Any = None
        self.awaitable: Any = None

    @replay_clock.discarded
    def close(self) -> None:
        self.logger._set_replaying(True)
        awaitable, self.awaitable = self.awaitable, None
        if inspect.iscoroutine(awaitable):
            awaitable.close()
        generator, self.generator = self.generator, None
        if generator is None:
            return

        # Keep delegated generators alive while closing from the inside out.
        # A finally block may yield during GeneratorExit; inject exit again
        # instead of advancing or submitting that discarded durable command.
        pending = [generator]
        finished: list[Any] = []
        while pending:
            current = pending[-1]
            child = getattr(current, "gi_yieldfrom", None)
            if child is not None and callable(getattr(child, "close", None)) and not any(
                child is closed for closed in finished
            ):
                pending.append(child)
                continue
            close = getattr(current, "close", None)
            if close is not None:
                # Discard errors are not a logical workflow failure. Actual
                # success/failure/cancellation still runs through the driver.
                with contextlib.suppress(BaseException):
                    close()
            if not inspect.isgenerator(current) or current.gi_frame is None:
                finished.append(pending.pop())

    def __del__(self) -> None:
        with contextlib.suppress(BaseException):
            self.close()


@dataclass
class ReplayOutcome:
    commands: list[Command]
    message_stream_cursors: list[dict[str, Any]] = field(default_factory=list)
    message_stream_waits: list[dict[str, Any]] = field(default_factory=list)
    cancellation_delivery: CancellationDelivery | None = None
    prepared_local_activity: PreparedLocalActivityCall | None = None
    prepared_local_activity_group: PreparedLocalActivityGroup | None = None
    cancellation_scope_opening: CancellationScopeOpening | None = None
    cancellation_scope_delivery: CancellationScopeDeliveryIntent | None = None
    condition_wait_resolution_clock_wait_id: str | None = None
    #: The steps whose recorded arguments a :class:`Replayer` couldn't read, for
    #: example without the key of a protected payload. They count as unchanged.
    arguments_not_compared: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        # This ownership is not a dataclass/wire field.
        self._lifetime: _ReplayLifetime | None = None

    def close(self) -> None:
        lifetime, self._lifetime = self._lifetime, None
        if lifetime is not None:
            lifetime.close()

    def __del__(self) -> None:
        with contextlib.suppress(BaseException):
            self.close()


@dataclass(frozen=True)
class _ServiceCallDelivery:
    payload: Mapping[str, Any]

    def result(
        self, command: NexusServiceCall, *, external_storage: ExternalStorageDriver | None,
        external_storage_cache: ExternalPayloadCache | None,
    ) -> NexusOperationResult:
        surface = self.payload.get("service_call")
        surface = dict(surface) if isinstance(surface, Mapping) else dict(self.payload)
        response = self.payload.get("response_payload")
        if response is None:
            response = surface.get("result_envelope")
        if response is not None:
            surface["result"] = serializer.decode_envelope(
                response, codec=self.payload.get("payload_codec", serializer.AVRO_CODEC),
                external_storage=external_storage, external_storage_cache=external_storage_cache,
            )
        if not surface.get("message"):
            surface["message"] = self.payload.get("message") or surface.get("failure_message")
        if not surface.get("caller_observed_error_type"):
            surface["caller_observed_error_type"] = self.payload.get("exception_type")
        if not surface.get("reason"):
            surface["reason"] = surface.get("outcome_reason")
        request = {
            "idempotency_key": command.idempotency_key,
            "arguments": self.payload.get("request_payload"),
            "caller_workflow_instance_id": self.payload.get("caller_workflow_instance_id"),
            "caller_workflow_run_id": self.payload.get("caller_workflow_run_id"),
        }
        result = NexusOperationResult.from_response(
            {"service_call": surface}, endpoint_name=command.endpoint_name,
            service_name=command.service_name, operation_name=command.operation_name,
            request_payload=request, target_namespace=command.target_namespace,
            service_sdk_language=command.service_sdk_language, artifact_tuple=command.artifact_tuple,
            published_artifact_worker_execution=command.published_artifact_worker_execution,
        )
        if result.is_failure:
            raise result.to_failure()
        return result


class Replayer:
    """Replay captured workflow history without a live server.

    Register one or more workflow classes, then call :meth:`replay` with a
    server-exported history list or a dictionary containing an ``events`` key.
    If the history includes a ``WorkflowStarted`` event, the replayer can infer
    the workflow type and start input from that event.

    Portable history exports use their recorded input and are verified before
    replay. Supply ``signing_key`` for a signed export and ``staged_patch_ids``
    for the staged decisions the selected workflow supports.

    To open protected history, supply the process-local ``payload_protection``
    and the workflow's authoritative ``namespace``. Replay reads recorded
    envelopes with their original keys and does not encrypt payloads.

    Replay also compares the arguments of activities, local activities and
    signals to other workflows with the recorded ones, and raises
    :class:`~durable_workflow.errors.ChangedArgumentsError` when they differ.
    ``accept_changed_arguments`` names the activity types and signal names
    whose arguments you changed on purpose.
    """

    def __init__(
        self,
        *,
        workflows: Iterable[type],
        payload_protection: PayloadProtection | None = None,
        namespace: str | None = None,
        accept_changed_arguments: Iterable[str] = (),
    ) -> None:
        if isinstance(accept_changed_arguments, str):
            raise TypeError("accept_changed_arguments must be a list of activity types and signal names")
        self._accepted_arguments = frozenset(accept_changed_arguments)
        if payload_protection is not None and namespace is None:
            raise ValueError("protected replay requires the workflow namespace")
        self._payload_protection = (
            NamespacePayloadProtection(payload_protection, namespace)
            if payload_protection is not None and namespace is not None else None
        )
        self._workflows: dict[str, type] = {}
        for workflow_cls in workflows:
            _workflow_handler_registries(workflow_cls)
            workflow_type = str(getattr(workflow_cls, "__workflow_name__", workflow_cls.__name__))
            if workflow_type in self._workflows:
                raise DuplicateRegistrationError(
                    "workflow", workflow_type, self._workflows[workflow_type], workflow_cls,
                )
            self._workflows[workflow_type] = workflow_cls
        if not self._workflows:
            raise ValueError("Replayer requires at least one workflow class")

    def replay(
        self,
        history: Iterable[dict[str, Any]] | Mapping[str, Any],
        start_input: list[Any] | None = None,
        *,
        workflow_type: str | None = None,
        workflow_id: str | None = None,
        run_id: str = "",
        payload_codec: str | None = None,
        external_storage: ExternalStorageDriver | None = None,
        external_storage_cache: ExternalPayloadCache | None = None,
        cancel_requested: bool = False,
        record_parallel_failure_order: bool = False,
        parallel_group_policies: tuple[str, ...] = (),
        replay_clock_entry: Mapping[str, Any] | None = None,
        signing_key: str | None = None,
        staged_patch_ids: Iterable[str] = (),
        service_operations_supported: bool = True,
        cancellation_scopes: bool = False,
    ) -> ReplayOutcome:
        """Replay ``history``; pass the task's ``replay_clock`` to reproduce entry reads.

        Pass ``service_operations_supported=False`` for a run recorded against a
        Server without ``start_service_operation``, so a refused Nexus call
        raises at its yield as it did live (sdk-python#517).

        Pass ``cancellation_scopes=True`` to replay a run recorded by a worker
        whose Server advertised ``cancellation_scopes`` version 1. Without it,
        a history with cancellation scopes is refused.
        """
        tracked_turns: WorkflowTurnReplay | None = None
        patch_ids: tuple[str, ...] = ()
        portable_arguments = None
        if isinstance(history, Mapping) and (
            history.get("schema") == PORTABLE_BUNDLE_SCHEMA or "replay_body" in history
        ):
            body = _verified_portable_replay_body(history, signing_key)
            metadata, payloads = body["workflow"], body["payloads"]
            if start_input is not None or any(
                supplied is not None and supplied != recorded
                for supplied, recorded in (
                    (workflow_type, metadata["workflow_type"]), (workflow_id, metadata["instance_id"]),
                    (run_id or None, metadata["run_id"]), (payload_codec, payloads.get("codec")),
                )
            ):
                raise ValueError("Portable history replay uses the recorded identity, input and payload codec")
            workflow_type, workflow_id, run_id = metadata["workflow_type"], metadata["instance_id"], metadata["run_id"]
            if payloads.get("codec") != serializer.AVRO_CODEC:
                raise ValueError("Portable history replay requires Avro workflow arguments")
            payload_codec = serializer.AVRO_CODEC
            patch_ids = validated_patch_ids(staged_patch_ids)
            events, tracked_turns = _portable_replay_events(body, patch_ids)
            portable_arguments = payloads["arguments"]["data"]
        else:
            events = _history_events_from_export(history)
        selected_workflow_type = workflow_type or _workflow_type_from_history(events)
        workflow_cls = self._workflow_cls(selected_workflow_type)
        if start_input is not None:
            replay_input = list(start_input)
        else:
            protection = self._payload_protection.bind("workflow_input") if self._payload_protection else None
            if portable_arguments is not None:
                decoded = serializer.decode_envelope(
                    portable_arguments, codec=payload_codec, external_storage=external_storage,
                    external_storage_cache=external_storage_cache, protection=protection,
                )
                if not isinstance(decoded, list):
                    raise ValueError("Portable history export workflow arguments must be a list")
                replay_input = decoded
            else:
                replay_input = _start_input_from_history(
                    events, payload_codec=payload_codec, external_storage=external_storage,
                    external_storage_cache=external_storage_cache, protection=protection,
                )
                if not replay_input and protection is None and isinstance(history, Mapping):
                    # A continue-as-new successor's WorkflowStarted carries no
                    # input; its export keeps the arguments in payloads.
                    exported = _export_arguments(
                        history, payload_codec=payload_codec, external_storage=external_storage,
                        external_storage_cache=external_storage_cache,
                    )
                    if exported is not None:
                        replay_input = exported
        argument_check = _argument_comparison.ArgumentCheck(
            _argument_comparison.fail_test, signals=True, accepted=self._accepted_arguments,
            external_storage=external_storage, external_storage_cache=external_storage_cache,
            payload_protection=self._payload_protection,
        )
        outcome = replay(
            workflow_cls,
            events,
            replay_input,
            argument_check=argument_check,
            workflow_id=workflow_id,
            run_id=run_id,
            payload_codec=payload_codec,
            external_storage=external_storage,
            external_storage_cache=external_storage_cache,
            payload_protection=self._payload_protection,
            cancel_requested=cancel_requested,
            record_parallel_failure_order=record_parallel_failure_order,
            parallel_group_policies=parallel_group_policies,
            replay_clock_entry=replay_clock_entry,
            tracked_turns=tracked_turns,
            staged_patch_ids=frozenset(patch_ids),
            service_operations_supported=service_operations_supported,
            allow_cancellation_scope_authoring=cancellation_scopes,
            allow_cancellation_scope_delivery=cancellation_scopes,
            cancellation_scope_capability=_offline_scope_capability(events) if cancellation_scopes else None,
        )
        if tracked_turns is not None:
            try:
                tracked_turns.require_committed_inputs()
            except NonDeterministicReplayError:
                outcome.close()
                raise
        outcome.arguments_not_compared = tuple(argument_check.not_compared.values())
        return outcome

    def _workflow_cls(self, workflow_type: str | None) -> type:
        if workflow_type is not None:
            workflow_cls = self._workflows.get(workflow_type)
            if workflow_cls is None:
                registered = ", ".join(sorted(self._workflows))
                raise ValueError(f"workflow type {workflow_type!r} is not registered; registered: {registered}")
            return workflow_cls
        if len(self._workflows) == 1:
            return next(iter(self._workflows.values()))
        registered = ", ".join(sorted(self._workflows))
        raise ValueError(f"workflow_type is required when multiple workflows are registered: {registered}")


@dataclass
class _ReplayState:
    outcome: ReplayOutcome
    instance: Any
    context: WorkflowContext
    #: The sequences of the conditions that hold in a selection that is still
    #: open. Only ``read_open_conditions`` asks for them.
    held_conditions: tuple[int, ...] = ()


def _authored_source(generator: Any) -> WorkflowSourceLocation | None:
    location: WorkflowSourceLocation | None = None
    while inspect.isgenerator(generator) and inspect.getgeneratorstate(generator) == inspect.GEN_SUSPENDED:
        frame = generator.gi_frame
        if frame is None:
            break
        module = frame.f_globals.get("__name__", "")
        if isinstance(module, str) and not (module == "durable_workflow" or module.startswith("durable_workflow.")):
            filename = PureWindowsPath(frame.f_code.co_filename).name
            function = getattr(frame.f_code, "co_qualname", generator.__qualname__)
            if filename.endswith((".py", ".pyw")) and filename.isprintable() and function.isprintable():
                location = {"function": function, "file": filename, "line": frame.f_lineno}
        generator = generator.gi_yieldfrom
    return location


def _consume_replay_result(state: _ReplayState, result: Any, *, business_clock: bool = False) -> Any:
    """Detach a handler value before discarded replay cleanup can mutate it."""
    if inspect.isawaitable(result):
        if state.outcome._lifetime is not None:
            state.outcome._lifetime.awaitable = result

        async def consume() -> Any:
            try:
                owner = state.context if business_clock else None
                time = state.context._business_clock.snapshot() if business_clock else None
                with replay_clock.execution_scope(owner, time):
                    return deepcopy(await result)
            finally:
                state.outcome.close()

        return consume()
    try:
        return deepcopy(result)
    finally:
        state.outcome.close()


@dataclass
class _PendingReceiver:
    history_index: int
    result_index: int
    selection_marker_index: int
    kind: str
    name: str
    args: list[Any]
    condition_wait_id: str | None = None
    after_cancellation_delivery: bool = False
    receipt_sequence: int | None = None
    update: _RecordedUpdate | None = None
    signal: _ReceivedSignal | None = None


#: Replay faults that are never workflow failures: the workflow task faults and
#: the run stays open for a compatible worker.
_WORKFLOW_TASK_FAULTS = (PayloadTypeMismatch, UpdateHandlerUnavailable, SignalHandlerUnavailable, SignalHandlerFailed)


@dataclass(frozen=True)
class _ReceivedSignal:
    """A ``SignalReceived`` row whose handler replay applies."""

    #: History sequence of the ``SignalReceived`` row.
    history_sequence: int | None
    #: Workflow sequence recorded on the receipt, when it has one.
    workflow_sequence: int | None
    #: Whether history records the signal as applied (see
    #: :class:`_SignalApplicationEvidence`), so a completed workflow task
    #: already committed its handler's effect.
    applied: bool
    #: Whether that record also shows the signal was handled: a
    #: ``SignalApplied`` (the run's contract declared it) or a
    #: ``ConditionWaitSatisfied`` naming it. An instance cursor advance alone
    #: is written for a signal no handler takes, too.
    handled: bool = False


@dataclass(frozen=True)
class _SignalApplicationEvidence:
    """History rows that record a received signal as applied by a completed workflow task.

    The Server writes each of these only in the completion of the task that
    applied the signal, and never for a faulted task:

    * ``SignalApplied`` names the signal (``signal_id``, ``workflow_command_id``).
      Native writes it when the run's captured contract declares the signal or
      a named signal wait takes it.
    * ``ConditionWaitSatisfied`` names the signal that satisfied the wait
      (``workflow_signal_id``), including on a run without a captured contract.
    * ``MessageCursorAdvanced`` on the instance stream moves the cursor to the
      signal's message position, whichever of the above was written. It is
      also written for a signal that no handler takes, so it proves the
      application but not that a handler existed.
    """

    signal_ids: frozenset[str]
    command_ids: frozenset[str]
    cursor_positions: frozenset[tuple[str, int]]

    @classmethod
    def read(cls, events: list[dict[str, Any]]) -> _SignalApplicationEvidence:
        signal_ids: set[str] = set()
        command_ids: set[str] = set()
        cursor_positions: set[tuple[str, int]] = set()
        for event in events:
            kind = _history_event_type(event)
            payload = event.get("payload")
            if not isinstance(payload, Mapping):
                continue
            if kind == "SignalApplied":
                signal_ids.update(_nonempty_strings(payload.get("signal_id")))
                command_ids.update(_nonempty_strings(
                    payload.get("workflow_command_id") or event.get("workflow_command_id"),
                ))
            elif kind == "ConditionWaitSatisfied":
                signal_ids.update(_nonempty_strings(payload.get("workflow_signal_id"), payload.get("signal_id")))
            elif kind == "MessageCursorAdvanced":
                stream = payload.get("stream_key")
                position = payload.get("new_position")
                if isinstance(stream, str) and stream.startswith("instance:") and type(position) is int:
                    cursor_positions.add((stream, position))
        return cls(frozenset(signal_ids), frozenset(command_ids), frozenset(cursor_positions))

    def handled(self, event: Mapping[str, Any], payload: Mapping[str, Any]) -> bool:
        """Whether a ``SignalApplied`` or ``ConditionWaitSatisfied`` names this ``SignalReceived`` row's signal."""
        if any(signal_id in self.signal_ids for signal_id in _nonempty_strings(payload.get("signal_id"))):
            return True
        command_id = payload.get("workflow_command_id") or event.get("workflow_command_id")
        return any(command in self.command_ids for command in _nonempty_strings(command_id))

    def records(self, event: Mapping[str, Any], payload: Mapping[str, Any]) -> bool:
        """Whether this ``SignalReceived`` row's signal is recorded as applied."""
        if self.handled(event, payload):
            return True
        command = payload.get("command")
        position = command.get("message_sequence") if isinstance(command, Mapping) else None
        instance = payload.get("workflow_instance_id")
        return (
            type(position) is int and isinstance(instance, str) and bool(instance)
            and (f"instance:{instance}", position) in self.cursor_positions
        )


def _nonempty_strings(*values: Any) -> list[str]:
    return [value for value in values if isinstance(value, str) and value]


@dataclass(frozen=True)
class _RecordedUpdate:
    """A committed successful update, which replay must reproduce."""

    workflow_sequence: int
    #: History sequence of the update's ``UpdateAccepted`` (``UpdateApplied`` when absent).
    receipt_history_sequence: int | None
    completion: Mapping[str, Any] | None = None
    completion_history_sequence: int | None = None


def _history_row_sequence(event: Mapping[str, Any]) -> int | None:
    """A history row's valid signed 64-bit sequence, or ``None``."""
    candidate = event.get("sequence")
    return candidate if type(candidate) is int and 0 < candidate <= 2**63 - 1 else None


def _committed_update_rows(
    events: list[dict[str, Any]],
) -> tuple[dict[str, int], dict[str, tuple[Mapping[str, Any], int | None]]]:
    """Index each update's ``UpdateAccepted`` sequence and ``UpdateCompleted`` row by update ID."""
    receipts: dict[str, int] = {}
    completions: dict[str, tuple[Mapping[str, Any], int | None]] = {}
    for event in events:
        kind = _history_event_type(event)
        if kind not in ("UpdateAccepted", "update_accepted", "UpdateCompleted", "update_completed"):
            continue
        payload = event.get("payload")
        update_id = payload.get("update_id") if isinstance(payload, Mapping) else None
        if not isinstance(update_id, str) or not update_id:
            continue
        assert isinstance(payload, Mapping)
        if kind in ("UpdateAccepted", "update_accepted"):
            sequence = _history_row_sequence(event)
            if sequence is not None:
                receipts.setdefault(update_id, sequence)
        else:
            completions.setdefault(update_id, (payload, _history_row_sequence(event)))
    return receipts, completions


@dataclass(frozen=True)
class _RecordedStep:
    workflow_sequence: int
    shape: str
    event_types: list[str]
    details: dict[str, Any]
    history_index: int | None = None


@dataclass(frozen=True)
class _ParallelGroupMember:
    group_key: tuple[tuple[str, str, int, int], ...]
    base_sequence: int
    size: int
    index: int
    workflow_sequence: int


def _validated_replay_payload_codec(
    payload: Mapping[str, Any],
    fallback_codec: str | None,
) -> str | None:
    explicit = "payload_codec" in payload
    codec = cast(
        str | None,
        payload["payload_codec"] if explicit else fallback_codec,
    )
    if (explicit or codec is not None) and codec != serializer.AVRO_CODEC:
        serializer.decode("", codec=codec)
    return codec


def _history_event_time(event: Mapping[str, Any]) -> datetime | None:
    """The recorded time of a history event, or None if it has none."""
    return _signal_view.event_time(event)


def _typed_activity_result(command: Any, value: Any) -> Any:
    """Decode an activity or child result to the call's opt-in result_type."""
    if not isinstance(command, ScheduleActivity | StartChildWorkflow) or command.result_type is None or isinstance(
        value, BaseException,
    ):
        return value
    path = "activity result" if isinstance(command, ScheduleActivity) else "child workflow result"
    return decode_payload_value(value, command.result_type, path, result_binding=True)


def _decode_history_result(
    payload: dict[str, Any],
    fallback_codec: str | None,
    *,
    external_storage: ExternalStorageDriver | None = None,
    external_storage_cache: ExternalPayloadCache | None = None,
    protection: BoundPayloadProtection | None = None,
) -> Any:
    codec = _validated_replay_payload_codec(payload, fallback_codec)
    value = payload["result"] if "result" in payload else payload.get("output")

    return serializer.decode_envelope(
        value,
        codec=codec,
        external_storage=external_storage,
        external_storage_cache=external_storage_cache,
        protection=protection,
    )


def _version_marker_result(cmd: RecordVersionMarker, version: Any) -> Any:
    if cmd.result_kind == "patched":
        return int(version) == 1
    if cmd.result_kind == "deprecate_patch":
        return None
    return version


def _decode_signal_args(
    payload: dict[str, Any],
    fallback_codec: str | None,
    *,
    external_storage: ExternalStorageDriver | None = None,
    external_storage_cache: ExternalPayloadCache | None = None,
    protection: BoundPayloadProtection | None = None,
) -> list[Any]:
    codec = _validated_replay_payload_codec(payload, fallback_codec)
    raw = payload.get("value")
    if raw is None:
        raw = payload.get("input")
    if raw is None:
        raw = payload.get("arguments")
    if raw is None:
        if protection is not None:
            raise PayloadProtectionError("payload_protection_required")
        return []
    decoded = serializer.decode_envelope(
        raw,
        codec=codec,
        external_storage=external_storage,
        external_storage_cache=external_storage_cache,
        protection=protection,
    )
    if isinstance(decoded, list):
        return decoded
    return [decoded]


def _decode_update_args(
    payload: dict[str, Any],
    fallback_codec: str | None,
    *,
    external_storage: ExternalStorageDriver | None = None,
    external_storage_cache: ExternalPayloadCache | None = None,
    protection: BoundPayloadProtection | None = None,
) -> list[Any]:
    codec = _validated_replay_payload_codec(payload, fallback_codec)
    raw = payload.get("arguments")
    if raw is None:
        if protection is not None:
            raise PayloadProtectionError("payload_protection_required")
        return []
    decoded = serializer.decode_envelope(
        raw,
        codec=codec,
        external_storage=external_storage,
        external_storage_cache=external_storage_cache,
        protection=protection,
    )
    if isinstance(decoded, list):
        return decoded
    return [decoded]


def _event_id(event: Mapping[str, Any]) -> str | None:
    for key in ("event_id", "id", "sequence"):
        value = event.get(key)
        if value is not None:
            return str(value)
    return None


def _history_payload_head(payload: Mapping[str, Any], receiver_kind: str) -> str | None:
    raw = payload.get("arguments")
    if receiver_kind == "signal":
        raw = payload.get("value")
        if raw is None:
            raw = payload.get("input")
        if raw is None:
            raw = payload.get("arguments")
    if isinstance(raw, Mapping):
        blob = raw.get("blob")
        if blob is not None:
            raw = blob
    if raw is None:
        return None
    return str(raw)[:128]


def _workflow_id_from_history(events: Iterable[dict[str, Any]]) -> str | None:
    for event in events:
        payload = event.get("payload") or {}
        workflow_id = payload.get("workflow_id") or event.get("workflow_id")
        if workflow_id is not None:
            return str(workflow_id)
    return None


def _history_events_from_export(history: Iterable[dict[str, Any]] | Mapping[str, Any]) -> list[dict[str, Any]]:
    raw_events: Any = history
    if isinstance(history, Mapping):
        if history.get("schema") == BUNDLE_SCHEMA and "schema_version" in history:
            version = history["schema_version"]
            if type(version) is not int or version not in SUPPORTED_BUNDLE_SCHEMA_VERSIONS:
                raise ValueError("Unsupported history export version")
            if version == TRACKED_BUNDLE_SCHEMA_VERSION:
                raise ValueError("Tracked history exports require a turn-aware replayer")
        if "events" in history:
            raw_events = history["events"]
        elif "history_events" in history:
            raw_events = history["history_events"]
        elif "history" in history:
            raw_events = history["history"]
        else:
            raise ValueError("history export must contain an events, history_events, or history list")

    events: list[dict[str, Any]] = []
    for event in raw_events:
        if not isinstance(event, Mapping):
            raise ValueError("history events must be dictionaries")
        events.append(dict(event))
    return events


def _portable_replay_events(
    body: dict[str, Any], patch_ids: tuple[str, ...],
) -> tuple[list[dict[str, Any]], WorkflowTurnReplay | None]:
    raw = body.get("history_events")
    head = body["workflow"].get("last_history_sequence")
    if not isinstance(raw, list) or not raw or type(head) is not int or len(raw) != head:
        raise ValueError("Portable history replay requires a complete ordered event stream")
    events = []
    for sequence, event in enumerate(raw, start=1):
        if not isinstance(event, dict) or type(event.get("sequence")) is not int or event["sequence"] != sequence:
            raise ValueError("Portable history replay requires a complete ordered event stream")
        kind = _history_event_type(event)
        if (
            not kind or any(key in event and event[key] != kind for key in ("type", "event_type"))
            or not isinstance(event.get("payload"), dict)
        ):
            raise ValueError("Portable history export has an invalid event")
        events.append({**event, "event_type": kind})

    if "workflow_task_open_turn" in body:
        raise ValueError("Portable history replay requires a committed turn projection")
    if "workflow_task_turns" not in body and "workflow_task_turn_inputs" not in body:
        return events, None
    snapshot = read_observation_history(
        {**body, "last_history_sequence": head}, task_id="portable-history-replay", attempt=1, events=events,
    )
    if snapshot.current_turn.history_end_sequence is None:
        raise ValueError("Portable history replay requires a committed turn projection")
    return events, WorkflowTurnReplay(snapshot, None, patch_ids)


def _export_arguments(
    history: Mapping[str, Any],
    *,
    payload_codec: str | None,
    external_storage: ExternalStorageDriver | None = None,
    external_storage_cache: ExternalPayloadCache | None = None,
) -> list[Any] | None:
    """The run's arguments from a history export's ``payloads`` section, or ``None``.

    Native records a continue-as-new successor's arguments there and not on
    its ``WorkflowStarted`` event, so replaying such an export needs them.
    """
    payloads = history.get("payloads")
    if not isinstance(payloads, Mapping):
        return None
    arguments = payloads.get("arguments")
    if not isinstance(arguments, Mapping) or arguments.get("available") is not True:
        return None
    data = arguments.get("data")
    codec = payloads.get("codec")
    if not isinstance(codec, str):
        return None
    replay_codec = _validated_replay_payload_codec({"payload_codec": codec}, payload_codec)
    if isinstance(data, Mapping) and "codec" in data:
        decoded = serializer.decode_envelope(
            data, external_storage=external_storage, external_storage_cache=external_storage_cache,
        )
    elif isinstance(data, str):
        decoded = serializer.decode(data, codec=replay_codec)
    else:
        return None
    if decoded is None:
        return []
    return decoded if isinstance(decoded, list) else [decoded]


def _workflow_type_from_history(events: Iterable[dict[str, Any]]) -> str | None:
    for event in events:
        payload = event.get("payload") or {}
        if not isinstance(payload, Mapping):
            payload = {}
        workflow_type = payload.get("workflow_type") or event.get("workflow_type")
        if workflow_type is not None:
            return str(workflow_type)
    return None


def _start_input_from_history(
    events: Iterable[dict[str, Any]],
    *,
    payload_codec: str | None,
    external_storage: ExternalStorageDriver | None = None,
    external_storage_cache: ExternalPayloadCache | None = None,
    protection: BoundPayloadProtection | None = None,
) -> list[Any]:
    for event in events:
        # The /history event list keys the type as event_type; a schema-2 export keys it as type.
        if _history_event_type(event) != "WorkflowStarted":
            continue
        payload = event.get("payload") or {}
        if not isinstance(payload, Mapping):
            break
        codec = _validated_replay_payload_codec(payload, payload_codec)
        # Native records the start arguments on the accepted start command.
        command = payload.get("command")
        start_command_input = (
            command.get("payload")
            if isinstance(command, Mapping) and command.get("type") == "start"
            and isinstance(command.get("payload"), Mapping) and "codec" in command["payload"]
            else None
        )
        for key in ("input_envelope", "input", "arguments", "command"):
            raw = start_command_input if key == "command" else payload.get(key)
            if raw is None:
                continue
            if protection is not None:
                decoded = serializer.decode_envelope(
                    raw, codec=codec, external_storage=external_storage,
                    external_storage_cache=external_storage_cache, protection=protection,
                )
            elif isinstance(raw, Mapping) and "codec" in raw:
                decoded = serializer.decode_envelope(
                    raw,
                    external_storage=external_storage,
                    external_storage_cache=external_storage_cache,
                )
            elif isinstance(raw, str):
                decoded = serializer.decode(raw, codec=codec)
            else:
                decoded = raw
            if decoded is None:
                return []
            if isinstance(decoded, list):
                return decoded
            return [decoded]
        break
    if protection is not None:
        raise PayloadProtectionError("payload_protection_required")
    return []


def _decode_receiver_args(
    event: Mapping[str, Any],
    *,
    receiver_kind: str,
    receiver_name: str,
    workflow_id: str | None,
    run_id: str,
    payload_codec: str | None,
    external_storage: ExternalStorageDriver | None = None,
    external_storage_cache: ExternalPayloadCache | None = None,
    payload_protection: NamespacePayloadProtection | None = None,
) -> list[Any]:
    payload = event.get("payload") or {}
    if not isinstance(payload, Mapping):
        payload = {}
    codec = cast(
        str | None,
        payload.get("payload_codec", payload_codec),
    )
    try:
        if receiver_kind == "signal":
            return _decode_signal_args(
                dict(payload),
                payload_codec,
                external_storage=external_storage,
                external_storage_cache=external_storage_cache,
                protection=payload_protection.bind("signal_input") if payload_protection else None,
            )
        return _decode_update_args(
            dict(payload),
            payload_codec,
            external_storage=external_storage,
            external_storage_cache=external_storage_cache,
            protection=payload_protection.bind("update_input") if payload_protection else None,
        )
    except Exception as exc:
        payload_head = None if payload_protection else _history_payload_head(payload, receiver_kind)
        context = {
            "workflow_id": workflow_id,
            "run_id": run_id or None,
            "event_id": _event_id(event),
            f"{receiver_kind}_name": receiver_name,
            "codec": str(codec) if codec is not None else None,
            "payload_head": payload_head,
            "exception_type": type(exc).__name__,
        }
        clean_context = {key: value for key, value in context.items() if value is not None}
        _REPLAY_LOGGER.exception(
            "workflow %s payload decode failed during replay",
            receiver_kind,
            extra={"durable_workflow_payload_decode": clean_context},
        )
        raise WorkflowPayloadDecodeError(
            f"{receiver_kind} {receiver_name!r} payload decode failed: {exc}",
            workflow_id=workflow_id,
            run_id=run_id or None,
            event_id=_event_id(event),
            receiver_kind=receiver_kind,
            receiver_name=receiver_name,
            codec=str(codec) if codec is not None else None,
            payload_head=payload_head,
            exception_type=type(exc).__name__,
        ) from exc


def _recorded_history_budget(value: object, recorded_steps: Sequence[Any], cursor: int) -> HistoryBudget:
    """The budget a recorded side effect holds, or a replay fault naming its position."""
    budget = HistoryBudget._from_record(value)
    if budget is not None:
        return budget
    step = recorded_steps[cursor] if cursor < len(recorded_steps) else None
    raise NonDeterministicReplayError(
        step.workflow_sequence if step is not None else 0, "history budget reading",
        list(step.event_types) if step is not None else ["SideEffectRecorded"],
        detail="history_budget_record_mismatch: the recorded side effect is not a history budget reading.",
        reason="history_budget_record_mismatch",
    )


def replay(
    workflow_cls: type,
    history_events: Iterable[dict[str, Any]],
    start_input: list[Any],
    *,
    workflow_id: str | None = None,
    run_id: str = "",
    workflow_command_id: str | None = None,
    payload_codec: str | None = None,
    external_storage: ExternalStorageDriver | None = None,
    external_storage_cache: ExternalPayloadCache | None = None,
    payload_protection: NamespacePayloadProtection | None = None,
    cancel_requested: bool = False,
    cancellation_request: Mapping[str, Any] | None = None,
    local_activity_executor: Callable[[RecordLocalActivity], Any] | None = None,
    prepare_local_activities: bool = False,
    prepare_local_activity_groups: bool = False,
    local_activity_cancellation_policies: tuple[str, ...] = (),
    parallel_group_policies: tuple[str, ...] = (),
    allow_cancellation_scope_authoring: bool = False,
    allow_cancellation_scope_delivery: bool = False,
    cancellation_scope_capability: CancellationScopeCapability | None = None,
    record_parallel_failure_order: bool = False,
    allow_continue_as_new_target_build: bool = False,
    allow_ordered_condition_inputs: bool = False,
    allow_condition_deadlines: bool = False,
    author_ordered_condition_inputs: bool = False,
    pending_condition_input: tuple[int | None] | None = None,
    replay_clock_entry: Mapping[str, Any] | None = None,
    condition_resolution_task: Mapping[str, Any] | None = None,
    tracked_turns: WorkflowTurnReplay | None = None,
    staged_patch_ids: frozenset[str] = frozenset(),
    service_operations_supported: bool = True,
    history_budget_task: Mapping[str, Any] | None = None,
    argument_check: _argument_comparison.ArgumentCheck | None = None,
) -> ReplayOutcome:
    """Replay ``history_events`` and return the next commands.

    ``record_parallel_failure_order`` lets a run that reaches its first
    all-group now record ``PARALLEL_FAILURE_ORDER_MARKER`` and raise its first
    recorded member failure (sdk-python#307). Direct calls to this helper
    default to recording off. Workers pass their configured setting. Replay
    always follows a marker already present in history.

    ``replay_clock_entry`` is the workflow task's ``replay_clock`` object
    (``WorkerReplayClock`` v1, server#1156). When it validates for ``run_id``,
    ``WorkflowContext.replay_now()`` reads its ``started_at`` at ordinary
    entry; otherwise entry stays unavailable. Workers pass the task's object.

    ``condition_resolution_task`` is the workflow task itself when the worker
    registered ``condition_wait_resolution_clock`` (server#1424). Its lease
    lets new root condition waits author ``task_start_v1``, and its offered
    candidate becomes ``replay_now()`` after the bound wait is satisfied. The
    outcome then names that wait in ``condition_wait_resolution_clock_wait_id``
    for the completion. Offline replay reads the recorded clock instead.

    ``tracked_turns`` binds the replay to the validated claim that supplied the
    history, its durable input applications, and its frozen patch decisions.

    ``service_operations_supported`` is false when the connected Server does
    not list ``start_service_operation`` in ``supported_workflow_task_commands``.
    A Nexus call with no recorded history then raises
    :class:`~durable_workflow.errors.ServiceOperationsUnavailable` at its yield
    instead of authoring a command the Server would refuse (sdk-python#517).
    Offline replay keeps the default.

    ``history_budget_task`` is the workflow task whose history budget figures
    a new :meth:`WorkflowContext.history_budget` reading records. Without it,
    a new reading counts ``history_events``. Recorded readings always replay
    from history.
    """
    return _replay_state(
        workflow_cls,
        history_events,
        start_input,
        workflow_id=workflow_id,
        run_id=run_id,
        workflow_command_id=workflow_command_id,
        payload_codec=payload_codec,
        external_storage=external_storage,
        external_storage_cache=external_storage_cache,
        payload_protection=payload_protection,
        cancel_requested=cancel_requested,
        cancellation_request=cancellation_request,
        local_activity_executor=local_activity_executor,
        prepare_local_activities=prepare_local_activities,
        prepare_local_activity_groups=prepare_local_activity_groups,
        local_activity_cancellation_policies=local_activity_cancellation_policies,
        parallel_group_policies=parallel_group_policies,
        allow_cancellation_scope_authoring=allow_cancellation_scope_authoring,
        allow_cancellation_scope_delivery=allow_cancellation_scope_delivery,
        cancellation_scope_capability=cancellation_scope_capability,
        record_parallel_failure_order=record_parallel_failure_order,
        allow_continue_as_new_target_build=allow_continue_as_new_target_build,
        allow_ordered_condition_inputs=allow_ordered_condition_inputs,
        allow_condition_deadlines=allow_condition_deadlines,
        author_ordered_condition_inputs=author_ordered_condition_inputs,
        pending_condition_input=pending_condition_input,
        replay_clock_entry=replay_clock_entry,
        condition_resolution_task=condition_resolution_task,
        tracked_turns=tracked_turns,
        staged_patch_ids=staged_patch_ids,
        service_operations_supported=service_operations_supported,
        history_budget_task=history_budget_task,
        argument_check=argument_check,
    ).outcome


_UNATTESTED_ENTRY = (
    "the workflow read replay_now() at entry, and this task does not carry the replay_clock "
    "entry instant its workflow task used"
)


def _is_the_end_of_the_run(
    failure: FailWorkflow, events: list[dict[str, Any]], *, cancelled: bool, steps_left: bool,
) -> bool:
    """Whether the run ended, or is about to end, with the exception that ended the replay.

    An open run is about to end this way if the replay used all its recorded
    steps: the workflow task that closes it is still running (sdk-python#688).
    """
    for event in reversed(events):
        event_type = _history_event_type(event)
        payload = event.get("payload")
        if not isinstance(payload, Mapping):
            continue
        if event_type == "WorkflowCancelled":
            # A cancelled run closes as cancelled whatever its workflow raises.
            cleanup = payload.get("cancellation_cleanup")
            return cancelled and isinstance(cleanup, Mapping) and cleanup.get("outcome") == "completed"
        if event_type == "WorkflowTimedOut":
            return failure.interruption is not None
        if event_type == "WorkflowFailed":
            return payload.get("message") == failure.message
    return not steps_left


def _prepare_query_state(
    workflow_cls: type,
    history_events: Iterable[dict[str, Any]],
    start_input: list[Any],
    query_name: str,
    args: list[Any] | None = None,
    *,
    workflow_id: str | None = None,
    run_id: str = "",
    payload_codec: str | None = None,
    external_storage: ExternalStorageDriver | None = None,
    external_storage_cache: ExternalPayloadCache | None = None,
    payload_protection: NamespacePayloadProtection | None = None,
    prepare_local_activities: bool = False,
    prepare_local_activity_groups: bool = False,
    local_activity_cancellation_policies: tuple[str, ...] = (),
    parallel_group_policies: tuple[str, ...] = (),
    replay_clock_entry: Mapping[str, Any] | None = None,
    replay_clock_attested: bool = True,
    tracked_turns: WorkflowTurnReplay | None = None,
    staged_patch_ids: frozenset[str] = frozenset(),
    service_operations_supported: bool = True,
    cancellation_scope_capability: CancellationScopeCapability | None = None,
) -> Callable[[], Any]:
    """Prepare the query so a worker can recheck authority after replay."""
    history_events = list(history_events)
    try:
        state = _replay_state(
            workflow_cls,
            history_events,
            start_input,
            reconstruction_only=True,
            workflow_id=workflow_id,
            run_id=run_id,
            payload_codec=payload_codec,
            external_storage=external_storage,
            external_storage_cache=external_storage_cache,
            payload_protection=payload_protection,
            stop_at_uncommitted_cancellation=True,
            prepare_local_activities=prepare_local_activities,
            prepare_local_activity_groups=prepare_local_activity_groups,
            local_activity_cancellation_policies=local_activity_cancellation_policies,
            parallel_group_policies=parallel_group_policies,
            replay_clock_entry=replay_clock_entry,
            replay_clock_attested=replay_clock_attested,
            tracked_turns=tracked_turns,
            staged_patch_ids=staged_patch_ids,
            service_operations_supported=service_operations_supported,
            allow_cancellation_scope_authoring=cancellation_scope_capability is not None,
            allow_cancellation_scope_delivery=cancellation_scope_capability is not None,
            cancellation_scope_capability=cancellation_scope_capability,
        )
    except Exception as exc:
        raise QueryFailed(f"workflow replay failed before query: {exc}") from exc
    if state.context._business_clock.unattested_entry_read:
        state.outcome.close()
        raise QueryFailed(f"workflow replay failed before query: {_UNATTESTED_ENTRY}")
    if state.outcome.commands and isinstance(state.outcome.commands[0], FailWorkflow):
        failure = state.outcome.commands[0]
        cancelled = state.context.cancellation_context is not None
        if not _is_the_end_of_the_run(
            failure, history_events, cancelled=cancelled, steps_left=state.context._recorded_steps_left,
        ):
            state.outcome.close()
            raise QueryFailed(f"workflow replay failed before query: {failure.message}") from None

    query_registry: dict[str, str] = getattr(workflow_cls, "__workflow_queries__", {}) or {}
    method_name = query_registry.get(query_name)
    if method_name is None:
        state.outcome.close()
        raise QueryFailed(f"unknown query {query_name!r}")

    handler = getattr(state.instance, method_name, None)
    if handler is None:
        state.outcome.close()
        raise QueryFailed(f"query handler {query_name!r} is not available")
    # A query may read the waited-on scope but stays read-only (sdk-python#548).
    state.context._handler_scope_access = _HandlerScopeAccess("query", history_events, run_id)

    def invoke() -> Any:
        try:
            with replay_clock.execution_scope(state.context, state.context._business_clock.snapshot()):
                result = _invoke_workflow_handler(
                    handler, list(args) if args is not None else [], workflow_cls, method_name, allow_async=True,
                )
                return _consume_replay_result(state, result, business_clock=True)
        except QueryFailed:
            state.outcome.close()
            raise
        except Exception as exc:
            state.outcome.close()
            raise QueryFailed(exception_message(exc, fallback=f"query {query_name!r} failed")) from exc
        except BaseException:
            state.outcome.close()
            raise

    return invoke


def query_state(
    workflow_cls: type,
    history_events: Iterable[dict[str, Any]],
    start_input: list[Any],
    query_name: str,
    args: list[Any] | None = None,
    *,
    workflow_id: str | None = None,
    run_id: str = "",
    payload_codec: str | None = None,
    external_storage: ExternalStorageDriver | None = None,
    external_storage_cache: ExternalPayloadCache | None = None,
    prepare_local_activities: bool = False,
    prepare_local_activity_groups: bool = False,
    local_activity_cancellation_policies: tuple[str, ...] = (),
    parallel_group_policies: tuple[str, ...] = (),
) -> Any:
    """Replay workflow state and invoke a query, normalizing handler failures.

    Server-routed Worker execution separately checks its original query claim
    between replay and handler invocation. Direct local use has no Server lease.
    """
    result = _prepare_query_state(
        workflow_cls, history_events, start_input, query_name, args,
        workflow_id=workflow_id, run_id=run_id, payload_codec=payload_codec,
        external_storage=external_storage, external_storage_cache=external_storage_cache,
        prepare_local_activities=prepare_local_activities,
        prepare_local_activity_groups=prepare_local_activity_groups,
        local_activity_cancellation_policies=local_activity_cancellation_policies,
        parallel_group_policies=parallel_group_policies,
    )()
    try:
        registry: dict[str, str] = getattr(workflow_cls, "__workflow_queries__", {}) or {}
        return _validate_workflow_handler_result(result, workflow_cls, registry.get(query_name, query_name))
    except InvalidWorkflowDefinition as exc:
        raise QueryFailed(str(exc)) from exc


@replay_clock.isolated
def apply_update(
    workflow_cls: type,
    history_events: Iterable[dict[str, Any]],
    start_input: list[Any],
    update_id: str,
    *,
    workflow_id: str | None = None,
    run_id: str = "",
    payload_codec: str | None = None,
    external_storage: ExternalStorageDriver | None = None,
    external_storage_cache: ExternalPayloadCache | None = None,
    payload_protection: NamespacePayloadProtection | None = None,
    prepare_local_activities: bool = False,
    prepare_local_activity_groups: bool = False,
    local_activity_cancellation_policies: tuple[str, ...] = (),
    parallel_group_policies: tuple[str, ...] = (),
    replay_clock_entry: Mapping[str, Any] | None = None,
    tracked_turns: WorkflowTurnReplay | None = None,
    staged_patch_ids: frozenset[str] = frozenset(),
    service_operations_supported: bool = True,
    cancellation_scope_capability: CancellationScopeCapability | None = None,
    argument_check: _argument_comparison.ArgumentCheck | None = None,
) -> CompleteUpdate | FailUpdate:
    """Replay current workflow state and run one accepted update handler.

    The server remains the durable authority: it accepts the update, sends a
    workflow task carrying ``workflow_update_id``, and records
    ``UpdateApplied`` / ``UpdateCompleted`` when this helper's worker command
    is submitted. Python only reconstructs in-memory state and runs the
    registered receiver method for the accepted update.
    """
    events = list(history_events)
    try:
        state = _replay_state(
            workflow_cls,
            events,
            start_input,
            reconstruction_only=True,
            workflow_id=workflow_id,
            run_id=run_id,
            payload_codec=payload_codec,
            external_storage=external_storage,
            external_storage_cache=external_storage_cache,
            payload_protection=payload_protection,
            prepare_local_activities=prepare_local_activities,
            prepare_local_activity_groups=prepare_local_activity_groups,
            local_activity_cancellation_policies=local_activity_cancellation_policies,
            parallel_group_policies=parallel_group_policies,
            replay_clock_entry=replay_clock_entry,
            tracked_turns=tracked_turns,
            staged_patch_ids=staged_patch_ids,
            service_operations_supported=service_operations_supported,
            allow_cancellation_scope_authoring=cancellation_scope_capability is not None,
            allow_cancellation_scope_delivery=cancellation_scope_capability is not None,
            cancellation_scope_capability=cancellation_scope_capability,
            argument_check=argument_check,
        )
    except (
        NonDeterministicReplayError, PayloadTypeMismatch, UpdateHandlerUnavailable, SignalHandlerUnavailable,
        SignalHandlerFailed,
    ):
        raise
    except Exception as exc:
        return _fail_update_from_exception(
            update_id,
            "workflow replay failed before update",
            exc,
        )

    if state.outcome.commands and isinstance(state.outcome.commands[0], FailWorkflow):
        failure = state.outcome.commands[0]
        return FailUpdate(
            update_id=update_id,
            message=f"workflow replay failed before update: {failure.message}",
            exception_type=failure.exception_type,
        )

    accepted = _accepted_update_payload(events, update_id)
    if accepted is None:
        return FailUpdate(
            update_id=update_id,
            message=f"accepted update {update_id!r} was not present in workflow history",
            exception_type="UpdateNotFound",
        )

    update_name = accepted.get("update_name")
    if not isinstance(update_name, str) or update_name == "":
        return FailUpdate(
            update_id=update_id,
            message=f"accepted update {update_id!r} is missing an update name",
            exception_type="InvalidUpdate",
        )

    try:
        args = _decode_receiver_args(
            {"event_type": "UpdateAccepted", "payload": accepted},
            receiver_kind="update",
            receiver_name=update_name,
            workflow_id=workflow_id or _workflow_id_from_history(events),
            run_id=run_id,
            payload_codec=payload_codec,
            external_storage=external_storage,
            external_storage_cache=external_storage_cache,
            payload_protection=payload_protection,
        )
    except Exception as exc:
        state.outcome.close()
        return _update_argument_decode_failed(update_id, exc)

    update_registry: dict[str, str] = getattr(workflow_cls, "__workflow_updates__", {}) or {}
    method_name = update_registry.get(update_name)
    if method_name is None:
        return FailUpdate(
            update_id=update_id,
            message=f"unknown update {update_name!r}",
            exception_type="UnknownUpdate",
        )

    handler = getattr(state.instance, method_name, None)
    if handler is None:
        return FailUpdate(
            update_id=update_id,
            message=f"update handler {update_name!r} is not available",
            exception_type="UnknownUpdate",
        )

    try:
        try:
            bound, args = _bind_handler_arguments(handler, args)
        except TypedValueError as exc:
            return _update_argument_decode_failed(update_id, exc)
        if state.outcome._lifetime is not None:
            state.outcome._lifetime.logger._set_replaying(False)
        # The handler may request scope cancellations; they ride in this
        # update's completion, and a failed update sends none (sdk-python#548).
        access = _HandlerScopeAccess("update", events, run_id)
        state.context._handler_scope_access = access
        result = _invoke_workflow_handler(bound, args, workflow_cls, method_name)
        if access.refusal is not None:
            raise access.refusal
        return CompleteUpdate(update_id=update_id, result=deepcopy(result), scope_requests=tuple(access.requests))
    except Exception as exc:
        if state.context._handler_scope_access is not None and state.context._handler_scope_access.refusal is not None:
            raise state.context._handler_scope_access.refusal from None
        return _fail_update_from_exception(update_id, "update handler failed", exc)
    finally:
        state.context._handler_scope_access = None
        state.outcome.close()


@dataclass(frozen=True)
class _UpdateValidationReplayOptions:
    workflow_id: str | None = None
    run_id: str = ""
    payload_codec: str | None = None
    external_storage: ExternalStorageDriver | None = None
    external_storage_cache: ExternalPayloadCache | None = None
    payload_protection: NamespacePayloadProtection | None = None
    prepare_local_activities: bool = False
    prepare_local_activity_groups: bool = False
    local_activity_cancellation_policies: tuple[str, ...] = ()
    parallel_group_policies: tuple[str, ...] = ()
    replay_clock_entry: Mapping[str, Any] | None = None
    replay_clock_attested: bool = True
    tracked_turns: WorkflowTurnReplay | None = None
    staged_patch_ids: frozenset[str] = frozenset()
    service_operations_supported: bool = True
    cancellation_scope_capability: CancellationScopeCapability | None = None


def validate_update(
    workflow_cls: type,
    history_events: Iterable[dict[str, Any]],
    start_input: list[Any],
    update_name: str,
    args: list[Any],
    *,
    workflow_id: str | None = None,
    run_id: str = "",
    payload_codec: str | None = None,
    external_storage: ExternalStorageDriver | None = None,
    external_storage_cache: ExternalPayloadCache | None = None,
    prepare_local_activities: bool = False,
    prepare_local_activity_groups: bool = False,
    local_activity_cancellation_policies: tuple[str, ...] = (),
    parallel_group_policies: tuple[str, ...] = (),
) -> Any:
    """Replay and invoke a validator synchronously, refusing asynchronous results."""
    from .errors import UpdateRejected

    result = _prepare_update_validation(
        workflow_cls, history_events, start_input, update_name, args,
        replay_options=_UpdateValidationReplayOptions(
            workflow_id=workflow_id, run_id=run_id, payload_codec=payload_codec,
            external_storage=external_storage, external_storage_cache=external_storage_cache,
            prepare_local_activities=prepare_local_activities,
            prepare_local_activity_groups=prepare_local_activity_groups,
            local_activity_cancellation_policies=local_activity_cancellation_policies,
            parallel_group_policies=parallel_group_policies,
        ),
    )()
    try:
        registry: dict[str, str] = getattr(workflow_cls, "__workflow_update_validators__", {}) or {}
        return _validate_workflow_handler_result(result, workflow_cls, registry.get(update_name, update_name))
    except InvalidWorkflowDefinition as exc:
        raise UpdateRejected(str(exc), exception_type=type(exc).__name__) from exc


def _prepare_update_validation(
    workflow_cls: type,
    history_events: Iterable[dict[str, Any]],
    start_input: list[Any],
    update_name: str,
    args: list[Any],
    *,
    replay_options: _UpdateValidationReplayOptions,
) -> Callable[[], Any]:
    """Replay state and invoke only the declared pre-accept update validator.

    The replayed instance is discarded after validation. This helper does not
    run the update handler and does not emit workflow commands, so the server
    remains the sole authority that can cross the accepted-state boundary.
    """
    from .errors import UpdateValidationFailed

    events = list(history_events)
    try:
        state = _replay_state(
            workflow_cls,
            events,
            start_input,
            reconstruction_only=True,
            workflow_id=replay_options.workflow_id,
            run_id=replay_options.run_id,
            payload_codec=replay_options.payload_codec,
            external_storage=replay_options.external_storage,
            external_storage_cache=replay_options.external_storage_cache,
            payload_protection=replay_options.payload_protection,
            prepare_local_activities=replay_options.prepare_local_activities,
            prepare_local_activity_groups=replay_options.prepare_local_activity_groups,
            local_activity_cancellation_policies=replay_options.local_activity_cancellation_policies,
            parallel_group_policies=replay_options.parallel_group_policies,
            replay_clock_entry=replay_options.replay_clock_entry,
            replay_clock_attested=replay_options.replay_clock_attested,
            tracked_turns=replay_options.tracked_turns,
            staged_patch_ids=replay_options.staged_patch_ids,
            service_operations_supported=replay_options.service_operations_supported,
            allow_cancellation_scope_authoring=replay_options.cancellation_scope_capability is not None,
            allow_cancellation_scope_delivery=replay_options.cancellation_scope_capability is not None,
            cancellation_scope_capability=replay_options.cancellation_scope_capability,
        )
    except Exception as exc:
        raise UpdateValidationFailed(
            f"workflow replay failed before update validation: {str(exc) or type(exc).__name__}"
        ) from exc

    if state.context._business_clock.unattested_entry_read:
        state.outcome.close()
        raise UpdateValidationFailed(f"workflow replay failed before update validation: {_UNATTESTED_ENTRY}")

    if state.outcome.commands and isinstance(state.outcome.commands[0], FailWorkflow):
        failure = state.outcome.commands[0]
        state.outcome.close()
        raise UpdateValidationFailed(f"workflow replay failed before update validation: {failure.message}")

    update_registry: dict[str, str] = getattr(workflow_cls, "__workflow_updates__", {}) or {}
    if update_name not in update_registry:
        state.outcome.close()
        raise UpdateValidationFailed(f"unknown update {update_name!r}")

    validator_registry: dict[str, str] = (
        getattr(
            workflow_cls,
            "__workflow_update_validators__",
            {},
        )
        or {}
    )
    validator_name = validator_registry.get(update_name)
    if validator_name is None:
        state.outcome.close()
        raise UpdateValidationFailed(f"update validator {update_name!r} is not declared")

    validator = getattr(state.instance, validator_name, None)
    if validator is None:
        state.outcome.close()
        raise UpdateValidationFailed(f"update validator {update_name!r} is not available")

    def invoke() -> Any:
        try:
            result = _invoke_update_validator(validator, args, workflow_cls, validator_name, update_name)
            return _consume_replay_result(state, result)
        except BaseException:
            state.outcome.close()
            raise

    return invoke


@replay_clock.isolated
def _invoke_update_validator(
    validator: Callable[..., Any],
    args: list[Any],
    workflow_cls: type,
    validator_name: str,
    update_name: str,
) -> Any:
    from .errors import InvalidArgument, UpdateRejected

    try:
        result = _invoke_workflow_handler(validator, list(args), workflow_cls, validator_name, allow_async=True)
        if result is False:
            raise ValueError(f"update validator {update_name!r} returned false")
        return result
    except UpdateRejected:
        raise
    except Exception as exc:
        errors = exc.errors if isinstance(exc, InvalidArgument) else None
        raise UpdateRejected(
            exception_message(exc, fallback=f"update validator {update_name!r} rejected the request"),
            exception_type=type(exc).__name__,
            validation_errors=errors,
        ) from exc


def _accepted_update_payload(
    events: list[dict[str, Any]],
    update_id: str,
) -> dict[str, Any] | None:
    for event in reversed(events):
        if event.get("event_type") not in ("UpdateAccepted", "update_accepted"):
            continue
        payload = event.get("payload") or {}
        if payload.get("update_id") == update_id:
            return payload
    return None


#: ``exception_type`` of a claimed update whose arguments do not decode or bind.
UPDATE_ARGUMENT_DECODE_FAILED = "update_argument_decode_failed"
_UPDATE_ARGUMENT_DECODE_FAILED_MESSAGE = (
    "The update arguments could not be decoded for the update handler. The update was not applied."
)


def _update_argument_decode_failed(update_id: str, exc: Exception) -> FailUpdate:
    """Fail a claimed update whose arguments are caller input that does not decode.

    The message is fixed SDK text: it never carries the caller's value or the
    decoder's diagnostic, which can quote it, so it stays value-free under
    payload protection. The workflow task completes and the run continues.
    """
    _REPLAY_LOGGER.warning(
        "update %s arguments could not be decoded (%s); failing the update",
        update_id, type(exc).__name__,
    )
    return FailUpdate(
        update_id=update_id,
        message=_UPDATE_ARGUMENT_DECODE_FAILED_MESSAGE,
        exception_type=UPDATE_ARGUMENT_DECODE_FAILED,
        exception_class=_exception_class_name(exc),
    )


def _fail_update_from_exception(update_id: str, prefix: str, exc: Exception) -> FailUpdate:
    message = exception_message(exc)
    return FailUpdate(
        update_id=update_id,
        message=f"{prefix}: {message}",
        exception_type=type(exc).__name__,
        exception_class=f"{type(exc).__module__}.{type(exc).__qualname__}",
    )


def _exception_class_name(exc: BaseException) -> str:
    return f"{type(exc).__module__}.{type(exc).__qualname__}"


def _fail_workflow_from_exception(exc: BaseException, *, prefix: str | None = None) -> FailWorkflow:
    message = exception_message(exc)
    if prefix:
        message = f"{prefix}: {message}"

    exception_type = type(exc).__name__
    exception_class = _exception_class_name(exc)
    exception: dict[str, Any] | None = None
    if isinstance(exc, SagaCompensationFailed):
        initiating = exc.initiating_failure
        compensation = exc.compensation_failure
        exception = {
            "type": exception_type,
            "class": exception_class,
            "message": message,
            "initiating_failure": {
                "type": type(initiating).__name__,
                "class": _exception_class_name(initiating),
                "message": exception_message(initiating),
            },
            "compensation_failure": {
                "type": type(compensation).__name__,
                "class": _exception_class_name(compensation),
                "message": exception_message(compensation),
                "activity_type": exc.compensation_activity_type,
                "registration_order": exc.compensation_registration_order,
            },
        }
        return FailWorkflow(
            message=message,
            exception_type=exception_type,
            exception_class=exception_class,
            exception=exception,
        )
    cause = exc.__cause__
    activity_failure = exc if isinstance(exc, ActivityFailed) else cause if isinstance(cause, ActivityFailed) else None
    if isinstance(activity_failure, ActivityFailed):
        exception_type = activity_failure.exception_type or type(activity_failure).__name__
        exception_class = activity_failure.exception_class or _exception_class_name(activity_failure)
        exception = {
            "type": exception_type,
            "class": exception_class,
            "message": message,
        }
        if activity_failure.activity_type is not None:
            exception["activity_type"] = activity_failure.activity_type
        if activity_failure.activity_attempt_id is not None:
            exception["activity_attempt_id"] = activity_failure.activity_attempt_id

    failed_step_sequence = None
    failed_activity_execution_id = None
    if (
        isinstance(exc, ActivityFailed)
        and type(exc.step_sequence) is int
        and exc.step_sequence > 0
        and isinstance(exc.activity_execution_id, str)
        and exc.activity_execution_id
    ):
        failed_step_sequence = exc.step_sequence
        failed_activity_execution_id = exc.activity_execution_id

    return FailWorkflow(
        message=message,
        exception_type=exception_type,
        exception_class=exception_class,
        exception=exception,
        non_retryable=isinstance(exc, ServiceOperationsUnavailable),
        failed_step_sequence=failed_step_sequence,
        failed_activity_execution_id=failed_activity_execution_id,
    )


def _history_event_type(event: Mapping[str, Any]) -> str | None:
    value = event.get("event_type") or event.get("type")
    return value if isinstance(value, str) and value else None


def _recorded_continuation(
    events: Iterable[dict[str, Any]],
) -> tuple[ContinueAsNewTargetBuild | None, bool]:
    target: ContinueAsNewTargetBuild | None = None
    recorded = False
    for event in events:
        if _history_event_type(event) != "WorkflowContinuedAsNew":
            continue
        if target is not None:
            raise NonDeterministicReplayError(
                0, "one terminal continuation", ["WorkflowContinuedAsNew"],
                detail="invalid_continue_as_new_transition: history records multiple continuations",
            )
        target = "inherited"
        payload = event.get("payload")
        if not isinstance(payload, Mapping) or "build_transition" not in payload:
            continue
        transition = payload["build_transition"]
        resolution = transition.get("resolution") if isinstance(transition, Mapping) else None
        if (
            not isinstance(transition, Mapping)
            or not _valid_continue_as_new_target(resolution)
            or any(
                key not in transition or (transition[key] is not None and not isinstance(transition[key], str))
                for key in ("from_compatibility", "to_compatibility")
            )
        ):
            raise NonDeterministicReplayError(
                0, "recorded build transition", ["WorkflowContinuedAsNew"],
                detail="invalid_continue_as_new_transition: history lacks a complete build transition",
            )
        target, recorded = resolution, True
    return target, recorded


# ``cancellation_reason`` of an ActivityCancelled that the run's own close
# recorded (Workflow 2.28.0, workflow#1117 and server#1193). Completing,
# failing or continuing as new cancels each activity the workflow never
# awaited, such as a select() loser, in the closing transaction just before the
# terminal event. The workflow had already moved past those operations, so the
# cancellation is never an outcome replay can observe: the activity stays open.
RUN_CLOSED_CANCELLATION_REASON = "run_closed"
# The side-effect key under which a worker records which member of an
# absent-policy all-group it raised while other members were open
# (sdk-python#338). Replay raises exactly that member.
PARALLEL_FAILURE_DECISION = "durable_workflow.parallel_failure_decision"
# The version marker a run records, directly before its first all-group, when
# that group is first scheduled by a worker with recording enabled
# (sdk-python#307). A marked run raises the first recorded member failure. A run
# without it keeps the failure selection of the workers that ran it before, for
# its whole life. Every worker reads it; writing it is opt-in in this release.
PARALLEL_FAILURE_ORDER_MARKER = "durable_workflow.parallel_failure_order"


def _settled_at_close(event: Any) -> bool:
    """Whether this is an activity cancellation recorded by its run's close."""
    if not isinstance(event, Mapping) or _history_event_type(event) != "ActivityCancelled":
        return False
    payload = event.get("payload")
    return isinstance(payload, Mapping) and payload.get("cancellation_reason") == RUN_CLOSED_CANCELLATION_REASON


def _workflow_sequence(payload: Mapping[str, Any]) -> int | None:
    value = payload.get("sequence") or payload.get("workflow_sequence")
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.isdigit():
        return int(value)
    return None


def _durable_command_sequence_problem(payload: Mapping[str, Any]) -> str | None:
    """The sdk-rust reason when a durable command record has no usable sequence."""
    value = payload.get("sequence")
    if value is None:
        return "durable_command_sequence_missing"
    if type(value) is not int or value <= 0:
        return "durable_command_sequence_invalid"
    return None


def _parallel_group_integer(payload: Mapping[str, Any], key: str) -> int | None:
    value = payload.get(key)
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.isdigit():
        return int(value)
    return None


def _parallel_group_entry(payload: Mapping[str, Any]) -> tuple[str, str, int, int, int] | None:
    group_id = payload.get("parallel_group_id")
    kind = payload.get("parallel_group_kind")
    base_sequence = _parallel_group_integer(payload, "parallel_group_base_sequence")
    size = _parallel_group_integer(payload, "parallel_group_size")
    index = _parallel_group_integer(payload, "parallel_group_index")
    if (
        not isinstance(group_id, str)
        or not group_id
        or not isinstance(kind, str)
        or not kind
        or base_sequence is None
        or base_sequence < 1
        or size is None
        or size < 1
        or index is None
        or index < 0
        or index >= size
    ):
        return None
    return group_id, kind, base_sequence, size, index


def _parallel_policy_frames(payload: Mapping[str, Any]) -> tuple[list[Any], bool]:
    path = payload.get("parallel_group_path")
    frames = path if isinstance(path, list) and path else [payload]
    has_explicit = "parallel_group_policy" in payload or any(
        isinstance(frame, Mapping) and "parallel_group_policy" in frame for frame in frames
    )
    if has_explicit and (not isinstance(path, list) or not path):
        raise ValueError("parallel_group_policy requires a canonical group path")
    if isinstance(path, list) and path:
        _assert_parallel_policy_alias(payload, path[-1], has_explicit)
    return frames, has_explicit


def _assert_parallel_policy_alias(payload: Mapping[str, Any], inner: Any, has_explicit: bool) -> None:
    if not isinstance(inner, Mapping):
        if has_explicit:
            raise ValueError("parallel_group_policy requires matching flattened group identity")
        return
    if (("parallel_group_policy" in payload) != ("parallel_group_policy" in inner)
        or payload.get("parallel_group_policy") != inner.get("parallel_group_policy")):
        raise ValueError("parallel_group_policy disagrees with its canonical path")
    if has_explicit and _parallel_group_entry(payload) != _parallel_group_entry(inner):
        raise ValueError("parallel_group_policy requires matching flattened group identity")


def _parallel_policy_value(frame: Mapping[str, Any]) -> str | None:
    if "parallel_group_policy" not in frame:
        return None
    policy = frame["parallel_group_policy"]
    if not isinstance(policy, str) or policy not in _PARALLEL_FAILURE_POLICIES:
        raise ValueError("parallel_group_policy is unknown or malformed")
    if frame.get("parallel_group_mode") == "select":
        raise ValueError("parallel_group_policy does not apply to select frames")
    return policy


def _parallel_policy_entry(
    frame: Any, *, strict: bool,
) -> tuple[tuple[str, str, int, int], str | None] | None:
    if not isinstance(frame, Mapping):
        if strict:
            raise ValueError("parallel_group_policy requires canonical group metadata")
        return None
    policy = _parallel_policy_value(frame)
    if frame.get("parallel_group_mode") == "select":
        return None
    entry = _parallel_group_entry(frame)
    if entry is None:
        if strict:
            raise ValueError("parallel_group_policy requires canonical group metadata")
        return None
    return entry[:4], policy


def _merge_parallel_group_policies(
    payload: Mapping[str, Any], policies: dict[tuple[str, str, int, int], str | None],
) -> None:
    frames, has_explicit = _parallel_policy_frames(payload)
    ordinary_policies: list[str | None] = []
    for frame in frames:
        parsed = _parallel_policy_entry(frame, strict=has_explicit)
        if parsed is None:
            continue
        key, recorded = parsed
        ordinary_policies.append(recorded)
        if key in policies and policies[key] != recorded:
            raise ValueError("parallel_group_policy is inconsistent across members or history")
        policies[key] = recorded
    if has_explicit and len(set(ordinary_policies)) > 1:
        raise LocalActivityExecutionAborted("parallel_group_policy mixed nested composition is not supported")


_GROUP_CANCELLATION_CAUSE = "parallel_group_cancellation"
_GROUP_FAILURE_EVENTS = frozenset({
    "ActivityFailed", "ActivityTimedOut", "ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated",
})
_GROUP_CANCELLATION_EVENTS = frozenset({
    "ActivityCancelled", "TimerCancelled", "ConditionWaitCancelled", "ChildCancellationRequested",
})


def _assert_group_cancellation_cause(
    event: Mapping[str, Any], payload: Mapping[str, Any],
    first_failures: Mapping[tuple[str, str, int, int], tuple[int, int]],
) -> None:
    cause = payload[_GROUP_CANCELLATION_CAUSE]
    path = payload.get("parallel_group_path")
    root = path[0] if isinstance(path, list) and path else None
    member = _parallel_group_entry(root) if isinstance(root, Mapping) else None
    sequence = event.get("sequence")
    if (not isinstance(cause, Mapping) or set(cause) != {
        "schema", "policy", "failure_event_sequence", "failed_member_index",
    } or cause["schema"] != "durable-workflow.parallel-group-cancellation/v1"
        or cause["policy"] != "cancel_remaining" or type(cause["failure_event_sequence"]) is not int
        or type(cause["failed_member_index"]) is not int or type(sequence) is not int
        or not 0 < cause["failure_event_sequence"] < sequence or member is None
        or not isinstance(root, Mapping) or root.get("parallel_group_policy") != "cancel_remaining"
        or _history_event_type(event) not in _GROUP_CANCELLATION_EVENTS):
        raise ValueError("parallel_group_cancellation has invalid recorded metadata")
    origin = first_failures.get(member[:4])
    if origin != (cause["failure_event_sequence"], cause["failed_member_index"]) or member[4] == origin[1]:
        raise ValueError("parallel_group_cancellation does not match its initiating member failure")


def _read_parallel_group_policies(
    events: list[dict[str, Any]], supported: tuple[str, ...],
) -> dict[tuple[str, str, int, int], str | None]:
    """Validate recorded policy before application code can observe the history."""
    if any(policy not in _PARALLEL_FAILURE_POLICIES for policy in supported):
        raise ValueError("parallel_group_policy consumer is not implemented")
    policies: dict[tuple[str, str, int, int], str | None] = {}
    first_failures: dict[tuple[str, str, int, int], tuple[int, int]] = {}
    for event in events:
        payload = event.get("payload")
        if not isinstance(payload, Mapping):
            continue
        _merge_parallel_group_policies(payload, policies)
        if _GROUP_CANCELLATION_CAUSE in payload:
            _assert_group_cancellation_cause(event, payload, first_failures)
        path = payload.get("parallel_group_path")
        sequence = event.get("sequence")
        if (type(sequence) is int and _history_event_type(event) in _GROUP_FAILURE_EVENTS
            and isinstance(path, list) and path and isinstance(path[0], Mapping)
            and path[0].get("parallel_group_policy") == "cancel_remaining"
            and (member := _parallel_group_entry(path[0])) is not None):
            first_failures.setdefault(member[:4], (sequence, member[4]))
    if any(policy is not None and policy not in supported for policy in policies.values()):
        raise LocalActivityExecutionAborted(
            "parallel_group_policy_not_supported: explicit history requires a qualified policy consumer",
        )
    return policies


def _selection_group_metadata(payload: Mapping[str, Any]) -> Mapping[str, Any] | None:
    """Return the outer durable-selection metadata entry, if present."""
    raw_path = payload.get("parallel_group_path")
    candidates: list[Mapping[str, Any]] = []
    if isinstance(raw_path, list):
        candidates.extend(entry for entry in raw_path if isinstance(entry, Mapping))
    candidates.append(payload)
    for candidate in candidates:
        if candidate.get("parallel_group_mode") == "select" and _parallel_group_entry(candidate) is not None:
            key = candidate.get("selection_member_key")
            if not _valid_selection_key(key):
                base_sequence = _parallel_group_integer(candidate, "parallel_group_base_sequence") or 0
                raise NonDeterministicReplayError(
                    base_sequence,
                    "non-empty string or non-negative integer selection member key",
                    ["SelectionGroupMetadata"],
                    detail="selection history contains an invalid member key",
                )
            return candidate
    return None


def _valid_selection_key(value: Any) -> bool:
    return (isinstance(value, str) and bool(value)) or (
        isinstance(value, int) and not isinstance(value, bool) and value >= 0
    )


def _parallel_group_member(payload: Mapping[str, Any]) -> _ParallelGroupMember | None:
    workflow_sequence = _workflow_sequence(payload)
    if workflow_sequence is None:
        return None

    raw_path = payload.get("parallel_group_path")
    entries: list[tuple[str, str, int, int, int]] = []
    if isinstance(raw_path, list) and raw_path:
        for raw_entry in raw_path:
            if not isinstance(raw_entry, Mapping):
                return None
            entry = _parallel_group_entry(raw_entry)
            if entry is None:
                return None
            entries.append(entry)

        top_level = _parallel_group_entry(payload)
        if top_level is not None and top_level != entries[-1]:
            return None
    else:
        entry = _parallel_group_entry(payload)
        if entry is None:
            return None
        entries.append(entry)

    # Server-assigned workflow sequence is the durable yielded position for
    # every group path entry. Refuse to reorder metadata that does not preserve
    # that identity instead of guessing from terminal event order.
    if any(base_sequence + index != workflow_sequence for _, _, base_sequence, _, index in entries):
        return None

    group_id, kind, base_sequence, size, index = entries[0]
    return _ParallelGroupMember(
        group_key=((group_id, kind, base_sequence, size),),
        base_sequence=base_sequence,
        size=size,
        index=index,
        workflow_sequence=workflow_sequence,
    )


def _reorder_completed_parallel_groups(
    resolved_results: list[Any],
    recorded_steps: list[_RecordedStep],
    members: list[_ParallelGroupMember | None],
) -> tuple[list[Any], list[_RecordedStep]]:
    """Reorder only completed parallel-group slots into yielded position order."""
    if not (len(resolved_results) == len(recorded_steps) == len(members)):
        raise ValueError("resolved replay steps and parallel metadata must remain aligned")

    slots_by_group: dict[tuple[tuple[str, str, int, int], ...], list[int]] = {}
    for slot, member in enumerate(members):
        if member is not None:
            slots_by_group.setdefault(member.group_key, []).append(slot)

    ordered_results = list(resolved_results)
    ordered_steps = list(recorded_steps)
    for slots in slots_by_group.values():
        first_member = members[slots[0]]
        if first_member is None or len(slots) != first_member.size:
            continue

        group_members = [members[slot] for slot in slots]
        if any(member is None for member in group_members):
            continue
        complete_members = cast(list[_ParallelGroupMember], group_members)
        if any(
            member.base_sequence != first_member.base_sequence
            or member.size != first_member.size
            or member.workflow_sequence != member.base_sequence + member.index
            for member in complete_members
        ):
            continue
        if {member.index for member in complete_members} != set(range(first_member.size)):
            continue

        source_slots = sorted(
            slots,
            key=lambda slot: (
                cast(_ParallelGroupMember, members[slot]).workflow_sequence,
                cast(_ParallelGroupMember, members[slot]).index,
            ),
        )
        source_results = [resolved_results[slot] for slot in source_slots]
        source_steps = [recorded_steps[slot] for slot in source_slots]
        for target_slot, result, step in zip(sorted(slots), source_results, source_steps, strict=True):
            ordered_results[target_slot] = result
            ordered_steps[target_slot] = step

    return ordered_results, ordered_steps


# The events that claim a workflow sequence, by durable command kind: Core's
# WorkflowStepHistory step events and cancellation deliveries, plus each
# command's other lifecycle rows, which carry the same sequence. Events that
# only point at a step's sequence claim nothing and are not listed: signal
# receipts, update records, failure handling, selection records, and
# cooperative or scope cancellation requests and preparations. As in sdk-php,
# a collision is refused when it involves an upsert: an upsert is the only
# command at its sequence.
_DURABLE_COMMAND_KINDS: dict[str, str] = {
    **dict.fromkeys(("ActivityScheduled", "ActivityStarted", "ActivityHeartbeatRecorded", "ActivityRetryScheduled",
                     "ActivityCompleted", "ActivityFailed", "ActivityTimedOut", "ActivityCancelled",
                     "ActivityCancellationAcknowledged"), "activity"),
    **dict.fromkeys(("TimerScheduled", "TimerFired", "TimerCancelled"), "timer"),
    **dict.fromkeys(("ChildWorkflowScheduled", "ChildRunStarted", "ChildRunCompleted", "ChildRunFailed",
                     "ChildRunCancelled", "ChildRunTerminated", "ChildCancellationRequested",
                     "ChildCancellationResolved"), "child"),
    **dict.fromkeys(("ConditionWaitOpened", "ConditionWaitSatisfied", "ConditionWaitTimedOut",
                     "ConditionWaitCancelled"), "condition"),
    **dict.fromkeys(("SignalWaitOpened", "SignalApplied", "SignalWaitReceived", "SignalWaitTimedOut",
                     "SignalWaitCancelled"), "signal"),
    **dict.fromkeys(("ServiceOperationScheduled", "ServiceCallStarted", "ServiceCallCompleted", "ServiceCallFailed",
                     "ServiceCallCancelled"), "service_call"),
    "CancellationScopeOpened": "cancellation_scope",
    "ScopeCancellationRequested": "scope_cancellation_request",
    # A delivered cancellation consumes the call it interrupts, scheduled or
    # not, and its sequence_span reserves the whole interrupted range.
    **dict.fromkeys(("CooperativeCancellationDelivered", "CancellationScopeDelivered"), "cancellation_delivery"),
    "WorkflowContinuedAsNew": "continue_as_new",
    "SideEffectRecorded": "side_effect",
    **dict.fromkeys(("ExternalSignalRequested", *_EXTERNAL_SIGNAL_RESOLUTIONS), "external_signal"),
    "VersionMarkerRecorded": "version_marker",
    "MemoUpserted": "memo",
    "SearchAttributesUpserted": "search_attributes",
}
_UPSERT_COMMAND_KINDS = frozenset({"memo", "search_attributes"})


def _delivery_sequence_span(payload: Mapping[str, Any]) -> int:
    """A cancellation delivery's sequence_span under the producer contract.

    Absent or null means 1, as Core reads it
    (WorkflowStepHistory.php:270, `intValue($payload['sequence_span'] ?? null) ?? 1`).
    Otherwise it must be a positive JSON integer; zero, negative, bool,
    float, string and every other value are malformed and raise ValueError,
    so a malformed span never shrinks the claimed range.
    """
    span = payload.get("sequence_span")
    if span is None:
        return 1
    if type(span) is not int or span <= 0:
        # Name only the JSON type: the span may carry arbitrary history data.
        raise ValueError(f"sequence_span must be a positive integer (got {_json_type_name(span)})")
    return span


def _assert_delivery_spans(events: Iterable[Mapping[str, Any]]) -> None:
    for event in events:
        if _DURABLE_COMMAND_KINDS.get(_history_event_type(event) or "") != "cancellation_delivery":
            continue
        raw = event.get("payload")
        payload: Mapping[str, Any] = raw if isinstance(raw, Mapping) else {}
        try:
            _delivery_sequence_span(payload)
        except ValueError as error:
            raise NonDeterministicReplayError(
                _workflow_sequence(payload) or 0,
                "cancellation delivery with a canonical sequence span",
                [str(_history_event_type(event))],
                detail=f"durable_command_sequence_invalid: {error}.",
            ) from error


def _durable_command_claimed_range(event_type: str | None, payload: Mapping[str, Any], sequence: int) -> range:
    """The workflow sequences one recorded event claims.

    A cancellation delivery claims sequence through sequence + sequence_span
    - 1, inclusive, as Core's WorkflowStepHistory::nextSequenceFromEvents
    extends it. Its span follows the producer contract
    (_delivery_sequence_span), which replay checks before any parsing.
    """
    if _DURABLE_COMMAND_KINDS.get(event_type or "") != "cancellation_delivery":
        return range(sequence, sequence + 1)
    return range(sequence, sequence + _delivery_sequence_span(payload))


def _durable_command_kinds_compatible(kinds: frozenset[str]) -> bool:
    return len(kinds) == 1 or not kinds & _UPSERT_COMMAND_KINDS


def _internal_timeout_timer_kind(
    payload: Mapping[str, Any],
    condition_wait_ids_by_sequence: Mapping[int, str] | None = None,
) -> str | None:
    """Identify internal wait timers without adding them to the command cursor."""
    timer_kind = payload.get("timer_kind")
    if timer_kind in ("condition_timeout", "signal_timeout"):
        return str(timer_kind)
    if _optional_str(payload.get("condition_wait_id")) is not None:
        return "condition_timeout"
    if _optional_str(payload.get("signal_wait_id")) is not None:
        return "signal_timeout"

    sequence = _workflow_sequence(payload)
    if (
        sequence is not None
        and condition_wait_ids_by_sequence is not None
        and sequence in condition_wait_ids_by_sequence
    ):
        return "condition_timeout"
    return None


def _condition_timeout_wait_id(
    payload: Mapping[str, Any],
    condition_wait_ids_by_sequence: Mapping[int, str],
) -> str | None:
    if _internal_timeout_timer_kind(payload, condition_wait_ids_by_sequence) != "condition_timeout":
        return None
    wait_id = _optional_str(payload.get("condition_wait_id"))
    if wait_id is not None:
        return wait_id
    sequence = _workflow_sequence(payload)
    return condition_wait_ids_by_sequence.get(sequence) if sequence is not None else None


def _legacy_condition_timeout_timer_sequence_aliases(
    events: Iterable[Mapping[str, Any]],
    condition_wait_ids_by_sequence: Mapping[int, str],
) -> dict[int, str]:
    """Read the metadata-poor condition-timer shape emitted by older servers.

    The legacy row must have its own sequence, a timer id, and a delay equal to
    the open condition's positive timeout. Current histories identify the timer
    directly and never enter this adjacency-based compatibility path.
    """
    aliases: dict[int, str] = {}
    active_wait_id: str | None = None
    active_wait_sequence: int | None = None
    active_wait_timeout: int | None = None

    for event in events:
        event_type = _history_event_type(event)
        payload = event.get("payload") or {}
        if not isinstance(payload, Mapping):
            payload = {}

        if event_type == "ConditionWaitOpened":
            active_wait_id = _optional_str(payload.get("condition_wait_id"))
            active_wait_sequence = _workflow_sequence(payload)
            timeout_seconds = payload.get("timeout_seconds")
            if isinstance(timeout_seconds, bool):
                active_wait_timeout = None
            elif isinstance(timeout_seconds, int) and timeout_seconds > 0:
                active_wait_timeout = timeout_seconds
            elif isinstance(timeout_seconds, str) and timeout_seconds.isdigit() and int(timeout_seconds) > 0:
                active_wait_timeout = int(timeout_seconds)
            else:
                active_wait_timeout = None
            continue

        if event_type == "TimerScheduled":
            sequence = _workflow_sequence(payload)
            explicit_kind = _internal_timeout_timer_kind(payload)
            timer_kind = _optional_str(payload.get("timer_kind"))
            if explicit_kind == "condition_timeout":
                continue
            if (
                sequence is not None
                and active_wait_id is not None
                and active_wait_sequence is not None
                and sequence != active_wait_sequence
                and active_wait_timeout is not None
                and payload.get("delay_seconds") == active_wait_timeout
                and _optional_str(payload.get("timer_id")) is not None
                and timer_kind is None
                and _optional_str(payload.get("signal_wait_id")) is None
            ):
                aliases[sequence] = active_wait_id
                continue

            active_wait_id = None
            active_wait_sequence = None
            active_wait_timeout = None
            continue

        if event_type in ("TimerFired", "TimerCancelled"):
            sequence = _workflow_sequence(payload)
            if (sequence is not None and sequence in aliases) or _internal_timeout_timer_kind(
                payload, condition_wait_ids_by_sequence
            ) == "condition_timeout":
                active_wait_id = None
                active_wait_sequence = None
                active_wait_timeout = None
            continue

        if event_type in ("ConditionWaitSatisfied", "ConditionWaitTimedOut"):
            resolved_wait_id = _optional_str(payload.get("condition_wait_id"))
            if resolved_wait_id is None or resolved_wait_id == active_wait_id:
                active_wait_id = None
                active_wait_sequence = None
                active_wait_timeout = None
            continue

        if event_type in (
            "WorkflowCompleted",
            "WorkflowFailed",
            "WorkflowContinuedAsNew",
            "ActivityScheduled",
            "ChildWorkflowScheduled",
        ):
            active_wait_id = None
            active_wait_sequence = None
            active_wait_timeout = None

    return aliases


def _has_metadata_poor_timer_schedule(events: Iterable[Mapping[str, Any]]) -> bool:
    for event in events:
        if _history_event_type(event) != "TimerScheduled":
            continue
        payload = event.get("payload") or {}
        if not isinstance(payload, Mapping):
            continue
        if (
            _internal_timeout_timer_kind(payload) is None
            and _optional_str(payload.get("timer_id")) is not None
            and _optional_str(payload.get("timer_kind")) is None
        ):
            return True
    return False


def _activity_type_from_payload(payload: Mapping[str, Any]) -> str | None:
    activity_type = _optional_str(payload.get("activity_type"))
    if activity_type is not None:
        return activity_type

    activity_name = _optional_str(payload.get("activity_name"))
    if activity_name is not None:
        return activity_name

    activity_payload = payload.get("activity")
    if isinstance(activity_payload, Mapping):
        return (
            _optional_str(activity_payload.get("activity_type"))
            or _optional_str(activity_payload.get("activity_name"))
            or _optional_str(activity_payload.get("type"))
            or _optional_str(activity_payload.get("name"))
        )

    return None


def _recorded_step_details(payload: Mapping[str, Any]) -> dict[str, Any]:
    details: dict[str, Any] = {}
    service_call = payload.get("service_call")
    if isinstance(service_call, Mapping):
        for key in ("endpoint_name", "service_name", "operation_name", "target_namespace", "idempotency_key"):
            if key in service_call:
                details[key] = service_call[key]
    for key in ("endpoint_name", "service_name", "operation_name", "operation_mode", "wait_for"):
        if key in payload:
            details[key] = payload[key]
    if "delay_seconds" in payload:
        details["delay_seconds"] = payload["delay_seconds"]
    if "cancellation_cleanup" in payload:
        details["cancellation_cleanup"] = payload["cancellation_cleanup"]
    local_preparation = payload.get("local_preparation")
    if isinstance(local_preparation, Mapping) and "cancellation_cleanup" in local_preparation:
        details["cancellation_cleanup"] = local_preparation["cancellation_cleanup"]
    for snapshot in (payload, *(payload.get(name) for name in ("activity", "timer", "child_workflow"))):
        if isinstance(snapshot, Mapping) and "cancellation_scope_id" in snapshot:
            details["cancellation_scope_id"] = snapshot["cancellation_scope_id"]
    if "parent_scope_id" in payload:
        details["parent_scope_id"] = payload["parent_scope_id"]
    if isinstance(payload.get("scope_id"), str):
        details["scope_id"] = payload["scope_id"]
    if "shield_parent" in payload:
        details["shield_parent"] = payload["shield_parent"]
    activity_type = _activity_type_from_payload(payload)
    if activity_type is not None:
        details["activity_type"] = activity_type
    if payload.get("execution_mode") == "local" or payload.get("local_activity") is True:
        details["execution_mode"] = "local"

    for key in (
        "workflow_type",
        "child_workflow_type",
        "parent_close_policy",
        "cancellation_policy",
        "timer_kind",
        "change_id",
        "condition_key",
        "condition_definition_fingerprint",
    ):
        value = payload.get(key)
        if isinstance(value, str) and value:
            details[key] = value
    entries = payload.get("entries")
    if isinstance(entries, Mapping):
        details["entries_identity"] = _memo_replay_identity(
            _decode_memo_history_map(entries, require_entries=True)
        )
    raw_parallel_path = payload.get("parallel_group_path")
    if (
        isinstance(raw_parallel_path, list)
        and raw_parallel_path
        and all(isinstance(entry, Mapping) for entry in raw_parallel_path)
    ):
        details["parallel_group_path"] = [dict(entry) for entry in raw_parallel_path]
    elif _parallel_group_entry(payload) is not None:
        details["parallel_group_path"] = [
            {
                key: payload[key]
                for key in (
                    "parallel_group_id",
                    "parallel_group_kind",
                    "parallel_group_base_sequence",
                    "parallel_group_size",
                    "parallel_group_index",
                )
            }
        ]
    return details


def _decode_memo_history_map(
    envelope: Mapping[str, Any],
    *,
    require_entries: bool,
) -> dict[str, Any]:
    """Decode the inline Avro map envelope persisted in MemoUpserted history."""
    if set(envelope) != {"codec", "blob"}:
        raise ValueError("MemoUpserted history requires exactly the public {codec, blob} payload envelope")
    decoded = serializer.decode_envelope(dict(envelope))
    if not isinstance(decoded, Mapping):
        raise ValueError("MemoUpserted Avro payload must decode to a string-keyed map")
    return _canonical_memo_entries(decoded, require_entries=require_entries)


def _is_resolved_step_event(
    event_type: str | None,
    payload: Mapping[str, Any],
    condition_wait_ids_by_sequence: Mapping[int, str] | None = None,
) -> bool:
    if event_type in (
        "CancellationScopeOpened",
        "ScopeCancellationRequested",
        "ActivityCompleted",
        "ActivityFailed",
        "ActivityTimedOut",
        "ActivityCancelled",
        "ChildRunCompleted",
        "ChildRunFailed",
        "ChildRunCancelled",
        "ChildRunTerminated",
        "SideEffectRecorded",
        "VersionMarkerRecorded",
        "MemoUpserted",
        "SearchAttributesUpserted",
        "ServiceCallCompleted",
        "ServiceCallFailed",
        "ServiceCallCancelled",
        "ExternalSignalDelivered",
        "ExternalSignalFailed",
    ):
        return True
    if event_type == "ServiceCallStarted":
        return payload.get("wait_for") == "accepted" or payload.get("operation_mode") == "async"
    if event_type == "TimerFired":
        return _internal_timeout_timer_kind(payload, condition_wait_ids_by_sequence) is None
    return False


def _command_history_shape(command: Any) -> str | None:
    if isinstance(command, _OpenCancellationScope):
        return "cancellation scope"
    if isinstance(command, RequestScopeCancellation):
        return "scope cancellation request"
    if isinstance(command, ScheduleActivity | RecordLocalActivity):
        return "activity"
    if isinstance(command, StartTimer):
        return "timer"
    if isinstance(command, StartChildWorkflow):
        return "child workflow"
    if isinstance(command, NexusServiceCall):
        return "service operation"
    if isinstance(command, SignalExternalWorkflow):
        return "external signal"
    if isinstance(command, RecordSideEffect):
        return "side effect"
    if isinstance(command, RecordVersionMarker):
        return "version marker"
    if isinstance(command, UpsertMemo):
        return "memo upsert"
    if isinstance(command, UpsertSearchAttributes):
        return "search attributes upsert"
    if isinstance(command, WaitCondition):
        return "condition wait"
    return None


def _command_diagnostic_shape(command: Any) -> str:
    shape = _command_history_shape(command) or type(command).__name__
    if isinstance(command, ScheduleActivity):
        return f"{shape}:{command.activity_type}"
    if isinstance(command, RecordLocalActivity):
        return f"{shape}:local:{command.activity_type}"
    if isinstance(command, StartChildWorkflow):
        return f"{shape}:{command.workflow_type}"
    if isinstance(command, NexusServiceCall):
        return f"{shape}:nexus:{command.endpoint_name}/{command.service_name}/{command.operation_name}"
    if isinstance(command, RecordVersionMarker):
        return f"{shape}:{command.change_id}"
    if isinstance(command, SignalExternalWorkflow):
        return f"{shape}:{command.workflow_id}/{command.signal_name}"
    return shape


RECORDED_COMMAND_DETAIL_MISMATCH = "recorded_command_detail_mismatch"


def _recorded_update_mismatch(recorded: _RecordedUpdate, cause: str) -> NonDeterministicReplayError:
    """A recorded successful update that replay no longer reproduces; this blocks replay."""
    return NonDeterministicReplayError(
        recorded.workflow_sequence,
        "a different update outcome",
        ["UpdateApplied", "UpdateCompleted"],
        detail=f"{RECORDED_COMMAND_DETAIL_MISMATCH}: {cause} for a recorded successful update.",
        reason=RECORDED_COMMAND_DETAIL_MISMATCH,
    )


def _recorded_signal_mismatch(signal: _ReceivedSignal) -> NonDeterministicReplayError:
    """A recorded signal application whose handler now raises; this blocks replay."""
    # Named by the SignalReceived row: the record of its application differs
    # by run (SignalApplied, ConditionWaitSatisfied or a cursor advance).
    return NonDeterministicReplayError(
        0,
        "a different signal application",
        ["SignalReceived"],
        detail=(
            f"{RECORDED_COMMAND_DETAIL_MISMATCH}: the signal handler no longer reproduces the recorded "
            "signal application."
        ),
        reason=RECORDED_COMMAND_DETAIL_MISMATCH,
        history_sequence=signal.history_sequence,
        recorded_signal_application=True,
    )


def _recorded_detail_mismatch(
    command: Any, step: _RecordedStep, argument_check: _argument_comparison.ArgumentCheck | None = None,
) -> str | None:
    if isinstance(command, SignalExternalWorkflow):
        recorded = step.details.get("external_signal")
        return command._recorded_mismatch(
            recorded if isinstance(recorded, Mapping) else None, step.workflow_sequence, argument_check,
        )
    if isinstance(command, NexusServiceCall):
        for key in ("endpoint_name", "service_name", "operation_name", "idempotency_key"):
            recorded = step.details.get(key)
            if recorded is not None and recorded != getattr(command, key):
                return f"nexus_{key}_changed: recorded service intent differs from the workflow command"
        recorded_target = step.details.get("target_namespace")
        if (
            command.target_namespace is not None and recorded_target is not None
            and recorded_target != command.target_namespace
        ):
            return "nexus_target_namespace_changed: recorded target differs from the workflow command"
        for key, current in (("operation_mode", command.mode), ("wait_for", command.wait_for)):
            recorded = step.details.get(key)
            if recorded is not None and current is not None and recorded != current:
                return f"nexus_{key}_changed: recorded waiting policy differs from the workflow command"
    if isinstance(command, StartTimer) or isinstance(command, RecordLocalActivity) and (
        command._cancellation_scope_id != "root"
    ):
        snapshot = step.details.get("cancellation_cleanup")
        proof = ({field: snapshot[field] for field in ("scope_id", "request_id", "delivery_history_event_id")}
                 if isinstance(snapshot, dict) else None)
        if proof != command._cancellation_cleanup:
            return "cancellation_scope_cleanup_changed: operation changed its original delivery or shielding"
    if isinstance(command, RequestScopeCancellation) and step.details.get("scope_id") != command.scope_id:
        return "cancellation_scope_request_changed: workflow requested a different scope's cancellation"
    if isinstance(command, _OpenCancellationScope) and (
        step.details.get("parent_scope_id") != command.parent_scope_id
        # Before 2.56.6 a scope opened inside a shield didn't say so. The recorded opening counts.
        or step.details.get("shield_parent") is not command.shield_parent
        and not (command.opened_in_shield and step.details.get("shield_parent") is False)
    ):
        return "cancellation_scope_opening_changed: original parent or shielding changed"
    if isinstance(command, (
        ScheduleActivity, RecordLocalActivity, StartTimer, StartChildWorkflow, WaitCondition,
    )) and (
        step.details.get("cancellation_scope_id", "root") != command._cancellation_scope_id
    ):
        return "cancellation_scope_membership_changed: operation changed its original scope"
    expected_parallel_path = getattr(command, "_parallel_group_path", None)
    recorded_parallel_path = step.details.get("parallel_group_path")
    if (
        expected_parallel_path is not None
        and recorded_parallel_path is not None
        and recorded_parallel_path != expected_parallel_path
    ):
        return (
            f"Recorded parallel_group_path {recorded_parallel_path!r}, but current workflow "
            f"yielded {expected_parallel_path!r}."
        )
    if isinstance(command, ScheduleActivity):
        if step.details.get("execution_mode") == "local":
            return "Recorded local activity cannot replay as a scheduled activity."
        recorded = step.details.get("activity_type")
        if isinstance(recorded, str) and recorded != command.activity_type:
            return (
                f"Recorded activity_type {recorded!r}, but current workflow "
                f"scheduled {command.activity_type!r}."
            )
        actual_policy = _canonical_activity_policy(command.cancellation_policy) or "try_cancel"
        recorded_policy = step.details.get("cancellation_policy", "try_cancel")
        if recorded_policy != actual_policy:
            return (
                f"activity_cancellation_policy_changed: recorded {recorded_policy!r}, "
                f"but current workflow requested {actual_policy!r}."
            )
    elif isinstance(command, RecordLocalActivity):
        if step.details.get("execution_mode") != "local":
            return "Recorded remote activity cannot replay as a local activity."
        recorded = step.details.get("activity_type")
        if isinstance(recorded, str) and recorded != command.activity_type:
            return (
                f"Recorded local activity_type {recorded!r}, but current workflow "
                f"requested {command.activity_type!r}."
            )
        actual_policy = command.cancellation_policy or "try_cancel"
        recorded_policy = step.details.get("cancellation_policy", "try_cancel")
        if recorded_policy != actual_policy:
            return (
                f"local_activity_cancellation_policy_changed: recorded {recorded_policy!r}, "
                f"but current workflow requested {actual_policy!r}."
            )
    elif isinstance(command, StartChildWorkflow):
        recorded = step.details.get("workflow_type") or step.details.get("child_workflow_type")
        if isinstance(recorded, str) and recorded != command.workflow_type:
            return (
                f"Recorded child workflow_type {recorded!r}, but current workflow "
                f"started {command.workflow_type!r}."
            )
        actual_policies = {
            "parent_close_policy": "abandon", "cancellation_policy": "abandon",
            **_canonical_child_policies({
                "parent_close_policy": command.parent_close_policy,
                "cancellation_policy": command.cancellation_policy,
            }),
        }
        for field, actual_policy in actual_policies.items():
            recorded_policy = step.details.get(field, "abandon")
            if recorded_policy != actual_policy:
                return (
                    f"child_workflow_policy_changed: recorded {field} {recorded_policy!r}, "
                    f"but current workflow requested {actual_policy!r}."
                )
        if _REQUESTED_CHILD_ID in step.details and step.details[_REQUESTED_CHILD_ID] != command.workflow_id:
            return (
                f"child_workflow_id_changed: recorded {_shown_child_id(step.details[_REQUESTED_CHILD_ID])}, "
                f"but current workflow requested {_shown_child_id(command.workflow_id)}."
            )
    elif isinstance(command, StartTimer):
        if "delay_seconds" in step.details and step.details["delay_seconds"] != command.delay_seconds:
            return (
                f"Recorded delay_seconds {step.details['delay_seconds']!r}, but current workflow "
                f"requested {command.delay_seconds!r}."
            )
    elif isinstance(command, RecordVersionMarker):
        recorded = step.details.get("change_id")
        if isinstance(recorded, str) and recorded != command.change_id:
            return (
                f"Recorded version change_id {recorded!r}, but current workflow "
                f"requested {command.change_id!r}."
            )
    elif isinstance(command, UpsertMemo):
        recorded = step.details.get("entries_identity")
        if isinstance(recorded, str) and recorded != _memo_replay_identity(command.entries):
            return "Recorded memo entries differ from the current workflow memo update."
    elif isinstance(command, UpsertSearchAttributes):
        if "search_attributes" not in step.details:
            return "search_attribute_update_missing: SearchAttributesUpserted history is missing its attributes."
        try:
            authored_attributes = _canonical_search_attributes(command.attributes, authored=True)
        except ValueError as exc:
            return f"search_attribute_value_mismatch: the current search attribute update is invalid: {exc}"
        try:
            recorded_attributes = _canonical_search_attributes(step.details["search_attributes"])
        except ValueError as exc:
            return f"search_attribute_value_mismatch: SearchAttributesUpserted history has invalid attributes: {exc}"
        if recorded_attributes != authored_attributes:
            return (
                "search_attribute_value_mismatch: Recorded search attributes differ from the current "
                "workflow search attribute update."
            )
        # Events recorded before attribute_types existed keep value-only
        # compatibility, as in Core's SearchAttributeReplayIdentity.
        if "search_attribute_types" in step.details:
            problem = _search_attribute_types_mismatch(step.details["search_attribute_types"], command.attributes)
            if problem is not None:
                return f"search_attribute_type_mismatch: {problem}."
    return None


def _optional_str(value: Any) -> str | None:
    return value if isinstance(value, str) and value != "" else None


_NEUTRAL_EXCEPTION_PAYLOAD_KEYS = (
    "type",
    "message",
    "code",
    "details",
    "details_payload_codec",
    "non_retryable",
)
_EXPLICIT_DIAGNOSTICS_KEYS = ("diagnostics", "runtime_diagnostics")


def _neutral_exception_payload(payload: Any) -> dict[str, Any] | None:
    if not isinstance(payload, Mapping):
        return None

    neutral = {key: payload[key] for key in _NEUTRAL_EXCEPTION_PAYLOAD_KEYS if key in payload}

    for key in _EXPLICIT_DIAGNOSTICS_KEYS:
        diagnostics = payload.get(key)
        if isinstance(diagnostics, Mapping):
            neutral[key] = dict(diagnostics)

    return neutral or None


def _activity_failure_causes(exception: Any) -> tuple[ActivityFailureCause, ...]:
    if not isinstance(exception, Mapping) or "causes" not in exception:
        return ()
    raw = exception["causes"]
    if not isinstance(raw, list) or not 1 <= len(raw) <= 8:
        raise ValueError("Recorded activity causes must contain one to eight entries")
    causes: list[ActivityFailureCause] = []
    try:
        for cause in raw:
            if not isinstance(cause, dict) or set(cause) != {"type", "message"}:
                raise ValueError("A recorded activity cause must contain type and message")
            failure_type, message = cause["type"], cause["message"]
            if not isinstance(failure_type, str) or not 1 <= len(failure_type.encode("utf-8")) <= 128:
                raise ValueError("A recorded activity cause type must contain 1 to 128 UTF-8 bytes")
            if not isinstance(message, str) or not 1 <= len(message.encode("utf-8")) <= 2_048:
                raise ValueError("A recorded activity cause message must contain 1 to 2,048 UTF-8 bytes")
            causes.append(ActivityFailureCause(failure_type, message))
    except UnicodeError as error:
        raise ValueError("Recorded activity causes must contain valid UTF-8 strings") from error
    if len(json.dumps(raw, ensure_ascii=False, separators=(",", ":")).encode("utf-8")) > 16_384:
        raise ValueError("Recorded activity causes exceed 16,384 encoded bytes")
    return tuple(causes)


def _activity_failed_from_payload(payload: Mapping[str, Any], *, event_type: str = "ActivityFailed") -> ActivityFailed:
    exception_payload = payload.get("exception")
    exception = dict(exception_payload) if isinstance(exception_payload, Mapping) else None
    exposed_exception = _neutral_exception_payload(exception_payload)
    activity_payload = payload.get("activity")
    activity = dict(activity_payload) if isinstance(activity_payload, Mapping) else None

    message = _optional_str(payload.get("message"))
    if message is None and exception is not None:
        message = _optional_str(exception.get("message"))
    if message is None:
        message = _optional_str(payload.get("closed_reason"))
    exception_type = _optional_str(payload.get("exception_type"))
    if exception_type is None and exception is not None:
        exception_type = _optional_str(exception.get("type"))
    exception_class = _optional_str(payload.get("exception_class"))
    if exception_class is None and exception is not None:
        exception_class = _optional_str(exception.get("class"))

    failed = ActivityFailed(
        message or "activity failed",
        activity_type=_activity_type_from_payload(payload),
        step_sequence=(
            payload["sequence"]
            if type(payload.get("sequence")) is int and payload["sequence"] > 0
            else None
        ),
        activity_execution_id=_optional_str(payload.get("activity_execution_id")),
        activity_attempt_id=_optional_str(payload.get("activity_attempt_id")),
        failure_id=_optional_str(payload.get("failure_id")),
        failure_category=_optional_str(payload.get("failure_category")),
        exception_type=exception_type,
        exception_class=exception_class,
        non_retryable=payload.get("non_retryable") is True,
        code=payload.get("code"),
        exception_payload=exposed_exception,
        activity=activity,
        failure_reason=_optional_str(payload.get("failure_reason")),
        causes=_activity_failure_causes(exception_payload) if event_type == "ActivityFailed" else (),
    )
    failed._event_exception_class = _optional_str(payload.get("exception_class"))
    failed._from_failed_event = event_type == "ActivityFailed"
    return failed


def _child_workflow_failed_from_payload(
    payload: Mapping[str, Any],
    event_type: str,
) -> ChildWorkflowFailed:
    exception_payload = payload.get("exception")
    exception = dict(exception_payload) if isinstance(exception_payload, Mapping) else None

    message = _optional_str(payload.get("message"))
    if message is None and exception is not None:
        message = _optional_str(exception.get("message"))

    exception_class = _optional_str(payload.get("exception_class"))
    if exception_class is None and exception is not None:
        exception_class = _optional_str(exception.get("class"))
    if exception_class is None:
        exception_class = _optional_str(payload.get("exception_type"))
    if exception_class is None and exception is not None:
        exception_class = _optional_str(exception.get("type"))

    child_workflow_run_id = _optional_str(payload.get("child_workflow_run_id"))
    child_workflow_type = _optional_str(payload.get("child_workflow_type"))

    if event_type == "ChildRunCancelled":
        return ChildWorkflowCancelled(
            message or "child workflow was cancelled",
            exception_class,
            child_workflow_run_id=child_workflow_run_id,
            child_workflow_type=child_workflow_type,
        )

    if event_type == "ChildRunTerminated":
        return ChildWorkflowTerminated(
            message or "child workflow was terminated",
            exception_class,
            child_workflow_run_id=child_workflow_run_id,
            child_workflow_type=child_workflow_type,
        )

    return ChildWorkflowFailed(
        message or "child workflow failed",
        exception_class,
        failure_kind="child_workflow",
        child_workflow_run_id=child_workflow_run_id,
        child_workflow_type=child_workflow_type,
    )


def _first_yield_failure(values: Iterable[Any]) -> ActivityFailed | ChildWorkflowFailed | None:
    for value in values:
        if isinstance(value, ActivityFailed):
            return value
        if isinstance(value, ChildWorkflowFailed):
            return value
    return None


def _selection_operation_cancelled(event: Mapping[str, Any], sequence: int) -> bool:
    """A ``SelectionOperationCancelled`` whose member range covers ``sequence``."""
    if _history_event_type(event) != "SelectionOperationCancelled":
        return False
    payload = event.get("payload")
    if not isinstance(payload, Mapping):
        return False
    base, size = payload.get("member_base_sequence"), payload.get("member_size")
    return type(base) is int and type(size) is int and base >= 1 and base <= sequence < base + size


def _assert_cancellation_scope_replay_supported(
    events: list[dict[str, Any]], *, allow_authoring: bool = False, allow_delivery: bool = False,
) -> None:
    """Refuse unqualified scope execution before constructing application code."""
    for event in events:
        unsupported = not allow_delivery and _history_event_type(event) in {
            "CancellationScopeRequested",
            "CancellationScopeDeliveryPrepared",
            "CancellationScopeDelivered",
            "CancellationScopeRequestConflicted",
        }
        unsupported = unsupported or (_history_event_type(event) == "CancellationScopeOpened" and not allow_authoring)
        payload = event.get("payload")
        if isinstance(payload, Mapping):
            for container in (payload, *(payload.get(name) for name in ("activity", "timer", "child_workflow"))):
                if isinstance(container, Mapping) and "cancellation_scope_id" in container:
                    unsupported = unsupported or (container["cancellation_scope_id"] != "root" and not allow_authoring)
        if unsupported:
            raise LocalActivityExecutionAborted(
                "cancellation_scope_execution_not_supported: Python worker cannot replay scoped cancellation history",
            )


@replay_clock.isolated
@_signal_view.choose_view
@_condition_reading.choose_delivery
@_condition_reading.choose_reading
def _replay_state(
    workflow_cls: type,
    history_events: Iterable[dict[str, Any]],
    start_input: list[Any],
    *,
    workflow_id: str | None = None,
    run_id: str = "",
    workflow_command_id: str | None = None,
    payload_codec: str | None = None,
    external_storage: ExternalStorageDriver | None = None,
    external_storage_cache: ExternalPayloadCache | None = None,
    payload_protection: NamespacePayloadProtection | None = None,
    cancel_requested: bool = False,
    cancellation_request: Mapping[str, Any] | None = None,
    local_activity_executor: Callable[[RecordLocalActivity], Any] | None = None,
    prepare_local_activities: bool = False,
    prepare_local_activity_groups: bool = False,
    local_activity_cancellation_policies: tuple[str, ...] = (),
    stop_at_uncommitted_cancellation: bool = False,
    reconstruction_only: bool = False,
    allow_cancellation_scope_authoring: bool = False,
    allow_cancellation_scope_delivery: bool = False,
    cancellation_scope_capability: CancellationScopeCapability | None = None,
    parallel_group_policies: tuple[str, ...] = (),
    record_parallel_failure_order: bool = False,
    allow_continue_as_new_target_build: bool = False,
    allow_ordered_condition_inputs: bool = False,
    allow_condition_deadlines: bool = False,
    author_ordered_condition_inputs: bool = False,
    pending_condition_input: tuple[int | None] | None = None,
    replay_clock_entry: Mapping[str, Any] | None = None,
    replay_clock_attested: bool = True,
    condition_resolution_task: Mapping[str, Any] | None = None,
    tracked_turns: WorkflowTurnReplay | None = None,
    staged_patch_ids: frozenset[str] = frozenset(),
    service_operations_supported: bool = True,
    history_budget_task: Mapping[str, Any] | None = None,
    condition_reading: _condition_reading.ConditionReading | None = None,
    passed_local_activity: bool = False,
    signals_by_lease: bool = True,
    argument_check: _argument_comparison.ArgumentCheck | None = None,
    read_open_conditions: bool = False,
) -> _ReplayState:
    if argument_check is not None:
        argument_check.start()
    _validate_workflow_entrypoint(workflow_cls)
    _workflow_handler_registries(workflow_cls)
    if allow_cancellation_scope_delivery and not allow_cancellation_scope_authoring:
        raise LocalActivityExecutionAborted("scope delivery requires canonical scope authoring")
    if prepare_local_activity_groups and not prepare_local_activities:
        raise LocalActivityExecutionAborted("prepared groups require prepared local activity admission")
    if payload_codec is not None and payload_codec != serializer.AVRO_CODEC:
        try:
            serializer.decode("", codec=payload_codec)
        except ValueError as exception:
            raise WorkflowPayloadDecodeError(
                str(exception),
                workflow_id=workflow_id,
                run_id=run_id or None,
                codec=payload_codec,
                exception_type=type(exception).__name__,
            ) from exception

    # Retained metadata still requires a qualified consumer when its event is
    # excluded from semantic outcomes, including run-close settlements.
    retained_events = list(history_events)
    for event in retained_events:
        if _history_event_type(event) in ("ActivityFailed", "ActivityRetryScheduled"):
            payload = event.get("payload")
            if isinstance(payload, Mapping):
                _activity_failure_causes(payload.get("exception"))
    if tracked_turns is not None:
        tracked_turns.check_events(retained_events)
    elif any(_history_event_type(event) == _behavior_flags.ACTIVATION_EVENT for event in retained_events):
        # An activation is bound to its logical turn; without the recorded
        # turns no reader can tell which turns it governs (sdk-python#516).
        raise NonDeterministicReplayError(
            0, "recorded workflow turns", [_behavior_flags.ACTIVATION_EVENT],
            detail="SDK behavior flag history requires recorded workflow turns",
        )
    recorded_continuation, recorded_build_transition = _recorded_continuation(retained_events)
    can_author_target = (
        allow_continue_as_new_target_build or recorded_continuation is not None or reconstruction_only
    )
    recorded_group_policies = _read_parallel_group_policies(retained_events, parallel_group_policies)
    # A run-close cancellation never resolves a select() member, never fails
    # an all() group and never supplies replay time: the workflow had closed
    # past it. Every history reader below sees the activity as still open.
    events = [event for event in retained_events if not _settled_at_close(event)]
    # A condition that a selection opened again stays the member the workflow
    # wrote. Its later openings took sequences that no authored step has.
    # The Server lists them in a scope's cancellation, whose records are
    # therefore read from the rows as they are.
    physical_events = events
    events, reopened_members = _reopened_member.read(events)
    # Scope requests an update handler made are not workflow code's steps,
    # and its authored sequence skips them (sdk-python#548).
    update_requests = update_scope_requests(events)
    ordered_condition_history = _condition_input_order.read(events)
    if len(events) != len(retained_events):
        recorded_group_policies = _read_parallel_group_policies(events, parallel_group_policies)
    # A malformed delivery span refuses replay before any history parser can
    # read it more permissively.
    _assert_delivery_spans(events)
    _assert_cancellation_scope_replay_supported(
        events, allow_authoring=allow_cancellation_scope_authoring, allow_delivery=allow_cancellation_scope_delivery,
    )
    try:
        scope_history = (
            CancellationScopeHistory.read(physical_events, run_id) if allow_cancellation_scope_authoring
            else CancellationScopeHistory({}, {})
        )
    except ValueError as error:
        raise LocalActivityExecutionAborted(str(error)) from error
    cancellation = read_cancellation_history(
        events, run_id=run_id, observation=cancellation_request, passed_local_activity=passed_local_activity,
    )
    if (allow_cancellation_scope_authoring and cancellation.request is not None
        and not allow_cancellation_scope_delivery):
        raise LocalActivityExecutionAborted(
            "cancellation_scope_execution_not_supported: candidate authoring lacks scope delivery",
        )
    cancellation_consumed = False
    cancellation_intent: CancellationDelivery | None = None
    condition_resolution_offer = _condition_resolution_clock.offer(condition_resolution_task)
    # The physical wait this task confirms satisfied (server#1424).
    condition_resolution_confirmation: str | None = None
    scope_intent: CancellationScopeDeliveryIntent | None = None
    consumed_scope_deliveries: set[int] = set()
    # Each scope a consumed delivery reached, with that delivery's history index.
    scope_delivery_indexes: dict[str, int] = {}
    workflow_id = workflow_id or _workflow_id_from_history(events)
    try:
        committed_scopes = (
            CommittedCancellationScopeHistory.read(physical_events, run_id, workflow_id or "", scope_history)
            if allow_cancellation_scope_delivery else CommittedCancellationScopeHistory({}, {}, {})
        )
    except (ValueError, TypeError, KeyError) as error:
        raise LocalActivityExecutionAborted(str(error)) from error
    scope_states: dict[str, dict[str, tuple[ScopedCancellationContext, datetime]]] = {}
    for prepared in committed_scopes.preparations.values():
        if prepared.boundary.call_kind == "local_activity":
            raise LocalActivityExecutionAborted(
                "cancellation_scope_execution_not_supported: scope local callbacks "
                "require their qualified replay consumers",
            )
        try:
            scope_states[prepared.context.scope_id] = committed_scopes.scope_states_for_boundary(prepared)
        except (ValueError, TypeError, KeyError) as error:
            raise LocalActivityExecutionAborted(str(error)) from error
        for event in events[:events.index(prepared.event)]:
            member = event.get("payload") or {}
            sequence = _workflow_sequence(member)
            if (_history_event_type(event) == "ActivityScheduled"
                and sequence is not None
                and scope_history.memberships.get(sequence, "root") in scope_states[prepared.context.scope_id]
                and (member.get("local_activity") is True or member.get("execution_mode") == "local")):
                raise LocalActivityExecutionAborted(
                    "cancellation_scope_execution_not_supported: subtree local callbacks "
                    "require their qualified replay consumer",
                )
        if prepared.boundary.call_kind == "parallel":
            for event in events[:events.index(prepared.event)]:
                member = event.get("payload") or {}
                sequence = _workflow_sequence(member)
                if sequence is None or not prepared.boundary.interrupts(sequence):
                    continue
                if (_history_event_type(event) == "SignalWaitOpened"
                    or _history_event_type(event) == "ActivityScheduled" and (
                        member.get("local_activity") is True or member.get("execution_mode") == "local"
                    )):
                    raise LocalActivityExecutionAborted(
                        "cancellation_scope_execution_not_supported: group contains an unqualified member",
                    )
    delivered_scopes: set[str] = set()
    for delivery in committed_scopes.deliveries.values():
        states = scope_states[delivery.context.scope_id]
        if delivered_scopes.intersection(states):
            raise LocalActivityExecutionAborted(
                "cancellation_scope_execution_not_supported: overlapping subtree deliveries "
                "require their qualified replay consumer",
            )
        delivered_scopes.update(states)
    authored_sequence = 1
    current_call_sequence = 1
    workflow_id = workflow_id or _workflow_id_from_history(events)
    event_types_by_sequence: dict[int, list[str]] = {}
    details_by_sequence: dict[int, dict[str, Any]] = {}
    child_policies_by_sequence: dict[int, dict[str, str]] = {}
    activity_policies_by_sequence: dict[int, str] = {}
    resolved_sequences: set[int] = set()
    condition_wait_ids_by_sequence: dict[int, str] = {}
    selected_condition_wait_ids_by_sequence: dict[int, str] = {}
    command_kinds_by_sequence: dict[int, frozenset[str]] = {}
    search_attribute_sequences: set[int] = set()
    upsert_sequences: set[int] = set()
    delivery_ranges: list[range] = []
    # Where the workflow's own durable work first appears, by sequence, and
    # where it first closed the run. An absent-policy all-group uses these to
    # tell whether the workflow moved on before every member settled.
    first_command_index_by_sequence: dict[int, int] = {}
    authored_close_index: int | None = None
    for event_index, event in enumerate(events):
        event_type = _history_event_type(event)
        payload = event.get("payload") or {}
        sequence = _workflow_sequence(payload) if isinstance(payload, Mapping) else None
        if sequence is not None and event_type in _DURABLE_COMMAND_KINDS:
            first_command_index_by_sequence.setdefault(sequence, event_index)
        if authored_close_index is None and event_type in (
            "WorkflowCompleted", "WorkflowFailed", "WorkflowContinuedAsNew",
        ):
            authored_close_index = event_index

    for event in events:
        event_type = _history_event_type(event)
        payload = event.get("payload") or {}
        if not isinstance(payload, Mapping):
            payload = {}
        sequence = _workflow_sequence(payload)
        if event_type == "SearchAttributesUpserted":
            # Never bind an upsert to a guessed step.
            sequence_problem = _durable_command_sequence_problem(payload)
            if sequence_problem is not None:
                raise NonDeterministicReplayError(
                    len(event_types_by_sequence) + 1,
                    "search attributes upsert with its workflow sequence",
                    ["SearchAttributesUpserted"],
                    detail=f"{sequence_problem}: SearchAttributesUpserted history needs a positive integer "
                    "workflow sequence.",
                )
        if sequence is None:
            continue
        if event_type == "SearchAttributesUpserted":
            if sequence in search_attribute_sequences:
                raise NonDeterministicReplayError(
                    sequence,
                    "one SearchAttributesUpserted event",
                    ["SearchAttributesUpserted", "SearchAttributesUpserted"],
                    detail="duplicate_search_attribute_update: a workflow sequence records two search "
                    "attribute updates.",
                )
            search_attribute_sequences.add(sequence)
        command_kind = _DURABLE_COMMAND_KINDS.get(event_type or "")
        if command_kind is not None:
            claimed = _durable_command_claimed_range(event_type, payload, sequence)
            # A delivery span claims its whole range; an upsert anywhere inside
            # it collides, whichever of the two was recorded first.
            if command_kind in _UPSERT_COMMAND_KINDS:
                inside = next((sequence for delivery in delivery_ranges if sequence in delivery), None)
            elif command_kind == "cancellation_delivery":
                inside = next((upsert for upsert in sorted(upsert_sequences) if upsert in claimed), None)
            else:
                inside = None
            if inside is not None:
                raise NonDeterministicReplayError(
                    inside,
                    "one durable command per workflow sequence",
                    [*event_types_by_sequence.get(inside, []), event_type or "<unknown>"],
                    detail=f"durable_command_sequence_collision: {event_type} and an upsert claim workflow "
                    f"sequence {inside} inside a cancellation delivery span.",
                )
            kinds = command_kinds_by_sequence.get(sequence, frozenset()) | {command_kind}
            if not _durable_command_kinds_compatible(kinds):
                raise NonDeterministicReplayError(
                    sequence,
                    "one durable command per workflow sequence",
                    [*event_types_by_sequence.get(sequence, []), event_type or "<unknown>"],
                    detail=f"durable_command_sequence_collision: {event_type} claims a workflow sequence "
                    f"already recorded by a {', '.join(sorted(kinds - {command_kind}))} command.",
                )
            command_kinds_by_sequence[sequence] = kinds
            if command_kind in _UPSERT_COMMAND_KINDS:
                upsert_sequences.add(sequence)
            elif command_kind == "cancellation_delivery":
                delivery_ranges.append(claimed)
        if event_type is not None:
            event_types_by_sequence.setdefault(sequence, []).append(event_type)
        try:
            recorded_details = _recorded_step_details(payload)
        except (TypeError, ValueError):
            # The sequence-specific history parser below turns malformed memo
            # envelopes into the public non-determinism diagnostic.
            recorded_details = {}
        details_by_sequence.setdefault(sequence, {}).update(recorded_details)
        if event_type in (
            "ActivityScheduled", "ActivityStarted", "ActivityCompleted",
            "ActivityFailed", "ActivityTimedOut", "ActivityCancelled",
        ):
            policy = activity_policies_by_sequence.get(sequence)
            snapshot = payload.get("activity")
            for source in (payload, snapshot if isinstance(snapshot, Mapping) else {}):
                if "cancellation_policy" not in source:
                    continue
                incoming = source["cancellation_policy"]
                if not isinstance(incoming, str) or incoming not in tuple(item.value for item in CancellationPolicy):
                    raise NonDeterministicReplayError(
                        sequence, "activity", [event_type],
                        detail="invalid_activity_cancellation_policy_history: expected a supported policy.",
                    )
                if policy is not None and policy != incoming:
                    raise NonDeterministicReplayError(
                        sequence, "activity", [event_type],
                        detail="activity_cancellation_policy_history_conflict: policy changed between events.",
                    )
                policy = incoming
            activity_policies_by_sequence[sequence] = policy or "try_cancel"
            details_by_sequence[sequence]["cancellation_policy"] = activity_policies_by_sequence[sequence]
        if event_type in (
            "ChildWorkflowScheduled", "ChildRunStarted", "ChildRunCompleted",
            "ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated",
        ):
            try:
                incoming_policies = _canonical_child_policies(payload)
            except ValueError as error:
                raise NonDeterministicReplayError(
                    sequence, "child workflow", [event_type],
                    detail=f"invalid_child_workflow_policy_history: {error}",
                ) from error
            previous_policies = child_policies_by_sequence.get(sequence)
            for field, value in incoming_policies.items():
                if previous_policies is not None and previous_policies[field] != value:
                    raise NonDeterministicReplayError(
                        sequence, "child workflow", [event_type],
                        detail=f"child_workflow_policy_history_conflict: {field} changed between history events.",
                    )
            child_policies_by_sequence[sequence] = {
                "parent_close_policy": "abandon", "cancellation_policy": "abandon",
                **(previous_policies or {}), **incoming_policies,
            }
            details_by_sequence[sequence].update(child_policies_by_sequence[sequence])
        if event_type == "ChildWorkflowScheduled":
            # Native records the explicit child ID only on the schedule
            # (sdk-python#600); without one the Server assigned the ID.
            requested_child_id = payload.get("requested_child_id")
            if requested_child_id is not None and (
                not isinstance(requested_child_id, str) or requested_child_id == ""
            ):
                raise NonDeterministicReplayError(
                    sequence, "child workflow", [event_type],
                    detail="invalid_child_workflow_id_history: requested_child_id must be a non-empty string.",
                )
            details_by_sequence[sequence][_REQUESTED_CHILD_ID] = requested_child_id
        if event_type == "ExternalSignalRequested":
            # Only the request names the intended target run; a resolution
            # names the run that received or refused it.
            details_by_sequence[sequence]["external_signal"] = {
                "workflow_id": payload.get("target_workflow_instance_id"),
                "run_id": payload.get("target_workflow_run_id"),
                "signal_name": payload.get("signal_name"),
                "arguments": payload.get("arguments"),
                "payload_codec": payload.get("payload_codec"),
            }
        if event_type == "ConditionWaitOpened":
            wait_id = payload.get("condition_wait_id")
            if isinstance(wait_id, str) and wait_id:
                condition_wait_ids_by_sequence[sequence] = wait_id
                if _selection_group_metadata(payload) is not None:
                    selected_condition_wait_ids_by_sequence[sequence] = wait_id

    if _has_metadata_poor_timer_schedule(events):
        condition_wait_ids_by_sequence.update(
            _legacy_condition_timeout_timer_sequence_aliases(
                events,
                condition_wait_ids_by_sequence,
            )
        )

    for event in events:
        event_type = _history_event_type(event)
        payload = event.get("payload") or {}
        if not isinstance(payload, Mapping):
            payload = {}
        sequence = _workflow_sequence(payload)
        if sequence is not None and _is_resolved_step_event(
            event_type,
            payload,
            condition_wait_ids_by_sequence,
        ):
            resolved_sequences.add(sequence)

    # The latest recorded time in this history: when a re-driven wait reopens.
    history_time = max(
        (time for time in (_history_event_time(ev) for ev in events) if time is not None), default=None,
    )
    workflow_start_time: datetime | None = None
    replay_clock_error = "Workflow replay clock unavailable: missing WorkflowStarted persisted start time"
    for ev in events:
        etype = _history_event_type(ev)
        if etype == "WorkflowStarted":
            start_payload = ev.get("payload")
            if not isinstance(start_payload, Mapping):
                start_payload = {}
            if "timestamp" in start_payload:
                ts, clock_source = start_payload["timestamp"], "payload.timestamp"
            else:
                # History pages expose the recorded event time as timestamp.
                clock_source = "timestamp" if "recorded_at" not in ev and "timestamp" in ev else "recorded_at"
                ts = ev.get(clock_source)
            # A redriven run replays from the failed run's start time, as Core does.
            if start_payload.get("recovery_kind") == "redrive" and "replayed_started_at" in start_payload:
                ts = start_payload.get("replayed_started_at")
                clock_source = "payload.replayed_started_at"
            replay_clock_error = f"Workflow replay clock unavailable: invalid or missing WorkflowStarted.{clock_source}"
            if isinstance(ts, str):
                with contextlib.suppress(ValueError):
                    parsed_time = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                    if parsed_time.tzinfo is not None and parsed_time.utcoffset() is not None:
                        workflow_start_time = parsed_time
            break

    for sequence, membership in scope_history.memberships.items():
        details_by_sequence.setdefault(sequence, {})["cancellation_scope_id"] = membership

    instance = workflow_cls()
    ctx = WorkflowContext(
        workflow_id=workflow_id or "",
        run_id=run_id,
        current_time=workflow_start_time,
        external_storage=external_storage,
        external_storage_cache=external_storage_cache,
        workflow_command_id=workflow_command_id,
        cancel_requested=cancel_requested,
        allow_cancellation_scope_authoring=allow_cancellation_scope_authoring,
        _allow_wall_clock=not events,
        _protected_payloads=payload_protection is not None,
        allow_continue_as_new_target_build=can_author_target,
    )
    ctx._replay_clock_error = replay_clock_error if workflow_start_time is None else None
    ctx._cancellation_scope_capability = (
        cancellation_scope_capability if allow_cancellation_scope_authoring else None
    )
    ctx._schedule_origin = _schedule_origin(events)
    ctx._task_history_budget = HistoryBudget._from_task(history_budget_task or {}, events)
    if tracked_turns is not None:
        ctx._behavior_flag = tracked_turns.behavior_flag
    ctx._business_clock = replay_clock.BusinessReplayClock(
        events, workflow_id or "", run_id, sequence_claim=_workflow_sequence,
        entry=replay_clock.entry_instant(replay_clock_entry, run_id),
    )
    # Server sends a query or validation task's replay_clock key whenever it
    # can (server#1338): an object, or null when no start is provable. A
    # missing key leaves the workflow task's entry value unknown, so an entry
    # read must fail the rebuild, not diverge. An object this SDK rejects was
    # rejected on the workflow task too, so it attests no carrier, like null.
    ctx._business_clock.entry_unattested = reconstruction_only and not replay_clock_attested
    lifetime = _ReplayLifetime(ctx.logger)

    def _set_replaying(replaying: bool) -> None:
        ctx.logger._set_replaying(replaying or reconstruction_only)

    def _decode_received_signal_args(
        event: Mapping[str, Any], signal_name: str, received: _ReceivedSignal | None,
    ) -> list[Any]:
        """Decode a ``SignalReceived`` row's arguments, or fault the workflow task.

        Recorded signal arguments that this worker cannot read, including a
        payload codec it does not support, are a worker incompatibility: the
        workflow task faults with ``payload_type_mismatch`` at the row's history
        sequence and the run waits for a compatible worker.
        """
        try:
            return _decode_receiver_args(
                event,
                receiver_kind="signal",
                receiver_name=signal_name,
                workflow_id=workflow_id,
                run_id=run_id,
                payload_codec=payload_codec,
                external_storage=external_storage,
                external_storage_cache=external_storage_cache,
                payload_protection=payload_protection,
            )
        except WorkflowPayloadDecodeError as error:
            history_sequence = received.history_sequence if received is not None else _history_row_sequence(event)
            workflow_sequence = received.workflow_sequence if received is not None else None
            raise PayloadTypeMismatch(
                workflow_sequence or 0, history_sequence, error, recorded="signal_arguments",
            ) from error

    # Continue-as-new cursor checkpoints describe instance state that predates
    # this run. Seed them before the workflow opens its first stream wait so
    # both the durable wait key and worker acknowledgement use the global
    # position rather than restarting at zero.
    for event in events:
        if _history_event_type(event) != "SignalReceived":
            continue
        payload = event.get("payload") or {}
        if not isinstance(payload, Mapping) or payload.get("signal_name") != MESSAGE_STREAM_SIGNAL:
            continue
        arguments = _decode_received_signal_args(event, MESSAGE_STREAM_SIGNAL, None)
        if (
            len(arguments) == 1
            and isinstance(arguments[0], Mapping)
            and arguments[0].get("schema") == MESSAGE_STREAM_CURSOR_SCHEMA
        ):
            ctx._accept_message_stream(arguments)

    held_conditions: list[int] = []

    def _state(
        commands: list[Command], prepared_local_activity: PreparedLocalActivityCall | None = None,
        prepared_local_activity_group: PreparedLocalActivityGroup | None = None,
        cancellation_scope_opening: CancellationScopeOpening | None = None,
    ) -> _ReplayState:
        if open_losers and not (
                commands and isinstance(commands[-1], CompleteWorkflow | FailWorkflow | ContinueAsNew)
                or prepared_local_activity or prepared_local_activity_group or cancellation_scope_opening
                or cancellation_intent or scope_intent or reconstruction_only):
            commands = [*commands, *_open_loser_again(commands)]
        if reconstruction_only and commands and isinstance(commands[0], FailWorkflow):
            ctx._recorded_steps_left = _next_unconsumed_recorded_step() is not None
        if tracked_turns is not None:
            if reconstruction_only:
                tracked_turns.require_committed_inputs()
            elif (commands or prepared_local_activity or prepared_local_activity_group
                    or cancellation_scope_opening or cancellation_intent or scope_intent):
                tracked_turns.require_live_turn()
        if prepared_local_activity is not None:
            prepared_local_activity = _snapshot_local_call(prepared_local_activity)
        if prepared_local_activity_group is not None:
            prepared_local_activity_group = replace(
                prepared_local_activity_group,
                commands=tuple(_snapshot_command(command) for command in prepared_local_activity_group.commands),
                calls=tuple(_snapshot_local_call(call) for call in prepared_local_activity_group.calls),
            )
        outcome = ReplayOutcome(
            commands=[_snapshot_command(command) for command in commands],
            cancellation_delivery=cancellation_intent,
            prepared_local_activity=prepared_local_activity,
            prepared_local_activity_group=prepared_local_activity_group,
            cancellation_scope_opening=cancellation_scope_opening,
            cancellation_scope_delivery=scope_intent,
            condition_wait_resolution_clock_wait_id=condition_resolution_confirmation,
            message_stream_cursors=[
                {"stream_name": name, "through_position": position}
                for name, position in sorted(ctx._message_stream_cursors.items())
            ],
            message_stream_waits=[
                {"stream_name": name, "after_position": position}
                for name, position in sorted(ctx._message_stream_waits.items())
            ],
        )
        outcome._lifetime = lifetime
        return _ReplayState(
            outcome=outcome, instance=instance, context=ctx, held_conditions=tuple(held_conditions),
        )

    resolved_results: list[Any] = []
    recorded_steps: list[_RecordedStep] = []

    def _decode_recorded_result(event: Mapping[str, Any], boundary: BoundaryKind) -> Any:
        """Decode a recorded activity, child or side-effect result, or fault the workflow task.

        A recorded result this worker cannot decode, including an external
        object whose bytes no longer match the recorded reference, is a
        worker or storage incompatibility: the workflow task faults with
        ``payload_type_mismatch`` at the row's history sequence before any
        workflow code runs, and the run waits for a compatible worker or the
        restored object (durable-workflow/.github#534).
        """
        payload = event.get("payload") or {}
        try:
            return _decode_history_result(
                payload,
                payload_codec,
                external_storage=external_storage,
                external_storage_cache=external_storage_cache,
                protection=payload_protection.bind(boundary) if payload_protection else None,
            )
        except AvroNotInstalledError:
            raise
        except Exception as error:
            sequence = _workflow_sequence(payload) if isinstance(payload, Mapping) else None
            raise PayloadTypeMismatch(sequence or 0, _history_row_sequence(event), error) from error

    def _bind_result(
        command: Any, value: Any, workflow_sequence: int, *, history_index: int | None = None,
    ) -> Any:
        """Bind a recorded result to its declared type, or fault the workflow task.

        A mismatch is never delivered to workflow code (sdk-python#421).
        ``history_index`` names the recorded result row when the caller has it
        (selection terminal rows are not in ``recorded_steps``).
        """
        try:
            return _typed_activity_result(command, value)
        except TypedValueError as error:
            index = history_index
            if index is None:
                for recorded in reversed(recorded_steps):
                    if recorded.workflow_sequence == workflow_sequence and recorded.history_index is not None:
                        index = recorded.history_index
                        break
            history_sequence: int | None = None
            if index is not None:
                candidate = events[index].get("sequence")
                # Only a valid signed 64-bit history sequence is reported.
                if type(candidate) is int and 0 < candidate <= 2**63 - 1:
                    history_sequence = candidate
            raise PayloadTypeMismatch(workflow_sequence, history_sequence, error) from error
    resolved_parallel_members: list[_ParallelGroupMember | None] = []
    recorded_wait_steps: list[_RecordedStep] = []
    recorded_pending_steps: list[_RecordedStep] = []
    pending_sequences_added: set[int] = set()
    memo_sequences_added: set[int] = set()
    # External receivers normally apply by resolved-result cursor. Receivers
    # observed while a condition wait is open are pinned to that wait so
    # sequential signal-driven waits do not collapse to the same cursor.
    #
    # Each receiver records the ordinary-result and selection-marker cursors at
    # its history position. Replay applies it only after the generator consumes
    # every preceding boundary, preserving interleaving with selected winners.
    pending_receivers: list[_PendingReceiver] = []
    # Ordered ``ConditionWaitOpened`` payloads, used by ``WaitCondition`` yields
    # to match against their corresponding opened wait in history
    # (Nth yield ↔ Nth opened).
    wait_opened: list[dict[str, Any]] = []
    # The recorded time of each ``wait_opened`` row, or None when history
    # carries no parseable time. A reopened wait keeps its first open's deadline.
    wait_opened_times: list[datetime | None] = []
    # The history index of each ``wait_opened`` row.
    wait_opened_event_indexes: list[int] = []
    # Map condition_wait_id → resolution: 'satisfied' (from ConditionWaitSatisfied
    # in history, future server-recorded) or 'timed_out' (from a matching
    # condition_timeout TimerFired event).
    wait_resolutions: dict[str, str] = {}
    # Event index of the terminal history row for each physical condition wait.
    # Receiver replay uses this exact boundary so interleaved input is applied
    # in durable order without leaking input recorded after the terminal row.
    condition_wait_terminal_indexes: dict[str, int] = {}
    condition_wait_opened_indexes: dict[str, int] = {}
    # Selection members are bound by their durable sequence instead of being
    # inserted into the ordinary completion-order cursor. This is what lets a
    # loser complete before or after unrelated successor work without changing
    # replay binding.
    selection_resolutions: dict[int, Any] = {}
    selection_resolution_indexes: dict[int, int] = {}
    selection_steps: dict[int, list[_RecordedStep]] = {}
    selection_payloads: dict[int, list[dict[str, Any]]] = {}
    selection_opening_payloads: dict[int, dict[str, Any]] = {}
    selection_condition_terminal_payloads: dict[int, list[dict[str, Any]]] = {}
    selection_condition_sequences: dict[str, int] = {}
    selection_markers: list[tuple[dict[str, Any], int]] = []
    selection_marker_cursor = 0
    consumed_selection_sequences: set[int] = set()
    cancelled_selection_members: dict[tuple[str, int], dict[str, Any]] = {}
    cancelled_selection_indexes: dict[tuple[str, int], int] = {}
    validated_selection_cancellations: set[tuple[str, int]] = set()
    authored_selection_handles: dict[int, DurableOperationHandle] = {}
    # Condition waits that lost their selection and are not in receipt order.
    open_losers: dict[str, WaitCondition] = {}

    def _append_resolved_result(value: Any, shape: str, event: Mapping[str, Any]) -> None:
        payload = event.get("payload") or {}
        if not isinstance(payload, Mapping):
            payload = {}
        fallback_sequence = len(recorded_steps) + 1
        workflow_sequence = _workflow_sequence(payload) or fallback_sequence
        event_type = _history_event_type(event)
        event_types = list(event_types_by_sequence.get(workflow_sequence, []))
        if not event_types and event_type is not None:
            event_types = [event_type]
        if not event_types:
            event_types = ["<unknown>"]
        details = dict(details_by_sequence.get(workflow_sequence, {}))
        details.update(_recorded_step_details(payload))
        step = _RecordedStep(
            workflow_sequence=workflow_sequence,
            shape=shape,
            event_types=event_types,
            details=details,
            history_index=event_index,
        )
        # PHP Server can record ActivityCancelled without the selection path.
        # The durable opening still binds its sequence to the selected group.
        if _selection_group_metadata(payload) is not None or (
            event_type == "ActivityCancelled" and workflow_sequence in selection_opening_payloads
        ):
            selection_resolutions[workflow_sequence] = value
            selection_resolution_indexes[workflow_sequence] = event_index
            _append_selection_step(shape, event, fallback_sequence=workflow_sequence)
            return
        resolved_results.append(value)
        resolved_parallel_members.append(
            None if any(frame.get("parallel_group_policy") is not None
                        for frame in (payload.get("parallel_group_path") or []) if isinstance(frame, Mapping))
            or payload.get("parallel_group_policy") is not None else _parallel_group_member(payload)
        )
        recorded_steps.append(step)

    def _recorded_step(
        shape: str,
        event: Mapping[str, Any],
        *,
        include_sequence_details: bool = True,
    ) -> _RecordedStep:
        payload = event.get("payload") or {}
        if not isinstance(payload, Mapping):
            payload = {}
        fallback_sequence = len(recorded_steps) + len(recorded_wait_steps) + 1
        workflow_sequence = _workflow_sequence(payload) or fallback_sequence
        event_type = _history_event_type(event)
        event_types = list(event_types_by_sequence.get(workflow_sequence, []))
        if not event_types and event_type is not None:
            event_types = [event_type]
        if not event_types:
            event_types = ["<unknown>"]
        sequence_details = details_by_sequence.get(workflow_sequence, {})
        details = dict(sequence_details) if include_sequence_details else {}
        # Native records a member's scope on its admission only. A selection
        # member's resolution keeps that membership.
        if "cancellation_scope_id" in sequence_details:
            details["cancellation_scope_id"] = sequence_details["cancellation_scope_id"]
        details.update(_recorded_step_details(payload))
        if shape == "child workflow":
            details.update(child_policies_by_sequence.get(workflow_sequence, {}))
        if shape == "activity":
            details["cancellation_policy"] = activity_policies_by_sequence.get(workflow_sequence, "try_cancel")
        return _RecordedStep(
            workflow_sequence=workflow_sequence,
            shape=shape,
            event_types=event_types,
            details=details,
            history_index=event_index,
        )

    def _append_selection_step(
        shape: str,
        event: Mapping[str, Any],
        *,
        fallback_sequence: int | None = None,
        opening: bool = False,
    ) -> int | None:
        payload = event.get("payload") or {}
        if not isinstance(payload, Mapping):
            payload = {}
        workflow_sequence = _workflow_sequence(payload) or fallback_sequence
        if workflow_sequence is None:
            return None
        selection_steps.setdefault(workflow_sequence, []).append(
            _recorded_step(shape, event, include_sequence_details=False)
        )
        copied_payload = dict(payload)
        selection_payloads.setdefault(workflow_sequence, []).append(copied_payload)
        if opening:
            selection_opening_payloads.setdefault(workflow_sequence, copied_payload)
        return workflow_sequence

    def _append_pending_step(
        shape: str,
        event: Mapping[str, Any],
        *,
        selection_opening: bool = False,
    ) -> None:
        payload = event.get("payload") or {}
        if not isinstance(payload, Mapping):
            payload = {}
        sequence = _workflow_sequence(payload)
        if sequence is None:
            return
        if _selection_group_metadata(payload) is not None:
            _append_selection_step(shape, event, opening=selection_opening)
            return
        if sequence in resolved_sequences or sequence in pending_sequences_added:
            return
        pending_sequences_added.add(sequence)
        recorded_pending_steps.append(_recorded_step(shape, event))

    def _append_selection_condition_resolution(
        event: Mapping[str, Any],
        wait_id: str,
        value: bool,
    ) -> bool:
        selection_sequence = selection_condition_sequences.get(wait_id)
        if selection_sequence is None:
            return False
        payload = event.get("payload") or {}
        copied_payload = dict(payload) if isinstance(payload, Mapping) else {}
        selection_condition_terminal_payloads.setdefault(selection_sequence, []).append(copied_payload)
        _append_selection_step(
            "condition wait",
            event,
            fallback_sequence=selection_sequence,
        )
        selection_resolutions[selection_sequence] = value
        selection_resolution_indexes[selection_sequence] = event_index
        return True

    def _assert_step_matches(command: Any, step: _RecordedStep) -> None:
        expected_shape = _command_history_shape(command)
        if expected_shape is None:
            return
        legacy_nexus_result = isinstance(command, NexusServiceCall) and step.shape == "side effect"
        if step.shape != expected_shape and not legacy_nexus_result:
            raise NonDeterministicReplayError(
                step.workflow_sequence,
                expected_shape,
                step.event_types,
            )

        mismatch = _recorded_detail_mismatch(command, step, argument_check)
        if mismatch is not None:
            raise NonDeterministicReplayError(
                step.workflow_sequence,
                _command_diagnostic_shape(command),
                step.event_types,
                detail=mismatch,
            )
        if condition_reading is not None:
            if (condition_reading.compare_arguments and condition_reading.uncertain
                    and isinstance(command, ScheduleActivity | RecordLocalActivity)
                    and _recorded_arguments_differ(command, step.workflow_sequence)):
                raise _condition_reading.RecordedArgumentsDiffer(
                    step.workflow_sequence, _command_diagnostic_shape(command), step.event_types,
                )
            condition_reading.agreed_through = max(condition_reading.agreed_through, step.workflow_sequence)
        if argument_check is not None and isinstance(command, ScheduleActivity | RecordLocalActivity):
            argument_check.activity(
                "activity" if isinstance(command, ScheduleActivity) else "local activity",
                command.activity_type, step.workflow_sequence, command.arguments, _recorded_activity_arguments,
            )

    def _recorded_activity_arguments() -> Iterator[tuple[int, Any]]:
        for event in events:
            payload = event.get("payload")
            if _history_event_type(event) != "ActivityScheduled" or not isinstance(payload, Mapping):
                continue
            sequence, activity = _workflow_sequence(payload), payload.get("activity")
            if sequence is not None and isinstance(activity, Mapping) and activity.get("arguments") is not None:
                yield sequence, activity["arguments"]

    def _recorded_arguments_differ(command: ScheduleActivity | RecordLocalActivity, sequence: int) -> bool:
        """Whether history shows other arguments for this activity. Unreadable ones don't count."""
        for event in events:
            payload = event.get("payload")
            if (_history_event_type(event) != "ActivityScheduled" or not isinstance(payload, Mapping)
                    or _workflow_sequence(payload) != sequence):
                continue
            activity = payload.get("activity")
            recorded = activity.get("arguments") if isinstance(activity, Mapping) else None
            if not isinstance(recorded, Mapping):
                return False
            try:
                current = serializer.encode(command.arguments, codec=serializer.AVRO_CODEC, size_warning=None)
                return bool(
                    serializer.decode_envelope(recorded, codec=serializer.AVRO_CODEC)
                    != serializer.decode(current, codec=serializer.AVRO_CODEC)
                )
            except Exception:
                return False
        return False

    opened_occurrences: tuple[frozenset[str], frozenset[Any]] | None = None

    def _decided_member(group: SelectGroup) -> int | None:
        """The first condition that already holds, unless history shows that this selection opened its members."""
        nonlocal opened_occurrences
        if opened_occurrences is None:
            opened_occurrences = _decided_selection.opened_occurrences(events)
        ids, keys_without_id = opened_occurrences
        conditions = [(index, operation) for index, (_, operation) in enumerate(group.operations)
                      if isinstance(operation, WaitCondition)]
        if any(condition.condition_wait_occurrence_id in ids or condition.condition_key in keys_without_id
               for _, condition in conditions):
            return None
        try:
            return next((index for index, condition in conditions if condition.predicate()), None)
        except Exception:
            # The opened wait reports it.
            return None

    def _start_after_selection(operation: Any) -> Any:
        if not isinstance(operation, WaitCondition):
            return operation
        # The IDs of condition waits grow in the order in which they open.
        started = copy(operation)
        started.condition_wait_occurrence_id = ctx._next_condition_wait_occurrence()
        return started

    def _same_call(delivered: CancellationDelivery, boundary: CancellationDelivery) -> bool:
        return (delivered.sequence, delivered.call_kind, delivered.sequence_span) == (
            boundary.sequence, boundary.call_kind, boundary.sequence_span)

    def _cancellation_due(boundary: CancellationDelivery | None) -> bool:
        """Whether a cancellation is delivered at this call. It goes before a decided selection."""
        if boundary is None:
            return False
        scoped = committed_scopes.deliveries.get(boundary.sequence)
        if (scoped is not None and boundary.sequence not in consumed_scope_deliveries
                and _same_call(scoped.boundary, boundary)):
            return True
        if cancellation_consumed or ctx._cancellation_shield_depth > 0:
            return False
        if cancellation.delivery is not None:
            return _same_call(cancellation.delivery, boundary)
        return (ctx._cancellation_scope_id == "root" and _scope_call_membership(cmd) == "root"
                and cancellation.eligible(boundary.sequence, boundary.sequence_span))

    awaited_member: _decided_selection.UnstartedMember | None = None
    already_true_call: tuple[WaitCondition, int, bool] | None = None

    def _already_true_and_unrecorded(command: WaitCondition) -> bool:
        """Whether this wait holds and the next recorded wait belongs to a later call.

        The answer is kept for the call, so that the cancellation boundary and
        the wait itself read the history the same way.
        """
        nonlocal already_true_call
        if already_true_call is None or already_true_call[0] is not command or already_true_call[1] != wait_yield_count:
            already_true_call = command, wait_yield_count, _reads_as_already_true(command)
        return already_true_call[2]

    def _reads_as_already_true(command: WaitCondition) -> bool:
        if wait_yield_count >= len(wait_opened):
            return False
        opened = wait_opened[wait_yield_count]
        if not _condition_reading.belongs_to_later_call(opened, command.condition_wait_occurrence_id):
            return False
        try:
            if not command.predicate():
                return False
        except Exception:
            # The ordinary path reports it.
            return False
        if _condition_wait_mismatch(opened, command) is not None:
            # Before 2.56.3 an already-true wait took a cancellation delivered
            # at the next wait, whatever its key. The steps after it decide.
            return not _wait_cancelled_at(current_call_sequence) or _read_as_corrected()
        if _condition_reading.reopened_after_timeout(
            wait_yield_count, wait_opened, wait_opened_event_indexes, wait_resolutions, condition_wait_terminal_indexes,
        ):
            return False
        return _read_as_corrected()

    def _read_as_corrected() -> bool:
        return condition_reading is None or not condition_reading.read_earlier()

    def _wait_cancelled_at(sequence: int) -> bool:
        """Whether history delivers a cancellation at a condition wait with this sequence."""
        scoped = committed_scopes.deliveries.get(sequence)
        return any(
            boundary is not None and boundary.sequence == sequence and boundary.call_kind == "condition"
            for boundary in (cancellation.delivery, scoped.boundary if scoped is not None else None)
        )

    def _assert_next_step_matches(command: Any, offset: int = 0) -> None:
        step_index = result_cursor + offset
        if step_index >= len(recorded_steps):
            return
        if (
            (cancellation.request is not None or prepare_local_activities or allow_cancellation_scope_authoring)
            and recorded_steps[step_index].workflow_sequence != current_call_sequence + offset
        ):
            raise NonDeterministicReplayError(
                current_call_sequence + offset, _command_diagnostic_shape(command),
                recorded_steps[step_index].event_types,
                detail="recorded result belongs to a different authored call",
            )
        _assert_step_matches(command, recorded_steps[step_index])

    def _unconsumed_recorded_steps() -> list[_RecordedStep]:
        candidates: list[_RecordedStep] = []
        if result_cursor < len(recorded_steps):
            candidates.extend(recorded_steps[result_cursor:])
        if wait_yield_count < len(recorded_wait_steps):
            candidates.extend(recorded_wait_steps[wait_yield_count:])
        if pending_step_cursor < len(recorded_pending_steps):
            candidates.extend(recorded_pending_steps[pending_step_cursor:])
        return sorted((step for step in candidates if step.workflow_sequence not in consumed_policy_sequences),
                      key=lambda step: step.workflow_sequence)

    def _next_unconsumed_recorded_step() -> _RecordedStep | None:
        candidates = _unconsumed_recorded_steps()
        if not candidates:
            return None
        return candidates[0]

    def _service_call_unrecorded() -> bool:
        # A recorded call (or a legacy side-effect result) replays as before;
        # only a call with nothing recorded at its position can be refused.
        step = _next_unconsumed_recorded_step()
        return step is None or step.shape not in {"service operation", "side effect"}

    def _assert_pending_step_matches(command: Any, offset: int = 0) -> None:
        candidates = _unconsumed_recorded_steps()
        if offset >= len(candidates):
            return
        if (allow_cancellation_scope_authoring
                and candidates[offset].workflow_sequence != current_call_sequence + offset):
            raise NonDeterministicReplayError(
                current_call_sequence + offset, _command_diagnostic_shape(command), candidates[offset].event_types,
                detail="recorded operation belongs to a different authored call",
            )
        _assert_step_matches(command, candidates[offset])

    def _assert_no_unconsumed_history(terminal_shape: str) -> None:
        missing_scope = next((delivery for sequence, delivery in committed_scopes.deliveries.items()
                              if sequence not in consumed_scope_deliveries), None)
        if missing_scope is not None:
            raise NonDeterministicReplayError(
                missing_scope.boundary.sequence, terminal_shape, ["CancellationScopeDelivered"],
                detail="workflow did not reach the original scoped cancellation boundary",
            )
        if cancellation.delivery is not None and not cancellation_consumed:
            raise NonDeterministicReplayError(
                cancellation.delivery.sequence, terminal_shape, ["CooperativeCancellationDelivered"],
                detail="workflow did not reach the committed cancellation boundary",
            )
        step = _next_unconsumed_recorded_step()
        if step is not None:
            raise NonDeterministicReplayError(
                step.workflow_sequence,
                terminal_shape,
                step.event_types,
            )
        selection_step = min(
            (
                step
                for sequence, steps in selection_steps.items()
                if sequence not in consumed_selection_sequences
                for step in steps
            ),
            key=lambda candidate: candidate.workflow_sequence,
            default=None,
        )
        if selection_step is not None:
            raise NonDeterministicReplayError(
                selection_step.workflow_sequence,
                terminal_shape,
                selection_step.event_types,
                detail="durable selection member history does not match replayed workflow code",
            )
        if selection_marker_cursor < len(selection_markers):
            marker, _ = selection_markers[selection_marker_cursor]
            marker_sequence = (
                _parallel_group_integer(marker, "selection_group_base_sequence")
                or _parallel_group_integer(marker, "member_base_sequence")
                or 0
            )
            raise NonDeterministicReplayError(
                marker_sequence,
                terminal_shape,
                ["SelectionResolved"],
                detail="durable selection resolution does not match replayed workflow code",
            )
        unvalidated = next(
            (
                (key, payload)
                for key, payload in cancelled_selection_members.items()
                if key not in validated_selection_cancellations
            ),
            None,
        )
        if unvalidated is not None:
            (group_id, member_base), _ = unvalidated
            raise NonDeterministicReplayError(
                member_base,
                "SelectionOperationCancelled matching an authored selection handle",
                ["SelectionOperationCancelled"],
                detail=f"cancellation group {group_id!r} does not match replayed workflow code",
            )

    def _is_external_receiver_event(event_type: str | None) -> bool:
        return event_type in ("SignalReceived", "UpdateApplied")

    def _receiver_binding_boundary_kind(event_type: str | None, payload: Mapping[str, Any]) -> str | None:
        if event_type == "CooperativeCancellationDelivered":
            return "condition" if payload.get("call_kind") == "condition" else "step"
        if event_type in (
            "ConditionWaitSatisfied",
            "ConditionWaitTimedOut",
        ):
            return "condition"
        if (
            event_type in ("TimerFired", "TimerCancelled")
            and _internal_timeout_timer_kind(
                payload,
                condition_wait_ids_by_sequence,
            )
            == "condition_timeout"
        ):
            if _condition_input_order.marked(payload):
                return None
            return "condition"
        if event_type in (
            "WorkflowCompleted",
            "WorkflowFailed",
            "WorkflowContinuedAsNew",
            "ActivityScheduled",
            "ActivityStarted",
            "ChildWorkflowScheduled",
            "ChildRunStarted",
        ):
            return "step"
        if event_type == "TimerScheduled":
            return (
                "step"
                if _internal_timeout_timer_kind(
                    payload,
                    condition_wait_ids_by_sequence,
                )
                is None
                else None
            )
        return (
            "step"
            if _is_resolved_step_event(
                event_type,
                payload,
                condition_wait_ids_by_sequence,
            )
            else None
        )

    def _seen_by_opening_task(receiver_index: int, opened: Mapping[str, Any]) -> bool:
        return signals_by_lease and _signal_view.seen_by_opening_task(events[receiver_index], opened)

    def _receiver_condition_wait_bindings() -> dict[int, str | None]:
        bindings: dict[int, str | None] = {}
        active_ordered_waits: dict[str, None] = {}
        prefix_receivers: list[int] = []
        prefix_can_bind_to_first_wait = True
        current_wait_id: str | None = None
        receivers_since_wait: list[int] = []

        for index, event in enumerate(events):
            event_type = _history_event_type(event)
            payload = event.get("payload") or {}
            if not isinstance(payload, Mapping):
                payload = {}

            if event_type == "ConditionWaitOpened":
                wait_id = payload.get("condition_wait_id")
                if not isinstance(wait_id, str) or not wait_id:
                    continue
                condition_wait_opened_indexes.setdefault(wait_id, index)
                if wait_id in ordered_condition_history.waits:
                    active_ordered_waits[wait_id] = None

                if current_wait_id is None:
                    for receiver_index in prefix_receivers:
                        late = prefix_can_bind_to_first_wait and not _seen_by_opening_task(receiver_index, payload)
                        bindings[receiver_index] = wait_id if late else None
                else:
                    # When multiple signals arrive while the task woken by the
                    # first signal is still leased, the server records those
                    # later SignalReceived rows before the task's next
                    # ConditionWaitOpened row. Replay them at that next wait
                    # even if their stored workflow_sequence still points at
                    # the wait that was open when the signal was accepted.
                    for receiver_index in receivers_since_wait[1:]:
                        if receiver_index is not None:
                            seen = _seen_by_opening_task(receiver_index, payload)
                            bindings[receiver_index] = current_wait_id if seen else wait_id

                prefix_receivers = []
                prefix_can_bind_to_first_wait = True
                current_wait_id = wait_id
                receivers_since_wait = []
                continue

            if _is_external_receiver_event(event_type):
                if active_ordered_waits:
                    bindings[index] = next(reversed(active_ordered_waits))
                    continue
                explicit_sequence = _workflow_sequence(payload)
                explicit_selected_wait_id = (
                    selected_condition_wait_ids_by_sequence.get(explicit_sequence)
                    if explicit_sequence is not None
                    else None
                )
                if explicit_selected_wait_id is not None:
                    # Selected conditions may be open concurrently, so their
                    # durable sequence is a stronger binding than whichever
                    # wait happens to occur latest in history. Sequential
                    # repeated waits keep the positional fallback below.
                    bindings[index] = explicit_selected_wait_id
                    continue
                if current_wait_id is None:
                    if prefix_can_bind_to_first_wait or explicit_sequence is None:
                        prefix_receivers.append(index)
                    else:
                        # A durable step separated this receiver from the last
                        # condition. Record that boundary so a stale sequence
                        # cannot bind it back to the completed wait.
                        bindings[index] = None
                    continue

                receivers_since_wait.append(index)
                if len(receivers_since_wait) == 1:
                    bindings[index] = current_wait_id
                continue

            boundary_kind = _receiver_binding_boundary_kind(event_type, payload)
            if event_type in ("ConditionWaitSatisfied", "ConditionWaitTimedOut", "ConditionWaitCancelled"):
                wait_id = payload.get("condition_wait_id")
                if isinstance(wait_id, str):
                    active_ordered_waits.pop(wait_id, None)
            if boundary_kind is None:
                continue

            if current_wait_id is None:
                if boundary_kind == "step":
                    for receiver_index in prefix_receivers:
                        bindings[receiver_index] = None
                    prefix_receivers = []
                    prefix_can_bind_to_first_wait = False
                continue

            for receiver_index in receivers_since_wait:
                if receiver_index is not None and receiver_index not in bindings:
                    if boundary_kind == "condition":
                        # A terminal row can precede the next physical reopen.
                        # Later inputs admitted during the first receiver's
                        # leased replay belong to that reopen, not the wait
                        # already resolved by the first receiver.
                        prefix_receivers.append(receiver_index)
                    else:
                        bindings[receiver_index] = current_wait_id
            current_wait_id = None
            receivers_since_wait = []
            prefix_can_bind_to_first_wait = boundary_kind == "condition"

        for receiver_index in prefix_receivers:
            bindings[receiver_index] = None
        if current_wait_id is not None:
            for receiver_index in receivers_since_wait:
                if receiver_index is not None and receiver_index not in bindings:
                    bindings[receiver_index] = current_wait_id

        return bindings

    receiver_condition_wait_ids = _receiver_condition_wait_bindings()
    committed_update_receipts, committed_update_completions = _committed_update_rows(retained_events)
    signal_application_evidence = _SignalApplicationEvidence.read(retained_events)

    delivered_terminals: dict[tuple[str, int], dict[str, Any]] = {}
    for event_index, ev in enumerate(events):
        etype = _history_event_type(ev)
        if tracked_turns is not None and tracked_turns.defers_observation(ev):
            continue
        raw_payload = ev.get("payload") or {}
        payload = dict(raw_payload) if isinstance(raw_payload, Mapping) else {}
        sequence = _workflow_sequence(payload)
        scoped_interruption = next((delivery.boundary for delivery in committed_scopes.deliveries.values()
                                    if sequence is not None and delivery.boundary.interrupts(sequence)), None)
        interruption = scoped_interruption or cancellation.delivery
        if (
            interruption is not None and sequence is not None
            and interruption.interrupts(sequence)
            and etype in {
                "ActivityScheduled", "ActivityStarted", "ActivityCompleted", "ActivityFailed", "ActivityTimedOut",
                "ActivityCancelled", "TimerScheduled", "TimerFired", "TimerCancelled", "ChildWorkflowScheduled",
                "ChildRunStarted", "ChildRunCompleted", "ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated",
                "ConditionWaitOpened", "ConditionWaitSatisfied", "ConditionWaitTimedOut", "SignalWaitOpened",
                "SignalApplied", "ServiceCallStarted", "ServiceCallCompleted", "ServiceCallFailed",
                "ServiceCallCancelled",
            }
            and not (interruption.call_kind == "selection_handle" and etype in {
                "ActivityScheduled", "ActivityStarted", "TimerScheduled", "ChildWorkflowScheduled",
                "ChildRunStarted", "ConditionWaitOpened", "SignalWaitOpened",
            })
            and not (interruption.call_kind == "condition" and etype == "ConditionWaitOpened")
        ):
            # The delivery marker owns the interruption. Its operation rows
            # are not ordinary workflow results or cleanup calls.
            continue
        if (
            etype
            in {
                "ActivityCompleted",
                "ActivityFailed",
                "ActivityTimedOut",
                "ActivityCancelled",
                "TimerFired",
                "ChildRunCompleted",
                "ChildRunFailed",
                "ChildRunCancelled",
                "ChildRunTerminated",
                "ExternalSignalDelivered",
                "ExternalSignalFailed",
            }
            and sequence is not None
        ):
            duplicate_key = (etype, sequence)
            delivered = delivered_terminals.get(duplicate_key)
            if delivered == payload:
                continue
            delivered_terminals[duplicate_key] = dict(payload)
        if etype == "CancellationScopeOpened":
            _append_resolved_result(payload["scope_id"], "cancellation scope", ev)
        elif etype == "ScopeCancellationRequested":
            if _workflow_sequence(payload) is None or not scope_identity(payload.get("scope_id")):
                raise NonDeterministicReplayError(
                    len(recorded_steps) + 1, "scope cancellation request with its sequence and scope",
                    ["ScopeCancellationRequested"],
                    detail="ScopeCancellationRequested history must retain its sequence and scope_id.",
                )
            if _workflow_sequence(payload) not in update_requests:
                _append_resolved_result(None, "scope cancellation request", ev)
        elif etype == "ActivityCompleted":
            if payload_protection is not None and payload.get("execution_mode") == "local":
                raise PayloadProtectionError("payload_envelope_unsupported")
            _append_resolved_result(_decode_recorded_result(ev, "activity_result"), "activity", ev)
        elif etype in ("ActivityFailed", "ActivityTimedOut", "ActivityCancelled"):
            _append_resolved_result(_activity_failed_from_payload(payload, event_type=etype), "activity", ev)
        elif etype in ("ActivityScheduled", "ActivityStarted"):
            _append_pending_step(
                "activity",
                ev,
                selection_opening=etype == "ActivityScheduled",
            )
        elif etype == "TimerFired":
            timer_kind = _internal_timeout_timer_kind(
                payload,
                condition_wait_ids_by_sequence,
            )
            if timer_kind == "condition_timeout":
                wait_id = _condition_timeout_wait_id(
                    payload,
                    condition_wait_ids_by_sequence,
                )
                if wait_id is not None:
                    if wait_id in ordered_condition_history.waits:
                        continue
                    condition_wait_terminal_indexes.setdefault(wait_id, event_index)
                    if not _append_selection_condition_resolution(ev, wait_id, False):
                        wait_resolutions[wait_id] = "timed_out"
                continue
            if timer_kind == "signal_timeout":
                continue
            _append_resolved_result(None, "timer", ev)
        elif etype == "TimerScheduled":
            timer_kind = _internal_timeout_timer_kind(
                payload,
                condition_wait_ids_by_sequence,
            )
            if timer_kind is None:
                _append_pending_step("timer", ev, selection_opening=True)
        elif etype == "ConditionWaitOpened":
            wait_id = payload.get("condition_wait_id")
            if isinstance(wait_id, str) and wait_id:
                sequence = _workflow_sequence(payload)
                if sequence is not None and _selection_group_metadata(payload) is not None:
                    selection_condition_sequences[wait_id] = sequence
                    _append_selection_step("condition wait", ev, opening=True)
                else:
                    recorded_wait_steps.append(_recorded_step("condition wait", ev))
                    wait_opened.append(dict(payload))
                    wait_opened_times.append(_history_event_time(ev))
                    wait_opened_event_indexes.append(event_index)
        elif etype == "ConditionWaitSatisfied":
            wait_id = payload.get("condition_wait_id")
            if isinstance(wait_id, str) and wait_id:
                condition_wait_terminal_indexes.setdefault(wait_id, event_index)
                if not _append_selection_condition_resolution(ev, wait_id, True):
                    wait_resolutions[wait_id] = "satisfied"
        elif etype == "ConditionWaitTimedOut":
            wait_id = payload.get("condition_wait_id")
            if isinstance(wait_id, str) and wait_id:
                condition_wait_terminal_indexes.setdefault(wait_id, event_index)
                if not _append_selection_condition_resolution(ev, wait_id, False):
                    wait_resolutions[wait_id] = "timed_out"
        elif etype == "SelectionResolved":
            if isinstance(payload.get("selection_group_id"), str):
                selection_markers.append((dict(payload), event_index))
        elif etype == "SelectionOperationCancelled":
            group_id = payload.get("selection_group_id")
            member_base = _parallel_group_integer(payload, "member_base_sequence")
            if isinstance(group_id, str) and member_base is not None:
                cancellation_key = (group_id, member_base)
                cancellation_payload = dict(payload)
                existing = cancelled_selection_members.get(cancellation_key)
                if existing is not None and existing != cancellation_payload:
                    raise NonDeterministicReplayError(
                        member_base,
                        "one stable SelectionOperationCancelled marker",
                        ["SelectionOperationCancelled"],
                        detail="conflicting cancellation markers target the same durable member",
                    )
                cancelled_selection_members[cancellation_key] = cancellation_payload
                cancelled_selection_indexes.setdefault(cancellation_key, event_index)
        elif etype in ("ServiceCallStarted", "ServiceCallCompleted", "ServiceCallFailed", "ServiceCallCancelled"):
            if etype != "ServiceCallStarted" or _is_resolved_step_event(etype, payload):
                _append_resolved_result(_ServiceCallDelivery(payload), "service operation", ev)
            else:
                _append_pending_step("service operation", ev)
        elif etype == "ExternalSignalRequested":
            _append_pending_step("external signal", ev)
        elif etype in _EXTERNAL_SIGNAL_RESOLUTIONS:
            try:
                external_signal = ExternalSignalResult.from_history_payload(etype, payload)
            except ValueError as error:
                raise NonDeterministicReplayError(
                    sequence or len(recorded_steps) + 1, "external signal", [etype],
                    detail=f"external_signal_history_invalid: {error}",
                ) from error
            _append_resolved_result(external_signal, "external signal", ev)
        elif etype in ("SideEffectRecorded", "ChildRunCompleted"):
            shape = "side effect" if etype == "SideEffectRecorded" else "child workflow"
            result_boundary: BoundaryKind = "side_effect_result" if etype == "SideEffectRecorded" else "workflow_result"
            _append_resolved_result(_decode_recorded_result(ev, result_boundary), shape, ev)
        elif etype in ("ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated"):
            _append_resolved_result(
                _child_workflow_failed_from_payload(payload, etype),
                "child workflow",
                ev,
            )
        elif etype in ("ChildWorkflowScheduled", "ChildRunStarted"):
            _append_pending_step(
                "child workflow",
                ev,
                selection_opening=etype == "ChildWorkflowScheduled",
            )
        elif etype == "VersionMarkerRecorded":
            _append_resolved_result(payload.get("version", 0), "version marker", ev)
        elif etype == "MemoUpserted":
            sequence = _workflow_sequence(payload)
            if sequence is None:
                raise NonDeterministicReplayError(
                    len(recorded_steps) + 1,
                    "memo upsert with positive workflow sequence",
                    ["MemoUpserted"],
                    detail="MemoUpserted history must retain its replay sequence.",
                )
            if sequence in memo_sequences_added:
                raise NonDeterministicReplayError(
                    sequence,
                    "one MemoUpserted event",
                    ["MemoUpserted", "MemoUpserted"],
                    detail="A workflow sequence cannot record the same memo update twice.",
                )
            entries = payload.get("entries")
            if not isinstance(entries, Mapping):
                raise NonDeterministicReplayError(
                    sequence,
                    "memo upsert with canonical entries",
                    ["MemoUpserted"],
                    detail="MemoUpserted history must retain the applied entries as replay identity.",
                )
            try:
                _decode_memo_history_map(entries, require_entries=True)
            except (TypeError, ValueError) as exc:
                raise NonDeterministicReplayError(
                    sequence,
                    "memo upsert with canonical Avro entries envelope",
                    ["MemoUpserted"],
                    detail=f"MemoUpserted history has invalid entries: {exc}",
                ) from exc
            merged = payload.get("merged")
            if not isinstance(merged, Mapping):
                raise NonDeterministicReplayError(
                    sequence,
                    "memo upsert with merged projection",
                    ["MemoUpserted"],
                    detail="MemoUpserted history must retain the merged memo projection.",
                )
            try:
                _decode_memo_history_map(merged, require_entries=False)
            except (TypeError, ValueError) as exc:
                raise NonDeterministicReplayError(
                    sequence,
                    "memo upsert with merged Avro projection envelope",
                    ["MemoUpserted"],
                    detail=f"MemoUpserted history has invalid merged projection: {exc}",
                ) from exc
            memo_sequences_added.add(sequence)
            _append_resolved_result(None, "memo upsert", ev)
        elif etype == "SearchAttributesUpserted":
            # The recorded values are this step's replay identity; without
            # them the step cannot be checked, so replay is refused.
            # The first pass refused an upsert without a positive integer sequence.
            upsert_sequence = cast(int, _workflow_sequence(payload))
            if "attributes" not in payload:
                raise NonDeterministicReplayError(
                    upsert_sequence,
                    "search attributes upsert with recorded attributes",
                    ["SearchAttributesUpserted"],
                    detail="search_attribute_update_missing: SearchAttributesUpserted history is missing its "
                    "attributes.",
                )
            try:
                _canonical_search_attributes(payload["attributes"])
            except ValueError as exc:
                raise NonDeterministicReplayError(
                    upsert_sequence,
                    "search attributes upsert with canonical attributes",
                    ["SearchAttributesUpserted"],
                    detail=f"search_attribute_value_mismatch: SearchAttributesUpserted history has invalid "
                    f"attributes: {exc}",
                ) from exc
            upsert_details = details_by_sequence.setdefault(upsert_sequence, {})
            upsert_details["search_attributes"] = payload["attributes"]
            if "attribute_types" in payload:
                upsert_details["search_attribute_types"] = payload["attribute_types"]
            _append_resolved_result(None, "search attributes upsert", ev)
        elif etype == "SignalReceived":
            signal_name = payload.get("signal_name")
            if isinstance(signal_name, str) and signal_name:
                workflow_sequence = _workflow_sequence(payload)
                if event_index in receiver_condition_wait_ids:
                    condition_wait_id = receiver_condition_wait_ids[event_index]
                elif workflow_sequence is not None:
                    condition_wait_id = condition_wait_ids_by_sequence.get(workflow_sequence)
                else:
                    condition_wait_id = None
                receipt_sequence = _condition_input_order.positive_sequence(ev.get("sequence"))
                if (condition_wait_id in ordered_condition_history.waits
                    and receipt_sequence not in ordered_condition_history.applied_signal_receipts):
                    continue
                received_signal = _ReceivedSignal(
                    history_sequence=_history_row_sequence(ev),
                    workflow_sequence=workflow_sequence,
                    applied=signal_application_evidence.records(ev, payload),
                    handled=signal_application_evidence.handled(ev, payload),
                )
                pending_receivers.append(_PendingReceiver(
                    history_index=event_index,
                    result_index=len(resolved_results),
                    selection_marker_index=len(selection_markers),
                    kind="signal",
                    name=signal_name,
                    args=_decode_received_signal_args(ev, signal_name, received_signal),
                    condition_wait_id=condition_wait_id,
                    receipt_sequence=receipt_sequence,
                    after_cancellation_delivery=(
                        cancellation.delivery_index is not None and event_index > cancellation.delivery_index
                    ),
                    signal=received_signal,
                ))
        elif etype == "UpdateApplied":
            update_name = payload.get("update_name")
            if isinstance(update_name, str) and update_name:
                applied_sequence = _condition_input_order.positive_sequence(ev.get("sequence"))
                receipt_sequence = (
                    ordered_condition_history.update_receipts.get(applied_sequence)
                    if applied_sequence is not None else None
                )
                workflow_sequence = _workflow_sequence(payload)
                if event_index in receiver_condition_wait_ids:
                    condition_wait_id = receiver_condition_wait_ids[event_index]
                elif workflow_sequence is not None:
                    condition_wait_id = condition_wait_ids_by_sequence.get(workflow_sequence)
                else:
                    condition_wait_id = None
                applied_update_id = payload.get("update_id")
                completion = (
                    committed_update_completions.get(applied_update_id)
                    if isinstance(applied_update_id, str) else None
                )
                recorded_update = _RecordedUpdate(
                    workflow_sequence=workflow_sequence if workflow_sequence is not None else 0,
                    receipt_history_sequence=(
                        committed_update_receipts.get(applied_update_id)
                        if isinstance(applied_update_id, str) else None
                    ) or _history_row_sequence(ev),
                    completion=completion[0] if completion is not None else None,
                    completion_history_sequence=completion[1] if completion is not None else None,
                )
                try:
                    update_args = _decode_receiver_args(
                        ev,
                        receiver_kind="update",
                        receiver_name=update_name,
                        workflow_id=workflow_id,
                        run_id=run_id,
                        payload_codec=payload_codec,
                        external_storage=external_storage,
                        external_storage_cache=external_storage_cache,
                        payload_protection=payload_protection,
                    )
                except WorkflowPayloadDecodeError as error:
                    # Committed history this worker cannot decode: a fenced task
                    # fault that leaves the run open for a compatible worker.
                    raise PayloadTypeMismatch(
                        recorded_update.workflow_sequence, recorded_update.receipt_history_sequence, error,
                        recorded="update_arguments",
                    ) from error
                pending_receivers.append(_PendingReceiver(
                    history_index=event_index,
                    result_index=len(resolved_results),
                    selection_marker_index=len(selection_markers),
                    kind="update",
                    name=update_name,
                    args=update_args,
                    condition_wait_id=condition_wait_id,
                    receipt_sequence=receipt_sequence,
                    after_cancellation_delivery=(
                        cancellation.delivery_index is not None and event_index > cancellation.delivery_index
                    ),
                    update=recorded_update,
                ))

    resolved_results, recorded_steps = _reorder_completed_parallel_groups(
        resolved_results,
        recorded_steps,
        resolved_parallel_members,
    )
    selection_markers.sort(
        key=lambda item: _parallel_group_integer(item[0], "selection_group_base_sequence") or 0,
    )

    signal_registry: dict[str, str] = getattr(workflow_cls, "__workflow_signals__", {}) or {}
    update_registry: dict[str, str] = getattr(workflow_cls, "__workflow_updates__", {}) or {}

    def _apply_receiver(receiver: _PendingReceiver) -> None:
        if tracked_turns is not None:
            tracked_turns.apply(events[receiver.history_index], required=True)
        ctx._business_clock.unavailable()
        if receiver.kind == "signal":
            if receiver.name == MESSAGE_STREAM_SIGNAL:
                ctx._accept_message_stream(receiver.args)
                return
            _apply_received_signal(receiver)
            return
        _replay_committed_update(receiver)

    def _apply_received_signal(receiver: _PendingReceiver) -> None:
        """Run a received signal's handler, or fault the workflow task.

        Arguments that do not bind to the handler are a payload mismatch. A
        signal that history records as applied needs its handler: a missing
        one is a worker incompatibility, and a handler that now raises no
        longer reproduces the recorded application, which blocks replay. A
        handler that raises on the signal's first application faults the task
        without blocking replay, so a fixed worker can resume the run. None of
        these reaches workflow code or fails the run.
        """
        signal = receiver.signal or _ReceivedSignal(history_sequence=None, workflow_sequence=None, applied=False)
        method_name = signal_registry.get(receiver.name)
        handler = getattr(instance, method_name, None) if method_name is not None else None
        if handler is None:
            if signal.handled:
                raise SignalHandlerUnavailable(receiver.name, signal.history_sequence)
            # Nothing shows that a handler took this signal, so no handler
            # effect is committed: an unregistered signal is skipped.
            return
        assert method_name is not None
        try:
            bound, args = _bind_handler_arguments(handler, receiver.args)
        except TypedValueError as error:
            raise PayloadTypeMismatch(
                signal.workflow_sequence or 0, signal.history_sequence, error, recorded="signal_arguments",
            ) from error
        _set_replaying(True)
        try:
            _invoke_workflow_handler(bound, args, workflow_cls, method_name)
        except (
            NonDeterministicReplayError, InvalidWorkflowDefinition, LocalActivityExecutionAborted,
            ContinueAsNewTargetUnsupported, PayloadTypeMismatch, UpdateHandlerUnavailable, SignalHandlerUnavailable,
            SignalHandlerFailed,
        ):
            raise
        except Exception as error:
            if signal.applied:
                raise _recorded_signal_mismatch(signal) from error
            raise SignalHandlerFailed(receiver.name, signal.history_sequence) from error

    def _replay_committed_update(receiver: _PendingReceiver) -> None:
        """Reproduce a recorded successful update, or fault the workflow task.

        A missing handler is a worker incompatibility and arguments that no
        longer decode are a payload mismatch; both leave the run open for a
        compatible worker. A handler that now fails, or whose result cannot be
        encoded or differs from the recorded one, is a replay-blocking
        ``recorded_command_detail_mismatch``.
        """
        recorded = receiver.update or _RecordedUpdate(workflow_sequence=0, receipt_history_sequence=None)
        method_name = update_registry.get(receiver.name)
        handler = getattr(instance, method_name, None) if method_name is not None else None
        if handler is None:
            raise UpdateHandlerUnavailable(
                receiver.name, recorded.workflow_sequence, recorded.receipt_history_sequence,
            )
        assert method_name is not None
        try:
            bound, args = _bind_handler_arguments(handler, receiver.args)
        except TypedValueError as error:
            raise PayloadTypeMismatch(
                recorded.workflow_sequence, recorded.receipt_history_sequence, error, recorded="update_arguments",
            ) from error
        _set_replaying(True)
        # The handler sees the history it saw when it ran. Its scope requests
        # were recorded with its completion, so it must make the same ones
        # (sdk-python#548).
        applied = events[receiver.history_index]
        applied_payload = applied.get("payload")
        applied_update_id = applied_payload.get("update_id") if isinstance(applied_payload, Mapping) else None
        access = _HandlerScopeAccess("replayed_update", events[:receiver.history_index], run_id)
        ctx._handler_scope_access = access
        try:
            result = _invoke_workflow_handler(bound, args, workflow_cls, method_name)
        except (
            NonDeterministicReplayError, InvalidWorkflowDefinition, PayloadTypeMismatch, UpdateHandlerUnavailable,
            SignalHandlerUnavailable, SignalHandlerFailed,
        ):
            raise
        except Exception as error:
            raise _recorded_update_mismatch(recorded, "the update handler failed") from error
        finally:
            ctx._handler_scope_access = None
        recorded_requests = [
            scope_id for _, (update_id, scope_id) in sorted(update_requests.items()) if update_id == applied_update_id
        ]
        if [request.scope_id for request in access.requests] != recorded_requests:
            raise _recorded_update_mismatch(recorded, "the update requested different scope cancellations")
        try:
            current = serializer.decode(
                serializer.encode(to_payload_value(result), size_warning=None), codec=serializer.AVRO_CODEC,
            )
        except Exception as error:
            raise _recorded_update_mismatch(recorded, "the update result cannot be encoded") from error
        completion = recorded.completion
        if completion is None or "result" not in completion:
            return
        if tracked_turns is not None and recorded.completion_history_sequence is not None:
            tracked_turns.apply(events[recorded.completion_history_sequence - 1])
        try:
            expected = serializer.decode_envelope(
                completion["result"],
                codec=cast(str | None, completion.get("payload_codec", payload_codec)),
                external_storage=external_storage,
                external_storage_cache=external_storage_cache,
                protection=payload_protection.bind("update_result") if payload_protection else None,
            )
        except Exception as error:
            raise PayloadTypeMismatch(
                recorded.workflow_sequence, recorded.completion_history_sequence, error, recorded="update_result",
            ) from error
        if expected != current:
            raise _recorded_update_mismatch(recorded, "the update returned a different result")

    def _receiver_due(receiver: _PendingReceiver, *, before_consuming_result: bool) -> bool:
        if receiver.after_cancellation_delivery and not cancellation_consumed:
            return False
        if receiver.condition_wait_id is not None:
            return False
        if before_consuming_result:
            return (
                receiver.result_index < result_cursor
                and receiver.selection_marker_index < selection_marker_cursor
            )
        return (
            receiver.result_index <= result_cursor
            and receiver.selection_marker_index <= selection_marker_cursor
        )

    def _apply_due_receivers(*, before_consuming_result: bool = False) -> None:
        while pending_receivers:
            receiver = pending_receivers[0]
            if not _receiver_due(receiver, before_consuming_result=before_consuming_result):
                break
            _apply_receiver(pending_receivers.pop(0))

    def _held_conditions(leaves: list[Any], base: int) -> list[int]:
        while pending_receivers:
            _apply_receiver(pending_receivers.pop(0))
        return [sequence for sequence, leaf in enumerate(leaves, start=base)
                if isinstance(leaf, WaitCondition) and leaf.predicate()]

    def _apply_condition_wait_receivers(condition_wait_id: str | None) -> None:
        if condition_wait_id is None:
            return
        terminal_index = condition_wait_terminal_indexes.get(condition_wait_id)
        if terminal_index is not None:
            while pending_receivers and pending_receivers[0].history_index < terminal_index:
                receiver_wait_id = pending_receivers[0].condition_wait_id
                receiver_wait_index = (condition_wait_opened_indexes.get(receiver_wait_id)
                                       if receiver_wait_id is not None else None)
                if receiver_wait_index is not None and receiver_wait_index > terminal_index:
                    break
                _apply_receiver(pending_receivers.pop(0))
            return
        target_index = next(
            (
                index
                for index, receiver in enumerate(pending_receivers)
                if receiver.condition_wait_id == condition_wait_id
            ),
            None,
        )
        if target_index is None:
            return
        # Concurrent conditions can leave an earlier receiver at the queue
        # head. Preserve history order through the winning wait, but leave
        # receivers beyond that wait for their ordinary replay boundary.
        boundary = target_index + 1
        while boundary < len(pending_receivers) and pending_receivers[boundary].condition_wait_id == condition_wait_id:
            boundary += 1
        for _ in range(boundary):
            _apply_receiver(pending_receivers.pop(0))

    def _ordered_condition_result(
        wait_id: str, wait: _condition_input_order.Wait, predicate: Callable[[], bool],
        competing: _condition_input_order.CompetingSelection | None = None,
    ) -> tuple[bool | None, int | None, str | None]:
        receivers = sorted(
            (receiver for receiver in pending_receivers
             if receiver.condition_wait_id == wait_id and receiver.receipt_sequence is not None),
            key=lambda receiver: cast(int, receiver.receipt_sequence),
        )
        consumed: set[int] = set()

        def apply(receiver: _PendingReceiver) -> None:
            _apply_receiver(receiver)
            consumed.add(id(receiver))

        try:
            if wait.settled is not None:
                cutoff = (
                    (wait.satisfying_receipt or wait.opening_sequence)
                    if wait.settled else cast(int, wait.fired_sequence) - 1
                )
                for receiver in receivers:
                    if cast(int, receiver.receipt_sequence) > cutoff:
                        break
                    apply(receiver)
                return wait.settled, wait.satisfying_receipt, None

            if reconstruction_only:
                for receiver in receivers:
                    apply(receiver)
                return None, None, None

            first_pending: int | None
            if allow_ordered_condition_inputs and pending_condition_input is not None:
                first_pending = pending_condition_input[0]
            elif pending_condition_input is None and ordered_condition_history.inputs_applied:
                # Offline, a history that applied every input it received
                # determines the snapshot a claim of it carried: no pending
                # input (sdk-python#583).
                first_pending = None
            else:
                raise LocalActivityExecutionAborted("ordered condition replay requires the Server input snapshot")
            terminal_boundary = min(
                wait.fired_sequence if wait.fired_sequence is not None else math.inf,
                competing.sequence if competing is not None else math.inf,
            )
            boundary = min(first_pending, terminal_boundary) if first_pending is not None else terminal_boundary
            eligible = [receiver for receiver in receivers if cast(int, receiver.receipt_sequence) < boundary]
            entry_count = 0
            receipt: int | None = None
            for receiver in eligible:
                if cast(int, receiver.receipt_sequence) > wait.opening_sequence:
                    break
                apply(receiver)
                receipt = receiver.receipt_sequence
                entry_count += 1

            def evaluate() -> tuple[bool, Exception | None]:
                try:
                    return bool(predicate()), None
                except Exception as error:
                    return False, error

            satisfied, predicate_error = evaluate()
            if satisfied and (receipt is not None or wait.fired_sequence is None):
                return True, receipt, None
            for receiver in eligible[entry_count:]:
                apply(receiver)
                satisfied, predicate_error = evaluate()
                if satisfied:
                    return True, receiver.receipt_sequence, None
            settled_prefix = first_pending is None or first_pending >= terminal_boundary
            if settled_prefix and predicate_error is not None:
                raise predicate_error
            if settled_prefix and terminal_boundary != math.inf:
                winner = (
                    competing.terminal_id
                    if competing is not None and competing.sequence == terminal_boundary else None
                )
                return False, None, winner
            return None, None, None
        finally:
            pending_receivers[:] = [receiver for receiver in pending_receivers if id(receiver) not in consumed]

    def _release_ordered_condition_receivers(wait_id: str) -> None:
        for receiver in pending_receivers:
            if receiver.condition_wait_id == wait_id:
                receiver.condition_wait_id = None

    def _condition_wait_mismatch(
        opened: Mapping[str, Any], cmd: WaitCondition,
    ) -> NonDeterministicReplayError | None:
        step = recorded_wait_steps[wait_yield_count]
        identity = f"condition wait {opened.get('condition_wait_id')!r}"
        opened_key = opened.get("condition_key")
        if isinstance(opened_key, str) and opened_key != (cmd.condition_key or ""):
            return NonDeterministicReplayError(
                step.workflow_sequence, "condition wait", step.event_types,
                detail=(
                    f"condition_key_changed: {identity} wait_condition key changed during replay: "
                    f"history has {opened_key!r}, workflow yielded "
                    f"{cmd.condition_key!r}"
                ),
            )

        opened_fingerprint = opened.get("condition_definition_fingerprint")
        if _fingerprint_verdict(opened, cmd) == "mismatch":
            return NonDeterministicReplayError(
                step.workflow_sequence, "condition wait", step.event_types,
                detail=(
                    f"condition_fingerprint_changed: {identity} "
                    "wait_condition predicate fingerprint changed during replay: "
                    f"history has {opened_fingerprint!r}, workflow yielded "
                    f"{cmd.condition_definition_fingerprint!r}"
                ),
            )

        return None

    def _fingerprint_verdict(opened: Mapping[str, Any], cmd: WaitCondition) -> str:
        return fingerprint_verdict(
            opened.get("condition_definition_fingerprint"), cmd.condition_definition_fingerprint, cmd.predicate,
        )

    def _same_logical_condition_wait(
        opened: Mapping[str, Any],
        cmd: WaitCondition,
        *,
        chain_first: Mapping[str, Any] | None = None,
        chain_current: Mapping[str, Any] | None = None,
        next_index: int | None = None,
    ) -> bool:
        if _condition_wait_mismatch(opened, cmd) is not None:
            return False

        opened_key = opened.get("condition_key")
        if isinstance(opened_key, str) and opened_key and opened_key == (cmd.condition_key or ""):
            return True

        opened_fingerprint = opened.get("condition_definition_fingerprint")
        if not isinstance(opened_fingerprint, str) or not opened_fingerprint:
            # A keyless wait without source has no identity beyond call order.
            # Within its own chain (both opens recorded without a fingerprint)
            # it is the same wait, as 2.14.0 linked it by its process-local v1.
            first_fingerprint = (
                chain_first.get("condition_definition_fingerprint") if chain_first is not None else "absent"
            )
            return (
                cmd.condition_definition_fingerprint is None and not cmd.condition_key
                and chain_first is not None and not first_fingerprint
            )
        verdict = _fingerprint_verdict(opened, cmd)
        if verdict == "match":
            return True
        if verdict != "unverifiable":
            return False
        # A keyless wait whose fingerprint cannot be checked (a v1 value from
        # another Python version or process, #258) links only within its own
        # chain: the same recorded v1 value as the chain's first open, or a
        # duplicate opened while the current wait was still open (#253). It
        # never binds a recorded wait to another call.
        first_fingerprint = chain_first.get("condition_definition_fingerprint") if chain_first is not None else None
        if is_legacy(opened_fingerprint) and opened_fingerprint == first_fingerprint:
            return True
        return (
            chain_current is not None and next_index is not None
            and _opened_before_terminal(next_index, chain_current)
        )

    result_cursor = 0
    consumed_policy_sequences: set[int] = set()
    pending_step_cursor = 0
    wait_yield_count = 0
    has_terminal_history = any(_history_event_type(event) in {
        "WorkflowCompleted", "WorkflowFailed", "WorkflowCancelled", "WorkflowTerminated",
        "WorkflowContinuedAsNew", "WorkflowTimedOut",
    } for event in events)

    def _refresh_replay_logging() -> None:
        # The resumed Python code is live before it yields its next command.
        # Read-only reconstruction and discarded-generator disposal stay quiet.
        _set_replaying(
            has_terminal_history
            or (tracked_turns is not None and tracked_turns.current.history_end_sequence is not None)
            or result_cursor < len(recorded_steps)
            or wait_yield_count < len(recorded_wait_steps)
            or pending_step_cursor < len(recorded_pending_steps)
            or selection_marker_cursor < len(selection_markers)
            or bool(pending_receivers)
            or (cancellation.delivery is not None and not cancellation_consumed)
            or len(consumed_scope_deliveries) < len(committed_scopes.deliveries)
        )

    entry = instance.run
    workflow_type = str(getattr(workflow_cls, "__workflow_name__", workflow_cls.__name__))
    try:
        entry_signature = inspect.signature(entry)
    except (TypeError, ValueError):
        raise WorkflowEntryArgumentsMismatchError(workflow_type, "signature_unavailable") from None
    try:
        entry_signature.bind(ctx, *start_input)
    except TypeError:
        raise WorkflowEntryArgumentsMismatchError(workflow_type, "argument_binding_failed") from None

    def _terminal_continuation(command: ContinueAsNew, pending_commands: list[Command]) -> list[Command]:
        _assert_no_unconsumed_history("continue as new")
        target = command.target_build
        if target is not None and not _valid_continue_as_new_target(target):
            raise ValueError("invalid_target_build: use the exact inherited or promoted target")
        if target is not None and not can_author_target:
            raise ContinueAsNewTargetUnsupported()
        if recorded_continuation is None:
            return pending_commands + [command]
        if (target or "inherited") != recorded_continuation:
            raise NonDeterministicReplayError(
                0, recorded_continuation, ["WorkflowContinuedAsNew"],
                detail="continue_as_new_target_changed: workflow chose a different build target on replay",
            )
        if recorded_build_transition or target is not None:
            if pending_commands:
                raise NonDeterministicReplayError(
                    0, "recorded continuation", ["WorkflowContinuedAsNew"],
                    detail="continue_as_new_target_changed: recorded continuation follows new commands",
                )
            return []
        return pending_commands + [command]

    def _assert_continuation_replayed() -> None:
        if recorded_continuation is not None:
            raise NonDeterministicReplayError(
                0, "recorded continuation", ["WorkflowContinuedAsNew"],
                detail="continue_as_new_target_changed: workflow finished without its recorded continuation",
            )

    # A run that finished this way before 2.62.0 still replays and answers queries.
    finished = reconstruction_only or has_terminal_history
    entry_steps: list[tuple[Any, _unyielded.StepOrigin]] | None = None if finished else []

    def _refuse_entry_steps(result: Any, raised: Exception | None = None) -> None:
        """Fail the task when a `run` without `yield` created a step that it doesn't return as its end."""
        for command, origin in entry_steps or ():
            if not (command is result and isinstance(result, ContinueAsNew)):
                raise origin.error(raised=raised)

    # Binding happens outside the application-error path. A TypeError raised
    # by a successfully bound body is still an actual workflow failure.
    try:
        _refresh_replay_logging()
        ctx._entry_steps = entry_steps
        try:
            with replay_clock.execution_scope(ctx, ctx._business_clock.initial[1], entry=True):
                gen = entry(ctx, *start_input)
        finally:
            ctx._entry_steps = None
    except (
        NonDeterministicReplayError, PayloadTypeMismatch, UpdateHandlerUnavailable, SignalHandlerUnavailable,
        SignalHandlerFailed,
    ):
        raise
    except (LocalActivityExecutionAborted, ContinueAsNewTargetUnsupported):
        raise
    except WorkflowCancelled as exc:
        return _state([_fail_workflow_from_exception(exc)])
    except Exception as exc:
        _refuse_entry_steps(None, exc)
        return _state([_fail_workflow_from_exception(exc)])
    if not hasattr(gen, "__next__"):
        _refuse_entry_steps(gen)
        _validate_workflow_result(gen, workflow_cls)
        if isinstance(gen, ContinueAsNew):
            return _state(_terminal_continuation(gen, []))
        _assert_no_unconsumed_history("complete workflow")
        _assert_continuation_replayed()
        return _state([CompleteWorkflow(result=gen)])

    lifetime.generator = gen

    refused_step: Exception | None = None  # fails the task, unlike an error of the workflow's code
    def _resume_business(function: Callable[[Any], Any], value: Any) -> Any:
        nonlocal awaited_member
        if awaited_member is not None:
            awaited_member.settle(value, failed=function == gen.throw)
            awaited_member = None
        # A run that already passed a step without `yield` goes on as it did.
        ctx._beyond_history = not ctx.logger._replaying and all(
            sequence in consumed_selection_sequences for sequence in selection_steps
        )
        command = ctx._business_clock.resume(ctx, function, value)
        _refuse_unyielded_steps(None)
        return command

    def _refuse_unyielded_steps(value: Any, raised: Exception | None = None) -> None:
        """Fail the task when a step was dropped, or stands where a plain value belongs."""
        nonlocal refused_step
        if not ctx._beyond_history:
            return
        origin = ctx._unyielded_steps[0] if ctx._unyielded_steps else _unyielded.step_origin(value)
        if origin is None and raised is not None:
            origin = _unyielded.used_as_result(raised, ctx._latest_steps)
        if origin is not None:
            refused_step = origin.error(raised=raised)
            raise refused_step

    _set_replaying(True)

    next_value: Any = None
    first = True
    pending: list[Command] = []
    advanced_cmd: Any = None
    terminal_condition_reopen_cmd: WaitCondition | None = None
    # The first open of the chain a terminal reopen cleanup belongs to (#258).
    terminal_condition_chain_first: Mapping[str, Any] | None = None
    # Its terminal position proves whether a different-process duplicate belongs.
    terminal_condition_chain_current: Mapping[str, Any] | None = None
    version_decisions: dict[str, int] = {}
    # Whether this run raises an all-group's first recorded member failure
    # (sdk-python#307). Decided once, at the run's first ordinary all-group:
    # True when the group is preceded by PARALLEL_FAILURE_ORDER_MARKER or is
    # scheduled now, False when it was recorded without the marker.
    recorded_failure_order: bool | None = None

    def _version_error(detail: str, step: _RecordedStep | None = None) -> NonDeterministicReplayError:
        return NonDeterministicReplayError(
            step.workflow_sequence if step is not None else authored_sequence,
            "compatible version marker",
            step.event_types if step is not None else [],
            detail=detail,
        )

    def _recorded_version(step: _RecordedStep) -> int:
        if step.history_index is None:
            raise _version_error("Version marker is missing its history position.", step)
        payload = events[step.history_index].get("payload") or {}
        version = payload.get("version")
        if type(version) is not int:
            raise _version_error("Version marker must contain an integer version.", step)
        change_id = payload.get("change_id")
        if not isinstance(change_id, str) or not change_id.strip():
            raise _version_error("Version marker must retain a non-empty change ID.", step)
        minimum, maximum = payload.get("min_supported"), payload.get("max_supported")
        if (type(minimum) is not int or type(maximum) is not int
                or not minimum <= version <= maximum):
            raise _version_error("Recorded version marker has an invalid supported range.", step)
        return version

    def _consume_duplicate_version_markers() -> None:
        nonlocal result_cursor, authored_sequence
        if not version_decisions:
            return
        while result_cursor < len(recorded_steps):
            step = recorded_steps[result_cursor]
            change_id = step.details.get("change_id")
            if step.shape != "version marker" or change_id not in version_decisions:
                return
            if _next_unconsumed_recorded_step() is not step:
                return
            version = _recorded_version(step)
            if version != version_decisions[change_id]:
                raise _version_error(f"Conflicting recorded decisions for change ID {change_id!r}.", step)
            # Earlier SDKs emitted a marker for every invocation. Consume these
            # aliases while retaining their physical positions for cancellation
            # and prepared operations. The stored history itself is unchanged.
            result_cursor += 1
            authored_sequence = max(authored_sequence, step.workflow_sequence + 1)

    def _resolve_version(command: RecordVersionMarker) -> Any:
        nonlocal result_cursor, authored_sequence
        change_id = command.change_id
        if not isinstance(change_id, str) or not change_id.strip():
            raise _version_error("Version markers require a stable non-empty change ID.")
        if (type(command.min_supported) is not int or type(command.max_supported) is not int
                or command.min_supported > command.max_supported):
            raise _version_error(f"Invalid supported range for change ID {change_id!r}.")
        decision = version_decisions.get(change_id)
        step = _next_unconsumed_recorded_step()
        if decision is not None:
            version = decision
        elif (
            tracked_turns is not None and command.result_kind in ("patched", "deprecate_patch")
            and tracked_turns.staged(change_id) and (
                step is None or step.shape != "version marker" or step.details.get("change_id") != change_id
                or step.history_index is None
                or not tracked_turns.recorded_marker_in_current_turn(events[step.history_index])
            )
        ):
            version, record = tracked_turns.new_decision(change_id)
            if record:
                _set_replaying(False)
                pending.append(replace(command, version=version))
                _skip_update_requests()
                authored_sequence += 1
        elif (
            tracked_turns is None and command.result_kind in ("patched", "deprecate_patch")
            and change_id in staged_patch_ids
            and (step is None or step.shape != "version marker" or step.details.get("change_id") != change_id)
        ):
            version = -1
        elif step is not None and step.shape == "version marker":
            _assert_step_matches(command, step)
            if (
                tracked_turns is not None and step.history_index is not None
                and not tracked_turns.recorded_marker_in_current_turn(events[step.history_index])
            ):
                raise _version_error("The version marker belongs to a different logical workflow turn.", step)
            version = _recorded_version(step)
            result_cursor += 1
            authored_sequence = max(authored_sequence, step.workflow_sequence + 1)
        elif step is not None or (cancellation.delivery is not None and not cancellation_consumed) or any(
            sequence not in consumed_scope_deliveries for sequence in committed_scopes.deliveries
        ) or any(_history_event_type(event) in {
            "WorkflowCompleted", "WorkflowFailed", "WorkflowCancelled", "WorkflowTerminated",
            "WorkflowContinuedAsNew", "WorkflowTimedOut",
        } for event in events):
            # An unmarked recorded command proves this history passed the new
            # patch site. Leave that command available for its original call.
            version = -1
        else:
            version = command.version
            if type(version) is not int:
                raise _version_error(f"Invalid version for change ID {change_id!r}.")
            _set_replaying(False)
            pending.append(command)
            _skip_update_requests()
            authored_sequence += 1
        if not command.min_supported <= version <= command.max_supported:
            raise _version_error(
                f"Recorded version {version} for change ID {change_id!r} is outside "
                f"the supported range {command.min_supported}..{command.max_supported}.", step,
            )
        version_decisions.setdefault(change_id, version)
        return _version_marker_result(command, version)

    def _ordinary_all_group(command: Any) -> bool:
        """A remote all-group whose failure selection the run's marker decides."""
        if not isinstance(command, list):
            return False
        try:
            leaves = _parallel_leaves(command)
        except (TypeError, ValueError):
            return False
        if any(isinstance(leaf, WaitCondition | RecordLocalActivity) for leaf in leaves) or (
            prepare_local_activities and _contains_local_activity(command)
        ):
            return False
        # A group of timers alone cannot fail, so it does not decide the rule.
        return any(isinstance(leaf, ScheduleActivity | StartChildWorkflow) for leaf in leaves)

    def _resolve_failure_order() -> bool:
        """Read or record the run's failure-order marker at its first all-group.

        A run whose first all-group was recorded without the marker was
        scheduled by an earlier worker, and keeps that worker's failure
        selection for its whole life, on every later task, query and update.
        A run reaching its first all-group now records the marker directly
        before scheduling it. No all-group of the run has produced an outcome
        before that point, so no earlier task can have chosen a failure under
        the other rule. Recording follows ``record_parallel_failure_order``.
        A run with a cancellation request that may replace the group records
        no marker and keeps the earlier rule.
        """
        nonlocal result_cursor, authored_sequence
        marker = RecordVersionMarker(
            change_id=PARALLEL_FAILURE_ORDER_MARKER, version=1, min_supported=1, max_supported=1,
        )
        # The marker is the next authored step; an open select() loser or
        # condition wait recorded earlier can still be unconsumed.
        step = recorded_steps[result_cursor] if result_cursor < len(recorded_steps) else None
        if (step is not None and step.shape == "version marker"
                and step.details.get("change_id") == PARALLEL_FAILURE_ORDER_MARKER):
            _assert_step_matches(marker, step)
            if _recorded_version(step) != 1:
                raise _version_error("Unsupported parallel failure order marker version.", step)
            result_cursor += 1
            authored_sequence = max(authored_sequence, step.workflow_sequence + 1)
            return True
        step = _next_unconsumed_recorded_step()
        closed = any(_history_event_type(event) in {
            "WorkflowCompleted", "WorkflowFailed", "WorkflowCancelled", "WorkflowTerminated",
            "WorkflowContinuedAsNew", "WorkflowTimedOut",
        } for event in events)
        interrupting = cancellation.request is not None or any(
            sequence not in consumed_scope_deliveries for sequence in committed_scopes.deliveries
        )
        if record_parallel_failure_order and step is None and not closed and not interrupting:
            pending.append(marker)
            _skip_update_requests()
            authored_sequence += 1
            return True
        # Keep the earlier rule when the group was recorded without a marker,
        # recording is off, or cancellation may replace the group.
        return False

    def _parallel_leaf_kind(command: Any) -> str:
        if isinstance(command, ScheduleActivity | RecordLocalActivity):
            return "activity"
        if isinstance(command, StartTimer):
            return "timer"
        if isinstance(command, StartChildWorkflow):
            return "child"
        if isinstance(command, WaitCondition):
            return "condition"
        if isinstance(command, NexusServiceCall):
            raise TypeError("Nexus service calls must be yielded one at a time")
        if isinstance(command, DurableOperationHandle):
            raise TypeError(
                f"member {command.key!r} of an earlier selection can't be a member again: "
                "await its handle, or pass a new operation"
            )
        if isinstance(command, SignalExternalWorkflow):
            raise TypeError("external workflow signals must be yielded one at a time")
        raise TypeError(
            "parallel groups support activities, timers, child workflows, "
            f"conditions, and nested lists: {command!r}"
        )

    def _parallel_leaves(commands: list[Any], *, nested: bool = False) -> list[Any]:
        if nested and not commands:
            raise ValueError("nested parallel workflow groups must contain at least one operation")
        leaves: list[Any] = []
        for command in commands:
            if isinstance(command, list):
                leaves.extend(_parallel_leaves(command, nested=True))
            else:
                _parallel_leaf_kind(command)
                leaves.append(command)
        if len(leaves) > 1000:
            raise ValueError("parallel workflow group exceeds the deterministic limit of 1000 operations")
        return leaves

    def _parallel_group_kind(commands: list[Any]) -> str:
        kinds = {_parallel_leaf_kind(command) for command in commands if not isinstance(command, list)}
        for command in commands:
            if isinstance(command, list):
                kinds.update(_parallel_leaf_kind(leaf) for leaf in _parallel_leaves(command, nested=True))
        return next(iter(kinds)) if len(kinds) == 1 else "mixed"

    def _parallel_group_entry(
        base_sequence: int, size: int, index: int, kind: str, requested: ParallelFailurePolicy | None,
    ) -> dict[str, Any]:
        prefix = {
            "activity": "parallel-activities",
            "child": "parallel-children",
            "timer": "parallel-timers",
            "condition": "parallel-conditions",
            "mixed": "parallel-calls",
        }[kind]
        entry: dict[str, Any] = {
            "parallel_group_id": f"{prefix}:{base_sequence}:{size}",
            "parallel_group_kind": kind,
            "parallel_group_base_sequence": base_sequence,
            "parallel_group_size": size,
            "parallel_group_index": index,
        }
        key = (entry["parallel_group_id"], kind, base_sequence, size)
        if key in recorded_group_policies:
            policy = recorded_group_policies[key]
        elif any(base_sequence <= step.workflow_sequence < base_sequence + size
                 for step in recorded_steps + recorded_wait_steps + recorded_pending_steps):
            # Histories predating group metadata also keep their recorded semantics.
            policy = None
        else:
            policy = requested
        if requested is not None and policy != requested:
            raise NonDeterministicReplayError(
                base_sequence, f"parallel group using {requested}", [],
                detail="authored failure policy differs from recorded parallel group policy",
            )
        if policy is not None:
            entry["parallel_group_policy"] = policy
        return entry

    def _annotate_parallel_commands(
        commands: list[Any],
        base_sequence_override: int | None = None,
        *,
        requested: ParallelFailurePolicy | None = None,
    ) -> tuple[list[Any], list[Any]]:
        leaves = _parallel_leaves(commands)
        if not leaves:
            return [], []
        candidates = _unconsumed_recorded_steps()
        if base_sequence_override is not None:
            base_sequence = base_sequence_override
        elif cancellation.request is not None or allow_cancellation_scope_authoring:
            base_sequence = current_call_sequence
        elif candidates:
            base_sequence = candidates[0].workflow_sequence
        else:
            recorded_sequences = [
                step.workflow_sequence for step in recorded_steps + recorded_wait_steps + recorded_pending_steps
            ]
            base_sequence = max(
                [*recorded_sequences, *consumed_policy_sequences, *consumed_selection_sequences,
                 *reopened_members.sequences], default=0,
            ) + len(pending) + 1

        def _build(group: list[Any], group_base: int) -> tuple[list[Any], list[Any]]:
            size = len(_parallel_leaves(group, nested=group is not commands))
            kind = _parallel_group_kind(group)
            annotated: list[Any] = []
            shape: list[Any] = []
            cursor = 0
            for command in group:
                if isinstance(command, list):
                    nested_commands, nested_shape = _build(command, group_base + cursor)
                    for offset, nested_command in enumerate(nested_commands):
                        nested_command._parallel_group_path.insert(
                            0,
                            _parallel_group_entry(group_base, size, cursor + offset, kind, requested),
                        )
                    annotated.extend(nested_commands)
                    shape.append(nested_shape)
                    cursor += len(nested_commands)
                    continue
                occurrence = copy(command)
                occurrence._parallel_group_path = [_parallel_group_entry(group_base, size, cursor, kind, requested)]
                annotated.append(occurrence)
                shape.append(None)
                cursor += 1
            return annotated, shape

        return _build(commands, base_sequence)

    def _selection_leaf_identity(kind: str, sequence: int) -> str:
        identity_fields = {
            "activity": ("activity_execution_id",),
            "timer": ("timer_id",),
            "child": ("child_workflow_run_id",),
            "signal": ("signal_wait_id",),
            "condition": ("condition_wait_id",),
        }
        field_names = identity_fields.get(kind, ())
        opening = selection_opening_payloads.get(sequence, {})
        identity = next(
            (
                value
                for field_name in field_names
                if isinstance((value := opening.get(field_name)), str) and value
            ),
            None,
        )
        if identity is None:
            raise NonDeterministicReplayError(
                sequence,
                f"durable {kind} resource identity from scheduled/open history",
                event_types_by_sequence.get(sequence, ["SelectionResolved"]),
                detail="selection member history is missing its canonical operation identity",
            )

        for payload in selection_payloads.get(sequence, []):
            recorded_identity = next(
                (
                    value
                    for field_name in field_names
                    if isinstance((value := payload.get(field_name)), str) and value
                ),
                None,
            )
            if recorded_identity != identity:
                raise NonDeterministicReplayError(
                    sequence,
                    f"stable durable {kind} operation identity",
                    event_types_by_sequence.get(sequence, ["SelectionResolved"]),
                    detail=(
                        "selection opening and later history disagree on the "
                        "canonical operation identity"
                    ),
                )
        return identity

    def _selection_identity(kind: str, base_sequence: int, size: int) -> str:
        if kind == "group":
            return f"group:{base_sequence}:{size}"
        if size == 1:
            return _selection_leaf_identity(kind, base_sequence)
        raise NonDeterministicReplayError(
            base_sequence,
            f"durable {kind} resource identity from scheduled/open history",
            ["SelectionResolved"],
            detail="selection member history is missing its canonical operation identity",
        )

    def _assert_condition_selection_terminal_path(sequence: int) -> None:
        for payload in selection_condition_terminal_payloads.get(sequence, []):
            raw_path = payload.get("parallel_group_path")
            if (
                not isinstance(raw_path, list)
                or not raw_path
                or not all(isinstance(entry, Mapping) for entry in raw_path)
            ):
                raise NonDeterministicReplayError(
                    sequence,
                    "condition terminal history with its durable selection path",
                    event_types_by_sequence.get(sequence, ["SelectionResolved"]),
                    detail="terminal condition selection history is missing parallel_group_path",
                )

    def _selection_member_value(
        base_sequence: int,
        size: int,
        shape: list[Any] | None,
        *,
        outcome: str | None = None,
        resolution_sequence: int | None = None,
        leaves: Sequence[Any] | None = None,
    ) -> tuple[bool, Any, BaseException | None]:
        if outcome == "failed":
            if resolution_sequence is None:
                return False, None, None
            value = selection_resolutions.get(resolution_sequence)
            return (
                (True, None, value)
                if isinstance(value, BaseException)
                else (False, None, None)
            )
        if outcome is None:
            for sequence, value in selection_resolutions.items():
                if (
                    base_sequence <= sequence < base_sequence + size
                    and isinstance(value, BaseException)
                ):
                    return True, None, value
        values: list[Any] = []
        for sequence in range(base_sequence, base_sequence + size):
            if sequence not in selection_resolutions:
                return False, None, None
            value = selection_resolutions[sequence]
            if isinstance(value, BaseException):
                return True, None, value
            values.append(value)
        if leaves is not None:
            # A binding mismatch faults the workflow task (PayloadTypeMismatch).
            values = [
                _bind_result(
                    leaf, value, base_sequence + offset,
                    history_index=selection_resolution_indexes.get(base_sequence + offset),
                )
                for offset, (leaf, value) in enumerate(zip(leaves, values, strict=True))
            ]
        if shape is None:
            return True, values[0], None
        return True, _parallel_result_shape(shape, values), None

    def _scoped_wait_cancellation_for_handle(handle: DurableOperationHandle) -> ScopedCancellationContext | None:
        """The delivered scope context of a member wait its scope cancelled (Server #1808)."""
        for event in events:
            payload = event.get("payload") or {}
            sequence = _workflow_sequence(payload)
            if (sequence is None or not handle.base_sequence <= sequence < handle.base_sequence + handle.size
                    or not scoped_wait_cancellation(event)):
                continue
            context = ctx._scope_cancellation_states.get(scope_history.memberships.get(sequence, "root"))
            if context is None:
                raise NonDeterministicReplayError(
                    sequence, "consumed scope delivery", ["CancellationScopeDelivered"],
                    detail="a selection member's scoped wait cancellation precedes its scope's delivery",
                )
            return context
        return None

    def _abandoned_activity_cancellation_for_handle(
        handle: DurableOperationHandle,
    ) -> ScopedCancellationContext | None:
        """The delivered scope context of an abandoned member activity (Server #1808).

        A scope's delivery leaves a scoped ``abandon`` activity running. An
        outcome recorded before the delivery is the await's result; without
        one, the await raises the scoped cancellation, and an outcome
        recorded later never changes that.
        """
        operation = handle.operation
        if (not isinstance(operation, ScheduleActivity)
                or _canonical_activity_policy(operation.cancellation_policy) != "abandon"):
            return None
        scope_id = scope_history.memberships.get(handle.base_sequence, "root")
        delivered_at = scope_delivery_indexes.get(scope_id)
        context = ctx._scope_cancellation_states.get(scope_id)
        if scope_id == "root" or delivered_at is None or context is None:
            return None
        if any(_history_event_type(event) in _ACTIVITY_OUTCOMES
               and _workflow_sequence(event.get("payload") or {}) == handle.base_sequence
               for event in events[:delivered_at]):
            return None
        return context

    def _selection_cancellation_for_handle(
        handle: DurableOperationHandle,
    ) -> dict[str, Any] | None:
        payload = cancelled_selection_members.get(
            (handle.selection_group_id, handle.base_sequence)
        )
        if payload is None:
            return None
        expected = {
            "selection_group_id": handle.selection_group_id,
            "member_key": handle.key,
            "member_index": handle.index,
            "member_base_sequence": handle.base_sequence,
            "member_size": handle.size,
            "operation_kind": handle.kind,
            "operation_identity": handle.identity,
        }
        for field_name, expected_value in expected.items():
            if payload.get(field_name) != expected_value:
                raise NonDeterministicReplayError(
                    handle.base_sequence,
                    "SelectionOperationCancelled matching the authored selection handle",
                    ["SelectionOperationCancelled"],
                    detail=f"cancellation field {field_name} does not match the durable member",
                )
        return payload

    def _assert_authored_selection_handle(handle: DurableOperationHandle) -> None:
        if authored_selection_handles.get(id(handle)) is not handle:
            raise ValueError("durable operation handle was not authored by the current workflow replay")

    def _validate_selection_cancellations(
        handles: Mapping[int | str, DurableOperationHandle],
    ) -> None:
        if not handles:
            return
        group_id = next(iter(handles.values())).selection_group_id
        handles_by_base = {handle.base_sequence: handle for handle in handles.values()}
        for key, _payload in cancelled_selection_members.items():
            recorded_group, member_base = key
            if recorded_group != group_id:
                continue
            handle = handles_by_base.get(member_base)
            if handle is None:
                raise NonDeterministicReplayError(
                    member_base,
                    "SelectionOperationCancelled matching an authored selection handle",
                    ["SelectionOperationCancelled"],
                    detail="cancellation member base does not name an authored member",
                )
            _selection_cancellation_for_handle(handle)
            validated_selection_cancellations.add(key)

    def _validated_selection_resolution(
        marker: Mapping[str, Any],
        winner: DurableOperationHandle,
        group_base: int,
        group_size: int,
    ) -> tuple[int, int | None]:
        expected = {
            "selection_group_id": winner.selection_group_id,
            "selection_group_base_sequence": group_base,
            "selection_group_size": group_size,
            "member_key": winner.key,
            "member_index": winner.index,
            "member_base_sequence": winner.base_sequence,
            "member_size": winner.size,
            "operation_kind": winner.kind,
            "operation_identity": winner.identity,
        }
        for field_name, expected_value in expected.items():
            if marker.get(field_name) != expected_value:
                raise NonDeterministicReplayError(
                    winner.base_sequence,
                    "SelectionResolved matching the authored member and durable identity",
                    ["SelectionResolved"],
                    detail=f"winner field {field_name} does not match workflow code/history",
                )

        outcome = marker.get("outcome")
        if outcome not in ("completed", "failed"):
            raise NonDeterministicReplayError(
                winner.base_sequence,
                "SelectionResolved outcome completed or failed",
                ["SelectionResolved"],
            )
        resolution_id = marker.get("resolution_event_id")
        resolution_type = marker.get("resolution_event_type")
        if not isinstance(resolution_id, str) or not resolution_id or not isinstance(resolution_type, str):
            raise NonDeterministicReplayError(
                winner.base_sequence,
                "SelectionResolved bound to a durable terminal event id/type",
                ["SelectionResolved"],
            )

        failure_types = {
            "ActivityFailed",
            "ActivityCancelled",
            "ActivityTimedOut",
            "ChildRunFailed",
            "ChildRunCancelled",
            "ChildRunTerminated",
        }
        success_types = {
            "ActivityCompleted",
            "ChildRunCompleted",
            "TimerFired",
            "SignalApplied",
            "ConditionWaitSatisfied",
            "ConditionWaitTimedOut",
        }
        terminal_types = failure_types if outcome == "failed" else success_types
        candidates: list[tuple[str, str, int, int]] = []
        reference_count = 0
        for index, event in enumerate(events):
            event_type = _history_event_type(event)
            if event_type == resolution_type and (event.get("id") or event.get("event_id")) == resolution_id:
                reference_count += 1
            payload = event.get("payload") or {}
            if event_type not in terminal_types or not isinstance(payload, Mapping):
                continue
            sequence = _workflow_sequence(payload)
            if (
                sequence is None
                or sequence < winner.base_sequence
                or sequence >= winner.base_sequence + winner.size
            ):
                continue
            event_id = event.get("id") or event.get("event_id")
            if not isinstance(event_id, str) or not event_id:
                raise NonDeterministicReplayError(
                    winner.base_sequence,
                    "terminal selection history with a durable event id",
                    [event_type or "<unknown>"],
                )
            candidates.append((event_id, event_type, sequence, index))

        resolution = candidates[0] if outcome == "failed" and candidates else (
            candidates[-1] if candidates else None
        )
        if resolution is None or resolution[0] != resolution_id or resolution[1] != resolution_type:
            raise NonDeterministicReplayError(
                winner.base_sequence,
                "SelectionResolved referencing the event that made its member terminal",
                ["SelectionResolved"],
            )
        return resolution[2], resolution[3] if reference_count == 1 else None

    def _annotate_selection(
        group: SelectGroup,
        marker: Mapping[str, Any] | None,
    ) -> tuple[list[Any], dict[int | str, DurableOperationHandle], dict[int | str, list[Any] | None]]:
        candidates = _unconsumed_recorded_steps()
        if marker is not None:
            base_sequence = _parallel_group_integer(marker, "selection_group_base_sequence")
            if base_sequence is None:
                raise NonDeterministicReplayError(
                    0,
                    "SelectionResolved with a positive group base sequence",
                    ["SelectionResolved"],
                )
        elif cancellation.request is not None or allow_cancellation_scope_authoring:
            base_sequence = current_call_sequence
        elif candidates:
            base_sequence = candidates[0].workflow_sequence
        elif any(sequence not in consumed_selection_sequences for sequence in selection_steps):
            base_sequence = min(
                sequence for sequence in selection_steps if sequence not in consumed_selection_sequences
            )
        else:
            recorded_sequences = [
                step.workflow_sequence for step in recorded_steps + recorded_wait_steps + recorded_pending_steps
            ]
            recorded_sequences.extend(consumed_selection_sequences)
            recorded_sequences.extend(reopened_members.sequences)
            base_sequence = max(recorded_sequences, default=0) + len(pending) + 1

        member_specs: list[tuple[int | str, int, int, str, Any, list[Any] | None, list[Any]]] = []
        flat_cursor = 0
        all_leaves: list[Any] = []
        for member_index, (key, operation) in enumerate(group.operations):
            member_base = base_sequence + flat_cursor
            if isinstance(operation, list):
                annotated, shape = _annotate_parallel_commands(operation, member_base)
            else:
                _parallel_leaf_kind(operation)
                occurrence = copy(operation)
                occurrence._parallel_group_path = []
                annotated = [occurrence]
                shape = None
            if not annotated:
                raise ValueError("durable selection members must contain at least one operation")
            member_kind = "group" if isinstance(operation, list) else _parallel_leaf_kind(operation)
            member_specs.append((key, member_index, member_base, member_kind, operation, shape, annotated))
            all_leaves.extend(annotated)
            flat_cursor += len(annotated)

        if not all_leaves:
            raise ValueError("durable selection requires at least one operation")
        group_kind = _parallel_group_kind([operation for _, operation in group.operations])
        group_id = f"select-calls:{base_sequence}:{len(all_leaves)}"
        if marker is not None and marker.get("selection_group_id") != group_id:
            raise NonDeterministicReplayError(
                base_sequence,
                group_id,
                ["SelectionResolved"],
                detail=f"history selected group {marker.get('selection_group_id')!r}",
            )

        handles: dict[int | str, DurableOperationHandle] = {}
        shapes: dict[int | str, list[Any] | None] = {}
        annotated_leaves: list[Any] = []
        flat_cursor = 0
        for key, member_index, member_base, member_kind, operation, shape, annotated in member_specs:
            member_size = len(annotated)
            for offset, leaf in enumerate(annotated):
                outer = {
                    "parallel_group_id": group_id,
                    "parallel_group_kind": group_kind,
                    "parallel_group_mode": "select",
                    "parallel_group_base_sequence": base_sequence,
                    "parallel_group_size": len(all_leaves),
                    "parallel_group_index": flat_cursor + offset,
                    "selection_member_key": key,
                    "selection_member_index": member_index,
                    "selection_member_base_sequence": member_base,
                    "selection_member_size": member_size,
                    "selection_member_kind": member_kind,
                }
                leaf._parallel_group_path.insert(0, outer)
                annotated_leaves.append(leaf)
            identity = (
                _selection_identity(member_kind, member_base, member_size)
                if marker is not None or member_kind == "group"
                else f"{member_kind}:{member_base}"
            )
            handle = DurableOperationHandle(
                key=key,
                index=member_index,
                kind=member_kind,
                identity=identity,
                base_sequence=member_base,
                size=member_size,
                selection_group_id=group_id,
                operation=operation,
            )
            handles[key] = handle
            authored_selection_handles[id(handle)] = handle
            shapes[key] = shape
            flat_cursor += member_size
        _validate_selection_cancellations(handles)
        consumed_selection_sequences.update(range(base_sequence, base_sequence + len(all_leaves)))
        return annotated_leaves, handles, shapes

    def _parallel_result_shape(shape: list[Any], values: Iterable[Any]) -> list[Any]:
        iterator = iter(values)

        def _build(group_shape: list[Any]) -> list[Any]:
            return [next(iterator) if member is None else _build(member) for member in group_shape]

        result = _build(shape)
        try:
            next(iterator)
        except StopIteration:
            return result
        raise RuntimeError("parallel result shape did not consume every durable result")

    def _condition_wait_has_pending_receivers(condition_wait_id: str | None) -> bool:
        if condition_wait_id is None:
            return False
        return any(receiver.condition_wait_id == condition_wait_id for receiver in pending_receivers)

    def _consume_terminal_condition_reopens() -> None:
        nonlocal wait_yield_count
        if terminal_condition_reopen_cmd is None:
            return
        while wait_yield_count < len(wait_opened):
            opened = wait_opened[wait_yield_count]
            if not _same_logical_condition_wait(
                opened, terminal_condition_reopen_cmd, chain_first=terminal_condition_chain_first,
                chain_current=terminal_condition_chain_current, next_index=wait_yield_count,
            ):
                break
            opened_id = opened.get("condition_wait_id")
            if not isinstance(opened_id, str):
                break
            if opened_id in wait_resolutions or _condition_wait_has_pending_receivers(opened_id):
                break
            wait_yield_count += 1

    def _skip_update_requests() -> None:
        """Step past sequences that an update handler's scope requests or a reopened condition took."""
        nonlocal authored_sequence
        while authored_sequence in update_requests or authored_sequence in reopened_members.sequences:
            authored_sequence += 1

    def _cancellation_boundary(command: Any) -> CancellationDelivery | None:
        nonlocal authored_sequence, current_call_sequence
        if cancellation.request is None and not prepare_local_activities and not allow_cancellation_scope_authoring:
            return None
        _skip_update_requests()
        current_call_sequence = authored_sequence
        kind: str | None = None
        span = 1
        operation_sequence: int | None = None
        operation_span = 1
        if isinstance(command, ScheduleActivity):
            kind = "activity"
        elif isinstance(command, RecordLocalActivity):
            kind = "local_activity"
        elif isinstance(command, StartTimer):
            kind = "timer"
        elif isinstance(command, StartChildWorkflow):
            kind = "child"
        elif isinstance(command, NexusServiceCall):
            original = details_by_sequence.get(current_call_sequence, {})
            mode = command.mode if command.mode is not None else original.get("operation_mode", "sync")
            wait_for = command.wait_for if command.wait_for is not None else original.get("wait_for", "completed")
            legacy_result = any(
                _history_event_type(event) == "SideEffectRecorded"
                and _workflow_sequence(event.get("payload") or {}) == current_call_sequence
                for event in events
            )
            if mode == "sync" and wait_for == "completed" and not legacy_result:
                kind = "service_operation"
        elif isinstance(command, WaitCondition):
            has_recorded_open = any(
                _history_event_type(event) == "ConditionWaitOpened"
                and _workflow_sequence(event.get("payload") or {}) == current_call_sequence
                for event in events
            )
            # A wait that already held recorded nothing. The opening or the
            # cancellation at this sequence then belongs to the next call.
            if not _already_true_and_unrecorded(command) and (has_recorded_open or (
                cancellation.delivery is not None and cancellation.delivery.sequence == current_call_sequence
                and cancellation.delivery.call_kind == "condition"
            ) or not command.predicate()):
                kind = "condition"
        elif isinstance(command, list):
            kind = "parallel"
            span = len(_parallel_leaves(command))
        elif isinstance(command, SelectGroup):
            kind = "parallel"
            span = sum(len(_parallel_leaves(operation)) if isinstance(operation, list) else 1
                       for _, operation in command.operations)
        elif isinstance(command, DurableOperationHandle):
            kind = "selection_handle"
            operation_sequence = command.base_sequence
            operation_span = command.size
        if kind != "selection_handle" and (kind is not None or isinstance(
            command, RecordSideEffect | RecordVersionMarker | UpsertMemo | UpsertSearchAttributes | NexusServiceCall
            | SignalExternalWorkflow | _OpenCancellationScope | RequestScopeCancellation,
        )):
            authored_sequence += span
        if kind is None or span == 0 or cancellation.request is None and not allow_cancellation_scope_delivery:
            return None
        return CancellationDelivery(
            cancellation.request.request_id if cancellation.request is not None else "candidate-scope-boundary",
            current_call_sequence, kind, span,
            operation_sequence, operation_span,
        )

    def _contains_local_activity(operation: Any) -> bool:
        if isinstance(operation, RecordLocalActivity):
            return True
        if isinstance(operation, list):
            return any(_contains_local_activity(member) for member in operation)
        if isinstance(operation, SelectGroup):
            return any(_contains_local_activity(member) for _, member in operation.operations)
        return False

    def _cancelled_scope_step(operation: Any) -> ScopedCancellationContext | None:
        """The cancellation of the scope that a new step joins, if the workflow already received it.

        The Server admits no step there, except cleanup with the delivery's
        proof, so the step returns the cancellation and isn't sent
        (durable-workflow/.github#916).
        """
        if not ctx._scope_cancellation_states:
            return None
        if isinstance(operation, _OpenCancellationScope):
            scopes = [operation.parent_scope_id]
        elif isinstance(operation, list | SelectGroup | ScheduleActivity | RecordLocalActivity | StartTimer
                        | StartChildWorkflow | WaitCondition):
            members = [member for _, member in operation.operations] if isinstance(operation, SelectGroup) else [
                operation]
            leaves = [leaf for member in members
                      for leaf in (_parallel_leaves(member) if isinstance(member, list) else [member])]
            scopes = [getattr(leaf, "_cancellation_scope_id", "root") for leaf in leaves
                      if getattr(leaf, "_cancellation_cleanup", None) is None]
        else:
            return None
        cancelled = next((scope for scope in scopes if scope in ctx._scope_cancellation_states), None)
        if cancelled is None:
            return None
        recorded = _next_unconsumed_recorded_step()
        if recorded is not None and recorded.details.get("cancellation_scope_id") == cancelled:
            return None
        if isinstance(operation, WaitCondition):
            try:
                if operation.predicate():
                    return None  # A wait that already holds opens nothing.
            except Exception:
                return None  # The wait itself reports it.
        return ctx._scope_cancellation_states[cancelled]

    def _scope_member_refusal(operation: Any) -> CancellationScopeNotSupported | None:
        """Refuse what Native's scope contract cannot cancel, at the call that starts it."""
        if isinstance(operation, _OpenCancellationScope) and not allow_cancellation_scope_authoring:
            return CancellationScopeNotSupported(
                "cancellation_scope_execution_not_supported",
                "cancellation scopes need a Server that advertises cancellation_scopes version 1 and a worker "
                "registered with the cooperative_cancellation capability",
            )
        capability = ctx._cancellation_scope_capability
        if capability is None:
            return None
        if isinstance(operation, list):
            members: list[Any] = list(operation)
        elif isinstance(operation, SelectGroup):
            members = [member for _, member in operation.operations]
        else:
            members = [operation]
        for member in members:
            if isinstance(member, list | SelectGroup | _ParallelGroup):
                refusal = _scope_member_refusal(
                    list(member.operations) if isinstance(member, _ParallelGroup) else member,
                )
                if refusal is not None:
                    return refusal
                continue
            scope_id = getattr(member, "_cancellation_scope_id", "root")
            if scope_id == "root":
                continue
            kind: str | None = None
            policy: str | None = None
            policies: frozenset[str] = frozenset()
            if isinstance(member, WaitCondition) and "condition_wait" not in capability.member_kinds:
                # Native 3.63.0 lists condition_wait (Server #1808).
                return CancellationScopeNotSupported(
                    "cancellation_scope_member_not_supported",
                    "a condition wait can join a cancellation scope only when the Server lists condition_wait "
                    "as a scope member; wait outside the scope",
                )
            if isinstance(member, RecordLocalActivity):
                return CancellationScopeNotSupported(
                    "cancellation_scope_member_not_supported",
                    "a local activity cannot join a cancellation scope; use a remote activity or call it "
                    "outside the scope",
                )
            if isinstance(member, ScheduleActivity):
                kind, policies = "activity", capability.activity_cancellation_policies
                policy = _canonical_activity_policy(member.cancellation_policy) or "try_cancel"
                if policy == "abandon" and "abandon" not in policies:
                    # Native 3.67.0 lists abandon (Server #1808). Its
                    # schedule_to_close_timeout is required when the call
                    # is made.
                    return CancellationScopeNotSupported(
                        "cancellation_scope_activity_abandon_not_supported",
                        "a scoped activity can use the abandon cancellation policy only when the Server lists "
                        "abandon in activity_cancellation_policies; use try_cancel or wait_cancellation_completed, "
                        "or start it outside the scope",
                    )
            elif isinstance(member, StartTimer):
                kind = "timer"
            elif isinstance(member, StartChildWorkflow):
                kind, policies = "child_workflow", capability.child_cancellation_policies
                policy = _canonical_child_policies({"cancellation_policy": member.cancellation_policy}).get(
                    "cancellation_policy", "abandon",
                )
            if kind is not None and kind not in capability.member_kinds:
                return CancellationScopeNotSupported(
                    "cancellation_scope_member_not_supported",
                    f"the Server does not list {kind} as a cancellation scope member",
                )
            if policy is not None and policy not in policies:
                return CancellationScopeNotSupported(
                    "cancellation_scope_policy_not_supported",
                    f"the Server does not list the {policy} policy for a scoped {kind}",
                )
        return None

    def _validate_local_activity_policies(operation: Any) -> None:
        if isinstance(operation, RecordLocalActivity) and operation._cancellation_cleanup is not None and (
            not prepare_local_activities
        ):
            raise LocalActivityExecutionAborted("scoped cleanup requires prepared callback admission")
        if isinstance(operation, RecordLocalActivity) and operation.cancellation_policy is not None:
            if (
                not prepare_local_activities
                or operation.cancellation_policy not in local_activity_cancellation_policies
            ):
                raise LocalActivityExecutionAborted(
                    "prepared_local_activity_cancellation_policy_not_supported: "
                    f"{operation.cancellation_policy} requires installed Server discovery and a prepared consumer",
                )
        elif isinstance(operation, list):
            for member in operation:
                _validate_local_activity_policies(member)
        elif isinstance(operation, SelectGroup):
            for _, member in operation.operations:
                _validate_local_activity_policies(member)

    def _prepared_call(command: RecordLocalActivity, sequence: int) -> PreparedLocalActivityCall:
        cleanup: dict[str, str] | None = None
        scoped_context = ctx._cancellation_context
        if isinstance(scoped_context, ScopedCancellationContext):
            proof = ctx._scope_cleanup_proofs.get(scoped_context.scope_id)
            matches = [delivery for number, delivery in committed_scopes.deliveries.items()
                       if number in consumed_scope_deliveries and proof is not None
                       and delivery.event["id"] == proof["delivery_history_event_id"]]
            if (ctx._cancellation_shield_depth < 1 or command._cancellation_cleanup != proof
                or len(matches) != 1 or proof is None
                or command._cancellation_scope_id != scoped_context.scope_id
                or sequence < matches[0].boundary.sequence + matches[0].boundary.sequence_span):
                raise LocalActivityExecutionAborted("scoped cleanup requires its consumed original delivery")
            original, authority = scope_states[matches[0].context.scope_id][scoped_context.scope_id]
            cleanup = {
                **proof, "operation_scope_id": original.scope_id,
                "root_request_id": matches[0].context.root_request_id,
                "preparation_history_event_id": matches[0].event["payload"]["preparation_history_event_id"],
                "cleanup_deadline_at": matches[0].context.to_dict()["lineage"][-1]["cleanup_deadline_at"],
                "authority_deadline_at": authority.isoformat(timespec="microseconds").replace("+00:00", "Z"),
            }
        elif cancellation.request is not None:
            delivery = cancellation.delivery
            context = cancellation.request.context
            delivery_id = (
                events[cancellation.delivery_index].get("id")
                if cancellation.delivery_index is not None else None
            )
            if (
                not cancellation_consumed or ctx._cancellation_shield_depth < 1
                or delivery is None or context is None
                or sequence < delivery.sequence + delivery.sequence_span
                or not isinstance(delivery_id, str) or not delivery_id.strip()
            ):
                raise LocalActivityExecutionAborted(
                    "prepared cleanup requires a shield after canonical cancellation delivery",
                )
            cleanup = {
                "request_id": context.request_id, "root_request_id": context.root_request_id,
                "delivery_history_event_id": delivery_id,
                "cleanup_deadline_at": context.to_dict()["cleanup_deadline_at"],
            }
        started = False
        for event in events:
            if _workflow_sequence(event.get("payload") or {}) != sequence:
                continue
            if _history_event_type(event) == "ActivityStarted":
                started = True
            elif _history_event_type(event) == "ActivityRetryScheduled":
                started = False
        return PreparedLocalActivityCall(command, sequence, started, cleanup)

    def _prepared_group(commands: list[Any]) -> PreparedLocalActivityGroup | None:
        if not 1 <= len(commands) <= 100:
            raise LocalActivityExecutionAborted("atomic prepared groups require 1 to 100 authored members")
        openings = {
            "ActivityScheduled": "activity", "TimerScheduled": "timer",
            "ChildWorkflowScheduled": "child workflow", "ChildRunStarted": "child workflow",
        }
        present: set[int] = set()
        for offset, command in enumerate(commands):
            sequence = current_call_sequence + offset
            if not isinstance(command, ScheduleActivity | RecordLocalActivity | StartTimer | StartChildWorkflow):
                raise LocalActivityExecutionAborted("prepared group contains an unsupported admission operation")
            for event in events:
                payload = event.get("payload") or {}
                if _workflow_sequence(payload) != sequence:
                    continue
                kind = _history_event_type(event)
                if kind not in openings:
                    continue
                # A complete path is admission authority. Legacy metadata-poor
                # history cannot authorize fresh Source callbacks.
                details = {**details_by_sequence.get(sequence, {}), **_recorded_step_details(payload)}
                if payload.get("parallel_group_path") != command._parallel_group_path:
                    raise NonDeterministicReplayError(
                        sequence, "complete authored parallel group path", [kind],
                        detail="prepared group history changed or omitted its membership",
                    )
                _assert_step_matches(command, _RecordedStep(sequence, openings[kind], [kind], details))
                present.add(sequence)
        if present and len(present) != len(commands):
            raise NonDeterministicReplayError(
                current_call_sequence, "all parallel members scheduled", [],
                detail="prepared group history is missing a declared member",
            )
        # Never reinterpret terminal/started history without its atomic opening.
        group_sequences = set(range(current_call_sequence, current_call_sequence + len(commands)))
        if not present and group_sequences.intersection(event_types_by_sequence):
            raise NonDeterministicReplayError(
                current_call_sequence, "complete atomic group opening", [],
                detail="prepared group history lacks its original scheduling batch",
            )
        calls = tuple(
            _prepared_call(command, current_call_sequence + offset)
            for offset, command in enumerate(commands)
            if isinstance(command, RecordLocalActivity) and current_call_sequence + offset not in resolved_sequences
        )
        if not calls:
            return None
        return PreparedLocalActivityGroup(
            current_call_sequence, len(commands), () if present else tuple(commands), calls, bool(present),
        )

    def _assert_cancellation_call_matches(command: Any, boundary: CancellationDelivery) -> None:
        if isinstance(command, list):
            leaves, _ = _annotate_parallel_commands(command, boundary.sequence)
        elif isinstance(command, SelectGroup):
            leaves, _, _ = _annotate_selection(command, None)
        elif isinstance(command, DurableOperationHandle):
            _assert_authored_selection_handle(command)
            return
        else:
            leaves = [command]
        opening_shapes = {
            "ActivityScheduled": "activity", "ActivityStarted": "activity",
            "TimerScheduled": "timer", "ChildWorkflowScheduled": "child workflow",
            "ChildRunStarted": "child workflow", "ConditionWaitOpened": "condition wait",
            "ServiceCallStarted": "service operation",
        }
        for offset, leaf in enumerate(leaves):
            sequence = boundary.sequence + offset
            for event in events:
                event_type = _history_event_type(event)
                payload = event.get("payload") or {}
                if _workflow_sequence(payload) != sequence or event_type not in opening_shapes:
                    continue
                if event_type == "TimerScheduled" and _internal_timeout_timer_kind(
                    payload, condition_wait_ids_by_sequence,
                ) is not None:
                    continue
                _assert_step_matches(leaf, _RecordedStep(
                    workflow_sequence=sequence, shape=opening_shapes[event_type],
                    event_types=[event_type], details={
                        **details_by_sequence.get(sequence, {}), **_recorded_step_details(payload),
                    },
                ))
                if boundary.call_kind == "parallel" and isinstance(leaf, StartTimer | WaitCondition):
                    expected = ({"delay_seconds": leaf.delay_seconds} if isinstance(leaf, StartTimer) else {
                        "condition_key": leaf.condition_key,
                        "timeout_seconds": leaf.timeout_seconds,
                    })
                    fingerprint_changed = isinstance(leaf, WaitCondition) and fingerprint_verdict(
                        payload.get("condition_definition_fingerprint"), leaf.condition_definition_fingerprint,
                        leaf.predicate,
                    ) == "mismatch"
                    if fingerprint_changed or any(
                        field in payload and payload[field] != actual for field, actual in expected.items()
                    ):
                        raise NonDeterministicReplayError(
                            sequence, "original group member", [event_type],
                            detail="scoped group changed its original timer or condition definition",
                        )

    def _scope_call_membership(command: Any) -> str:
        if isinstance(command, DurableOperationHandle):
            # A handle belongs where its member's operations do. A member
            # made before the scope opened stays a root member.
            leaves = _parallel_leaves(command.operation) if isinstance(command.operation, list) else [
                command.operation,
            ]
            memberships = {getattr(leaf, "_cancellation_scope_id", "root") for leaf in leaves}
            return next(iter(memberships)) if len(memberships) == 1 else "root"
        if isinstance(command, SelectGroup):
            leaves = [leaf for _, operation in command.operations
                      for leaf in (_parallel_leaves(operation) if isinstance(operation, list) else [operation])]
            if all(getattr(leaf, "_cancellation_scope_id", "root") == "root" for leaf in leaves):
                return "root"
            if ctx._cancellation_scope_capability is None:
                raise LocalActivityExecutionAborted(
                    "cancellation_scope_execution_not_supported: scoped selection requires its qualified consumer",
                )
            # Native freezes and fences a selection's scoped members one by
            # one, like a parallel group's (server#1800). A member made
            # before the scope opened stays a root member: it is how a
            # scoped child or group waits beside a signal or condition.
            scoped = {getattr(leaf, "_cancellation_scope_id", "root") for leaf in leaves} - {"root"}
            if scoped != {ctx._cancellation_scope_id}:
                raise NonDeterministicReplayError(
                    current_call_sequence, "original active scoped selection", ["CancellationScopeDelivered"],
                    detail="scoped selection changed its original member address or active scope",
                )
            return ctx._cancellation_scope_id
        if not isinstance(command, list):
            membership = getattr(command, "_cancellation_scope_id", "root")
            if membership != "root" and membership != ctx._cancellation_scope_id:
                raise NonDeterministicReplayError(
                    current_call_sequence, "original active scope", ["CancellationScopeDelivered"],
                    detail="scoped operation changed its original active scope",
                )
            return membership
        leaves = _parallel_leaves(command)
        memberships = {getattr(leaf, "_cancellation_scope_id", "root") for leaf in leaves}
        if memberships == {"root"}:
            return "root"
        if not leaves or any(not isinstance(leaf, ScheduleActivity | StartTimer | StartChildWorkflow | WaitCondition)
                             for leaf in leaves):
            raise LocalActivityExecutionAborted(
                "cancellation_scope_execution_not_supported: group contains an unqualified member",
            )
        if len(memberships) != 1 or next(iter(memberships)) != ctx._cancellation_scope_id:
            raise NonDeterministicReplayError(
                current_call_sequence, "original active scoped group", ["CancellationScopeDelivered"],
                detail="scoped group changed its original member address or active scope",
            )
        return next(iter(memberships))

    def _terminal_state(value: Any, *, include_pending: bool) -> _ReplayState:
        _refuse_unyielded_steps(None if isinstance(value, ContinueAsNew) else value)
        _validate_workflow_result(value, workflow_cls)
        _apply_due_receivers()
        _consume_terminal_condition_reopens()
        commands = list(pending) if include_pending else []
        if isinstance(value, ContinueAsNew):
            return _state(_terminal_continuation(value, commands))
        _assert_no_unconsumed_history("complete workflow")
        _assert_continuation_replayed()
        return _state(commands + [CompleteWorkflow(result=value)])

    def _skip_cancelled_winner(boundary: CancellationDelivery) -> None:
        """Pass over the winner of a selection that takes a cancellation.

        A member can finish after the request and before the delivery. The
        workflow sees the cancellation, so nothing reads the winner that
        history names (sdk-python#632).
        """
        nonlocal selection_marker_cursor
        if boundary.call_kind != "parallel" or selection_marker_cursor >= len(selection_markers):
            return
        marker, _ = selection_markers[selection_marker_cursor]
        winner = _parallel_group_integer(marker, "member_base_sequence")
        if winner is not None and boundary.interrupts(winner):
            selection_marker_cursor += 1

    def _passed_local_activity(command: Any) -> bool:
        """Whether the workflow already went on past the local activity *command*.

        An inline outcome is recorded with the task's completion. It can stand
        after a cancellation request although the workflow has already used it
        and waits for a later call (sdk-python#651).
        """
        if not isinstance(command, RecordLocalActivity) or current_call_sequence not in resolved_sequences:
            return False
        # A prepared outcome is recorded before the workflow reads it.
        return not prepare_local_activities or any(
            sequence > current_call_sequence for sequence in event_types_by_sequence
        )

    def _consume_cancellation(command: Any, boundary: CancellationDelivery) -> _ReplayState | None:
        ctx._business_clock.unavailable()
        nonlocal cancellation_consumed, authored_sequence, wait_yield_count, advanced_cmd
        if ctx._cancellation_scope_id != "root" or _scope_call_membership(command) != "root":
            raise NonDeterministicReplayError(
                boundary.sequence, "original root operation", ["CooperativeCancellationDelivered"],
                detail="root cancellation cannot replace a scoped operation",
            )
        _assert_cancellation_call_matches(command, boundary)
        if boundary.call_kind == "condition":
            for event in events:
                payload = event.get("payload") or {}
                if (
                    _history_event_type(event) == "ConditionWaitOpened"
                    and _workflow_sequence(payload) == boundary.sequence
                ):
                    _apply_condition_wait_receivers(payload.get("condition_wait_id"))
            if (
                wait_yield_count < len(recorded_wait_steps)
                and recorded_wait_steps[wait_yield_count].workflow_sequence == boundary.sequence
            ):
                wait_yield_count += 1
        else:
            _skip_cancelled_winner(boundary)
        cancellation_consumed = True
        ctx._cancel_requested = True
        ctx._cancellation_request_id = boundary.request_id
        metadata = cancellation.request.context if cancellation.request is not None else None
        if metadata is not None:
            ctx._observe_cancellation_replay_time(
                events[cancellation.delivery_index] if cancellation.delivery_index is not None else None,
            )
            ctx._cancellation_context = ctx._bind_cancellation_context(metadata)
        _apply_due_receivers()
        if isinstance(command, DurableOperationHandle):
            authored_sequence += 1
        try:
            _refresh_replay_logging()
            advanced_cmd = _resume_business(gen.throw, ctx._delivered_cancellation(
                "workflow cancellation was requested", request_id=boundary.request_id,
                context=ctx._cancellation_context,
            ))
            return None
        except StopIteration as stop:
            return _terminal_state(stop.value, include_pending=True)

    def _assert_reopen_within_first_timeout(first_index: int, reopen_index: int) -> None:
        """A physical reopen keeps the first open's timeout or undercuts it.

        Earlier SDKs reopened with the full timeout and later ones with the time
        remaining, so a reopen may equal or undercut the first open. Anything
        else, including a reopen that adds or drops the timeout, is not a
        history this workflow code writes. This is the sdk-php#271 rule.
        """
        first = wait_opened[first_index].get("timeout_seconds")
        reopen = wait_opened[reopen_index].get("timeout_seconds")
        if first is None and reopen is None:
            return
        if (isinstance(first, int) and not isinstance(first, bool) and isinstance(reopen, int)
                and not isinstance(reopen, bool) and reopen <= first):
            return
        sequence = wait_opened[reopen_index].get("sequence")
        raise NonDeterministicReplayError(
            sequence if isinstance(sequence, int) else current_call_sequence,
            "condition wait reopen within its first open's timeout",
            ["ConditionWaitOpened"],
            detail="condition_wait_reopen_timeout_exceeded: a reopen records a longer timeout than the wait's "
            "first open, or adds or drops it",
        )

    def _opened_before_terminal(next_index: int, opened: Mapping[str, Any] | None) -> bool:
        """Whether the next open was recorded while *opened* was still open."""
        wait_id = opened.get("condition_wait_id") if opened is not None else None
        terminal = condition_wait_terminal_indexes.get(wait_id) if isinstance(wait_id, str) else None
        return terminal is not None and wait_opened_event_indexes[next_index] < terminal

    def _condition_continuation_committed(opened: Mapping[str, Any]) -> bool:
        """Whether this physical wait's continuation already committed durable work.

        Only ``run()`` authors durable steps in Python: signal, update and
        query handlers are synchronous, and a marked wait is never a group or
        selection member, so no other branch runs while ``run()`` is blocked
        here. By the time it reaches this wait, replay has consumed every step
        it authored before it, including outstanding selection members. Any
        recorded step still unconsumed, other than a reopen of this same
        occurrence, can only be this wait's continuation.
        """
        occurrence = opened.get("condition_wait_occurrence_id")
        same_occurrence = {
            sequence for payload in wait_opened
            if payload.get("condition_wait_occurrence_id") == occurrence
            and (sequence := _workflow_sequence(payload)) is not None
        } if isinstance(occurrence, str) and occurrence else set()
        return any(step.workflow_sequence not in same_occurrence for step in _unconsumed_recorded_steps())

    def _reopened_with_remaining_timeout(command: WaitCondition, first_index: int) -> WaitCondition:
        """Reopen a logical wait with its first fingerprint and remaining time.

        The deadline is fixed when the wait first opens, as in embedded
        Workflow: the first ConditionWaitOpened time plus the authored
        timeout. A non-satisfying signal re-drives the wait, and the reopen
        carries the remaining whole seconds measured at the latest recorded
        history time, rounded up and clamped to 0..authored (the sdk-php#269
        rule). Without recorded times the authored timeout is kept.
        """
        if first_index >= len(wait_opened):
            return command
        return _reopened(command, wait_opened[first_index], wait_opened_times[first_index])

    def _reopened(command: WaitCondition, first: Mapping[str, Any], opened_at: datetime | None) -> WaitCondition:
        reopened = copy(command)
        # An upgraded worker must not add an ID to a legacy chain or inherit
        # a later physical open's ID when duplicate chains merge (#259).
        occurrence = first.get("condition_wait_occurrence_id")
        reopened.condition_wait_occurrence_id = occurrence if isinstance(occurrence, str) and occurrence else None
        # The occurrence's resolution clock decision is durable in its first
        # opening; a reopen neither adds nor drops it.
        reopened._resolution_clock = _condition_resolution_clock.marked(first)
        # A reopen sends the fingerprint its first open recorded, so a wait
        # first opened under v1 (2.14.0 and earlier) keeps v1 across the
        # upgrade and links v1 to v1, never v1 to v2 (#258).
        recorded = first.get("condition_definition_fingerprint")
        if isinstance(recorded, str) and recorded:
            reopened.condition_definition_fingerprint = recorded
        authored = command.timeout_seconds
        if command._parallel_group_path is not None:
            if first.get("deadline_policy") != "occurrence":
                # The Server only accepts the recorded limit, and it starts again.
                reopened.timeout_seconds = first.get("timeout_seconds")
                return reopened
            authored = reopened._deadline_budget = first.get("condition_wait_timeout_budget_seconds")
        if authored is None or opened_at is None or history_time is None:
            return reopened
        remaining = math.ceil(authored - (history_time - opened_at).total_seconds())
        reopened.timeout_seconds = min(authored, max(0, remaining))
        return reopened

    def _undecided_conditions(leaves: Sequence[Any], base: int) -> Iterator[tuple[WaitCondition, Mapping[str, Any]]]:
        """The open conditions of a selection, with their first opening. Every input has reached its handler.
        """
        waits = {}
        for sequence, leaf in enumerate(leaves, start=base):
            if isinstance(leaf, WaitCondition) and selection_steps.get(sequence):
                wait_id = _selection_leaf_identity("condition", sequence)
                if wait_id not in ordered_condition_history.waits:
                    waits[wait_id] = leaf
        for wait_id in waits:
            _apply_condition_wait_receivers(wait_id)
        for wait_id in waits:
            if tracked_turns is not None:
                tracked_turns.enter_condition_evaluation_turn(reopened_members.newest.get(wait_id, wait_id))
        # No signal has reached a turn that recorded no input.
        if tracked_turns is None or tracked_turns.at_live_turn():
            for wait_id, leaf in waits.items():
                yield leaf, events[condition_wait_opened_indexes[wait_id]]

    def _open_loser_again(commands: Sequence[Command]) -> list[WaitCondition]:
        """The condition that lost its selection, if it is what the next signal ends and it is still false.

        The workflow can wait for it later, through its handle.
        """
        if (cancellation_consumed or consumed_scope_deliveries
                or any(isinstance(command, WaitCondition) for command in commands)):
            return []
        newest = max(condition_wait_opened_indexes, key=condition_wait_opened_indexes.__getitem__)
        leaf = open_losers.get(newest)
        opened_at = condition_wait_opened_indexes[newest]
        if (leaf is None or newest in condition_wait_terminal_indexes
                or not any(_is_external_receiver_event(_history_event_type(event)) for event in events[opened_at:])):
            return []
        _apply_condition_wait_receivers(newest)
        if tracked_turns is not None:
            tracked_turns.enter_condition_evaluation_turn(reopened_members.newest.get(newest, newest))
            if not tracked_turns.at_live_turn():
                return []
        with contextlib.suppress(Exception):  # The handle reports it.
            if leaf.predicate():
                return []
        opening = events[opened_at]
        return [_reopened(leaf, opening["payload"], _history_event_time(opening))]

    def _apply_receivers_of_reopened(base: int, size: int, decided_at: int) -> None:
        """Give the workflow the inputs that left a condition false before another member won."""
        if any(selection_opening_payloads.get(sequence, {}).get("condition_wait_id") in reopened_members.newest
               for sequence in range(base, base + size)):
            while pending_receivers and pending_receivers[0].history_index < decided_at:
                _apply_receiver(pending_receivers.pop(0))

    def _observe_replay_outcomes(indexes: Iterable[int | None], *, tracked_input_required: bool = False) -> None:
        observes_cancellation = ctx._cancellation_context is not None or bool(consumed_scope_deliveries)
        if tracked_turns is None and not observes_cancellation:
            return
        for index in sorted({index for index in indexes if index is not None}):
            if tracked_turns is not None:
                tracked_turns.apply(events[index], required=tracked_input_required)
            if observes_cancellation:
                ctx._observe_cancellation_replay_time(events[index])

    def _assert_scope_delivery_matches(boundary: CancellationDelivery | None, delivery: ScopeBoundary) -> None:
        recorded = delivery.boundary
        if boundary is None or (
            boundary.call_kind != recorded.call_kind
            or boundary.sequence_span != recorded.sequence_span
            or boundary.operation_sequence != recorded.operation_sequence
            or boundary.operation_sequence_span != recorded.operation_sequence_span
        ):
            raise NonDeterministicReplayError(
                recorded.sequence, "original scoped authored call", ["CancellationScopeDelivered"],
                detail="scoped delivery changes its original call kind or range",
            )

    def _pending_scope_delivery(cmd: Any, boundary: CancellationDelivery) -> bool:
        """Whether a requested scope cancellation is delivered at this call. Sets the intent if so."""
        nonlocal scope_intent
        if not allow_cancellation_scope_delivery:
            return False
        request = committed_scopes.pending_request_for_scope(
            _scope_call_membership(cmd), scope_history,
        )
        if request is not None and request.context.scope_id not in ctx._scope_cancellation_states:
            # A selection resolves with its first winner; its losers
            # stay open in the scope and are fenced at a later call.
            settled = any if isinstance(cmd, SelectGroup) else all
            # A selection handle names its member's range below the
            # next sequence (Server #1808).
            range_start = boundary.operation_sequence or boundary.sequence
            range_span = (
                boundary.operation_sequence_span if boundary.operation_sequence is not None
                else boundary.sequence_span
            )
            resolved_before_request = settled(any(
                (_workflow_sequence(event.get("payload") or {}) == member_sequence
                 and _history_event_type(event) in {
                     "ActivityCompleted", "ActivityFailed", "ActivityCancelled", "ActivityTimedOut",
                     "TimerFired", "TimerCancelled", "ConditionWaitSatisfied", "ConditionWaitTimedOut",
                     "ChildRunCompleted", "ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated",
                 }) or _selection_operation_cancelled(event, member_sequence)
                for event in events[:request.history_index]
            ) for member_sequence in range(range_start, range_start + range_span))
            if isinstance(cmd, list) and requested_parallel_policy != "settle":
                # A failed member ends an ordinary group for the workflow. Its
                # other members stay open in the scope, and the cancellation
                # is delivered at the call the workflow waits for now.
                resolved_before_request = resolved_before_request or any(
                    _history_event_type(event) in {
                        "ActivityFailed", "ActivityCancelled", "ActivityTimedOut",
                        "ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated",
                    } and boundary.interrupts(_workflow_sequence(event.get("payload") or {}) or 0)
                    for event in events[:request.history_index]
                )
            if not resolved_before_request:
                capability = ctx._cancellation_scope_capability
                delivers = {"activity", "timer", "condition", "child", "parallel", "selection_handle"} & (
                    capability.delivery_call_kinds if capability is not None
                    else _SCOPE_DELIVERY_CALL_KINDS
                )
                if boundary.call_kind not in delivers:
                    raise LocalActivityExecutionAborted(
                        "cancellation_scope_execution_not_supported: this boundary needs its scope consumer",
                    )
                scope_boundary = CancellationDelivery(
                    request.context.request_id, boundary.sequence, boundary.call_kind,
                    boundary.sequence_span, boundary.operation_sequence, boundary.operation_sequence_span,
                )
                preparation = committed_scopes.preparations.get(request.context.scope_id)
                if preparation is not None and preparation.boundary != scope_boundary:
                    raise NonDeterministicReplayError(
                        boundary.sequence, "original scope preparation",
                        ["CancellationScopeDeliveryPrepared"],
                        detail="prepared scope boundary changed its authored position or operation",
                    )
                _assert_cancellation_call_matches(cmd, scope_boundary)
                scope_intent = CancellationScopeDeliveryIntent(request.context, scope_boundary, preparation)
                return True
        return False

    def _consume_scope_delivery(command: Any, delivery: ScopeBoundary) -> _ReplayState | None:
        ctx._business_clock.unavailable()
        nonlocal advanced_cmd, wait_yield_count, authored_sequence
        boundary = delivery.boundary
        _assert_cancellation_call_matches(command, boundary)
        membership = _scope_call_membership(command)
        states = scope_states[delivery.context.scope_id]
        # A shield doesn't matter here: the Server recorded this delivery, so replay follows it (sdk-python#652).
        shielded_from_inner = (
            ctx._cancellation_scope_id in ctx._scope_cancellation_states
            and membership == ctx._uncancelled_scope(ctx._cancellation_scope_id)
        )
        if membership not in states or membership != ctx._cancellation_scope_id and not shielded_from_inner:
            raise NonDeterministicReplayError(
                boundary.sequence, "original scoped operation", ["CancellationScopeDelivered"],
                detail="scoped cancellation changed its original operation membership",
            )
        if boundary.call_kind == "condition":
            for event in events:
                payload = event.get("payload") or {}
                if (_history_event_type(event) == "ConditionWaitOpened"
                    and _workflow_sequence(payload) == boundary.sequence):
                    _apply_condition_wait_receivers(payload.get("condition_wait_id"))
            if (wait_yield_count < len(recorded_wait_steps)
                and recorded_wait_steps[wait_yield_count].workflow_sequence == boundary.sequence):
                wait_yield_count += 1
        consumed_scope_deliveries.add(boundary.sequence)
        _skip_cancelled_winner(boundary)
        delivery_id = delivery.event.get("id")
        if not isinstance(delivery_id, str) or not delivery_id:
            raise LocalActivityExecutionAborted("scoped cleanup requires its canonical delivery identity")
        ctx._observe_cancellation_replay_time(delivery.event)
        delivery_index = next(index for index, event in enumerate(events) if event.get("id") == delivery_id)
        for scope_id, (original_context, authority_deadline) in states.items():
            scope_delivery_indexes[scope_id] = delivery_index
            ctx._scope_cleanup_proofs[scope_id] = {
                "scope_id": delivery.context.scope_id, "request_id": delivery.context.request_id,
                "delivery_history_event_id": delivery_id,
            }
            bound_context = ctx._bind_cancellation_context(original_context, authority_deadline=authority_deadline)
            assert isinstance(bound_context, ScopedCancellationContext)
            ctx._scope_cancellation_states[scope_id] = bound_context
        active_context = ctx._scope_cancellation_states.get(membership)
        if active_context is None:
            raise LocalActivityExecutionAborted("scope delivery lacks its original active descendant context")
        ctx._cancel_requested = True
        ctx._cancellation_request_id = active_context.request_id
        ctx._cancellation_context = active_context
        # A receipt-ordered wait the fence cancelled never decides, so the
        # applied inputs it held are applied in order from here, before any
        # later condition evaluates (sdk-python#583).
        for event in events[:delivery_index]:
            fenced_wait = (event.get("payload") or {}).get("condition_wait_id")
            if (_history_event_type(event) == "ConditionWaitCancelled" and isinstance(fenced_wait, str)
                    and fenced_wait in ordered_condition_history.waits):
                _release_ordered_condition_receivers(fenced_wait)
        _apply_due_receivers()
        if isinstance(command, DurableOperationHandle):
            # The delivery at a selection handle takes the next sequence.
            authored_sequence += 1
        try:
            _refresh_replay_logging()
            advanced_cmd = _resume_business(gen.throw, CancellationScopeCancelled(
                "scope cancellation was requested", request_id=active_context.request_id, context=active_context,
            ))
            return None
        except StopIteration as stop:
            return _terminal_state(stop.value, include_pending=True)

    def _group_is_open(commands: list[Any]) -> bool:
        """Whether an earlier task already scheduled this group's members.

        Server assigned their sequences then. Sending the batch again would ask
        for a new group at the next free sequence, which Server refuses with
        ``parallel_sequence_mismatch`` (sdk-python#338).
        """
        base = commands[0]._parallel_group_path[0]["parallel_group_base_sequence"]
        # Receiver events, such as UpdateApplied, can reference the next
        # command sequence without reserving it for an authored operation.
        return any(base <= step.workflow_sequence < base + len(commands) for step in _unconsumed_recorded_steps())

    def _parallel_failure_marker(commands: list[Any]) -> int | None:
        """The member sequence a recorded early-failure decision names, if any.

        The decision is the first command after the group, so it has the
        sequence right after the last member.
        """
        root = commands[0]._parallel_group_path[0]
        base = root["parallel_group_base_sequence"]
        end = base + len(commands)
        for index in range(result_cursor, len(recorded_steps)):
            step = recorded_steps[index]
            value = resolved_results[index]
            if (step.workflow_sequence != end or step.shape != "side effect"
                    or not isinstance(value, Mapping) or PARALLEL_FAILURE_DECISION not in value):
                continue
            decision = value[PARALLEL_FAILURE_DECISION]
            member = decision.get("member_sequence") if isinstance(decision, Mapping) else None
            if (not isinstance(decision, Mapping)
                    or decision.get("parallel_group_id") != root["parallel_group_id"]
                    or decision.get("parallel_group_base_sequence") != base
                    or decision.get("parallel_group_size") != len(commands)
                    or type(member) is not int or not base <= member < end):
                raise NonDeterministicReplayError(
                    end, "parallel failure decision for this group", step.event_types,
                    detail="recorded parallel failure decision does not match the replayed group",
                )
            return member
        return None

    def _absent_policy_failure_decision(commands: list[Any]) -> tuple[bool, int | None, bool]:
        """How an absent-policy all-group handles a member failure.

        Returns whether the failure is raised early, the member sequence a
        recorded decision names, and whether this task must record the
        decision.

        Server wakes the workflow once, when the first member fails, and never
        again for that group: a later successful member does not wake it,
        because the group can no longer complete successfully. Workflow's
        embedded engine raises that failure at once. So when a member has
        failed and a sibling is still open, the failure is raised now instead
        of waiting for a wake that never comes (sdk-python#338).

        History has no workflow-task boundaries, so a later replay cannot tell
        which member outcomes the deciding task saw: another member can fail
        after the task read history but before its completion is written. The
        task therefore records its decision as a side effect directly after the
        group, and replay raises exactly the member it names.

        A history without a decision replays as it always has when every
        member settled before the workflow did any further durable work: the
        workflow waited for the whole group and the failure is chosen by member
        position. A history without a decision that moved on while a member was
        open came from another runtime, such as Workflow's embedded engine, and
        raises its first recorded failure.
        """
        marked = _parallel_failure_marker(commands)
        if marked is not None:
            return True, marked, False
        base = commands[0]._parallel_group_path[0]["parallel_group_base_sequence"]
        end = base + len(commands)
        slots = [index for index in range(result_cursor, len(recorded_steps))
                 if base <= recorded_steps[index].workflow_sequence < end]
        if not any(isinstance(resolved_results[index], ActivityFailed | ChildWorkflowFailed) for index in slots):
            return False, None, False
        if recorded_failure_order:
            # History is append-only, so the first recorded failure a task
            # sees is the first one every later replay sees: no decision is
            # needed, whether or not the other members have settled.
            return True, None, False
        moved_on = [index for sequence, index in first_command_index_by_sequence.items() if sequence >= end]
        if authored_close_index is not None:
            moved_on.append(authored_close_index)
        if len({recorded_steps[index].workflow_sequence for index in slots}) != len(commands):
            return True, None, not moved_on
        settled = [recorded_steps[index].history_index for index in slots]
        if any(index is None for index in settled) or not moved_on:
            return False, None, False
        return min(moved_on) < max(cast(list[int], settled)), None, False

    def _consume_policy_group(
        commands: list[Any], marked: int | None = None, *, settle: bool = False,
    ) -> tuple[list[Any], list[_RecordedStep], ActivityFailed | ChildWorkflowFailed | None] | None:
        base = commands[0]._parallel_group_path[0]["parallel_group_base_sequence"]
        slots = [index for index in range(result_cursor, len(recorded_steps))
                 if base <= recorded_steps[index].workflow_sequence < base + len(commands)]
        if len({recorded_steps[index].workflow_sequence for index in slots}) != len(slots):
            raise ValueError("parallel_group_policy history has duplicate member outcomes")
        for index in slots:
            _assert_step_matches(commands[recorded_steps[index].workflow_sequence - base], recorded_steps[index])
        failures = [index for index in slots
                    if not settle and isinstance(resolved_results[index], ActivityFailed | ChildWorkflowFailed)
                    and _GROUP_CANCELLATION_CAUSE not in (
                        events[cast(int, recorded_steps[index].history_index)].get("payload") or {}
                    )]
        selected = min(failures, key=lambda index: cast(int, recorded_steps[index].history_index)) if failures else None
        if marked is not None:
            selected = next((index for index in failures if recorded_steps[index].workflow_sequence == marked), None)
            if selected is None:
                raise NonDeterministicReplayError(
                    marked, "the failed member a parallel failure decision names", event_types_by_sequence.get(
                        marked, []), detail="recorded parallel failure decision names a member that did not fail",
                )
        if selected is None and len(slots) != len(commands):
            return None
        ordered = sorted(slots, key=lambda index: recorded_steps[index].workflow_sequence)
        values = [resolved_results[index] for index in ordered]
        steps = [recorded_steps[index] for index in ordered]
        failure = cast(ActivityFailed | ChildWorkflowFailed | None,
                       resolved_results[selected] if selected is not None else None)
        boundary = (recorded_steps[selected].history_index if selected is not None
                    else max(cast(int, step.history_index) for step in steps))
        while pending_receivers and pending_receivers[0].history_index < cast(int, boundary):
            if pending_receivers[0].condition_wait_id is not None:
                break
            _apply_receiver(pending_receivers.pop(0))
        # A late loser can settle on either side of successor work. Remove its
        # outcome by durable sequence so it never occupies the successor cursor.
        # Keep receiver positions relative to the remaining ordinary outcomes.
        for receiver in pending_receivers:
            receiver.result_index -= sum(index < receiver.result_index for index in slots)
        for index in sorted(slots, reverse=True):
            del resolved_results[index]
            del recorded_steps[index]
        consumed_policy_sequences.update(range(base, base + len(commands)))
        return values, steps, failure

    def _advance_selection_clock(base: int, size: int, failure: BaseException | None) -> None:
        indexes = [
            selection_resolution_indexes[sequence] for sequence in range(base, base + size)
            if sequence in selection_resolution_indexes
        ]
        if failure is not None:
            failure_index = next(
                selection_resolution_indexes[sequence] for sequence in range(base, base + size)
                if selection_resolutions.get(sequence) is failure
            )
            indexes = [index for index in indexes if index <= failure_index]
        _observe_replay_outcomes(indexes)

    cancelled_scope_steps, cancelled_scope_steps_at = 0, -1
    replay_token = _ACTIVE_WORKFLOW_REPLAY.set(ctx)
    matching_yield = False
    try:
        while True:
            matching_yield = False
            _consume_duplicate_version_markers()
            # Cursor-0 receivers are start-boundary events. Enter run() once
            # before applying them so workflow initialization observes the
            # same WorkflowStarted-before-Signal/Update ordering the server
            # records in history.
            if not first:
                _apply_due_receivers(before_consuming_result=True)
            if advanced_cmd is not None:
                cmd = advanced_cmd
                advanced_cmd = None
            else:
                try:
                    _refresh_replay_logging()
                    cmd = _resume_business(gen.send, None if first else next_value)
                except StopIteration as stop:
                    return _terminal_state(stop.value, include_pending=True)
                first = False
            _apply_due_receivers()
            matching_yield = True
            if isinstance(cmd, CancelDurableOperation) and cmd.handle._unstarted is not None:
                cmd.handle._unstarted.cancel()
                ctx._business_clock.keep_condition_prior()
                next_value = None
                continue
            if isinstance(cmd, DurableOperationHandle) and cmd._unstarted is not None:
                member = cmd._unstarted
                ended_with = DurableOperationCancelled(
                    cmd.selection_group_id, cmd.key, cmd.index, cmd.kind, cmd.identity,
                ) if member.cancelled else member.failure
                if ended_with is not None:
                    try:
                        _refresh_replay_logging()
                        advanced_cmd = _resume_business(gen.throw, ended_with)
                        continue
                    except StopIteration as stop:
                        return _terminal_state(stop.value, include_pending=True)
                if member.ended:
                    ctx._business_clock.keep_condition_prior()
                    next_value = member.value
                    continue
                cmd = member.start()
                awaited_member = member
            requested_parallel_policy: ParallelFailurePolicy | None = None
            if isinstance(cmd, _ParallelGroup):
                requested_parallel_policy = cmd.on_failure
                if requested_parallel_policy not in parallel_group_policies:
                    raise LocalActivityExecutionAborted(
                        f"parallel_group_policy_not_supported: {requested_parallel_policy} "
                        "requires a capable server and worker",
                    )
                cmd = list(cmd.operations)
            cancelled_scope = _cancelled_scope_step(cmd)
            if cancelled_scope is not None:
                if cancelled_scope_steps_at != authored_sequence:
                    cancelled_scope_steps, cancelled_scope_steps_at = 0, authored_sequence
                cancelled_scope_steps += 1
                if cancelled_scope_steps > _MAX_CANCELLED_SCOPE_STEPS:
                    refused_step = CancelledScopeLoop(
                        f"the workflow tried more than {_MAX_CANCELLED_SCOPE_STEPS} steps in the cancelled scope "
                        f"{cancelled_scope.scope_id}: return from the scope's body when a step raises its "
                        "cancellation, and run cleanup after the scope or in ctx.cancellation_shield()",
                    )
                    raise refused_step
                try:
                    _refresh_replay_logging()
                    advanced_cmd = _resume_business(gen.throw, CancellationScopeCancelled(
                        "scope cancellation was requested", request_id=cancelled_scope.request_id,
                        context=cancelled_scope,
                    ))
                    continue
                except StopIteration as stop:
                    return _terminal_state(stop.value, include_pending=True)
            scope_refusal = _scope_member_refusal(cmd)
            if scope_refusal is not None:
                # This worker can't run the step. That isn't a failure of the step, so the
                # workflow's code doesn't get it: a saga would compensate although nothing
                # failed. The task fails (durable-workflow/.github#917).
                if reconstruction_only:
                    return _state(pending)
                refused_step = scope_refusal
                raise refused_step
            if payload_protection is not None and (
                _contains_local_activity(cmd) or isinstance(cmd, NexusServiceCall | SignalExternalWorkflow)
                or isinstance(cmd, RecordSideEffect) and cmd.workflow_stream is not None
            ):
                raise PayloadProtectionError("payload_envelope_unsupported")
            _validate_local_activity_policies(cmd)
            if recorded_failure_order is None and requested_parallel_policy is None and _ordinary_all_group(cmd):
                recorded_failure_order = _resolve_failure_order()
            if isinstance(cmd, RecordVersionMarker):
                next_value = _resolve_version(cmd)
                continue
            if prepare_local_activities and isinstance(cmd, list | SelectGroup) and _contains_local_activity(cmd) and (
                not prepare_local_activity_groups or isinstance(cmd, SelectGroup)
            ):
                raise LocalActivityExecutionAborted(
                    "prepared local groups require an implemented atomic group consumer",
                )
            authored_sequence_before_call = authored_sequence
            boundary = _cancellation_boundary(cmd)
            if isinstance(cmd, SelectGroup) and not _cancellation_due(boundary):
                if boundary is not None and _pending_scope_delivery(cmd, boundary):
                    return _state(pending)
                decided = _decided_member(cmd)
                if decided is not None:
                    # It records nothing, so the next call takes this sequence.
                    authored_sequence = authored_sequence_before_call
                    ctx._business_clock.keep_condition_prior()
                    next_value = _decided_selection_result(
                        cmd, decided, _start_after_selection, _parallel_leaf_kind,
                    )
                    continue
            already_held = isinstance(cmd, WaitCondition) and boundary is None
            if (cancellation.delivery is not None and not cancellation_consumed and not already_held
                and cancellation.delivery.sequence == current_call_sequence
                and (isinstance(cmd, _OpenCancellationScope) or ctx._cancellation_scope_id != "root"
                     or _scope_call_membership(cmd) != "root")):
                raise NonDeterministicReplayError(
                    current_call_sequence, "original root operation", ["CooperativeCancellationDelivered"],
                    detail="root cancellation cannot replace a scoped operation",
                )
            if isinstance(cmd, _OpenCancellationScope):
                if not allow_cancellation_scope_authoring:
                    raise LocalActivityExecutionAborted(
                        "cancellation_scope_execution_not_supported: candidate authoring is disabled",
                    )
                if result_cursor < len(resolved_results):
                    _assert_next_step_matches(cmd)
                    next_value = resolved_results[result_cursor]
                    result_cursor += 1
                    continue
                next_step = _next_unconsumed_recorded_step()
                if next_step is not None or any(_history_event_type(event) in {
                    "WorkflowCompleted", "WorkflowFailed", "WorkflowCancelled", "WorkflowTerminated",
                    "WorkflowContinuedAsNew",
                } for event in events):
                    raise NonDeterministicReplayError(
                        current_call_sequence, "cancellation scope", next_step.event_types if next_step else [],
                        detail="cancellation_scope_opening_changed: authored scope has no original canonical opening",
                    )
                _set_replaying(False)
                return _state(pending, cancellation_scope_opening=CancellationScopeOpening(
                    current_call_sequence, cmd.parent_scope_id, cmd.shield_parent,
                ))
            for sequence in committed_scopes.deliveries:
                if sequence in consumed_scope_deliveries or sequence == current_call_sequence:
                    continue
                if sequence < current_call_sequence or boundary is not None and boundary.interrupts(sequence):
                    raise NonDeterministicReplayError(
                        sequence, "original scoped authored call", ["CancellationScopeDelivered"],
                        detail="workflow skipped or crossed its original scoped cancellation boundary",
                    )
            scoped_delivery = committed_scopes.deliveries.get(current_call_sequence)
            if (scoped_delivery is not None and current_call_sequence not in consumed_scope_deliveries
                    and not already_held):
                _assert_scope_delivery_matches(boundary, scoped_delivery)
                terminal = _consume_scope_delivery(cmd, scoped_delivery)
                if terminal is not None:
                    return terminal
                continue
            if boundary is not None and _pending_scope_delivery(cmd, boundary):
                return _state(pending)
            if cancellation.delivery is not None and not cancellation_consumed:
                cancellation_marker = cancellation.delivery
                if cancellation_marker.sequence < current_call_sequence:
                    raise NonDeterministicReplayError(
                        cancellation_marker.sequence, "committed cancellation boundary",
                        ["CooperativeCancellationDelivered"],
                        detail="workflow passed the committed authored call",
                    )
                if cancellation_marker.sequence == current_call_sequence and not already_held:
                    if boundary != cancellation_marker or ctx._cancellation_shield_depth > 0:
                        raise NonDeterministicReplayError(
                            cancellation_marker.sequence, "matching unshielded authored call",
                            ["CooperativeCancellationDelivered"],
                            detail="committed cancellation call kind or range changed",
                        )
                    terminal = _consume_cancellation(cmd, boundary)
                    if terminal is not None:
                        return terminal
                    continue
            elif (boundary is not None and not cancellation_consumed and ctx._cancellation_shield_depth == 0
                  and ctx._cancellation_scope_id == "root" and _scope_call_membership(cmd) == "root"):
                eligible_sequence = boundary.operation_sequence or boundary.sequence
                eligible_span = (
                    boundary.operation_sequence_span
                    if boundary.operation_sequence is not None else boundary.sequence_span
                )
                if cancellation.eligible(eligible_sequence, eligible_span) and not _passed_local_activity(cmd):
                    _assert_cancellation_call_matches(cmd, boundary)
                    cancellation_intent = boundary
                    return _state(pending)
            if isinstance(cmd, SelectGroup):
                marker, marker_index = (
                    selection_markers[selection_marker_cursor]
                    if selection_marker_cursor < len(selection_markers)
                    else (None, -1)
                )
                annotated, handles, shapes = _annotate_selection(cmd, marker)
                group_base = min(handle.base_sequence for handle in handles.values())
                has_recorded_member_history = False
                for sequence, leaf in zip(
                    range(group_base, group_base + len(annotated)),
                    annotated,
                    strict=True,
                ):
                    steps = selection_steps.get(sequence, [])
                    if marker is not None and not steps:
                        raise NonDeterministicReplayError(
                            sequence,
                            f"durable {_parallel_leaf_kind(leaf)} selection member opening history",
                            ["SelectionResolved"],
                            detail="selection member is missing scheduled/open history",
                        )
                    if steps:
                        for selection_step in steps:
                            _assert_step_matches(leaf, selection_step)
                        if marker is not None:
                            _assert_condition_selection_terminal_path(sequence)
                        _selection_leaf_identity(_parallel_leaf_kind(leaf), sequence)
                        has_recorded_member_history = True
                if marker is None:
                    if has_recorded_member_history:
                        if read_open_conditions:
                            held_conditions.extend(_held_conditions(annotated, group_base))
                        group_id = next(iter(handles.values())).selection_group_id
                        for sequence, leaf in enumerate(annotated, start=group_base):
                            if not isinstance(leaf, WaitCondition) or not selection_steps.get(sequence):
                                continue
                            wait_id = _selection_leaf_identity("condition", sequence)
                            wait = ordered_condition_history.waits.get(wait_id or "")
                            if wait is None or wait.settled is not None:
                                continue
                            try:
                                competing = _condition_input_order.competing_selection(
                                    events, group_id,
                                )
                                decision, receipt, competing_id = _ordered_condition_result(
                                    wait_id, wait, leaf.predicate, competing,
                                )
                            except LocalActivityExecutionAborted:
                                raise
                            except Exception as exc:
                                return _state([
                                    _fail_workflow_from_exception(exc, prefix="wait_condition predicate raised"),
                                ])
                            if decision is not None:
                                pending.append(
                                    _ResolveConditionWait(wait_id, decision, receipt, competing_id),
                                )
                        # The Server ends a condition that a signal reached,
                        # unless the task's answer opens it again
                        # (sdk-python#710). The other members stay open, so
                        # a timer keeps its time.
                        for condition, opening in list(_undecided_conditions(annotated, group_base)):
                            try:
                                holds = bool(condition.predicate())
                            except Exception as exc:
                                return _state([
                                    _fail_workflow_from_exception(exc, prefix="wait_condition predicate raised"),
                                ])
                            if not holds:
                                pending.append(_reopened(condition, opening["payload"], _history_event_time(opening)))
                        return _state(pending)
                    _set_replaying(False)
                    for leaf in annotated:
                        if isinstance(leaf, WaitCondition) and leaf.timeout_seconds is not None:
                            leaf._ordered_inputs = allow_ordered_condition_inputs and author_ordered_condition_inputs
                            if allow_condition_deadlines:
                                leaf._deadline_budget = leaf.timeout_seconds
                    pending.extend(annotated)
                    return _state(pending)

                selection_marker_cursor += 1
                winner_key = marker.get("member_key")
                winner_index = _parallel_group_integer(marker, "member_index")
                winner_base = _parallel_group_integer(marker, "member_base_sequence")
                winner_size = _parallel_group_integer(marker, "member_size")
                if (
                    winner_key not in handles
                    or winner_index is None
                    or winner_base is None
                    or winner_size is None
                ):
                    raise NonDeterministicReplayError(
                        winner_base or 0,
                        "SelectionResolved with a declared member key, index, base, and size",
                        ["SelectionResolved"],
                    )
                winner = handles[winner_key]
                if (
                    winner.index != winner_index
                    or winner.base_sequence != winner_base
                    or winner.size != winner_size
                ):
                    raise NonDeterministicReplayError(
                        winner_base,
                        "SelectionResolved member identity matching workflow code",
                        ["SelectionResolved"],
                    )
                resolution_sequence, terminal_index = _validated_selection_resolution(
                    marker,
                    winner,
                    group_base,
                    len(annotated),
                )
                winner_offset = winner.base_sequence - group_base
                # A winner whose recorded result cannot bind faults the task.
                resolved, value, failure = _selection_member_value(
                    winner.base_sequence,
                    winner.size,
                    shapes[winner_key],
                    outcome=str(marker.get("outcome")),
                    resolution_sequence=resolution_sequence,
                    leaves=annotated[winner_offset:winner_offset + winner.size],
                )
                if marker.get("outcome") == "completed" and failure is not None:
                    raise NonDeterministicReplayError(
                        winner.base_sequence,
                        "completed SelectionResolved with a fully successful durable member",
                        ["SelectionResolved"],
                        detail="the completed winner contains a failed durable leaf",
                    )
                if not resolved:
                    raise NonDeterministicReplayError(
                        winner.base_sequence,
                        "a resolved selection winner",
                        ["SelectionResolved"],
                        detail="the committed winner has no terminal member history",
                    )
                _observe_replay_outcomes([marker_index])
                _apply_receivers_of_reopened(group_base, len(annotated), marker_index)
                for sequence, leaf in enumerate(annotated, start=group_base):
                    if (isinstance(leaf, WaitCondition) and sequence != winner.base_sequence
                            and (winner.selection_group_id, sequence) not in cancelled_selection_members):
                        wait_id = _selection_leaf_identity("condition", sequence)
                        if wait_id not in ordered_condition_history.waits:
                            open_losers[wait_id] = leaf
                for sequence in range(
                    winner.base_sequence,
                    winner.base_sequence + winner.size,
                ):
                    leaf = annotated[sequence - group_base]
                    if isinstance(leaf, WaitCondition):
                        wait_id = _selection_leaf_identity("condition", sequence)
                        ordered_wait = ordered_condition_history.waits.get(wait_id or "")
                        if ordered_wait is None:
                            _apply_condition_wait_receivers(wait_id)
                        else:
                            _ordered_condition_result(wait_id, ordered_wait, leaf.predicate)
                            _release_ordered_condition_receivers(wait_id)
                ctx._business_clock.observe_selection(marker_index, terminal_index, group_base)
                next_value = SelectionResult(
                    key=winner.key,
                    index=winner.index,
                    kind=winner.kind,
                    identity=winner.identity,
                    value=value,
                    failure=failure,
                    winner=winner,
                    handles=handles,
                )
                continue
            if isinstance(cmd, list):
                if any(isinstance(leaf, WaitCondition) for leaf in _parallel_leaves(cmd)):
                    raise TypeError(
                        "ordinary parallel list groups do not support WaitCondition; "
                        "use WorkflowContext.select() for durable condition selection"
                    )
                prepared_group = prepare_local_activities and _contains_local_activity(cmd)
                cmd, result_shape = _annotate_parallel_commands(
                    cmd, current_call_sequence if prepared_group else None, requested=requested_parallel_policy,
                )
                needed = len(cmd)
                local_group = prepared_group or any(isinstance(leaf, RecordLocalActivity) for leaf in cmd)
                explicit_policy = cmd[0]._parallel_group_path[0].get("parallel_group_policy") if cmd else None
                if explicit_policy is not None and local_group:
                    raise LocalActivityExecutionAborted("parallel_group_policy requires qualified local admission")
                if explicit_policy == "cancel_remaining" and any(
                    isinstance(leaf, ScheduleActivity | StartChildWorkflow)
                    and leaf.cancellation_policy == CancellationPolicy.WAIT_CANCELLATION_COMPLETED for leaf in cmd
                ):
                    raise LocalActivityExecutionAborted("parallel_group_wait_cancellation_unqualified")
                fails_fast, marked, record_decision = (
                    _absent_policy_failure_decision(cmd) if cmd and not local_group and explicit_policy is None
                    else (False, None, False)
                )
                settling = explicit_policy == "settle"
                if explicit_policy is not None or fails_fast:
                    consumed = _consume_policy_group(cmd, marked, settle=settling)
                    if consumed is None:
                        _set_replaying(False)
                        for offset, leaf in enumerate(cmd):
                            _assert_pending_step_matches(leaf, offset)
                        return _state(pending if _group_is_open(cmd) else [*pending, *cmd])
                    vals, consumed_steps, failed = consumed
                    if failed is not None:
                        failed_step = next(step for step, value in zip(consumed_steps, vals, strict=True)
                                           if value is failed)
                        _observe_replay_outcomes([failed_step.history_index])
                        leaf = cmd[failed_step.workflow_sequence - cmd[0]._parallel_group_path[0][
                            "parallel_group_base_sequence"]]
                        if isinstance(leaf, ScheduleActivity):
                            ctx._business_clock.observe_propagated_activity_failure(
                                (failed_step.history_index, failed_step.workflow_sequence,
                                 leaf.activity_type, leaf._parallel_group_path), reconstruction=reconstruction_only,
                            )
                        else:
                            ctx._business_clock.unavailable()
                        if marked is not None:
                            # The recorded decision is the next durable step.
                            decision_step = recorded_steps[result_cursor]
                            if (decision_step.workflow_sequence
                                    != cmd[0]._parallel_group_path[0]["parallel_group_base_sequence"] + needed):
                                raise NonDeterministicReplayError(
                                    decision_step.workflow_sequence, "parallel failure decision",
                                    decision_step.event_types,
                                    detail="parallel failure decision is not the step after its group",
                                )
                            result_cursor += 1
                            authored_sequence = max(authored_sequence, decision_step.workflow_sequence + 1)
                        elif record_decision:
                            root = cmd[0]._parallel_group_path[0]
                            pending.append(RecordSideEffect({PARALLEL_FAILURE_DECISION: {
                                "parallel_group_id": root["parallel_group_id"],
                                "parallel_group_base_sequence": root["parallel_group_base_sequence"],
                                "parallel_group_size": needed,
                                "member_sequence": failed_step.workflow_sequence,
                            }}))
                            _skip_update_requests()
                            authored_sequence += 1
                        try:
                            _refresh_replay_logging()
                            advanced_cmd = _resume_business(gen.throw, failed)
                            continue
                        except StopIteration as stop:
                            return _terminal_state(stop.value, include_pending=record_decision)
                    _observe_replay_outcomes(step.history_index for step in consumed_steps)
                    # A member result that cannot bind faults the task.
                    if settling:
                        typed_values = [
                            ParallelOutcome(failure=value)
                            if isinstance(value, ActivityFailed | ChildWorkflowFailed)
                            else ParallelOutcome(value=_bind_result(leaf, value, step.workflow_sequence))
                            for leaf, value, step in zip(cmd, vals, consumed_steps, strict=True)
                        ]
                    else:
                        typed_values = [_bind_result(leaf, value, step.workflow_sequence)
                                        for leaf, value, step in zip(cmd, vals, consumed_steps, strict=True)]
                    if all(isinstance(leaf, ScheduleActivity) for leaf in cmd):
                        ctx._business_clock.observe_parallel_group(
                            [("activity", (step.history_index, step.workflow_sequence, leaf.activity_type,
                                           leaf._parallel_group_path))
                             for step, leaf in zip(consumed_steps, cmd, strict=True)],
                            None, reconstruction=reconstruction_only,
                        )
                    else:
                        ctx._business_clock.unavailable()
                    next_value = _parallel_result_shape(result_shape, typed_values)
                    continue
                if prepared_group:
                    group = _prepared_group(cmd)
                    if group is not None:
                        _set_replaying(False)
                        return _state(pending, prepared_local_activity_group=group)
                    if any(current_call_sequence + offset not in resolved_sequences for offset in range(needed)):
                        # Local results are durable. Remote members own their
                        # remaining work, with no repeat scheduling batch.
                        return _state(pending)
                elif any(isinstance(command, RecordLocalActivity) for command in cmd) and (
                    result_cursor + needed > len(resolved_results)
                ):
                    raise LocalActivityExecutionAborted("local groups require negotiated atomic prepared admission")
                if result_cursor + needed <= len(resolved_results):
                    for offset, child_command in enumerate(cmd):
                        _assert_next_step_matches(child_command, offset)
                    vals = resolved_results[result_cursor : result_cursor + needed]
                    consumed_steps = recorded_steps[result_cursor : result_cursor + needed]
                    result_cursor += needed
                    failed = _first_yield_failure(vals)
                    consumed_indexes = [step.history_index for step in consumed_steps]
                    if failed is not None:
                        failure_index = next(
                            step.history_index for step, value in zip(consumed_steps, vals, strict=True)
                            if value is failed
                        )
                        consumed_indexes = [
                            index for index in consumed_indexes
                            if index is not None and failure_index is not None and index <= failure_index
                        ]
                    _observe_replay_outcomes(consumed_indexes)
                    if failed is None:
                        # A member result that cannot bind faults the task.
                        vals = [
                            _bind_result(leaf, value, step.workflow_sequence)
                            for leaf, value, step in zip(cmd, vals, consumed_steps, strict=True)
                        ]
                    if not cmd:
                        ctx._business_clock.preserve_boundary()
                    elif all(
                        isinstance(leaf, ScheduleActivity | StartTimer | StartChildWorkflow) for leaf in cmd
                    ):
                        selected_failure = next(
                            (offset for offset, value in enumerate(vals) if failed is not None and value is failed),
                            None,
                        )
                        clock_members = []
                        for clock_step, leaf in zip(consumed_steps, cmd, strict=True):
                            clock_target: str | int
                            if isinstance(leaf, ScheduleActivity):
                                family, clock_target = "activity", leaf.activity_type
                            elif isinstance(leaf, StartTimer):
                                family, clock_target = "timer", leaf.delay_seconds
                            else:
                                family, clock_target = "child", leaf.workflow_type
                            clock_members.append((
                                family,
                                (clock_step.history_index, clock_step.workflow_sequence, clock_target,
                                 leaf._parallel_group_path),
                            ))
                        ctx._business_clock.observe_parallel_group(
                            clock_members, selected_failure, reconstruction=reconstruction_only,
                        )
                    else:
                        ctx._business_clock.unavailable()
                    if failed is not None:
                        try:
                            _refresh_replay_logging()
                            advanced_cmd = _resume_business(gen.throw, failed)
                            continue
                        except StopIteration as stop:
                            return _terminal_state(stop.value, include_pending=False)
                    next_value = _parallel_result_shape(result_shape, vals)
                    continue
                _set_replaying(False)
                for offset, child_command in enumerate(cmd):
                    _assert_pending_step_matches(child_command, offset)
                if cmd and _group_is_open(cmd):
                    # The members are already scheduled. Wait for them; a new
                    # batch would be a second group (sdk-python#338).
                    return _state(pending)
                pending.extend(cmd)
                return _state(pending)
            if isinstance(cmd, DurableOperationHandle):
                _assert_authored_selection_handle(cmd)
                if _selection_cancellation_for_handle(cmd) is not None:
                    _observe_replay_outcomes([
                        cancelled_selection_indexes[(cmd.selection_group_id, cmd.base_sequence)],
                    ])
                    try:
                        _refresh_replay_logging()
                        advanced_cmd = _resume_business(gen.throw,
                            DurableOperationCancelled(
                                cmd.selection_group_id,
                                cmd.key,
                                cmd.index,
                                cmd.kind,
                                cmd.identity,
                            )
                        )
                        continue
                    except StopIteration as stop:
                        return _terminal_state(stop.value, include_pending=False)
                fenced = _scoped_wait_cancellation_for_handle(cmd) or _abandoned_activity_cancellation_for_handle(cmd)
                if fenced is not None:
                    # Its scope's delivery cancelled the member's wait, or
                    # left its abandoned activity without an outcome, at an
                    # earlier call; awaiting it raises that cancellation.
                    try:
                        _refresh_replay_logging()
                        advanced_cmd = _resume_business(gen.throw, CancellationScopeCancelled(
                            "scope cancellation was requested", request_id=fenced.request_id, context=fenced,
                        ))
                        continue
                    except StopIteration as stop:
                        return _terminal_state(stop.value, include_pending=True)
                selection_shape: list[Any] | None = None
                selection_leaves: list[Any]
                if isinstance(cmd.operation, list):
                    selection_leaves, selection_shape = _annotate_parallel_commands(
                        cmd.operation,
                        cmd.base_sequence,
                    )
                else:
                    selection_leaves = [cmd.operation]
                # A recorded result that cannot bind faults the task.
                resolved, value, failure = _selection_member_value(
                    cmd.base_sequence,
                    cmd.size,
                    selection_shape,
                    leaves=selection_leaves,
                )
                if not resolved:
                    _set_replaying(False)
                    return _state(pending)
                _advance_selection_clock(cmd.base_sequence, cmd.size, failure)
                if failure is not None:
                    try:
                        _refresh_replay_logging()
                        advanced_cmd = _resume_business(gen.throw, failure)
                        continue
                    except StopIteration as stop:
                        return _terminal_state(stop.value, include_pending=True)
                for offset, leaf in enumerate(selection_leaves):
                    if isinstance(leaf, WaitCondition):
                        _apply_condition_wait_receivers(
                            _selection_leaf_identity(
                                "condition",
                                cmd.base_sequence + offset,
                            )
                        )
                next_value = value
                continue
            if isinstance(cmd, CancelDurableOperation):
                _assert_authored_selection_handle(cmd.handle)
                if _selection_cancellation_for_handle(cmd.handle) is None:
                    pending.append(cmd)
                    open_losers.pop(cmd.handle.identity, None)
                    cancellation_shape: list[Any] | None = None
                    if isinstance(cmd.handle.operation, list):
                        _, cancellation_shape = _annotate_parallel_commands(
                            cmd.handle.operation,
                            cmd.handle.base_sequence,
                        )
                    operation_is_terminal, _, _ = _selection_member_value(
                        cmd.handle.base_sequence,
                        cmd.handle.size,
                        cancellation_shape,
                    )
                    # Query replay may expose only state behind durable history.
                    # A terminal member is already a committed no-op boundary.
                    if (
                        stop_at_uncommitted_cancellation
                        and not operation_is_terminal
                        and _next_unconsumed_recorded_step() is None
                    ):
                        return _state(pending)
                next_value = None
                continue
            if isinstance(cmd, ContinueAsNew):
                return _terminal_state(cmd, include_pending=True)
            if isinstance(cmd, NexusServiceCall):
                if not service_operations_supported and _service_call_unrecorded():
                    # sdk-python#517: the Server would refuse the command on every
                    # attempt. Nothing is authored, so the call keeps no sequence.
                    authored_sequence = authored_sequence_before_call
                    _set_replaying(False)
                    try:
                        _refresh_replay_logging()
                        advanced_cmd = _resume_business(gen.throw, ServiceOperationsUnavailable(
                            endpoint_name=cmd.endpoint_name, service_name=cmd.service_name,
                            operation_name=cmd.operation_name,
                        ))
                        continue
                    except StopIteration as stop:
                        return _terminal_state(stop.value, include_pending=True)
                if result_cursor < len(resolved_results):
                    _assert_next_step_matches(cmd)
                    recorded_value = resolved_results[result_cursor]
                    if (
                        isinstance(recorded_value, Mapping)
                        and recorded_value.get("target_namespace") != cmd.target_namespace
                    ):
                        raise NonDeterministicReplayError(
                            current_call_sequence, "NexusServiceCall", ["SideEffectRecorded"],
                            detail="nexus_target_namespace_changed: recorded target differs from the workflow command",
                        )
                    result_cursor += 1
                    try:
                        next_value = (
                            recorded_value.result(
                                cmd, external_storage=external_storage,
                                external_storage_cache=external_storage_cache,
                            ) if isinstance(recorded_value, _ServiceCallDelivery)
                            else cmd.recorded_result(recorded_value)
                        )
                    except NexusOperationFailed as exc:
                        try:
                            _refresh_replay_logging()
                            advanced_cmd = _resume_business(gen.throw, exc)
                            continue
                        except StopIteration as stop:
                            return _terminal_state(stop.value, include_pending=False)
                    continue
                _set_replaying(False)
                _assert_pending_step_matches(cmd)
                if _next_unconsumed_recorded_step() is not None:
                    # Admission already has its durable sequence. A later task
                    # waits for that call's terminal history instead of starting
                    # the same operation again at a new sequence.
                    return _state(pending)
                pending.append(cmd)
                return _state(pending)
            if isinstance(cmd, SignalExternalWorkflow):
                if result_cursor < len(resolved_results):
                    _assert_next_step_matches(cmd)
                    next_value = resolved_results[result_cursor]
                    result_cursor += 1
                    continue
                _set_replaying(False)
                _assert_pending_step_matches(cmd)
                if _next_unconsumed_recorded_step() is not None:
                    # The request is recorded and its outcome is not: wait
                    # for that outcome instead of sending the signal again.
                    return _state(pending)
                pending.append(cmd)
                return _state(pending)
            if isinstance(cmd, RecordSideEffect):
                if result_cursor < len(resolved_results):
                    _assert_next_step_matches(cmd)
                    next_value = resolved_results[result_cursor]
                    if isinstance(cmd, RecordHistoryBudget):
                        next_value = _recorded_history_budget(next_value, recorded_steps, result_cursor)
                    result_cursor += 1
                    continue
                _set_replaying(False)
                _assert_pending_step_matches(cmd)
                if reconstruction_only:
                    # A query/update rebuild cannot author a missing marker or
                    # execute its callback. Only a workflow task may do that.
                    pending.append(cmd)
                    return _state(pending)
                if cmd._effect is not None:
                    try:
                        produced = cmd._effect()
                    except Exception as exc:
                        try:
                            _refresh_replay_logging()
                            advanced_cmd = _resume_business(gen.throw, exc)
                            continue
                        except StopIteration as stop:
                            return _terminal_state(stop.value, include_pending=True)
                    cmd._effect = None
                    cmd.result = _as_it_is_now(produced)
                    next_value = produced
                else:
                    next_value = cmd.result
                pending.append(cmd)
                if isinstance(cmd, RecordHistoryBudget):
                    next_value = HistoryBudget._from_record(cmd.result)
                continue
            if isinstance(cmd, RequestScopeCancellation):
                if not allow_cancellation_scope_authoring:
                    raise LocalActivityExecutionAborted(
                        "cancellation_scope_execution_not_supported: scope cancellation needs scope authoring",
                    )
                if result_cursor < len(resolved_results):
                    _assert_next_step_matches(cmd)
                    next_value = resolved_results[result_cursor]
                    result_cursor += 1
                    continue
                _set_replaying(False)
                _assert_pending_step_matches(cmd)
                pending.append(cmd)
                next_value = None
                continue
            if isinstance(cmd, UpsertMemo | UpsertSearchAttributes):
                if result_cursor < len(resolved_results):
                    _assert_next_step_matches(cmd)
                    next_value = resolved_results[result_cursor]
                    result_cursor += 1
                    continue
                _set_replaying(False)
                _assert_pending_step_matches(cmd)
                pending.append(cmd)
                next_value = None
                continue
            if isinstance(cmd, WaitCondition):
                # A condition that is already true is not persisted. Apply
                # receivers at the yield boundary before deciding whether the
                # next durable row belongs to this wait; otherwise a later
                # activity or condition can be mistaken for the transient
                # satisfied wait during cold replay.
                if _already_true_and_unrecorded(cmd):
                    terminal_condition_reopen_cmd = None
                    ctx._business_clock.keep_condition_prior()
                    next_value = True
                    continue
                next_opened = wait_opened[wait_yield_count] if wait_yield_count < len(wait_opened) else None
                if next_opened is not None and allow_cancellation_scope_authoring:
                    scope_wait_step = recorded_wait_steps[wait_yield_count]
                    if scope_wait_step.workflow_sequence != current_call_sequence:
                        raise NonDeterministicReplayError(
                            current_call_sequence, "condition wait", scope_wait_step.event_types,
                            detail="recorded condition belongs to a different authored call",
                        )
                    _assert_step_matches(cmd, scope_wait_step)
                next_opened_mismatch = _condition_wait_mismatch(next_opened, cmd) if next_opened is not None else None
                if next_opened is None or next_opened_mismatch is not None:
                    try:
                        already_satisfied = bool(cmd.predicate())
                    except Exception as exc:
                        return _state(
                            [
                                _fail_workflow_from_exception(
                                    exc,
                                    prefix="wait_condition predicate raised",
                                )
                            ]
                        )
                    if already_satisfied:
                        terminal_condition_reopen_cmd = None
                        ctx._business_clock.keep_condition_prior()
                        next_value = True
                        continue
                    if next_opened_mismatch is not None:
                        raise next_opened_mismatch
                    step = _next_unconsumed_recorded_step()
                    if step is not None:
                        _assert_step_matches(cmd, step)
                    _set_replaying(False)
                    cmd._ordered_inputs = (
                        allow_ordered_condition_inputs
                        and author_ordered_condition_inputs
                        and cmd.timeout_seconds is not None
                    )
                    # The first physical opening records the occurrence's
                    # resolution clock decision; its reopens keep it.
                    cmd._resolution_clock = (
                        condition_resolution_offer.authoring and _condition_resolution_clock.authorable(cmd)
                    )
                    pending.append(cmd)
                    return _state(pending)
                # Terminal cleanup may only skip a later open after this
                # yielded wait has already replayed at least one false reopen.
                consumed_reopen_for_current_wait = False
                first_open_index = wait_yield_count
                while True:
                    resolution: str | None = None
                    opened: dict[str, Any] | None = None
                    if wait_yield_count < len(wait_opened):
                        previous_sequence = current_call_sequence
                        if allow_cancellation_scope_authoring:
                            scope_wait_step = recorded_wait_steps[wait_yield_count]
                            _assert_step_matches(cmd, scope_wait_step)
                            current_call_sequence = max(current_call_sequence, scope_wait_step.workflow_sequence)
                            authored_sequence = max(authored_sequence, current_call_sequence + 1)
                            if current_call_sequence > previous_sequence:
                                # The wait opened again here. The first opening
                                # is closed and can't take the scope's
                                # cancellation (sdk-python#627).
                                reopened = CancellationDelivery(
                                    "candidate-scope-boundary", current_call_sequence, "condition",
                                )
                                scoped_delivery = committed_scopes.deliveries.get(current_call_sequence)
                                if (scoped_delivery is not None
                                        and current_call_sequence not in consumed_scope_deliveries):
                                    _assert_scope_delivery_matches(reopened, scoped_delivery)
                                    terminal = _consume_scope_delivery(cmd, scoped_delivery)
                                    if terminal is not None:
                                        return terminal
                                    break
                                if _pending_scope_delivery(cmd, reopened):
                                    return _state(pending)
                        if cancellation.request is not None and wait_yield_count < len(recorded_wait_steps):
                            physical_sequence = recorded_wait_steps[wait_yield_count].workflow_sequence
                            if physical_sequence > previous_sequence:
                                current_call_sequence = physical_sequence
                                authored_sequence = max(authored_sequence, physical_sequence + 1)
                                physical_boundary = CancellationDelivery(
                                    cancellation.request.request_id, physical_sequence, "condition",
                                )
                                if (
                                    cancellation.delivery is not None and not cancellation_consumed
                                    and cancellation.delivery.sequence == physical_sequence
                                ):
                                    if cancellation.delivery != physical_boundary or ctx._cancellation_shield_depth > 0:
                                        raise NonDeterministicReplayError(
                                            physical_sequence, "matching unshielded reopened condition",
                                            ["CooperativeCancellationDelivered"],
                                        )
                                    terminal = _consume_cancellation(cmd, physical_boundary)
                                    if terminal is not None:
                                        return terminal
                                    break
                                if (
                                    cancellation.delivery is None and not cancellation_consumed
                                    and ctx._cancellation_shield_depth == 0
                                    and ctx._cancellation_scope_id == "root" and _scope_call_membership(cmd) == "root"
                                    and cancellation.eligible(physical_sequence)
                                ):
                                    _assert_cancellation_call_matches(cmd, physical_boundary)
                                    cancellation_intent = physical_boundary
                                    return _state(pending)
                        if wait_yield_count < len(recorded_wait_steps):
                            _assert_step_matches(cmd, recorded_wait_steps[wait_yield_count])
                        opened = wait_opened[wait_yield_count]
                        mismatch = _condition_wait_mismatch(opened, cmd)
                        if mismatch is not None:
                            raise mismatch
                        opened_id = opened.get("condition_wait_id")
                        if isinstance(opened_id, str):
                            ordered_wait = ordered_condition_history.waits.get(opened_id)
                            if ordered_wait is not None:
                                try:
                                    resolution_value, receipt, _ = _ordered_condition_result(
                                        opened_id, ordered_wait, cmd.predicate,
                                    )
                                except LocalActivityExecutionAborted:
                                    raise
                                except Exception as exc:
                                    return _state([
                                        _fail_workflow_from_exception(exc, prefix="wait_condition predicate raised"),
                                    ])
                                if (ordered_wait.settled is None and tracked_turns is not None
                                        and wait_yield_count + 1 == len(wait_opened)):
                                    tracked_turns.enter_condition_evaluation_turn(opened_id)
                                if resolution_value is None:
                                    return _state(pending)
                                if ordered_wait.settled is None:
                                    pending.append(_ResolveConditionWait(opened_id, resolution_value, receipt))
                                else:
                                    _observe_replay_outcomes([condition_wait_terminal_indexes.get(opened_id)])
                                _release_ordered_condition_receivers(opened_id)
                                terminal_condition_reopen_cmd = None
                                # The worker writes an ordered resolution at
                                # completion. Only a marked wait's positive
                                # resolution carries the instant its task
                                # offered; otherwise the value is kept.
                                opening_index = wait_opened_event_indexes[wait_yield_count]
                                if resolution_value is not True:
                                    ctx._business_clock.keep_condition_prior()
                                elif ordered_wait.settled is None:
                                    ctx._business_clock.observe_condition_candidate(
                                        opening_index,
                                        condition_resolution_offer.candidate(opened_id)
                                        if _condition_resolution_clock.marked(opened) else None,
                                    )
                                else:
                                    ctx._business_clock.observe_condition_resolution(opening_index)
                                next_value = resolution_value
                                wait_yield_count += 1
                                break
                            resolution = wait_resolutions.get(opened_id)
                            _apply_condition_wait_receivers(opened_id)
                            if resolution is not None:
                                _observe_replay_outcomes([condition_wait_terminal_indexes.get(opened_id)])
                            elif tracked_turns is not None and wait_yield_count + 1 == len(wait_opened):
                                tracked_turns.enter_condition_evaluation_turn(opened_id)
                    next_wait_index = wait_yield_count + 1
                    has_reopened_same_wait = (
                        opened is not None
                        and next_wait_index < len(wait_opened)
                        and _same_logical_condition_wait(
                            wait_opened[next_wait_index], cmd, chain_first=wait_opened[first_open_index],
                            chain_current=opened, next_index=next_wait_index,
                        )
                    )
                    if resolution == "timed_out":
                        if has_reopened_same_wait and _opened_before_terminal(next_wait_index, opened):
                            # The same wait was opened again while this one was
                            # still open (a duplicate open, server#1015), so this
                            # physical wait's later timeout does not end the
                            # logical wait (#253, sdk-php#283). It is consumed
                            # as a reopen, so the reopen bound applies (#248).
                            _assert_reopen_within_first_timeout(first_open_index, next_wait_index)
                            consumed_reopen_for_current_wait = True
                            wait_yield_count = next_wait_index
                            continue
                        terminal_condition_reopen_cmd = None
                        ctx._business_clock.observe_condition_timeout(
                            opened.get("condition_wait_id") if opened is not None else None,
                            reconstruction=reconstruction_only,
                        )
                        next_value = False
                        wait_yield_count += 1
                        break
                    try:
                        satisfied = bool(cmd.predicate())
                    except Exception as exc:
                        return _state([_fail_workflow_from_exception(
                            exc,
                            prefix="wait_condition predicate raised",
                        )])
                    if resolution == "satisfied":
                        if has_reopened_same_wait and (
                            not satisfied or _opened_before_terminal(next_wait_index, opened)
                        ):
                            # An already-open duplicate belongs to this wait
                            # even when the older open satisfied it (#256).
                            # An open after satisfaction can be a separate
                            # authored call, with its own timeout (#248).
                            _assert_reopen_within_first_timeout(first_open_index, next_wait_index)
                            consumed_reopen_for_current_wait = True
                            wait_yield_count = next_wait_index
                            continue

                        terminal_condition_reopen_cmd = (
                            cmd
                            if has_reopened_same_wait and consumed_reopen_for_current_wait
                            else None
                        )
                        terminal_condition_chain_first = wait_opened[first_open_index]
                        terminal_condition_chain_current = opened
                        # The settlement is recorded when the resuming task
                        # completes, after this code ran. Only its versioned
                        # resolution clock is a boundary; legacy keeps the value.
                        ctx._business_clock.observe_condition_resolution(
                            wait_opened_event_indexes[wait_yield_count] if opened is not None else None,
                        )
                        next_value = True
                        wait_yield_count += 1
                        break
                    if satisfied:
                        terminal_condition_reopen_cmd = (
                            cmd
                            if has_reopened_same_wait and consumed_reopen_for_current_wait
                            else None
                        )
                        terminal_condition_chain_first = wait_opened[first_open_index]
                        terminal_condition_chain_current = opened
                        # The first task that runs past a satisfied marked
                        # wait confirms it, whatever resumed it, and reads
                        # the instant its lease bound to exactly this wait.
                        # It never confirms late: code a previous task ran
                        # after this wait kept the value it read then.
                        live_opening = wait_opened_event_indexes[wait_yield_count] if opened is not None else None
                        live_id = opened.get("condition_wait_id") if opened is not None else None
                        if (
                            not ctx._business_clock.observe_condition_resolution(live_opening)
                            and live_opening is not None and opened is not None and isinstance(live_id, str)
                            and not has_reopened_same_wait and _condition_resolution_clock.marked(opened)
                            and condition_resolution_offer.confirms(live_id)
                            # Work this claim committed after confirming in an
                            # earlier pass (a prepared local activity) is this
                            # task's own continuation, not an earlier task's.
                            and (condition_resolution_offer.confirmed_on_claim == live_id
                                 or not _condition_continuation_committed(opened))
                        ):
                            condition_resolution_confirmation = live_id
                            ctx._business_clock.observe_condition_candidate(
                                live_opening, condition_resolution_offer.candidate(live_id),
                            )
                        next_value = True
                        wait_yield_count += 1
                        break

                    # A single logical wait can be re-opened in history after
                    # non-satisfying signals. Consume repeated physical opens
                    # with the same key/fingerprint before declaring the
                    # logical wait still pending.
                    if has_reopened_same_wait:
                        _assert_reopen_within_first_timeout(first_open_index, next_wait_index)
                        consumed_reopen_for_current_wait = True
                        wait_yield_count = next_wait_index
                        continue

                    _set_replaying(False)
                    pending.append(
                        _reopened_with_remaining_timeout(cmd, first_open_index)
                        if opened is not None else cmd
                    )
                    wait_yield_count = next_wait_index
                    return _state(pending)
                continue
            if isinstance(cmd, ScheduleActivity | RecordLocalActivity | StartTimer | StartChildWorkflow):
                if result_cursor < len(resolved_results):
                    _assert_next_step_matches(cmd)
                    val = resolved_results[result_cursor]
                    step = recorded_steps[result_cursor]
                    if isinstance(cmd, ScheduleActivity | StartTimer | StartChildWorkflow):
                        ctx._business_clock.observe(step.history_index, step.shape, step.workflow_sequence)
                    if not isinstance(cmd, RecordLocalActivity) or prepare_local_activities:
                        _observe_replay_outcomes(
                            [step.history_index], tracked_input_required=isinstance(cmd, ScheduleActivity | StartTimer),
                        )
                    result_cursor += 1
                    if not isinstance(val, ActivityFailed | ChildWorkflowFailed):
                        # A result that cannot bind faults the task.
                        val = _bind_result(cmd, val, step.workflow_sequence)
                    if isinstance(val, ActivityFailed | ChildWorkflowFailed):
                        try:
                            _refresh_replay_logging()
                            advanced_cmd = _resume_business(gen.throw, val)
                            continue
                        except StopIteration as stop:
                            return _terminal_state(stop.value, include_pending=False)
                    next_value = val
                    continue
                _set_replaying(False)
                _assert_pending_step_matches(cmd)
                if not isinstance(cmd, RecordLocalActivity) and _next_unconsumed_recorded_step() is not None:
                    # A signal may wake a workflow while its existing operation is
                    # still pending. Reissuing it allocates a new durable sequence
                    # and can move a timer's deadline or duplicate external work.
                    return _state(pending)
                if isinstance(cmd, RecordLocalActivity) and prepare_local_activities:
                    return _state(pending, _prepared_call(cmd, current_call_sequence))
                if isinstance(cmd, RecordLocalActivity) and local_activity_executor is not None:
                    local_result = local_activity_executor(cmd)
                    if cmd.outcome is None or cmd.arguments_envelope is None:
                        raise ValueError("local activity executor did not produce a durable outcome")
                    pending.append(cmd)
                    if isinstance(local_result, ActivityFailed):
                        try:
                            _refresh_replay_logging()
                            advanced_cmd = _resume_business(gen.throw, local_result)
                            continue
                        except StopIteration as stop:
                            return _terminal_state(stop.value, include_pending=True)
                    next_value = local_result
                    continue
                pending.append(cmd)
                return _state(pending)
            raise TypeError(f"workflow yielded unsupported command: {cmd!r}")
    except StopIteration as stop:
        try:
            return _terminal_state(stop.value, include_pending=True)
        except Exception as exc:
            if exc is refused_step or isinstance(exc, (
                NonDeterministicReplayError, InvalidWorkflowDefinition, ContinueAsNewTargetUnsupported,
                PayloadTypeMismatch, UpdateHandlerUnavailable, SignalHandlerUnavailable, SignalHandlerFailed,
            )):
                raise
            return _state(pending + [_fail_workflow_from_exception(exc)])
    except _WORKFLOW_TASK_FAULTS:
        # A recorded value that cannot bind, a recorded update or signal
        # application without its handler, or a signal handler that raised
        # faults the workflow task; it is never a workflow failure.
        raise
    except NonDeterministicReplayError as exc:
        if matching_yield and exc.workflow_source is None:
            exc.workflow_source = _authored_source(gen)
        raise
    except InvalidWorkflowDefinition:
        raise
    except (LocalActivityExecutionAborted, ContinueAsNewTargetUnsupported):
        raise
    except WorkflowCancelled as exc:
        return _state(pending + [ctx._workflow_failure(exc)])
    except Exception as exc:
        if exc is refused_step:
            raise
        _refuse_unyielded_steps(None, exc)
        return _state(pending + [_fail_workflow_from_exception(exc)])
    finally:
        _ACTIVE_WORKFLOW_REPLAY.reset(replay_token)
