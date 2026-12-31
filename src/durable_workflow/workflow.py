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
from bisect import bisect_right
from collections import deque
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping, Sequence
from contextvars import ContextVar
from copy import copy
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from pathlib import PureWindowsPath
from typing import Any, TypeVar, cast

from . import (
    _applied_messages,
    _argument_comparison,
    _behavior_flags,
    _decided_selection,
    _search_attributes,
    _timeout_cleanup,
    _unyielded,
    replay_clock,
    serializer,
)
from ._cancellation_scope import (
    CancellationScopeHistory,
    opened_scopes,
    scope_identity,
    update_scope_requests,
    waited_scope,
)
from ._cancellation_scope_history import (
    CancellationScopeDeliveryIntent,
    CommittedCancellationScopeHistory,
    ScopeBoundary,
    scoped_wait_cancellation,
)
from ._command_contract import CommandArgumentsError, command_arguments, command_handler_contract
from ._condition_fingerprint import fingerprint as _stable_condition_fingerprint
from ._condition_fingerprint import fingerprint_verdict
from ._continue_as_new import ContinueAsNewTargetBuild
from ._continue_as_new import valid_target as _valid_continue_as_new_target
from ._cooperative_cancellation import (
    SCOPE_EXIT,
    CancellationDelivery,
    CancellationRequest,
    read_cancellation_history,
)
from ._failure_reporting import exception_message, matches_recorded_failure_message
from ._history_export import (
    BUNDLE_SCHEMA,
    PORTABLE_BUNDLE_SCHEMA,
    SUPPORTED_BUNDLE_SCHEMA_VERSIONS,
    TRACKED_BUNDLE_SCHEMA_VERSION,
)
from ._nesting import detached, maps_in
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
from ._whole_numbers import whole, whole_policy
from ._workflow_task_history import read_observation_history
from ._workflow_turn_replay import UndeclaredStagedWorkflowPatch, WorkflowTurnReplay, validated_patch_ids
from .cancellation import (
    CancellationContext,
    CancellationPolicy,
    ParentClosePolicy,
    ScopedCancellationContext,
    _canonical_activity_policy,
    _canonical_child_policies,
)
from .client import WorkflowStreamAppendItem
from .errors import (
    ActivityFailed,
    ActivityFailureCause,
    CancellationScopeCancelled,
    CancellationScopeNotSupported,
    ChildWorkflowCancelled,
    ChildWorkflowFailed,
    ChildWorkflowTerminated,
    DuplicateRegistrationError,
    DurableOperationCancelled,
    ExternalPayloadError,
    InvalidWorkflowDefinition,
    NexusOperationFailed,
    NonDeterministicReplayError,
    PayloadProtectionError,
    PayloadTypeMismatch,
    QueryFailed,
    RunOfAnEarlierRelease,
    SagaCompensationFailed,
    SignalHandlerFailed,
    SignalHandlerUnavailable,
    TypedValueError,
    UnfitSignal,
    UpdateHandlerUnavailable,
    WorkflowCancelled,
    WorkflowEntryArgumentsMismatchError,
    WorkflowPayloadDecodeError,
    WorkflowSourceLocation,
    _cancellation_requested,
    _unprotected_step,
    payload_codec_error,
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


def _authored_left_scope() -> str | None:
    """The cancelled scope that a step in a shield is written in, but doesn't belong to."""
    context = _ACTIVE_WORKFLOW_REPLAY.get()
    if context is None or _authored_shieldable_scope() == context._cancellation_scope_id:
        return None
    return context._cancellation_scope_id


def _without_scope_reason(
    context: CancellationContext | ScopedCancellationContext,
) -> CancellationContext | ScopedCancellationContext:
    """Leave out a reason that workflow code gave for cancelling a scope.

    With payload protection it isn't sent, so an earlier history that has one
    replays like a new one. The reason of a client's ``cancel()`` stays.
    """
    if isinstance(context, ScopedCancellationContext):
        if context.root_scope_id == "root":
            return context
        return replace(context, root_context=replace(context.root_context, reason=None))
    origin = context.scope_origin
    if origin is None or origin.root_scope_id == "root":
        return context
    return replace(
        context, reason=None,
        scope_origin=replace(origin, root_context=replace(origin.root_context, reason=None)),
    )


def _step_name(value: object) -> str:
    """Name a step for an error. The Server stores the error, so it leaves out the step's arguments."""
    named = getattr(value, "activity_type", None) or getattr(value, "workflow_type", None)
    ours = type(value).__module__ == __name__ and isinstance(named, str)
    return f"{type(value).__name__} {named!r}" if ours else type(value).__name__


def _recorded_message_streams(events: Iterable[Mapping[str, Any]]) -> set[str]:
    """The streams that a run read, from the positions and the waits that its history holds."""
    names: set[str] = set()
    for event in events:
        payload = event.get("payload")
        if not isinstance(payload, Mapping):
            continue
        if _history_event_type(event) == "MessageCursorAdvanced" and isinstance(payload.get("stream_key"), str):
            names.add(payload["stream_key"])
        elif _history_event_type(event) == "ConditionWaitOpened" and isinstance(payload.get("condition_key"), str):
            wait = re.fullmatch(r"message-stream:(.+):\d+", payload["condition_key"])
            if wait is not None:
                names.add(wait[1])
    return names


def _authored_scope_cleanup() -> dict[str, str] | None:
    context = _ACTIVE_WORKFLOW_REPLAY.get()
    if context is None or context._cancellation_shield_depth < 1:
        return None
    cancellation = context._cancellation_context
    if not isinstance(cancellation, ScopedCancellationContext):
        return None
    if (context._cancellation_scope_id in context._scope_cancellation_states
            and context._cancellation_scope_id not in context._scope_cleanup_proofs):
        return None
    # A scope around this one can have been cancelled later, by a delivery of its own.
    proof = context._scope_cleanup_proofs.get(
        context._cancellation_scope_id, context._scope_cleanup_proofs.get(cancellation.scope_id))
    if proof is None:
        raise LocalActivityExecutionAborted("scoped cleanup requires its consumed original delivery")
    return dict(proof)


def _authored_timer_scope() -> str:
    """A timer of a cleanup stays in the cancelled scope if the scope's delivery allows it."""
    return _authored_shieldable_scope() if _authored_scope_cleanup() is None else _authored_cancellation_scope()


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


_LONGEST_WAIT = 365 * 24 * 3600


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

    ``max_attempts`` counts the first attempt and is 3 unless you set it.
    ``None`` means no limit. An activity that is scheduled without any policy
    has no limit either: the Server tries it again after 1 second, then after
    twice as long each time, up to 100 seconds. A child workflow without a
    policy runs once.

    Use :meth:`exponential` for generated backoff with a finite default cap.
    Without ``maximum_interval_seconds``, the constructor lets the interval
    grow up to a year.
    """

    max_attempts: int | None = 3
    initial_interval_seconds: float = 1.0
    backoff_coefficient: float = 2.0
    maximum_interval_seconds: float | None = None
    non_retryable_error_types: list[str] = field(default_factory=list)
    backoff_seconds: list[int] | None = None

    def __post_init__(self) -> None:
        self._check()

    def _check(self) -> None:
        """Refuse a number that no attempt can use, where the policy is written and not when it is sent."""
        self.max_attempts = whole("max_attempts", self.max_attempts)
        for name, minimum in (
            ("initial_interval_seconds", 0), ("backoff_coefficient", 1), ("maximum_interval_seconds", 0),
        ):
            value = getattr(self, name)
            if not isinstance(value, int | float):
                setattr(self, name, whole(name, value, minimum))
            elif value < minimum:
                raise ValueError(f"{name} must be >= {minimum}")
        for wait in self.backoff_seconds or ():
            try:
                int(wait)
            except (TypeError, ValueError, OverflowError):
                whole("backoff_seconds", wait, 0)

    @classmethod
    def exponential(
        cls,
        *,
        max_attempts: int | None = 3,
        initial_interval_seconds: float = 1.0,
        backoff_coefficient: float = 2.0,
        maximum_interval_seconds: float = 60.0,
        non_retryable_error_types: list[str] | None = None,
    ) -> ActivityRetryPolicy:
        """Generate capped backoff, counting the first attempt in ``max_attempts``.

        ``max_attempts=None`` means no limit. The maximum defaults to 60 seconds
        and must be finite and non-negative. Fractional intervals are rounded up
        to whole seconds.
        """
        max_attempts = whole("max_attempts", max_attempts)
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
        self._check()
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

        # The Server repeats the last wait, takes at most 1,000 of them, and refuses one beyond its calendar.
        maximum = _LONGEST_WAIT if self.maximum_interval_seconds is None else self.maximum_interval_seconds
        seconds: list[int] = []
        current = self.initial_interval_seconds
        for _ in range(1000 if self.max_attempts is None else min(self.max_attempts - 1, 1000)):
            seconds.append(math.ceil(min(current, maximum)))
            if current >= maximum or self.backoff_coefficient == 1:
                break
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
    and from activity retry. A child workflow needs a number of attempts.
    """


ChildWorkflowRetryPolicyInput = ChildWorkflowRetryPolicy | ActivityRetryPolicy | Mapping[str, Any]


_ACTIVITY_TIMEOUTS = (
    "start_to_close_timeout", "schedule_to_start_timeout", "schedule_to_close_timeout", "heartbeat_timeout",
)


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
    # The cancelled scope that a saga's undo step was registered in.
    _left_scope_id: str | None = field(default=None, init=False, repr=False, compare=False)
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
        for name in _ACTIVITY_TIMEOUTS:
            setattr(self, name, whole(name, getattr(self, name)))
        self.retry_policy = whole_policy(self.retry_policy)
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
        default_factory=_authored_shieldable_scope, init=False, repr=False, compare=False,
    )
    _left_scope_id: str | None = field(default_factory=_authored_left_scope, init=False, repr=False, compare=False)
    outcome: dict[str, Any] | None = field(default=None, init=False, repr=False)
    arguments_envelope: dict[str, Any] | None = field(default=None, init=False, repr=False)
    result_envelope: dict[str, Any] | None = field(default=None, init=False, repr=False)
    _parallel_group_path: list[dict[str, Any]] | None = field(default=None, init=False, repr=False, compare=False)
    #: It began in a shield, so the run's cancellation doesn't stop it.
    _shielded: bool = field(default=False, init=False, repr=False, compare=False)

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
    """This worker can't go on with the workflow task. The task fails with the reason, and the Server retries it."""


class WorkflowClaimLost(LocalActivityExecutionAborted):
    """The worker has no say in the task any more, so it reports nothing: the lease is gone or ends unused."""


class LocalActivityCancelled(LocalActivityExecutionAborted):
    """The run was cancelled, and the local activity didn't start, or stopped because of it."""


@dataclass
class RanLocally:
    """The steps of a task up to the last local activity that ran in it, also if the replay then fails."""

    commands: list[Command] = field(default_factory=list)
    next_sequence: int = 0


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
        default_factory=_authored_timer_scope, init=False, repr=False, compare=False,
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
    """``"timeout_cleanup"`` or ``"cancellation"`` when the delivered interruption escaped workflow code."""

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
    """Worker command completing an accepted workflow update."""

    update_id: str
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
        return detached(value)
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
        self._policies()
        _validate_child_workflow_id(self.workflow_id)
        if isinstance(self.retry_policy, ActivityRetryPolicy) and self.retry_policy.max_attempts is None:
            raise ValueError("the retry policy of a child workflow needs a number for max_attempts")
        self.execution_timeout_seconds = whole("execution_timeout_seconds", self.execution_timeout_seconds)
        self.run_timeout_seconds = whole("run_timeout_seconds", self.run_timeout_seconds)
        self.retry_policy = whole_policy(self.retry_policy)
        self._validate_timeout_cleanup()

    def _policies(self) -> dict[str, str]:
        # The Server takes a child without a cancellation policy for one that nobody cancels.
        cancellation = CancellationPolicy.TRY_CANCEL if self.cancellation_policy is None else self.cancellation_policy
        return _canonical_child_policies({
            "parent_close_policy": self.parent_close_policy, "cancellation_policy": cancellation,
        })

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
        cmd.update(self._policies())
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
    for item in maps_in(value):
        entries = sorted(item.items())
        item.clear()
        item.update(entries)
    return value


def _memo_avro_bytes(value: Any) -> bytes:
    return base64.b64decode(serializer.encode(value, size_warning=None), validate=True)


def _memo_replay_identity(value: Mapping[str, Any]) -> str:
    return serializer.encode(_canonical_memo_entries(value), size_warning=None)


# Core's UpsertSearchAttributesCall, which the Server applies before storing
# SearchAttributesUpserted. Replay compares the canonical forms exactly and
# refuses anything outside this portable value domain.
_SEARCH_ATTRIBUTE_KEY_PATTERN = re.compile(r"[A-Za-z0-9_.:-]{1,64}")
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


def _tagged_search_attributes(attributes: Any, *, authored: bool = False) -> dict[str, tuple[str, Any]]:
    """Return a search-attribute update with the type of each value.

    Raises ValueError for any value Core's UpsertSearchAttributesCall rejects.
    The type tag keeps distinct values distinct (1, 1.0, True and "1"). An
    authored tuple is sent as the same JSON list, so it is checked as a list.
    """
    if not isinstance(attributes, Mapping) or not attributes:
        raise ValueError("search attributes must be a non-empty object")
    tagged: dict[str, tuple[str, Any]] = {}
    for key, value in attributes.items():
        if not isinstance(key, str) or _SEARCH_ATTRIBUTE_KEY_PATTERN.fullmatch(key) is None:
            # Name only the type: an invalid key may carry arbitrary data.
            raise ValueError(f"a search attribute key ({_json_type_name(key)}) is not 1-64 URL-safe characters")
        if authored and type(value) is tuple:
            value = list(value)
        if value is None:
            tagged[key] = ("null", None)
        elif isinstance(value, bool):
            tagged[key] = ("bool", value)
        elif isinstance(value, int):
            if not _INT64_MIN <= value <= _INT64_MAX:
                raise ValueError(f"search attribute [{key}] integer is outside the 64-bit range")
            tagged[key] = ("int", value)
        elif isinstance(value, float):
            if not math.isfinite(value):
                raise ValueError(f"search attribute [{key}] must be a finite number")
            tagged[key] = ("float", value)
        elif isinstance(value, str):
            tagged[key] = ("string", value)
        elif type(value) is list:
            if not all(isinstance(item, str) for item in value):
                raise ValueError(f"search attribute [{key}] list values must contain only strings")
            tagged[key] = ("list", tuple(value))
        else:
            raise ValueError(f"search attribute [{key}] must be a string, number, boolean, string list or null")
    return tagged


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
    if not isinstance(recorded, Mapping):
        return "recorded attribute_types is not an object"
    # A null value has no type.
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
        try:
            canonical = _canonical_memo_value(value)
            size = len(_memo_avro_bytes(canonical))
        except (TypeError, ValueError) as error:
            raise _unyielded.UnencodableValue(f"workflow memo value {key!r}: {error}") from error
        if size > _MAX_MEMO_VALUE_SIZE_BYTES:
            raise ValueError(
                f"workflow memo value {key!r} exceeds the {_MAX_MEMO_VALUE_SIZE_BYTES}-byte limit"
            )
        normalized[key] = canonical

    normalized = {key: normalized[key] for key in sorted(normalized)}
    try:
        size = len(_memo_avro_bytes(normalized))
    except ValueError as error:  # The map around the entries is one more level.
        raise _unyielded.UnencodableValue(f"workflow memo: {error}") from error
    if size > _MAX_MEMO_TOTAL_SIZE_BYTES:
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
    (typically mutated by signal/update handlers), in every workflow task in
    which the wait is open. The wait opens once (``ConditionWaitOpened``). It
    ends when the condition is true (``ConditionWaitSatisfied``) or, if
    ``timeout_seconds`` is provided, when that time is over (``TimerFired``
    with ``timer_kind=condition_timeout``).
    """

    predicate: Callable[[], bool]
    condition_key: str | None = None
    condition_definition_fingerprint: str | None = None
    timeout_seconds: int | None = None
    #: Which of the workflow's conditions this is, as its identity in a race that never opened it.
    condition_wait_occurrence_id: str | None = None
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

        Only an activity and a timer can be cancelled like this. For a child
        or a group this raises ``ValueError``, also when it has ended: start
        the race in a cancellation scope, cancel the scope and await the
        member's handle. A condition has no wait left to cancel.
        """
        if self.kind not in ("activity", "timer", "condition"):
            raise ValueError(
                f"cancel() can't cancel the {self.kind} {self.key!r} of a race, only an activity or a timer. To cancel "
                "child workflows, start the race in ctx.cancellation_scope(), cancel the scope and await this handle."
            )
        return CancelDurableOperation(self)


def _decided_selection_result(
    group: SelectGroup, winner_index: int, value: Any, start: Callable[[Any], Any], kind: Callable[[Any], str],
) -> SelectionResult:
    """The result of a selection whose member at ``winner_index`` was decided when it began."""
    handles: dict[int | str, DurableOperationHandle] = {}
    for index, (key, operation) in enumerate(group.operations):
        member = _decided_selection.UnstartedMember(functools.partial(start, operation))
        if index == winner_index:
            member.settle(value, failed=False)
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
        value=value,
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
    """The condition of an open wait is true. The wait is named by the sequence of its opening."""

    sequence: int
    #: Another member of its race, or its time limit, can have ended the wait while the task runs.
    #: The Server then refuses this command and hands the task out again.
    contested: bool = False

    def to_server_command(self, task_queue: str, **_: Any) -> dict[str, Any]:
        return {"type": "resolve_condition_wait", "sequence": self.sequence}


class _GoOnInTheNextTask(BaseException):
    """An update's handler cancelled a scope. The task ends with the answers to the updates."""


class _ConditionRaised(BaseException):
    """A condition's predicate raised, which fails the workflow."""


@dataclass(eq=False)
class _WaitsAlone:
    """Conditions that the workflow awaits one by one, for a step that starts nothing else."""

    waits: list[WaitCondition]
    #: What the workflow gets for the values of all these waits.
    finish: Callable[[list[bool]], Any]
    values: list[bool] = field(default_factory=list)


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
    #: The update whose handler makes this request. History keeps it, so replay knows whose request it was.
    update_id: str | None = None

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
        if self.update_id is not None:
            command["update_id"] = self.update_id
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
            server_command.update(command._policies())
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
        for server_command in server_commands:
            if server_command["type"] == "request_scope_cancellation":
                # Nothing encrypts this text of the workflow's code, so it stays here.
                server_command.pop("reason", None)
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
_LOG = logging.getLogger("durable_workflow.workflow")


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


@dataclass(frozen=True)
class _ReadProtectedMessageStream:
    """Asks whether a read is new. Its messages aren't encrypted, so a new one ends the run."""

    name: str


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

        if self._context._protected_payloads:
            yield cast(Command, _ReadProtectedMessageStream(self.name))
        while not self._context._message_stream_pending(self.name):
            cursor = self._context._message_stream_cursor(self.name)
            self._context._message_stream_waits[self.name] = cursor
            yield self._context.wait_condition(
                lambda: self._context._message_stream_pending(self.name),
                key=f"message-stream:{self.name}:{cursor}",
            )

        self._context._message_stream_waits.pop(self.name, None)
        queue = self._context._message_stream_messages.get(self.name)
        batch = queue.pop_batch(max_items) if queue is not None else []
        if batch:
            self._context._message_stream_cursors[self.name] = batch[-1].position
        return batch

    def receive_one(self) -> Generator[Command, Any, MessageStreamMessage]:
        """Wait for and return the next message."""
        batch = yield from self.receive(1)
        return batch[0]


class _MessageStreamQueue:
    """Position-ordered queue of pending message-stream items with O(1) dedupe and pop."""

    __slots__ = ("_messages", "_positions", "_ids")

    def __init__(self) -> None:
        self._messages: deque[MessageStreamMessage] = deque()
        self._positions: set[int] = set()
        self._ids: set[str] = set()

    def __bool__(self) -> bool:
        return bool(self._messages)

    def add(self, message: MessageStreamMessage) -> None:
        if message.position in self._positions or message.message_id in self._ids:
            return
        self._positions.add(message.position)
        self._ids.add(message.message_id)
        if not self._messages or message.position > self._messages[-1].position:
            self._messages.append(message)
            return
        if message.position < self._messages[0].position:
            self._messages.appendleft(message)
            return
        ordered = list(self._messages)
        index = bisect_right([item.position for item in ordered], message.position)
        ordered.insert(index, message)
        self._messages = deque(ordered)

    def advance_cursor(self, through_position: int) -> None:
        while self._messages and self._messages[0].position <= through_position:
            removed = self._messages.popleft()
            self._positions.discard(removed.position)
            self._ids.discard(removed.message_id)

    def pop_batch(self, max_items: int) -> list[MessageStreamMessage]:
        count = min(max_items, len(self._messages))
        batch: list[MessageStreamMessage] = []
        for _ in range(count):
            message = self._messages.popleft()
            self._positions.discard(message.position)
            self._ids.discard(message.message_id)
            batch.append(message)
        return batch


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
                command = compensation.command
                registered_in = command._cancellation_scope_id
                if registered_in in self._context._scope_cancellation_states:
                    # Nothing new starts in a cancelled scope, so the step moves out of it (sdk-python#758).
                    command = replace(command)
                    command._left_scope_id = registered_in
                try:
                    yield command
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


@dataclass(frozen=True)
class _ReceiveRunCancellation:
    """The error of a scope left the outermost scope. If one of these requests is the run's own, it's delivered here."""

    request_ids: tuple[str, ...]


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
            _allow_wall_clock: bool = True,
        _protected_payloads: bool = False,
    ) -> None:
        self._workflow_id = workflow_id
        self._run_id = run_id
        self._protected_payloads = _protected_payloads
        self._current_time = current_time
        if self._current_time is None and _allow_wall_clock:
            self._current_time = datetime.now(timezone.utc)
        self._replay_clock_error: str | None = None
        self._clock = replay_clock.Clock(self._current_time)
        self._workflow_command_id = workflow_command_id or run_id or workflow_id
        # The workflow task's history budget figures (sdk-python#599).
        self._task_history_budget: HistoryBudget | None = None
        self._cancel_requested = bool(cancel_requested)
        self._cancellation_request_id: str | None = None
        self._cancellation_context: CancellationContext | ScopedCancellationContext | None = None
        # The cancellations that this runtime raised, compared by identity (server#1201).
        self._delivered_cancellations: list[WorkflowCancelled] = []
        self._scope_cancellation_states: dict[str, ScopedCancellationContext] = {}
        self._cancellation_scope_parents: dict[str, str] = {}
        self._scope_cleanup_proofs: dict[str, dict[str, str]] = {}
        self._cancellation_shield_depth = 0
        # The depth at which the current scope opened. Shields above it are the scope's own.
        self._cancellation_scope_shield_depth = 0
        self._cancellation_scope_id = "root"
        # The run's cancellation, once the code of a scope got it at a step from outside every scope.
        self._run_cancelled_in_scope: tuple[bool, str | None, CancellationContext | None] | None = None
        # Whether a scope with shield_parent=True around the code holds back the run's cancellation.
        self._in_shielded_scope = False
        # Set while an update or query handler runs (sdk-python#548).
        self._handler_scope_access: _HandlerScopeAccess | None = None
        seed = int(hashlib.sha256(run_id.encode()).hexdigest()[:16], 16)
        self._rng = random.Random(seed)
        self._uuid7_counter = 0
        self._nexus_call_counter = 0
        self._condition_wait_counter = 0
        # Set by replay over recorded logical turns (sdk-python#516).
        self._behavior_flag: Callable[[str], bool] = _no_behavior_flag
        self._message_stream_messages: dict[str, _MessageStreamQueue] = {}
        self._message_stream_cursors: dict[str, int] = {}
        self._message_stream_waits: dict[str, int] = {}
        #: The streams whose names stand in the run's history.
        self._recorded_message_streams: set[str] = set()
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
        # The first step whose value no payload can hold. The task fails with it.
        self._unencodable: _unyielded.UnencodableValue | None = None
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

        The body starts only after replay proves the scope's recorded opening.

        After the scope's cancellation arrived, no new step starts in it: each
        one raises the same ``CancellationScopeCancelled`` at once. Run cleanup
        in the scope inside ``cancellation_shield()``.

        If the whole run was cancelled, its cancellation arrives together with
        the scope's error where that leaves the outermost scope:
        :attr:`is_cancellation_requested` is true there, and all next steps are
        cleanup and need no shield. An error that names the scope's as its cause
        (``raise ... from error``) counts too. If the code in the scope handled
        the error, the next step outside raises :class:`WorkflowCancelled`.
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
        scope_id = yield _OpenCancellationScope(opening_parent, shield_parent or shielded)
        if not scope_identity(scope_id) or scope_id == "root":
            raise LocalActivityExecutionAborted("scope body requires its original canonical opening identity")
        self._cancellation_scope_parents[scope_id] = opening_parent
        outer_shield_depth, outer_shielded = self._cancellation_scope_shield_depth, self._in_shielded_scope
        self._in_shielded_scope = outer_shielded or shield_parent
        self._cancellation_scope_shield_depth = self._cancellation_shield_depth
        self._cancellation_scope_id = scope_id
        scoped_context = self._scope_cancellation_states.get(scope_id)
        self._cancel_requested = scoped_context is not None
        self._cancellation_request_id = scoped_context.request_id if scoped_context is not None else None
        self._cancellation_context = scoped_context
        try:
            try:
                result = body(CancellationScope(scope_id, opening_parent, shield_parent)) if takes_scope else body()
                if isinstance(result, Generator):
                    return (yield from result)
                return result
            finally:
                self._cancellation_scope_shield_depth, self._in_shielded_scope = outer_shield_depth, outer_shielded
                self._cancellation_scope_id = parent
                parent_context = self._scope_cancellation_states.get(parent)
                if parent_context is None:
                    self._cancel_requested, self._cancellation_request_id, self._cancellation_context = (
                        self._run_cancelled_in_scope if parent == "root" and self._run_cancelled_in_scope else prior)
                else:
                    self._cancel_requested = True
                    self._cancellation_request_id = parent_context.request_id
                    self._cancellation_context = parent_context
        except GeneratorExit:
            raise
        except BaseException as error:
            requests = self._run_requests_behind(error)
            if requests:
                yield _ReceiveRunCancellation(requests)
            raise

    def _run_requests_behind(self, error: BaseException) -> tuple[str, ...]:
        """The requests of runs that this error of a scope stands for, if it's now outside every scope and shield.

        A cancellation of the run reaches a scope first. The run's own arrives when that error comes out of the
        outermost scope, so the code there gets one error for both (.github#904).
        """
        if self._cancellation_scope_id != "root" or self._cancellation_shield_depth > 0:
            return ()
        return _timeout_cleanup.run_requests_behind(error, delivered=self._delivered_cancellations)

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
        not open raises ``ValueError``. Query handlers
        are read-only and get ``RuntimeError``, as do ``run()`` and signal
        handlers: workflow code yields :meth:`CancellationScope.cancel`.
        """
        access = self._handler_scope_access
        if access is None or access.kind == "query":
            raise RuntimeError(
                "only an update handler can request a cancellation scope's cancellation; query handlers are "
                "read-only, and workflow code yields scope.cancel()",
            )
        request = RequestScopeCancellation(scope_id, reason, cleanup_timeout_seconds)
        if scope_id not in opened_scopes(access.history, access.run_id):
            raise ValueError(f"an update handler can only cancel a scope this run opened; {scope_id!r} is not one")
        access.requests.append(request)

    def message_stream(self, name: str) -> MessageStream:
        """Open an instance-scoped durable input stream by its portable name."""
        if not isinstance(name, str) or not name or len(name) > 128:
            raise ValueError("message stream name must contain 1-128 characters")
        allowed = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._:-"
        if any(character not in allowed for character in name):
            raise ValueError("message stream name contains unsupported characters")
        return MessageStream(self, name)

    def _message_stream_pending(self, name: str) -> bool:
        return bool(self._message_stream_messages.get(name))

    def _message_stream_cursor(self, name: str) -> int:
        return self._message_stream_cursors.get(name, 0)

    def _accept_message_stream(self, arguments: list[Any]) -> None:
        if len(arguments) != 1 or not isinstance(arguments[0], Mapping):
            return
        envelope = arguments[0]
        stream_name = envelope.get("stream_name")
        if isinstance(stream_name, str):
            self._recorded_message_streams.add(stream_name)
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
            queue = self._message_stream_messages.get(stream_name)
            if queue is not None:
                queue.advance_cursor(through_position)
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
        queue = self._message_stream_messages.get(stream_name)
        if queue is None:
            queue = _MessageStreamQueue()
            self._message_stream_messages[stream_name] = queue
        queue.add(MessageStreamMessage(stream_name, message_id, position, list(values)))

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
        """The exception that the runtime raises for a delivered request."""
        exception = _cancellation_requested(message, request_id=request_id, context=context)
        self._delivered_cancellations.append(exception)
        return exception

    def _delivered_scope_cancellation(self, context: ScopedCancellationContext) -> CancellationScopeCancelled:
        exception = CancellationScopeCancelled(
            "scope cancellation was requested", request_id=context.request_id, context=context,
        )
        self._delivered_cancellations.append(exception)
        return exception

    def _workflow_failure(self, exception: BaseException, request: CancellationRequest | None) -> FailWorkflow:
        """The ``fail_workflow`` command for an exception that escaped workflow code."""
        command = _fail_workflow_from_exception(exception)
        command.interruption = _timeout_cleanup.failure_interruption(
            exception, delivered=self._delivered_cancellations, request=request,
        )
        return command

    @property
    def cancellation_context(self) -> CancellationContext | ScopedCancellationContext | None:
        """Original metadata, visible only at committed cancellation delivery."""
        return self._cancellation_context

    def _bind_cancellation_context(
        self, context: CancellationContext | ScopedCancellationContext, *, authority_deadline: datetime | None = None,
        cleanup_ends_at: datetime | None = None,
    ) -> CancellationContext | ScopedCancellationContext:
        if self._protected_payloads:
            context = _without_scope_reason(context)
        reference = weakref.ref(self)

        def replay_time() -> datetime:
            active = reference()
            if active is None or _ACTIVE_WORKFLOW_REPLAY.get() is not active:
                raise RuntimeError("cancellation remaining time requires active workflow replay")
            return active.now()

        if isinstance(context, ScopedCancellationContext):
            return context._with_replay_clock(replay_time, authority_deadline, cleanup_ends_at)
        return context._with_replay_clock(replay_time)

    @contextlib.contextmanager
    def cancellation_shield(self) -> Generator[None, None, None]:
        """Hold back a cancellation while its body runs, for cleanup work.

        The cancellation of the run, or of a scope around the shield, arrives
        at the first call after the shield. A scope opened inside the shield
        isn't reached by it either. If the workflow cancels a scope *inside*
        the shield, or one that it has left, that arrives at once. A step that
        starts in a shield after that belongs to the nearest scope that isn't
        cancelled, or to the run. Only timers stay in the cancelled scope, as
        its cleanup.

        If the run itself is cancelled, the Server still enforces the end of
        its cleanup time. A shield doesn't extend that, nor the task's lease.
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
        """Yield an activity that runs in this workflow worker's process.

        With a ``cancellation_policy``, or in a list with other steps, the Server admits it
        before it runs. If the run is then cancelled, a coroutine is cancelled at once, and any
        other function gets ``ActivityCancelled`` at its next heartbeat.
        """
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
        return StartTimer(delay_seconds=whole("seconds", seconds, 0))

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

        A wait whose predicate already holds returns ``True`` at once.

        The predicate is evaluated against the workflow's in-memory state in
        every workflow task — typically mutated by ``@signal`` / ``@update``
        handlers as external events arrive. If ``timeout`` is provided and
        elapses before the predicate becomes true, the yield resolves to
        ``False`` (otherwise ``True``). The fractional ``timeout`` is rounded
        up to the next whole second to match the server's integer-second
        timer resolution.

        The time limit starts when the wait opens. A signal that leaves the
        predicate false changes nothing about it.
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

    @_unyielded.step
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
                try:
                    wire_item["payload"] = serializer.envelope(item.payload)
                except (TypeError, ValueError) as error:
                    raise _unyielded.UnencodableValue(f"item {item_index}: {error}") from error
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

    @_unyielded.step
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

    @_unyielded.step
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
        if not stream_name:
            raise ValueError("stream_name must not be empty")
        retention_seconds = whole("retention_seconds", retention_seconds)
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

        If the run is cancelled while it waits for the child, the child is
        cancelled too. The same happens if the child's scope is cancelled, or
        another member of a group with ``cancel_remaining`` fails.
        ``cancellation_policy="abandon"`` keeps the child running.
        ``"wait_cancellation_completed"`` cancels it and waits until it ends.

        ``workflow_id`` gives the child that workflow ID instead of one the
        Server assigns, so other code can address it by a business-derived ID
        such as ``"order-42-shipment"``. It is 1 to 128 ASCII letters, digits
        or ``._:-``, and not ``.`` or ``..``, as for a client start; any other
        value raises :class:`ValueError` before anything is sent. The child
        runs in the parent's namespace and keeps the ID across retries and
        continue-as-new.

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
            wait_timeout_seconds=whole("wait_timeout_seconds", wait_timeout_seconds, 0),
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

        The command must be yielded on its own, not in a parallel group or
        selection.
        """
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
        """Set search attributes of this run. ``None`` removes one, and an empty text is a value.

        The Server records a text as written. Only a date, and a text that is
        too long with the space around it, is sent without that space.
        """
        return UpsertSearchAttributes(attributes=_as_it_is_now(_search_attributes.as_sent(attributes)))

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
        return ContinueAsNew(
            workflow_type=workflow_type, arguments=list(args), task_queue=task_queue, target_build=target_build,
        )

    @property
    def start_time(self) -> datetime:
        """The time this run started, in UTC. It never changes.

        For the workflow's current time, use :meth:`now`.
        """
        if self._current_time is None:
            raise NonDeterministicReplayError(
                0, "persisted workflow-start clock", [],
                detail=self._replay_clock_error or "Workflow replay clock unavailable: missing persisted start time",
            )
        return self._current_time

    def now(self) -> datetime:
        """The workflow's current time, in UTC: when its last step ended.

        Before the first step it is the time the run started. After a condition it
        is when the wait ended. A replay gives the same times. Between two steps the
        time stands still, however long the code runs.
        """
        return self.start_time if self._clock.time is None else self._clock.time

    def replay_now(self) -> datetime:
        """The same as :meth:`now`."""
        return self.now()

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
            object.__setattr__(snapshot, name, detached(value))
    return snapshot


def _snapshot_local_call(call: PreparedLocalActivityCall) -> PreparedLocalActivityCall:
    return replace(call, command=_snapshot_command(call.command), cleanup=detached(call.cleanup))


class _ReplayLifetime:
    """Own one suspended replay until its result or handler is consumed."""

    def __init__(self, logger: _ReplayLogger) -> None:
        self.logger = logger
        self.generator: Any = None
        self.awaitable: Any = None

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
    #: The next steps of the workflow.
    commands: list[Command]
    #: The answers to the applied updates that have none, in order. They go before ``commands``.
    update_answers: list[Command] = field(default_factory=list)
    message_stream_cursors: list[dict[str, Any]] = field(default_factory=list)
    message_stream_waits: list[dict[str, Any]] = field(default_factory=list)
    recorded_message_streams: frozenset[str] = frozenset()
    cancellation_delivery: CancellationDelivery | None = None
    prepared_local_activity: PreparedLocalActivityCall | None = None
    prepared_local_activity_group: PreparedLocalActivityGroup | None = None
    cancellation_scope_opening: CancellationScopeOpening | None = None
    cancellation_scope_delivery: CancellationScopeDeliveryIntent | None = None
    #: The worker records ``commands``, which end before this step, and replays again.
    record_before: int | None = None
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
class _RecordedResult:
    """A recorded result, which stays encoded until the workflow gets it. A run can have many large ones."""

    event: Mapping[str, Any]
    boundary: BoundaryKind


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
        signing_key: str | None = None,
        staged_patch_ids: Iterable[str] = (),
    ) -> ReplayOutcome:
        """Replay ``history``."""
        tracked_turns: WorkflowTurnReplay | None = None
        patch_ids: tuple[str, ...] = ()
        portable_arguments = None
        exported_metadata: Any = None
        if isinstance(history, Mapping) and (
            history.get("schema") == PORTABLE_BUNDLE_SCHEMA or "replay_body" in history
        ):
            body = _verified_portable_replay_body(history, signing_key)
            metadata, payloads = body["workflow"], body["payloads"]
            exported_metadata = metadata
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
            exported_run = history.get("workflow") if isinstance(history, Mapping) else None
            if isinstance(exported_run, Mapping):
                exported_metadata = exported_run
                workflow_id = workflow_id or exported_run.get("instance_id")
                run_id = run_id or exported_run.get("run_id") or ""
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
            tracked_turns=tracked_turns,
            staged_patch_ids=frozenset(patch_ids),
            run_started_at=replay_clock.exported_entry(exported_metadata, events),
        )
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


def _consume_replay_result(state: _ReplayState, result: Any) -> Any:
    """Detach a handler value before discarded replay cleanup can mutate it."""
    if inspect.isawaitable(result):
        if state.outcome._lifetime is not None:
            state.outcome._lifetime.awaitable = result

        async def consume() -> Any:
            try:
                return detached(await result)
            finally:
                state.outcome.close()

        return consume()
    try:
        return detached(result)
    finally:
        state.outcome.close()


#: Replay faults that are never workflow failures: the workflow task faults and
#: the run stays open for a compatible worker.
_WORKFLOW_TASK_FAULTS = (PayloadTypeMismatch, UpdateHandlerUnavailable, SignalHandlerUnavailable, SignalHandlerFailed)


def _history_row_sequence(event: Mapping[str, Any]) -> int | None:
    """A history row's valid signed 64-bit sequence, or ``None``."""
    candidate = event.get("sequence")
    return candidate if type(candidate) is int and 0 < candidate <= 2**63 - 1 else None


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
    value = event.get("timestamp")
    return _recorded_time(event.get("recorded_at") if value is None else value)


def _recorded_time(value: Any) -> datetime | None:
    """A recorded time with its zone, or None."""
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.utcoffset() is not None else None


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


def _waits_for_the_worker(error: BaseException | None, has_keys: bool) -> bool:
    """Whether a signal can't be read because this worker lacks its key, or a stored object is missing or damaged."""
    if payload_codec_error(error) == "payload_key_unavailable":
        return True
    # Without any keys, only an encrypted value raises a PayloadProtectionError.
    waits = ExternalPayloadError if has_keys else (ExternalPayloadError, PayloadProtectionError)
    while error is not None and not isinstance(error, waits):
        error = error.__cause__ or error.__context__
    return error is not None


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
    log: bool = True,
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
        if log:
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
    local_activity_executor: Callable[[Any], Any] | None = None,
    ran_locally: RanLocally | None = None,
    is_large: Callable[[list[Command]], bool] | None = None,
    record_parallel_failure_order: bool = False,
    task_started_at: str | None = None,
    run_started_at: datetime | None = None,
    tracked_turns: WorkflowTurnReplay | None = None,
    staged_patch_ids: frozenset[str] = frozenset(),
    history_budget_task: Mapping[str, Any] | None = None,
    argument_check: _argument_comparison.ArgumentCheck | None = None,
) -> ReplayOutcome:
    """Replay ``history_events`` and return the next commands.

    ``record_parallel_failure_order`` lets a run that reaches its first
    all-group now record ``PARALLEL_FAILURE_ORDER_MARKER`` and raise its first
    recorded member failure (sdk-python#307). Direct calls to this helper
    default to recording off. Workers pass their configured setting. Replay
    always follows a marker already present in history.

    ``ran_locally`` receives the commands up to the last local activity that ran, also if the replay then fails.
    ``is_large`` receives the commands that it hasn't seen yet, before a local activity runs, and says whether all
    of them have to be recorded first.

    ``task_started_at`` is the workflow task's ``started_at``: the workflow's
    time after a condition that became true in this task. Without it, that is
    the time of the last recorded event.

    ``tracked_turns`` binds the replay to the validated claim that supplied the
    history, and to its frozen patch decisions.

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
        ran_locally=ran_locally,
        is_large=is_large,
        record_parallel_failure_order=record_parallel_failure_order,
        task_started_at=task_started_at,
        run_started_at=run_started_at,
        tracked_turns=tracked_turns,
        staged_patch_ids=staged_patch_ids,
        history_budget_task=history_budget_task,
        argument_check=argument_check,
    ).outcome


def _ended_by_workflow_code(event: Mapping[str, Any]) -> bool:
    """Whether a history event shows the workflow's own code closed the run."""
    kind = _history_event_type(event)
    if kind in {"WorkflowCompleted", "WorkflowFailed", "WorkflowContinuedAsNew"}:
        return True
    payload = event.get("payload")
    if kind == "WorkflowCancelled" and isinstance(payload, Mapping):
        cleanup = payload.get("cancellation_cleanup")
        return isinstance(cleanup, Mapping) and cleanup.get("outcome") in ("completed", "failed")
    if kind == "WorkflowTimedOut" and isinstance(payload, Mapping):
        cleanup = payload.get("timeout_cleanup")
        return isinstance(cleanup, Mapping) and cleanup.get("outcome") in ("completed", "failed")
    return False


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
            # A cancelled run closes as cancelled whatever its workflow raises. If the
            # cancellation didn't reach the workflow itself, a scope got it, or the
            # Server closed the run.
            cleanup = payload.get("cancellation_cleanup")
            ended = isinstance(cleanup, Mapping) and cleanup.get("outcome") in ("completed", "failed")
            return ended and cancelled or not steps_left
        if event_type == "WorkflowTimedOut":
            cleanup = payload.get("timeout_cleanup")
            failed = isinstance(cleanup, Mapping) and cleanup.get("outcome") == "failed"
            return failed or failure.interruption == _timeout_cleanup.INTERRUPTION
        if event_type == "WorkflowFailed":
            return matches_recorded_failure_message(payload.get("message"), failure.message)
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
    tracked_turns: WorkflowTurnReplay | None = None,
    staged_patch_ids: frozenset[str] = frozenset(),
    run_started_at: datetime | None = None,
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
            tracked_turns=tracked_turns,
            staged_patch_ids=staged_patch_ids,
            run_started_at=run_started_at,
        )
    except Exception as exc:
        raise QueryFailed(f"workflow replay failed before query: {exc}") from exc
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
            result = _invoke_workflow_handler(
                handler, list(args) if args is not None else [], workflow_cls, method_name, allow_async=True,
            )
            return _consume_replay_result(state, result)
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
    run_started_at: datetime | None = None,
) -> Any:
    """Replay workflow state and invoke a query, normalizing handler failures.

    Server-routed Worker execution separately checks its original query claim
    between replay and handler invocation. Direct local use has no Server lease.
    """
    result = _prepare_query_state(
        workflow_cls, history_events, start_input, query_name, args,
        workflow_id=workflow_id, run_id=run_id, payload_codec=payload_codec,
        external_storage=external_storage, external_storage_cache=external_storage_cache,
        run_started_at=run_started_at,
    )()
    try:
        registry: dict[str, str] = getattr(workflow_cls, "__workflow_queries__", {}) or {}
        return _validate_workflow_handler_result(result, workflow_cls, registry.get(query_name, query_name))
    except InvalidWorkflowDefinition as exc:
        raise QueryFailed(str(exc)) from exc


@dataclass(frozen=True)
class _UpdateValidationReplayOptions:
    workflow_id: str | None = None
    run_id: str = ""
    payload_codec: str | None = None
    external_storage: ExternalStorageDriver | None = None
    external_storage_cache: ExternalPayloadCache | None = None
    payload_protection: NamespacePayloadProtection | None = None
    tracked_turns: WorkflowTurnReplay | None = None
    staged_patch_ids: frozenset[str] = frozenset()
    run_started_at: datetime | None = None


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
) -> Any:
    """Replay and invoke a validator synchronously, refusing asynchronous results."""
    from .errors import UpdateRejected

    result = _prepare_update_validation(
        workflow_cls, history_events, start_input, update_name, args,
        replay_options=_UpdateValidationReplayOptions(
            workflow_id=workflow_id, run_id=run_id, payload_codec=payload_codec,
            external_storage=external_storage, external_storage_cache=external_storage_cache,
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
            tracked_turns=replay_options.tracked_turns,
            staged_patch_ids=replay_options.staged_patch_ids,
            run_started_at=replay_options.run_started_at,
        )
    except Exception as exc:
        raise UpdateValidationFailed(
            f"workflow replay failed before update validation: {str(exc) or type(exc).__name__}"
        ) from exc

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


#: ``exception_type`` of an update whose arguments do not decode or bind.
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
        failed_step_sequence=failed_step_sequence,
        failed_activity_execution_id=failed_activity_execution_id,
        # Another run with the same worker would end at the same step.
        non_retryable=isinstance(exc, PayloadProtectionError) and exc.reason == "payload_envelope_unsupported",
    )


def _refuse_unprotected_steps(operation: Any) -> None:
    """End the run at a step whose values would leave the worker as plain text."""
    if isinstance(operation, RecordLocalActivity):
        raise _unprotected_step("local activities", "run")
    if isinstance(operation, SignalExternalWorkflow):
        raise _unprotected_step("signals to other workflows", "send")
    if isinstance(operation, NexusServiceCall):
        raise _unprotected_step("Nexus operations", "start")
    if isinstance(operation, _ReadProtectedMessageStream):
        raise _unprotected_step("message streams", "read from")
    if isinstance(operation, RecordSideEffect) and operation.workflow_stream is not None:
        raise _unprotected_step("workflow streams", "write to")
    members: Iterable[Any] = ()
    if isinstance(operation, SelectGroup):
        members = (member for _, member in operation.operations)
    elif isinstance(operation, _ParallelGroup):
        members = operation.operations
    elif isinstance(operation, list):
        members = operation
    for member in members:
        _refuse_unprotected_steps(member)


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


#: Fields that Server 3.76 wrote into these events, and that later ones don't have.
_ONLY_BEFORE_3_77 = {
    "ConditionWaitOpened": "condition_wait_occurrence_id", "SignalApplied": "value", "UpdateAccepted": "ordering_state",
}


def _began_before_3_77(events: Sequence[Mapping[str, Any]]) -> bool:
    """Whether an earlier Server recorded a wait or a message of this run. Other steps look the same."""
    applied = False
    for event in events:
        kind, payload = _history_event_type(event), event.get("payload") or {}
        applied = applied or kind == "SignalApplied"
        if payload.get(_ONLY_BEFORE_3_77.get(kind or "")) is not None or (
            # A stream's message was read before the Server recorded it as applied.
            kind == "MessageCursorAdvanced" and not applied
            and isinstance(stream := payload.get("stream_key"), str) and not stream.startswith("instance:")
        ):
            return True
    return False


def _settled_at_close(event: Any, closed_at: datetime | None) -> bool:
    """Whether this is an activity cancellation recorded by its run's close."""
    if not isinstance(event, Mapping) or _history_event_type(event) != "ActivityCancelled":
        return False
    payload = event.get("payload")
    if isinstance(payload, Mapping) and payload.get("cancellation_reason") == RUN_CLOSED_CANCELLATION_REASON:
        return True
    recorded_at = _history_event_time(event)
    return closed_at is not None and recorded_at is not None and recorded_at >= closed_at


def _closed_by_the_server_at(events: Sequence[Any]) -> datetime | None:
    """When the Server closed a cancelled run whose workflow hadn't ended, for example after its cleanup time."""
    for event in reversed(events):
        if isinstance(event, Mapping) and _history_event_type(event) == "WorkflowCancelled":
            payload = event.get("payload")
            cleanup = payload.get("cancellation_cleanup") if isinstance(payload, Mapping) else None
            if isinstance(cleanup, Mapping) and cleanup.get("outcome") not in ("completed", "failed"):
                return _recorded_time(cleanup.get("finished_at"))
    return None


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
        raise LocalActivityExecutionAborted(
            "the groups in a ctx.parallel() group must all have the same on_failure as the outer one: "
            "mixed nested composition is not supported",
        )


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
    events: list[dict[str, Any]],
) -> dict[tuple[str, str, int, int], str | None]:
    """Validate recorded policy before application code can observe the history."""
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


def _internal_timeout_timer_kind(payload: Mapping[str, Any]) -> str | None:
    """The kind of a timer that ends a wait, or None for one that the workflow started."""
    kind = payload.get("timer_kind")
    return str(kind) if kind in ("condition_timeout", "signal_timeout") else None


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
        return _internal_timeout_timer_kind(payload) is None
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


def _recorded_detail_mismatch(
    command: Any, step: _RecordedStep, argument_check: _argument_comparison.ArgumentCheck | None = None,
) -> str | None:
    """How the workflow's step differs from the recorded one, or None.

    Its type, name, place and scope have to match. Its options don't: for
    timeouts, retry and cancellation policies, the task queue, a timer's
    duration, a condition's limit and a scope's shielding, the recorded value
    applies.
    """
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
    if isinstance(command, StartTimer):
        snapshot = step.details.get("cancellation_cleanup")
        proof = ({field: snapshot[field] for field in ("scope_id", "request_id", "delivery_history_event_id")}
                 if isinstance(snapshot, dict) else None)
        if proof != command._cancellation_cleanup:
            return "cancellation_scope_cleanup_changed: operation changed its original delivery or shielding"
    if isinstance(command, RequestScopeCancellation) and step.details.get("scope_id") != command.scope_id:
        return "cancellation_scope_request_changed: workflow requested a different scope's cancellation"
    if isinstance(command, _OpenCancellationScope) and step.details.get("parent_scope_id") != command.parent_scope_id:
        return "cancellation_scope_opening_changed: the scope has another parent"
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
    elif isinstance(command, RecordLocalActivity):
        if step.details.get("execution_mode") != "local":
            return "Recorded remote activity cannot replay as a local activity."
        recorded = step.details.get("activity_type")
        if isinstance(recorded, str) and recorded != command.activity_type:
            return (
                f"Recorded local activity_type {recorded!r}, but current workflow "
                f"requested {command.activity_type!r}."
            )
    elif isinstance(command, StartChildWorkflow):
        recorded = step.details.get("workflow_type") or step.details.get("child_workflow_type")
        if isinstance(recorded, str) and recorded != command.workflow_type:
            return (
                f"Recorded child workflow_type {recorded!r}, but current workflow "
                f"started {command.workflow_type!r}."
            )
        if _REQUESTED_CHILD_ID in step.details and step.details[_REQUESTED_CHILD_ID] != command.workflow_id:
            return (
                f"child_workflow_id_changed: recorded {_shown_child_id(step.details[_REQUESTED_CHILD_ID])}, "
                f"but current workflow requested {_shown_child_id(command.workflow_id)}."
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
            authored_attributes = _tagged_search_attributes(command.attributes, authored=True)
        except ValueError as exc:
            return f"search_attribute_value_mismatch: the current search attribute update is invalid: {exc}"
        try:
            recorded_attributes = _tagged_search_attributes(step.details["search_attributes"])
        except ValueError as exc:
            return f"search_attribute_value_mismatch: SearchAttributesUpserted history has invalid attributes: {exc}"
        if recorded_attributes != authored_attributes:
            return (
                "search_attribute_value_mismatch: Recorded search attributes differ from the current "
                "workflow search attribute update."
            )
        problem = _search_attribute_types_mismatch(step.details.get("search_attribute_types"), command.attributes)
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


def _left_open_steps(
    events: Sequence[dict[str, Any]], scopes: CancellationScopeHistory,
) -> dict[int, tuple[str, str]]:
    """The scope and kind of the activities and child workflows that a scope's cancellation can stop, by sequence.

    Only a member of a race or a list can still be open when the workflow goes on, so they are the members.
    """
    kinds = {"ActivityScheduled": "activity", "ChildWorkflowScheduled": "child"}
    found: dict[int, tuple[str, str]] = {}
    for event in events:
        kind, payload = kinds.get(_history_event_type(event) or ""), event.get("payload") or {}
        sequence = _workflow_sequence(payload) if kind is not None else None
        if kind is None or sequence is None or not payload.get("parallel_group_path"):
            continue
        activity = payload.get("activity") or {}
        policy = payload.get("cancellation_policy") or activity.get("cancellation_policy")
        membership = scopes.memberships.get(sequence, "root")
        if membership != "root" and policy != CancellationPolicy.ABANDON and payload.get("local_activity") is not True:
            found[sequence] = (membership, kind)
    return found


def _step_ends(events: Sequence[dict[str, Any]]) -> dict[int, int]:
    """Where history has the end of each step, by sequence."""
    found: dict[int, int] = {}
    for place, event in enumerate(events):
        payload, kind = event.get("payload") or {}, _history_event_type(event)
        if kind == "SelectionOperationCancelled":
            first, size = payload.get("member_base_sequence"), payload.get("member_size")
        elif kind in {
            "ActivityCompleted", "ActivityFailed", "ActivityCancelled", "ActivityTimedOut", "TimerFired",
            "TimerCancelled", "ConditionWaitSatisfied", "ConditionWaitTimedOut",
            "ChildRunCompleted", "ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated",
        }:
            first, size = _workflow_sequence(payload), 1
        else:
            continue
        if type(first) is int and type(size) is int:
            for sequence in range(first, first + size):
                found.setdefault(sequence, place)
    return found


def _selection_operation_cancelled(event: Mapping[str, Any], sequence: int) -> bool:
    """A ``SelectionOperationCancelled`` whose member range covers ``sequence``."""
    if _history_event_type(event) != "SelectionOperationCancelled":
        return False
    payload = event.get("payload")
    if not isinstance(payload, Mapping):
        return False
    base, size = payload.get("member_base_sequence"), payload.get("member_size")
    return type(base) is int and type(size) is int and base >= 1 and base <= sequence < base + size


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
    local_activity_executor: Callable[[Any], Any] | None = None,
    ran_locally: RanLocally | None = None,
    is_large: Callable[[list[Command]], bool] | None = None,
    stop_at_uncommitted_cancellation: bool = False,
    reconstruction_only: bool = False,
    record_parallel_failure_order: bool = False,
    task_started_at: str | None = None,
    run_started_at: datetime | None = None,
    tracked_turns: WorkflowTurnReplay | None = None,
    staged_patch_ids: frozenset[str] = frozenset(),
    history_budget_task: Mapping[str, Any] | None = None,
    argument_check: _argument_comparison.ArgumentCheck | None = None,
) -> _ReplayState:
    if argument_check is not None:
        argument_check.start()
    _validate_workflow_entrypoint(workflow_cls)
    _workflow_handler_registries(workflow_cls)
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
    retained_events = _applied_messages.without_withdrawn(list(history_events))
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
    recorded_group_policies = _read_parallel_group_policies(retained_events)
    # A run-close cancellation never resolves a select() member, never fails
    # an all() group and never supplies replay time: the workflow had closed
    # past it. Every history reader below sees the activity as still open.
    closed_at = _closed_by_the_server_at(retained_events)
    events = [event for event in retained_events if not _settled_at_close(event, closed_at)]
    if _began_before_3_77(events):
        raise RunOfAnEarlierRelease
    # Scope requests an update handler made are not workflow code's steps,
    # and its authored sequence skips them (sdk-python#548).
    update_requests = update_scope_requests(events)
    if len(events) != len(retained_events):
        recorded_group_policies = _read_parallel_group_policies(events)
    # A malformed delivery span refuses replay before any history parser can
    # read it more permissively.
    _assert_delivery_spans(events)
    try:
        scope_history = CancellationScopeHistory.read(events, run_id)
    except ValueError as error:
        raise LocalActivityExecutionAborted(str(error)) from error
    cancellation = read_cancellation_history(
        events, run_id=run_id, observation=cancellation_request
    )
    cancellation_consumed = False
    cancellation_intent: CancellationDelivery | None = None
    scope_intent: CancellationScopeDeliveryIntent | None = None
    left_open = _left_open_steps(events, scope_history)
    ended_steps = _step_ends(events)
    # The members of races and lists that the workflow started in a shield.
    shielded_members: set[int] = set()
    # Where the workflow cancelled a scope itself, by scope.
    asked_scopes: dict[str, int] = {}
    for place, event in enumerate(events):
        if _history_event_type(event) == "ScopeCancellationRequested":
            asked_scopes.setdefault(event["payload"].get("scope_id"), place)
    # Each scope a consumed delivery reached, with that delivery's history index.
    scope_delivery_indexes: dict[str, int] = {}
    workflow_id = workflow_id or _workflow_id_from_history(events)
    try:
        committed_scopes = CommittedCancellationScopeHistory.read(
            events, run_id, workflow_id or "", scope_history,
        )
    except (ValueError, TypeError, KeyError) as error:
        raise LocalActivityExecutionAborted(str(error)) from error
    # A cancellation that began at a step that the workflow had left open replaces no call of the workflow.
    began_left_open = {
        prepared.boundary.sequence: prepared for prepared in committed_scopes.preparations.values()
        if prepared.boundary.call_kind in {"activity", "child"} and prepared.boundary.sequence in left_open
    }
    consumed_scope_deliveries = set(began_left_open).intersection(committed_scopes.deliveries)
    scope_states: dict[str, dict[str, tuple[ScopedCancellationContext, datetime]]] = {}
    for prepared in committed_scopes.preparations.values():
        try:
            scope_states[prepared.context.scope_id] = committed_scopes.scope_states_for_boundary(prepared)
        except (ValueError, TypeError, KeyError) as error:
            raise LocalActivityExecutionAborted(str(error)) from error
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
        if sequence is not None and event_type in _DURABLE_COMMAND_KINDS and event_type != "SignalApplied":
            first_command_index_by_sequence.setdefault(sequence, event_index)
        if authored_close_index is None and event_type in (
            "WorkflowCompleted", "WorkflowFailed", "WorkflowContinuedAsNew",
        ):
            authored_close_index = event_index

    for event in events:
        if tracked_turns is not None and tracked_turns.defers_observation(event):
            continue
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
                # The parent close policy concerns only the Server.
                incoming_policies = _canonical_child_policies({
                    "cancellation_policy": payload.get("cancellation_policy"),
                })
            except ValueError as error:
                raise NonDeterministicReplayError(
                    sequence, "child workflow", [event_type],
                    detail=f"invalid_child_workflow_policy_history: {error}",
                ) from error
            previous_policies = child_policies_by_sequence.get(sequence)
            for policy_name, value in incoming_policies.items():
                if previous_policies is not None and previous_policies[policy_name] != value:
                    raise NonDeterministicReplayError(
                        sequence, "child workflow", [event_type],
                        detail=f"child_workflow_policy_history_conflict: {policy_name} changed between history events.",
                    )
            child_policies_by_sequence[sequence] = {
                "cancellation_policy": "abandon",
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

    for event in events:
        if tracked_turns is not None and tracked_turns.defers_observation(event):
            continue
        event_type = _history_event_type(event)
        payload = event.get("payload") or {}
        if not isinstance(payload, Mapping):
            payload = {}
        sequence = _workflow_sequence(payload)
        if sequence is not None and _is_resolved_step_event(
            event_type,
            payload,
        ):
            resolved_sequences.add(sequence)

    # The latest recorded time in this history.
    history_time = max(
        (time for time in (_history_event_time(ev) for ev in events) if time is not None), default=None,
    )
    workflow_start_time: datetime | None = run_started_at
    replay_clock_error = "Workflow replay clock unavailable: missing WorkflowStarted persisted start time"
    if workflow_start_time is None:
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
                replay_clock_error = (
                    f"Workflow replay clock unavailable: invalid or missing WorkflowStarted.{clock_source}"
                )
                if isinstance(ts, str):
                    with contextlib.suppress(ValueError):
                        parsed_time = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                        if parsed_time.tzinfo is not None and parsed_time.utcoffset() is not None:
                            workflow_start_time = parsed_time
                break

    # When a condition becomes true that this replay finds true.
    task_time = _recorded_time(task_started_at) or history_time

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
        _allow_wall_clock=not events,
        _protected_payloads=payload_protection is not None,
    )
    ctx._replay_clock_error = replay_clock_error if workflow_start_time is None else None
    ctx._schedule_origin = _schedule_origin(events)
    ctx._task_history_budget = HistoryBudget._from_task(history_budget_task or {}, events)
    if tracked_turns is not None:
        ctx._behavior_flag = tracked_turns.behavior_flag
    ctx._clock = replay_clock.Clock(workflow_start_time)
    lifetime = _ReplayLifetime(ctx.logger)

    def _set_replaying(replaying: bool) -> None:
        ctx.logger._set_replaying(replaying or reconstruction_only)

    def _decode_received_signal_args(event: Mapping[str, Any], signal_name: str, log: bool = True) -> list[Any]:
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
                log=log,
            )
        except WorkflowPayloadDecodeError as error:
            raise PayloadTypeMismatch(0, _history_row_sequence(event), error, recorded="signal_arguments") from error

    # Continue-as-new cursor checkpoints describe instance state that predates
    # this run. Seed them before the workflow opens its first stream wait so
    # both the durable wait key and worker acknowledgement use the global
    # position rather than restarting at zero.
    ctx._recorded_message_streams = _recorded_message_streams(events)
    for event in events:
        if _history_event_type(event) != "SignalReceived":
            continue
        payload = event.get("payload") or {}
        if not isinstance(payload, Mapping) or payload.get("signal_name") != MESSAGE_STREAM_SIGNAL:
            continue
        arguments = _decode_received_signal_args(event, MESSAGE_STREAM_SIGNAL)
        if (
            len(arguments) == 1
            and isinstance(arguments[0], Mapping)
            and arguments[0].get("schema") == MESSAGE_STREAM_CURSOR_SCHEMA
        ):
            ctx._accept_message_stream(arguments)

    def _reach_steps_left_open(
        commands: list[Command], next_step: Any, record_before: int | None,
    ) -> tuple[list[Command], int | None]:
        """Let a scope's cancellation reach the steps in it that the workflow left open.

        The workflow has left the scope, and waits elsewhere or ends. The Server cancels the scope's steps with
        the delivery, so that goes to one of them, and before the end of the run (sdk-python#785).
        """
        nonlocal scope_intent
        if (reconstruction_only or has_terminal_history or next_step is not None or record_before is not None
                or scope_intent is not None or cancellation_intent is not None):
            return commands, record_before
        going_on: list[Command] = [
            command for command in commands if not isinstance(command, CompleteWorkflow | FailWorkflow | ContinueAsNew)
        ]
        scope_intent = _delivery_at_a_step_left_open()
        if scope_intent is None:
            requested = {command.scope_id for command in commands if isinstance(command, RequestScopeCancellation)}
            if len(going_on) == len(commands) or not requested:
                return commands, None
            # The workflow ends in the task in which it cancels the scope.
            started = {command._cancellation_scope_id for command in commands
                       if isinstance(command, ScheduleActivity | StartChildWorkflow)
                       and command.cancellation_policy != CancellationPolicy.ABANDON}
            opened = started.union(scope for scope, _ in left_open.values())
            if not any(requested.intersection(_cancelled_with(scope)) for scope in opened):
                return commands, None
        return going_on, authored_sequence

    def _cancelled_with(scope_id: str) -> set[str]:
        """The scopes whose cancellation reaches this one, if none has reached it yet."""
        openings = {opening["scope_id"]: opening for opening in scope_history.openings.values()}
        found: set[str] = set()
        while scope_id in openings and scope_id not in ctx._scope_cancellation_states:
            found.add(scope_id)
            if openings[scope_id]["shield_parent"]:
                break
            scope_id = openings[scope_id]["parent_scope_id"]
        return found

    def _delivery_at_a_step_left_open() -> CancellationScopeDeliveryIntent | None:
        for prepared in began_left_open.values():
            if prepared.context.scope_id in committed_scopes.pending_requests:
                return CancellationScopeDeliveryIntent(prepared.context, prepared.boundary, prepared)
        around = ctx._cancellation_scope_id
        parents = {opening["scope_id"]: opening["parent_scope_id"] for opening in scope_history.openings.values()}
        inside = {around}
        while around in parents:
            around = parents[around]
            inside.add(around)
        for sequence, (membership, kind) in left_open.items():
            request = committed_scopes.pending_request_for_scope(membership, scope_history)
            if request is None or sequence in ended_steps:
                continue
            scope_id = request.context.scope_id
            if scope_id in inside or scope_id in ctx._scope_cancellation_states or (
                    scope_id in committed_scopes.preparations):
                continue
            origin = request.context
            if (ctx._cancellation_shield_depth > 0 or ctx._in_shielded_scope) and not (
                    origin.source == "workflow" and origin.root_workflow_run_id == run_id):
                # The scope is cancelled because the run is, and a shield holds that back.
                continue
            if scope_id not in asked_scopes and any(
                member in shielded_members and member not in ended_steps and scope_id in _cancelled_with(other)
                for member, (other, _) in left_open.items()
            ):
                # A cancellation from elsewhere doesn't reach a step in a shield before the workflow awaits it.
                continue
            return CancellationScopeDeliveryIntent(
                request.context, CancellationDelivery(request.context.request_id, sequence, kind))
        return None

    def _cancelled_while_left_open(handle: DurableOperationHandle) -> ScopeBoundary | None:
        """The cancellation of the member's scope, if it began at a step that the workflow had left open.

        A member that ended before that still has its own result.
        """
        membership = _scope_call_membership(handle)
        prepared = next((
            prepared for prepared in began_left_open.values()
            if membership in scope_states[prepared.context.scope_id]
        ), None)
        if prepared is None:
            return None
        began = next(index for index, event in enumerate(events) if event.get("id") == prepared.event.get("id"))
        members = range(handle.base_sequence, handle.base_sequence + handle.size)
        return None if all(ended_steps.get(sequence, began) < began for sequence in members) else prepared

    def _state(
        commands: list[Command], prepared_local_activity: PreparedLocalActivityCall | None = None,
        prepared_local_activity_group: PreparedLocalActivityGroup | None = None,
        cancellation_scope_opening: CancellationScopeOpening | None = None, record_before: int | None = None,
    ) -> _ReplayState:
        nonlocal cancellation_intent, scope_intent
        try:
            _apply_messages(everything=True)
        except _GoOnInTheNextTask:
            commands, prepared_local_activity, prepared_local_activity_group = [], None, None
            cancellation_scope_opening, cancellation_intent, scope_intent, record_before = None, None, None, None
        else:
            commands, record_before = _reach_steps_left_open(
                commands, prepared_local_activity or prepared_local_activity_group or cancellation_scope_opening,
                record_before,
            )
        if reconstruction_only and commands and isinstance(commands[0], FailWorkflow):
            ctx._recorded_steps_left = _next_unconsumed_recorded_step() is not None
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
            update_answers=update_answers,
            cancellation_delivery=cancellation_intent,
            prepared_local_activity=prepared_local_activity,
            prepared_local_activity_group=prepared_local_activity_group,
            cancellation_scope_opening=cancellation_scope_opening,
            cancellation_scope_delivery=scope_intent,
            record_before=record_before,
            message_stream_cursors=[
                {"stream_name": name, "through_position": position}
                for name, position in sorted(ctx._message_stream_cursors.items())
            ],
            message_stream_waits=[
                {"stream_name": name, "after_position": position}
                for name, position in sorted(ctx._message_stream_waits.items())
            ],
            recorded_message_streams=frozenset(ctx._recorded_message_streams),
        )
        outcome._lifetime = lifetime
        return _ReplayState(outcome=outcome, instance=instance, context=ctx)

    resolved_results: list[Any] = []
    recorded_steps: list[_RecordedStep] = []

    def _read(value: Any) -> Any:
        """The value for the workflow. Decode a recorded activity, child or side-effect result, or fault the task.

        A recorded result this worker cannot decode, including an external
        object whose bytes no longer match the recorded reference, is a
        worker or storage incompatibility: the workflow task faults with
        ``payload_type_mismatch`` at the row's history sequence, and the run
        waits for a compatible worker or the restored object
        (durable-workflow/.github#534).
        """
        if not isinstance(value, _RecordedResult):
            return value
        event = value.event
        payload = event.get("payload") or {}
        try:
            return _decode_history_result(
                payload,
                payload_codec,
                external_storage=external_storage,
                external_storage_cache=external_storage_cache,
                protection=payload_protection.bind(value.boundary) if payload_protection else None,
            )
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
            return _typed_activity_result(command, _read(value))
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
    # Ordered ``ConditionWaitOpened`` payloads, used by ``WaitCondition`` yields
    # to match against their corresponding opened wait in history
    # (Nth yield ↔ Nth opened).
    wait_opened: list[dict[str, Any]] = []
    # Map condition_wait_id → resolution: 'satisfied' (from ConditionWaitSatisfied
    # in history, future server-recorded) or 'timed_out' (from a matching
    # condition_timeout TimerFired event).
    wait_resolutions: dict[str, str] = {}
    # Event index of the terminal history row for each condition wait.
    condition_wait_terminal_indexes: dict[str, int] = {}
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
    # The indexes of recorded cancellations of a member that the workflow has not authored yet.
    member_cancellations_left: list[int] = []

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
        if "parallel_group_path" in details and not payload.get("parallel_group_path"):
            # The end of a prepared local activity doesn't name its group. Its opening does.
            payload = {**payload, "parallel_group_path": details["parallel_group_path"]}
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
        selection_resolutions.setdefault(selection_sequence, value)
        selection_resolution_indexes.setdefault(selection_sequence, event_index)
        return True

    def _assert_step_matches(command: Any, step: _RecordedStep) -> None:
        expected_shape = _command_history_shape(command)
        if expected_shape is None:
            return
        if step.shape != expected_shape:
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
        if argument_check is not None and isinstance(command, ScheduleActivity | RecordLocalActivity):
            argument_check.activity(
                "activity" if isinstance(command, ScheduleActivity) else "local activity",
                command.activity_type, step.workflow_sequence, command.arguments, _recorded_activity_arguments,
            )
        elif argument_check is not None and isinstance(command, StartChildWorkflow):
            argument_check.child(
                command.workflow_type, step.workflow_sequence, command.arguments, _recorded_child_arguments,
            )

    def _recorded_activity_arguments() -> Iterator[tuple[int, Any]]:
        for event in events:
            payload = event.get("payload")
            if _history_event_type(event) != "ActivityScheduled" or not isinstance(payload, Mapping):
                continue
            sequence, activity = _workflow_sequence(payload), payload.get("activity")
            if sequence is not None and isinstance(activity, Mapping) and activity.get("arguments") is not None:
                yield sequence, activity["arguments"]

    def _recorded_child_arguments() -> Iterator[tuple[int, Any]]:
        for event in events:
            payload = event.get("payload")
            if _history_event_type(event) != "ChildWorkflowScheduled" or not isinstance(payload, Mapping):
                continue
            sequence = _workflow_sequence(payload)
            if sequence is not None and payload.get("arguments") is not None:
                yield sequence, payload["arguments"]

    def _decided_member(group: SelectGroup) -> int | None:
        """The first member that is decided when this selection begins, or None if its members were or will be opened.

        That is a condition that is true or has no time to wait, or a group of
        them. The workflow awaits it alone, and no other member starts.
        """
        members = [operation for _, operation in group.operations]
        if _next_sequence() in selection_opening_payloads:
            return None

        def decided(condition: Any) -> bool:
            if not isinstance(condition, WaitCondition):
                return False
            try:
                return condition.timeout_seconds == 0 or bool(condition.predicate())
            except Exception:
                # The opened wait reports it.
                return False

        return next((index for index, member in enumerate(members) if all(
            map(decided, _parallel_leaves(member) if isinstance(member, list) else [member]),
        )), None)

    def _left_nothing(command: Any) -> bool:
        """Whether this condition is already true in a scope whose cancellation the workflow received.

        The Server admits no step there, so nothing is recorded, and the workflow goes on.
        """
        if not isinstance(command, WaitCondition) or _cancelled_scope(command) is None:
            return False
        try:
            return bool(command.predicate())
        except Exception:
            return False

    def _start_after_selection(operation: Any) -> Any:
        if not isinstance(operation, WaitCondition):
            return operation
        # The IDs of condition waits grow in the order in which they open.
        started = copy(operation)
        started.condition_wait_occurrence_id = ctx._next_condition_wait_occurrence()
        return started

    def _same_call(delivered: CancellationDelivery, boundary: CancellationDelivery) -> bool:
        return (delivered.sequence, delivered.call_kind, delivered.sequence_span, delivered.operation_sequence) == (
            boundary.sequence, boundary.call_kind, boundary.sequence_span, boundary.operation_sequence)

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
        return (_takes_run_cancellation(cmd)
                and cancellation.eligible(boundary.sequence, boundary.sequence_span)
                # A race that a condition won at once: history holds that condition alone.
                and (boundary.sequence in selection_opening_payloads or boundary.sequence
                     not in cancellation.resolved_before_request | cancellation.passed.sequences))

    awaited_member: _decided_selection.UnstartedMember | None = None

    def _assert_next_step_matches(command: Any, offset: int = 0) -> None:
        step_index = result_cursor + offset
        if step_index >= len(recorded_steps):
            return
        if recorded_steps[step_index].workflow_sequence != current_call_sequence + offset:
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

    def _assert_pending_step_matches(command: Any, offset: int = 0) -> None:
        candidates = _unconsumed_recorded_steps()
        if offset >= len(candidates):
            return
        if candidates[offset].workflow_sequence != current_call_sequence + offset:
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

    delivered_terminals: dict[tuple[str, int], dict[str, Any]] = {}
    for event_index, ev in enumerate(events):
        etype = _history_event_type(ev)
        if tracked_turns is not None and tracked_turns.defers_observation(ev):
            continue
        raw_payload = ev.get("payload") or {}
        payload = dict(raw_payload) if isinstance(raw_payload, Mapping) else {}
        sequence = _workflow_sequence(payload)
        scoped_interruption = next((delivery.boundary for delivery in committed_scopes.deliveries.values()
                                    if sequence is not None and delivery.boundary.sequence not in began_left_open
                                    and delivery.boundary.interrupts(sequence)), None)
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
            _append_resolved_result(_RecordedResult(ev, "activity_result"), "activity", ev)
        elif etype in ("ActivityFailed", "ActivityTimedOut", "ActivityCancelled"):
            _append_resolved_result(_activity_failed_from_payload(payload, event_type=etype), "activity", ev)
        elif etype in ("ActivityScheduled", "ActivityStarted"):
            _append_pending_step(
                "activity",
                ev,
                selection_opening=etype == "ActivityScheduled",
            )
        elif etype == "TimerFired":
            timer_kind = _internal_timeout_timer_kind(payload)
            if timer_kind == "condition_timeout":
                wait_id = _optional_str(payload.get("condition_wait_id"))
                if wait_id is not None:
                    condition_wait_terminal_indexes.setdefault(wait_id, event_index)
                    if not _append_selection_condition_resolution(ev, wait_id, False):
                        wait_resolutions.setdefault(wait_id, "timed_out")
                continue
            if timer_kind == "signal_timeout":
                continue
            _append_resolved_result(None, "timer", ev)
        elif etype == "TimerScheduled":
            timer_kind = _internal_timeout_timer_kind(payload)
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
        elif etype == "ConditionWaitSatisfied":
            wait_id = payload.get("condition_wait_id")
            if isinstance(wait_id, str) and wait_id:
                condition_wait_terminal_indexes.setdefault(wait_id, event_index)
                if not _append_selection_condition_resolution(ev, wait_id, True):
                    wait_resolutions.setdefault(wait_id, "satisfied")
        elif etype == "ConditionWaitTimedOut":
            wait_id = payload.get("condition_wait_id")
            if isinstance(wait_id, str) and wait_id:
                condition_wait_terminal_indexes.setdefault(wait_id, event_index)
                if not _append_selection_condition_resolution(ev, wait_id, False):
                    wait_resolutions.setdefault(wait_id, "timed_out")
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
                if cancellation_key not in cancelled_selection_indexes:
                    cancelled_selection_indexes[cancellation_key] = event_index
                    member_cancellations_left.append(event_index)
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
            _append_resolved_result(_RecordedResult(ev, result_boundary), shape, ev)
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
                _tagged_search_attributes(payload["attributes"])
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
    resolved_results, recorded_steps = _reorder_completed_parallel_groups(
        resolved_results,
        recorded_steps,
        resolved_parallel_members,
    )
    selection_markers.sort(
        key=lambda item: _parallel_group_integer(item[0], "selection_group_base_sequence") or 0,
    )

    signal_registry: dict[str, str] = getattr(workflow_cls, "__workflow_signals__", {}) or {}
    # The signals that the run's first worker had handlers for.
    declared_signals = next((
        names for event in events if _history_event_type(event) == "WorkflowStarted"
        and isinstance(names := (event.get("payload") or {}).get("declared_signals"), list)
    ), [])
    update_registry: dict[str, str] = getattr(workflow_cls, "__workflow_updates__", {}) or {}

    # Where each step of the workflow begins in history, by its sequence. The
    # second list has the first index of all steps from there on.
    steps_begin = {
        sequence: index for sequence, index in first_command_index_by_sequence.items()
        if sequence not in update_requests
    }
    for recorded in [*recorded_steps, *recorded_wait_steps, *recorded_pending_steps]:
        if recorded.history_index is not None:
            steps_begin.setdefault(recorded.workflow_sequence, recorded.history_index)
    step_sequences = sorted(steps_begin)
    steps_from = [steps_begin[sequence] for sequence in step_sequences]
    for position in range(len(steps_from) - 2, -1, -1):
        steps_from[position] = min(steps_from[position], steps_from[position + 1])
    # A step up to here has begun in an earlier task, so payload protection doesn't refuse it.
    last_recorded_sequence = max([
        *step_sequences, *selection_steps, *committed_scopes.deliveries,
        cancellation.delivery.sequence if cancellation.delivery is not None else 0,
    ], default=0)
    # The last sequence that the workflow has passed.
    passed_sequence = 0
    passed_results = passed_waits = 0
    messages = _applied_messages.AppliedMessages(_applied_messages.read(events))
    # The recorded event with which the workflow goes on.
    resumed_by: int | None = None
    update_answers: list[Command] = []
    # An update's handler cancelled a scope. The next task brings the cancellation.
    refused_step: Exception | None = None  # fails the task, unlike an error of the workflow's code
    scope_requested = False

    def _pass(sequence: int) -> None:
        nonlocal passed_sequence
        passed_sequence = max(passed_sequence, sequence)

    def _pass_consumed_steps() -> None:
        nonlocal passed_results, passed_waits, resumed_by
        while passed_results < result_cursor:
            _pass(recorded_steps[passed_results].workflow_sequence)
            if resumed_by is None:
                resumed_by = recorded_steps[passed_results].history_index
            passed_results += 1
        while passed_waits < wait_yield_count:
            _pass(recorded_wait_steps[passed_waits].workflow_sequence)
            passed_waits += 1

    def _next_sequence() -> int | None:
        """The sequence of the workflow's next recorded step."""
        _pass_consumed_steps()
        position = bisect_right(step_sequences, passed_sequence)
        return step_sequences[position] if position < len(step_sequences) else None

    def _next_index() -> int | None:
        """Where the workflow's next recorded step begins in history, or None if none follows."""
        _pass_consumed_steps()
        position = bisect_right(step_sequences, passed_sequence)
        begins = steps_from[position:position + 1] + member_cancellations_left[:1]
        return min(begins) if begins else None

    def _apply_messages(*, everything: bool = False, resumed: bool = False) -> None:
        """Run the handlers of what was applied before the workflow's next recorded step."""
        nonlocal resumed_by
        outcome = None
        end = None if everything else _next_index()
        if resumed:
            outcome, resumed_by = resumed_by, None
            if tracked_turns is not None:
                # Without an outcome, a step ended with nothing recorded, in the turn that recorded the next one.
                enters = end if outcome is None else outcome
                tracked_turns.enter(None if enters is None else events[enters], recorded_by_turn=enters != outcome)
        for message in messages.before(end):
            if message.kind == "update":
                _run_update(message)
            elif message.name == MESSAGE_STREAM_SIGNAL:
                ctx._accept_message_stream(_decode_received_signal_args(message.event, message.name))
            else:
                _run_signal(message, new=end is None and not reconstruction_only)
        if scope_requested:
            raise _GoOnInTheNextTask

    def _run_signal(message: _applied_messages.Message, new: bool) -> None:
        """Run an applied signal's handler, or fault the workflow task.

        If no recorded step follows, the signal is new to the workflow, and one
        that doesn't fit its handler goes back to the Server (:class:`UnfitSignal`).

        Arguments that do not bind to the handler are a payload mismatch. A
        signal that the run declared needs its handler: a missing one is a
        worker incompatibility. A handler that raises faults the task, so a
        fixed worker can resume the run. None of these reaches workflow code
        or fails the run.
        """
        history_sequence = _history_row_sequence(message.event)
        method_name = signal_registry.get(message.name)
        handler = getattr(instance, method_name, None) if method_name is not None else None
        if handler is None or method_name is None:
            if message.name in declared_signals or not message.condition_open:
                raise SignalHandlerUnavailable(message.name, history_sequence)
            # The Server also applies a signal that no handler takes, if a condition is open.
            return
        try:
            # The worker logs a signal that goes back, without anything of its value.
            arguments = _decode_received_signal_args(message.event, message.name, log=not new)
            if new:
                command_arguments(arguments, *[command_handler_contract(workflow_cls, message.name, method_name)] * 2)
            bound, args = _bind_handler_arguments(handler, arguments)
        except (PayloadTypeMismatch, TypedValueError, CommandArgumentsError) as error:
            cause = error.__cause__ if isinstance(error, PayloadTypeMismatch) and error.__cause__ else error
            if new and not _waits_for_the_worker(cause, payload_protection is not None):
                signal_id = str((message.event.get("payload") or {}).get("signal_id") or "")
                raise UnfitSignal(message.name, signal_id, history_sequence, cause) from cause
            if isinstance(error, PayloadTypeMismatch):
                raise
            raise PayloadTypeMismatch(0, history_sequence, error, recorded="signal_arguments") from error
        _set_replaying(True)
        try:
            _invoke_workflow_handler(bound, args, workflow_cls, method_name)
        except (*_WORKFLOW_TASK_FAULTS, NonDeterministicReplayError, InvalidWorkflowDefinition,
                LocalActivityExecutionAborted):
            raise
        except Exception as error:
            raise SignalHandlerFailed(message.name, history_sequence) from error

    def _run_update(message: _applied_messages.Message) -> None:
        """Run an applied update's handler. If the update has no answer yet, this task gives it.

        A missing handler is a worker incompatibility, unless the update
        failed. So are arguments that no longer decode, if it succeeded. Both leave the run open for
        a compatible worker. Any other error is the update's answer, and an
        answer that is already recorded stays.
        """
        nonlocal scope_requested
        sequence = _workflow_sequence(message.event.get("payload") or {}) or 0
        method_name = update_registry.get(message.name)
        handler = getattr(instance, method_name, None) if method_name is not None else None
        answered, failed = message.answer is not None, "failure_id" in (message.answer or {})
        if handler is None or method_name is None:
            if failed:
                return
            raise UpdateHandlerUnavailable(message.name, sequence, message.receipt_sequence)
        # The handler sees the history that it saw when it ran first.
        access = _HandlerScopeAccess("update", events[:message.index], run_id)
        answer: Command
        try:
            try:
                bound, args = _bind_handler_arguments(handler, _decode_receiver_args(
                    message.event,
                    receiver_kind="update",
                    receiver_name=message.name,
                    workflow_id=workflow_id,
                    run_id=run_id,
                    payload_codec=payload_codec,
                    external_storage=external_storage,
                    external_storage_cache=external_storage_cache,
                    payload_protection=payload_protection,
                ))
            except (WorkflowPayloadDecodeError, TypedValueError) as error:
                if answered and not failed:
                    raise PayloadTypeMismatch(
                        sequence, message.receipt_sequence, error, recorded="update_arguments",
                    ) from error
                answer = _update_argument_decode_failed(message.update_id, error)
            else:
                _set_replaying(answered)
                ctx._handler_scope_access = access
                result = _invoke_workflow_handler(bound, args, workflow_cls, method_name)
                answer = CompleteUpdate(message.update_id, detached(result))
        except PayloadTypeMismatch:
            raise
        except Exception as error:
            answer = _fail_update_from_exception(message.update_id, "update handler failed", error)
        finally:
            ctx._handler_scope_access = None
        if answered or reconstruction_only:
            return
        if isinstance(answer, CompleteUpdate) and access.requests:
            if any(
                prepared.boundary.sequence not in committed_scopes.deliveries
                and prepared.boundary.sequence not in step_sequences
                for prepared in committed_scopes.preparations.values()
            ):
                # The Server keeps the next step's place for a delivery that waits, so it can't record this
                # request yet. The update stays open, and the task that brings the delivery answers it.
                return
            update_answers.extend(replace(request, update_id=message.update_id) for request in access.requests)
            scope_requested = True
        update_answers.append(answer)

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
            opened.get("condition_definition_fingerprint"), cmd.condition_definition_fingerprint,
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
        # The resumed Python code is live once no recorded step follows.
        # Read-only reconstruction and discarded-generator disposal stay quiet.
        _set_replaying(
            has_terminal_history
            or result_cursor < len(recorded_steps)
            or wait_yield_count < len(recorded_wait_steps)
            or pending_step_cursor < len(recorded_pending_steps)
            or selection_marker_cursor < len(selection_markers)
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

    # A finished run still answers queries.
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
            gen = entry(ctx, *start_input)
        finally:
            ctx._entry_steps = None
    except (
        NonDeterministicReplayError, PayloadTypeMismatch, UpdateHandlerUnavailable, SignalHandlerUnavailable,
        SignalHandlerFailed,
    ):
        raise
    except LocalActivityExecutionAborted:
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
    waiting_alone: _WaitsAlone | None = None

    def _resume_business(function: Callable[[Any], Any], value: Any) -> Any:
        nonlocal awaited_member, waiting_alone
        waiting_alone = None
        if awaited_member is not None:
            awaited_member.settle(value, failed=function == gen.throw)
            awaited_member = None
        if not first:
            _apply_messages(resumed=True)
        _refresh_replay_logging()
        # A run that already passed a step without `yield` goes on as it did.
        ctx._beyond_history = not ctx.logger._replaying and all(
            sequence in consumed_selection_sequences for sequence in selection_steps
        )
        command = function(value)
        _refuse_unyielded_steps(None)
        return command

    def _refuse_unyielded_steps(value: Any, raised: Exception | None = None) -> None:
        """Fail the task when a step was dropped, stands where a plain value belongs, or can't be encoded."""
        nonlocal refused_step
        if ctx._unencodable is not None:
            refused_step = ctx._unencodable
            raise refused_step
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
    measured = 0
    advanced_cmd: Any = None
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
            if tracked_turns is not None and tracked_turns.undeclared_staged_now(change_id):
                raise UndeclaredStagedWorkflowPatch(
                    (change_id,),
                    patched=command.result_kind in ("patched", "deprecate_patch"),
                )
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
        if any(isinstance(leaf, WaitCondition | RecordLocalActivity) for leaf in leaves):
            return False
        # A group of timers alone cannot fail, so it does not decide the rule.
        return any(isinstance(leaf, ScheduleActivity | StartChildWorkflow) for leaf in leaves)

    def _failure_order_marker() -> _RecordedStep | None:
        """The failure-order marker, if it is the next recorded step."""
        # An open select() loser or condition wait recorded earlier can still be unconsumed.
        step = recorded_steps[result_cursor] if result_cursor < len(recorded_steps) else None
        return step if (
            step is not None and step.shape == "version marker"
            and step.details.get("change_id") == PARALLEL_FAILURE_ORDER_MARKER
        ) else None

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
        step = _failure_order_marker()
        if step is not None:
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
            f"conditions, and nested lists, not {_step_name(command)}"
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
        base_sequence = current_call_sequence if base_sequence_override is None else base_sequence_override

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

    def _scope_cancelled_member(handle: DurableOperationHandle) -> int | None:
        """The sequence of a member's wait or timer that its scope cancelled."""
        for event in events:
            payload = event.get("payload")
            if not isinstance(payload, dict):
                continue
            sequence = _workflow_sequence(payload)
            if sequence is None or not (handle.base_sequence <= sequence < handle.base_sequence + handle.size):
                continue
            if scoped_wait_cancellation(event) or (
                _history_event_type(event) == "TimerCancelled"
                and _internal_timeout_timer_kind(payload) is None
                and "cancellation_scope" in payload
            ):
                return sequence
        return None

    def _scoped_wait_cancellation_for_handle(handle: DurableOperationHandle) -> ScopedCancellationContext | None:
        """The delivered scope context of a member wait its scope cancelled (Server #1808)."""
        sequence = _scope_cancelled_member(handle)
        if sequence is None:
            return None
        context = ctx._scope_cancellation_states.get(scope_history.memberships.get(sequence, "root"))
        if context is None:
            raise NonDeterministicReplayError(
                sequence, "consumed scope delivery", ["CancellationScopeDelivered"],
                detail="a selection member's scoped wait cancellation precedes its scope's delivery",
            )
        return context

    def _abandoned_activity_cancellation_for_handle(
        handle: DurableOperationHandle,
    ) -> ScopedCancellationContext | None:
        """The delivered scope context of an abandoned member activity (Server #1808).

        A scope's delivery leaves a scoped ``abandon`` activity running. An
        outcome recorded before the delivery is the await's result; without
        one, the await raises the scoped cancellation, and an outcome
        recorded later never changes that.
        """
        if (not isinstance(handle.operation, ScheduleActivity)
                or details_by_sequence.get(handle.base_sequence, {}).get("cancellation_policy") != "abandon"):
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
        if marker is not None:
            base_sequence = _parallel_group_integer(marker, "selection_group_base_sequence")
            if base_sequence is None:
                raise NonDeterministicReplayError(
                    0,
                    "SelectionResolved with a positive group base sequence",
                    ["SelectionResolved"],
                )
        else:
            base_sequence = current_call_sequence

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
                if marker is not None or member_kind == "group" or member_base in selection_opening_payloads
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
        _pass(base_sequence + len(all_leaves) - 1)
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

    def _skip_update_requests() -> None:
        """Step past the scope requests of update handlers. They are no steps of the workflow."""
        nonlocal authored_sequence
        while authored_sequence in update_requests:
            authored_sequence += 1

    def _cancellation_boundary(command: Any) -> CancellationDelivery | None:
        nonlocal authored_sequence, current_call_sequence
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
            if mode == "sync" and wait_for == "completed":
                kind = "service_operation"
        elif isinstance(command, WaitCondition):
            if not _left_nothing(command):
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
        if kind is None or span == 0:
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

    def _cancelled_scope(operation: Any) -> ScopedCancellationContext | None:
        """The cancellation of the scope that a new step joins, if the workflow already received it."""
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
        return ctx._scope_cancellation_states[cancelled]

    def _cancelled_scope_step(operation: Any) -> ScopedCancellationContext | None:
        """The cancellation that a new step returns, because its scope is cancelled.

        The Server admits no step there, except cleanup with the delivery's
        proof, so the step isn't sent (durable-workflow/.github#916).
        """
        return None if _left_nothing(operation) else _cancelled_scope(operation)

    def _skipped_cleanup(operation: Any) -> ScopedCancellationContext | None:
        """The cancellation that SDK 2.64.0 raised for cleanup in the shield of a cancelled scope.

        It never ran a local activity there (sdk-python#749), or what a saga in the scope had to undo
        (sdk-python#758). A run that has gone on without it still does: history has another step in its
        place, or none before the run's end.
        """
        if not ctx._scope_cancellation_states:
            return None
        members = [member for _, member in operation.operations] if isinstance(operation, SelectGroup) else [operation]
        leaves = [leaf for member in members
                  for leaf in (_parallel_leaves(member) if isinstance(member, list) else [member])]
        left = next((leaf._left_scope_id for leaf in leaves
                     if isinstance(leaf, RecordLocalActivity | ScheduleActivity)
                     and leaf._left_scope_id is not None), None)
        if left is None:
            return None
        _skip_update_requests()
        last = max(first_command_index_by_sequence, default=0)
        if authored_sequence > last and authored_close_index is None:
            return None
        recorded = {step.workflow_sequence: step for step in _unconsumed_recorded_steps()}
        check = _argument_comparison.ArgumentCheck(
            lambda change: None, accepted=argument_check.accepted if argument_check else frozenset(),
            external_storage=external_storage, external_storage_cache=external_storage_cache,
            payload_protection=payload_protection,
        )
        for sequence, leaf in enumerate(leaves, authored_sequence):
            step = recorded.get(sequence)
            if step is None:
                if sequence > authored_sequence and sequence > last and authored_close_index is None:
                    break  # The rest of the list hasn't run yet.
                return ctx._scope_cancellation_states[left]
            if step.shape != _command_history_shape(leaf) or _recorded_detail_mismatch(leaf, step) is not None:
                return ctx._scope_cancellation_states[left]
            if isinstance(leaf, RecordLocalActivity | ScheduleActivity):
                check.activity("activity", leaf.activity_type, sequence, leaf.arguments, _recorded_activity_arguments)
                if check.changed:
                    return ctx._scope_cancellation_states[left]
            elif isinstance(leaf, StartChildWorkflow):
                check.child(leaf.workflow_type, sequence, leaf.arguments, _recorded_child_arguments)
                if check.changed:
                    return ctx._scope_cancellation_states[left]
        return None

    def _scope_member_refusal(operation: Any) -> CancellationScopeNotSupported | None:
        """Refuse what can't be part of a scope, at the call that starts it."""
        if isinstance(operation, _OpenCancellationScope):
            return None
        if isinstance(operation, SelectGroup):
            members = [member for _, member in operation.operations]
        else:
            members = operation if isinstance(operation, list) else [operation]
        for member in members:
            if isinstance(member, list | SelectGroup | _ParallelGroup):
                refusal = _scope_member_refusal(
                    list(member.operations) if isinstance(member, _ParallelGroup) else member,
                )
                if refusal is not None:
                    return refusal
            elif isinstance(member, RecordLocalActivity) and member._cancellation_scope_id != "root":
                return CancellationScopeNotSupported(
                    "cancellation_scope_member_not_supported",
                    "a local activity can't run in a cancellation scope. Use an ordinary activity there, with "
                    "ctx.schedule_activity(...), or call ctx.local_activity(...) outside the scope",
                )
        return None

    def _shielded_list_refusal(operation: Any) -> CancellationScopeNotSupported | None:
        """Refuse a list in a shield that can't run with the task, before it starts and whether or not the run
        is cancelled. The Server would end its local activities at the run's cancellation.
        """
        if (not isinstance(operation, list) or ctx._cancellation_shield_depth == 0 or cancellation_consumed
                or authored_sequence in event_types_by_sequence):
            return None
        local = [isinstance(leaf, RecordLocalActivity) for leaf in _parallel_leaves(operation)]
        if all(local) or not any(local):
            return None
        return CancellationScopeNotSupported(
            "cancellation_shield_list_not_supported",
            "a list of local activities and other steps can't run in ctx.cancellation_shield(). Put the local "
            "activities in a list of their own, or use ordinary activities, with ctx.schedule_activity(...)",
        )

    def _with_recorded_options(command: RecordLocalActivity, sequence: int) -> RecordLocalActivity:
        """A later attempt runs with the options that the first one had."""
        snapshot = next((
            event["payload"].get("activity") for event in events
            if _history_event_type(event) == "ActivityScheduled" and _workflow_sequence(event["payload"]) == sequence
        ), None)
        if not isinstance(snapshot, Mapping):
            return command
        recorded = copy(command)
        recorded.cancellation_policy = snapshot.get("cancellation_policy")
        options = snapshot.get("retry_policy") or {}
        for name in ("start_to_close_timeout", "schedule_to_close_timeout", "heartbeat_timeout"):
            setattr(recorded, name, options.get(name))
        recorded.retry_policy = {
            name: options[name] for name in ("max_attempts", "backoff_seconds", "non_retryable_error_types")
            if name in options
        } or None
        return recorded

    def _ends_to_record(next_sequence: int) -> _ReplayState | None:
        """What to record before the task runs a local activity or a side effect, if that is needed.

        If the Server refused the end of a condition only with the task's completion,
        the next task would run that code a second time.
        """
        last = max((
            index for index, command in enumerate(pending)
            if isinstance(command, _ResolveConditionWait) and command.contested
        ), default=-1)
        if local_activity_executor is None or last < 0:
            return None
        # The end of a condition and the cancellation of a race's member are no steps of their own.
        behind = sum(
            not isinstance(command, _ResolveConditionWait | CancelDurableOperation) for command in pending[last + 1:]
        )
        return _state(pending[:last + 1], record_before=next_sequence - behind)

    def _to_record_first(next_sequence: int) -> _ReplayState | None:
        """What to record before the task runs a local activity: also everything, once it's large.

        So no completion grows too large, and no local activity runs behind a value that can't be recorded yet.
        """
        nonlocal measured
        if (recording := _ends_to_record(next_sequence)) is not None:
            return recording
        new, measured = pending[measured:], len(pending)
        return _state(pending, record_before=next_sequence) if new and is_large is not None and is_large(new) else None

    def _run_local_activities(commands: list[RecordLocalActivity], next_sequence: int) -> list[Any]:
        assert local_activity_executor is not None
        for command in commands:
            # The Server takes a group and a policy only for prepared ones.
            command.cancellation_policy = None
            command._parallel_group_path = None
            command._shielded = ctx._cancellation_shield_depth > 0
        results = (
            [local_activity_executor(commands[0])] if len(commands) == 1 else local_activity_executor(commands)
        )
        if any(command.outcome is None or command.arguments_envelope is None for command in commands):
            raise ValueError("local activity executor did not produce a durable outcome")
        if ran_locally is not None:
            new = [*pending[len(ran_locally.commands):], *commands]
            ran_locally.commands.extend(_snapshot_command(command) for command in new)
            ran_locally.next_sequence = next_sequence
        return list(results)

    def _prepared_call(command: RecordLocalActivity, sequence: int) -> PreparedLocalActivityCall:
        cleanup: dict[str, str] | None = None
        if cancellation.request is not None:
            delivery = cancellation.delivery
            context = cancellation.request.context
            delivery_id = (
                events[cancellation.delivery_index].get("id")
                if cancellation.delivery_index is not None else None
            )
            if (
                not cancellation_consumed or delivery is None or context is None
                or sequence < delivery.sequence + delivery.sequence_span
                or not isinstance(delivery_id, str) or not delivery_id.strip()
            ):
                raise LocalActivityExecutionAborted(
                    "prepared cleanup requires the canonical cancellation delivery",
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
        return PreparedLocalActivityCall(_with_recorded_options(command, sequence), sequence, started, cleanup)

    def _runs_with_the_task(sequence: int, command: Any) -> bool:
        """Whether a local activity runs at once and its outcome goes with the task's completion.

        The Server admits one before it runs only if it needs to: for a list with other steps,
        or for a cancellation policy. That takes several requests, so the others run at once.

        One also runs at once if the cleanup began at a cancelled scope: the Server starts an
        admitted one only after the run's own delivery (sdk-python#655). And so does one in a
        shield: the Server doesn't know of the shield, and ends an admitted one if the run is
        cancelled.
        """
        if sequence in event_types_by_sequence:
            return False
        leaves = _parallel_leaves(command) if isinstance(command, list) else [command]
        if all(isinstance(leaf, RecordLocalActivity) and leaf.cancellation_policy is None for leaf in leaves):
            return True
        shielded = ctx._cancellation_shield_depth > 0
        return (cancellation.request is not None or shielded) and not cancellation_consumed

    admitted: set[int | None] | None = None

    def _was_admitted(sequence: int) -> bool:
        """Whether the Server admitted the recorded local activity before it ran."""
        nonlocal admitted
        if admitted is None:
            admitted = {
                _workflow_sequence(event["payload"]) for event in events
                if _history_event_type(event) == "ActivityStarted"
                and "local_preparation" in (event.get("payload") or {})
            }
        return sequence in admitted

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
                if event_type == "TimerScheduled" and _internal_timeout_timer_kind(payload) is not None:
                    continue
                _assert_step_matches(leaf, _RecordedStep(
                    workflow_sequence=sequence, shape=opening_shapes[event_type],
                    event_types=[event_type], details={
                        **details_by_sequence.get(sequence, {}), **_recorded_step_details(payload),
                    },
                ))
                if boundary.call_kind == "parallel" and isinstance(leaf, WaitCondition):
                    fingerprint_changed = fingerprint_verdict(
                        payload.get("condition_definition_fingerprint"), leaf.condition_definition_fingerprint,
                    ) == "mismatch"
                    if fingerprint_changed or payload.get("condition_key", leaf.condition_key) != leaf.condition_key:
                        raise NonDeterministicReplayError(
                            sequence, "original group member", [event_type],
                            detail="scoped group changed its original condition",
                        )

    def _awaits_member(command: Any) -> bool:
        """Whether the workflow awaits a member of an earlier race. It can do that outside of the race's scope."""
        return isinstance(command, DurableOperationHandle) or awaited_member is not None or (
            waiting_alone is not None and any(command is wait for wait in waiting_alone.waits))

    def _scope_call_membership(command: Any) -> str:
        """The scope whose cancellation can end the wait for this step."""
        def scopes_of(leaves: list[Any]) -> set[str]:
            return {getattr(leaf, "_cancellation_scope_id", "root") for leaf in leaves}

        def in_cleanup(leaves: list[Any]) -> bool:
            """Whether timers of a cancelled scope's cleanup are in it, maybe with steps of another scope.

            The Server cancels such a list or selection for no scope, so it ends first.
            """
            return any(getattr(leaf, "_cancellation_cleanup", None) is not None for leaf in leaves) and (
                scopes_of(leaves) <= {*active, "root"})

        # In the cleanup of a cancelled scope, new steps join the nearest one that isn't cancelled.
        active = {ctx._cancellation_scope_id, ctx._uncancelled_scope(ctx._cancellation_scope_id)}
        if isinstance(command, DurableOperationHandle):
            # A handle belongs where its member's operations do. A member
            # made before the scope opened stays a root member.
            memberships = scopes_of(_parallel_leaves(command.operation) if isinstance(command.operation, list) else [
                command.operation,
            ])
            return next(iter(memberships)) if len(memberships) == 1 else "root"
        if isinstance(command, SelectGroup):
            leaves = [leaf for _, operation in command.operations
                      for leaf in (_parallel_leaves(operation) if isinstance(operation, list) else [operation])]
            if in_cleanup(leaves):
                return ctx._cancellation_scope_id
            # Native freezes and fences a selection's scoped members one by
            # one, like a parallel group's (server#1800). A member made
            # before the scope opened stays a root member: it is how a
            # scoped child or group waits beside a signal or condition.
            scoped = scopes_of(leaves) - {"root"}
            if not scoped:
                return "root"
            if len(scoped) != 1 or not scoped <= active:
                raise NonDeterministicReplayError(
                    current_call_sequence, "original active scoped selection", ["CancellationScopeDelivered"],
                    detail="scoped selection changed its original member address or active scope",
                )
            return scoped.pop()
        if not isinstance(command, list):
            membership = getattr(command, "_cancellation_scope_id", "root")
            if membership != "root" and membership not in active and not _awaits_member(command):
                raise NonDeterministicReplayError(
                    current_call_sequence, "original active scope", ["CancellationScopeDelivered"],
                    detail="scoped operation changed its original active scope",
                )
            return membership
        leaves = _parallel_leaves(command)
        memberships = scopes_of(leaves)
        if memberships == {"root"}:
            return "root"
        if in_cleanup(leaves):
            return ctx._cancellation_scope_id
        if not leaves or any(not isinstance(leaf, ScheduleActivity | StartTimer | StartChildWorkflow | WaitCondition)
                             for leaf in leaves):
            raise LocalActivityExecutionAborted(
                "cancellation_scope_execution_not_supported: group contains an unqualified member",
            )
        if len(memberships) != 1 or not memberships <= active and not _awaits_member(command):
            raise NonDeterministicReplayError(
                current_call_sequence, "original active scoped group", ["CancellationScopeDelivered"],
                detail="scoped group changed its original member address or active scope",
            )
        return memberships.pop()

    def _takes_run_cancellation(command: Any) -> bool:
        """Whether the run's cancellation can end the wait for this step, outside of a shield.

        That is a step outside every scope. The workflow can also await it inside one: the scope's cancellation
        doesn't end that wait, so the run's has to.
        """
        if _scope_call_membership(command) != "root":
            return False
        return ctx._cancellation_scope_id == "root" or (
            _awaits_member(command) and not ctx._in_shielded_scope)

    def _terminal_state(value: Any, *, include_pending: bool) -> _ReplayState:
        nonlocal refused_step
        try:
            _refuse_unyielded_steps(None if isinstance(value, ContinueAsNew) else value)
            _validate_workflow_result(value, workflow_cls)
        except RecursionError as error:
            refused_step = _unyielded.UnencodableValue(
                "the workflow's result can't be encoded: it's nested too deeply"
            )
            raise refused_step from error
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

    def _consume_cancellation(command: Any, boundary: CancellationDelivery) -> _ReplayState | None:
        nonlocal authored_sequence, wait_yield_count, advanced_cmd
        if not _takes_run_cancellation(command):
            raise NonDeterministicReplayError(
                boundary.sequence, "original root operation", ["CooperativeCancellationDelivered"],
                detail="root cancellation cannot replace a scoped operation",
            )
        _assert_cancellation_call_matches(command, boundary)
        if (
            boundary.call_kind == "condition" and wait_yield_count < len(recorded_wait_steps)
            and recorded_wait_steps[wait_yield_count].workflow_sequence == boundary.sequence
        ):
            wait_yield_count += 1
        _skip_cancelled_winner(boundary)
        _accept_run_cancellation(boundary)
        if isinstance(command, DurableOperationHandle):
            authored_sequence += 1
        try:
            advanced_cmd = _resume_business(gen.throw, ctx._delivered_cancellation(
                "workflow cancellation was requested", request_id=boundary.request_id,
                context=ctx._cancellation_context,
            ))
            return None
        except StopIteration as stop:
            return _terminal_state(stop.value, include_pending=True)

    def _accept_run_cancellation(boundary: CancellationDelivery) -> None:
        nonlocal cancellation_consumed, resumed_by
        _pass(boundary.sequence + boundary.sequence_span - 1)
        cancellation_consumed = True
        ctx._cancel_requested = True
        ctx._cancellation_request_id = boundary.request_id
        metadata = cancellation.request.context if cancellation.request is not None else None
        if metadata is not None:
            if cancellation.delivery_index is not None:
                ctx._clock.advance(_history_event_time(events[cancellation.delivery_index]))
            ctx._cancellation_context = ctx._bind_cancellation_context(metadata)
        if ctx._cancellation_scope_id != "root":
            ctx._run_cancelled_in_scope = (True, boundary.request_id, metadata)
        resumed_by = cancellation.delivery_index

    def _receive_at_scope_exit(request_ids: tuple[str, ...]) -> _ReplayState | None:
        """Take the run's cancellation where a scope's error leaves the outermost scope, or ask the Server for it."""
        nonlocal authored_sequence, cancellation_intent
        request = cancellation.request
        if cancellation_consumed or request is None or request.request_id not in request_ids:
            return None
        _skip_update_requests()
        here = CancellationDelivery(request.request_id, authored_sequence, SCOPE_EXIT)
        if cancellation.delivery is None and authored_sequence > last_recorded_sequence:
            cancellation_intent = here
            return _state(pending)
        if cancellation.delivery != here:
            raise NonDeterministicReplayError(
                authored_sequence, "cancellation of the run where the error left the outermost scope",
                event_types_by_sequence.get(authored_sequence, []),
                detail="the run's cancellation belongs where the scope's error left the outermost scope",
            )
        authored_sequence += 1
        _accept_run_cancellation(here)
        return None

    def _holds(command: WaitCondition) -> bool:
        try:
            return bool(command.predicate())
        except Exception as error:
            raise _ConditionRaised from error

    def _observe_replay_outcomes(indexes: Iterable[int | None]) -> None:
        nonlocal resumed_by
        ordered = sorted({index for index in indexes if index is not None})
        if ordered:
            resumed_by = ordered[-1]
            ctx._clock.see(events[resumed_by])

    def _observe_condition(satisfied_index: int) -> None:
        """The workflow goes on after a condition that history records as true."""
        nonlocal resumed_by
        resumed_by = satisfied_index
        payload = events[satisfied_index].get("payload") or {}
        ctx._clock.advance(_recorded_time(payload.get("resolved_at")))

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
        membership = _scope_call_membership(cmd)
        request = committed_scopes.pending_request_for_scope(membership, scope_history)
        if request is not None and request.context.scope_id not in ctx._scope_cancellation_states:
            preparation = committed_scopes.preparations.get(request.context.scope_id)
            if preparation is not None and preparation.boundary.sequence in began_left_open:
                return False
            if (membership in ctx._scope_cancellation_states
                    and (preparation is None or not _same_call(preparation.boundary, boundary))):
                # The cleanup of a cancelled scope goes on when a scope around it is cancelled (sdk-python#733).
                return False
            if (ctx._cancellation_shield_depth > ctx._cancellation_scope_shield_depth
                    and (preparation is None or not _same_call(preparation.boundary, boundary))):
                # A cancellation from outside the shield waits until the shield ends (sdk-python#756). But if the
                # workflow has left a scope and cancels it, that reaches its steps in a shield, too.
                request = committed_scopes.pending_request_of_the_workflow(
                    membership, scope_history, asked_scopes, ctx._cancellation_scope_id,
                )
                if request is None or request.context.scope_id in ctx._scope_cancellation_states:
                    return False
                preparation = committed_scopes.preparations.get(request.context.scope_id)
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
            ) or member_sequence in cancellation.passed.sequences
                for member_sequence in range(range_start, range_start + range_span))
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
                ) or any(map(boundary.interrupts, cancellation.passed.failed))
            if not resolved_before_request:
                if boundary.call_kind not in {
                    "activity", "timer", "condition", "child", "parallel", "selection_handle",
                }:
                    raise LocalActivityExecutionAborted(
                        "cancellation_scope_execution_not_supported: this boundary needs its scope consumer",
                    )
                scope_boundary = CancellationDelivery(
                    request.context.request_id, boundary.sequence, boundary.call_kind,
                    boundary.sequence_span, boundary.operation_sequence, boundary.operation_sequence_span,
                )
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
        nonlocal advanced_cmd, wait_yield_count, authored_sequence, resumed_by
        boundary = delivery.boundary
        _assert_cancellation_call_matches(command, boundary)
        membership = _scope_call_membership(command)
        states = scope_states[delivery.context.scope_id]
        # A shield doesn't matter here: the Server recorded this delivery, so replay follows it (sdk-python#652).
        shielded_from_inner = (
            ctx._cancellation_scope_id in ctx._scope_cancellation_states
            and membership == ctx._uncancelled_scope(ctx._cancellation_scope_id)
        )
        # SDK 2.64.0 prepared it also at a timer in the cleanup of a scope inside, which was cancelled before.
        at_cleanup = (
            membership == ctx._cancellation_scope_id and membership in ctx._scope_cancellation_states
            and ctx._uncancelled_scope(membership) in states
        )
        # The workflow waits elsewhere for a member that was started in a scope which has ended.
        from_outside = (_awaits_member(command) and membership != ctx._cancellation_scope_id
                        and not shielded_from_inner)
        if not at_cleanup and (
            membership not in states
            or membership != ctx._cancellation_scope_id and not shielded_from_inner and not from_outside
        ):
            raise NonDeterministicReplayError(
                boundary.sequence, "original scoped operation", ["CancellationScopeDelivered"],
                detail="scoped cancellation changed its original operation membership",
            )
        if (boundary.call_kind == "condition" and wait_yield_count < len(recorded_wait_steps)
                and recorded_wait_steps[wait_yield_count].workflow_sequence == boundary.sequence):
            wait_yield_count += 1
        _pass(boundary.sequence + boundary.sequence_span - 1)
        consumed_scope_deliveries.add(boundary.sequence)
        _skip_cancelled_winner(boundary)
        delivery_index = _cancel_scopes(delivery)
        active_context = ctx._scope_cancellation_states.get(delivery.context.scope_id if at_cleanup else membership)
        if active_context is None:
            raise LocalActivityExecutionAborted("scope delivery lacks its original active descendant context")
        here = ctx._scope_cancellation_states.get(ctx._cancellation_scope_id) if from_outside else active_context
        if here is not None:
            ctx._cancel_requested = True
            ctx._cancellation_request_id = here.request_id
            ctx._cancellation_context = here
        resumed_by = delivery_index
        if isinstance(command, DurableOperationHandle):
            # The delivery at a selection handle takes the next sequence.
            authored_sequence += 1
        error = ctx._delivered_scope_cancellation(active_context)
        if from_outside and (asked := _receive_at_scope_exit(ctx._run_requests_behind(error))) is not None:
            return asked
        try:
            advanced_cmd = _resume_business(gen.throw, error)
            return None
        except StopIteration as stop:
            return _terminal_state(stop.value, include_pending=True)

    def _cancel_scopes(delivery: ScopeBoundary) -> int:
        """Cancel the scopes that this delivery reached, and return its place in history."""
        delivery_id = delivery.event.get("id")
        if not isinstance(delivery_id, str) or not delivery_id:
            raise LocalActivityExecutionAborted("scoped cleanup requires its canonical delivery identity")
        ctx._clock.advance(_history_event_time(delivery.event))
        delivery_index = next(index for index, event in enumerate(events) if event.get("id") == delivery_id)
        for scope_id, (original_context, authority_deadline) in scope_states[delivery.context.scope_id].items():
            scope_delivery_indexes[scope_id] = delivery_index
            if original_context.root_context == delivery.context.root_context:
                # The Server takes no other proof for a timer of the cleanup.
                ctx._scope_cleanup_proofs[scope_id] = {
                    "scope_id": delivery.context.scope_id, "request_id": delivery.context.request_id,
                    "delivery_history_event_id": delivery_id,
                }
            bound_context = ctx._bind_cancellation_context(
                original_context, authority_deadline=authority_deadline, cleanup_ends_at=delivery.cleanup_ends_at,
            )
            assert isinstance(bound_context, ScopedCancellationContext)
            ctx._scope_cancellation_states[scope_id] = bound_context
        return delivery_index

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
            if step.workflow_sequence != end or step.shape != "side effect":
                continue
            value = _read(resolved_results[index])
            if not isinstance(value, Mapping) or PARALLEL_FAILURE_DECISION not in value:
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
        # A late loser can settle on either side of successor work. Remove its
        # outcome by durable sequence so it never occupies the successor cursor.
        for index in sorted(slots, reverse=True):
            del resolved_results[index]
            del recorded_steps[index]
        consumed_policy_sequences.update(range(base, base + len(commands)))
        _pass(base + len(commands) - 1)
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

    def _decided_conditions(group: SelectGroup, winner_index: int) -> _WaitsAlone:
        operation = group.operations[winner_index][1]

        def finish(values: list[bool]) -> SelectionResult:
            remaining = iter(values)

            def shaped(member: Any) -> Any:
                return [shaped(leaf) for leaf in member] if isinstance(member, list) else next(remaining)

            return _decided_selection_result(
                group, winner_index, shaped(operation), _start_after_selection, _parallel_leaf_kind,
            )

        return _WaitsAlone(_parallel_leaves(operation) if isinstance(operation, list) else [operation], finish)

    def _lost_conditions(handle: DurableOperationHandle) -> _WaitsAlone | None:
        """The conditions of a race's member that were still open when the race ended.

        That ended their waits. If the workflow awaits the member, it waits for them again.
        """
        if (authored_selection_handles.get(id(handle)) is not handle
                or (handle.selection_group_id, handle.base_sequence) in cancelled_selection_members):
            return None
        shape = None
        leaves = [handle.operation]
        if isinstance(handle.operation, list):
            leaves, shape = _annotate_parallel_commands(handle.operation, handle.base_sequence)
        next_index = _next_index()
        waits: dict[int, WaitCondition] = {}
        for sequence, leaf in enumerate(leaves, start=handle.base_sequence):
            if isinstance(selection_resolutions.get(sequence), BaseException):
                return None
            ended = selection_resolution_indexes.get(sequence)
            if sequence in selection_resolutions and (ended is None or next_index is None or ended < next_index):
                continue
            if not isinstance(leaf, WaitCondition):
                return None
            waits[sequence] = replace(leaf)
            waits[sequence]._cancellation_scope_id = leaf._cancellation_scope_id
        if not waits:
            return None

        def finish(values: list[bool]) -> Any:
            for sequence, value in zip(waits, values, strict=True):
                selection_resolutions[sequence] = value
                selection_resolution_indexes.pop(sequence, None)
            return _selection_member_value(handle.base_sequence, handle.size, shape, leaves=leaves)[1]

        return _WaitsAlone(list(waits.values()), finish)

    #: Members the workflow cancelled after their race: conditions that lost, by group and first sequence.
    cancelled_lost_conditions: set[tuple[str, int]] = set()
    cancelled_scope_steps, cancelled_scope_steps_at = 0, -1
    replay_token = _ACTIVE_WORKFLOW_REPLAY.set(ctx)
    matching_yield = False
    try:
        while True:
            matching_yield = False
            _consume_duplicate_version_markers()
            if advanced_cmd is not None:
                cmd = advanced_cmd
                advanced_cmd = None
            else:
                try:
                    cmd = _resume_business(gen.send, None if first else next_value)
                except StopIteration as stop:
                    return _terminal_state(stop.value, include_pending=True)
                first = False
            # In a run's first task, the workflow runs up to its first step before any handler.
            _apply_messages()
            matching_yield = True
            if isinstance(cmd, _ReceiveRunCancellation):
                asked = _receive_at_scope_exit(cmd.request_ids)
                if asked is not None:
                    return asked
                next_value = None
                continue
            if isinstance(cmd, CancelDurableOperation) and cmd.handle._unstarted is not None:
                cmd.handle._unstarted.cancel()
                next_value = None
                continue
            if isinstance(cmd, DurableOperationHandle) and cmd._unstarted is not None:
                member = cmd._unstarted
                ended_with = DurableOperationCancelled(
                    cmd.selection_group_id, cmd.key, cmd.index, cmd.kind, cmd.identity,
                ) if member.cancelled else member.failure
                if ended_with is not None:
                    try:
                        advanced_cmd = _resume_business(gen.throw, ended_with)
                        continue
                    except StopIteration as stop:
                        return _terminal_state(stop.value, include_pending=True)
                if member.ended:
                    next_value = member.value
                    continue
                cmd = member.start()
                awaited_member = member
            if (isinstance(cmd, DurableOperationHandle)
                    and (cmd.selection_group_id, cmd.base_sequence) in cancelled_lost_conditions):
                try:
                    advanced_cmd = _resume_business(gen.throw, DurableOperationCancelled(
                        cmd.selection_group_id, cmd.key, cmd.index, cmd.kind, cmd.identity,
                    ))
                    continue
                except StopIteration as stop:
                    return _terminal_state(stop.value, include_pending=True)
            if isinstance(cmd, DurableOperationHandle) and (lost := _lost_conditions(cmd)) is not None:
                waiting_alone = lost
                cmd = lost.waits[0]
            requested_parallel_policy: ParallelFailurePolicy | None = None
            if isinstance(cmd, _ParallelGroup):
                requested_parallel_policy = cmd.on_failure
                cmd = list(cmd.operations)
            cancelled_scope = _cancelled_scope_step(cmd) or _skipped_cleanup(cmd)
            if cancelled_scope is not None:
                if cancelled_scope_steps_at != authored_sequence:
                    cancelled_scope_steps, cancelled_scope_steps_at = 0, authored_sequence
                cancelled_scope_steps += 1
                if cancelled_scope_steps > _MAX_CANCELLED_SCOPE_STEPS:
                    refused_step = CancelledScopeLoop(
                        f"the workflow tried more than {_MAX_CANCELLED_SCOPE_STEPS} steps in the cancelled scope "
                        f"{cancelled_scope.scope_id}: return from the scope's body when a step raises its "
                        "cancellation, and run cleanup in ctx.cancellation_shield()",
                    )
                    raise refused_step
                try:
                    advanced_cmd = _resume_business(gen.throw, ctx._delivered_scope_cancellation(cancelled_scope))
                    continue
                except StopIteration as stop:
                    return _terminal_state(stop.value, include_pending=True)
            if payload_protection is not None and authored_sequence > last_recorded_sequence:
                _refuse_unprotected_steps(cmd)
            if isinstance(cmd, _ReadProtectedMessageStream):
                if cmd.name not in ctx._recorded_message_streams:
                    _refuse_unprotected_steps(cmd)
                next_value = None
                continue
            scope_refusal = _scope_member_refusal(cmd) or _shielded_list_refusal(cmd)
            if scope_refusal is not None:
                # This worker can't run the step. That isn't a failure of the step, so the
                # workflow's code doesn't get it: a saga would compensate although nothing
                # failed. The task fails (durable-workflow/.github#917).
                if reconstruction_only:
                    return _state(pending)
                refused_step = scope_refusal
                raise refused_step
            if recorded_failure_order is None and _ordinary_all_group(cmd) and (
                requested_parallel_policy is None or _failure_order_marker() is not None
            ):
                recorded_failure_order = _resolve_failure_order()
            if isinstance(cmd, RecordVersionMarker):
                next_value = _resolve_version(cmd)
                continue
            if isinstance(cmd, SelectGroup) and _contains_local_activity(cmd):
                raise LocalActivityExecutionAborted(
                    "local_activity_race_not_supported: a race can't have a local activity. "
                    "Use a normal activity in it.",
                )
            if isinstance(cmd, DurableOperationHandle) and (began := _cancelled_while_left_open(cmd)) is not None:
                delivery_there = committed_scopes.deliveries.get(began.boundary.sequence)
                if delivery_there is None:
                    return _state(pending)
                membership = _scope_call_membership(cmd)
                if membership not in ctx._scope_cancellation_states:
                    _cancel_scopes(delivery_there)
                try:
                    advanced_cmd = _resume_business(gen.throw, ctx._delivered_scope_cancellation(
                        ctx._scope_cancellation_states[membership]))
                    continue
                except StopIteration as stop:
                    return _terminal_state(stop.value, include_pending=True)
            authored_sequence_before_call = authored_sequence
            boundary = _cancellation_boundary(cmd)
            if boundary is not None and isinstance(cmd, SelectGroup | list) and (
                    ctx._cancellation_shield_depth > ctx._cancellation_scope_shield_depth):
                shielded_members.update(range(boundary.sequence, boundary.sequence + boundary.sequence_span))
            if isinstance(cmd, SelectGroup) and not _cancellation_due(boundary):
                if boundary is not None and _pending_scope_delivery(cmd, boundary):
                    return _state(pending)
                decided = _decided_member(cmd)
                if decided is not None:
                    # Only the decided member's conditions are steps of the workflow.
                    authored_sequence = authored_sequence_before_call
                    waiting_alone = _decided_conditions(cmd, decided)
                    advanced_cmd = waiting_alone.waits[0]
                    continue
            # These leave no step: a condition that is held, the cancellation of a member, an empty list.
            already_held = boundary is None and isinstance(cmd, WaitCondition | CancelDurableOperation | list)
            if isinstance(cmd, DurableOperationHandle) and boundary is not None:
                # Awaiting a member that has ended leaves no step: the next call has the same
                # sequence, and a cancellation recorded there can be that call's.
                scoped_here = committed_scopes.deliveries.get(boundary.sequence)
                already_held = any(
                    delivery is not None and delivery.sequence == boundary.sequence
                    and not _same_call(delivery, boundary)
                    for delivery in (scoped_here.boundary if scoped_here else None, cancellation.delivery)
                ) and (
                    all(member in selection_resolutions
                        for member in range(cmd.base_sequence, cmd.base_sequence + cmd.size))
                    or _selection_cancellation_for_handle(cmd) is not None
                    or _abandoned_activity_cancellation_for_handle(cmd) is not None
                    or (
                        (cancelled_seq := _scope_cancelled_member(cmd)) is not None
                        and scope_history.memberships.get(cancelled_seq, "root") in ctx._scope_cancellation_states
                    )
                )
            if (cancellation.delivery is not None and not cancellation_consumed and not already_held
                and cancellation.delivery.sequence == current_call_sequence
                and (isinstance(cmd, _OpenCancellationScope) or not _takes_run_cancellation(cmd))):
                raise NonDeterministicReplayError(
                    current_call_sequence, "original root operation", ["CooperativeCancellationDelivered"],
                    detail="root cancellation cannot replace a scoped operation",
                )
            if isinstance(cmd, _OpenCancellationScope):
                if result_cursor < len(resolved_results):
                    _assert_next_step_matches(cmd)
                    next_value = resolved_results[result_cursor]
                    result_cursor += 1
                    continue
                next_step = _next_unconsumed_recorded_step()
                if next_step is not None or any(_ended_by_workflow_code(event) for event in events):
                    raise NonDeterministicReplayError(
                        current_call_sequence, "cancellation scope", next_step.event_types if next_step else [],
                        detail="cancellation_scope_opening_changed: authored scope has no original canonical opening",
                    )
                if any(_history_event_type(event) in {
                    "WorkflowCancelled", "WorkflowTerminated", "WorkflowTimedOut",
                } for event in events):
                    _set_replaying(False)
                    return _state(pending)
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
                  and _takes_run_cancellation(cmd)):
                eligible_sequence = boundary.operation_sequence or boundary.sequence
                eligible_span = (
                    boundary.operation_sequence_span
                    if boundary.operation_sequence is not None else boundary.sequence_span
                )
                if cancellation.eligible(eligible_sequence, eligible_span):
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
                        # Handlers can have made a condition true. The first
                        # member in the list that this decides wins.
                        _apply_messages(everything=True)
                        for key, handle in handles.items():
                            offset, before = handle.base_sequence - group_base, len(pending)
                            for sequence, leaf in enumerate(
                                annotated[offset:offset + handle.size], start=handle.base_sequence,
                            ):
                                if (isinstance(leaf, WaitCondition) and sequence not in selection_resolutions
                                        and not reconstruction_only and _holds(leaf)):
                                    pending.append(_ResolveConditionWait(sequence, contested=True))
                                    selection_resolutions[sequence] = True
                            if len(pending) == before:
                                continue
                            decided_now, value, _ = _selection_member_value(
                                handle.base_sequence, handle.size, shapes[key],
                                leaves=annotated[offset:offset + handle.size],
                            )
                            if decided_now:
                                break
                        else:
                            return _state(pending)
                        ctx._clock.advance(task_time)
                        next_value = SelectionResult(
                            key=handle.key, index=handle.index, kind=handle.kind, identity=handle.identity,
                            value=value, failure=None, winner=handle, handles=handles,
                        )
                        continue
                    _set_replaying(False)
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
                ended_by = selection_resolution_indexes.get(resolution_sequence)
                if ended_by is not None and "resolved_at" in (events[ended_by].get("payload") or {}):
                    _observe_condition(ended_by)
                else:
                    _observe_replay_outcomes([marker_index])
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
                prepared_group = (
                    _contains_local_activity(cmd) and not _runs_with_the_task(current_call_sequence, cmd)
                    # A group that ran with its task was recorded without a group path.
                    and not (current_call_sequence in resolved_sequences and "parallel_group_path"
                             not in details_by_sequence.get(current_call_sequence, {}))
                )
                cmd, result_shape = _annotate_parallel_commands(
                    cmd, current_call_sequence if prepared_group else None, requested=requested_parallel_policy,
                )
                needed = len(cmd)
                local_group = prepared_group or any(isinstance(leaf, RecordLocalActivity) for leaf in cmd)
                explicit_policy = cmd[0]._parallel_group_path[0].get("parallel_group_policy") if cmd else None
                if cmd and (explicit_policy == "settle") != (requested_parallel_policy == "settle"):
                    # The workflow would receive something else. With the other policies, a failure ends the group.
                    raise NonDeterministicReplayError(
                        cmd[0]._parallel_group_path[0]["parallel_group_base_sequence"],
                        f"parallel group using {requested_parallel_policy or 'propagate'}", [],
                        detail=f"the recorded group uses {explicit_policy or 'propagate'}",
                    )
                if explicit_policy is not None and local_group:
                    raise LocalActivityExecutionAborted(
                        "ctx.parallel() can't hold local activities. Yield them as a plain list",
                    )
                if explicit_policy == "cancel_remaining" and any(
                    isinstance(leaf, ScheduleActivity | StartChildWorkflow)
                    and leaf.cancellation_policy == CancellationPolicy.WAIT_CANCELLATION_COMPLETED for leaf in cmd
                ) and not _group_is_open(cmd):
                    raise LocalActivityExecutionAborted(
                        "ctx.parallel(on_failure='cancel_remaining') can't hold a step whose cancellation_policy is "
                        "wait_cancellation_completed",
                    )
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
                    next_value = _parallel_result_shape(result_shape, typed_values)
                    continue
                if prepared_group:
                    group = _prepared_group(cmd)
                    if group is not None:
                        if payload_protection is not None:
                            raise _unprotected_step("local activities", "run")
                        _set_replaying(False)
                        if pending:
                            return _state(pending, record_before=current_call_sequence)
                        return _state([], prepared_local_activity_group=group)
                    if any(current_call_sequence + offset not in resolved_sequences for offset in range(needed)):
                        # Local results are durable. Remote members own their
                        # remaining work, with no repeat scheduling batch.
                        return _state(pending)
                elif local_group and result_cursor + needed > len(resolved_results):
                    ended = len(resolved_results) - result_cursor
                    if not all(isinstance(command, RecordLocalActivity) for command in cmd) or any(
                        current_call_sequence + offset in event_types_by_sequence for offset in range(ended, needed)
                    ):
                        raise LocalActivityExecutionAborted(
                            "a list of local activities and other steps can't run in the cleanup of a cancelled scope. "
                            "Put the local activities in a list of their own",
                        )
                    if payload_protection is not None:
                        raise _unprotected_step("local activities", "run")
                    for offset, command in enumerate(cmd[:ended]):
                        _assert_next_step_matches(command, offset)
                    _set_replaying(False)
                    if local_activity_executor is None:
                        pending.extend(cmd[ended:])
                        return _state(pending)
                    if (recording := _to_record_first(current_call_sequence + ended)) is not None:
                        return recording
                    try:
                        vals = [*map(_read, resolved_results[result_cursor:]), *_run_local_activities(
                            cmd[ended:], current_call_sequence + needed,
                        )]
                    except LocalActivityCancelled:
                        if not pending:
                            raise
                        return _state(pending, record_before=current_call_sequence + ended)
                    result_cursor += ended
                    pending.extend(cmd[ended:])
                    if (recording := _to_record_first(current_call_sequence + needed)) is not None:
                        return recording
                    failed = next((value for value in vals if isinstance(value, ActivityFailed)), None)
                    if failed is not None:
                        try:
                            advanced_cmd = _resume_business(gen.throw, failed)
                            continue
                        except StopIteration as stop:
                            return _terminal_state(stop.value, include_pending=True)
                    next_value = _parallel_result_shape(result_shape, vals)
                    continue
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
                    if failed is not None:
                        try:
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
                        advanced_cmd = _resume_business(gen.throw, ctx._delivered_scope_cancellation(fenced))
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
                        advanced_cmd = _resume_business(gen.throw, failure)
                        continue
                    except StopIteration as stop:
                        return _terminal_state(stop.value, include_pending=True)
                next_value = value
                continue
            if isinstance(cmd, CancelDurableOperation):
                _assert_authored_selection_handle(cmd.handle)
                if cmd.handle.kind == "condition" and _lost_conditions(cmd.handle) is not None:
                    # The end of the race ended this wait. The Server has nothing left to cancel.
                    cancelled_lost_conditions.add((cmd.handle.selection_group_id, cmd.handle.base_sequence))
                    next_value = None
                    continue
                if _selection_cancellation_for_handle(cmd.handle) is None:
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
                    # A member that has ended needs no cancellation, and the Server records none.
                    if not operation_is_terminal:
                        pending.append(cmd)
                        # Query replay may expose only state behind durable history.
                        if stop_at_uncommitted_cancellation and _next_unconsumed_recorded_step() is None:
                            return _state(pending)
                else:
                    recorded_at = cancelled_selection_indexes[cmd.handle.selection_group_id, cmd.handle.base_sequence]
                    if recorded_at in member_cancellations_left:
                        member_cancellations_left.remove(recorded_at)
                next_value = None
                continue
            if isinstance(cmd, ContinueAsNew):
                return _terminal_state(cmd, include_pending=True)
            if isinstance(cmd, NexusServiceCall):
                if result_cursor < len(resolved_results):
                    _assert_next_step_matches(cmd)
                    recorded_value = resolved_results[result_cursor]
                    result_cursor += 1
                    try:
                        next_value = recorded_value.result(
                            cmd, external_storage=external_storage, external_storage_cache=external_storage_cache,
                        )
                    except NexusOperationFailed as exc:
                        try:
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
                    next_value = _read(resolved_results[result_cursor])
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
                if (recording := _ends_to_record(current_call_sequence)) is not None:
                    return recording
                if cmd._effect is not None:
                    try:
                        produced = cmd._effect()
                    except Exception as exc:
                        try:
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
                if _left_nothing(cmd):
                    ended = True
                elif wait_yield_count < len(recorded_wait_steps):
                    wait_step, opened = recorded_wait_steps[wait_yield_count], wait_opened[wait_yield_count]
                    if wait_step.workflow_sequence != current_call_sequence:
                        raise NonDeterministicReplayError(
                            current_call_sequence, "condition wait", wait_step.event_types,
                            detail="recorded condition belongs to a different authored call",
                        )
                    _assert_step_matches(cmd, wait_step)
                    mismatch = _condition_wait_mismatch(opened, cmd)
                    if mismatch is not None:
                        raise mismatch
                    wait_id = opened["condition_wait_id"]
                    resolution = wait_resolutions.get(wait_id)
                    if resolution is None:
                        _apply_messages(everything=True)
                        if reconstruction_only or not _holds(cmd):
                            _set_replaying(False)
                            return _state(pending)
                        pending.append(_ResolveConditionWait(
                            wait_step.workflow_sequence,
                            contested=cmd.timeout_seconds is not None or waiting_alone is not None,
                        ))
                        ctx._clock.advance(task_time)
                    elif resolution == "satisfied":
                        _observe_condition(condition_wait_terminal_indexes[wait_id])
                    else:
                        _observe_replay_outcomes([condition_wait_terminal_indexes[wait_id]])
                    ended = resolution != "timed_out"
                    wait_yield_count += 1
                else:
                    step = _next_unconsumed_recorded_step()
                    if step is not None:
                        _assert_step_matches(cmd, step)
                    _set_replaying(False)
                    pending.append(cmd)
                    if reconstruction_only or not _holds(cmd):
                        return _state(pending)
                    pending.append(_ResolveConditionWait(current_call_sequence))
                    ctx._clock.advance(task_time)
                    ended = True
                next_value = ended
                if waiting_alone is not None:
                    waiting_alone.values.append(ended)
                    if len(waiting_alone.values) < len(waiting_alone.waits):
                        advanced_cmd = waiting_alone.waits[len(waiting_alone.values)]
                        continue
                    next_value = waiting_alone.finish(waiting_alone.values)
                    waiting_alone = None
                continue
            if isinstance(cmd, ScheduleActivity | RecordLocalActivity | StartTimer | StartChildWorkflow):
                if result_cursor < len(resolved_results):
                    _assert_next_step_matches(cmd)
                    val = resolved_results[result_cursor]
                    step = recorded_steps[result_cursor]
                    if not isinstance(cmd, RecordLocalActivity) or _was_admitted(step.workflow_sequence):
                        _observe_replay_outcomes(
                            [step.history_index]
                        )
                    result_cursor += 1
                    if not isinstance(val, ActivityFailed | ChildWorkflowFailed):
                        # A result that cannot bind faults the task.
                        val = _bind_result(cmd, val, step.workflow_sequence)
                    if isinstance(val, ActivityFailed | ChildWorkflowFailed):
                        try:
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
                if isinstance(cmd, RecordLocalActivity) and payload_protection is not None:
                    # It has begun, and its next attempt would send its result as plain text.
                    raise _unprotected_step("local activities", "run")
                if isinstance(cmd, RecordLocalActivity) and not _runs_with_the_task(current_call_sequence, cmd):
                    if pending:
                        return _state(pending, record_before=current_call_sequence)
                    return _state([], _prepared_call(cmd, current_call_sequence))
                if isinstance(cmd, RecordLocalActivity) and local_activity_executor is not None:
                    if (recording := _to_record_first(current_call_sequence)) is not None:
                        return recording
                    try:
                        local_result, = _run_local_activities([cmd], current_call_sequence + 1)
                    except LocalActivityCancelled:
                        if not pending:
                            raise
                        # What ended before is recorded first, and then the cancellation is delivered.
                        return _state(pending, record_before=current_call_sequence)
                    pending.append(cmd)
                    if isinstance(local_result, ActivityFailed):
                        try:
                            advanced_cmd = _resume_business(gen.throw, local_result)
                            continue
                        except StopIteration as stop:
                            return _terminal_state(stop.value, include_pending=True)
                    next_value = local_result
                    continue
                pending.append(cmd)
                return _state(pending)
            raise TypeError(f"workflow yielded unsupported command: {_step_name(cmd)}")
    except StopIteration as stop:
        try:
            return _terminal_state(stop.value, include_pending=True)
        except Exception as exc:
            if exc is refused_step or isinstance(exc, (
                NonDeterministicReplayError, InvalidWorkflowDefinition, UndeclaredStagedWorkflowPatch,
                PayloadTypeMismatch, UpdateHandlerUnavailable, SignalHandlerUnavailable, SignalHandlerFailed,
            )):
                raise
            return _state(pending + [_fail_workflow_from_exception(exc)])
    except _GoOnInTheNextTask:
        return _state([])
    except _ConditionRaised as raised:
        return _state([_fail_workflow_from_exception(
            cast(Exception, raised.__cause__), prefix="wait_condition predicate raised",
        )])
    except _WORKFLOW_TASK_FAULTS:
        # A recorded value that cannot bind, a recorded update or signal
        # application without its handler, or a signal handler that raised
        # faults the workflow task; it is never a workflow failure.
        raise
    except NonDeterministicReplayError as exc:
        if matching_yield and exc.workflow_source is None:
            exc.workflow_source = _authored_source(gen)
        raise
    except (InvalidWorkflowDefinition, UndeclaredStagedWorkflowPatch):
        raise
    except LocalActivityExecutionAborted:
        raise
    except WorkflowCancelled as exc:
        return _state(pending + [ctx._workflow_failure(exc, cancellation.request)])
    except Exception as exc:
        if exc is refused_step or exc is ctx._unencodable:
            raise
        _refuse_unyielded_steps(None, exc)
        return _state(pending + [_fail_workflow_from_exception(exc)])
    finally:
        _ACTIVE_WORKFLOW_REPLAY.reset(replay_token)
