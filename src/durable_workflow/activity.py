"""Activity decorator, registry, and execution context."""
from __future__ import annotations

import asyncio
import contextvars
import json
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import InitVar, dataclass, field
from typing import TYPE_CHECKING, Any

from . import serializer
from ._activity_checkpoint import ActivityHeartbeatCheckpoint, _HeartbeatResume, claim_resume
from ._activity_lease import HEARTBEAT_TIMEOUT_SECONDS, ActivityLeaseAuthority, current_activity_authority
from ._heartbeats import Heartbeats
from ._payload_protection import PayloadProtection
from ._typed_values import to_payload_value
from .errors import ActivityCancelled, ActivityFailure, ActivityWorkerLost

if TYPE_CHECKING:
    from .client import Client

_REGISTRY: dict[str, Callable[..., Any]] = {}

_current_context: contextvars.ContextVar[ActivityContext | None] = contextvars.ContextVar(
    "activity_context", default=None
)


@dataclass(frozen=True, init=False)
class ActivityRetryInfo:
    """Original attempt and immutable received retry snapshot, without defaults."""

    attempt_number: int
    policy_provided: bool
    # Immutable JSON also survives the supervised callback's spawn serialization.
    _policy_json: str = field(repr=False)

    def __init__(self, attempt_number: int, policy_provided: bool = False, policy: Any = None) -> None:
        object.__setattr__(self, "attempt_number", attempt_number)
        object.__setattr__(self, "policy_provided", policy_provided)
        object.__setattr__(self, "_policy_json", json.dumps(policy))

    @classmethod
    def from_task(cls, attempt_number: int, task: Mapping[str, Any]) -> ActivityRetryInfo:
        return cls(attempt_number, "retry_policy" in task, task.get("retry_policy"))

    def policy(self) -> Any:
        """Return a fresh copy, including unknown fields and explicit legacy null."""
        return json.loads(self._policy_json)

    def max_attempts(self) -> int | None:
        """A positive configured limit. An unknown limit does not mean unlimited."""
        policy = self.policy()
        maximum = policy.get("max_attempts") if isinstance(policy, dict) else None
        return maximum if type(maximum) is int and maximum > 0 else None

    def is_unlimited(self) -> bool:
        """Only an explicit max_attempts:null inside a policy means unlimited."""
        policy = self.policy()
        return isinstance(policy, dict) and "max_attempts" in policy and policy["max_attempts"] is None

    def is_last_configured_attempt(self) -> bool | None:
        """Check the budget, not whether another execution will actually occur.

        Cancellation, non-retryable failure, workflow closure and deadlines can
        end execution before the configured budget is exhausted.
        """
        if self.attempt_number < 1:
            return None
        maximum = self.max_attempts()
        if maximum is not None:
            return self.attempt_number >= maximum
        return False if self.is_unlimited() else None


@dataclass(frozen=True)
class ActivityInfo:
    """Metadata attached to the currently running activity attempt."""

    task_id: str
    activity_type: str
    activity_attempt_id: str
    attempt_number: int
    task_queue: str
    worker_id: str
    task_metadata: InitVar[Mapping[str, Any] | None] = None
    task_namespace: InitVar[str | None] = None
    retry_info: ActivityRetryInfo = field(init=False)
    _heartbeat_resume: _HeartbeatResume = field(init=False, repr=False)
    workflow_id: str | None = field(init=False)
    run_id: str | None = field(init=False)
    activity_execution_id: str | None = field(init=False)

    def __post_init__(self, task_metadata: Mapping[str, Any] | None, task_namespace: str | None) -> None:
        task = task_metadata if task_metadata is not None else {}
        object.__setattr__(self, "retry_info", ActivityRetryInfo.from_task(self.attempt_number, task))
        object.__setattr__(self, "_heartbeat_resume", claim_resume(
            task, task_namespace, self.task_id, self.activity_attempt_id, self.attempt_number, self.worker_id,
            self.activity_type, self.task_queue,
        ))
        for name in ("workflow_id", "run_id"):
            value = task.get(name)
            object.__setattr__(self, name, value if isinstance(value, str) and value else None)
        execution_id = task.get("activity_execution_id")
        object.__setattr__(self, "activity_execution_id",
                           execution_id if isinstance(execution_id, str) and execution_id.strip() else None)


log = logging.getLogger("durable_workflow.activity")


def heartbeat_details(client: Client, details: dict[str, Any] | None) -> dict[str, Any] | None:
    """The details that a heartbeat may carry: none while payload protection is on."""
    if details is None or not isinstance(getattr(client, "_payload_protection", None), PayloadProtection):
        return details
    if not client._left_out_heartbeat_details:
        client._left_out_heartbeat_details = True
        log.warning("sent a heartbeat without its details, because payload protection doesn't cover them")
    return None


#: How deep the details of a heartbeat nest, the details themselves included.
#: They are plain JSON, and the Server refuses a request that nests much deeper.
_HEARTBEAT_LEVELS = 16


def _nests_deeper(value: Any, levels: int) -> bool:
    if not isinstance(value, (dict, list)):
        return False
    items = value.values() if isinstance(value, dict) else value
    return levels == 0 or any(_nests_deeper(item, levels - 1) for item in items)


def _readable_details(details: Any) -> Any:
    """*details* as the next attempt reads them: they are JSON, within the limits of a payload."""
    try:
        details = to_payload_value(details)
        if _nests_deeper(details, _HEARTBEAT_LEVELS):
            raise ValueError(f"they nest more than {_HEARTBEAT_LEVELS} levels deep")
        serializer.encode(details, size_warning=None)
        json.dumps(details, allow_nan=False)
    except (RecursionError, TypeError, ValueError) as error:
        reason = "they're nested too deeply" if isinstance(error, RecursionError) else str(error)
        # Another attempt would only fail in the same way.
        raise ActivityFailure(
            "ActivityCodecError", f"the heartbeat's details can't be encoded: {reason}", non_retryable=True,
        ) from error
    return details


def heartbeat_too_large(problem: str = "the heartbeat exceeds the Server's payload limit") -> ActivityFailure:
    """Why a heartbeat isn't recorded. The next attempt would send the same."""
    return ActivityFailure("ActivityCodecError", problem, non_retryable=True)


class ActivityContext:
    """Per-attempt activity context exposed by :func:`durable_workflow.activity.context`."""

    def __init__(
        self,
        *,
        info: ActivityInfo,
        client: Client,
        heartbeat_callback: Callable[[dict[str, Any] | None], Awaitable[None]] | None = None,
    ) -> None:
        self._info = info
        self._client = client
        # The worker repeats the heartbeats of a local activity and of one in a process of its own by itself.
        self._heartbeats = Heartbeats(self._send_heartbeat) if heartbeat_callback is None else None
        self._heartbeat_callback = heartbeat_callback
        self._cancel_requested = False
        self._cannot_continue_reason: str | None = None
        try:
            self._event_loop: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            self._event_loop = None

    @property
    def info(self) -> ActivityInfo:
        """Metadata for the currently running activity attempt."""
        return self._info

    @property
    def is_cancelled(self) -> bool:
        """``True`` once the server has signalled that the owning workflow cancelled this activity."""
        return self._cancel_requested

    def heartbeat_resume_version(self) -> int | None:
        """The received contract version, or ``None`` when unavailable."""
        return 1 if self._info._heartbeat_resume.available else None

    def last_heartbeat_checkpoint(self) -> ActivityHeartbeatCheckpoint | None:
        """Return the received snapshot, or ``None`` for supported empty state.

        Raises ActivityHeartbeatResumeUnavailable for older or nonparticipating
        claims, inline local activities and Server-free tests. Heartbeat writes
        never change this snapshot, including rejected or uncertain writes.
        """
        return self._info._heartbeat_resume.get()

    def last_heartbeat_details(self, *, result_type: Any = None) -> Any:
        """Read acknowledged details, optionally decoded to an application type."""
        checkpoint = self.last_heartbeat_checkpoint()
        return checkpoint.details(result_type=result_type) if checkpoint is not None else None

    def last_heartbeat_at(self) -> str | None:
        """The original RFC3339 acknowledgement time without losing precision."""
        checkpoint = self.last_heartbeat_checkpoint()
        return checkpoint.acknowledged_at if checkpoint is not None else None

    def heartbeat_sync(self, details: dict[str, Any] | None = None) -> None:
        """Heartbeat from a synchronous activity thread and check attempt authority.

        The request runs on the worker's event loop using the original attempt
        and client. Async handlers must use ``await heartbeat()`` instead.
        It raises the same errors as :meth:`heartbeat`, and takes a second at
        most, too, while the Server can't be reached.
        """
        loop = self._event_loop
        if loop is None or not loop.is_running():
            raise RuntimeError("heartbeat_sync requires a running worker event loop")
        try:
            caller_loop = asyncio.get_running_loop()
        except RuntimeError:
            caller_loop = None
        if caller_loop is loop:
            raise RuntimeError("use await activity.context().heartbeat() on the worker event loop")
        heartbeat = self.heartbeat(details)
        try:
            pending = asyncio.run_coroutine_threadsafe(heartbeat, loop)
        except RuntimeError:
            heartbeat.close()
            raise
        pending.result()

    async def heartbeat(self, details: dict[str, Any] | None = None) -> None:
        """Report progress and check cancellation and continued attempt authority.

        Long-running activities should call ``heartbeat()`` periodically so the
        server can distinguish a slow-but-alive attempt from a dead worker.
        Optional ``details`` are attached to the heartbeat and surface as the
        activity's last-known progress on failure.

        Raises :class:`~durable_workflow.errors.ActivityCancelled` when the
        owning workflow has requested cancellation, so the activity can exit
        cleanly at its next natural break point.

        Raises :class:`~durable_workflow.errors.ActivityWorkerLost`
        with the original Server reason when the attempt cannot continue,
        including an elapsed deadline, closed attempt or closed run.

        If the Server can't be reached, this returns after a second at most.
        The worker then sends the newest heartbeat again, with its ``details``,
        until the Server answers it, and the activity goes on meanwhile. What
        the Server then says against the attempt, the next heartbeat raises.

        Raises :class:`~durable_workflow.errors.ActivityFailure` with the type
        ``ActivityCodecError`` before anything is sent if ``details`` can't be
        encoded, for example because of a ``NaN``, an object or more than 16
        levels of dicts and lists, or if they exceed the Server's payload
        limit. The heartbeats of a local activity hold at most half of the
        Server's limit for a completion in all, 16 MiB by default. If the
        activity doesn't handle the error, it fails without another attempt.

        While payload protection is on, the heartbeat goes out without its
        ``details``, and the log says so once.
        """
        self._raise_if_cannot_continue()
        authority = self._authority()
        if authority is not None and authority.cancelled:
            self._cancel_requested = True
            raise ActivityCancelled()
        if details is not None:
            details = _readable_details(details)
        send = self._heartbeat_callback if self._heartbeats is None else self._heartbeats.send
        assert send is not None
        try:
            await send(details)
        except ActivityCancelled:
            self._cancel_requested = True
            raise

    def _stop_heartbeats(self) -> None:
        if self._heartbeats is not None:
            self._heartbeats.stop()

    async def _send_heartbeat(self, details: dict[str, Any] | None) -> None:
        authority = self._authority()
        timeout = HEARTBEAT_TIMEOUT_SECONDS if authority is None else authority.patience()
        try:
            resp = await asyncio.wait_for(self._client.heartbeat_activity_task(
                task_id=self._info.task_id,
                activity_attempt_id=self._info.activity_attempt_id,
                lease_owner=self._info.worker_id,
                details=heartbeat_details(self._client, details),
            ), timeout=timeout)
        except Exception as error:
            # Imported here because worker imports this module.
            from .worker import _payload_too_large

            if _payload_too_large(error):
                raise heartbeat_too_large() from error
            raise
        if isinstance(resp, dict) and resp.get("cancel_requested"):
            if authority is not None:
                authority.cancelled = True
            raise ActivityCancelled()
        if isinstance(resp, dict) and resp.get("can_continue") is False:
            reason = resp.get("reason")
            self._cannot_continue_reason = reason if isinstance(reason, str) and reason else "activity_cannot_continue"
            self._raise_if_cannot_continue()

    def _authority(self) -> ActivityLeaseAuthority | None:
        """The lease of this very attempt."""
        authority = current_activity_authority.get()
        if (authority is not None and authority.client is self._client
                and authority.task_id == self._info.task_id
                and authority.identity["activity_attempt_id"] == self._info.activity_attempt_id
                and authority.identity["attempt_number"] == self._info.attempt_number
                and authority.identity["lease_owner"] == self._info.worker_id):
            return authority
        return None

    def _raise_if_cannot_continue(self) -> None:
        if self._cannot_continue_reason is not None:
            authority = self._authority()
            if authority is not None:
                authority.lost_reason = authority.lost_reason or self._cannot_continue_reason
            raise ActivityWorkerLost(self._info.task_id, self._cannot_continue_reason)


def context() -> ActivityContext:
    """Return the current activity attempt context."""
    ctx = _current_context.get()
    if ctx is None:
        raise RuntimeError("activity.context() called outside of an activity execution")
    return ctx


def _set_context(ctx: ActivityContext | None) -> contextvars.Token[ActivityContext | None]:
    return _current_context.set(ctx)


def defn(*, name: str, typed: bool = False) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Register a callable as an activity type under a language-neutral name.

    With ``typed=True``, positional arguments are decoded to the callable's
    parameter annotations: dataclasses, ``Enum`` (including ``IntEnum`` and
    ``StrEnum``), ``Optional[T]``, ``list[T]``, ``dict[str, T]`` and the
    scalars ``str``, ``int``, ``float``, ``bool`` and ``bytes``. Keys a
    dataclass does not declare are ignored and missing fields take their
    defaults. A value that does not match fails the activity without retries
    with :class:`~durable_workflow.errors.TypedValueError`. An annotation
    outside this list raises ``TypeError`` here, when the activity is
    declared. Untyped activities keep receiving plain values.
    """

    def wrap(fn: Callable[..., Any]) -> Callable[..., Any]:
        if typed:
            from ._typed_values import typed_callable

            fn = typed_callable(fn)
        fn.__activity_name__ = name  # type: ignore[attr-defined]
        _REGISTRY[name] = fn
        return fn

    return wrap


def registry() -> dict[str, Callable[..., Any]]:
    """Return a copy of activity callables registered in this process."""
    return dict(_REGISTRY)
