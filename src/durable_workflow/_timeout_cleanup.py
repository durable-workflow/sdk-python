"""Worker side of deadline-triggered timeout cleanup (server#1201, workflow#863).

A worker that delivers cooperative cancellation advertises ``timeout_cleanup``
version 1, so the Server admits starts that reserve cleanup time on its queue.
When the engine's timeout request reaches workflow code as
:class:`~durable_workflow.errors.WorkflowTimeoutCleanupRequested` and the
workflow lets that exception escape, uncaught or re-raised, the
``fail_workflow`` command carries ``failure.interruption: "timeout_cleanup"``.
The Server then records the cleanup as completed, and the run still closes as
timed out. Any other failure, including one that wraps the interruption, is an
ordinary failure, which the Server records as failed cleanup. The marker never
starts cleanup; the Server accepts it only while the run's own engine timeout
request is active.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from .cancellation import CancellationContext
from .errors import WorkflowTimeoutCleanupRequested

CAPABILITY = "timeout_cleanup"
INTERRUPTION = "timeout_cleanup"
MINIMUM_PROTOCOL_VERSION = "1.20"
VERSION = 1


MAX_ALLOWANCE_SECONDS = 86_400
"""The longest cleanup allowance native Server accepts, one day."""

REFUSAL = "timeout_cleanup_not_supported"
"""Native's 422 reason when no live worker on the queue advertises timeout cleanup."""


def validate_allowance(
    allowance: object,
    *,
    execution_timeout_seconds: int | None,
    run_timeout_seconds: int | None,
    subject: str = "timeout_cleanup_seconds",
) -> None:
    """Apply native Server's start rule for a cleanup allowance (sdk-python#599).

    ``None`` asks for no allowance. Otherwise it is a whole number of seconds
    from 1 to :data:`MAX_ALLOWANCE_SECONDS`, the start must set an execution or
    run timeout to reserve the time from, and it must be shorter than each
    timeout that is set (Native 3.71.0 ``timeout_cleanup::admission_error``).
    Raises :class:`ValueError` before anything is sent.
    """
    if allowance is None:
        return
    if isinstance(allowance, bool) or not isinstance(allowance, int) or not 1 <= allowance <= MAX_ALLOWANCE_SECONDS:
        raise ValueError(
            f"{subject} must be a whole number of seconds from 1 to {MAX_ALLOWANCE_SECONDS}, got {allowance!r}"
        )
    if execution_timeout_seconds is None and run_timeout_seconds is None:
        raise ValueError(f"{subject} needs an execution or run timeout to reserve time from")
    for kind, timeout in (("execution", execution_timeout_seconds), ("run", run_timeout_seconds)):
        if isinstance(timeout, int) and not isinstance(timeout, bool) and allowance >= timeout:
            raise ValueError(
                f"{subject} ({allowance}s) must be shorter than the {kind} timeout ({timeout}s)"
            )


def manifest_entry() -> dict[str, Any]:
    """The registration ``capability_manifest`` entry native Server admits."""
    return {"supported": True, "minimum_protocol_version": MINIMUM_PROTOCOL_VERSION, "version": VERSION}


def failure_interruption(
    failure: BaseException, *, delivered: Sequence[BaseException], run_id: str,
) -> str | None:
    """The portable marker for an escaped timeout interruption, else ``None``.

    Only the exception object the runtime raised for this run's root request
    with ``cause: "timeout"`` qualifies. An exception the application
    constructs, a different exception raised from or wrapping the delivered
    one, an ordinary or explicit ``cause: "cancellation"`` request and a
    descendant or scoped request are not marked. The type alone never decides.
    """
    if not isinstance(failure, WorkflowTimeoutCleanupRequested):
        return None
    if not any(failure is candidate for candidate in delivered):
        return None
    context = failure.context
    if (
        not isinstance(context, CancellationContext)
        or not context.is_timeout
        or context.scope_origin is not None
        or failure.request_id is None
        or failure.request_id != context.request_id
        or context.request_id != context.root_request_id
        or context.parent_request_id is not None
        or not run_id
        or context.root_workflow_run_id != run_id
    ):
        return None
    return INTERRUPTION
