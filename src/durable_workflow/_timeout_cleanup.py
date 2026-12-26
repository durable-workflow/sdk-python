"""How a run says that its cleanup went well, and the cleanup before a timeout (server#1201, workflow#863).

A worker that delivers cooperative cancellation advertises ``timeout_cleanup``
version 1, so the Server admits starts that reserve cleanup time on its queue.
When the engine's timeout request reaches workflow code, at a step of the run
or of a scope, and the workflow lets that exception escape, uncaught or
re-raised, the ``fail_workflow`` command carries
``failure.interruption: "timeout_cleanup"``.
The Server then records the cleanup as completed, and the run still closes as
timed out. Any other failure, including one that wraps the interruption, is an
ordinary failure, which the Server records as failed cleanup. The marker never
starts cleanup; the Server accepts it only while the run's own engine timeout
request is active.

A run that was cancelled does the same with ``"cancellation"`` (server#2195).
The Server takes every other failure in its cleanup for a failed cleanup.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from ._cooperative_cancellation import CancellationRequest
from .cancellation import ScopedCancellationContext
from .errors import WorkflowCancelled

CAPABILITY = "timeout_cleanup"
INTERRUPTION = "timeout_cleanup"
CANCELLATION = "cancellation"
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


def run_requests(context: ScopedCancellationContext) -> tuple[str, ...]:
    """The requests of runs that led to a scope's cancellation. The lineage has them with the scope ``root``."""
    return tuple(entry.request_id for entry in context.lineage if entry.scope_id == "root")


def run_requests_behind(failure: BaseException, *, delivered: Sequence[BaseException]) -> tuple[str, ...]:
    """The same for the scope's cancellation that ``failure`` is, or names as its cause with ``raise … from``."""
    seen: set[int] = set()
    error: BaseException | None = failure
    while error is not None and id(error) not in seen:
        if (isinstance(error, WorkflowCancelled) and isinstance(error.context, ScopedCancellationContext)
                and any(error is one for one in delivered)):
            return run_requests(error.context)
        seen.add(id(error))
        error = error.__cause__
    return ()


def failure_interruption(
    failure: BaseException, *, delivered: Sequence[BaseException], request: CancellationRequest | None,
) -> str | None:
    """The marker for an interruption that escaped, else ``None``.

    ``request`` is the run's own request. The marker needs the very exception that the
    runtime raised for it (.github#985). One that the application made, or raised from the
    interruption, has none: it can stand for a second error.

    In a scope, the lineage names the run's request with the scope ``root``. A child's lineage
    names its parent's request before that. A scope that the workflow cancelled itself has only
    a request of its own, so a cleanup that gives up on it has no marker.
    """
    if request is None or not isinstance(failure, WorkflowCancelled) or not any(failure is one for one in delivered):
        return None
    context = failure.context
    requests = run_requests(context) if isinstance(context, ScopedCancellationContext) else (failure.request_id,)
    if request.request_id not in requests:
        return None
    return INTERRUPTION if request.context is not None and request.context.is_timeout else CANCELLATION
