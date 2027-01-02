"""Typed worker-held session leases for activity routing."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from ._activity_lease import _transient
from .errors import ServerError

if TYPE_CHECKING:
    from .client import Client

log = logging.getLogger("durable_workflow.worker")


@dataclass(frozen=True)
class WorkerSessionOptions:
    session_id: str
    queue: str | None = None
    requirements: tuple[str, ...] = ()
    lease_seconds: int = 120
    ttl_seconds: int = 1800
    max_concurrent_activities: int = 1
    create_if_missing: bool = True
    allow_reacquire_after_failure: bool = True

    def __post_init__(self) -> None:
        session_id = self.session_id.strip()
        if not session_id:
            raise ValueError("worker session id must be a non-empty string")
        object.__setattr__(self, "session_id", session_id)
        if self.queue is not None and not self.queue.strip():
            raise ValueError("worker session queue must be a non-empty string when provided")
        for name in ("lease_seconds", "ttl_seconds", "max_concurrent_activities"):
            if getattr(self, name) < 1:
                raise ValueError(f"worker session {name} must be positive")
        requirements = tuple(dict.fromkeys(requirement.strip() for requirement in self.requirements))
        if any(not requirement for requirement in requirements):
            raise ValueError("worker session requirements must be non-empty strings")
        object.__setattr__(self, "requirements", requirements)

    def to_wire(self) -> dict[str, Any]:
        wire: dict[str, Any] = {
            "session_id": self.session_id,
            "requirements": list(self.requirements),
            "lease_seconds": self.lease_seconds,
            "ttl_seconds": self.ttl_seconds,
            "max_concurrent_activities": self.max_concurrent_activities,
            "create_if_missing": self.create_if_missing,
            "allow_reacquire_after_failure": self.allow_reacquire_after_failure,
        }
        if self.queue is not None:
            wire["queue"] = self.queue
        return wire

    @classmethod
    def from_wire(cls, wire: dict[str, Any]) -> WorkerSessionOptions:
        return cls(
            session_id=wire["session_id"],
            queue=wire.get("queue"),
            requirements=tuple(wire.get("requirements") or ()),
            lease_seconds=wire.get("lease_seconds", 120),
            ttl_seconds=wire.get("ttl_seconds", 1800),
            max_concurrent_activities=wire.get("max_concurrent_activities", 1),
            create_if_missing=wire.get("create_if_missing", True),
            allow_reacquire_after_failure=wire.get("allow_reacquire_after_failure", True),
        )


class WorkerSession:
    """A lease owned by one registered worker; state must be rebuilt after holder loss."""

    def __init__(self, client: Client, worker_id: str, options: WorkerSessionOptions) -> None:
        self.client = client
        self.worker_id = worker_id
        self.options = options
        self._active = False
        self._close_response: dict[str, Any] | None = None
        self._lock = asyncio.Lock()
        # Each workflow that has used the session, with the task and the attempt of its latest activity there.
        self._workflows: dict[str, tuple[str, str]] = {}
        self._keeper: asyncio.Task[None] | None = None

    @property
    def active(self) -> bool:
        return self._active

    async def create(self) -> dict[str, Any]:
        async with self._lock:
            response = await self.client.create_worker_session(self.worker_id, self.options)
            self._active = True
            self._close_response = None
            return response

    async def renew(self, lease_seconds: int | None = None) -> dict[str, Any]:
        async with self._lock:
            if not self._active:
                raise RuntimeError("a closed or uncreated worker session cannot be renewed")
            requested_lease = self.options.lease_seconds if lease_seconds is None else lease_seconds
            return await self.client.renew_worker_session(
                self.worker_id, self.options.session_id, requested_lease
            )

    async def close(self, reason: str = "closed_by_activity") -> dict[str, Any]:
        """End the session for good. With the reason ``worker_shutdown``, another worker may take it over."""
        async with self._lock:
            if self._close_response is not None:
                return self._close_response
            response = await self.client.close_worker_session(self.worker_id, self.options.session_id, reason)
            self._active = False
            self._close_response = response
            return response

    def activity_options(self) -> dict[str, Any]:
        return {"worker_session": self.options.to_wire()}

    def rebuild_required_after_holder_loss(self) -> bool:
        return True

    def _track_leased_task(self, task: Mapping[str, Any]) -> None:
        self._active = True
        self._close_response = None
        workflow, attempt = task.get("workflow_id"), task.get("activity_attempt_id")
        if isinstance(workflow, str) and isinstance(attempt, str):
            self._workflows[workflow] = (task["task_id"], attempt)
            if self._keeper is None or self._keeper.done():
                self._keeper = asyncio.create_task(self._keep())

    async def _keep(self) -> None:
        """Renew the lease while a workflow that has used the session is open, also between its activities.

        A request without an answer is repeated. Only the Server says that the session is over.
        """
        period = max(0.25, (self.options.lease_seconds - 1) / 2)  # The Server cuts the end of a lease to whole seconds.
        pause = period
        while self._active:
            await asyncio.sleep(pause)
            pause = min(period, 1.0)
            try:
                if not await self._is_used() or not self._active:
                    break
                await self.renew()
                pause = period
            except Exception as error:
                if not _transient(error):
                    reason = error.reason() if isinstance(error, ServerError) else None
                    over = reason in ("session_not_active", "session_not_found")
                    log.log(logging.DEBUG if over else logging.WARNING, "worker %s no longer holds session %s: %s",
                            self.worker_id, self.options.session_id, error)
                    break
                log.debug("worker session %s was not renewed yet: %s", self.options.session_id, error)
        self._active = False

    async def _is_used(self) -> bool:
        """Whether a workflow that has used the session is still open."""
        for workflow, activity in list(self._workflows.items()):
            if not await self._has_ended(*activity):
                return True
            if self._workflows.get(workflow) == activity:
                del self._workflows[workflow]
        return bool(self._workflows)

    async def _has_ended(self, task_id: str, attempt_id: str) -> bool:
        """Whether the workflow of this activity has ended, or the Server doesn't know the activity any more."""
        try:
            status = await self.client.activity_task_status(
                task_id=task_id, activity_attempt_id=attempt_id, lease_owner=self.worker_id,
            )
        except Exception as error:
            return isinstance(error, ServerError) and error.status == 404
        return status.get("run_closed_at") is not None and status.get("run_closed_reason") != "continued"

    @property
    def _over(self) -> bool:
        return self._keeper is not None and not self._active

    def _stop_keeping(self) -> None:
        if self._keeper is not None:
            self._keeper.cancel()
