"""The condition wait resolution clock (server#1424, .github#525).

A capable workflow lease may mark a root condition wait with
``task_start_v1``. A signal- or update-resumed task then offers the instant
the Server fixed when it created the task, bound to one physical wait. The
task that first runs past a satisfied marked wait confirms it, whatever
resumed it and even with no new commands. The Server records the bound
object on ``ConditionWaitSatisfied``, or no clock when none is bound.
``now()`` reads it after the wait on the first execution and on every
replay; an absent clock keeps the prior value.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

CAPABILITY = "condition_wait_resolution_clock"
CLOCK = "condition_wait_resolution_clock"
AUTHORING = "condition_wait_resolution_clock_authoring"
WAIT_ID = "condition_wait_resolution_clock_wait_id"
POLICY_FIELD = "condition_wait_resolution_clock_policy"
POLICY = "task_start_v1"
# Worker-local: the wait this claim already confirmed in an earlier replay pass.
CONFIRMED_ON_CLAIM = "_condition_wait_resolution_clock_confirmed"
# Worker-local: run local activities inline because the engine refused to
# prepare one before the claim's confirmation was completed.
INLINE_LOCAL_ACTIVITIES = "_condition_wait_resolution_clock_inline_local_activities"
# Core refuses retained-claim work on a signal task with an open marked wait.
REQUIRES_COMPLETION = "condition_wait_resolution_clock_requires_completion"
SCHEMA = "durable-workflow.condition-wait-resolution-clock/v1"
_CANONICAL = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z", re.ASCII)


def marked(payload: Mapping[str, Any]) -> bool:
    return payload.get(POLICY_FIELD) == POLICY


def instant(value: Any) -> datetime | None:
    """A v1 object's instant, only in its canonical UTC microsecond form."""
    if not isinstance(value, Mapping) or value.get("schema") != SCHEMA:
        return None
    text = value.get("resolved_at")
    if not isinstance(text, str) or _CANONICAL.fullmatch(text) is None:
        return None
    try:
        return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


@dataclass(frozen=True)
class TaskOffer:
    """What one workflow lease allows: authoring, and a candidate bound to one wait."""

    authoring: bool
    wait_id: str | None = None
    resolved_at: datetime | None = None
    confirmed_on_claim: str | None = None

    def candidate(self, wait_id: str) -> datetime | None:
        """The offered instant, only for the physical wait the claim named."""
        return self.resolved_at if self.authoring and self.wait_id == wait_id else None

    def confirms(self, wait_id: str) -> bool:
        """A capable lease confirms the marked wait it first runs past, with or without a candidate."""
        return self.authoring and bool(wait_id)


NO_OFFER = TaskOffer(authoring=False)


def offer(task: Mapping[str, Any] | None) -> TaskOffer:
    """Read a workflow task's lease fields. Anything unproved offers nothing."""
    if not isinstance(task, Mapping) or task.get(AUTHORING) is not True:
        return NO_OFFER
    wait_id = task.get(WAIT_ID)
    resolved_at = instant(task.get(CLOCK))
    bound = isinstance(wait_id, str) and 0 < len(wait_id) <= 191 and resolved_at is not None
    confirmed = task.get(CONFIRMED_ON_CLAIM)
    return TaskOffer(
        authoring=True,
        wait_id=wait_id if bound else None,
        resolved_at=resolved_at if bound else None,
        confirmed_on_claim=confirmed if isinstance(confirmed, str) and confirmed else None,
    )


def authorable(command: Any) -> bool:
    """Server accepts the policy only on a root, ungrouped wait with an occurrence ID."""
    occurrence = getattr(command, "condition_wait_occurrence_id", None)
    return (
        isinstance(occurrence, str) and bool(occurrence.strip())
        and getattr(command, "_cancellation_scope_id", "root") == "root"
        and not getattr(command, "_parallel_group_path", None)
    )


def recorded(events: Sequence[Mapping[str, Any]], wait_id: Any) -> datetime | None:
    """When this wait ended, as its ``ConditionWaitSatisfied`` names it."""
    for event in events:
        payload = event.get("payload")
        if (event.get("event_type") or event.get("type")) == "ConditionWaitSatisfied" and isinstance(
            payload, Mapping,
        ) and payload.get("condition_wait_id") == wait_id:
            return instant(payload.get(CLOCK))
    return None
