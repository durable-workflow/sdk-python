"""Provisional activity delivery (``activity_delivery_release_v1``).

Native can split handing an activity to a worker from starting its attempt
(server contract ``activity-delivery-admission.md``). A worker that lists
``activity_delivery_release_v1`` at registration, and whose registration
reply confirms it, receives ordinary activity polls with
``task.admission_required: true``: the activity is only reserved for it.
Before anything else uses the task, the worker either admits the delivery,
which records ``ActivityStarted`` and starts the attempt's clocks, or, when it
is draining, releases it back to the queue without a failure or retry. A
reservation that is neither admitted nor released expires and returns to the
queue the same way.

Polls without the negotiated capability, already admitted leases, local
activities, worker-session activities and inline continuation claims keep
their current protocol, so negotiation is safe to do by default.
"""
from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

CAPABILITY = "activity_delivery_release_v1"
CAPABILITY_VERSION = 1

_TOKEN = re.compile(r"[a-f0-9]{32}")
# Each admit or release attempt is bounded, and never outlives the reservation.
ADMIT_TIMEOUT_SECONDS = 10.0


def advertised(server_capabilities: Any) -> bool:
    """Whether ``server_capabilities`` advertise version 1 provisional delivery."""
    descriptor = server_capabilities.get(CAPABILITY) if isinstance(server_capabilities, Mapping) else None
    return (
        isinstance(descriptor, Mapping)
        and descriptor.get("supported") is True
        and type(descriptor.get("version")) is int
        and descriptor["version"] == CAPABILITY_VERSION
    )


def discovery_advertised(info: Any) -> bool:
    protocol = info.get("worker_protocol") if isinstance(info, Mapping) else None
    return advertised(protocol.get("server_capabilities") if isinstance(protocol, Mapping) else None)


def confirmed_token(ack: Any, *, worker_id: str, namespace: str, task_queue: str) -> str | None:
    """The token of a registration that negotiated provisional delivery.

    The reply must advertise the version 1 descriptor for this exact
    registration: the same worker, namespace and task queue, with a
    registration token. When the reply echoes the flags, they must list the
    capability. Anything else means the server will not reserve deliveries
    for this registration, and every poll keeps the ordinary protocol.
    """
    if not isinstance(ack, Mapping) or not advertised(ack.get("server_capabilities")):
        return None
    if (
        ack.get("registered") is not True or ack.get("worker_id") != worker_id
        or ack.get("namespace", namespace) != namespace or ack.get("task_queue", task_queue) != task_queue
    ):
        return None
    flags = ack.get("capabilities")
    if isinstance(flags, list) and CAPABILITY not in flags:
        return None
    token = ack.get("registration_token")
    return token if isinstance(token, str) and _TOKEN.fullmatch(token) else None


def required(answer: Any) -> bool:
    """Whether an activity poll answer carries a reserved, unadmitted delivery."""
    task = answer.get("task") if isinstance(answer, Mapping) else None
    return isinstance(task, Mapping) and task.get("admission_required") is True


class InvalidDelivery(ValueError):
    """A provisional delivery or its acknowledgement is malformed."""


def _instant(value: Any) -> datetime:
    if not isinstance(value, str):
        raise InvalidDelivery("missing timestamp")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise InvalidDelivery("invalid timestamp") from error
    if parsed.tzinfo is None:
        raise InvalidDelivery("timestamp without a zone")
    return parsed.astimezone(timezone.utc)


def wire_time(value: datetime) -> str:
    """UTC with six fractional digits, the form activity lease clocks read."""
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


@dataclass(frozen=True)
class Delivery:
    """The fence of one reserved delivery, read from the poll answer."""

    task_id: str
    attempt_id: str
    lease_owner: str
    attempt_number: int
    reserved_until: datetime
    server_time: datetime | None

    @classmethod
    def from_answer(cls, answer: Mapping[str, Any], owner: str) -> Delivery:
        task = answer["task"]

        def text(field: str) -> str:
            value = task.get(field)
            if not isinstance(value, str) or not value:
                raise InvalidDelivery(f"missing {field}")
            return value

        attempt = task.get("attempt_number")
        if type(attempt) is not int or attempt < 1:
            raise InvalidDelivery("invalid attempt_number")
        if text("lease_owner") != owner:
            raise InvalidDelivery("the delivery is reserved for another worker")
        server_time = answer.get("server_time")
        return cls(
            task_id=text("task_id"), attempt_id=text("activity_attempt_id"), lease_owner=owner,
            attempt_number=attempt, reserved_until=_instant(task.get("lease_expires_at")),
            server_time=_instant(server_time) if server_time is not None else None,
        )

    def seconds_left(self, requested: float, now: float) -> float:
        """Seconds left on the reservation, on the local monotonic clock.

        With the poll's ``server_time`` (stamped after the request was sent),
        the reservation's length is charged from the moment the poll was sent,
        which never overstates it. Without it, the wall clock is compared to
        ``lease_expires_at`` directly.
        """
        if self.server_time is not None:
            length = (self.reserved_until - self.server_time).total_seconds()
            return length - (now - requested)
        return (self.reserved_until - datetime.now(timezone.utc)).total_seconds()

    def body(self, token: str) -> dict[str, str]:
        return {"activity_attempt_id": self.attempt_id, "lease_owner": self.lease_owner,
                "registration_token": token}

    def acknowledged(self, receipt: Any, outcome: str) -> bool:
        return (
            isinstance(receipt, Mapping) and receipt.get("outcome") == outcome
            and receipt.get("task_id") == self.task_id
            and receipt.get("activity_attempt_id") == self.attempt_id
            and receipt.get("lease_owner") == self.lease_owner
        )

    def grant(self, receipt: Mapping[str, Any]) -> tuple[str, dict[str, Any]]:
        """The admitted lease expiry and deadlines, checked against the fence."""
        if receipt.get("attempt_number") != self.attempt_number:
            raise InvalidDelivery("admission changed the attempt number")
        expires = receipt.get("lease_expires_at")
        _instant(expires)
        deadlines = receipt.get("deadlines")
        if not isinstance(deadlines, dict):
            raise InvalidDelivery("admission carried no deadlines")
        return str(expires), deadlines

    def lease_reference(self, task: Mapping[str, Any], deadlines: Mapping[str, Any]) -> str | None:
        """The server time the admitted lease's clock is measured from.

        The activity lease authority charges a grant from the poll's send
        time against a server time no later than the grant, and every later
        renewal must carry a server time no earlier than it. The poll's
        ``server_time`` meets both: it was stamped before admission. An
        admitted heartbeat deadline is the admission instant plus the
        recorded heartbeat interval, and the authority refuses a deadline
        more than one interval after its reference, so with a heartbeat the
        reference is that admission instant.
        """
        reference = self.server_time
        heartbeat = deadlines.get("heartbeat")
        policy = task.get("retry_policy")
        interval = policy.get("heartbeat_timeout") if isinstance(policy, Mapping) else None
        if heartbeat is not None and type(interval) is int and interval > 0:
            admitted = _instant(heartbeat) - timedelta(seconds=interval)
            reference = admitted if reference is None else max(reference, admitted)
        return wire_time(reference) if reference is not None else None
