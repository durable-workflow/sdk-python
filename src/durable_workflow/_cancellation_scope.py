"""Canonical scope opening proof on the original worker claim.

An opening receipt identifies an authored scope. It does not grant permission
to execute scoped cancellation or change the worker's advertised capabilities.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, TypeGuard

from .errors import ServerError


def scope_identity(value: Any) -> TypeGuard[str]:
    if not isinstance(value, str) or not value.strip():
        return False
    try:
        return len(value.encode("utf-8")) <= 255
    except UnicodeError:
        return False


def _invalid() -> ServerError:
    return ServerError(200, {"reason": "invalid_cancellation_scope_opening"})


def _same(value: Any, expected: Any) -> bool:
    return type(value) is type(expected) and value == expected


_ADMISSIONS = {
    "ActivityScheduled", "TimerScheduled", "ChildWorkflowScheduled", "ConditionWaitOpened", "SignalWaitOpened",
}
_OPERATIONS = _ADMISSIONS | {
    "ActivityStarted", "ActivityCompleted", "ActivityFailed", "ActivityTimedOut", "ActivityCancelled",
    "ActivityRetryScheduled", "TimerFired", "TimerCancelled", "ChildRunStarted", "ChildRunCompleted",
    "ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated", "ConditionWaitSatisfied",
    "ConditionWaitTimedOut", "ConditionWaitCancelled", "SignalWaitReceived", "SignalWaitTimedOut",
    "SignalWaitCancelled",
}


@dataclass(frozen=True)
class CancellationScopeHistory:
    """Original opening tree and immediate operation memberships for replay."""

    openings: dict[int, dict[str, Any]]
    memberships: dict[int, str]

    @classmethod
    def read(cls, history: Sequence[dict[str, Any]], run_id: str) -> CancellationScopeHistory:
        openings: dict[int, dict[str, Any]] = {}
        memberships: dict[int, str] = {}
        scopes: dict[str, int] = {}
        event_ids: set[str] = set()
        last_history_sequence = last_opening = 0
        namespace: str | None = None
        has_scopes = any(event.get("event_type", event.get("type")) == "CancellationScopeOpened" for event in history)
        if has_scopes:
            kinds = [event.get("event_type", event.get("type")) for event in history[:2]]
            if not kinds or not (kinds[0] == "WorkflowStarted" or kinds == ["StartAccepted", "WorkflowStarted"]):
                raise ValueError("invalid_cancellation_scope_history: missing original workflow start")
        for event in history:
            kind = event.get("event_type", event.get("type"))
            payload = event.get("payload")
            if has_scopes:
                event_id, event_sequence = event.get("id"), event.get("sequence")
                incoming_namespace = event.get("namespace")
                if (
                    not scope_identity(event_id) or event_id in event_ids
                    or type(event_sequence) is not int or event_sequence <= last_history_sequence
                    or not scope_identity(incoming_namespace)
                    or (namespace is not None and namespace != incoming_namespace)
                    or not isinstance(payload, dict) or not isinstance(kind, str) or not kind
                ):
                    raise ValueError(
                        "invalid_cancellation_scope_history: changed canonical identity, order or namespace",
                    )
                event_ids.add(event_id)
                last_history_sequence = event_sequence
                namespace = incoming_namespace
            if not isinstance(payload, dict):
                payload = {}
            sequence = payload.get("sequence")
            if kind == "CancellationScopeOpened":
                scope_id, parent = payload.get("scope_id"), payload.get("parent_scope_id")
                if (
                    payload.get("schema") != "durable-workflow.cancellation-scope/v1"
                    or not run_id or payload.get("workflow_run_id") != run_id
                    or type(sequence) is not int or sequence <= last_opening or sequence > (1 << 63) - 1
                    or sequence in memberships
                    or not scope_identity(scope_id) or scope_id == "root" or scope_id in scopes
                    or not scope_identity(parent) or (parent != "root" and parent not in scopes)
                    or type(payload.get("shield_parent")) is not bool
                ):
                    raise ValueError("invalid_cancellation_scope_history: invalid canonical opening tree")
                last_opening = sequence
                scopes[scope_id] = sequence
                openings[sequence] = {
                    "scope_id": scope_id, "parent_scope_id": parent, "shield_parent": payload["shield_parent"],
                }
                continue
            if kind not in _OPERATIONS:
                continue
            membership: str | None = None
            for snapshot in (payload, *(payload.get(name) for name in ("activity", "timer", "child_workflow"))):
                if not isinstance(snapshot, dict) or "cancellation_scope_id" not in snapshot:
                    continue
                incoming = snapshot["cancellation_scope_id"]
                if not scope_identity(incoming) or (membership is not None and membership != incoming):
                    raise ValueError("invalid_cancellation_scope_history: contradictory operation membership")
                membership = incoming
            if membership is None and kind not in _ADMISSIONS:
                continue
            membership = membership or "root"
            if membership != "root" and (
                type(sequence) is not int or sequence < 1 or membership not in scopes or scopes[membership] >= sequence
            ):
                raise ValueError("invalid_cancellation_scope_history: scope must precede original operation admission")
            if type(sequence) is not int or sequence < 1:
                continue
            if sequence in openings or (sequence in memberships and memberships[sequence] != membership):
                raise ValueError("cancellation_scope_membership_changed: operation changed its original scope")
            memberships[sequence] = membership
        return cls(openings, memberships)


@dataclass(frozen=True)
class CancellationScopeOpenReceipt:
    scope_id: str
    history_event_id: str
    sequence: int
    parent_scope_id: str
    shield_parent: bool
    duplicate: bool
    history: tuple[dict[str, Any], ...]

    @staticmethod
    def acknowledge(receipt: Any, expected: Mapping[str, Any]) -> str:
        if not isinstance(receipt, dict) or any(
            not _same(receipt.get(key), value)
            for key, value in expected.items() if key != "namespace"
        ):
            raise _invalid()
        if (
            receipt.get("opened") is not True
            or type(receipt.get("duplicate")) is not bool
            or receipt.get("claim_released") is not False
            or receipt.get("created_task_ids") != []
            or "reason" not in receipt or receipt["reason"] is not None
            or not scope_identity(receipt.get("scope_id")) or receipt["scope_id"] == "root"
            or not scope_identity(receipt.get("history_event_id"))
            or not isinstance(receipt.get("history_refresh_page_token"), str)
            or not receipt["history_refresh_page_token"].strip()
        ):
            raise _invalid()
        return str(receipt["history_refresh_page_token"])

    @classmethod
    def from_history(
        cls, receipt: dict[str, Any], history: Sequence[dict[str, Any]], expected: Mapping[str, Any],
    ) -> CancellationScopeOpenReceipt:
        cls.acknowledge(receipt, expected)
        try:
            cls_history = CancellationScopeHistory.read(history, expected["workflow_run_id"])
        except ValueError as error:
            raise _invalid() from error
        if cls_history.openings.get(expected["sequence"], {}).get("scope_id") != receipt["scope_id"]:
            raise _invalid()
        kinds = [event.get("event_type", event.get("type")) for event in history[:2]]
        if not kinds or not (kinds[0] == "WorkflowStarted" or kinds == ["StartAccepted", "WorkflowStarted"]):
            raise _invalid()
        event_ids: set[str] = set()
        scopes: set[str] = set()
        last_history_sequence = last_scope_sequence = 0
        matching: dict[str, Any] | None = None
        for event in history:
            payload = event.get("payload")
            kind = event.get("event_type", event.get("type"))
            event_id = event.get("id")
            event_sequence = event.get("sequence")
            if (
                not scope_identity(event_id) or event_id in event_ids
                or type(event_sequence) is not int or event_sequence <= last_history_sequence
                or event.get("namespace") != expected["namespace"]
                or not isinstance(kind, str) or not kind.strip()
                or not isinstance(payload, dict)
            ):
                raise _invalid()
            event_ids.add(event_id)
            last_history_sequence = event_sequence
            if kind != "CancellationScopeOpened":
                continue
            scope_id = payload.get("scope_id")
            parent = payload.get("parent_scope_id")
            sequence = payload.get("sequence")
            if (
                payload.get("schema") != "durable-workflow.cancellation-scope/v1"
                or payload.get("workflow_run_id") != expected["workflow_run_id"]
                or not scope_identity(scope_id) or scope_id == "root" or scope_id in scopes
                or not scope_identity(parent) or (parent != "root" and parent not in scopes)
                or type(payload.get("shield_parent")) is not bool
                or type(sequence) is not int or sequence <= last_scope_sequence
            ):
                raise _invalid()
            scopes.add(scope_id)
            last_scope_sequence = sequence
            if event_id == receipt["history_event_id"]:
                if any(not _same(payload.get(key), receipt[key]) for key in (
                    "scope_id", "sequence", "parent_scope_id", "shield_parent",
                )):
                    raise _invalid()
                matching = payload
        if matching is None:
            raise _invalid()
        return cls(
            matching["scope_id"], receipt["history_event_id"], matching["sequence"],
            matching["parent_scope_id"], matching["shield_parent"], receipt["duplicate"], tuple(history),
        )


CAPABILITY = "cancellation_scopes"
REQUEST_COMMAND = "request_scope_cancellation"
_ROUTES = frozenset({"open", "checkpoint", "prepare", "deliver"})


@dataclass(frozen=True)
class CancellationScopeCapability:
    """The Server's advertised ``cancellation_scopes`` version 1 contract."""

    member_kinds: frozenset[str]
    activity_cancellation_policies: frozenset[str]
    child_cancellation_policies: frozenset[str]
    #: The boundary kinds scope delivery accepts. A Server that lists none
    #: accepts every kind but ``selection_handle`` (Native 3.63.0).
    delivery_call_kinds: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        if not self.delivery_call_kinds:
            object.__setattr__(self, "delivery_call_kinds", DEFAULT_DELIVERY_CALL_KINDS)


#: The boundary kinds a Server without ``delivery_call_kinds`` delivers at.
DEFAULT_DELIVERY_CALL_KINDS = frozenset({
    "activity", "local_activity", "timer", "condition", "signal", "child", "parallel",
})

#: What version 1 lists. Unit tests that enable scopes without discovery use it.
CAPABILITY_V1 = CancellationScopeCapability(
    frozenset({"activity", "timer", "child_workflow"}),
    frozenset({"try_cancel", "wait_cancellation_completed"}),
    frozenset({"try_cancel", "wait_cancellation_completed", "abandon"}),
)

#: What Native 3.63.0 and later list: waits join a scope, and a selection
#: handle is a delivery boundary (Server #1808).
CAPABILITY_V1_WAITS = CancellationScopeCapability(
    CAPABILITY_V1.member_kinds | {"local_activity", "signal_wait", "condition_wait"},
    CAPABILITY_V1.activity_cancellation_policies,
    CAPABILITY_V1.child_cancellation_policies,
    DEFAULT_DELIVERY_CALL_KINDS | {"selection_handle"},
)

#: What Native 3.67.0 and later list: a scoped activity may also use
#: ``abandon`` (Server #1808).
CAPABILITY_V1_ABANDON = CancellationScopeCapability(
    CAPABILITY_V1_WAITS.member_kinds,
    CAPABILITY_V1_WAITS.activity_cancellation_policies | {"abandon"},
    CAPABILITY_V1_WAITS.child_cancellation_policies,
    CAPABILITY_V1_WAITS.delivery_call_kinds,
)


def _strings(value: Any) -> frozenset[str] | None:
    if not isinstance(value, list) or any(not isinstance(item, str) or not item for item in value):
        return None
    return frozenset(value)


def read_capability(server_capabilities: Any) -> CancellationScopeCapability | None:
    """Read ``server_capabilities.cancellation_scopes``; ``None`` unless it is a usable version 1."""
    if not isinstance(server_capabilities, Mapping):
        return None
    block = server_capabilities.get(CAPABILITY)
    if not isinstance(block, Mapping) or block.get("supported") is not True:
        return None
    version = block.get("version")
    if type(version) is not int or version != 1:
        return None
    commands = server_capabilities.get("supported_workflow_task_commands")
    if isinstance(commands, list) and REQUEST_COMMAND not in commands:
        return None
    routes = _strings(block.get("routes"))
    kinds = _strings(block.get("member_kinds"))
    activity_policies = _strings(block.get("activity_cancellation_policies"))
    child_policies = _strings(block.get("child_cancellation_policies"))
    delivery_kinds = (
        _strings(block.get("delivery_call_kinds")) if "delivery_call_kinds" in block
        else DEFAULT_DELIVERY_CALL_KINDS
    )
    if (
        block.get("minimum_protocol_version") != "1.20"
        or block.get("worker_capability") != "cooperative_cancellation"
        or block.get("request_command") != REQUEST_COMMAND
        or routes is None or not routes >= _ROUTES
        or kinds is None or activity_policies is None or child_policies is None
        or delivery_kinds is None or not delivery_kinds
    ):
        return None
    return CancellationScopeCapability(kinds, activity_policies, child_policies, delivery_kinds)


def offline_capability(history: Sequence[Mapping[str, Any]]) -> CancellationScopeCapability:
    """The capability offline replay checks new scoped calls against.

    A history that records a scoped condition or signal wait, or a scope
    delivery at a wait or a selection handle, came from a Server that lists
    waits as members (Native 3.63.0 and later). One that records a scoped
    activity under ``abandon`` came from a Server that also lists that policy
    (Native 3.67.0 and later). Any other history replays under version 1's
    first lists.
    """
    capability = CAPABILITY_V1
    for event in history:
        kind = event.get("event_type", event.get("type"))
        payload = event.get("payload")
        if not isinstance(payload, Mapping):
            continue
        if kind == "ActivityScheduled" and scoped_abandon_activity(payload):
            return CAPABILITY_V1_ABANDON
        if kind in {"SignalWaitOpened", "ConditionWaitOpened"} and payload.get(
            "cancellation_scope_id", "root",
        ) != "root":
            capability = CAPABILITY_V1_WAITS
        if kind in {"CancellationScopeDeliveryPrepared", "CancellationScopeDelivered"} and payload.get(
            "call_kind",
        ) in {"signal", "condition", "selection_handle"}:
            capability = CAPABILITY_V1_WAITS
    return capability


def scoped_abandon_activity(payload: Mapping[str, Any]) -> bool:
    """Whether an ``ActivityScheduled`` payload records a scoped activity under ``abandon``."""
    activity = payload.get("activity")
    if not isinstance(activity, Mapping):
        return False
    scope_id = payload.get("cancellation_scope_id", activity.get("cancellation_scope_id", "root"))
    return scope_id != "root" and activity.get("cancellation_policy") == "abandon"


_MEMBER_CLOSES = {
    "ActivityCompleted", "ActivityFailed", "ActivityTimedOut", "ActivityCancelled",
    "TimerFired", "TimerCancelled",
    "ChildRunCompleted", "ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated",
    "ConditionWaitSatisfied", "ConditionWaitTimedOut", "ConditionWaitCancelled",
    "SignalWaitReceived", "SignalWaitTimedOut", "SignalWaitCancelled",
}


def waited_scope(history: Sequence[dict[str, Any]], run_id: str) -> str | None:
    """The scope of the operation the run is waiting on (sdk-python#548).

    That is the immediate scope of the run's latest activity, timer, child
    workflow or wait that has not closed. ``None`` when it runs in root, when
    nothing is open, or when the run opened no scope.
    """
    open_sequences: set[int] = set()
    for event in history:
        kind = event.get("event_type", event.get("type"))
        payload = event.get("payload")
        sequence = payload.get("sequence") if isinstance(payload, dict) else None
        if type(sequence) is not int:
            continue
        if kind in _ADMISSIONS:
            open_sequences.add(sequence)
        elif kind in _MEMBER_CLOSES:
            open_sequences.discard(sequence)
    if not open_sequences:
        return None
    scope_id = CancellationScopeHistory.read(history, run_id).memberships.get(max(open_sequences), "root")
    return None if scope_id == "root" else scope_id


def opened_scopes(history: Sequence[dict[str, Any]], run_id: str) -> frozenset[str]:
    """The identities of the scopes this run opened."""
    openings = CancellationScopeHistory.read(history, run_id).openings
    return frozenset(opening["scope_id"] for opening in openings.values())


def update_scope_requests(history: Sequence[dict[str, Any]]) -> dict[int, tuple[str, str]]:
    """Scope requests that update handlers made, as ``{sequence: (update_id, scope_id)}``.

    Native records an update handler's ``request_scope_cancellation`` in the
    completion that carries the update's outcome (sdk-python#548), so its
    ``ScopeCancellationRequested`` shares a ``workflow_task_id`` with that
    update's ``UpdateApplied`` or ``UpdateCompleted``. Workflow code never
    authors these requests: replay leaves them out of its recorded steps, and
    its authored sequence skips them.
    """
    updates: dict[str, str] = {}
    for event in history:
        kind = event.get("event_type", event.get("type"))
        task_id = event.get("workflow_task_id")
        payload = event.get("payload")
        update_id = payload.get("update_id") if isinstance(payload, dict) else None
        if (kind in {"UpdateApplied", "UpdateCompleted"} and isinstance(task_id, str) and task_id
                and isinstance(update_id, str) and update_id):
            updates.setdefault(task_id, update_id)
    requests: dict[int, tuple[str, str]] = {}
    for event in history:
        task_id = event.get("workflow_task_id")
        payload = event.get("payload")
        if (event.get("event_type", event.get("type")) != "ScopeCancellationRequested"
                or not isinstance(task_id, str) or task_id not in updates or not isinstance(payload, dict)):
            continue
        sequence, scope_id = payload.get("sequence"), payload.get("scope_id")
        if type(sequence) is int and sequence > 0 and isinstance(scope_id, str):
            requests[sequence] = (updates[task_id], scope_id)
    return requests
