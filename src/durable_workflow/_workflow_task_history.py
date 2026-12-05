"""Assemble a protocol 1.24 workflow claim's pinned history and turn streams."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

TURN_PROTOCOL = "1.24"
TURN_CAPABILITIES = ("workflow_task_turns", "staged_workflow_patches")


def supports_staged_turns(capabilities: Any) -> bool:
    return isinstance(capabilities, Mapping) and all(
        isinstance(entry := capabilities.get(name), Mapping)
        and entry.get("supported") is True
        and entry.get("minimum_protocol_version") == TURN_PROTOCOL
        for name in TURN_CAPABILITIES
    )

_PENDING_INPUT_TYPES = frozenset({
    "TimerFired", "ActivityCompleted", "ActivityFailed", "ActivityTimedOut", "SignalReceived",
})


@dataclass(frozen=True)
class WorkflowTaskTurn:
    turn_sequence: int
    history_start_sequence: int
    history_end_sequence: int | None


@dataclass(frozen=True)
class WorkflowTaskInput:
    history_sequence: int
    turn_sequence: int


@dataclass(frozen=True)
class TrackedWorkflowTaskHistory:
    """One workflow attempt's events, logical turns, and input applications."""

    task_id: str
    workflow_task_attempt: int
    last_history_sequence: int
    current_turn: WorkflowTaskTurn
    events: tuple[dict[str, Any], ...]
    turns: tuple[WorkflowTaskTurn, ...]
    applications: tuple[WorkflowTaskInput, ...]
    pending_input: WorkflowTaskInput | None


def _sequence(value: Any, field: str, minimum: int) -> int:
    if type(value) is not int or value < minimum:
        raise ValueError(f"Tracked workflow history {field} must be an integer at least {minimum}")
    return value


def _turn(record: Any) -> WorkflowTaskTurn:
    if not isinstance(record, Mapping) or "history_end_sequence" not in record:
        raise ValueError("Tracked workflow history requires a turn record with an end sequence")
    end = record["history_end_sequence"]
    return WorkflowTaskTurn(
        _sequence(record.get("turn_sequence"), "turn_sequence", 1),
        _sequence(record.get("history_start_sequence"), "history_start_sequence", 0),
        _sequence(end, "history_end_sequence", 0) if end is not None else None,
    )


def _application(record: Any) -> WorkflowTaskInput:
    if not isinstance(record, Mapping):
        raise ValueError("Tracked workflow history requires an input application record")
    return WorkflowTaskInput(
        _sequence(record.get("history_sequence"), "history_sequence", 1),
        _sequence(record.get("turn_sequence"), "turn_sequence", 1),
    )


def _page_identity(page: Any) -> tuple[str, int, int]:
    if not isinstance(page, Mapping) or not isinstance(page.get("task_id"), str) or not page["task_id"]:
        raise ValueError("Tracked workflow history requires a task ID on each page")
    return (
        page["task_id"],
        _sequence(page.get("workflow_task_attempt"), "workflow_task_attempt", 1),
        _sequence(page.get("last_history_sequence"), "last_history_sequence", 0),
    )


def _rows(page: Mapping[str, Any], field: str) -> list[dict[str, Any]]:
    rows = page.get(field)
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError(f"Tracked workflow history page requires a list of {field}")
    return rows


def _check_snapshot(
    events: Sequence[dict[str, Any]], turns: Sequence[WorkflowTaskTurn], applications: Sequence[WorkflowTaskInput],
    *, head: int, current: WorkflowTaskTurn, read_only: bool = False,
) -> None:
    if len(events) != head or any(
        not isinstance(event, dict) or type(event.get("sequence")) is not int or event["sequence"] != index
        or not isinstance(event.get("event_type"), str) or not event["event_type"]
        for index, event in enumerate(events, start=1)
    ):
        raise ValueError("Tracked workflow history is not a complete ordered event stream through the snapshot head")
    if not turns or turns[-1] != current or (not read_only and current.history_end_sequence is not None):
        raise ValueError("Tracked workflow history does not end at the claim's open turn")
    previous_end = 0
    for index, turn in enumerate(turns, start=1):
        end = turn.history_end_sequence
        if turn.turn_sequence != index or not previous_end <= turn.history_start_sequence <= head or (
            end is None and index != len(turns)
        ) or (end is not None and not turn.history_start_sequence <= end <= head):
            raise ValueError("Tracked workflow history contains inconsistent turn boundaries")
        if end is not None:
            previous_end = end

    previous_event = 0
    for application in applications:
        if application.turn_sequence > len(turns):
            raise ValueError("Tracked workflow history input names an absent turn")
        end = turns[application.turn_sequence - 1].history_end_sequence
        if not previous_event < application.history_sequence <= (head if end is None else end):
            raise ValueError("Tracked workflow history input is out of order or beyond its applying turn")
        previous_event = application.history_sequence


def read_observation_history(
    claim: Mapping[str, Any], *, task_id: str, attempt: int, events: list[dict[str, Any]],
) -> TrackedWorkflowTaskHistory:
    """Validate an inline query or update-validation snapshot at its committed cutoff."""
    head = _sequence(claim.get("last_history_sequence"), "last_history_sequence", 1)
    turns = tuple(_turn(record) for record in _rows(claim, "workflow_task_turns"))
    applications = tuple(_application(record) for record in _rows(claim, "workflow_task_turn_inputs"))
    if not turns or claim.get("workflow_task_pending_input") is not None:
        raise ValueError("Tracked workflow observation requires committed applications and a turn projection")
    current = turns[-1]
    _check_snapshot(events, turns, applications, head=head, current=current, read_only=True)
    return TrackedWorkflowTaskHistory(task_id, attempt, head, current, tuple(events), turns, applications, None)


def _pending_input(
    pending: WorkflowTaskInput | None, current: WorkflowTaskTurn, events: Sequence[dict[str, Any]],
    applications: Sequence[WorkflowTaskInput], *, refreshed: bool,
) -> WorkflowTaskInput | None:
    if pending is None:
        return None
    if pending.turn_sequence != current.turn_sequence or pending.history_sequence > len(events):
        raise ValueError("Pending workflow input does not belong to the claim's open turn and history")
    event = events[pending.history_sequence - 1]
    if event["event_type"] not in _PENDING_INPUT_TYPES:
        raise ValueError("Pending workflow input must identify the original resume outcome or receipt")
    signal_id = None
    if event["event_type"] == "SignalReceived":
        signal_id = _signal_id(event)
        if signal_id is None:
            raise ValueError("Pending workflow signal must identify the original signal receipt")
    recorded = [
        item for item in applications
        if item.history_sequence == pending.history_sequence or (
            signal_id is not None and _signal_id(events[item.history_sequence - 1]) == signal_id
        )
    ]
    if not recorded:
        return pending
    if refreshed and len(recorded) == 1 and recorded[0].turn_sequence == current.turn_sequence:
        return None
    raise ValueError("Pending workflow input already has a conflicting recorded application")


def _signal_id(event: Mapping[str, Any]) -> str | None:
    payload = event.get("payload")
    if not isinstance(payload, Mapping):
        return None
    kind = event.get("event_type")
    if kind in ("SignalReceived", "SignalApplied"):
        signal_id = payload.get("signal_id")
    elif kind == "ConditionWaitSatisfied":
        signal_id = payload.get("workflow_signal_id")
    else:
        return None
    return signal_id if isinstance(signal_id, str) and signal_id else None


async def read_tracked_history(
    claim: Mapping[str, Any], fetch_page: Callable[[str], Awaitable[Any]], *,
    cached_prefix: Sequence[dict[str, Any]] = (), refresh_page_token: str | None = None,
) -> TrackedWorkflowTaskHistory:
    task_id, attempt, original_head = _page_identity(claim)
    current = _turn(claim.get("workflow_task_turn"))
    if current.history_end_sequence is not None or current.history_start_sequence > original_head:
        raise ValueError("Tracked workflow history requires the claim's original open turn")
    pending_doc = claim.get("workflow_task_pending_input")
    pending = _application(pending_doc) if pending_doc is not None else None
    if pending is not None and pending.history_sequence > original_head:
        raise ValueError("Pending workflow input is beyond the original claim history")

    head = original_head
    events: list[dict[str, Any]] = []
    turns: list[WorkflowTaskTurn] = []
    applications: list[WorkflowTaskInput] = []
    if refresh_page_token is None:
        after = _sequence(claim.get("history_after_sequence", 0), "history_after_sequence", 0)
        if len(cached_prefix) != after or after > head:
            raise ValueError("Tracked workflow history needs its full cached prefix or a refresh token")
        events.extend(cached_prefix)
        events.extend(_rows(claim, "history_events"))
        turns.extend(_turn(record) for record in _rows(claim, "workflow_task_turns"))
        applications.extend(_application(record) for record in _rows(claim, "workflow_task_turn_inputs"))
        token = claim.get("next_history_page_token")
    else:
        if not isinstance(refresh_page_token, str) or not refresh_page_token or cached_prefix:
            raise ValueError("Tracked workflow history refresh requires an opaque token and an empty cached prefix")
        token = refresh_page_token

    seen: set[str] = set()
    while token is not None:
        if not isinstance(token, str) or not token or token in seen:
            raise ValueError("Tracked workflow history pagination did not advance its opaque token")
        page = await fetch_page(token)
        page_id, page_attempt, page_head = _page_identity(page)
        first_refresh = refresh_page_token is not None and not seen
        if page_id != task_id or page_attempt != attempt or (
            page_head < original_head if first_refresh else page_head != head
        ):
            raise ValueError("Tracked workflow history page changed the claim snapshot")
        if first_refresh:
            head = page_head
        seen.add(token)
        page_events = _rows(page, "history_events")
        page_turns = _rows(page, "workflow_task_turns")
        page_inputs = _rows(page, "workflow_task_turn_inputs")
        token = page.get("next_history_page_token")
        if token is not None and not (page_events or page_turns or page_inputs):
            raise ValueError("Tracked workflow history page did not advance any stream")
        events.extend(page_events)
        turns.extend(_turn(record) for record in page_turns)
        applications.extend(_application(record) for record in page_inputs)
        if len(events) > head or len(turns) > current.turn_sequence or len(applications) > head:
            raise ValueError("Tracked workflow history page exceeded the claim snapshot")

    _check_snapshot(events, turns, applications, head=head, current=current)
    pending = _pending_input(pending, current, events, applications, refreshed=refresh_page_token is not None)
    return TrackedWorkflowTaskHistory(
        task_id, attempt, head, current, tuple(events), tuple(turns), tuple(applications), pending,
    )
