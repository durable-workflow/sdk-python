"""What sdk-python 2.63 recorded on Server 3.76.0, for the runs that continue on Server 3.77.0.

Delete this module, and the calls to it, in the first release after the one
for Server 3.77.0. It is the only place that knows about these differences:

- A signal that left a race's condition false ended its wait, and the worker
  opened the wait again with the same ``condition_wait_occurrence_id`` and a
  sequence behind the race. Such a wait never ended. It keeps the place of its
  first opening, and its last opening is the open one.
- A condition that was already true when the workflow reached it recorded
  nothing. The next recorded step then belongs to a later call.
- A signal's ``SignalApplied`` carries its ``value``. Its handler ran where
  the signal was received, unless the task that recorded the next step had
  been handed out before.
- An update was applied when its own task ended, directly before its answer.
- The handler of a message that arrived during a race waited with the race's
  condition, and every later one behind it. If another member won, they all
  ran only when a later condition of the workflow ended.
- The end of a race didn't end the wait of a condition that lost. A cancellation
  reached the workflow at that member, where it now waits anew.
- A message of a message stream has no ``SignalApplied``. The run's own
  ``MessageCursorAdvanced`` shows that a worker had it.
- The time at which a condition became true is in
  ``condition_wait_resolution_clock``, or it left the workflow's time as it was.
"""

from __future__ import annotations

import math
import re
from bisect import bisect_right
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from functools import cached_property
from typing import Any

from ._applied_messages import Message

#: Stands in for a row that says nothing about the wait that the workflow wrote.
REOPENED = "ConditionWaitReopened"
MESSAGE_STREAM_SIGNAL = "__durable_workflow_message_stream"
#: After each of these, 2.63 read the whole history again within its task.
READ_AGAIN = {"CancellationScopeOpened", "CancellationScopeDeliveryPrepared", "CancellationScopeDelivered",
              "CooperativeCancellationDelivered"}
_NUMBER = re.compile(r"python:condition-wait:([0-9]+)")
_IDENTITY = ("condition_key", "condition_definition_fingerprint")


class EarlierHistory:
    def __init__(self, events: Sequence[dict[str, Any]], time: Callable[[Any], datetime | None]) -> None:
        #: The history with each condition as one wait. Every row keeps its index.
        self.events = list(events)
        #: The sequences of openings that are no step of the workflow.
        self.skipped: frozenset[int] = frozenset()
        self._newest: dict[str, int] = {}
        self._time = time
        self._join_reopened()
        self._now = next((index for index, event in enumerate(events) if self._recorded_now(index, event)), None)
        self._messages: set[int] = set()
        self._read_again = [index for index, event in enumerate(self.events) if _kind(event) in READ_AGAIN]
        self._held_back = self._lost_races()

    # -- Which side of the upgrade ------------------------------------------

    def _recorded_now(self, index: int, event: Mapping[str, Any]) -> bool:
        """Whether only Server 3.77.0 or a worker for it records this."""
        kind, payload = _kind(event), _payload(event)
        if kind == "SignalApplied":
            return "value" not in payload
        if kind == "ConditionWaitSatisfied":
            return "history_sequence" in payload
        if kind == "ConditionWaitOpened":
            return payload.get("condition_wait_occurrence_id") is None
        if kind == "UpdateAccepted":
            return "ordering_state" not in payload
        return kind == "UpdateApplied" and not self._answered_at_once(index)

    def _answered_at_once(self, index: int) -> bool:
        following = self.events[index + 1] if index + 1 < len(self.events) else {}
        return (_kind(following) == "UpdateCompleted"
                and _payload(following).get("update_id") == _payload(self.events[index]).get("update_id"))

    def _before_the_upgrade(self, index: int) -> bool:
        return self._now is None or index < self._now

    # -- Waits that were opened again ---------------------------------------

    def _join_reopened(self) -> None:
        first: dict[Any, tuple[int, Mapping[str, Any]]] = {}
        sequences: dict[int, int] = {}
        waits: dict[str, str] = {}
        ended: dict[str, int] = {}
        limits: dict[str, int] = {}
        skipped: set[int] = set()
        for index, event in enumerate(self.events):
            kind, payload = _kind(event), _payload(event)
            wait_id, sequence = payload.get("condition_wait_id"), payload.get("sequence")
            occurrence = payload.get("condition_wait_occurrence_id")
            if (kind == "ConditionWaitOpened" and isinstance(wait_id, str) and type(sequence) is int
                    and isinstance(occurrence, str)):
                member = _member(payload)
                opening = first.get((occurrence, member))
                if opening is None or any(opening[1].get(name) != payload.get(name) for name in _IDENTITY):
                    first[occurrence, member] = index, payload
                else:
                    original = opening[1]["condition_wait_id"]
                    if original in ended:
                        self._leave_out(ended.pop(original))
                        if original in limits:
                            # Otherwise the member would look decided by its time limit.
                            self._leave_out(limits.pop(original))
                    if member is None:
                        # A wait on its own stands where it opened last.
                        self._leave_out(opening[0])
                        skipped.add(opening[1]["sequence"])
                        first[occurrence, member] = index, payload
                    else:
                        self._leave_out(index)
                        skipped.add(sequence)
                        sequences[sequence], waits[wait_id] = opening[1]["sequence"], original
                        self._newest[original] = sequence
                        continue
            logical = waits.get(wait_id, wait_id) if isinstance(wait_id, str) else None
            if kind == "ConditionWaitSatisfied" and isinstance(logical, str):
                ended[logical] = index
            if (kind == "TimerCancelled" and payload.get("timer_kind") == "condition_timeout"
                    and isinstance(logical, str)):
                limits[logical] = index
            changed: dict[str, Any] = {"condition_wait_id": logical} if logical != wait_id else {}
            changed.update((name, sequences[value]) for name in ("sequence", "workflow_sequence")
                           if type(value := payload.get(name)) is int and value in sequences)
            if changed:
                self.events[index] = {**event, "payload": {**payload, **changed}}
        self.skipped = frozenset(skipped)

    def _leave_out(self, index: int) -> None:
        self.events[index] = {**self.events[index], "event_type": REOPENED, "payload": {}}

    def open_sequence(self, wait_id: str, sequence: int) -> int:
        """The sequence by which the Server knows an open wait."""
        return self._newest.get(wait_id, sequence)

    def cancelled_at_member(self, base_sequence: int) -> bool:
        """Whether a cancellation reached the workflow while it awaited this member of a finished race."""
        return any(
            _payload(event).get("call_kind") == "selection_handle"
            and _payload(event).get("operation_sequence") == base_sequence for event in self.events
        )

    # -- Conditions that recorded nothing -----------------------------------

    def records(self, opening: Mapping[str, Any], condition: Any) -> bool:
        """Whether a recorded opening is this condition's own wait."""
        if (opening.get("condition_key") or "") != (condition.condition_key or ""):
            return False
        recorded = _number(opening.get("condition_wait_occurrence_id"))
        called = _number(condition.condition_wait_occurrence_id)
        return recorded is None or called is None or recorded <= called

    def left_nothing(self, condition: Any, next_index: int | None, *, closed: bool) -> bool:
        """Whether this condition was already true and recorded no wait."""
        if next_index is None:
            if not closed or self._now is not None:
                return False
        else:
            opening = self.events[next_index]
            if not self._before_the_upgrade(next_index) or (
                _kind(opening) == "ConditionWaitOpened" and self.records(_payload(opening), condition)
            ) or _payload(opening).get("call_kind") == "condition":
                # The last one is a cancellation that the workflow received at a condition.
                return False
        return _holds(condition)

    def decided_member(self, members: Sequence[Any], next_index: int | None, *, closed: bool) -> int | None:
        """The member with which a race went on at once, without recording it."""
        return next((index for index, member in enumerate(members)
                     if hasattr(member, "predicate") and self.left_nothing(member, next_index, closed=closed)), None)

    @staticmethod
    def became_true_at(satisfied: Mapping[str, Any]) -> Any:
        """The recorded time at which a condition became true, or None if the workflow's time stayed."""
        clock = satisfied.get("condition_wait_resolution_clock")
        return clock.get("resolved_at") if isinstance(clock, Mapping) else None

    def went_on_later(self, resumed_by: int) -> bool:
        """Whether the task that recorded the next step went on after this condition, not the one that ended it."""
        event = self.events[resumed_by]
        return _kind(event) == "ConditionWaitSatisfied" and "resolved_at" not in _payload(event)

    # -- When a handler ran -------------------------------------------------

    def place(
        self, messages: list[Message], in_stream: Callable[[Mapping[str, Any]], tuple[str, int]],
    ) -> list[Message]:
        """The messages, each earlier one at the place where 2.63 received it.

        ``in_stream`` reads the name of a stream and the position in it from a received message.
        """
        receipts = {_text(_payload(event), "signal_id"): index for index, event in enumerate(self.events)
                    if _kind(event) == "SignalReceived"}
        # The rows from before the upgrade. The run's cursor counts all messages, a stream's only its own.
        cursors: dict[str, int] = {}
        for event in self.events[:self._now]:
            if _kind(event) == "MessageCursorAdvanced":
                key, position = _text(_payload(event), "stream_key"), _payload(event).get("new_position") or 0
                cursors[key] = max(cursors.get(key, 0), position)
        of_the_run = cursors.get("instance:" + next((
            _text(_payload(event), "workflow_instance_id") for event in self.events if _kind(event) == "WorkflowStarted"
        ), ""), 0)

        def handed_over(message: Mapping[str, Any]) -> bool:
            """Whether 2.63 gave the workflow this message of a stream without a wait, if it called ``receive()``.

            The workflow need not have read it.
            """
            if not cursors:
                return False
            if _message_number(_payload(message)) <= of_the_run:
                return True
            stream, position = in_stream(message)
            return 0 < position <= cursors.get(stream, 0)

        applied: set[str] = set()
        for message in messages:
            if message.kind == "update":
                if self._before_the_upgrade(message.index):
                    self._messages.add(id(message))
                continue
            signal_id = _text(_payload(message.event), "signal_id")
            applied.add(signal_id)
            receipt = receipts[signal_id]
            if "value" in _payload(self.events[message.index]) or (
                handed_over(message.event) if message.name == MESSAGE_STREAM_SIGNAL
                else self._was_seen(receipt)
            ):
                message.index = receipt
                self._messages.add(id(message))
        # A signal that ended a condition's wait can have no SignalApplied.
        ended = {_text(_payload(event), name) for event in self.events if _kind(event) == "ConditionWaitSatisfied"
                 for name in ("workflow_signal_id", "signal_id")}
        for signal_id, receipt in receipts.items():
            payload = _payload(self.events[receipt])
            name = _text(payload, "signal_name")
            if name and signal_id not in applied and self._before_the_upgrade(receipt) and (
                signal_id in ended or type(payload.get("workflow_sequence")) is int
                or name == MESSAGE_STREAM_SIGNAL and handed_over(self.events[receipt])
            ):
                message = Message("signal", name, receipt, self.events[receipt], condition_open=True)
                self._messages.add(id(message))
                messages.append(message)
        return messages

    def _lost_races(self) -> list[tuple[range, int, float]]:
        """Each race's condition that lost: where messages waited with it, its sequence and where they ran."""
        opened: dict[Any, tuple[int, Mapping[str, Any]]] = {}
        lost: list[tuple[range, int, Any]] = []
        for index, event in enumerate(self.events[:self._now]):
            kind, payload = _kind(event), _payload(event)
            if kind == "ConditionWaitOpened" and _member(payload) is not None:
                opened[payload.get("condition_wait_id")] = index, payload
            elif kind == "SelectionResolved":
                for wait_id, (opening, wait) in list(opened.items()):
                    group, member = _member(wait) or ("", -1)
                    if group != payload.get("selection_group_id"):
                        continue
                    del opened[wait_id]
                    if member != payload.get("member_index") and wait_id not in self._newest:
                        lost.append((range(opening, index), wait["sequence"], wait_id))
        waits = {wait_id for _, _, wait_id in lost}
        ends = [index for index, event in enumerate(self.events[:self._now])
                if _kind(event) in ("ConditionWaitSatisfied", "TimerFired")
                and (wait_id := _payload(event).get("condition_wait_id")) is not None and wait_id not in waits]
        return [(places, sequence, next((end for end in ends if end >= places.stop), math.inf))
                for places, sequence, _ in lost]

    def _held_until(self, index: int) -> float:
        """The history index at which a handler could run at last."""
        payload = _payload(self.events[index])
        sequence = payload.get("sequence") or payload.get("workflow_sequence")
        return max((max(end, index) for places, lost, end in self._held_back
                    if index in places or sequence == lost), default=index)

    def _was_seen(self, receipt: int) -> bool:
        """Whether a 2.63 worker had already run the handler of a signal that the Server applied after the upgrade."""
        latest = self._latest_leases[receipt] if self._before_the_upgrade(receipt) else None
        event = self.events[receipt]
        at = self._time(event.get("timestamp") or event.get("recorded_at"))
        return latest is not None and (at is None or at <= latest)

    @cached_property
    def _latest_leases(self) -> list[datetime | None]:
        """For each row from before the upgrade, the latest lease of the rows behind it."""
        latest: datetime | None = None
        leases: list[datetime | None] = []
        for index in reversed(range(len(self.events) if self._now is None else self._now)):
            leases.append(latest)
            leased = self._leased_at(index)
            latest = leased if latest is None or leased is not None and leased > latest else latest
        return leases[::-1]

    def _leased_at(self, index: int) -> datetime | None:
        task = _payload(self.events[index]).get("task")
        return self._time(task.get("leased_at")) if isinstance(task, Mapping) else None

    def _in_history_of(self, index: int, recorded: int) -> bool:
        """Whether the task that recorded ``recorded`` had the event at ``index`` in its history."""
        event = self.events[index]
        at, leased = self._time(event.get("timestamp") or event.get("recorded_at")), self._leased_at(recorded)
        return index < recorded and (at is None or leased is None or at <= leased)

    def visible(self, message: Message, end: int, resumed_by: int | None) -> bool:
        if id(message) not in self._messages or not self._before_the_upgrade(end):
            return message.index < end
        if message.name == MESSAGE_STREAM_SIGNAL:
            # 2.63 took every message of a stream that its history had.
            after = bisect_right(self._read_again, message.index)
            return self._in_history_of(message.index, end) or min(self._read_again[after:after + 1], default=end) < end
        if self._held_until(message.index) > (end if resumed_by is None else resumed_by):
            return False
        if resumed_by is None:
            return self._in_history_of(message.index, end)
        if _kind(self.events[resumed_by]) == "ConditionWaitSatisfied":
            return self._in_history_of(message.index, resumed_by)
        # What arrived after the result that the workflow goes on with waited for the workflow's next step.
        return message.index < resumed_by and self._in_history_of(message.index, end)


def names_this_saga(message: Any, exception: Mapping[str, Any] | None) -> bool:
    """Whether 2.63 gave this failed compensation the message, which didn't say why it failed."""
    if not isinstance(message, str) or not exception or "compensation_failure" not in exception:
        return False
    activity, cause = exception["compensation_failure"]["activity_type"], exception["initiating_failure"]["type"]
    return message.startswith(f"saga compensation {activity!r} failed after {cause}: ")


def _holds(condition: Any) -> bool:
    try:
        return bool(condition.predicate())
    except Exception:
        # The wait itself reports it.
        return False


def _member(payload: Mapping[str, Any]) -> tuple[str, int] | None:
    path = payload.get("parallel_group_path")
    entry = path[0] if isinstance(path, list) and path and isinstance(path[0], Mapping) else payload
    if entry.get("parallel_group_mode") != "select":
        return None
    group, index = entry.get("parallel_group_id"), entry.get("parallel_group_index")
    return (group, index) if isinstance(group, str) and type(index) is int else None


def _number(occurrence: Any) -> int | None:
    match = _NUMBER.fullmatch(occurrence) if isinstance(occurrence, str) else None
    return int(match.group(1)) if match else None


def _message_number(received: Mapping[str, Any]) -> float:
    command = received.get("command")
    number = command.get("message_sequence") if isinstance(command, Mapping) else None
    return number if type(number) is int else math.inf


def _kind(event: Mapping[str, Any]) -> Any:
    return event.get("event_type") or event.get("type")


def _payload(event: Mapping[str, Any]) -> Mapping[str, Any]:
    payload = event.get("payload")
    return payload if isinstance(payload, Mapping) else {}


def _text(payload: Mapping[str, Any], name: str) -> str:
    value = payload.get(name)
    return value if isinstance(value, str) else ""
