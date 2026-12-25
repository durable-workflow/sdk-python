"""The history that :class:`~durable_workflow.testing.WorkflowEnvironment` writes for one run.

Steps that a workflow takes one after another are recorded when their mock has
answered. The members of a selection, a condition that isn't true and a step
whose mock never finishes stay open. They end in the order of a clock that
moves only when the workflow waits: mocks end at once, a timer after its delay
and a condition at its deadline.
"""

from __future__ import annotations

import json
import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from . import serializer
from ._cooperative_cancellation import CancellationDelivery
from .errors import WorkflowCancelled
from .workflow import (
    PARALLEL_FAILURE_ORDER_MARKER,
    CancelDurableOperation,
    CancellationScopeOpening,
    RecordLocalActivity,
    RecordSideEffect,
    RecordVersionMarker,
    RequestScopeCancellation,
    ScheduleActivity,
    SignalExternalWorkflow,
    StartChildWorkflow,
    StartTimer,
    UpsertMemo,
    UpsertSearchAttributes,
    WaitCondition,
    _ResolveConditionWait,
)


def _attribute_type(value: Any) -> str:
    """The type that a Server records for a search attribute. A list's is the one it has to be registered with."""
    if isinstance(value, list):
        return "keyword_list"
    if isinstance(value, str):
        return "string" if len(value) > 255 or any(map(str.isspace, value)) else "keyword"
    return type(value).__name__

Payload = dict[str, Any]
#: Runs a mock and returns its terminal event, or None if it never finishes.
RunMock = Callable[[Any], Payload | None]
#: Delivers a signal or a cancellation request to a run.
Input = Callable[["RunHistory"], Any]


@dataclass
class _Open:
    """A step that has begun and not ended."""

    sequence: int
    command: Any
    common: Payload
    #: The time of the clock at which it ends, or None if only something else ends it.
    due: float | None


@dataclass
class _Selection:
    """A selection that no member has won yet."""

    group_id: str
    base: int
    size: int
    #: Base sequence, size and description of each member.
    members: dict[int, Payload]
    ended: dict[int, Payload]


class RunHistory:
    """Appends the events of one run."""

    def __init__(
        self, events: list[Payload], workflow_id: str, run_id: str, started: datetime,
        sent_signals: list[SignalExternalWorkflow],
    ) -> None:
        #: What the test sees: WorkflowStarted and the beginning of a step that
        #: is followed by its end are left out.
        self.events = events
        self.workflow_id = workflow_id
        self.run_id = run_id
        self.sent_signals = sent_signals
        self._started = started
        self._memo: Payload = {}
        self._now = 0.0
        self._steps = 0
        self._open: dict[int, _Open] = {}
        #: Signals and cancellation requests that arrive later, with their time.
        self._inputs: list[tuple[float, Input]] = []
        self._cancellation: str | None = None
        self._cancellation_delivered = False
        self._cleanup_ends = math.inf
        #: The parent of each scope that a cancellation of the run reaches.
        self._reached_scopes: dict[str, str] = {}
        self._selections: list[_Selection] = []
        self.replayed: list[Payload] = []
        self.append("WorkflowStarted", {"workflow_run_id": run_id, "workflow_instance_id": workflow_id}, shown=False)

    @property
    def cancelled(self) -> bool:
        """Whether the workflow has seen a request for its cancellation."""
        return self._cancellation_delivered

    @property
    def time(self) -> datetime:
        """The time of the run's clock."""
        return self._started + timedelta(seconds=self._now)

    @property
    def timestamp(self) -> str:
        """The time of the run's clock, as history records it."""
        return _timestamp(self.time)

    def append(self, event_type: str, payload: Payload, *, shown: bool = True) -> Payload:
        number = len(self.replayed) + 1
        event = {
            "id": f"{self.run_id}-{number}", "sequence": number, "namespace": "default",
            "event_type": event_type, "recorded_at": _timestamp(self.time), "payload": payload,
        }
        self.replayed.append(event)
        if shown:
            self.events.append(event)
        return event

    def next_sequence(self) -> int:
        self._steps += 1
        return self._steps

    # -- What the workflow asked for ---------------------------------------

    def begin(self, command: Any) -> None:
        """Record a step's beginning."""
        sequence = self.next_sequence()
        path = getattr(command, "_parallel_group_path", None) or []
        common: Payload = {"sequence": sequence}
        if path:
            common.update(path[-1], parallel_group_path=[dict(entry) for entry in path])
        scope = getattr(command, "_cancellation_scope_id", "root")
        if scope != "root":
            common["cancellation_scope_id"] = scope
        step = _Open(sequence, command, common, self._due(command))
        selected = bool(path) and path[0].get("parallel_group_mode") == "select"
        waits = isinstance(command, WaitCondition)
        if not isinstance(command, StartTimer):
            self.append(*self._beginning(step), shown=selected or waits)
        if step.due is not None and isinstance(command, StartTimer | WaitCondition):
            self.append("TimerScheduled", self._timer(step), shown=selected and not waits)
        if selected:
            self._select(path[0])
        self._open[sequence] = step

    def receive(self, deliver: Input, after: float) -> None:
        """Deliver a signal or a cancellation request once ``after`` seconds of the clock have passed."""
        self._inputs.append((self._now + after, deliver))
        self._inputs.sort(key=lambda planned: planned[0])
        self._deliver_due()

    def signal(self, name: str, arguments: Any, *, applied: bool) -> None:
        """Record a signal and, if the workflow takes it, that the next task applies it."""
        signal_id = f"{self.run_id}-signal-{len(self.replayed) + 1}"
        self.append("SignalReceived", {
            "signal_id": signal_id, "signal_name": name, "arguments": arguments, "payload_codec": serializer.AVRO_CODEC,
        })
        if applied:
            self.append("SignalApplied", {"signal_id": signal_id, "signal_name": name})

    def inputs_left(self) -> list[tuple[Input, float]]:
        """What has not arrived yet, with its time from now: it reaches the next run."""
        return [(deliver, at - self._now) for at, deliver in self._inputs]

    def _deliver_due(self) -> bool:
        delivered = False
        while self._inputs and self._inputs[0][0] <= self._now:
            self._inputs.pop(0)[1](self)
            delivered = True
        return delivered

    def request_cancellation(self, reason: str | None, cleanup_timeout: float) -> None:
        """Record a request for the run's cancellation, unless there is one."""
        if self._cancellation is not None:
            return
        self._cancellation = f"{self.run_id}-cancellation"
        self._cleanup_ends = self._now + cleanup_timeout
        deadline = _timestamp(self.time + timedelta(seconds=cleanup_timeout))
        run = {"workflow_instance_id": self.workflow_id, "workflow_run_id": self.run_id}
        self.append("CooperativeCancellationRequested", {
            "workflow_command_id": self._cancellation, **run, "reason": reason, "cleanup_deadline_at": deadline,
            "cancellation": {
                "schema": "durable-workflow.cancellation-context/v1", "request_id": self._cancellation,
                "root_request_id": self._cancellation, "root_workflow_instance_id": self.workflow_id,
                "root_workflow_run_id": self.run_id, "parent_request_id": None, "reason": reason,
                "requester": {"type": "test", "label": "WorkflowEnvironment"}, "source": "test",
                "requested_at": _timestamp(self.time), "cleanup_deadline_at": deadline,
                "lineage": [{"request_id": self._cancellation, **run}],
            },
        })

    def deliver_cancellation(self, delivery: CancellationDelivery) -> None:
        """Interrupt the step that the workflow waits for."""
        self._cancellation_delivered = True
        last = delivery.sequence + delivery.sequence_span - 1
        for sequence in list(self._open):
            if delivery.interrupts(sequence):
                del self._open[sequence]
        self._selections = [
            selection for selection in self._selections if not delivery.interrupts(selection.base)
        ]
        self._steps = max(self._steps, last)
        payload: Payload = {
            "workflow_command_id": delivery.request_id, "workflow_run_id": self.run_id,
            "sequence": delivery.sequence, "sequence_span": delivery.sequence_span, "call_kind": delivery.call_kind,
        }
        if delivery.operation_sequence is not None:
            payload["operation_sequence"] = delivery.operation_sequence
            payload["operation_sequence_span"] = delivery.operation_sequence_span
        self.append("CooperativeCancellationDelivered", payload)

    def record(self, command: Any) -> bool:
        """Record a command that ends at once. False if it isn't one."""
        if isinstance(command, RecordSideEffect):
            self.append("SideEffectRecorded", {
                "sequence": self.next_sequence(), "result": serializer.envelope(command.result),
                "payload_codec": serializer.AVRO_CODEC,
            })
        elif isinstance(command, UpsertSearchAttributes):
            # The JSON wire form, as the Server records it; replay checks the workflow's update against it.
            attributes = json.loads(json.dumps(command.attributes))
            self.append("SearchAttributesUpserted", {
                "sequence": self.next_sequence(), "attributes": attributes,
                "attribute_types": {
                    key: _attribute_type(value) for key, value in attributes.items() if value is not None
                },
            })
        elif isinstance(command, UpsertMemo):
            merged = {**self._memo, **command.entries}
            self._memo = {key: value for key, value in merged.items() if value is not None}
            self.append("MemoUpserted", {
                "sequence": self.next_sequence(), "entries": serializer.envelope(command.entries),
                "merged": serializer.envelope(self._memo),
            })
        elif isinstance(command, RecordVersionMarker):
            self.append("VersionMarkerRecorded", {
                "sequence": self.next_sequence(), "change_id": command.change_id, "version": command.version,
                "min_supported": command.min_supported, "max_supported": command.max_supported,
            }, shown=command.change_id != PARALLEL_FAILURE_ORDER_MARKER)
        elif isinstance(command, CancelDurableOperation):
            self._cancel(command)
        elif isinstance(command, _ResolveConditionWait):
            self._satisfy(command.sequence)
        elif isinstance(command, RequestScopeCancellation):
            raise NotImplementedError(
                "WorkflowEnvironment can't cancel a scope. Test the cancellation and its cleanup against a Server."
            )
        else:
            return False
        return True

    def send_signal(self, command: SignalExternalWorkflow, outcome: str) -> None:
        self.sent_signals.append(command)
        sequence = self.next_sequence()
        request = {
            "sequence": sequence, "target_workflow_instance_id": command.workflow_id,
            "target_workflow_run_id": command.run_id, "signal_name": command.signal_name,
            "request_id": f"workflow-signal:{self.run_id}:{sequence}",
        }
        self.append("ExternalSignalRequested", {
            **request, "arguments": serializer.envelope(command.arguments), "payload_codec": serializer.AVRO_CODEC,
        })
        delivered = outcome == "delivered"
        self.append("ExternalSignalDelivered" if delivered else "ExternalSignalFailed", {**request, "outcome": outcome})

    def open_scope(self, opening: CancellationScopeOpening) -> None:
        sequence = self.next_sequence()
        if not opening.shield_parent:
            self._reached_scopes[f"scope-{sequence}"] = opening.parent_scope_id
        self.append("CancellationScopeOpened", {
            "schema": "durable-workflow.cancellation-scope/v1", "workflow_run_id": self.run_id, "sequence": sequence,
            "scope_id": f"scope-{sequence}", "parent_scope_id": opening.parent_scope_id,
            "shield_parent": opening.shield_parent,
        })

    # -- What ends while the workflow waits --------------------------------

    def go_on(self, run_mock: RunMock) -> bool:
        """End what is due next, until the workflow can go on. False if nothing ever ends by itself."""
        self._refuse_cancelled_scope()
        changed = False
        while True:
            due = sorted((step.due, step.sequence) for step in self._open.values() if step.due is not None)
            if changed and not (due and due[0][0] <= self._now):
                return True
            if self._inputs and (not due or self._inputs[0][0] <= due[0][0]):
                self._now = max(self._now, self._inputs[0][0])
                return self._deliver_due()
            if not due:
                return False
            if due[0][0] > self._cleanup_ends:
                raise WorkflowCancelled(f"the cleanup did not end in time: it still waits for {self.waiting_for()}")
            self._now = max(self._now, due[0][0])
            races = len(self._selections)
            changed = self._end(self._open[due[0][1]], run_mock) or changed
            if len(self._selections) < races:
                return True  # The other members go on after the workflow has seen the winner, and can cancel them.

    def _refuse_cancelled_scope(self) -> None:
        if self._cancellation is None or self._cancellation_delivered:
            return
        for step in self._open.values():
            scope = step.common.get("cancellation_scope_id", "root")
            while scope in self._reached_scopes:
                scope = self._reached_scopes[scope]
                if scope == "root":
                    raise NotImplementedError(
                        "WorkflowEnvironment can't cancel a run that waits inside a cancellation scope. "
                        "Test the cancellation and its cleanup against a Server."
                    )

    def _satisfy(self, sequence: int) -> None:
        step = self._open.pop(sequence)
        _, opening = self._beginning(step)
        limited = {"timer_id": f"timer-{sequence}"} if "timeout_seconds" in opening else {}
        self._ended(step, self.append("ConditionWaitSatisfied", {
            **opening, **limited, "resolved_at": _timestamp(self.time),
        }))

    def waiting_for(self) -> str:
        """The open steps, for the message of a test that can't go on."""
        return ", ".join(_named(step.command) for step in self._open.values())

    def _due(self, command: Any) -> float | None:
        if isinstance(command, StartTimer):
            return self._now + command.delay_seconds
        if isinstance(command, WaitCondition):
            return None if command.timeout_seconds is None else self._now + command.timeout_seconds
        return self._now

    def _end(self, step: _Open, run_mock: RunMock) -> bool:
        command = step.command
        if isinstance(command, StartTimer | WaitCondition):
            # A wait that reaches its limit ends with the event of its timer.
            event = self.append("TimerFired", {**self._timer(step), "fired_at": _timestamp(self.time)})
        else:
            ended = run_mock(command)
            if ended is None:
                step.due = None
                return False
            _, opening = self._beginning(step)
            payload = {**opening, **ended["payload"], **step.common}
            if isinstance(command, StartChildWorkflow):
                payload = {name: value for name, value in payload.items() if not name.endswith("_policy")}
            else:
                payload = _attempted(ended["event_type"], payload, self.timestamp)
            event = self.append(ended["event_type"], payload)
        self._open.pop(step.sequence, None)
        self._ended(step, event)
        return True

    def _timer(self, step: _Open) -> Payload:
        """What each event of a timer says, also of the one that limits a wait for a condition."""
        command = step.command
        limit: Payload = {}
        if isinstance(command, WaitCondition):
            _, wait = self._beginning(step)
            limit = {name: value for name, value in wait.items() if name.startswith("condition_")}
            limit["timer_kind"] = "condition_timeout"
        assert step.due is not None
        return {
            "timer_id": f"timer-{step.sequence}", **limit,
            "delay_seconds": command.timeout_seconds if limit else command.delay_seconds,
            "fire_at": _timestamp(self._started + timedelta(seconds=step.due)), **step.common,
        }

    # -- Selections --------------------------------------------------------

    def _select(self, outer: Mapping[str, Any]) -> None:
        group_id = outer["parallel_group_id"]
        if not self._selections or self._selections[-1].group_id != group_id:
            self._selections.append(_Selection(
                group_id, outer["parallel_group_base_sequence"], outer["parallel_group_size"], {}, {},
            ))
        self._selections[-1].members[outer["selection_member_base_sequence"]] = dict(outer)

    def _ended(self, step: _Open, event: Payload) -> None:
        for selection in self._selections:
            if not selection.base <= step.sequence < selection.base + selection.size:
                continue
            selection.ended[step.sequence] = event
            base = max(base for base in selection.members if base <= step.sequence)
            member = selection.members[base]
            size = member["selection_member_size"]
            failed = event["event_type"] in ("ActivityFailed", "ChildRunFailed")
            if failed or all(sequence in selection.ended for sequence in range(base, base + size)):
                self._selections.remove(selection)
                for other in range(selection.base, selection.base + selection.size):
                    if other in self._open and isinstance(self._open[other].command, WaitCondition):
                        del self._open[other]  # The other members go on, except the waits for a condition.
                kind = member["selection_member_kind"]
                self.append("SelectionResolved", {
                    "selection_group_id": selection.group_id, "selection_group_base_sequence": selection.base,
                    "selection_group_size": selection.size, "member_key": member["selection_member_key"],
                    "member_index": member["selection_member_index"], "member_base_sequence": base,
                    "member_size": size, "operation_kind": kind,
                    "operation_identity": f"group:{base}:{size}" if kind == "group" else f"{kind}-{base}",
                    "outcome": "failed" if failed else "completed",
                    "resolution_event_id": event["id"], "resolution_event_type": event["event_type"],
                })
            return

    def _cancel(self, command: CancelDurableOperation) -> None:
        handle = command.handle
        for sequence in range(handle.base_sequence, handle.base_sequence + handle.size):
            self._open.pop(sequence, None)
        self.append("SelectionOperationCancelled", {
            "selection_group_id": handle.selection_group_id, "member_key": handle.key, "member_index": handle.index,
            "member_base_sequence": handle.base_sequence, "member_size": handle.size, "operation_kind": handle.kind,
            "operation_identity": handle.identity,
        })

    @staticmethod
    def _beginning(step: _Open) -> tuple[str, Payload]:
        command, sequence, common = step.command, step.sequence, step.common
        if isinstance(command, WaitCondition):
            payload = {"condition_wait_id": f"condition-{sequence}", **common}
            for name in ("condition_key", "condition_definition_fingerprint", "timeout_seconds"):
                if getattr(command, name) is not None:
                    payload[name] = getattr(command, name)
            return "ConditionWaitOpened", payload
        if isinstance(command, StartChildWorkflow):
            named = {} if command.workflow_id is None else {"requested_child_id": command.workflow_id}
            return "ChildWorkflowScheduled", {
                "child_workflow_run_id": f"child-{sequence}", "child_workflow_type": command.workflow_type,
                "parent_close_policy": "abandon", **command._policies(), **named, **common,
            }
        assert isinstance(command, ScheduleActivity | RecordLocalActivity)
        local = {"local_activity": True, "execution_mode": "local"} if isinstance(command, RecordLocalActivity) else {}
        policy = command.cancellation_policy
        named = {} if policy is None else {"cancellation_policy": str(getattr(policy, "value", policy))}
        execution = f"activity-{sequence}"
        return "ActivityScheduled", {
            "activity_execution_id": execution, "activity_type": command.activity_type, **local,
            "activity": {
                "id": execution, "sequence": sequence, "type": command.activity_type, "status": "pending",
                "attempt_count": 0, "attempt_id": None, "closed_at": None, "exception": None,
                "local_activity": bool(local), "arguments": serializer.envelope(command.arguments),
                "payload_codec": serializer.AVRO_CODEC, **local, **named,
            },
            **common,
        }


def _attempted(event_type: str, payload: Payload, closed_at: str) -> Payload:
    """An activity's end, with its last attempt and, if it failed, all that ``ActivityFailed`` tells the workflow."""
    execution = payload["activity_execution_id"]
    attempt, number = f"{execution}-attempt-{payload['attempt_number']}", payload["attempt_number"]
    payload["activity_attempt_id"] = attempt
    failed = event_type == "ActivityFailed"
    if failed:
        local = payload.get("local_activity") is True
        payload.update(failure_id=f"{execution}-failure", failure_category="application" if local else "activity")
        if local:
            payload.pop("exception_class")
        else:
            payload["code"] = 0
            payload["exception"] = {
                "code": 0, "type": payload["exception_type"], "message": payload["message"],
                **payload.get("exception", {}),
            }
    payload["activity"] = {
        **payload["activity"], "status": "failed" if failed else "completed", "attempt_count": number,
        "attempt_id": attempt, "closed_at": closed_at, "exception": payload.get("exception"),
    }
    return payload


def _timestamp(time: datetime) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _named(command: Any) -> str:
    if isinstance(command, WaitCondition):
        return f"condition {command.condition_key!r}" if command.condition_key else "a condition"
    if isinstance(command, StartChildWorkflow):
        return f"child workflow {command.workflow_type!r}"
    if isinstance(command, ScheduleActivity | RecordLocalActivity):
        return f"activity {command.activity_type!r}"
    return "a timer"
