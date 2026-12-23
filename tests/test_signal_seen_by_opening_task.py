"""Replay gives a task the signals that it had seen, and no later ones (sdk-python#682)."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from durable_workflow import serializer, workflow
from durable_workflow.errors import NonDeterministicReplayError
from durable_workflow.workflow import CompleteWorkflow, ScheduleActivity, WaitCondition, replay


class History:
    """Builds the events a run records. A wait's task is leased right before the wait, or earlier."""

    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []
        self.leased: str | None = None
        self.add("WorkflowStarted")

    def now(self) -> str:
        return (datetime(2026, 12, 23, tzinfo=timezone.utc) + timedelta(seconds=len(self.events))).isoformat()

    def add(self, kind: str, **payload: Any) -> History:
        self.events.append({"event_type": kind, "recorded_at": self.now(), "payload": payload})
        return self

    def lease(self) -> History:
        self.leased = self.now()
        self.events.append({"event_type": "Nothing", "recorded_at": self.now(), "payload": {}})
        return self

    def signal(self, sequence: int | None = None) -> History:
        payload: dict[str, Any] = {} if sequence is None else {"workflow_sequence": sequence}
        return self.add("SignalReceived", signal_name="changed", value=serializer.envelope([]),
                        payload_codec="avro", **payload)

    def opened(self, sequence: int, call: int, key: str) -> History:
        task = {} if self.leased is None else {"task": {"id": "task", "leased_at": self.leased}}
        self.leased = None
        return self.add("ConditionWaitOpened", condition_wait_id=f"wait-{sequence}", sequence=sequence,
                        condition_key=key, timeout_seconds=60,
                        condition_wait_occurrence_id=f"python:condition-wait:{call}", **task)

    def satisfied(self, sequence: int) -> History:
        return self.add("ConditionWaitSatisfied", condition_wait_id=f"wait-{sequence}", sequence=sequence)

    def activity(self, sequence: int, kind: str) -> History:
        self.add("ActivityScheduled", sequence=sequence, activity_type=kind,
                 activity={"arguments": serializer.envelope([])})
        return self.add("ActivityCompleted", sequence=sequence, activity_type=kind,
                        result=serializer.envelope(None), payload_codec="avro")


def flow(run: Callable[..., Any]) -> type:
    """A workflow that counts its ``changed`` signals."""

    class Flow:
        def __init__(self) -> None:
            self.changes = 0

        @workflow.signal("changed")
        def changed(self) -> None:
            self.changes += 1

        def run(self, ctx: Any) -> Any:
            return (yield from run(self, ctx))

    return workflow.defn(name="tests.seen-signals")(Flow)


@flow
def debounce(self: Any, ctx: Any) -> Any:
    yield ctx.wait_condition(lambda: self.changes > 0, key="first", timeout=60)
    seen = self.changes
    more = yield ctx.wait_condition(lambda: self.changes > seen, key="quiet", timeout=60)
    return [seen, more, self.changes]


@flow
def refresh(self: Any, ctx: Any) -> Any:
    yield ctx.wait_condition(lambda: self.changes > 0, key="first", timeout=60)
    seen = self.changes
    more = yield ctx.wait_condition(lambda: self.changes > seen, key="quiet", timeout=60)
    yield ctx.schedule_activity("refresh", [])
    return [seen, more]


def two_signals() -> History:
    """Both signals were there when the task that ended the first wait was leased."""
    history = History().lease().opened(1, 0, "first").signal(1).signal(1)
    return history.lease().satisfied(1).opened(2, 1, "quiet")


def command(workflow_cls: type, history: History) -> Any:
    [only] = replay(workflow_cls, history.events, []).commands
    return only


def result(workflow_cls: type, history: History) -> Any:
    done = command(workflow_cls, history)
    assert isinstance(done, CompleteWorkflow), done
    return done.result


@pytest.mark.parametrize("before", [1, 2])
def test_signals_before_the_first_task_fulfil_the_first_wait(before: int) -> None:
    history = History()
    for _ in range(before):
        history.signal()
    first_task = command(debounce, history)
    assert first_task.condition_key == "quiet"

    history.lease().opened(1, 1, "quiet")
    waiting = command(debounce, history)
    assert isinstance(waiting, WaitCondition)
    assert waiting.condition_key == "quiet"
    assert result(debounce, history.signal(1)) == [before, True, before + 1]


def test_a_signal_that_arrives_while_the_first_task_runs_belongs_to_its_wait() -> None:
    history = History().lease().signal().opened(1, 0, "first")
    waiting = command(debounce, history)
    assert (waiting.condition_key, waiting.condition_wait_occurrence_id) == ("quiet", "python:condition-wait:1")
    history.satisfied(1).lease().opened(2, 1, "quiet")
    assert isinstance(command(debounce, history), WaitCondition)
    assert result(debounce, history.signal(2)) == [1, True, 2]


def test_one_signal_before_and_one_during_the_first_task() -> None:
    history = History().signal().lease().signal().opened(1, 1, "quiet")
    assert result(debounce, history) == [1, True, 2]


def test_a_value_read_between_two_waits_counts_the_same_signals_on_replay() -> None:
    history = two_signals()
    # An earlier release counted one of them here, and the other ended the second wait at once.
    assert isinstance(command(refresh, history), WaitCondition)
    assert isinstance(command(refresh, history.signal(2)), ScheduleActivity)
    assert result(refresh, history.satisfied(2).activity(3, "refresh")) == [2, True]


def test_two_signals_during_an_open_wait_reach_the_task_together() -> None:
    @flow
    def run(self: Any, ctx: Any) -> Any:
        yield ctx.wait_condition(lambda: self.changes > 0, key="first", timeout=60)
        yield ctx.wait_condition(lambda: self.changes > 1, key="second", timeout=60)
        seen = self.changes
        return [seen, (yield ctx.wait_condition(lambda: self.changes > seen, key="third", timeout=60))]

    history = History().lease().opened(1, 0, "first").signal(1).signal(1)
    assert command(run, history).condition_key == "third"
    history.lease().satisfied(1).opened(2, 2, "third")
    assert command(run, history).condition_key == "third"
    assert result(run, history.signal(2)) == [2, True]


def test_a_run_that_an_earlier_release_took_down_the_other_path_goes_on() -> None:
    # The next task counted one signal before the second wait, and went on at once.
    assert result(refresh, two_signals().activity(3, "refresh")) == [1, True]


def test_history_without_lease_times_replays_as_before() -> None:
    history = two_signals()
    for event in history.events:
        event["payload"].pop("task", None)
    assert isinstance(command(refresh, history), ScheduleActivity)


def test_a_real_change_still_stops_the_replay() -> None:
    history = History().lease().opened(1, 0, "first").signal(1).signal(1).lease().satisfied(1).opened(2, 1, "renamed")
    with pytest.raises(NonDeterministicReplayError, match="condition_key_changed"):
        command(refresh, history)
