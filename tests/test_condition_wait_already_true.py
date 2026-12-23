"""A wait that already holds records nothing, and replay must not give it a later wait's record (sdk-python#622)."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from durable_workflow import serializer, workflow
from durable_workflow.errors import NonDeterministicReplayError
from durable_workflow.workflow import CompleteWorkflow, WaitCondition, replay


class History:
    """Builds the events a run records."""

    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []
        self.add("WorkflowStarted")

    def add(self, kind: str, **payload: Any) -> History:
        at = datetime(2026, 12, 22, tzinfo=timezone.utc) + timedelta(seconds=len(self.events))
        self.events.append({"event_type": kind, "recorded_at": at.isoformat(), "payload": payload})
        return self

    def opened(self, sequence: int, call: int | None, key: str | None = "k", timeout: int | None = 3) -> History:
        payload: dict[str, Any] = {"condition_wait_id": f"wait-{sequence}", "sequence": sequence}
        if key is not None:
            payload["condition_key"] = key
        if timeout is not None:
            payload["timeout_seconds"] = timeout
        if call is not None:
            payload["condition_wait_occurrence_id"] = f"python:condition-wait:{call}"
        return self.add("ConditionWaitOpened", **payload)

    def timed_out(self, sequence: int) -> History:
        return self.add("TimerFired", timer_kind="condition_timeout", sequence=sequence,
                        condition_wait_id=f"wait-{sequence}", timer_id=f"timer-{sequence}")

    def satisfied_by_signal(self, sequence: int) -> History:
        self.add("SignalReceived", signal_name="go", workflow_sequence=sequence,
                 value=serializer.envelope([]), payload_codec="avro")
        return self.add("ConditionWaitSatisfied", condition_wait_id=f"wait-{sequence}", sequence=sequence)

    def activity(self, sequence: int, kind: str, *arguments: Any, done: bool = True) -> History:
        self.add("ActivityScheduled", sequence=sequence, activity_type=kind,
                 activity={"arguments": serializer.envelope(list(arguments))})
        if done:
            self.add("ActivityCompleted", sequence=sequence, activity_type=kind,
                     result=serializer.envelope(None), payload_codec="avro")
        return self


def flow(run: Callable[..., Any]) -> type:
    """A workflow whose ``n`` starts at 1 and grows with each ``go`` signal."""

    class Flow:
        def __init__(self) -> None:
            self.n = 1

        @workflow.signal("go")
        def go(self) -> None:
            self.n += 1

        def run(self, ctx: Any) -> Any:
            return (yield from run(self, ctx))

    return workflow.defn(name="tests.already-true")(Flow)


def commands(workflow_cls: type, history: History) -> list[Any]:
    return replay(workflow_cls, history.events, []).commands


def result(workflow_cls: type, history: History) -> Any:
    [command] = commands(workflow_cls, history)
    assert isinstance(command, CompleteWorkflow), command
    return command.result


def loop(*keys: str | None) -> type:
    def run(self: Any, ctx: Any) -> Any:
        out = []
        for index, key in enumerate(keys):
            out.append((yield ctx.wait_condition(lambda index=index: self.n > index, key=key, timeout=3)))
        return out

    return flow(run)


@pytest.mark.parametrize("keys", [("k", "k"), (None, None), ("a", "b")])
def test_an_already_true_wait_leaves_the_next_wait_its_own_record(keys: tuple[str | None, str | None]) -> None:
    flow_cls = loop(*keys)
    [opened] = commands(flow_cls, History())
    assert isinstance(opened, WaitCondition)
    assert opened.condition_wait_occurrence_id == "python:condition-wait:1"
    assert result(flow_cls, History().opened(1, 1, keys[1]).timed_out(1)) == [True, False]
    assert result(flow_cls, History().opened(1, 1, keys[1]).satisfied_by_signal(1)) == [True, True]
    # Still open: nothing new to do but wait for it.
    [waiting] = commands(flow_cls, History().opened(1, 1, keys[1]))
    assert isinstance(waiting, WaitCondition)
    assert waiting.condition_wait_occurrence_id == "python:condition-wait:1"


def test_a_step_between_the_two_waits() -> None:
    def run(self: Any, ctx: Any) -> Any:
        first = yield ctx.wait_condition(lambda: self.n > 0, key="k", timeout=3)
        yield ctx.schedule_activity("charge", [first])
        return [first, (yield ctx.wait_condition(lambda: self.n > 1, key="k", timeout=3))]

    history = History().activity(1, "charge", True).opened(2, 1).timed_out(2)
    assert result(flow(run), history) == [True, False]


def test_several_already_true_waits_in_a_row() -> None:
    def run(self: Any, ctx: Any) -> Any:
        out = []
        for bound in (0, 0, 0, 1):
            out.append((yield ctx.wait_condition(lambda bound=bound: self.n > bound, key="k", timeout=3)))
        return out

    assert result(flow(run), History().opened(1, 3).timed_out(1)) == [True, True, True, False]


# Runs that 2.56.1 and earlier already took down the wrong path.


def notifying(self: Any, ctx: Any) -> Any:
    first = yield ctx.wait_condition(lambda: self.n > 0, key="k", timeout=3)
    if first:
        yield ctx.wait_condition(lambda: self.n > 1, key="k", timeout=3)
    yield ctx.schedule_activity("notify", [{"approved": first}])
    return first


# What must not change.


def test_real_nondeterminism_is_still_reported() -> None:
    history = History().opened(1, 1).timed_out(1).activity(2, "renamed")
    with pytest.raises(NonDeterministicReplayError, match="ActivityScheduled"):
        commands(loop("k", "k"), history)
    with pytest.raises(NonDeterministicReplayError, match="ActivityScheduled"):
        commands(flow(notifying), history)


def test_a_removed_earlier_wait_does_not_move_a_recorded_one() -> None:
    # The code once had an already-true wait in front, so its one wait was call 1.
    def run(self: Any, ctx: Any) -> Any:
        return (yield ctx.wait_condition(lambda: self.n > 1, key="k", timeout=3))

    assert result(flow(run), History().opened(1, 1).timed_out(1)) is False
    assert result(flow(run), History().opened(1, 1).satisfied_by_signal(1)) is True


