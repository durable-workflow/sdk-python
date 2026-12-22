"""A wait that already holds records nothing, and replay must not give it a later wait's record (sdk-python#622)."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from durable_workflow import _condition_reading, serializer, workflow
from durable_workflow.errors import NonDeterministicReplayError
from durable_workflow.workflow import CompleteWorkflow, ScheduleActivity, WaitCondition, replay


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


def test_a_wait_reopened_after_its_timeout_keeps_the_earlier_result() -> None:
    # 2.56.1 returned False for the first wait and then opened the second one again.
    history = History().opened(1, 1).timed_out(1).opened(2, 1)
    [waiting] = commands(loop("k", "k"), history)
    assert isinstance(waiting, WaitCondition)
    assert result(loop("k", "k"), history.timed_out(2)) == [False, False]


def test_a_recorded_branch_shows_the_earlier_result() -> None:
    def run(self: Any, ctx: Any) -> Any:
        if not (yield ctx.wait_condition(lambda: self.n > 0, key="k", timeout=3)):
            yield ctx.schedule_activity("refund", [])
            return "refunded"
        late = not (yield ctx.wait_condition(lambda: self.n > 1, key="k", timeout=3))
        yield ctx.schedule_activity("ship", [])
        return "late" if late else "shipped"

    opened = History().opened(1, 1).timed_out(1)
    [ship] = commands(flow(run), opened)
    assert isinstance(ship, ScheduleActivity) and ship.activity_type == "ship"
    assert result(flow(run), History().opened(1, 1).timed_out(1).activity(2, "refund")) == "refunded"
    assert result(flow(run), History().opened(1, 1).timed_out(1).activity(2, "ship")) == "late"


def notifying(self: Any, ctx: Any) -> Any:
    first = yield ctx.wait_condition(lambda: self.n > 0, key="k", timeout=3)
    if first:
        yield ctx.wait_condition(lambda: self.n > 1, key="k", timeout=3)
    yield ctx.schedule_activity("notify", [{"approved": first}])
    return first


@pytest.mark.parametrize("recorded", [True, False])
@pytest.mark.parametrize("done", [True, False])
def test_recorded_arguments_show_which_result_the_run_used(recorded: bool, done: bool) -> None:
    history = History().opened(1, 1).timed_out(1).activity(2, "notify", {"approved": recorded}, done=done)
    if done:
        assert result(flow(notifying), history) is recorded
    else:
        commands(flow(notifying), history)


def test_changed_arguments_alone_never_stop_a_run() -> None:
    history = History().opened(1, 1).timed_out(1).activity(2, "notify", {"approved": "someone else"})
    assert result(flow(notifying), history) is True


def test_an_earlier_release_that_changed_its_reading_midway() -> None:
    # 2.56.1 sent [True], then took the later wait's timeout for the first wait and scheduled the refund.
    def run(self: Any, ctx: Any) -> Any:
        first = yield ctx.wait_condition(lambda: self.n > 0, key="k", timeout=3)
        yield ctx.schedule_activity("note", [first])
        if not first:
            yield ctx.schedule_activity("refund", [])
        return [first, (yield ctx.wait_condition(lambda: self.n > 1, key="k", timeout=3))]

    history = History().activity(1, "note", True).opened(2, 1).timed_out(2).activity(3, "refund")
    [waiting] = commands(flow(run), history)
    assert isinstance(waiting, WaitCondition)
    assert result(flow(run), history.opened(4, 1).timed_out(4)) == [False, False]


def test_only_the_oldest_waits_use_the_earlier_reading() -> None:
    # The run took the wrong branch once, was upgraded, and then read the next pair correctly.
    def run(self: Any, ctx: Any) -> Any:
        out = []
        for _ in range(2):
            first = yield ctx.wait_condition(lambda: self.n > 0, key="k", timeout=3)
            second = first and (yield ctx.wait_condition(lambda: self.n > 1, key="k", timeout=3))
            yield ctx.schedule_activity("note", [first, second])
            out.append((first, second))
        return out

    # After the earlier reading of the first pair, the second pair's calls are 1 and 2.
    history = (
        History().opened(1, 1).timed_out(1).activity(2, "note", False, False)
        .opened(3, 2).timed_out(3).activity(4, "note", True, False)
    )
    assert result(flow(run), history) == [(False, False), (True, False)]


def test_no_reading_runs_new_work_before_it_is_chosen() -> None:
    ran: list[bool] = []

    def run(self: Any, ctx: Any) -> Any:
        first = yield ctx.wait_condition(lambda: self.n > 0, key="k", timeout=3)
        if first:
            yield ctx.wait_condition(lambda: self.n > 1, key="k", timeout=3)
        yield ctx.schedule_activity("notify", [first])
        yield ctx.side_effect(lambda: ran.append(first))
        return first

    history = History().opened(1, 1).timed_out(1).activity(2, "notify", False)
    replay(flow(run), history.events, [])
    assert ran == [False]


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


def test_histories_without_occurrence_ids_replay_as_before() -> None:
    # Before 2.15.0 history can't tell the two calls apart.
    history = History().opened(1, None).timed_out(1).opened(2, None).timed_out(2)
    assert result(loop("k", "k"), history) == [False, False]


def test_an_ordinary_history_is_replayed_once(monkeypatch: pytest.MonkeyPatch) -> None:
    readings: list[Any] = []
    original = _condition_reading.ConditionReading
    monkeypatch.setattr(_condition_reading, "ConditionReading", lambda **kw: readings.append(kw) or original(**kw))

    def run(self: Any, ctx: Any) -> Any:
        first = yield ctx.wait_condition(lambda: self.n > 1, key="k", timeout=3)
        return [first, (yield ctx.wait_condition(lambda: self.n > 1, key="k", timeout=3))]

    assert result(flow(run), History().opened(1, 0).timed_out(1).opened(2, 1).timed_out(2)) == [False, False]
    assert readings == []


def test_a_history_no_reading_explains_is_given_up() -> None:
    def run(self: Any, ctx: Any) -> Any:
        for _ in range(100):
            yield ctx.wait_condition(lambda: self.n > 0, key="k", timeout=3)
            yield ctx.wait_condition(lambda: self.n > 1, key="k", timeout=3)
        yield ctx.schedule_activity("done", [])

    history = History()
    for pair in range(100):
        history.opened(pair + 1, 2 * pair + 1).timed_out(pair + 1)
    with pytest.raises(NonDeterministicReplayError, match="other"):
        commands(flow(run), history.activity(101, "other"))
