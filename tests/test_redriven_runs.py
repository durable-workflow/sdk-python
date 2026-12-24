"""Runs that a redrive started go on after the steps they reuse."""

from __future__ import annotations

from copy import deepcopy
from typing import Any

import pytest

from durable_workflow import workflow
from durable_workflow.errors import WorkflowCancelled
from durable_workflow.workflow import CompleteWorkflow, ScheduleActivity, WorkflowContext, query_state, replay
from tests.test_replay_clock import redrive_fixture

SIDE_EFFECT_CALLS: list[str] = []


@workflow.defn(name="tests.replay.redrive-successor-markers")
class RedriveSuccessorMarkersWorkflow:
    def __init__(self) -> None:
        self.markers: dict[str, Any] = {}

    def run(self, ctx: WorkflowContext, name: str):  # type: ignore[no-untyped-def]
        started = ctx.now().isoformat()
        self.markers["token"] = yield ctx.side_effect(lambda: SIDE_EFFECT_CALLS.append("ran") or "fresh")
        self.markers["version"] = yield ctx.get_version("redrive-markers", -1, 1)
        greeting = yield ctx.schedule_activity("tests.redrive.first", [name])
        return (yield ctx.schedule_activity("tests.redrive.second", [greeting, started]))

    @workflow.query("markers")
    def query_markers(self) -> dict[str, Any]:
        return self.markers


@workflow.defn(name="tests.replay.redrive-successor-timer")
class RedriveSuccessorTimerWorkflow:
    def run(self, ctx: WorkflowContext, name: str, seconds: int):  # type: ignore[no-untyped-def]
        greeting = yield ctx.schedule_activity("tests.redrive.first", [name])
        yield ctx.start_timer(seconds)
        return (yield ctx.schedule_activity("tests.redrive.second", [greeting]))


@workflow.defn(name="tests.replay.redrive-successor-cancellation-clock")
class RedriveSuccessorCancellationClockWorkflow:
    """The timer successor; its own cancellation reaches the second activity."""

    def run(self, ctx: WorkflowContext, name: str, seconds: int):  # type: ignore[no-untyped-def]
        greeting = yield ctx.schedule_activity("tests.redrive.first", [name])
        yield ctx.start_timer(seconds)
        try:
            return (yield ctx.schedule_activity("tests.redrive.second", [greeting]))
        except WorkflowCancelled as error:
            assert error.context is not None
            return error.context.remaining()


SUCCESSOR_WORKFLOWS = {
    "redrive-successor-reused-markers": RedriveSuccessorMarkersWorkflow,
    "redrive-successor-reused-timer": RedriveSuccessorTimerWorkflow,
    "redrive-successor-reused-cancellation-clock": RedriveSuccessorCancellationClockWorkflow,
}
CANCELLATION = "redrive-successor-reused-cancellation-clock"


def commands(name: str, history: list[dict[str, Any]] | None = None) -> list[Any]:
    fixture = redrive_fixture(name)
    task = fixture["workflow"]
    outcome = replay(SUCCESSOR_WORKFLOWS[name], fixture["history"] if history is None else history, task["input"],
                     run_id=task["run_id"], workflow_id=task["workflow_id"], payload_codec="avro")
    return list(outcome.commands)


def test_markers_successor_reuses_its_markers_and_the_start_clock() -> None:
    SIDE_EFFECT_CALLS.clear()
    assert commands("redrive-successor-reused-markers") == [
        ScheduleActivity("tests.redrive.second", ["Hello, Taylor!", "2026-11-03T00:00:00+00:00"]),
    ]
    fixture = redrive_fixture("redrive-successor-reused-markers")
    task = fixture["workflow"]
    markers = query_state(RedriveSuccessorMarkersWorkflow, fixture["history"], task["input"], "markers",
                          run_id=task["run_id"], workflow_id=task["workflow_id"], payload_codec="avro")
    assert markers == {"token": "0123456789abcdef", "version": 1}
    assert SIDE_EFFECT_CALLS == []


def test_timer_successor_does_not_start_its_timer_again() -> None:
    assert commands("redrive-successor-reused-timer") == [ScheduleActivity("tests.redrive.second", ["Hello, Taylor!"])]


def test_cancellation_successor_budget_is_computed_from_its_delivery() -> None:
    # Deadline 00:05:31 less the delivery at 00:05:02.
    assert commands(CANCELLATION) == [CompleteWorkflow(29.0)]


def changed(name: str, change: Any) -> list[dict[str, Any]]:
    history = deepcopy(redrive_fixture(name)["history"])
    change(history)
    return history


REUSED_TIMES = ["2026-11-03T00:00:00+00:00", "2026-11-03T00:04:59.999999+00:00"]


@pytest.mark.parametrize("name", sorted(SUCCESSOR_WORKFLOWS))
@pytest.mark.parametrize("reused_at", REUSED_TIMES)
def test_valid_retiming_of_reused_events_changes_nothing(name: str, reused_at: str) -> None:
    def retime(history: list[dict[str, Any]]) -> None:
        for item in history:
            if "reused_recorded_at" in item["payload"]:
                item["payload"]["reused_recorded_at"] = reused_at

    assert commands(name, changed(name, retime)) == commands(name)


def test_the_delivery_time_reaches_the_budget() -> None:
    def later(history: list[dict[str, Any]]) -> None:
        for item in history:
            if item["event_type"] == "CooperativeCancellationDelivered":
                item["recorded_at"] = "2026-11-03T00:05:20+00:00"

    assert commands(CANCELLATION, changed(CANCELLATION, later)) == [CompleteWorkflow(11.0)]
