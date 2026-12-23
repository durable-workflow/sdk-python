"""ctx.now() is the time the last step ended, on the first run and on every replay."""
from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import serializer
from durable_workflow.errors import NonDeterministicReplayError
from durable_workflow.testing import WorkflowEnvironment
from durable_workflow.workflow import CompleteWorkflow, ScheduleActivity, replay
from tests.now_workflows import ReminderWorkflow, StepsWorkflow

FIXTURES = Path(__file__).parent / "fixtures/replay_regressions"


def recorded(name: str) -> tuple[list[dict[str, Any]], Any]:
    fixture = json.loads((FIXTURES / f"{name}.json").read_text())
    return fixture["history"], fixture["expected"]["command_sequence"][0]["result"]


def until(history: list[dict[str, Any]], kind: str) -> list[dict[str, Any]]:
    """The history that the workflow task had which went on after this event."""
    return history[:next(index for index, event in enumerate(history) if event["event_type"] == kind) + 1]


def test_a_new_run_takes_the_way_of_the_right_time() -> None:
    history, _ = recorded("now-was-the-start-of-the-run")
    [command] = replay(ReminderWorkflow, until(history, "TimerFired"), []).commands
    assert isinstance(command, ScheduleActivity) and command.arguments == ["late"]


def test_a_run_of_the_previous_release_keeps_its_way() -> None:
    history, result = recorded("now-was-the-start-of-the-run")
    for kind in ("SideEffectRecorded", "SignalApplied"):
        commands = replay(ReminderWorkflow, until(history, kind), []).commands
        assert not any(isinstance(command, ScheduleActivity) for command in commands)
    assert result == ["early", False]
    assert replay(ReminderWorkflow, history, []).commands == [CompleteWorkflow(result)]


def test_another_change_still_reports_the_first_difference() -> None:
    history, _ = recorded("now-was-the-start-of-the-run")
    changed = deepcopy(until(history, "SideEffectRecorded"))
    changed[-1] = {"event_type": "TimerScheduled", "sequence": 5, "payload": {"sequence": 2, "delay_seconds": 9}}
    with pytest.raises(NonDeterministicReplayError, match="activity"):
        replay(ReminderWorkflow, changed, [])


def test_the_start_that_a_task_names_counts_only_for_the_previous_release() -> None:
    class Entry:
        def run(self, ctx: Any) -> Any:
            if ctx.replay_now() == ctx.start_time:
                yield ctx.schedule_activity("same", [])
            else:
                yield ctx.side_effect(lambda: "earlier")
            return "done"

    entry = {"schema": "durable-workflow.worker-replay-clock/v1", "workflow_run_id": "run-1",
             "started_at": "2026-12-23T11:21:35.814000Z", "source": "run_started_at"}
    history = until(recorded("now-after-each-step")[0], "WorkflowStarted")
    [command] = replay(Entry, history, [], run_id="run-1", replay_clock_entry=entry).commands
    assert isinstance(command, ScheduleActivity)
    side_effect = {"sequence": 1, "result": serializer.envelope("earlier")}
    history.append({"event_type": "SideEffectRecorded", "payload": side_effect})
    commands = replay(Entry, history, [], run_id="run-1", replay_clock_entry=entry).commands
    assert commands == [CompleteWorkflow("done")]


def test_the_test_environment_moves_on_with_its_timers() -> None:
    environment = WorkflowEnvironment()
    environment.register_activity_result("tests.now.work", "late")
    environment.signal("paid")
    assert environment.execute_workflow(ReminderWorkflow) == ["late", True]


def test_every_step_of_a_live_history_keeps_its_time() -> None:
    history, result = recorded("now-after-each-step")
    assert list(result.values()) == sorted(result.values())
    assert result["side effect"] == result["activity"]
    satisfied = next(e for e in history if e["event_type"] == "ConditionWaitSatisfied")["payload"]
    assert result["condition"] == satisfied["condition_wait_resolution_clock"]["resolved_at"].replace("Z", "+00:00")
    assert replay(StepsWorkflow, history, []).commands == [CompleteWorkflow(result)]
