"""ctx.now() is the time the last step ended, on the first run and on every replay."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from durable_workflow.testing import WorkflowEnvironment
from durable_workflow.workflow import CompleteWorkflow, replay
from tests.now_workflows import ReminderWorkflow, StepsWorkflow

FIXTURES = Path(__file__).parent / "fixtures/replay_regressions"


def recorded(name: str) -> tuple[list[dict[str, Any]], Any]:
    fixture = json.loads((FIXTURES / f"{name}.json").read_text())
    return fixture["history"], fixture["expected"]["command_sequence"][0]["result"]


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
