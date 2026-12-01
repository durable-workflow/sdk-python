from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import workflow
from durable_workflow.workflow import WorkflowContext, query_state
from tests.business_clock_workflows import SelectionBusinessClockWorkflow
from tests.test_business_replay_clock import result

FIXTURE = Path(__file__).parent / "fixtures/replay_regressions/business-clock-selection-decision.json"
DECISION = "2026-11-01T00:00:04.123456+00:00"
WINNER = {"winner": "first", "portable": DECISION, "unchanged_prefix": True}


def selection_history() -> list[dict[str, Any]]:
    return json.loads(FIXTURE.read_text(encoding="utf-8"))["history"]


def test_selection_replay_and_query_bind_the_same_decision_without_borrowing_a_later_suffix() -> None:
    events = selection_history()
    prefix = events[:-1]
    assert result(prefix, SelectionBusinessClockWorkflow) == WINNER
    assert result(events, SelectionBusinessClockWorkflow) == WINNER
    assert query_state(
        SelectionBusinessClockWorkflow, prefix, [], "selection", payload_codec="avro",
    ) == {**WINNER, "callback": DECISION}
    assert query_state(
        SelectionBusinessClockWorkflow, events, [], "selection", payload_codec="avro",
    ) == {**WINNER, "callback": None}


def test_selection_decision_accepts_the_native_history_timestamp() -> None:
    events = selection_history()
    marker = events[3]
    marker["timestamp"] = marker.pop("recorded_at")
    assert result(events, SelectionBusinessClockWorkflow) == WINNER


@pytest.mark.parametrize("case", [
    "invalid", "missing", "native-invalid", "copied", "early", "duplicate-terminal", "crossed-reference",
    "terminal-kind-alias",
])
def test_selection_result_survives_an_unproved_decision_time(case: str) -> None:
    events = selection_history()
    marker = events[3]
    if case == "invalid":
        marker["recorded_at"] = "2026-11-01T00:00:04.123456"
    elif case == "missing":
        marker.pop("recorded_at")
    elif case == "native-invalid":
        marker["timestamp"] = "malformed"
    elif case == "copied":
        marker["payload"]["reused_from_run_id"] = "original"
    elif case == "early":
        events[2], events[3] = events[3], events[2]
    elif case == "duplicate-terminal":
        events.insert(3, deepcopy(events[2]))
    elif case == "crossed-reference":
        events[-1]["id"] = events[2]["id"]
    else:
        events[2]["type"] = "ActivityFailed"
    for sequence, event in enumerate(events, 1):
        event["sequence"] = sequence
    assert result(events, SelectionBusinessClockWorkflow) == {**WINNER, "portable": None}


@pytest.mark.parametrize("resume_step,expected", [(None, None), (1, DECISION), (2, None)])
def test_redrive_requires_a_proved_resume_boundary_for_a_fresh_selection(
    resume_step: int | None, expected: str | None,
) -> None:
    events = selection_history()
    events.insert(0, {
        "event_type": "WorkflowStarted",
        "recorded_at": "2026-11-01T00:00:00.000000Z",
        "payload": {
            "recovery_kind": "redrive",
            "workflow_instance_id": "selection-instance",
            "workflow_run_id": "selection-successor",
            "workflow_command_id": "selection-start",
            "continued_from_run_id": "selection-original",
            "workflow_link_id": "selection-redrive-link",
            "replayed_started_at": "2026-10-31T23:59:00.123456Z",
            "resume_step_sequence": resume_step,
        },
    })
    for sequence, event in enumerate(events, 1):
        event["sequence"] = sequence
    assert result(events, SelectionBusinessClockWorkflow) == {**WINNER, "portable": expected}


@workflow.defn(name="tests.replay.selection-with-fixed-clock")
class FixedClockSelectionWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        before = ctx.now()
        selected = yield from SelectionBusinessClockWorkflow().run(ctx)
        return {**selected, "legacy": [instant.isoformat() for instant in (before, ctx.now())]}


def test_a_selection_decision_leaves_the_existing_fixed_clock_at_start() -> None:
    events = selection_history()
    events.insert(0, {"event_type": "WorkflowStarted", "recorded_at": "2026-11-01T00:00:00.123456Z", "payload": {}})
    for sequence, event in enumerate(events, 1):
        event["sequence"] = sequence
    assert result(events, FixedClockSelectionWorkflow) == {
        **WINNER, "legacy": ["2026-11-01T00:00:00.123456+00:00"] * 2,
    }
