"""Selection pairs Native 3.67.0 added: child, group or condition against a timer (sdk-python#582).

The SDK authors any selection shape and leaves the pair check to the Server,
which lists what it admits in ``server_capabilities.selection_member_pairs``.
These tests pin the wire shapes Native's own tests use, the losing timer's
cancellation, and the receipt-ordered condition's decision when a timer's
fire is only a ``SelectionCandidateReady``.
"""

from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import Replayer, workflow
from durable_workflow.workflow import commands_to_server_commands, replay
from tests.integration.test_selection_pairs import PAIRS, SelectionPairsWorkflow

FIXTURES = Path(__file__).parent / "fixtures" / "replay_regressions"
CASES = (
    "child-beats-timer", "group-beats-timer", "condition-beats-timer", "timer-beats-child", "timer-beats-group",
    "timer-beats-condition", "ordered-condition-wins", "ordered-timer-wins", "scoped-child-beats-timer",
    "scoped-timer-beats-child", "scoped-timer-beats-group", "scoped-timer-beats-condition",
)


def export(case: str) -> dict[str, Any]:
    return json.loads((FIXTURES / f"selection-pair-native-{case}.json").read_text())  # type: ignore[no-any-return]


def wire(case: str, history: list[dict[str, Any]] | None = None, **options: Any) -> list[dict[str, Any]]:
    outcome = replay(SelectionPairsWorkflow, history or [], [case], run_id="run-one", payload_codec="avro", **options)
    return commands_to_server_commands(outcome.commands, "queue", size_warning=None)


def selection(command: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(command.get(key) for key in (
        "parallel_group_id", "parallel_group_base_sequence", "parallel_group_size", "parallel_group_index",
        "selection_member_key", "selection_member_index", "selection_member_base_sequence",
        "selection_member_size", "selection_member_kind",
    ))


def test_a_child_and_a_timer_go_out_as_one_two_member_selection() -> None:
    child, timer = wire("child-beats-timer")
    assert (child["type"], timer["type"]) == ("start_child_workflow", "start_timer")
    assert selection(child) == ("select-calls:1:2", 1, 2, 0, "child", 0, 1, 1, "child")
    assert selection(timer) == ("select-calls:1:2", 1, 2, 1, "delay", 1, 2, 1, "timer")


def test_a_group_of_children_and_a_timer_match_natives_selection_shape() -> None:
    # Native's selection_pairs test authors select([all([child, child]), timer]) this way.
    first, second, timer = wire("group-beats-timer")
    assert [command["type"] for command in (first, second, timer)] == [
        "start_child_workflow", "start_child_workflow", "start_timer",
    ]
    for offset, child in enumerate((first, second)):
        assert selection(child["parallel_group_path"][0]) == (
            "select-calls:1:3", 1, 3, offset, "children", 0, 1, 2, "group",
        )
        assert child["parallel_group_path"][1]["parallel_group_id"] == "parallel-children:1:2"
        assert child["parallel_group_path"][1]["parallel_group_index"] == offset
    assert selection(timer) == ("select-calls:1:3", 1, 3, 2, "delay", 1, 3, 1, "timer")


def test_a_timer_and_a_condition_go_out_as_one_selection() -> None:
    timer, condition = wire("timer-beats-condition")
    assert (timer["type"], condition["type"]) == ("start_timer", "open_condition_wait")
    assert selection(timer)[-1] == "timer" and selection(condition)[-1] == "condition"
    assert "condition_wait_input_order" not in condition
    ordered = wire("ordered-timer-wins", allow_ordered_condition_inputs=True, author_ordered_condition_inputs=True)
    assert ordered[1]["condition_wait_input_order"] == "durable_receipt_order"
    assert ordered[1]["timeout_seconds"] == 3600


@pytest.mark.parametrize("case", ["child-beats-timer", "group-beats-timer", "condition-beats-timer"])
def test_the_losing_timer_is_cancelled_at_its_own_selection_position(case: str) -> None:
    # The export is the claim that completes the run: the winner is recorded,
    # and the run cancels the timer in the same completion.
    history = export(case)["history"]
    assert [event["event_type"] for event in history][-1] == "SelectionResolved"
    cancel, complete = wire(case, deepcopy(history))
    timer = next(event["payload"] for event in history if event["event_type"] == "TimerScheduled")
    assert cancel == {
        "type": "cancel_selection_operation", "selection_group_id": timer["parallel_group_id"],
        "member_key": "delay", "member_index": 1,
        # A group member makes the selection longer: the timer is at its third position.
        "member_base_sequence": 3 if case == "group-beats-timer" else 2, "member_size": 1,
        "operation_kind": "timer", "operation_identity": timer["timer_id"],
    }
    assert complete["type"] == "complete_workflow"


@pytest.mark.parametrize(("case", "satisfied"), [("ordered-condition-wins", True), ("ordered-timer-wins", False)])
def test_a_receipt_ordered_condition_decides_over_inputs_before_the_racing_timer(case: str, satisfied: bool) -> None:
    value = export(case)
    history = value["history"]
    kinds = [event["event_type"] for event in history]
    # The claim that decides: the fire is only a candidate, and no winner is recorded yet.
    cut = kinds.index("SignalApplied") + 1
    assert "SelectionResolved" not in kinds[:cut]
    candidate = history[kinds.index("SelectionCandidateReady")]["payload"]
    assert (candidate["operation_kind"], candidate["resolution_event_type"]) == ("timer", "TimerFired")
    fired = history[kinds.index("TimerFired")]
    received = history[kinds.index("SignalReceived")]
    (decision,) = wire(case, deepcopy(history[:cut]), allow_ordered_condition_inputs=True,
                       pending_condition_input=(None,))
    wait_id = history[kinds.index("ConditionWaitOpened")]["payload"]["condition_wait_id"]
    if satisfied:
        assert decision == {"type": "resolve_condition_wait", "condition_wait_id": wait_id, "satisfied": True,
                            "input_receipt_sequence": received["sequence"]}
    else:
        assert decision == {"type": "resolve_condition_wait", "condition_wait_id": wait_id, "satisfied": False,
                            "competing_resolution_event_id": fired["id"]}
    # Until the Server reports the signal applied, the condition waits for it.
    pending = wire(case, deepcopy(history[:kinds.index("SelectionCandidateReady") + 1]),
                   allow_ordered_condition_inputs=True, pending_condition_input=(received["sequence"],))
    assert pending == []


@pytest.mark.parametrize("case", CASES)
def test_native_3_67_selection_pair_exports_replay_to_their_recorded_result(case: str) -> None:
    value = export(case)
    run = value["workflow"]
    outcome = Replayer(workflows=[SelectionPairsWorkflow]).replay(
        deepcopy(value["history"]), run["input"], workflow_type=PAIRS, workflow_id=run["workflow_id"],
        run_id=run["run_id"], payload_codec="avro", cancellation_scopes=True,
    )
    expected = value["expected"]["command_sequence"][-1]["result"]
    assert outcome.commands[-1] == workflow.CompleteWorkflow(result=expected)
    winner = {"child-beats-timer": "child", "group-beats-timer": "children", "condition-beats-timer": "ready",
              "ordered-condition-wins": "ready", "scoped-child-beats-timer": "child"}.get(case, "delay")
    assert expected["winner"] == winner
    if case.startswith("scoped-"):
        assert expected["scope"] == "cancelled at handle"
        assert expected["cancelled"] == expected["scope_id"]
