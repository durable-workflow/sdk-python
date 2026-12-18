"""A sticky-cached ``SignalReceived`` gains its late ``workflow_sequence`` (sdk-python #573).

Native presents ``workflow_sequence`` on a worker's ``SignalReceived`` once the
view holds the signal's application (Server #1878,
``docs/contracts/signal-received-late-sequence.md``). A sticky suffix or tail
starts after the events the worker already holds, so the cached receipt keeps
its earlier form. Replay binds a receipt that names a selection-group
condition wait to that wait, so a stale receipt replays differently from a
cold read of the same history.
"""

from __future__ import annotations

import copy
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import (
    Client,
    Worker,
    _condition_input_order,
    _condition_resolution_clock,
    serializer,
    workflow,
)
from durable_workflow._late_signal_sequence import refresh_retained, same_event, same_events
from durable_workflow._workflow_task_history import (
    TrackedWorkflowTaskHistory,
    WorkflowTaskInput,
    WorkflowTaskTurn,
)
from durable_workflow.workflow import ScheduleActivity, SelectionResult, WorkflowContext, replay

KEY = ("workflow", "run", "build")
SIGNAL_ID = "signal-1"
COMMAND_ID = "signal-command-1"
#: History sequence of the receipt: the last event the first claim read.
RECEIPT = 7


@workflow.defn(name="sdk.sticky-late-signal-sequence")
class AwaitedSelectionConditionWorkflow:
    """Observes its state between the selection and awaiting the losing condition."""

    def __init__(self) -> None:
        self.value = "before-signal"

    @workflow.signal("change-value")
    def change_value(self, value: str) -> None:
        self.value = value

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        selected: SelectionResult = yield ctx.select({
            "condition": ctx.wait_condition(lambda: self.value == "after-signal", key="ready"),
            "winner": ctx.schedule_activity("winner", []),
        })
        yield ctx.schedule_activity("mid", [])
        seen = self.value
        result = yield selected.handles["condition"].await_result()
        yield ctx.schedule_activity("successor", [seen, result])
        return self.value


def _member(index: int, key: str, kind: str) -> dict[str, Any]:
    entry = {
        "parallel_group_id": "select-calls:1:2", "parallel_group_kind": "mixed", "parallel_group_mode": "select",
        "parallel_group_base_sequence": 1, "parallel_group_size": 2, "parallel_group_index": index,
        "selection_member_key": key, "selection_member_index": index, "selection_member_base_sequence": index + 1,
        "selection_member_size": 1, "selection_member_kind": kind,
    }
    return {**entry, "parallel_group_path": [entry]}


CONDITION = _member(0, "condition", "condition")
WINNER = _member(1, "winner", "activity")


def _receipt() -> dict[str, Any]:
    return {"event_type": "SignalReceived", "workflow_command_id": COMMAND_ID, "payload": {
        "workflow_command_id": COMMAND_ID, "signal_id": SIGNAL_ID, "workflow_instance_id": "workflow",
        "workflow_run_id": "run", "signal_name": "change-value", "signal_wait_id": None,
        "arguments": serializer.envelope(["after-signal"]), "payload_codec": serializer.AVRO_CODEC,
    }}


def _signal_applied(sequence: int | None) -> dict[str, Any]:
    payload: dict[str, Any] = {"workflow_command_id": COMMAND_ID, "signal_id": SIGNAL_ID,
                               "signal_name": "change-value", "value": serializer.envelope(["after-signal"])}
    if sequence is not None:
        payload["sequence"] = sequence
    return {"event_type": "SignalApplied", "workflow_command_id": COMMAND_ID, "payload": payload}


def _condition_satisfied() -> dict[str, Any]:
    return {"id": "condition-satisfied", "event_type": "ConditionWaitSatisfied", "payload": {
        "sequence": 1, "condition_wait_id": "condition-1", "condition_key": "ready",
        "workflow_signal_id": SIGNAL_ID, "signal_name": "change-value", **CONDITION,
    }}


def _number(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    for sequence, event in enumerate(events, 1):
        event["sequence"] = sequence
    return events


def _first_claim() -> list[dict[str, Any]]:
    """The history a claim read before the signal was applied: the receipt has no member."""
    return _number([
        {"event_type": "WorkflowStarted", "payload": {"workflow_type": "sdk.sticky-late-signal-sequence"}},
        {"id": "condition-opened", "event_type": "ConditionWaitOpened", "payload": {
            "sequence": 1, "condition_wait_id": "condition-1", "condition_key": "ready", **CONDITION}},
        {"event_type": "ActivityScheduled", "payload": {
            "sequence": 2, "activity_type": "winner", "activity_execution_id": "activity-winner", **WINNER}},
        {"id": "winner-completed", "event_type": "ActivityCompleted", "payload": {
            "sequence": 2, "activity_type": "winner", "activity_execution_id": "activity-winner",
            "result": serializer.envelope("winner-value"), "payload_codec": serializer.AVRO_CODEC, **WINNER}},
        {"event_type": "SelectionResolved", "payload": {
            "selection_group_id": "select-calls:1:2", "selection_group_base_sequence": 1,
            "selection_group_size": 2, "member_key": "winner", "member_index": 1, "member_base_sequence": 2,
            "member_size": 1, "operation_kind": "activity", "operation_identity": "activity-winner",
            "outcome": "completed", "resolution_event_id": "winner-completed",
            "resolution_event_type": "ActivityCompleted"}},
        {"event_type": "ActivityScheduled", "payload": {
            "sequence": 3, "activity_type": "mid", "activity_execution_id": "activity-mid"}},
        _receipt(),
    ])


def _applied(*application: dict[str, Any]) -> list[dict[str, Any]]:
    """The history after the claim that applied the signal and the next activity result."""
    return _number([
        *_first_claim(),
        *copy.deepcopy(list(application)),
        {"event_type": "MessageCursorAdvanced", "payload": {
            "stream_key": "instance:workflow", "previous_position": 0, "new_position": 1}},
        {"event_type": "ActivityCompleted", "payload": {
            "sequence": 3, "activity_type": "mid", "activity_execution_id": "activity-mid",
            "result": serializer.envelope(None), "payload_codec": serializer.AVRO_CODEC}},
    ])


def _presented(history: list[dict[str, Any]], sequence: int | None) -> list[dict[str, Any]]:
    """Native's worker view of ``history``: the receipt carries the late member when it has one."""
    presented = copy.deepcopy(history)
    if sequence is not None:
        presented[RECEIPT - 1]["payload"]["workflow_sequence"] = sequence
    return presented


def _commands(history: list[dict[str, Any]]) -> list[tuple[str, Any]]:
    outcome = replay(AwaitedSelectionConditionWorkflow, copy.deepcopy(history), [])
    return [(command.activity_type, command.arguments) for command in outcome.commands
            if isinstance(command, ScheduleActivity)]


def _warm_worker(client: Any, *, suffixes: bool = True) -> Worker:
    worker = Worker(client, task_queue="q", worker_id="holder", build_id="build", sticky_cache_capacity=2)
    worker._sticky_history_suffix_supported = suffixes
    assert worker._sticky_cache.remember(KEY, _first_claim())
    return worker


def _suffix_task(events: list[dict[str, Any]], last: int) -> dict[str, Any]:
    return {"task_id": "current-task", "workflow_id": "workflow", "run_id": "run", "workflow_task_attempt": 1,
            "history_events": events, "sticky_replay_mode": "sticky_hit_expected",
            "history_after_sequence": RECEIPT, "history_last_sequence": last, "last_history_sequence": last,
            "next_history_page_token": None}


def test_a_stale_receipt_binds_differently_from_a_cold_read() -> None:
    """The hazard itself: the late member changes what the selection condition replays."""
    applied = _applied(_condition_satisfied())
    assert _commands(_presented(applied, None)) == [("successor", ["after-signal", True])]
    assert _commands(_presented(applied, 1)) == [("successor", ["before-signal", True])]


@pytest.mark.asyncio
async def test_a_sticky_suffix_fills_in_the_cached_receipt_from_its_condition_wait() -> None:
    client = AsyncMock(spec=Client)
    worker = _warm_worker(client)
    cold = _presented(_applied(_condition_satisfied()), 1)
    loaded = await worker._load_workflow_claim_history(_suffix_task(cold[RECEIPT:], len(cold)))
    client.workflow_task_history.assert_not_awaited()
    assert worker.sticky_cache_metrics()["hit"] == 1
    assert _commands(loaded) == _commands(cold) == [("successor", ["before-signal", True])]
    assert loaded == cold


@pytest.mark.asyncio
async def test_a_sticky_suffix_takes_the_signal_applied_sequence() -> None:
    client = AsyncMock(spec=Client)
    worker = _warm_worker(client)
    cold = _presented(_applied(_signal_applied(1), _condition_satisfied()), 1)
    loaded = await worker._load_workflow_claim_history(_suffix_task(cold[RECEIPT:], len(cold)))
    client.workflow_task_history.assert_not_awaited()
    assert loaded == cold
    assert _commands(loaded) == _commands(cold)


@pytest.mark.asyncio
async def test_a_full_history_read_keeps_the_later_copy_on_a_sticky_hit() -> None:
    client = AsyncMock(spec=Client)
    worker = _warm_worker(client, suffixes=False)
    cold = _presented(_applied(_condition_satisfied()), 1)
    task = _suffix_task(cold, len(cold))
    del task["history_after_sequence"], task["history_last_sequence"]
    loaded = await worker._load_workflow_claim_history(task)
    client.workflow_task_history.assert_not_awaited()
    assert worker.sticky_cache_metrics()["hit"] == 1
    assert worker.sticky_cache_metrics()["forced_cold_replay"] == 0
    assert loaded == cold


@pytest.mark.asyncio
async def test_a_resumed_tail_fills_in_the_receipt_before_its_offset() -> None:
    client = AsyncMock(spec=Client)
    worker = _warm_worker(client, suffixes=False)
    assert worker._sticky_cache.remember(KEY, _first_claim(), resume_token="cached-cursor", resume_offset=RECEIPT)
    cold = _presented(_applied(_condition_satisfied()), 1)
    client.workflow_task_history.return_value = {"history_events": cold[RECEIPT:], "next_history_page_token": None}
    task = _suffix_task(cold[:2], len(cold))
    del task["history_after_sequence"], task["history_last_sequence"]
    loaded = await worker._load_workflow_claim_history(task)
    assert client.workflow_task_history.await_args.kwargs["next_history_page_token"] == "cached-cursor"
    assert worker.sticky_cache_metrics()["hit"] == 1
    assert loaded == cold


@pytest.mark.asyncio
async def test_a_tracked_sticky_prefix_fills_in_the_cached_receipt() -> None:
    client = AsyncMock(spec=Client)
    worker = _warm_worker(client)
    worker._staged_turns_registered = True
    cold = _presented(_applied(_condition_satisfied()), 1)
    turn = WorkflowTaskTurn(1, 1, None)
    client.tracked_workflow_task_history.return_value = TrackedWorkflowTaskHistory(
        "current-task", 1, len(cold), turn, tuple(_first_claim() + copy.deepcopy(cold[RECEIPT:])), (turn,),
        (WorkflowTaskInput(RECEIPT + 1, 1),), None,
    )
    task = _suffix_task(cold[RECEIPT:], len(cold))
    task["workflow_task_turn"] = {"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": None}
    loaded = await worker._load_workflow_claim_history(task)
    assert client.tracked_workflow_task_history.await_count == 1
    assert client.tracked_workflow_task_history.await_args.kwargs["cached_prefix"] == _first_claim()
    assert loaded == cold
    assert list(task["_tracked_turn_history"].events) == cold


@pytest.mark.asyncio
async def test_an_undetermined_member_on_a_selection_condition_rereads_the_history() -> None:
    """A SignalApplied without a sequence does not say whether Native shows the condition wait's sequence."""
    client = AsyncMock(spec=Client)
    worker = _warm_worker(client)
    cold = _presented(_applied(_signal_applied(None), _condition_satisfied()), 1)
    client.workflow_task_history.return_value = {"history_events": cold, "next_history_page_token": None}
    loaded = await worker._load_workflow_claim_history(_suffix_task(cold[RECEIPT:], len(cold)))
    assert client.workflow_task_history.await_args.kwargs["next_history_page_token"] == "MA=="
    assert worker.sticky_cache_metrics()["hit"] == 0
    assert worker.sticky_cache_metrics()["forced_cold_replay"] == 1
    assert loaded == cold


@pytest.mark.asyncio
async def test_a_tracked_prefix_rereads_a_snapshot_it_cannot_bring_up_to_date() -> None:
    client = AsyncMock(spec=Client)
    worker = _warm_worker(client)
    worker._staged_turns_registered = True
    cold = _presented(_applied(_signal_applied(None), _condition_satisfied()), 1)
    turn = WorkflowTaskTurn(1, 1, None)
    inputs = (WorkflowTaskInput(RECEIPT + 1, 1),)
    client.tracked_workflow_task_history.side_effect = [
        TrackedWorkflowTaskHistory("current-task", 1, len(cold), turn,
                                   tuple(_first_claim() + copy.deepcopy(cold[RECEIPT:])), (turn,), inputs, None),
        TrackedWorkflowTaskHistory("current-task", 1, len(cold), turn, tuple(cold), (turn,), inputs, None),
    ]
    task = _suffix_task(cold[RECEIPT:], len(cold))
    task["workflow_task_turn"] = {"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": None}
    loaded = await worker._load_workflow_claim_history(task)
    assert [call.kwargs for call in client.tracked_workflow_task_history.await_args_list] == [
        {"cached_prefix": _first_claim(), "refresh_page_token": None},
        {"refresh_page_token": "MA=="},
    ]
    assert worker.sticky_cache_metrics()["hit"] == 0
    assert worker.sticky_cache_metrics()["forced_cold_replay"] == 1
    assert worker._sticky_cache.lookup(KEY) is None
    assert loaded == cold


def test_a_tracked_view_shows_the_member_only_once_an_applying_event_is_a_turn_input() -> None:
    history = _applied(_condition_satisfied())
    assert refresh_retained(history, retained=RECEIPT, appended=RECEIPT, inputs=set()) == history
    assert refresh_retained(history, retained=RECEIPT, appended=RECEIPT, inputs={RECEIPT + 1}) == _presented(
        history, 1,
    )


def test_only_events_read_after_the_receipt_decide_its_member() -> None:
    history = _applied(_condition_satisfied())
    # The application was already in the view that left the receipt without
    # the member, so Native shows none.
    assert refresh_retained(history, retained=RECEIPT, appended=RECEIPT + 1) == history
    # A receipt that already has the member keeps it.
    presented = _presented(history, 5)
    assert refresh_retained(presented, retained=RECEIPT, appended=RECEIPT) == presented


def test_a_retained_receipt_is_copied_not_changed() -> None:
    history = _applied(_condition_satisfied())
    refreshed = refresh_retained(history, retained=RECEIPT, appended=RECEIPT)
    assert refreshed is not None and refreshed[RECEIPT - 1]["payload"]["workflow_sequence"] == 1
    assert "workflow_sequence" not in history[RECEIPT - 1]["payload"]
    assert all(refreshed[index] is history[index] for index in range(len(history)) if index != RECEIPT - 1)


def test_an_undetermined_member_off_any_selection_condition_leaves_the_receipt() -> None:
    """Replay reads the member only to bind the receipt to a selection-group condition wait."""
    history = _applied(_signal_applied(None), _condition_satisfied())
    for event in history:
        if event["event_type"] in ("ConditionWaitOpened", "ConditionWaitSatisfied"):
            for name in CONDITION:
                event["payload"].pop(name)
    assert refresh_retained(history, retained=RECEIPT, appended=RECEIPT) == history


def test_a_signal_applied_without_a_sequence_and_no_condition_wait_shows_no_member() -> None:
    history = _applied(_signal_applied(None))
    assert refresh_retained(history, retained=RECEIPT, appended=RECEIPT) == history


@pytest.mark.parametrize("marking", [
    {_condition_input_order.CAPABILITY: _condition_input_order.ORDER},
    {_condition_resolution_clock.POLICY_FIELD: _condition_resolution_clock.POLICY},
])
def test_a_marked_selection_condition_can_consume_a_signal_without_naming_it(marking: dict[str, str]) -> None:
    history = _applied()
    history[1]["payload"].update(marking)
    assert refresh_retained(history, retained=RECEIPT, appended=RECEIPT) is None
    unmarked = _applied()
    assert refresh_retained(unmarked, retained=RECEIPT, appended=RECEIPT) == unmarked


def test_a_fresh_read_may_add_only_the_late_member() -> None:
    retained = _first_claim()[RECEIPT - 1]
    fresh = _presented(_first_claim(), 1)[RECEIPT - 1]
    assert same_event(retained, fresh)
    assert same_events([retained], [fresh])
    assert not same_event(fresh, retained)
    assert not same_events([retained], [])
    for change in (
        lambda event: event["payload"].update(workflow_sequence="1"),
        lambda event: event["payload"].update(workflow_sequence=True),
        lambda event: event["payload"].update(workflow_sequence=None),
        lambda event: event["payload"].update(signal_name="other"),
        lambda event: event.update(workflow_command_id="other"),
        lambda event: event.update(recorded_at="2026-12-18T00:00:00Z"),
        lambda event: event.update(event_type="SignalApplied"),
    ):
        changed = copy.deepcopy(fresh)
        change(changed)
        assert not same_event(retained, changed)
    opened = _first_claim()[1]
    assert not same_event(opened, {**opened, "payload": {**opened["payload"], "workflow_sequence": 1}})
