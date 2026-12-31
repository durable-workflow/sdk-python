"""``WorkflowContext.history_budget()`` records the Server's history budget (sdk-python#599)."""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import HistoryBudget, Worker, serializer, workflow
from durable_workflow.client import Client
from durable_workflow.errors import NonDeterministicReplayError
from durable_workflow.workflow import (
    HISTORY_BUDGET_RECORD_TYPE,
    CompleteWorkflow,
    ContinueAsNew,
    RecordHistoryBudget,
    RecordSideEffect,
    WorkflowContext,
    commands_to_server_commands,
    replay,
)

TASK = {
    "total_history_events": 41, "last_history_sequence": 41, "history_size_bytes": 28_547, "history_fan_out": 2,
    "continue_as_new_recommended": True, "history_budget_pressure": "continue_as_new_recommended",
    "history_budget_pressure_dimensions": ["event_count", "fan_out"],
}
RECORD = {
    "type": HISTORY_BUDGET_RECORD_TYPE, "event_count": 41, "size_bytes": 28_547, "fan_out": 2,
    "continue_as_new_recommended": True, "pressure": "continue_as_new_recommended",
    "pressure_dimensions": ["event_count", "fan_out"],
}


@workflow.defn(name="tests.history-budget.reader")
class BudgetReader:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        budget = yield ctx.history_budget()
        assert isinstance(budget, HistoryBudget)
        if budget.continue_as_new_recommended:
            return ctx.continue_as_new("successor")
        return {"event_count": budget.event_count, "size_bytes": budget.size_bytes, "pressure": budget.pressure}


@workflow.defn(name="tests.history-budget.side-effect")
class SideEffectReader:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        return (yield ctx.side_effect(lambda: "not a budget"))


def recorded(value: Any, *, sequence: int = 1) -> dict[str, Any]:
    return {"event_type": "SideEffectRecorded", "payload": {
        "sequence": sequence, "result": serializer.envelope(value), "payload_codec": serializer.AVRO_CODEC,
    }}


def started(sequence: int) -> dict[str, Any]:
    return {"event_type": "WorkflowStarted", "sequence": sequence, "payload": {}}


def test_the_first_run_records_the_tasks_figures_and_the_workflow_reads_them() -> None:
    outcome = replay(BudgetReader, [], [], history_budget_task=TASK)
    record, successor = outcome.commands
    assert isinstance(record, RecordHistoryBudget) and isinstance(record, RecordSideEffect)
    assert record.result == RECORD
    assert isinstance(successor, ContinueAsNew) and successor.arguments == ["successor"]
    [wire, _] = commands_to_server_commands(outcome.commands, "queue")
    assert wire["type"] == "record_side_effect"
    assert serializer.decode(wire["result"], codec=serializer.AVRO_CODEC) == RECORD


def test_replay_returns_the_recorded_reading_whatever_the_task_now_says() -> None:
    quiet = {**RECORD, "continue_as_new_recommended": False, "pressure": "ok", "pressure_dimensions": [],
             "event_count": 7, "size_bytes": None, "fan_out": None}
    outcome = replay(BudgetReader, [recorded(quiet)], [], history_budget_task=TASK)
    assert outcome.commands == [CompleteWorkflow({"event_count": 7, "size_bytes": None, "pressure": "ok"})]


@pytest.mark.parametrize("value", [
    "not a budget",
    {**RECORD, "type": "something-else"},
    {key: value for key, value in RECORD.items() if key != "fan_out"},
    {**RECORD, "extra": 1},
    {**RECORD, "event_count": -1},
    {**RECORD, "event_count": True},
    {**RECORD, "size_bytes": "large"},
    {**RECORD, "continue_as_new_recommended": 1},
    {**RECORD, "pressure": "critical"},
    {**RECORD, "pressure_dimensions": ["memory"]},
    {**RECORD, "pressure_dimensions": "event_count"},
])
def test_a_recorded_side_effect_that_is_not_a_reading_is_a_replay_fault(value: Any) -> None:
    with pytest.raises(NonDeterministicReplayError, match="history_budget_record_mismatch") as raised:
        replay(BudgetReader, [recorded(value, sequence=1)], [], history_budget_task=TASK)
    assert raised.value.reason == "history_budget_record_mismatch"
    assert raised.value.workflow_sequence == 1


def test_a_reading_replayed_by_an_ordinary_side_effect_is_its_raw_record() -> None:
    assert replay(SideEffectReader, [recorded(RECORD)], []).commands == [CompleteWorkflow(RECORD)]


def test_without_server_figures_the_reading_counts_the_received_history() -> None:
    history = [started(1), {"event_type": "TimerFired", "sequence": 5, "payload": {"sequence": 2}}]
    budget = HistoryBudget._from_task({}, history)
    assert budget == HistoryBudget(event_count=5)
    assert HistoryBudget._from_task({}, [started(1), started(2), started(3)]).event_count == 3
    assert HistoryBudget._from_task({"last_history_sequence": 12}, history).event_count == 12
    outcome = replay(BudgetReader, [], [])
    assert outcome.commands[0].result == {
        "type": HISTORY_BUDGET_RECORD_TYPE, "event_count": 0, "size_bytes": None, "fan_out": None,
        "continue_as_new_recommended": False, "pressure": None, "pressure_dimensions": [],
    }


def test_malformed_server_figures_fall_back() -> None:
    budget = HistoryBudget._from_task({
        "total_history_events": "41", "history_size_bytes": -1, "history_fan_out": True,
        "continue_as_new_recommended": "yes", "history_budget_pressure": "critical",
        "history_budget_pressure_dimensions": ["event_count", "memory", 3],
    }, [started(1), started(2)])
    assert budget == HistoryBudget(event_count=2, pressure_dimensions=("event_count",))
    assert HistoryBudget._from_task({**TASK, "history_budget_pressure_dimensions": "event_count"}, []) \
        .pressure_dimensions == ()


def test_a_query_rebuild_never_authors_a_reading() -> None:
    from durable_workflow.workflow import query_state

    @workflow.defn(name="tests.history-budget.query")
    class Queried:
        def __init__(self) -> None:
            self.reading: Any = "unset"

        @workflow.query("reading")
        def current(self) -> Any:
            return self.reading

        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            budget = yield ctx.history_budget()
            self.reading = budget.event_count
            yield ctx.wait_condition(lambda: False)

    assert query_state(Queried, [], [], "reading", []) == "unset"
    assert query_state(Queried, [recorded(RECORD)], [], "reading", []) == 41


def test_the_worker_records_the_claimed_tasks_figures() -> None:
    async def claim() -> list[dict[str, Any]]:
        worker = Worker(AsyncMock(spec=Client), task_queue="budget", workflows=[BudgetReader])
        commands = await worker._run_workflow_task({
            "task_id": "task", "workflow_type": "tests.history-budget.reader", "workflow_task_attempt": 1,
            "workflow_id": "budget-1", "run_id": "run-1", "payload_codec": "avro",
            "history_events": [{"sequence": n, "event_type": "StartAccepted", "payload": {}} for n in range(1, 42)],
            "arguments": serializer.envelope([], codec="avro"), **TASK,
        })
        assert commands is not None
        return commands

    commands = asyncio.run(claim())
    assert [command["type"] for command in commands] == ["record_side_effect", "continue_as_new"]
    assert serializer.decode(commands[0]["result"], codec="avro") == RECORD


def test_the_context_returns_a_side_effect_command() -> None:
    command = WorkflowContext().history_budget()
    assert isinstance(command, RecordHistoryBudget)
    assert command.result is None
