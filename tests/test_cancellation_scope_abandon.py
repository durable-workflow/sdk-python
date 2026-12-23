"""Scoped ``abandon`` activities on Native 3.67.0 and later (sdk-python#582)."""

from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import Replayer, workflow
from durable_workflow._cancellation_scope_history import CommittedCancellationScopeHistory
from tests.applied_messages import applied
from tests.integration.test_cancellation_scope_abandon import ABANDON, ScopeAbandonWorkflow
from tests.test_cancellation_scope_native import opening, started

FIXTURES = Path(__file__).parent / "fixtures" / "scope_abandon"
CASES = ("handle", "direct", "finished")


def export(case: str) -> dict[str, Any]:
    value: dict[str, Any] = json.loads((FIXTURES / f"{case}.json").read_text())
    # The runs ended in the task that applied their last signal.
    return {**value, "history": applied(value["history"])}


def replay(value: dict[str, Any]) -> workflow.ReplayOutcome:
    run = value["workflow"]
    return Replayer(workflows=[ScopeAbandonWorkflow]).replay(
        deepcopy(value["history"]), run["input"], workflow_type=ABANDON, workflow_id=run["workflow_id"],
        run_id=run["run_id"], payload_codec="avro", cancellation_scopes=True,
    )


def kinds(value: dict[str, Any]) -> list[str]:
    return [event["event_type"] for event in value["history"]]


def author(cls: type, history: list[dict[str, Any]]) -> workflow.ReplayOutcome:
    return workflow.replay(
        cls, history, [], run_id="run-one", payload_codec="avro", allow_cancellation_scopes=True,
    )


# Authoring


class ScopedAbandon:
    def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
        def body():  # type: ignore[no-untyped-def]
            return (yield ctx.schedule_activity(
                "remote", [], cancellation_policy="abandon", schedule_to_close_timeout=60,
            ))
        return (yield from ctx.cancellation_scope(body))


def test_a_scoped_abandon_activity_joins_its_scope() -> None:
    outcome = author(ScopedAbandon, [started(), opening()])
    (command,) = workflow.commands_to_server_commands(outcome.commands, "queue", size_warning=None)
    assert command["type"] == "schedule_activity"
    assert command["cancellation_policy"] == "abandon"
    assert command["cancellation_scope_id"] == "scope-one"
    assert command["schedule_to_close_timeout"] == 60


def test_a_scoped_abandon_activity_needs_a_finite_schedule_to_close_timeout() -> None:
    class NoDeadline:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            def body():  # type: ignore[no-untyped-def]
                try:
                    yield ctx.schedule_activity("remote", [], cancellation_policy="abandon")
                except ValueError as error:
                    return str(error)
                return "scheduled"
            return (yield from ctx.cancellation_scope(body))

    outcome = author(NoDeadline, [started(), opening()])
    assert outcome.commands == [workflow.CompleteWorkflow(
        result="remote activity Abandon requires a finite positive schedule_to_close_timeout",
    )]


# Native 3.67.0 exports


def test_delivery_leaves_the_abandoned_activity_running_and_fences_nothing() -> None:
    for case in CASES:
        value = export(case)
        history = value["history"]
        (scheduled,) = [event["payload"] for event in history if event["event_type"] == "ActivityScheduled"]
        (prepared,) = [event["payload"] for event in history
                       if event["event_type"] == "CancellationScopeDeliveryPrepared"]
        assert [member["activity_execution_id"] for member in prepared["activity_members"]] == [
            scheduled["activity_execution_id"],
        ]
        assert "ActivityCancelled" not in kinds(value)
        committed = CommittedCancellationScopeHistory.read(
            history, value["workflow"]["run_id"], value["workflow"]["workflow_id"],
        )
        assert len(committed.deliveries) == 1


@pytest.mark.parametrize("case", CASES)
def test_native_3_67_abandon_exports_replay_to_their_recorded_result(case: str) -> None:
    value = export(case)
    expected = value["expected"]["command_sequence"][-1]["result"]
    assert replay(value).commands[-1] == workflow.CompleteWorkflow(result=expected)
    assert expected["cancelled"] == expected["scope_id"]


def test_an_outcome_recorded_after_the_delivery_does_not_change_the_await() -> None:
    value = export("handle")
    order = kinds(value)
    assert order.index("CancellationScopeDelivered") < order.index("ActivityCompleted")
    result = replay(value).commands[-1]
    assert isinstance(result, workflow.CompleteWorkflow)
    assert result.result["scope"] == "cancelled at handle"
    assert result.result["again"] == f"cancelled in {result.result['scope_id']}"
    assert "work" not in result.result


def test_an_outcome_recorded_before_the_delivery_is_the_awaits_result() -> None:
    value = export("finished")
    order = kinds(value)
    assert (order.index("ScopeCancellationRequested") < order.index("ActivityCompleted")
            < order.index("CancellationScopeDelivered"))
    result = replay(value).commands[-1]
    assert isinstance(result, workflow.CompleteWorkflow)
    assert result.result["work"] == f"work {value['workflow']['input'][1]} finished"
    assert result.result["cancelled"] == result.result["scope_id"]


def test_the_await_raises_without_waiting_while_the_abandoned_activity_still_runs() -> None:
    # The handle export with the signal but before the activity's result.
    value = deepcopy(export("handle"))
    value["history"] = [event for event in value["history"] if event["event_type"] != "ActivityCompleted"]
    result = replay(value).commands[-1]
    assert isinstance(result, workflow.CompleteWorkflow)
    assert result.result == export("handle")["expected"]["command_sequence"][0]["result"]


def test_the_later_result_wakes_the_run_with_nothing_new_to_do() -> None:
    value = export("direct")
    order = kinds(value)
    assert order.index("CancellationScopeDelivered") < order.index("ActivityCompleted")
    cut = order.index("ActivityCompleted") + 1
    outcome = Replayer(workflows=[ScopeAbandonWorkflow]).replay(
        deepcopy(value["history"][:cut]), value["workflow"]["input"], workflow_type=ABANDON,
        workflow_id=value["workflow"]["workflow_id"], run_id=value["workflow"]["run_id"], payload_codec="avro",
        cancellation_scopes=True,
    )
    # The run keeps waiting where it was, with nothing for the activity.
    assert outcome.commands == []

