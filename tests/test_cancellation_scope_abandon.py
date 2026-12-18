"""Scoped ``abandon`` activities on Native 3.67.0 and later (sdk-python#582)."""

from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import CancellationScopeNotSupported, Replayer, workflow
from durable_workflow._cancellation_scope import (
    CAPABILITY_V1,
    CAPABILITY_V1_ABANDON,
    CAPABILITY_V1_WAITS,
    offline_capability,
    read_capability,
    scoped_abandon_activity,
)
from durable_workflow._cancellation_scope_history import CommittedCancellationScopeHistory
from tests.integration.test_cancellation_scope_abandon import ABANDON, ScopeAbandonWorkflow
from tests.test_cancellation_scope_native import opening, started
from tests.test_cancellation_scope_waits import export as wait_export
from tests.test_cancellation_scope_waits import native_3_63

FIXTURES = Path(__file__).parent / "fixtures" / "replay_regressions"
CASES = ("handle", "direct", "finished")


def native_3_67(**change: Any) -> dict[str, Any]:
    return native_3_63(activity_cancellation_policies=["try_cancel", "wait_cancellation_completed", "abandon"],
                       **change)


def export(case: str) -> dict[str, Any]:
    return json.loads((FIXTURES / f"cancellation-scope-abandon-native-{case}.json").read_text())  # type: ignore[no-any-return]


def replay(value: dict[str, Any]) -> workflow.ReplayOutcome:
    run = value["workflow"]
    return Replayer(workflows=[ScopeAbandonWorkflow]).replay(
        deepcopy(value["history"]), run["input"], workflow_type=ABANDON, workflow_id=run["workflow_id"],
        run_id=run["run_id"], payload_codec="avro", cancellation_scopes=True,
    )


def kinds(value: dict[str, Any]) -> list[str]:
    return [event["event_type"] for event in value["history"]]


def author(cls: type, history: list[dict[str, Any]], capability: Any) -> workflow.ReplayOutcome:
    return workflow.replay(
        cls, history, [], run_id="run-one", payload_codec="avro", allow_cancellation_scope_authoring=True,
        allow_cancellation_scope_delivery=True, cancellation_scope_capability=capability,
    )


# Discovery


def test_native_3_67_lists_abandon_for_scoped_activities() -> None:
    capability = read_capability(native_3_67())
    assert capability == CAPABILITY_V1_ABANDON
    assert "abandon" in capability.activity_cancellation_policies
    assert read_capability(native_3_63()) == CAPABILITY_V1_WAITS
    assert "abandon" not in CAPABILITY_V1_WAITS.activity_cancellation_policies


# Authoring


class ScopedAbandon:
    def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
        def body():  # type: ignore[no-untyped-def]
            try:
                return (yield ctx.schedule_activity(
                    "remote", [], cancellation_policy="abandon", schedule_to_close_timeout=60,
                ))
            except CancellationScopeNotSupported as error:
                return error.reason
        return (yield from ctx.cancellation_scope(body))


def test_a_scoped_abandon_activity_joins_its_scope_when_the_server_lists_abandon() -> None:
    outcome = author(ScopedAbandon, [started(), opening()], CAPABILITY_V1_ABANDON)
    (command,) = workflow.commands_to_server_commands(outcome.commands, "queue", size_warning=None)
    assert command["type"] == "schedule_activity"
    assert command["cancellation_policy"] == "abandon"
    assert command["cancellation_scope_id"] == "scope-one"
    assert command["schedule_to_close_timeout"] == 60


@pytest.mark.parametrize("capability", [CAPABILITY_V1, CAPABILITY_V1_WAITS])
def test_a_scoped_abandon_activity_is_still_refused_without_abandon(capability: Any) -> None:
    outcome = author(ScopedAbandon, [started(), opening()], capability)
    assert outcome.commands == [workflow.CompleteWorkflow(result="cancellation_scope_activity_abandon_not_supported")]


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

    outcome = author(NoDeadline, [started(), opening()], CAPABILITY_V1_ABANDON)
    assert outcome.commands == [workflow.CompleteWorkflow(
        result="remote activity Abandon requires a finite positive schedule_to_close_timeout",
    )]


@pytest.mark.parametrize("selected", [False, True])
def test_a_refusal_recorded_on_an_older_server_still_replays(selected: bool) -> None:
    class Refused:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            def body():  # type: ignore[no-untyped-def]
                work = ctx.schedule_activity("remote", [], cancellation_policy="abandon", schedule_to_close_timeout=60)
                refusal = None
                try:
                    yield ctx.select({"delay": ctx.start_timer(1), "work": work}) if selected else work
                except CancellationScopeNotSupported as error:  # recorded on an older Server
                    refusal = error.reason
                yield ctx.start_timer(5)
                return refusal
            return (yield from ctx.cancellation_scope(body))

    timer = {"id": "event-3", "sequence": 3, "namespace": "tenant", "event_type": "TimerScheduled",
             "payload": {"sequence": 2, "delay_seconds": 5, "timer_id": "timer-one",
                         "cancellation_scope_id": "scope-one"}}
    # History goes on past the call with no scoped abandon activity in its range: it was refused.
    recorded = author(Refused, [started(), opening(), timer], CAPABILITY_V1_ABANDON)
    assert recorded.commands == []
    # At the frontier the same call schedules the activity.
    fresh = author(Refused, [started(), opening()], CAPABILITY_V1_ABANDON)
    wire = workflow.commands_to_server_commands(fresh.commands, "queue", size_warning=None)
    assert [command["type"] for command in wire] == (
        ["start_timer", "schedule_activity"] if selected else ["schedule_activity"]
    )
    assert wire[-1]["cancellation_policy"] == "abandon"


def test_offline_replay_lists_abandon_only_for_a_history_that_records_a_scoped_abandon_activity() -> None:
    assert offline_capability([started(), opening()]) == CAPABILITY_V1
    for case in CASES:
        assert offline_capability(export(case)["history"]) == CAPABILITY_V1_ABANDON, case
    assert offline_capability(wait_export("handle")["history"]) == CAPABILITY_V1_WAITS
    scheduled = {"activity": {"cancellation_policy": "abandon", "cancellation_scope_id": "scope-one"}}
    assert scoped_abandon_activity(scheduled)
    assert not scoped_abandon_activity({"activity": {"cancellation_policy": "abandon"}})
    assert not scoped_abandon_activity({"activity": {"cancellation_policy": "try_cancel",
                                                     "cancellation_scope_id": "scope-one"}})
    assert not scoped_abandon_activity({})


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
    assert replay(value).commands == [workflow.CompleteWorkflow(result=expected)]
    assert expected["cancelled"] == expected["scope_id"]


def test_an_outcome_recorded_after_the_delivery_does_not_change_the_await() -> None:
    value = export("handle")
    order = kinds(value)
    assert order.index("CancellationScopeDelivered") < order.index("ActivityCompleted")
    result = replay(value).commands[0]
    assert isinstance(result, workflow.CompleteWorkflow)
    assert result.result["scope"] == "cancelled at handle"
    assert result.result["again"] == f"cancelled in {result.result['scope_id']}"
    assert "work" not in result.result


def test_an_outcome_recorded_before_the_delivery_is_the_awaits_result() -> None:
    value = export("finished")
    order = kinds(value)
    assert (order.index("ScopeCancellationRequested") < order.index("ActivityCompleted")
            < order.index("CancellationScopeDelivered"))
    result = replay(value).commands[0]
    assert isinstance(result, workflow.CompleteWorkflow)
    assert result.result["work"] == f"work {value['workflow']['input'][1]} finished"
    assert result.result["cancelled"] == result.result["scope_id"]


def test_the_await_raises_without_waiting_while_the_abandoned_activity_still_runs() -> None:
    # The handle export with the signal but before the activity's result.
    value = deepcopy(export("handle"))
    value["history"] = [event for event in value["history"] if event["event_type"] != "ActivityCompleted"]
    result = replay(value).commands[0]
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
    # The run keeps waiting where it was: its open wait, and nothing for the activity.
    (wait,) = outcome.commands
    assert isinstance(wait, workflow.WaitCondition) and wait.condition_key == "done"

