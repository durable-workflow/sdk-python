from __future__ import annotations

from collections.abc import Generator
from typing import Any

import pytest

from durable_workflow import serializer, workflow
from durable_workflow._workflow_task_history import read_observation_history, read_tracked_history
from durable_workflow._workflow_turn_replay import UnsupportedStagedWorkflowPatch, WorkflowTurnReplay
from durable_workflow.errors import NonDeterministicReplayError
from durable_workflow.workflow import (
    CompleteWorkflow,
    RecordVersionMarker,
    WorkflowContext,
    _prepare_query_state,
    replay,
)


@workflow.defn(name="tests.staged.turn-tail")
class TurnTailWorkflow:
    def run(self, ctx: WorkflowContext) -> Generator[Any, Any, list[bool]]:
        yield ctx.side_effect(lambda: pytest.fail("a recorded side effect must not execute on replay"))
        earlier = yield ctx.patched("earlier")
        yield ctx.start_timer(1)
        remembered = yield ctx.patched("earlier")
        fresh = yield ctx.patched("fresh")
        return [earlier, remembered, fresh]


@workflow.defn(name="tests.staged.decision")
class DecisionWorkflow:
    def run(self, ctx: WorkflowContext) -> Generator[Any, Any, list[bool]]:
        first = yield ctx.patched("rate")
        again = yield ctx.patched("rate")
        return [first, again]


@workflow.defn(name="tests.staged.observation")
class ObservationWorkflow:
    def __init__(self) -> None:
        self.status = "waiting"

    @workflow.query("status")
    def current_status(self) -> str:
        return self.status

    def run(self, ctx: WorkflowContext) -> Generator[Any, Any, None]:
        decision = yield ctx.patched("rate")
        yield ctx.start_timer(1)
        self.status = "active" if decision else "legacy"


@workflow.defn(name="tests.staged.condition-update")
class ConditionUpdateWorkflow:
    def __init__(self) -> None:
        self.note = ""

    @workflow.update("note")
    def set_note(self, note: str) -> str:
        self.note = note
        return note

    def run(self, ctx: WorkflowContext) -> Generator[Any, Any, list[bool | str]]:
        enabled = yield ctx.patched("release-check")
        yield ctx.side_effect(lambda: pytest.fail("a recorded side effect must not execute on replay"))
        yield ctx.wait_condition(lambda: self.note == "confirmed", key="release-check-finish", timeout=300)
        return [enabled, self.note]


def event(position: int, kind: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "event_type": kind,
        "sequence": position,
        "recorded_at": f"2026-12-05T00:00:0{position}Z",
        "payload": payload or {},
    }


def marker(position: int, command_sequence: int, version: int) -> dict[str, Any]:
    return event(position, "VersionMarkerRecorded", {
        "change_id": "rate",
        "version": version,
        "sequence": command_sequence,
        "min_supported": -1,
        "max_supported": 1,
        "staged_workflow_patch": True,
    })


async def claim_replay(
    fixture: dict[str, Any], ids: tuple[str, ...],
) -> WorkflowTurnReplay:
    async def unexpected_page(token: str) -> None:
        pytest.fail(f"unexpected continuation request for {token}")

    history = await read_tracked_history(fixture, unexpected_page)
    return WorkflowTurnReplay(history, fixture, ids)


def claim_with_turns(
    events: list[dict[str, Any]],
    *,
    closed_cut: int | None = None,
    pending: int | None = None,
    states: dict[str, str],
) -> dict[str, Any]:
    first = {"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": closed_cut}
    turns = [first]
    if closed_cut is not None:
        turns.append({"turn_sequence": 2, "history_start_sequence": len(events), "history_end_sequence": None})
    return {
        "task_id": "synthetic-workflow-task",
        "workflow_task_attempt": 1,
        "last_history_sequence": len(events),
        "history_events": events,
        "workflow_task_turn": turns[-1],
        "workflow_task_turns": turns,
        "workflow_task_turn_inputs": [],
        "workflow_task_pending_input": {"history_sequence": pending, "turn_sequence": 2} if pending else None,
        "staged_workflow_patch_state": {"states": states, "turn_sequence": len(turns)},
    }


@pytest.mark.asyncio
async def test_an_unmarked_historical_turn_keeps_its_decision_after_activation() -> None:
    events = [
        event(1, "WorkflowStarted"),
        event(2, "SideEffectRecorded", {"sequence": 1, "result": serializer.envelope("recorded", codec="avro")}),
        event(3, "TimerScheduled", {"sequence": 2, "delay_seconds": 1}),
        event(4, "TimerFired", {"sequence": 2, "delay_seconds": 1}),
    ]
    claim = claim_with_turns(events, closed_cut=3, pending=4, states={"earlier": "active", "fresh": "active"})
    cursor = await claim_replay(claim, ("earlier", "fresh"))
    outcome = replay(TurnTailWorkflow, events, [], tracked_turns=cursor)
    assert outcome.commands == [RecordVersionMarker("fresh", 1, -1, 1, "patched"), CompleteWorkflow(
        result=[False, False, True],
    )]


@pytest.mark.asyncio
@pytest.mark.parametrize(("state", "version", "decision"), [
    ("unready", None, False), ("inactive", -1, False), ("active", 1, True),
])
async def test_fresh_staged_decisions_use_the_frozen_claim_state(
    state: str, version: int | None, decision: bool,
) -> None:
    events = [event(1, "WorkflowStarted")]
    claim = claim_with_turns(events, states={"rate": state})
    outcome = replay(DecisionWorkflow, events, [], tracked_turns=await claim_replay(claim, ("rate",)))
    expected = [RecordVersionMarker("rate", version, -1, 1, "patched")] if version is not None else []
    assert outcome.commands == [*expected, CompleteWorkflow(result=[decision, decision])]


@pytest.mark.asyncio
async def test_recorded_inactive_decision_beats_the_current_active_state() -> None:
    events = [event(1, "WorkflowStarted"), marker(2, 1, -1)]
    claim = claim_with_turns(events, states={"rate": "active"})
    outcome = replay(DecisionWorkflow, events, [], tracked_turns=await claim_replay(claim, ("rate",)))
    assert outcome.commands == [CompleteWorkflow(result=[False, False])]


def test_declared_staged_patch_follows_legacy_history_without_recording_a_new_decision() -> None:
    started = event(1, "WorkflowStarted")
    fresh = replay(DecisionWorkflow, [started], [], staged_patch_ids=frozenset({"rate"}))
    assert fresh.commands == [CompleteWorkflow(result=[False, False])]

    recorded = marker(2, 1, 1)
    del recorded["payload"]["staged_workflow_patch"]
    retained = replay(DecisionWorkflow, [started, recorded], [], staged_patch_ids=frozenset({"rate"}))
    assert retained.commands == [CompleteWorkflow(result=[True, True])]


@pytest.mark.asyncio
async def test_unknown_recorded_staged_marker_signals_worker_incompatibility() -> None:
    events = [event(1, "WorkflowStarted"), marker(2, 1, 1)]
    claim = claim_with_turns(events, states={})
    with pytest.raises(UnsupportedStagedWorkflowPatch) as blocked:
        await claim_replay(claim, ())
    assert blocked.value.change_id == "rate"
    assert blocked.value.recorded_version == 1


@pytest.mark.asyncio
async def test_timer_outcome_cannot_advance_without_its_turn_application() -> None:
    events = [
        event(1, "WorkflowStarted"),
        event(2, "SideEffectRecorded", {"sequence": 1, "result": serializer.envelope("recorded", codec="avro")}),
        event(3, "TimerScheduled", {"sequence": 2, "delay_seconds": 1}),
        event(4, "TimerFired", {"sequence": 2, "delay_seconds": 1}),
    ]
    claim = claim_with_turns(events, closed_cut=3, states={"earlier": "active", "fresh": "active"})
    cursor = await claim_replay(claim, ("earlier", "fresh"))
    with pytest.raises(NonDeterministicReplayError, match="without a recorded or pending turn application"):
        replay(TurnTailWorkflow, events, [], tracked_turns=cursor)


@pytest.mark.asyncio
async def test_condition_evaluation_enters_its_open_turn_after_replaying_the_update() -> None:
    applied = event(2, "UpdateApplied")
    applied["id"] = "update-application"
    events = [event(1, "WorkflowStarted"), applied, event(3, "MessageCursorAdvanced")]
    claim = claim_with_turns(events, closed_cut=3, states={"rate": "active"})
    claim.update(
        resume_source_kind="condition_input",
        resume_source_id="update-application",
        open_wait_id="original-wait",
        workflow_task_turn_inputs=[{"history_sequence": 2, "turn_sequence": 1}],
    )
    cursor = await claim_replay(claim, ("rate",))
    cursor.enter_condition_evaluation_turn("original-wait")
    with pytest.raises(NonDeterministicReplayError, match="did not reach the open workflow turn"):
        cursor.require_live_turn()

    cursor.apply(applied, required=True)
    cursor.enter_condition_evaluation_turn("another-wait")
    with pytest.raises(NonDeterministicReplayError, match="did not reach the open workflow turn"):
        cursor.require_live_turn()

    cursor.enter_condition_evaluation_turn("original-wait")
    cursor.require_live_turn()
    assert cursor.new_decision("rate") == (1, True)


@pytest.mark.asyncio
async def test_replay_compares_events_to_the_validated_snapshot() -> None:
    events = [event(1, "WorkflowStarted"), marker(2, 1, -1)]
    claim = claim_with_turns(events, states={"rate": "active"})
    cursor = await claim_replay(claim, ("rate",))
    events[1]["payload"]["version"] = 1
    with pytest.raises(NonDeterministicReplayError, match="differ from the validated workflow claim snapshot"):
        replay(DecisionWorkflow, events, [], tracked_turns=cursor)


@pytest.mark.parametrize(("applied", "expected"), [(False, "waiting"), (True, "active")])
def test_query_observes_a_timer_outcome_only_after_its_committed_application(applied: bool, expected: str) -> None:
    events = [
        event(1, "WorkflowStarted"),
        marker(2, 1, 1),
        event(3, "TimerScheduled", {"sequence": 2, "delay_seconds": 1}),
        event(4, "TimerFired", {"sequence": 2, "delay_seconds": 1}),
    ]
    snapshot = claim_with_turns(events, closed_cut=3, states={})
    if applied:
        snapshot["workflow_task_turn_inputs"] = [{"history_sequence": 4, "turn_sequence": 2}]
    else:
        snapshot["workflow_task_turns"].pop()
    history = read_observation_history(snapshot, task_id="query", attempt=1, events=events)
    turns = WorkflowTurnReplay(history, None, ("rate",))
    assert _prepare_query_state(ObservationWorkflow, events, [], "status", tracked_turns=turns)() == expected
