from __future__ import annotations

from collections.abc import Generator
from typing import Any

import pytest

from durable_workflow import serializer, workflow
from durable_workflow._workflow_task_history import read_observation_history, read_tracked_history
from durable_workflow._workflow_turn_replay import (
    UndeclaredStagedWorkflowPatch,
    UnsupportedStagedWorkflowPatch,
    WorkflowTurnReplay,
    undeclared_staged_patch_behind,
)
from durable_workflow.errors import NonDeterministicReplayError, ServerError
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


@workflow.defn(name="tests.staged.after-group")
class PatchAfterGroupWorkflow:
    def __init__(self) -> None:
        self.stage = "before-group"

    @workflow.query("status")
    def status(self) -> str:
        return self.stage

    def run(self, ctx: WorkflowContext) -> Generator[Any, Any, str]:
        self.stage = "waiting-group"
        yield [ctx.schedule_activity("work", []), ctx.schedule_activity("work", [])]
        self.stage = "after-group"
        enabled = yield ctx.patched("orders.fraud-check")
        self.stage = "patched" if enabled else "legacy"
        return self.stage


@workflow.defn(name="tests.staged.after-local")
class PatchAfterLocalActivityWorkflow:
    def __init__(self) -> None:
        self.stage = "before-local"

    @workflow.query("status")
    def status(self) -> str:
        return self.stage

    def run(self, ctx: WorkflowContext) -> Generator[Any, Any, str]:
        yield ctx.local_activity("work", [])
        self.stage = "after-local"
        enabled = yield ctx.patched("orders.fraud-check")
        self.stage = "patched" if enabled else "legacy"
        return self.stage


def _ok_result(value: Any = "done") -> dict[str, Any]:
    return serializer.envelope(value, codec="avro")


def _empty_args() -> dict[str, Any]:
    return serializer.envelope([], codec="avro")


def _group_member(index: int, size: int = 2) -> dict[str, Any]:
    entry = {
        "parallel_group_id": f"parallel-activities:1:{size}",
        "parallel_group_kind": "activity",
        "parallel_group_base_sequence": 1,
        "parallel_group_size": size,
        "parallel_group_index": index,
    }
    return {**entry, "parallel_group_path": [entry]}


def test_query_and_replay_with_staged_patch_after_group_without_turn_inputs() -> None:
    """sdk-python#729: group outcomes have no workflow_task_turn_inputs entry."""
    events = [
        event(1, "WorkflowStarted"),
        event(2, "ActivityScheduled", {
            "sequence": 1, "activity_execution_id": "act-1", "activity_type": "work",
            "arguments": _empty_args(), **_group_member(0),
        }),
        event(3, "ActivityScheduled", {
            "sequence": 2, "activity_execution_id": "act-2", "activity_type": "work",
            "arguments": _empty_args(), **_group_member(1),
        }),
        event(4, "ActivityCompleted", {
            "sequence": 1, "activity_execution_id": "act-1", "activity_type": "work",
            "result": _ok_result("a"), **_group_member(0),
        }),
        event(5, "ActivityCompleted", {
            "sequence": 2, "activity_execution_id": "act-2", "activity_type": "work",
            "result": _ok_result("b"), **_group_member(1),
        }),
        event(6, "VersionMarkerRecorded", {
            "change_id": "orders.fraud-check", "version": 1, "sequence": 3,
            "min_supported": -1, "max_supported": 1, "staged_workflow_patch": True,
        }),
        event(7, "WorkflowCompleted", {"output": _ok_result("patched")}),
    ]
    snapshot = {
        "task_id": "query",
        "workflow_task_attempt": 1,
        "last_history_sequence": 7,
        "workflow_task_turns": [
            {"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": 3},
            {"turn_sequence": 2, "history_start_sequence": 5, "history_end_sequence": 7},
        ],
        "workflow_task_turn_inputs": [],
    }
    history = read_observation_history(snapshot, task_id="query", attempt=1, events=events)
    turns = WorkflowTurnReplay(history, None, ("orders.fraud-check",))
    assert _prepare_query_state(
        PatchAfterGroupWorkflow, events, [], "status", payload_codec="avro", tracked_turns=turns,
    )() == "patched"
    outcome = replay(
        PatchAfterGroupWorkflow, events, [], payload_codec="avro", tracked_turns=turns,
    )
    assert outcome.commands == [CompleteWorkflow("patched")]


def test_query_on_half_done_group_and_unstarted_outcome_waits_cleanly() -> None:
    """sdk-python#729: half-done group stays waiting, and an outcome after the last turn stays deferred."""
    half_done = [
        event(1, "WorkflowStarted"),
        event(2, "ActivityScheduled", {
            "sequence": 1, "activity_execution_id": "act-1", "activity_type": "work",
            "arguments": _empty_args(), **_group_member(0),
        }),
        event(3, "ActivityScheduled", {
            "sequence": 2, "activity_execution_id": "act-2", "activity_type": "work",
            "arguments": _empty_args(), **_group_member(1),
        }),
        event(4, "ActivityCompleted", {
            "sequence": 1, "activity_execution_id": "act-1", "activity_type": "work",
            "result": _ok_result("a"), **_group_member(0),
        }),
    ]
    snapshot = {
        "task_id": "query",
        "workflow_task_attempt": 1,
        "last_history_sequence": 4,
        "workflow_task_turns": [
            {"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": 3},
        ],
        "workflow_task_turn_inputs": [],
    }
    history = read_observation_history(snapshot, task_id="query", attempt=1, events=half_done)
    turns = WorkflowTurnReplay(history, None, ("orders.fraud-check",))
    assert turns.defers_observation(half_done[3]) is True
    assert _prepare_query_state(
        PatchAfterGroupWorkflow, half_done, [], "status", payload_codec="avro", tracked_turns=turns,
    )() == "waiting-group"


def test_query_and_replay_with_staged_patch_after_local_activity() -> None:
    """sdk-python#729: a local activity completes inside its own turn with no turn input."""
    events = [
        event(1, "WorkflowStarted"),
        event(2, "ActivityScheduled", {
            "sequence": 1, "activity_execution_id": "local-1", "activity_type": "work",
            "arguments": _empty_args(), "execution_mode": "local", "local_activity": True,
        }),
        event(3, "ActivityCompleted", {
            "sequence": 1, "activity_execution_id": "local-1", "activity_type": "work",
            "execution_mode": "local", "local_activity": True, "result": _ok_result("ok"),
        }),
        event(4, "VersionMarkerRecorded", {
            "change_id": "orders.fraud-check", "version": 1, "sequence": 2,
            "min_supported": -1, "max_supported": 1, "staged_workflow_patch": True,
        }),
        event(5, "WorkflowCompleted", {"output": _ok_result("patched")}),
    ]
    snapshot = {
        "task_id": "query",
        "workflow_task_attempt": 1,
        "last_history_sequence": 5,
        "workflow_task_turns": [
            {"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": 5},
        ],
        "workflow_task_turn_inputs": [],
    }
    history = read_observation_history(snapshot, task_id="query", attempt=1, events=events)
    turns = WorkflowTurnReplay(history, None, ("orders.fraud-check",))
    assert turns.defers_observation(events[2]) is False
    assert _prepare_query_state(
        PatchAfterLocalActivityWorkflow, events, [], "status", payload_codec="avro", tracked_turns=turns,
    )() == "patched"
    outcome = replay(
        PatchAfterLocalActivityWorkflow, events, [], payload_codec="avro", tracked_turns=turns,
    )
    assert outcome.commands == [CompleteWorkflow("patched")]


@workflow.defn(name="tests.staged.get-version")
class GetVersionWorkflow:
    def run(self, ctx: WorkflowContext) -> Generator[Any, Any, int]:
        return (yield ctx.get_version("rate", 1, 2))


@pytest.mark.asyncio
async def test_undeclared_staged_patch_in_claim_fails_task_before_completion() -> None:
    events = [event(1, "WorkflowStarted")]
    fixture = claim_with_turns(events, states={"rate": "unready"})
    turns = await claim_replay(fixture, ())
    with pytest.raises(UndeclaredStagedWorkflowPatch) as exc_info:
        replay(DecisionWorkflow, events, [], tracked_turns=turns)
    err = exc_info.value
    assert err.reason == "staged_patch_undeclared"
    assert err.change_ids == ("rate",)
    assert '"rate"' in str(err)
    assert "supported_patch_ids" in str(err)
    assert "ctx.get_version()" not in str(err)


@pytest.mark.asyncio
async def test_undeclared_staged_patch_with_get_version_recommends_patched() -> None:
    events = [event(1, "WorkflowStarted")]
    fixture = claim_with_turns(events, states={"rate": "unready"})
    turns = await claim_replay(fixture, ())
    with pytest.raises(UndeclaredStagedWorkflowPatch) as exc_info:
        replay(GetVersionWorkflow, events, [], tracked_turns=turns)
    err = exc_info.value
    assert err.reason == "staged_patch_undeclared"
    assert '"rate"' in str(err)
    assert "ctx.patched()" in str(err)
    assert "supported_patch_ids" in str(err)


@pytest.mark.asyncio
async def test_undeclared_staged_patch_allows_already_recorded_decision() -> None:
    events = [
        event(1, "WorkflowStarted"),
        event(2, "VersionMarkerRecorded", {
            "change_id": "rate", "version": 1, "sequence": 1, "min_supported": -1, "max_supported": 1,
        }),
    ]
    fixture = claim_with_turns(events, closed_cut=2, states={"rate": "unready"})
    turns = await claim_replay(fixture, ())
    outcome = replay(DecisionWorkflow, events, [], tracked_turns=turns)
    assert outcome.commands == [CompleteWorkflow([True, True])]


@pytest.mark.asyncio
async def test_unstaged_patch_keeps_ordinary_marker_when_other_patch_is_staged() -> None:
    events = [event(1, "WorkflowStarted")]
    fixture = claim_with_turns(events, states={"other": "unready"})
    turns = await claim_replay(fixture, ())
    outcome = replay(DecisionWorkflow, events, [], tracked_turns=turns)
    assert outcome.commands[0] == RecordVersionMarker("rate", 1, -1, 1, result_kind="patched")
    assert outcome.commands[-1] == CompleteWorkflow([True, True])


def test_undeclared_staged_patch_behind_server_409_names_single_and_multiple_ids() -> None:
    server_err = ServerError(409, {"reason": "staged_workflow_patch_unready"})
    single = undeclared_staged_patch_behind(
        server_err,
        [{"type": "record_version_marker", "change_id": "change", "min_supported": -1, "max_supported": 1}],
        frozenset(),
    )
    assert single is not None
    assert single.reason == "staged_patch_undeclared"
    assert 'patch "change"' in str(single)
    assert "supported_patch_ids" in str(single)
    assert "ctx.patched()" not in str(single)

    multi = undeclared_staged_patch_behind(
        server_err,
        [
            {"type": "record_version_marker", "change_id": "declared", "min_supported": -1, "max_supported": 1},
            {"type": "record_version_marker", "change_id": "a", "min_supported": -1, "max_supported": 1},
            {"type": "record_version_marker", "change_id": "b", "min_supported": 1, "max_supported": 2},
        ],
        frozenset({"declared"}),
    )
    assert multi is not None
    assert multi.change_ids == ("a", "b")
    assert 'one of the patches "a", "b"' in str(multi)
    assert "ctx.patched()" in str(multi)
    assert "supported_patch_ids" in str(multi)

    other_err = ServerError(409, {"reason": "task_not_leased"})
    assert undeclared_staged_patch_behind(
        other_err, [{"type": "record_version_marker", "change_id": "a"}], frozenset(),
    ) is None

