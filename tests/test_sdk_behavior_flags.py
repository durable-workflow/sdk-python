"""SDK behaviour flag reader (worker protocol 1.24, sdk-python#516)."""

from __future__ import annotations

import copy
from collections.abc import Generator
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import Client, UnsupportedSdkBehaviorFlag, Worker, serializer, workflow
from durable_workflow._behavior_flags import KNOWN_FLAGS, known_flags_for_tests
from durable_workflow._workflow_task_history import read_observation_history, read_tracked_history
from durable_workflow._workflow_turn_replay import WorkflowTurnReplay
from durable_workflow.errors import NonDeterministicReplayError
from durable_workflow.workflow import WorkflowContext, replay
from tests.query_task_helpers import leased_query_task
from tests.test_worker import TestWorkflow, compatible_cluster_info, mock_client  # noqa: F401

FLAG = "python.fixture-future-order"
READER = {"sdk_behavior_flags_reader": {"supported": True, "minimum_protocol_version": "1.24"}}
TURNS = {
    name: {"supported": True, "minimum_protocol_version": "1.24"}
    for name in ("workflow_task_turns", "staged_workflow_patches")
}
INVOKED: list[str] = []


@workflow.defn(name="tests.behavior-flags.observer")
class FlagObserver:
    def __init__(self) -> None:
        self.seen: list[bool] = []

    @workflow.query("seen")
    def observed(self) -> list[bool]:
        INVOKED.append("query")
        return self.seen

    @workflow.update("note")
    def note(self, value: str) -> str:
        return value

    @note.validator
    def check_note(self, value: str) -> None:
        INVOKED.append("validator")

    def run(self, ctx: WorkflowContext) -> Generator[Any, Any, list[bool]]:
        INVOKED.append("run")
        self.seen.append(ctx._behavior_flag(FLAG))
        yield ctx.start_timer(1)
        self.seen.append(ctx._behavior_flag(FLAG))
        return self.seen


def event(sequence: int, kind: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
    return {"event_type": kind, "sequence": sequence, "recorded_at": f"2026-12-13T00:00:0{sequence}Z",
            "payload": payload or {}}


def activation(sequence: int, *, turn: int = 1, flags: list[Any] | None = None, **changes: Any) -> dict[str, Any]:
    payload = {"schema_version": 1, "turn_sequence": turn, "effective_history_sequence": sequence,
               "added_sdk_behavior_flags": [FLAG] if flags is None else flags}
    return event(sequence, "SdkBehaviorFlagsActivated", {**payload, **changes})


def history(*, flagged: bool = True) -> list[dict[str, Any]]:
    """Turn 1 schedules the timer (and, flagged, proposes the flag); turn 2 applies its firing."""
    events = [event(1, "WorkflowStarted")]
    if flagged:
        events.append(activation(2))
    events.append(event(len(events) + 1, "TimerScheduled", {"sequence": 1, "delay_seconds": 1}))
    events.append(event(len(events) + 1, "TimerFired", {"sequence": 1, "delay_seconds": 1}))
    return events


def claim(events: list[dict[str, Any]], *, effective: list[str] | None) -> dict[str, Any]:
    fired = len(events)
    document: dict[str, Any] = {
        "task_id": "flag-task",
        "workflow_task_attempt": 1,
        "last_history_sequence": fired,
        "history_events": events,
        "workflow_task_turn": {"turn_sequence": 2, "history_start_sequence": fired, "history_end_sequence": None},
        "workflow_task_turns": [
            {"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": fired - 1},
            {"turn_sequence": 2, "history_start_sequence": fired, "history_end_sequence": None},
        ],
        "workflow_task_turn_inputs": [],
        "workflow_task_pending_input": {"history_sequence": fired, "turn_sequence": 2},
        "staged_workflow_patch_state": {"states": {}, "turn_sequence": 2},
    }
    if effective is not None:
        document["effective_sdk_behavior_flags"] = effective
    return document


def observation(events: list[dict[str, Any]], *, through_turn: int) -> dict[str, Any]:
    fired = len(events)
    turns = [{"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": fired - 1}]
    inputs = []
    if through_turn == 2:
        turns.append({"turn_sequence": 2, "history_start_sequence": fired, "history_end_sequence": fired})
        inputs.append({"history_sequence": fired, "turn_sequence": 2})
    else:
        events = events[:-1]
    return {"last_history_sequence": len(events), "history_events": events,
            "workflow_task_turns": turns, "workflow_task_turn_inputs": inputs}


async def claim_cursor(document: dict[str, Any]) -> WorkflowTurnReplay:
    async def unexpected_page(token: str) -> None:
        pytest.fail(f"unexpected continuation request for {token}")

    return WorkflowTurnReplay(await read_tracked_history(document, unexpected_page), document, ())


def observation_cursor(document: dict[str, Any]) -> WorkflowTurnReplay:
    snapshot = read_observation_history(document, task_id="observe", attempt=1, events=document["history_events"])
    return WorkflowTurnReplay(snapshot, None, ())


@pytest.fixture(autouse=True)
def _reset_invocations() -> None:
    INVOKED.clear()


def test_production_registry_knows_no_flags() -> None:
    assert not KNOWN_FLAGS


@pytest.mark.asyncio
async def test_unknown_effective_flag_is_refused_before_workflow_code() -> None:
    with pytest.raises(UnsupportedSdkBehaviorFlag) as refused:
        await claim_cursor(claim(history(), effective=[FLAG]))
    assert (refused.value.flag_id, refused.value.turn_sequence) == (FLAG, 2)
    assert refused.value.reason == "unsupported_sdk_behavior_flag"
    assert INVOKED == []


@pytest.mark.asyncio
async def test_known_flag_applies_to_turns_after_its_emitting_turn_only() -> None:
    events = history()
    with known_flags_for_tests(FLAG):
        cursor = await claim_cursor(claim(events, effective=[FLAG]))
        outcome = replay(FlagObserver, events, [], tracked_turns=cursor)
    # The activation is not a command step: the timer keeps workflow sequence 1.
    assert outcome.commands[-1].result == [False, True]


@pytest.mark.asyncio
async def test_ordinary_claim_replays_without_flags() -> None:
    events = history(flagged=False)
    cursor = await claim_cursor(claim(events, effective=[]))
    outcome = replay(FlagObserver, events, [], tracked_turns=cursor)
    assert outcome.commands[-1].result == [False, False]


@pytest.mark.parametrize("effective", [None, [], ["python.other"], [FLAG, "python.other"]])
@pytest.mark.asyncio
async def test_claim_effective_set_must_match_the_history(effective: list[str] | None) -> None:
    with known_flags_for_tests(FLAG, "python.other"), pytest.raises(
        NonDeterministicReplayError, match="Effective SDK behavior flags do not match",
    ):
        await claim_cursor(claim(history(), effective=effective))


@pytest.mark.asyncio
async def test_unflagged_claim_must_not_claim_flags() -> None:
    with known_flags_for_tests(FLAG), pytest.raises(NonDeterministicReplayError, match="do not match"):
        await claim_cursor(claim(history(flagged=False), effective=[FLAG]))


@pytest.mark.parametrize(("changes", "message"), [
    ({"schema_version": 2}, "invalid SDK behavior flag activation record"),
    ({"turn_sequence": 3}, "invalid SDK behavior flag activation record"),
    ({"turn_sequence": True}, "invalid SDK behavior flag activation record"),
    ({"effective_history_sequence": 3}, "invalid SDK behavior flag activation record"),
    ({"added_sdk_behavior_flags": []}, "invalid SDK behavior flag activation record"),
    ({"added_sdk_behavior_flags": [""]}, "invalid or repeated"),
    ({"added_sdk_behavior_flags": [FLAG, FLAG]}, "invalid or repeated"),
    ({"turn_sequence": 2}, "outside its emitting turn"),
])
@pytest.mark.asyncio
async def test_invalid_activation_is_a_history_fault(changes: dict[str, Any], message: str) -> None:
    events = history()
    events[1]["payload"].update(changes)
    with known_flags_for_tests(FLAG), pytest.raises(NonDeterministicReplayError, match=message):
        await claim_cursor(claim(events, effective=[FLAG]))


@pytest.mark.asyncio
async def test_a_flag_activated_twice_is_a_history_fault() -> None:
    events = history()
    events.insert(2, activation(3))
    for position, later in enumerate(events[3:], start=4):
        later["sequence"] = position
    with known_flags_for_tests(FLAG), pytest.raises(NonDeterministicReplayError, match="invalid or repeated"):
        await claim_cursor(claim(events, effective=[FLAG]))


def test_untracked_replay_refuses_a_flag_activation() -> None:
    with pytest.raises(NonDeterministicReplayError, match="requires recorded workflow turns"):
        replay(FlagObserver, history(), [])
    assert INVOKED == []


def test_observation_names_the_first_affected_turn() -> None:
    with pytest.raises(UnsupportedSdkBehaviorFlag) as refused:
        observation_cursor(observation(history(), through_turn=2))
    assert (refused.value.flag_id, refused.value.turn_sequence) == (FLAG, 2)


def test_a_prefix_ending_at_the_emitting_turn_replays() -> None:
    document = observation(history(), through_turn=1)
    cursor = observation_cursor(document)
    outcome = replay(FlagObserver, document["history_events"], [], tracked_turns=cursor)
    assert [type(command).__name__ for command in outcome.commands] == []
    assert INVOKED == ["run"]


# --- registration ------------------------------------------------------------


def _ack(capabilities: dict[str, Any]) -> dict[str, Any]:
    return {"registered": True, "worker_id": "w-test", "task_queue": "q1", "runtime": "python",
            "namespace": "default", "registration_token": "a" * 32, "protocol_version": "1.24",
            "server_capabilities": capabilities}


def _worker(client: AsyncMock, *, patch_ids: list[str] | None, advertised: dict[str, Any]) -> Worker:
    client.namespace = "default"
    client.get_cluster_info.return_value = compatible_cluster_info(
        worker_protocol={"version": "1.24", "server_capabilities": advertised},
    )
    return Worker(client, task_queue="q1", worker_id="w-test", workflows=[TestWorkflow],
                  supported_patch_ids=patch_ids)


@pytest.mark.asyncio
async def test_reader_is_offered_and_acknowledged_with_tracked_turns(mock_client: AsyncMock) -> None:  # noqa: F811
    worker = _worker(mock_client, patch_ids=[], advertised={**TURNS, **READER})
    mock_client.register_worker.return_value = _ack({**TURNS, **READER})
    await worker._register()
    manifest = mock_client.register_worker.call_args.kwargs["capability_manifest"]
    assert manifest["sdk_behavior_flags_reader"] == READER["sdk_behavior_flags_reader"]
    assert worker._flag_reader_registered is True


@pytest.mark.parametrize(("patch_ids", "advertised"), [(None, {**TURNS, **READER}), ([], TURNS)])
@pytest.mark.asyncio
async def test_reader_is_not_offered_without_tracked_turns_or_server_support(
    mock_client: AsyncMock, patch_ids: list[str] | None, advertised: dict[str, Any],  # noqa: F811
) -> None:
    worker = _worker(mock_client, patch_ids=patch_ids, advertised=advertised)
    mock_client.register_worker.return_value = _ack(advertised)
    await worker._register()
    manifest = mock_client.register_worker.call_args.kwargs.get("capability_manifest") or {}
    assert "sdk_behavior_flags_reader" not in manifest
    assert worker._flag_reader_registered is False


@pytest.mark.asyncio
async def test_unacknowledged_reader_fails_registration(mock_client: AsyncMock) -> None:  # noqa: F811
    worker = _worker(mock_client, patch_ids=[], advertised={**TURNS, **READER})
    mock_client.register_worker.return_value = _ack(TURNS)
    with pytest.raises(RuntimeError, match="sdk_behavior_flags_reader_registration_mismatch"):
        await worker._register()


# --- release -----------------------------------------------------------------


RECEIPT = {"task_id": "flag-task", "run_id": "run-1", "workflow_task_attempt": 1, "outcome": "released",
           "recorded": True, "reason": "unsupported_sdk_behavior_flag"}


@pytest.mark.parametrize(("change", "accepted"), [
    ({}, True), ({"outcome": "failed"}, False), ({"run_id": "run-2"}, False), ({"recorded": False}, False),
    ({"workflow_task_attempt": 2}, False), ({"reason": "unsupported_workflow_patch"}, False),
])
@pytest.mark.asyncio
async def test_release_posts_the_incompatibility_and_checks_every_receipt_field(
    monkeypatch: pytest.MonkeyPatch, change: dict[str, Any], accepted: bool,
) -> None:
    async with Client("http://localhost") as client:
        request = AsyncMock(return_value={**RECEIPT, **change})
        monkeypatch.setattr(client, "_request", request)
        assert await client._release_unsupported_sdk_behavior_flag(
            task_id="flag-task", lease_owner="w-test", attempt=1, registration_token="a" * 32,
            flag_id=FLAG, turn_sequence=2, run_id="run-1",
        ) is accepted
    args, kwargs = request.await_args
    assert args == ("POST", "/worker/workflow-tasks/flag-task/fail")
    assert kwargs["worker_protocol_version"] == "1.24"
    assert kwargs["json"] == {
        "lease_owner": "w-test", "workflow_task_attempt": 1, "registration_token": "a" * 32,
        "sdk_behavior_flag_incompatibility": {"flag_id": FLAG, "turn_sequence": 2},
    }


@pytest.mark.asyncio
async def test_worker_releases_at_the_claims_turn(mock_client: AsyncMock) -> None:  # noqa: F811
    worker = Worker(mock_client, task_queue="q1", worker_id="w-test", workflows=[FlagObserver])
    document = claim(history(), effective=[FLAG])

    async def unexpected_page(token: str) -> None:
        pytest.fail(token)

    task = {**document, "run_id": "run-1", "lease_owner": "w-test",
            "_tracked_turn_history": await read_tracked_history(document, unexpected_page)}
    mock_client._release_unsupported_sdk_behavior_flag = AsyncMock(return_value=True)
    error = UnsupportedSdkBehaviorFlag(FLAG, 2)

    assert await worker._release_behavior_flag(task, "flag-task", 1, error) is False
    mock_client._release_unsupported_sdk_behavior_flag.assert_not_awaited()

    worker._flag_reader_registered = True
    worker._registration_token = "a" * 32
    assert await worker._release_behavior_flag(task, "flag-task", 1, error) is True
    assert mock_client._release_unsupported_sdk_behavior_flag.await_args.kwargs == {
        "task_id": "flag-task", "lease_owner": "w-test", "attempt": 1, "registration_token": "a" * 32,
        "flag_id": FLAG, "turn_sequence": 2, "run_id": "run-1",
    }


@pytest.mark.asyncio
async def test_release_transport_error_leaves_the_claim_to_its_lease(mock_client: AsyncMock) -> None:  # noqa: F811
    worker = Worker(mock_client, task_queue="q1", worker_id="w-test", workflows=[FlagObserver])
    document = claim(history(), effective=[FLAG])

    async def unexpected_page(token: str) -> None:
        pytest.fail(token)

    task = {**document, "run_id": "run-1", "lease_owner": "w-test",
            "_tracked_turn_history": await read_tracked_history(document, unexpected_page)}
    worker._flag_reader_registered = True
    worker._registration_token = "a" * 32
    mock_client._release_unsupported_sdk_behavior_flag = AsyncMock(side_effect=RuntimeError("connection reset"))
    assert await worker._release_behavior_flag(task, "flag-task", 1, UnsupportedSdkBehaviorFlag(FLAG, 2)) is False
    mock_client.fail_workflow_task.assert_not_called()


# --- observations ------------------------------------------------------------


@pytest.mark.asyncio
async def test_query_is_refused_before_workflow_code(mock_client: AsyncMock) -> None:  # noqa: F811
    worker = Worker(mock_client, task_queue="q1", worker_id="w-test", workflows=[FlagObserver])
    worker._staged_turns_registered = True
    task = {
        "query_task_id": "qt-flag", "query_task_attempt": 1, "workflow_type": "tests.behavior-flags.observer",
        "query_name": "seen", "workflow_arguments": serializer.envelope([], codec="avro"),
        "query_arguments": serializer.envelope([], codec="avro"), "payload_codec": "avro",
        **observation(history(), through_turn=2),
    }
    assert await worker._run_query_task(leased_query_task(worker, copy.deepcopy(task))) == "failed"
    assert mock_client.fail_query_task.await_args.kwargs["reason"] == "unsupported_sdk_behavior_flag"
    assert INVOKED == []

    with known_flags_for_tests(FLAG):
        assert await worker._run_query_task(leased_query_task(worker, task)) == "completed"
    assert mock_client.complete_query_task.await_args.kwargs["result"] == [False, True]


@pytest.mark.asyncio
async def test_update_validation_is_refused_before_the_validator(mock_client: AsyncMock) -> None:  # noqa: F811
    worker = Worker(mock_client, task_queue="q1", worker_id="w-test", workflows=[FlagObserver])
    worker._staged_turns_registered = True
    task = {
        "update_validation_task_id": "uv-flag", "update_validation_attempt": 1,
        "workflow_type": "tests.behavior-flags.observer", "update_name": "note", "payload_codec": "avro",
        "workflow_arguments": serializer.envelope([], codec="avro"),
        "update_arguments": serializer.envelope(["ok"], codec="avro"),
        **observation(history(), through_turn=2),
    }
    # A worker-side refusal, not a validator verdict.
    assert await worker._run_update_validation_task(task) == "failed"
    assert mock_client.reject_update_validation_task.await_args.kwargs["reason"] == "unsupported_sdk_behavior_flag"
    assert INVOKED == []
