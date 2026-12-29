from __future__ import annotations

import json
from copy import deepcopy
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from durable_workflow.client import Client

EVENTS: list[dict[str, Any]] = [
    {"sequence": sequence, "event_type": kind}
    for sequence, kind in enumerate(
        ("WorkflowStarted", "TimerScheduled", "TimerFired", "SignalReceived", "UpdateAccepted"), start=1,
    )
]
EVENTS[3]["payload"] = {"signal_id": "signal-1"}
CLOSED = {"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": 2}
EMPTY = {"turn_sequence": 2, "history_start_sequence": 2, "history_end_sequence": 2}
OPEN = {"turn_sequence": 3, "history_start_sequence": 4, "history_end_sequence": None}
APPLIED = {"history_sequence": 3, "turn_sequence": 3}
PENDING = {"history_sequence": 4, "turn_sequence": 3}
IDENTITY = {"task_id": "synthetic-task", "workflow_task_attempt": 2, "last_history_sequence": 5}


def _claim() -> dict[str, Any]:
    return deepcopy({
        **IDENTITY,
        "lease_owner": "synthetic-worker",
        "workflow_task_turn": OPEN,
        "workflow_task_pending_input": PENDING,
        "history_events": EVENTS[:2],
        "workflow_task_turns": [CLOSED],
        "workflow_task_turn_inputs": [],
        "next_history_page_token": "turn-page",
    })


def _pages() -> list[dict[str, Any]]:
    return deepcopy([
        {
            **IDENTITY,
            "history_events": [],
            "workflow_task_turns": [EMPTY, OPEN],
            "workflow_task_turn_inputs": [APPLIED],
            "next_history_page_token": "event-page",
        },
        {
            **IDENTITY,
            "history_events": EVENTS[2:],
            "workflow_task_turns": [],
            "workflow_task_turn_inputs": [],
            "next_history_page_token": None,
        },
    ])


@pytest.mark.asyncio
async def test_tracked_history_assembles_events_and_turns_across_independent_pages() -> None:
    requests: list[httpx.Request] = []

    async def respond(request: httpx.Request) -> httpx.Response:
        index = len(requests)
        requests.append(request)
        return httpx.Response(200, json=pages[index])

    pages = _pages()
    async with (
        Client("http://test.invalid") as client,
        httpx.AsyncClient(base_url="http://test.invalid", transport=httpx.MockTransport(respond)) as http,
    ):
        with patch.object(client, "_http", http):
            history = await client.tracked_workflow_task_history(_claim())

    assert len(requests) == 2
    for request, token in zip(requests, ["turn-page", "event-page"], strict=True):
        assert request.url.path == "/api/worker/workflow-tasks/synthetic-task/history"
        assert request.headers["x-durable-workflow-protocol-version"] == "1.24"
        assert json.loads(request.content) == {
            "next_history_page_token": token,
            "lease_owner": "synthetic-worker",
            "workflow_task_attempt": 2,
        }
    assert history.events == tuple(EVENTS)
    assert [turn.turn_sequence for turn in history.turns] == [1, 2, 3]
    assert history.turns[1].history_end_sequence == history.turns[0].history_end_sequence
    assert history.applications[0].history_sequence == 3 < history.current_turn.history_start_sequence


@pytest.mark.asyncio
async def test_tracked_history_matches_applications_against_the_restored_sticky_prefix() -> None:
    claim = _claim()
    claim.update({"history_after_sequence": 3, "history_events": []})
    pages = _pages()
    pages[1]["history_events"] = EVENTS[3:]
    async with Client("http://test.invalid") as client:
        client.workflow_task_history = AsyncMock(side_effect=pages)  # type: ignore[method-assign]
        history = await client.tracked_workflow_task_history(claim, cached_prefix=EVENTS[:3])
        assert history.events == tuple(EVENTS)
        assert history.applications[0].history_sequence == 3
        with pytest.raises(ValueError, match="full cached prefix"):
            await client.tracked_workflow_task_history(claim, cached_prefix=EVENTS[:2])


@pytest.mark.asyncio
async def test_tracked_history_refresh_reads_a_newly_committed_application() -> None:
    page = {
        **IDENTITY,
        "last_history_sequence": 6,
        "history_events": [
            *EVENTS,
            {"sequence": 6, "event_type": "SignalApplied", "payload": {"signal_id": "signal-1"}},
        ],
        "workflow_task_turns": [CLOSED, EMPTY, OPEN],
        "workflow_task_turn_inputs": [APPLIED, {"history_sequence": 6, "turn_sequence": 3}],
    }
    async with Client("http://test.invalid") as client:
        client.workflow_task_history = AsyncMock(return_value=page)  # type: ignore[method-assign]
        history = await client.tracked_workflow_task_history(_claim(), refresh_page_token="refresh-page")
        client.workflow_task_history.assert_awaited_once_with(
            task_id="synthetic-task", next_history_page_token="refresh-page",
            lease_owner="synthetic-worker", workflow_task_attempt=2, worker_protocol_version="1.24",
        )
    assert history.last_history_sequence == 6
    assert [record.history_sequence for record in history.applications] == [3, 6]


@pytest.mark.asyncio
@pytest.mark.parametrize(("mutation", "expected"), [
    ("other_task", "changed the claim snapshot"),
    ("other_attempt", "changed the claim snapshot"),
    ("other_head", "changed the claim snapshot"),
    ("missing_stream", "requires a list of workflow_task_turn_inputs"),
    ("repeat_token", "did not advance its opaque token"),
    ("missing_event", "complete ordered event stream"),
    ("wrong_open_turn", "does not end at the claim's open turn"),
    ("invalid_application", "absent turn"),
])
async def test_tracked_history_refuses_inconsistent_pages(mutation: str, expected: str) -> None:
    pages = _pages()
    if mutation == "other_task":
        pages[1]["task_id"] = "different-task"
    elif mutation == "other_attempt":
        pages[1]["workflow_task_attempt"] = 3
    elif mutation == "other_head":
        pages[1]["last_history_sequence"] = 6
    elif mutation == "missing_stream":
        del pages[1]["workflow_task_turn_inputs"]
    elif mutation == "repeat_token":
        pages[0]["next_history_page_token"] = "turn-page"
    elif mutation == "missing_event":
        pages[1]["history_events"].pop(1)
    elif mutation == "wrong_open_turn":
        pages[0]["workflow_task_turns"][-1]["history_start_sequence"] = 5
    else:
        pages[0]["workflow_task_turn_inputs"][0]["turn_sequence"] = 4
    async with Client("http://test.invalid") as client:
        client.workflow_task_history = AsyncMock(side_effect=pages)  # type: ignore[method-assign]
        with pytest.raises(ValueError, match=expected):
            await client.tracked_workflow_task_history(_claim())


@pytest.mark.parametrize(
    ("event_type", "payload"),
    [
        ("ServiceCallStarted", {"sequence": 1, "operation_mode": "sync", "wait_for": "accepted"}),
        ("ServiceCallStarted", {"sequence": 1, "operation_mode": "async", "wait_for": "completed"}),
        ("ServiceCallCompleted", {"sequence": 1}),
        ("ServiceCallFailed", {"sequence": 1}),
        ("ServiceCallCancelled", {"sequence": 1}),
        ("ExternalSignalDelivered", {"sequence": 1}),
        ("ExternalSignalFailed", {"sequence": 1}),
    ],
)
@pytest.mark.asyncio
async def test_command_outcome_turn_inputs_committed_pending_and_window_rules(
    event_type: str, payload: dict[str, Any],
) -> None:
    from durable_workflow._workflow_task_history import (
        TURN_CAPABILITIES,
        WorkflowTaskInput,
        read_observation_history,
        read_tracked_history,
    )
    from durable_workflow._workflow_turn_replay import WorkflowTurnReplay
    from durable_workflow.history_bundle_verify import _check_turn_projection

    assert "command_outcome_turn_inputs" in TURN_CAPABILITIES

    events = [
        {"sequence": 1, "event_type": "WorkflowStarted", "payload": {}},
        {"sequence": 2, "event_type": "ExternalSignalRequested", "payload": {"sequence": 1}},
        {"sequence": 3, "event_type": event_type, "payload": payload},
        {"sequence": 4, "event_type": "SideEffectRecorded", "payload": {"sequence": 2}},
        {"sequence": 5, "event_type": "TimerFired", "payload": {"sequence": 3}},
    ]
    turns = [
        {"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": 2},
        {"turn_sequence": 2, "history_start_sequence": 3, "history_end_sequence": 4},
        {"turn_sequence": 3, "history_start_sequence": 5, "history_end_sequence": None},
    ]

    # Committed input in (turns[0].start=1, turns[1].start=3] is accepted and matches inference.
    committed = read_observation_history(
        {
            "last_history_sequence": 5,
            "workflow_task_turns": turns,
            "workflow_task_turn_inputs": [{"history_sequence": 3, "turn_sequence": 2}],
        },
        task_id="t1",
        attempt=1,
        events=events,
    )
    inferred = read_observation_history(
        {
            "last_history_sequence": 5,
            "workflow_task_turns": turns,
            "workflow_task_turn_inputs": [],
        },
        task_id="t1",
        attempt=1,
        events=events,
    )
    replay_recorded = WorkflowTurnReplay(committed, None, ())
    replay_inferred = WorkflowTurnReplay(inferred, None, ())
    replay_recorded.enter(events[2])
    replay_inferred.enter(events[2])
    assert replay_recorded.current.turn_sequence == 2
    assert replay_recorded.current == replay_inferred.current

    # Pending input on current open turn 2 is accepted when in (1, 3].
    open_turns = [
        {"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": 2},
        {"turn_sequence": 2, "history_start_sequence": 3, "history_end_sequence": None},
    ]
    claim = {
        "task_id": "t2",
        "workflow_task_attempt": 1,
        "last_history_sequence": 3,
        "history_after_sequence": 0,
        "workflow_task_turn": open_turns[1],
        "history_events": events[:3],
        "workflow_task_turns": open_turns,
        "workflow_task_turn_inputs": [],
        "workflow_task_pending_input": {"history_sequence": 3, "turn_sequence": 2},
        "next_history_page_token": None,
        "staged_workflow_patch_state": {"turn_sequence": 2, "states": {}},
    }
    tracked = await read_tracked_history(claim, AsyncMock())
    assert tracked.pending_input == WorkflowTaskInput(3, 2)
    pending_replay = WorkflowTurnReplay(tracked, claim, ())
    pending_replay.enter(events[2])
    assert pending_replay.current.turn_sequence == 2

    # Out-of-window committed input (turn 3 has window (3, 5]) is refused.
    with pytest.raises(ValueError, match="command outcome input"):
        read_observation_history(
            {
                "last_history_sequence": 5,
                "workflow_task_turns": turns,
                "workflow_task_turn_inputs": [{"history_sequence": 3, "turn_sequence": 3}],
            },
            task_id="t1",
            attempt=1,
            events=events,
        )

    # Bundle verifier enforces the same window rule on complete bundles.
    bundle_events = [
        {"sequence": e["sequence"], "type": e["event_type"], "payload": e["payload"]}
        for e in events
    ]
    findings_late: list[dict[str, Any]] = []
    _check_turn_projection(
        {
            "workflow": {"last_history_sequence": 5},
            "history_complete": True,
            "history_events": bundle_events,
            "workflow_task_turns": turns,
            "workflow_task_turn_inputs": [{"history_sequence": 3, "turn_sequence": 3}],
            "workflow_task_open_turn": {
                "turn_sequence": 3,
                "workflow_task_id": "t3",
                "staged_patch_states": {},
            },
            "dedupe_key": "ignored",
        },
        findings_late,
    )
    assert any(f["rule"] == "bundle.turn_application_invalid" for f in findings_late)


def test_non_resolving_service_call_started_input_is_refused() -> None:
    from durable_workflow._workflow_task_history import read_observation_history

    events = [
        {"sequence": 1, "event_type": "WorkflowStarted", "payload": {}},
        {
            "sequence": 2,
            "event_type": "ServiceCallStarted",
            "payload": {"sequence": 1, "operation_mode": "sync", "wait_for": "completed"},
        },
        {"sequence": 3, "event_type": "ServiceCallCompleted", "payload": {"sequence": 1}},
    ]
    turns = [
        {"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": 1},
        {"turn_sequence": 2, "history_start_sequence": 2, "history_end_sequence": 3},
    ]
    with pytest.raises(ValueError, match="command outcome input"):
        read_observation_history(
            {
                "last_history_sequence": 3,
                "workflow_task_turns": turns,
                "workflow_task_turn_inputs": [{"history_sequence": 2, "turn_sequence": 2}],
            },
            task_id="t1",
            attempt=1,
            events=events,
        )
