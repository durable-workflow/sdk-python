"""An outer scope that is cancelled after the scope inside it was cancelled (sdk-python#733)."""

from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import workflow
from tests.overlapping_scopes_workflows import OuterScopeAfterInner

FIXTURES = Path(__file__).parent / "fixtures" / "replay_regressions"


def recorded(name: str) -> dict[str, Any]:
    value: dict[str, Any] = json.loads((FIXTURES / f"{name}.json").read_text())
    return value


def replay(value: dict[str, Any], history: list[dict[str, Any]]) -> workflow.ReplayOutcome:
    run = value["workflow"]
    return workflow.replay(
        OuterScopeAfterInner, deepcopy(history), run["input"], workflow_id=run["workflow_id"], run_id=run["run_id"],
        payload_codec=run["payload_codec"],
    )


@pytest.mark.parametrize(("name", "kind"), [
    ("outer-scope-after-the-inner-by-an-update-3-83", "timer"),
    ("outer-scope-after-the-inner-with-the-run", "activity"),
    ("outer-scope-at-a-timer-of-the-inner-cleanup-3-83", "timer"),
])
def test_a_run_that_stood_still_delivers_the_outer_cancellation_where_it_was_prepared(name: str, kind: str) -> None:
    value = recorded(name)
    outer = next(event["payload"] for event in value["history"] if event["event_type"] == "CancellationScopeOpened")
    prepared = [event["payload"] for event in value["history"]
                if event["event_type"] == "CancellationScopeDeliveryPrepared"][-1]
    intent = replay(value, value["history"]).cancellation_scope_delivery
    assert intent is not None and intent.preparation is not None
    assert (intent.context.scope_id, intent.boundary.call_kind) == (outer["scope_id"], kind)
    assert intent.boundary.sequence == prepared["sequence"]


@pytest.mark.parametrize("name", [
    "outer-scope-in-the-inner-cleanup-3-83",
    "inner-and-outer-scope-cancelled-together-3-83",
    "run-cancelled-in-the-inner-cleanup-with-one-delivery",
])
def test_the_run_replays_from_every_workflow_task(name: str) -> None:
    """A worker without the run in memory can get it after each step that ended or was cancelled."""
    value = recorded(name)
    steps = {"TimerFired", "ActivityCompleted", "CancellationScopeDelivered", "CancellationScopeDeliveryPrepared"}
    for index, event in enumerate(value["history"], start=1):
        if event["event_type"] in steps:
            outcome = replay(value, value["history"][:index])
            assert outcome.commands or outcome.cancellation_scope_delivery or outcome.cancellation_delivery, index


@pytest.mark.parametrize("name", [
    "outer-scope-in-the-inner-cleanup-3-83", "inner-and-outer-scope-cancelled-together-3-83",
])
def test_a_timer_in_the_inner_cleanup_names_the_inner_delivery_or_none(name: str) -> None:
    """The Server takes no proof by the outer delivery for a scope that has a cancellation of its own."""
    value = recorded(name)
    history = value["history"]
    inner = [event["payload"]["scope_id"] for event in history if event["event_type"] == "CancellationScopeOpened"][1]
    delivered = {event["payload"]["scope_id"]: event["id"] for event in history
                 if event["event_type"] == "CancellationScopeDelivered"}
    before = max(index for index, event in enumerate(history) if event["event_type"] == "TimerScheduled")
    (timer,) = workflow.commands_to_server_commands(replay(value, history[:before]).commands, "queue")
    proof = timer.get("cancellation_cleanup")
    if inner in delivered:
        assert (timer["cancellation_scope_id"], proof["delivery_history_event_id"]) == (inner, delivered[inner])
    else:
        assert (timer.get("cancellation_scope_id", "root"), proof) == ("root", None)
