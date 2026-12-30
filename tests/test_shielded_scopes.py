"""Cancellation scopes and shields inside one another (sdk-python#652).

A shield holds back what comes from outside it. A scope that opens inside a
shield still takes its own cancellation.
"""

from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import workflow
from tests.left_open_workflows import LeavesAStepOpen
from tests.shielded_await_workflow import ShieldedAwait


def opened(sequence: int, scope: str, parent: str, shield: bool) -> dict[str, Any]:
    return {
        "id": f"opened-{scope}", "event_type": "CancellationScopeOpened", "payload": {
            "schema": "durable-workflow.cancellation-scope/v1", "workflow_run_id": "run-1", "sequence": sequence,
            "scope_id": scope, "parent_scope_id": parent, "shield_parent": shield,
        },
    }


def replay(cls: type, history: list[dict[str, Any]]) -> workflow.ReplayOutcome:
    events = [{"id": "started", "event_type": "WorkflowStarted", "payload": {}}, *history]
    return workflow.replay(
        cls, [{**event, "sequence": index, "namespace": "default"} for index, event in enumerate(events, 1)], [],
        workflow_id="workflow-1", run_id="run-1", payload_codec="avro",
    )


@workflow.defn(name="tests.shields-around-scopes")
class ShieldsAroundScopes:
    """A scope in a shield, a scope in that one, and a scope in a shield of its own."""

    def run(self, ctx: Any) -> Any:
        def innermost() -> Any:
            yield ctx.start_timer(1)

        def inner() -> Any:
            with ctx.cancellation_shield():
                yield from ctx.cancellation_scope(innermost)

        def outer() -> Any:
            yield from ctx.cancellation_scope(inner)

        with ctx.cancellation_shield():
            yield from ctx.cancellation_scope(outer)


def opening(history: list[dict[str, Any]]) -> tuple[str, bool]:
    value = replay(ShieldsAroundScopes, history).cancellation_scope_opening
    assert value is not None
    return value.parent_scope_id, value.shield_parent


def test_a_scope_is_shielded_from_its_parent_only_by_a_shield_between_them() -> None:
    history: list[dict[str, Any]] = []
    assert opening(history) == ("root", True)
    history.append(opened(1, "outer", "root", True))
    assert opening(history) == ("outer", False)
    history.append(opened(2, "inner", "outer", False))
    assert opening(history) == ("inner", True)


@pytest.mark.parametrize("shield", [True, False])
def test_a_scope_that_an_earlier_release_opened_in_a_shield_replays(shield: bool) -> None:
    outcome = replay(ShieldsAroundScopes, [
        opened(1, "outer", "root", shield), opened(2, "inner", "outer", False), opened(3, "innermost", "inner", shield),
    ])
    assert [type(command) for command in outcome.commands] == [workflow.StartTimer]


def shielded_await(name: str, within: str | None = None) -> tuple[workflow.ReplayOutcome, list[dict[str, Any]]]:
    """The recorded run with Server 3.81.0, as far as the fixture has it."""
    history = json.loads((Path(__file__).parent / "fixtures" / "shielded_await.json").read_text())[name]
    for event in history:
        event["event_type"], event["namespace"] = event.pop("type"), "default"
    start = history[0]["payload"]
    return workflow.replay(
        ShieldedAwait, deepcopy(history), [within or name], workflow_id=start["workflow_instance_id"],
        run_id=start["workflow_run_id"], payload_codec="avro",
    ), history


@pytest.mark.parametrize("name", ["shield", "outer_shield"])
def test_a_scopes_own_cancel_reaches_its_step_in_a_shield(name: str) -> None:
    """The run was cancelled first, and its cancellation still waits for the shield."""
    outcome, history = shielded_await(name)
    payloads = {event["event_type"]: event["payload"] for event in history}
    intent = outcome.cancellation_scope_delivery
    assert intent is not None
    assert intent.context.scope_id == payloads["ScopeCancellationRequested"]["scope_id"]
    assert intent.boundary.operation_sequence == payloads["ChildWorkflowScheduled"]["sequence"]


def test_a_shield_in_the_scope_holds_the_scopes_own_cancel_back() -> None:
    outcome, _ = shielded_await("shield", "in_shield")
    assert outcome.cancellation_scope_delivery is None and not outcome.commands


def test_a_scopes_delivery_at_a_step_from_a_shield_replays() -> None:
    commands = shielded_await("own_shield")[0].commands
    assert [type(command) for command in commands] == [workflow.ScheduleActivity]


def test_the_outer_scopes_delivery_leaves_the_inner_one_out() -> None:
    """Both have the run's cancellation, but the inner one arrived first."""
    commands = shielded_await("twice", "outer_shield")[0].commands
    assert [type(command) for command in commands] == [workflow.ScheduleActivity]


def test_a_shield_holds_the_runs_cancellation_back_from_a_step_left_open() -> None:
    path = Path(__file__).parent / "fixtures/replay_regressions/a-shield-holds-the-runs-cancellation.json"
    recorded = json.loads(path.read_text())
    history = recorded["history"]
    asked = next(place for place, event in enumerate(history) if event["type"] == "CancellationScopeRequested")
    outcome = workflow.replay(
        LeavesAStepOpen, history[:asked + 1], recorded["workflow"]["input"], run_id=recorded["workflow"]["run_id"],
        workflow_id=recorded["workflow"]["workflow_id"], payload_codec="avro",
    )
    assert outcome.cancellation_scope_delivery is None
