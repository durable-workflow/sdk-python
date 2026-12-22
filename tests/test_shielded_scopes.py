"""Cancellation scopes and shields inside one another (sdk-python#652).

A shield holds back what comes from outside it. A scope that opens inside a
shield still takes its own cancellation.
"""

from __future__ import annotations

from typing import Any

import pytest

from durable_workflow import workflow
from durable_workflow.errors import NonDeterministicReplayError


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
        allow_cancellation_scope_authoring=True, allow_cancellation_scope_delivery=True,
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


def test_an_opening_that_changed_is_refused() -> None:
    with pytest.raises(NonDeterministicReplayError, match="original parent or shielding changed"):
        replay(ShieldsAroundScopes, [opened(1, "outer", "root", True), opened(2, "inner", "outer", True)])

    @workflow.defn(name="tests.shield-parent")
    class ShieldParent:
        def run(self, ctx: Any) -> Any:
            yield from ctx.cancellation_scope(lambda: ctx.start_timer(1), shield_parent=True)

    with pytest.raises(NonDeterministicReplayError, match="original parent or shielding changed"):
        replay(ShieldParent, [opened(1, "outer", "root", False)])
