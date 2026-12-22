"""Steps in a scope whose cancellation the workflow already received (.github#916)."""

from __future__ import annotations

import json
from collections.abc import Callable, Generator
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import CancellationScopeCancelled, workflow
from durable_workflow._cancellation_scope import CAPABILITY_V1_WAITS

FIXTURE = Path(__file__).parent / "fixtures" / "replay_regressions" / "step-after-scope-delivery.json"


def go_on(after: Callable[[workflow.WorkflowContext], Generator[Any, Any, Any]]) -> tuple[workflow.ReplayOutcome, str]:
    """Continue the recorded run, whose scope runs ``after`` once its cancellation arrived."""
    value = json.loads(FIXTURE.read_text())
    run = value["workflow"]

    class Late:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            def body():  # type: ignore[no-untyped-def]
                with pytest.raises(CancellationScopeCancelled):
                    yield ctx.schedule_activity(
                        "step", [{"x": 22, "fail": False}], queue=run["workflow_id"][:12] + "-work",
                        start_to_close_timeout=180, schedule_to_close_timeout=300, cancellation_policy="try_cancel",
                    )
                yield from after(ctx)
            try:
                yield from ctx.cancellation_scope(body)
            finally:
                scopes.append(ctx._cancellation_scope_id)
            yield ctx.start_timer(4)

    scopes: list[str] = []
    outcome = workflow.replay(
        Late, deepcopy(value["history"]), [], workflow_id=run["workflow_id"], run_id=run["run_id"],
        payload_codec="avro", allow_cancellation_scope_authoring=True, allow_cancellation_scope_delivery=True,
        cancellation_scope_capability=CAPABILITY_V1_WAITS,
    )
    opened = next(event["payload"]["scope_id"] for event in value["history"]
                  if event["event_type"] == "CancellationScopeOpened")
    return outcome, opened


STEPS: dict[str, Callable[[workflow.WorkflowContext], Any]] = {
    "activity": lambda ctx: ctx.schedule_activity("next", []),
    "local activity": lambda ctx: ctx.local_activity("next", []),
    "timer": lambda ctx: ctx.start_timer(1),
    "child": lambda ctx: ctx.start_child_workflow("next"),
    "condition": lambda ctx: ctx.wait_condition(lambda: False, key="never"),
    "group": lambda ctx: [ctx.start_timer(1), ctx.schedule_activity("next", [])],
    "selection": lambda ctx: ctx.select({"timer": ctx.start_timer(1), "work": ctx.schedule_activity("next", [])}),
}


@pytest.mark.parametrize("step", STEPS)
def test_a_new_step_in_a_cancelled_scope_raises_its_cancellation(step: str) -> None:
    raised: list[str | None] = []

    def after(ctx: workflow.WorkflowContext) -> Generator[Any, Any, Any]:
        for _ in range(2):
            try:
                yield STEPS[step](ctx)
            except CancellationScopeCancelled as error:
                raised.append(error.scope_id)

    outcome, scope_id = go_on(after)
    assert raised == [scope_id, scope_id]
    # Nothing is sent for the steps. The run goes on to its own cancellation, after the scope.
    assert outcome.commands == []
    assert outcome.cancellation_delivery is not None
    assert outcome.cancellation_delivery.call_kind == "timer"


def test_no_scope_opens_in_a_cancelled_scope() -> None:
    opened: list[str] = []

    def after(ctx: workflow.WorkflowContext) -> Generator[Any, Any, Any]:
        with pytest.raises(CancellationScopeCancelled):
            yield from ctx.cancellation_scope(lambda: opened.append("inner"))

    outcome, _ = go_on(after)
    assert opened == []
    assert outcome.cancellation_scope_opening is None
    assert outcome.cancellation_delivery is not None


def test_a_shielded_scope_opens_outside_the_cancelled_one() -> None:
    def after(ctx: workflow.WorkflowContext) -> Generator[Any, Any, Any]:
        yield from ctx.cancellation_scope(lambda: ctx.start_timer(1), shield_parent=True)

    outcome, _ = go_on(after)
    assert outcome.cancellation_scope_opening == workflow.CancellationScopeOpening(3, "root", True)


@pytest.mark.parametrize("step,scoped", [("activity", False), ("child", False), ("timer", True)])
def test_shielded_cleanup_still_runs(step: str, scoped: bool) -> None:
    def after(ctx: workflow.WorkflowContext) -> Generator[Any, Any, Any]:
        with ctx.cancellation_shield():
            yield STEPS[step](ctx)

    outcome, scope_id = go_on(after)
    (command,) = workflow.commands_to_server_commands(outcome.commands, "queue", size_warning=None)
    # The Server takes a timer in the cancelled scope as cleanup. Other steps belong to the run.
    assert command.get("cancellation_scope_id", "root") == (scope_id if scoped else "root")
    assert ("cancellation_cleanup" in command) == scoped


def test_a_loop_in_a_cancelled_scope_fails_the_task() -> None:
    def after(ctx: workflow.WorkflowContext) -> Generator[Any, Any, Any]:
        while True:
            try:
                yield ctx.start_timer(1)
            except CancellationScopeCancelled:
                continue

    with pytest.raises(workflow.CancelledScopeLoop, match="more than 1000 steps in the cancelled scope"):
        go_on(after)
