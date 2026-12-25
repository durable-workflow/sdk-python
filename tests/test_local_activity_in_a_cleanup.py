"""A local activity in the shield of a cancelled scope (sdk-python#749)."""

from __future__ import annotations

import json
from collections.abc import Callable, Generator
from typing import Any

import pytest

from durable_workflow import CancellationScopeCancelled, workflow
from durable_workflow.errors import CancellationScopeNotSupported
from durable_workflow.workflow import LocalActivityExecutionAborted, RecordLocalActivity
from tests.local_cleanup_workflows import LocalActivityInACleanup
from tests.test_cancelled_scope_steps import FIXTURE, go_on

Factory = Callable[[workflow.WorkflowContext], Any]


def shielded(factory: Factory) -> Callable[[workflow.WorkflowContext], Generator[Any, Any, Any]]:
    def after(ctx: workflow.WorkflowContext) -> Generator[Any, Any, Any]:
        with ctx.cancellation_shield():
            yield factory(ctx)
    return after


@pytest.mark.parametrize(("factory", "count"), [
    (lambda ctx: ctx.local_activity("refund", []), 1),
    (lambda ctx: [ctx.local_activity("refund", []), ctx.local_activity("refund", [])], 2),
])
def test_it_runs_outside_the_cancelled_scope(factory: Factory, count: int) -> None:
    outcome, _ = go_on(shielded(factory))
    assert [type(command) for command in outcome.commands] == [RecordLocalActivity] * count
    assert {command._cancellation_scope_id for command in outcome.commands} == {"root"}  # type: ignore[union-attr]


def test_without_a_shield_it_gets_the_cancellation() -> None:
    raised: list[str | None] = []

    def after(ctx: workflow.WorkflowContext) -> Generator[Any, Any, Any]:
        for step in (ctx.local_activity("refund", []), [ctx.local_activity("refund", [])]):
            try:
                yield step
            except CancellationScopeCancelled as error:
                raised.append(error.scope_id)

    outcome, scope_id = go_on(after)
    assert raised == [scope_id, scope_id]
    assert outcome.commands == []


def test_a_list_with_a_timer_needs_the_capabilities_of_any_such_list() -> None:
    with pytest.raises(LocalActivityExecutionAborted, match="prepared_local_activity_groups"):
        go_on(shielded(lambda ctx: [ctx.start_timer(1), ctx.local_activity("refund", [])]))


def test_it_is_refused_if_a_scope_around_the_cancelled_one_is_open() -> None:
    value = json.loads((FIXTURE.parent / "a-skipped-cleanup-in-an-open-scope.json").read_text())
    run, history = value["workflow"], value["history"]
    delivered = [event["event_type"] for event in history].index("CancellationScopeDelivered")
    with pytest.raises(CancellationScopeNotSupported, match=r"ctx\.schedule_activity\(\.\.\.\)"):
        workflow.replay(
            LocalActivityInACleanup, history[:delivered + 1], run["input"], workflow_id=run["workflow_id"],
            run_id=run["run_id"], payload_codec="avro",
        )
