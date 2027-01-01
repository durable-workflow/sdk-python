"""A dropped replay can leave generators that the garbage collector ends later, while the worker replays another run."""
from __future__ import annotations

import gc
from collections.abc import Callable
from typing import Any

import pytest

from durable_workflow import workflow
from durable_workflow.workflow import replay
from tests.test_cooperative_cancellation import completed_activity

ENDED: list[str] = []


class Rows:
    """Keeps its own generator, so only the collector ends it."""

    def __init__(self, ctx: Any, act: Callable[[Any], Any]) -> None:
        self.ctx, self.act, self.rows = ctx, act, self.read()

    def read(self) -> Any:
        try:
            yield 1
            yield 2
        finally:
            ENDED.append("rows")
            self.act(self.ctx)


def shield(ctx: Any) -> None:
    with ctx.cancellation_shield():
        ctx.start_timer(5)


def scope(ctx: Any) -> None:
    next(ctx.cancellation_scope(lambda: ctx.schedule_activity("left", [])))


def step_as_condition(ctx: Any) -> None:
    if ctx.patched("left"):
        ctx.schedule_activity("left", [])


ACTS: dict[str, Callable[[Any], Any]] = {
    "activity": lambda ctx: ctx.schedule_activity("left", []),
    "child": lambda ctx: ctx.start_child_workflow("left", []),
    "condition": lambda ctx: ctx.wait_condition(lambda: True, key="left"),
    "side effect": lambda ctx: ctx.side_effect(lambda: ENDED.append("side effect")),
    "log": lambda ctx: ctx.logger.warning("left"),
    "shield": shield,
    "scope": scope,
    "step as condition": step_as_condition,
    "error": lambda ctx: 1 / 0,
}


@workflow.defn(name="tests.leftover.first")
class First:
    act: Callable[[Any], Any]

    def run(self, ctx: Any) -> Any:
        rows = Rows(ctx, self.act)
        next(rows.rows)
        yield ctx.schedule_activity("first", [])


@workflow.defn(name="tests.leftover.second")
class Second:
    def run(self, ctx: Any) -> Any:
        yield ctx.schedule_activity("before", [])
        gc.collect()
        yield ctx.schedule_activity("after", [])


@pytest.mark.filterwarnings("ignore::pytest.PytestUnraisableExceptionWarning")
@pytest.mark.parametrize("act", ACTS)
def test_a_leftover_generator_changes_nothing_in_another_run(act: str, caplog: Any) -> None:
    history = [completed_activity(1, "before", None)]
    gc.collect()
    expected = replay(Second, history, []).commands
    gc.disable()
    try:
        First.act = staticmethod(ACTS[act])  # type: ignore[assignment]
        replay(First, [], []).close()
        ENDED.clear()
        commands = replay(Second, history, []).commands
    finally:
        gc.enable()

    assert ENDED == ["rows"]  # it ended in the second run
    assert commands == expected
    assert [command.activity_type for command in commands] == ["after"]  # type: ignore[union-attr]
    assert not caplog.records
