"""A cancellation arrives at the step after a call that takes no sequence of its own.

Such a call is a handle of ``ctx.select()`` that has ended, the cancellation of a member, or an
empty list. The step after it has the sequence at which replay sees the call. The histories are
from Server 3.77.0 and end with the delivery of the cancellation.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import Callable, Generator
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import CancellationScopeCancelled, WorkflowCancelled, workflow
from durable_workflow.workflow import ScheduleActivity, WorkflowContext, replay

RUNS: dict[str, dict[str, Any]] = json.loads(
    (Path(__file__).parent / "fixtures" / "calls-that-leave-no-step.json").read_text(encoding="utf-8"),
)
Calls = Callable[[WorkflowContext], Generator[Any, Any, None]]


def activity(ctx: WorkflowContext, seconds: int = 0) -> Any:
    return ctx.schedule_activity("ok", [seconds])


def child(ctx: WorkflowContext, seconds: int) -> Any:
    return ctx.start_child_workflow("kid", [seconds])


KINDS: dict[str, Callable[[WorkflowContext, int], Any]] = {
    "timer": lambda ctx, seconds: ctx.start_timer(seconds),
    "activity": activity,
    "child": child,
    "group": lambda ctx, seconds: [child(ctx, seconds), child(ctx, seconds)],
    "condition": lambda ctx, seconds: ctx.wait_condition(lambda: False, key=f"k{seconds}", timeout=seconds),
}


def other(ctx: WorkflowContext, kind: str, seconds: int) -> Any:
    """A partner that the Server admits beside this kind of member."""
    if kind != "timer":
        return ctx.start_timer(seconds)
    return activity(ctx) if seconds == 1 else child(ctx, seconds)


def read(handle: Any) -> Generator[Any, Any, None]:
    with contextlib.suppress(Exception, CancellationScopeCancelled):
        yield handle


def a_race(what: str, kind: str) -> Calls:
    def calls(ctx: WorkflowContext) -> Generator[Any, Any, None]:
        if what in {"read-winner", "cancel-ended"}:
            race = yield ctx.select({"x": KINDS[kind](ctx, 1), "o": other(ctx, kind, 500)})
        else:
            seconds = 4 if what == "read-late-loser" else 500
            race = yield ctx.select({"o": other(ctx, kind, 1), "x": KINDS[kind](ctx, seconds)})
        if what.startswith("read"):
            yield race.handles["x"]
            return
        yield race.handles["x"].cancel()
        if what == "cancel-read":
            yield from read(race.handles["x"])
        if what == "cancel-again-later":
            yield activity(ctx)
            yield race.handles["x"].cancel()
    return calls


def failed_activity(ctx: WorkflowContext) -> Generator[Any, Any, None]:
    race = yield ctx.select({
        "o": ctx.start_timer(1), "x": ctx.schedule_activity("bad", [], retry_policy={"max_attempts": 2}),
    })
    yield from read(race.handles["x"])


def failed_child(ctx: WorkflowContext) -> Generator[Any, Any, None]:
    race = yield ctx.select({"o": ctx.start_timer(3), "x": ctx.start_child_workflow("badkid", [])})
    yield from read(race.handles["x"])


def read_twice(ctx: WorkflowContext) -> Generator[Any, Any, None]:
    race = yield ctx.select({"x": activity(ctx), "o": ctx.start_timer(900)})
    yield race.handles["x"]
    yield race.handles["x"]


def abandoned(ctx: WorkflowContext) -> Generator[Any, Any, None]:
    def body(scope: Any) -> Generator[Any, Any, Any]:
        race = yield ctx.select({
            "x": ctx.schedule_activity("ok", [12], cancellation_policy="abandon", schedule_to_close_timeout=60),
            "o": ctx.start_timer(1),
        })
        yield scope.cancel("x")
        yield from read(race.handles["x"])
        return race.handles["x"]

    yield from read((yield from ctx.cancellation_scope(body)))


def empty_list(ctx: WorkflowContext) -> Generator[Any, Any, None]:
    yield []


def step_and_empty_list(ctx: WorkflowContext) -> Generator[Any, Any, None]:
    yield activity(ctx)
    yield []


OTHERS: dict[str, Calls] = {
    "read_failed_activity": failed_activity, "read_failed_child": failed_child, "read_twice": read_twice,
    "fenced_abandoned": abandoned, "empty_list": empty_list, "after_step_empty": step_and_empty_list,
}


@pytest.mark.parametrize("name", RUNS)
def test_the_cleanup_runs(name: str) -> None:
    form, where = name.split(".")
    calls = OTHERS[form] if form in OTHERS else a_race(*form.rsplit("-", 1))

    @workflow.defn(name="calls")
    class Calling:
        def run(self, ctx: WorkflowContext, how: str) -> Generator[Any, Any, None]:
            def body(_: Any) -> Generator[Any, Any, None]:
                yield from calls(ctx)
                yield ctx.start_timer(600)

            try:
                yield from (body(None) if how == "run" else ctx.cancellation_scope(body))
            except (WorkflowCancelled, CancellationScopeCancelled):
                with ctx.cancellation_shield():
                    yield ctx.schedule_activity("clean up", [])
                raise

    run = RUNS[name]
    outcome = replay(Calling, run["history"], [where], workflow_id=run["workflow_id"], run_id=run["run_id"])
    assert [command.activity_type for command in outcome.commands if isinstance(command, ScheduleActivity)] == [
        "clean up",
    ]
    assert len(outcome.commands) == 1
