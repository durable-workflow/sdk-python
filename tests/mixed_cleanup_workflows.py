"""Steps in the cleanup of a cancelled scope that don't all belong to the same scope (sdk-python#751)."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from durable_workflow import CancellationScopeCancelled, workflow


@workflow.defn(name="tests.replay.steps-in-a-cleanup")
class StepsInACleanup:
    """``steps`` names one step, or a list of them. If ``nested``, a scope around the cancelled one stays open."""

    def run(self, ctx: workflow.WorkflowContext, steps: str | list[str], nested: bool = False) -> Any:
        makes: dict[str, Callable[[], Any]] = {
            "timer": lambda: ctx.start_timer(2),
            "activity": lambda: ctx.schedule_activity("note", ["order-1"]),
            "local": lambda: ctx.local_activity("note", ["order-1"]),
            "child": lambda: ctx.start_child_workflow("tests.replay.noted", ["order-1"]),
            "condition": lambda: ctx.wait_condition(lambda: False, key="never", timeout=1),
            "selection": lambda: ctx.select({"timer": ctx.start_timer(20), "work": makes["activity"]()}),
        }

        def cancelled(scope: workflow.CancellationScope) -> Any:
            yield scope.cancel("gave up")
            try:
                yield ctx.start_timer(600)
            except CancellationScopeCancelled:
                with ctx.cancellation_shield():
                    if isinstance(steps, list):
                        return (yield [makes[name]() for name in steps])
                    done = yield makes[steps]()
                    return done.key if steps == "selection" else done

        def around() -> Any:
            return (yield from ctx.cancellation_scope(cancelled))

        cleaned = yield from ctx.cancellation_scope(around if nested else cancelled)
        return {"cleaned": cleaned, "noted": (yield ctx.schedule_activity("note", ["order-2"]))}


@workflow.defn(name="tests.replay.noted")
class Noted:
    def run(self, ctx: workflow.WorkflowContext, order: str) -> Any:
        yield ctx.start_timer(1)
        return order + " by a child"
