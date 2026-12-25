"""The workflows whose runs ``tests/fixtures/recorded_runs`` holds. Changing one makes its runs useless."""

from __future__ import annotations

import contextlib
import time
from typing import Any

from durable_workflow import (
    ActivityFailed,
    CancellationScopeCancelled,
    ChildWorkflowFailed,
    WorkflowCancelled,
    activity,
    workflow,
)
from durable_workflow.workflow import WorkflowContext


@activity.defn(name="recorded.work")
def work(seconds: float, value: Any) -> Any:
    time.sleep(seconds)
    return value


class Recorded:
    """Notes what the workflow saw at each point, and when."""

    def __init__(self) -> None:
        self.items: list[Any] = []
        self.log: list[Any] = []
        self.ctx: Any = None

    @workflow.signal("add")
    def add(self, item: Any) -> None:
        self.items.append(item)

    @workflow.update("note")
    def note(self, item: Any) -> int:
        if item == "refuse":
            raise ValueError("refused")
        if item == "throw":
            self.items.append("before the throw")
            raise ZeroDivisionError("the handler threw")
        self.items.append(f"update {item}")
        return len(self.items)

    @workflow.update("stop")
    def stop(self) -> str:
        self.items.append("stop")
        self.ctx.request_scope_cancellation(self.ctx.cancellation_scope_id(), "stopped")
        return "stopping"

    def mark(self, ctx: WorkflowContext, what: Any) -> None:
        self.log.append([what, list(self.items), ctx.now().isoformat()])

    def finish(self, ctx: WorkflowContext, seconds: int = 1):  # type: ignore[no-untyped-def]
        """A step after the wait: its argument shows what the live run saw."""
        yield ctx.schedule_activity("recorded.work", [0, list(self.log)])
        yield ctx.start_timer(seconds)
        self.mark(ctx, "end")
        return self.log


@workflow.defn(name="recorded.wait")
class Wait(Recorded):
    def run(self, ctx: WorkflowContext, count: int, limit: int | None):  # type: ignore[no-untyped-def]
        self.mark(ctx, (yield ctx.wait_condition(lambda: len(self.items) >= count, key="wait", timeout=limit)))
        return (yield from self.finish(ctx))


@workflow.defn(name="recorded.race")
class Race(Recorded):
    """A condition against a timer. Then the loser, if it is the condition, is awaited too."""

    def run(self, ctx: WorkflowContext, count: int, seconds: int, again: bool):  # type: ignore[no-untyped-def]
        won = yield ctx.select({
            "timer": ctx.start_timer(seconds),
            "enough": ctx.wait_condition(lambda: len(self.items) >= count, key="enough"),
        })
        self.mark(ctx, [won.key, won.value])
        if again:
            self.mark(ctx, (yield won.handles["enough"]))
        return (yield from self.finish(ctx))


@workflow.defn(name="recorded.scope")
class Scope(Recorded):
    def run(self, ctx: WorkflowContext, count: int, limit: int | None):  # type: ignore[no-untyped-def]
        self.ctx = ctx

        def body(_: Any):  # type: ignore[no-untyped-def]
            return (yield ctx.wait_condition(lambda: len(self.items) >= count, key="scoped", timeout=limit))

        try:
            self.mark(ctx, (yield from ctx.cancellation_scope(body)))
        except CancellationScopeCancelled:
            self.mark(ctx, "scope cancelled")
        return (yield from self.finish(ctx))


@workflow.defn(name="recorded.scope-goes-on")
class ScopeGoesOn(Recorded):
    """A cancelled scope whose body goes on with a condition that is already true."""

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        self.ctx = ctx

        def body(_: Any):  # type: ignore[no-untyped-def]
            try:
                yield ctx.start_timer(600)
            except CancellationScopeCancelled:
                self.mark(ctx, "cancelled")
                try:
                    self.mark(ctx, (yield ctx.wait_condition(lambda: True, key="held")))
                except CancellationScopeCancelled:
                    self.mark(ctx, "cancelled again")

        yield from ctx.cancellation_scope(body)
        return (yield from self.finish(ctx))


@workflow.defn(name="recorded.scope-cancels-itself")
class ScopeCancelsItself(Recorded):
    """The workflow cancels its scope in the task that answers an update."""

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        def body(scope: Any):  # type: ignore[no-untyped-def]
            yield ctx.wait_condition(lambda: len(self.items) >= 1, key="note")
            yield scope.cancel("the workflow's own")
            yield ctx.start_timer(600)

        try:
            yield from ctx.cancellation_scope(body)
        except CancellationScopeCancelled:
            self.mark(ctx, "scope cancelled")
        return (yield from self.finish(ctx))


@workflow.defn(name="recorded.already-true")
class AlreadyTrue(Recorded):
    def run(self, ctx: WorkflowContext, seconds: int):  # type: ignore[no-untyped-def]
        self.mark(ctx, (yield ctx.wait_condition(lambda: len(self.items) >= 1, key="first")))
        self.mark(ctx, (yield ctx.wait_condition(lambda: len(self.items) >= 1, key="again", timeout=60)))
        self.mark(ctx, (yield ctx.wait_condition(lambda: False, key="no time", timeout=0)))
        won = yield ctx.select({
            "charge": ctx.schedule_activity("recorded.work", [0, "charged"]),
            "approved": ctx.wait_condition(lambda: len(self.items) >= 1, key="approved"),
        })
        self.mark(ctx, won.key)
        return (yield from self.finish(ctx, seconds))


@workflow.defn(name="recorded.steps")
class Steps(Recorded):
    """Reads the messages without waiting for them."""

    def run(self, ctx: WorkflowContext, *seconds: float):  # type: ignore[no-untyped-def]
        for index, length in enumerate(seconds):
            self.mark(ctx, (yield ctx.schedule_activity("recorded.work", [length, index])))
        self.mark(ctx, (yield ctx.wait_condition(lambda: len(self.items) >= 1, key="any")))
        return (yield from self.finish(ctx))


@workflow.defn(name="recorded.timer")
class Timer(Recorded):
    def run(self, ctx: WorkflowContext, seconds: int):  # type: ignore[no-untyped-def]
        self.mark(ctx, (yield ctx.start_timer(seconds)))
        return (yield from self.finish(ctx))


@workflow.defn(name="recorded.child")
class Child:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.start_timer(600)


@workflow.defn(name="recorded.cleanup")
class Cleanup(Recorded):
    """A run that is cancelled at a step of the given kind. Its cleanup reaches a condition that is already true."""

    def step(self, ctx: WorkflowContext, kind: str) -> Any:
        condition = ctx.wait_condition(lambda: len(self.items) >= 1, key="step", timeout=600)
        if kind == "timer":
            return ctx.start_timer(600)
        if kind == "wait":
            return condition
        if kind == "race":
            return ctx.select({"timer": ctx.start_timer(600), "enough": condition})
        if kind == "race with a child":
            return ctx.select({"child": ctx.start_child_workflow("recorded.child", []), "enough": condition})
        return [ctx.start_timer(600), ctx.schedule_activity("recorded.work", [0, "in a group"])]

    def run(self, ctx: WorkflowContext, *kinds: str):  # type: ignore[no-untyped-def]
        try:
            for kind in kinds:
                yield self.step(ctx, kind)
        except WorkflowCancelled:
            self.mark(ctx, "cancelled")
            with ctx.cancellation_shield():
                self.mark(ctx, (yield ctx.wait_condition(lambda: True, key="held")))
                yield ctx.schedule_activity("recorded.work", [0, list(self.log)])
            raise


@workflow.defn(name="recorded.loser")
class Loser(Recorded):
    """A cancellation of the run or of a scope, while the workflow awaits the condition that lost a race."""

    def run(self, ctx: WorkflowContext, scoped: bool, itself: bool, seconds: int):  # type: ignore[no-untyped-def]
        self.ctx = ctx

        def body(scope: Any):  # type: ignore[no-untyped-def]
            won = yield ctx.select({
                "timer": ctx.start_timer(1),
                "enough": ctx.wait_condition(lambda: len(self.items) >= 1, key="enough"),
            })
            self.mark(ctx, won.key)
            if itself:
                yield scope.cancel("the race is over")
            for _ in range(2):
                try:
                    self.mark(ctx, (yield won.handles["enough"]))
                except CancellationScopeCancelled:
                    self.mark(ctx, "scope cancelled")

        try:
            yield from (ctx.cancellation_scope(body) if scoped else body(None))
        except WorkflowCancelled:
            self.mark(ctx, "cancelled")
            with ctx.cancellation_shield():
                yield ctx.start_timer(seconds)
                self.mark(ctx, "cleaned up")
                yield ctx.schedule_activity("recorded.work", [0, list(self.log)])
            raise
        return (yield from self.finish(ctx, seconds))


@workflow.defn(name="recorded.passed")
class Passed(Recorded):
    """The run is cancelled while a worker holds the task in which the conditions become true."""

    def run(self, ctx: WorkflowContext, scoped: bool):  # type: ignore[no-untyped-def]
        def enough() -> Any:
            return ctx.wait_condition(lambda: len(self.items) >= 1, key="enough")

        def body(_: Any):  # type: ignore[no-untyped-def]
            won = yield ctx.select({"timer": ctx.start_timer(60), "enough": enough()})
            self.mark(ctx, [won.key, (yield enough())])
            yield ctx.start_timer(60)

        try:
            yield from (ctx.cancellation_scope(body) if scoped else body(None))
        except (CancellationScopeCancelled, WorkflowCancelled) as error:
            self.mark(ctx, type(error).__name__)
            with ctx.cancellation_shield():
                yield ctx.schedule_activity("recorded.work", [0, list(self.log)])
            raise


@workflow.defn(name="recorded.then-scope")
class ThenScope(Recorded):
    """A message ends a wait, and the same task opens a scope with a timer in it."""

    def run(self, ctx: WorkflowContext, stream: bool, seconds: int, cleanup: int):  # type: ignore[no-untyped-def]
        self.ctx = ctx

        def body(_: Any):  # type: ignore[no-untyped-def]
            return (yield ctx.start_timer(seconds))

        try:
            if stream:
                message = yield from ctx.message_stream("inbox").receive_one()
                self.mark(ctx, message.arguments)
            else:
                self.mark(ctx, (yield ctx.wait_condition(lambda: len(self.items) >= 1, key="go")))
            try:
                yield from ctx.cancellation_scope(body)
                self.mark(ctx, "timer fired")
            except CancellationScopeCancelled:
                self.mark(ctx, "scope cancelled")
            return (yield from self.finish(ctx, cleanup))
        except WorkflowCancelled:
            self.mark(ctx, "cancelled")
            with ctx.cancellation_shield():
                yield ctx.start_timer(cleanup)
                self.mark(ctx, "cleaned up")
                yield ctx.schedule_activity("recorded.work", [0, list(self.log)])
            raise


@workflow.defn(name="recorded.stream")
class Stream(Recorded):
    def run(self, ctx: WorkflowContext, seconds: float, again: bool):  # type: ignore[no-untyped-def]
        inbox = ctx.message_stream("inbox")
        first = yield from inbox.receive_one()
        self.mark(ctx, first.arguments)
        yield ctx.schedule_activity("recorded.work", [seconds, None])
        for _ in range(2):
            message = yield from inbox.receive_one()
            self.mark(ctx, message.arguments)
        if again:
            return ctx.continue_as_new(seconds, False)
        return (yield from self.finish(ctx))


@workflow.defn(name="recorded.approval")
class Approval(Recorded):
    """One condition ends. The next one is cancelled, with its scope or with the run."""

    def run(self, ctx: WorkflowContext, scoped: bool):  # type: ignore[no-untyped-def]
        self.ctx = ctx

        def body(_: Any):  # type: ignore[no-untyped-def]
            yield ctx.wait_condition(lambda: len(self.items) >= 9, key="paid", timeout=60)

        self.mark(ctx, (yield ctx.wait_condition(lambda: len(self.items) >= 2, key="approved", timeout=60)))
        try:
            yield from (ctx.cancellation_scope(body) if scoped else body(None))
        except (CancellationScopeCancelled, WorkflowCancelled) as error:
            self.mark(ctx, type(error).__name__)
            with ctx.cancellation_shield():
                yield ctx.schedule_activity("recorded.work", [0, list(self.log)])
            if not scoped:
                raise
        return self.log


@workflow.defn(name="recorded.limited-race")
class LimitedRace(Recorded):
    """A scope is cancelled while a condition with a time limit races against a timer in it."""

    def run(self, ctx: WorkflowContext, seconds: int):  # type: ignore[no-untyped-def]
        self.ctx = ctx

        def body(_: Any):  # type: ignore[no-untyped-def]
            yield ctx.select({
                "timer": ctx.start_timer(600),
                "enough": ctx.wait_condition(lambda: len(self.items) >= 9, key="enough", timeout=500),
            })

        try:
            yield from ctx.cancellation_scope(body)
        except CancellationScopeCancelled:
            self.mark(ctx, "scope cancelled")
        return (yield from self.finish(ctx, seconds))


@workflow.defn(name="recorded.cancelled-before")
class CancelledBefore(Recorded):
    """The first call after a cancellation is a condition that is already true."""

    def run(self, ctx: WorkflowContext, scoped: bool):  # type: ignore[no-untyped-def]
        def rest(_: Any):  # type: ignore[no-untyped-def]
            self.mark(ctx, (yield ctx.wait_condition(lambda: True, key="held")))
            yield ctx.schedule_activity("recorded.work", [0, "never sent"])

        def body(scope: Any):  # type: ignore[no-untyped-def]
            yield ctx.schedule_activity("recorded.work", [2, None])
            if scoped:
                yield scope.cancel("the workflow's own")
                yield from ctx.cancellation_scope(rest)
            yield from rest(None)

        try:
            yield from (ctx.cancellation_scope(body) if scoped else body(None))
        except (CancellationScopeCancelled, WorkflowCancelled) as error:
            self.mark(ctx, type(error).__name__)
            with ctx.cancellation_shield():
                yield ctx.schedule_activity("recorded.work", [0, list(self.log)])
            if not scoped:
                raise
        return self.log


@workflow.defn(name="recorded.after-its-cancel")
class AfterItsCancel(Recorded):
    """The workflow cancels its scope, and goes on in it with conditions that are already true."""

    def run(self, ctx: WorkflowContext, seconds: int):  # type: ignore[no-untyped-def]
        def body(scope: Any):  # type: ignore[no-untyped-def]
            yield scope.cancel("the workflow's own")
            for key in ("first", "second", "third"):
                try:
                    if key == "first":
                        yield ctx.start_timer(600)
                    self.mark(ctx, (yield ctx.wait_condition(lambda: True, key=key)))
                except CancellationScopeCancelled:
                    self.mark(ctx, "cancelled")
                if key == "second":
                    yield ctx.side_effect(lambda: "between")

        yield from ctx.cancellation_scope(body)
        return (yield from self.finish(ctx, seconds))


@workflow.defn(name="recorded.held-race")
class HeldRace(Recorded):
    """A race that a true condition wins at once. The cancellation goes to the step after it."""

    def run(self, ctx: WorkflowContext, scoped: bool, seconds: int):  # type: ignore[no-untyped-def]
        self.ctx = ctx

        def body(_: Any):  # type: ignore[no-untyped-def]
            yield ctx.start_timer(3)
            won = yield ctx.select({"held": ctx.wait_condition(lambda: True, key="held"),
                                    "timer": ctx.start_timer(600)})
            self.mark(ctx, won.key)
            yield ctx.start_timer(300)

        try:
            yield from (ctx.cancellation_scope(body) if scoped else body(None))
        except (CancellationScopeCancelled, WorkflowCancelled) as error:
            self.mark(ctx, type(error).__name__)
            with ctx.cancellation_shield():
                yield ctx.start_timer(seconds)
                yield ctx.schedule_activity("recorded.work", [0, list(self.log)])
            if not scoped:
                raise
        return self.log


@workflow.defn(name="recorded.shield-in-a-scope")
class ShieldInAScope(Recorded):
    """The run is cancelled while a shield, or a saga that compensates, is open inside a scope."""

    def run(self, ctx: WorkflowContext, saga: bool, seconds: float, cleanup: int):  # type: ignore[no-untyped-def]
        def forward(_saga: Any):  # type: ignore[no-untyped-def]
            yield ctx.start_timer(1)
            raise ValueError("no stock")

        def body(_: Any):  # type: ignore[no-untyped-def]
            try:
                if saga:
                    steps = ctx.saga()
                    for name in ("first", "second"):
                        steps.add_compensation("recorded.work", [seconds, name])
                    yield from steps.run(forward)
                with ctx.cancellation_shield():
                    for name in ("first", "second"):
                        self.mark(ctx, (yield ctx.schedule_activity("recorded.work", [seconds, name])))
            except (Exception, WorkflowCancelled) as error:
                self.mark(ctx, type(error).__name__)
            yield ctx.start_timer(600)

        try:
            yield from ctx.cancellation_scope(body)
        except WorkflowCancelled as error:
            self.mark(ctx, type(error).__name__)
            with ctx.cancellation_shield():
                yield ctx.start_timer(cleanup)
                yield ctx.schedule_activity("recorded.work", [0, list(self.log)])
            raise


@workflow.defn(name="recorded.step-after-a-handle")
class StepAfterAHandle(Recorded):
    """The cancellation arrives at the step after a race's handle, which takes no sequence of its own."""

    def run(  # type: ignore[no-untyped-def]
        self, ctx: WorkflowContext, scoped: bool, seconds: float, shield: bool, limit: int,
    ):
        self.ctx = ctx

        def body(_: Any):  # type: ignore[no-untyped-def]
            won = yield ctx.select({
                "timer": ctx.start_timer(limit), "work": ctx.schedule_activity("recorded.work", [seconds, "done"]),
            })
            with ctx.cancellation_shield() if shield else contextlib.nullcontext():
                self.mark(ctx, [won.key, (yield won.handles["work"])])
            yield ctx.start_timer(600)

        try:
            yield from (ctx.cancellation_scope(body) if scoped else body(None))
        except (CancellationScopeCancelled, WorkflowCancelled) as error:
            self.mark(ctx, type(error).__name__)
            with ctx.cancellation_shield():
                yield ctx.schedule_activity("recorded.work", [0, list(self.log)])
            if "stop" not in self.items:
                raise
        return self.log


@activity.defn(name="recorded.fail")
def fail(message: str) -> None:
    raise ValueError(message)


@workflow.defn(name="recorded.answer")
class Answer:
    def run(self, ctx: WorkflowContext, seconds: int, answer: Any):  # type: ignore[no-untyped-def]
        yield ctx.start_timer(seconds)
        if answer == "refuse":
            raise ValueError("refused")
        return answer


@workflow.defn(name="recorded.every-step")
class EveryStep(Recorded):
    """Each kind of step, alone, in a group and in a race, with each of its ends."""

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        def work(value: Any, seconds: float = 0) -> Any:
            return ctx.schedule_activity("recorded.work", [seconds, value])

        def broken(message: str) -> Any:
            return ctx.schedule_activity("recorded.fail", [message], retry_policy={"max_attempts": 1})

        def child(answer: Any, seconds: int = 1, **options: Any) -> Any:
            return ctx.start_child_workflow("recorded.answer", [seconds, answer], **options)

        def caught(step: Any):  # type: ignore[no-untyped-def]
            try:
                self.log.append((yield step))
            except (ActivityFailed, ChildWorkflowFailed) as error:
                self.log.append(str(error))

        yield from caught(work("alone"))
        yield from caught(broken("alone"))
        yield from caught(ctx.schedule_activity(
            "recorded.work", [0, "kept"], cancellation_policy="abandon", schedule_to_close_timeout=60,
        ))
        yield from caught(ctx.local_activity("recorded.work", [0, "local"]))
        yield from caught(ctx.local_activity("recorded.fail", ["local"]))
        yield from caught(ctx.start_timer(1))
        yield from caught(child("alone"))
        yield from caught(child("refuse"))
        yield from caught(child("kept", parent_close_policy="request_cancellation", cancellation_policy="abandon"))
        yield from caught(ctx.wait_condition(lambda: bool(self.items), key="item", timeout=60))
        yield from caught(ctx.wait_condition(lambda: False, key="never", timeout=1))
        yield from caught([work("grouped"), ctx.start_timer(1), child("grouped")])
        yield from caught([broken("grouped"), work("beside it", 1)])
        for steps in (
            {"activity": work("raced"), "timer": ctx.start_timer(60)},
            {"timer": ctx.start_timer(1), "condition": ctx.wait_condition(lambda: False, key="open")},
            {"child": child("raced"), "condition": ctx.wait_condition(lambda: False, key="limited", timeout=60)},
            {"timer": ctx.start_timer(60), "condition": ctx.wait_condition(lambda: False, key="short", timeout=1)},
        ):
            won = yield ctx.select(steps)
            self.log.append([won.key, won.value])
        return self.log


WORKFLOWS = [
    Wait, Race, Scope, ScopeGoesOn, ScopeCancelsItself, AlreadyTrue, Steps, Timer, Child, Cleanup, Loser, Passed,
    ThenScope, Stream, Approval, LimitedRace,
    CancelledBefore, AfterItsCancel, HeldRace, ShieldInAScope, StepAfterAHandle, Answer, EveryStep,
]
