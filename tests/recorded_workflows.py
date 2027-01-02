"""The workflows whose runs ``tests/fixtures/recorded_runs`` holds. Changing one makes its runs useless."""

from __future__ import annotations

import contextlib
import time
from typing import Any

from durable_workflow import (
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


@workflow.defn(name="recorded.limited-cleanup")
class LimitedCleanup(Recorded):
    """The cleanup around a scope has a time limit, which passes while the workflow is at the next step."""

    def __init__(self) -> None:
        super().__init__()
        self.scope: Any = None

    @workflow.update("stop")
    def stop(self) -> str:
        self.ctx.request_scope_cancellation(self.scope.scope_id, "stopped")
        return "stopping"

    def run(self, ctx: WorkflowContext, nested: bool, seconds: int):  # type: ignore[no-untyped-def]
        self.ctx = ctx

        def inner(scope: Any):  # type: ignore[no-untyped-def]
            self.scope = self.scope or scope
            yield ctx.start_timer(600)

        def outer(scope: Any):  # type: ignore[no-untyped-def]
            self.scope = self.scope or scope
            try:
                yield from ctx.cancellation_scope(inner)
            except WorkflowCancelled:
                with ctx.cancellation_shield():
                    won = yield ctx.select({
                        "work": ctx.schedule_activity("recorded.work", [0, "undone"]),
                        "limit": ctx.start_timer(seconds),
                    })
                    self.mark(ctx, won.key)
                    yield ctx.schedule_activity("recorded.work", [seconds + 1, "slow"])
                    self.mark(ctx, "cleaned up")
                raise

        try:
            yield from (ctx.cancellation_scope(outer) if nested else outer(None))
        except CancellationScopeCancelled:
            self.mark(ctx, "scope cancelled")
            if ctx.is_cancellation_requested:
                raise
        return (yield from self.finish(ctx))



@workflow.defn(name="recorded.nested")
class Nested(Recorded):
    """Scopes inside each other, 1 is the innermost. Each "stop" cancels the next ones of ``stops``, in this order."""

    def __init__(self) -> None:
        super().__init__()
        self.scopes: dict[int, str] = {}
        self.stops: list[list[int]] = []

    @workflow.update("stop")
    def stop(self) -> str:
        for number in self.stops.pop(0):
            self.ctx.request_scope_cancellation(self.scopes[number], f"stop {number}")
        return "stopping"

    def run(self, ctx: WorkflowContext, depth: int, stops: list[list[int]]):  # type: ignore[no-untyped-def]
        self.ctx, self.stops = ctx, list(stops)

        def scope(number: int):  # type: ignore[no-untyped-def]
            def body(opened: Any):  # type: ignore[no-untyped-def]
                self.scopes[number] = opened.scope_id
                if number > 1:
                    yield from scope(number - 1)
                yield ctx.start_timer(600)

            try:
                yield from ctx.cancellation_scope(body)
            except CancellationScopeCancelled:
                self.mark(ctx, f"{number} cancelled")
                if ctx.is_cancellation_requested:
                    raise

        try:
            yield from scope(depth)
        except WorkflowCancelled:
            self.mark(ctx, "run cancelled")
            with ctx.cancellation_shield():
                yield ctx.schedule_activity("recorded.work", [0, list(self.log)])
            raise
        return (yield from self.finish(ctx))



@workflow.defn(name="recorded.cleanup-inside")
class CleanupInside(Recorded):
    """A step in a cancelled scope gets the cancellation again, a new one or a lost condition. Then the scope's own
    cleanup has timers."""

    def run(self, ctx: WorkflowContext, lost: bool):  # type: ignore[no-untyped-def]
        self.ctx = ctx

        def body(scope: Any):  # type: ignore[no-untyped-def]
            first = yield ctx.select({
                "timer": ctx.start_timer(1), "condition": ctx.wait_condition(lambda: False, key="never", timeout=600),
            })
            yield scope.cancel("no longer needed")
            try:
                yield ctx.start_timer(600)
            except CancellationScopeCancelled:
                self.mark(ctx, "scope cancelled")
            try:
                yield first.handles["condition"] if lost else ctx.start_timer(600)
            except CancellationScopeCancelled:
                self.mark(ctx, "again")
            with ctx.cancellation_shield():
                yield ctx.start_timer(1)
                self.mark(ctx, "cleaned up")
                yield ctx.start_timer(1)

        yield from ctx.cancellation_scope(body)
        return (yield from self.finish(ctx))


@workflow.defn(name="recorded.winner")
class Winner(Recorded):
    """The workflow cancels its scope, and then waits for a race's member that has ended already, twice."""

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        kept: list[Any] = []

        def body(scope: Any):  # type: ignore[no-untyped-def]
            yield scope.cancel("the workflow's own")
            with ctx.cancellation_shield():
                won = yield ctx.select({
                    "work": ctx.schedule_activity("recorded.work", [0, "done"]), "limit": ctx.start_timer(60),
                })
            kept.append(won.handles["work"])
            yield kept[0]

        try:
            yield from ctx.cancellation_scope(body)
        except CancellationScopeCancelled:
            self.mark(ctx, "scope cancelled")
        try:
            self.mark(ctx, (yield kept[0]))
        except CancellationScopeCancelled:
            self.mark(ctx, "scope cancelled again")
        return (yield from self.finish(ctx))


@workflow.defn(name="recorded.awaited-later")
class AwaitedLater(Recorded):
    """A scope or the run is cancelled. Later the workflow waits for two of its steps, which have ended by then."""

    def run(self, ctx: WorkflowContext, scoped: bool):  # type: ignore[no-untyped-def]
        self.ctx = ctx
        kept: dict[str, Any] = {}

        def body(_: Any):  # type: ignore[no-untyped-def]
            for name, seconds in (("open", 8), ("ended", 2)):
                race = yield ctx.select({
                    name: ctx.schedule_activity("recorded.work", [seconds, name]), "timer": ctx.start_timer(1),
                })
                kept[name] = race.handles[name]
            yield ctx.start_timer(600)

        try:
            yield from (ctx.cancellation_scope(body) if scoped else body(None))
        except CancellationScopeCancelled:
            self.mark(ctx, "scope cancelled")
            return (yield from self.wait_again(ctx, kept))
        except WorkflowCancelled:
            self.mark(ctx, "run cancelled")
            yield from self.wait_again(ctx, kept)
            raise

    def wait_again(self, ctx: WorkflowContext, kept: dict[str, Any]):  # type: ignore[no-untyped-def]
        with ctx.cancellation_shield():
            yield ctx.start_timer(5)
            for name in ("open", "ended", "open"):
                try:
                    self.mark(ctx, [name, (yield kept[name])])
                except WorkflowCancelled as error:
                    self.mark(ctx, [name, type(error).__name__])
            return (yield from self.finish(ctx))


@workflow.defn(name="recorded.two-groups")
class TwoGroups(Recorded):
    """The first group has a policy, and is cancelled with its scope. The second one has none."""

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        def group() -> list[Any]:
            return [ctx.schedule_activity("recorded.work", [0, value]) for value in "ab"]

        def body(scope: Any):  # type: ignore[no-untyped-def]
            yield scope.cancel("the workflow's own")
            yield ctx.parallel(group(), on_failure="cancel_remaining")

        try:
            yield from ctx.cancellation_scope(body)
        except CancellationScopeCancelled:
            self.mark(ctx, "scope cancelled")
        self.mark(ctx, (yield group()))
        return (yield from self.finish(ctx))



@workflow.defn(name="recorded.left-open")
class LeftOpen(Recorded):
    """The workflow cancels a scope, leaves it, and waits elsewhere while one of its steps is still open."""

    def run(self, ctx: WorkflowContext, inside: bool = False, first: bool = False):  # type: ignore[no-untyped-def]
        def inner(scope: Any):  # type: ignore[no-untyped-def]
            yield ctx.select({
                "child": ctx.start_child_workflow("recorded.child", []), "timer": ctx.start_timer(1),
            })
            yield scope.cancel("no longer needed")

        def outer(_: Any):  # type: ignore[no-untyped-def]
            yield from ctx.cancellation_scope(inner)
            if first:
                yield ctx.side_effect(lambda: "first")
            if inside:
                yield ctx.start_timer(600)

        try:
            yield from ctx.cancellation_scope(outer)
            yield ctx.start_timer(600)
        except WorkflowCancelled:
            self.mark(ctx, "run cancelled")
            with ctx.cancellation_shield():
                yield ctx.schedule_activity("recorded.work", [0, list(self.log)])
            raise


@workflow.defn(name="recorded.overtaken")
class Overtaken(Recorded):
    """Scopes inside each other, 1 is the innermost. It is cancelled, and the workflow waits for a step in it.

    Each "stop" cancels the next ones of ``stops``, as in ``Nested``. Without one for scope 1, the workflow cancels
    that itself.
    """

    def __init__(self) -> None:
        super().__init__()
        self.scopes: dict[int, str] = {}
        self.stops: list[list[int]] = []

    @workflow.update("stop")
    def stop(self) -> str:
        for number in self.stops.pop(0):
            self.ctx.request_scope_cancellation(self.scopes[number], f"stop {number}")
        return "stopping"

    def step(self, ctx: WorkflowContext, kind: str, seconds: int) -> Any:
        if kind == "timer":
            return ctx.start_timer(seconds)
        if kind == "group":
            return [ctx.start_timer(seconds), ctx.start_timer(seconds)]
        return ctx.schedule_activity(  # No worker takes it, so the Server ends it.
            "recorded.work", [], queue="nobody", schedule_to_close_timeout=seconds,
            cancellation_policy="abandon" if kind == "abandon" else "try_cancel",
        )

    def run(  # type: ignore[no-untyped-def]
        self, ctx: WorkflowContext, kind: str, depth: int, stops: list[list[int]], shield: bool, seconds: int,
    ):
        self.ctx, self.stops = ctx, list(stops)

        def scope(number: int):  # type: ignore[no-untyped-def]
            def body(opened: Any):  # type: ignore[no-untyped-def]
                self.scopes[number] = opened.scope_id
                if number > 1:
                    yield from scope(number - 1)
                    yield ctx.start_timer(600)
                    return
                if not any(1 in numbers for numbers in stops):
                    yield opened.cancel("enough")
                yield self.step(ctx, kind, seconds)
                self.mark(ctx, "the step's own end")

            try:
                yield from ctx.cancellation_scope(body, shield_parent=shield and number == 1)
            except CancellationScopeCancelled:
                self.mark(ctx, f"{number} cancelled")
                if ctx.is_cancellation_requested and number == depth:
                    raise

        try:
            yield from scope(depth)
        except WorkflowCancelled:
            self.mark(ctx, "run cancelled")
            with ctx.cancellation_shield():
                yield ctx.schedule_activity("recorded.work", [0, list(self.log)])
            raise
        return (yield from self.finish(ctx))


@workflow.defn(name="recorded.failing-child")
class FailingChild:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.start_timer(2)
        raise ValueError("no luck")


@workflow.defn(name="recorded.failed-group")
class FailedGroup(Recorded):
    """A group loses a race, and then one of its members fails. Its scope is cancelled before that, or while the
    workflow waits for the next step."""

    def run(self, ctx: WorkflowContext, before: bool):  # type: ignore[no-untyped-def]
        self.ctx = ctx

        def body(scope: Any):  # type: ignore[no-untyped-def]
            if before:
                yield scope.cancel("no longer needed")
            with ctx.cancellation_shield() if before else contextlib.nullcontext():
                first = yield ctx.select({
                    "timer": ctx.start_timer(1),
                    "group": [ctx.start_child_workflow(f"recorded.{kind}", []) for kind in ("failing-child", "child")],
                })
                try:
                    yield first.handles["group"]
                except ChildWorkflowFailed:
                    self.mark(ctx, "group failed")
            yield ctx.start_timer(600)

        try:
            yield from ctx.cancellation_scope(body)
        except CancellationScopeCancelled:
            self.mark(ctx, "scope cancelled")
        return (yield from self.finish(ctx))


@workflow.defn(name="recorded.late-members")
class LateMembers(Recorded):
    """A cancelled scope had races with members that start only when the workflow waits for them, outside of it."""

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        kept: dict[str, Any] = {}

        def body(scope: Any):  # type: ignore[no-untyped-def]
            lost = yield ctx.select({
                "condition": ctx.wait_condition(lambda: "never" in self.items, key="lost", timeout=600),
                "timer": ctx.start_timer(1),
            })
            decided = yield ctx.select({
                "condition": ctx.wait_condition(lambda: True, key="held"), "timer": ctx.start_timer(600),
            })
            kept.update({"lost condition": lost.handles["condition"], "timer": decided.handles["timer"]})
            yield ctx.select({
                "child": ctx.start_child_workflow("recorded.child", []), "timer": ctx.start_timer(1),
            })
            yield scope.cancel("no longer needed")

        yield from ctx.cancellation_scope(body)
        yield ctx.start_timer(1)
        for name, handle in kept.items():
            try:
                yield handle
            except CancellationScopeCancelled:
                self.mark(ctx, f"{name} cancelled")
        return (yield from self.finish(ctx))


WORKFLOWS = [
    CleanupInside,
    Wait, Race, Scope, ScopeGoesOn, ScopeCancelsItself, AlreadyTrue, Steps, Timer, Child, Cleanup, Loser, Passed,
    ThenScope, Stream, Approval, LimitedRace,
    CancelledBefore, AfterItsCancel, HeldRace, StepAfterAHandle, LimitedCleanup, Nested, Winner, TwoGroups, LeftOpen,
    Overtaken, AwaitedLater,
    FailingChild, FailedGroup,
    LateMembers,
]
