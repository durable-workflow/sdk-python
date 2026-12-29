"""Waits in a scope in one of many forms. The code around the scope cleans up without a shield (.github#904)."""

from __future__ import annotations

from collections.abc import Callable, Generator
from typing import Any

from durable_workflow import workflow
from durable_workflow.cancellation import ScopedCancellationContext
from durable_workflow.errors import WorkflowCancelled

EXIT = "cancellation_scope"
CLEANED = ["scope, run cancelled", "released", "told"]
#: For each form: the call that gets the run's cancellation, what the workflow sees, and its steps before the wait.
FORMS: dict[str, tuple[str, list[str], int]] = {
    **{form: (EXIT, CLEANED, steps) for form, steps in {
        "timer": 1, "activity": 1, "child": 1, "condition": 1, "group": 2, "race": 2, "nested": 1, "wrapped": 1,
        "side effect before the exit": 1, "a step of an ended scope": 2,
    }.items()},
    "cleanup in both scopes": (EXIT, ["inner cleaned up", "outer cleaned up", *CLEANED], 1),
    "a shield in the scope": (EXIT, ["shielded step", *CLEANED], 1),
    "a step of an ended scope inside": (EXIT, CLEANED, 2),
    "handled inside": ("activity", ["handled", "run, run cancelled", "released", "told"], 1),
    "replaced inside": ("activity", ["another error", "run, run cancelled", "released", "told"], 1),
    "a shield around the scope": ("activity", ["whole scope", "run, run cancelled", "released", "told"], 1),
    "a step from before the scope": ("selection_handle", ["run, run cancelled", "released", "told"], 2),
    "a step from before a shielded scope": ("activity", ["whole scope", "run, run cancelled", "released", "told"], 2),
    "cancelled by the workflow first": (
        "activity", ["inside", "scope, run not cancelled", "run, run cancelled", "released", "told"], 2,
    ),
}


@workflow.defn(name="tests.waits")
class Waits:
    def run(self, ctx: Any, seconds: int = 600) -> Any:
        yield ctx.start_timer(seconds)


@workflow.defn(name="tests.around-scope")
class AroundScope:
    def run(self, ctx: Any, form: str) -> Any:
        self.ctx, self.seen = ctx, list[str]()
        try:
            yield from self.body(form)
            yield self.after("next")
        except (Exception, WorkflowCancelled) as error:
            cancelled = error if isinstance(error, WorkflowCancelled) else error.__cause__
            self.tell(cancelled)
            if not ctx.is_cancellation_requested:
                # Only the scope was cancelled. The run's cancellation comes at this step.
                try:
                    yield self.after("next")
                except WorkflowCancelled as run:
                    self.tell(run)
            self.seen.append((yield self.after("released")))
            self.seen.append((yield self.after("told")))
            yield ctx.schedule_activity("report", [self.seen])
            raise

    def tell(self, error: Any) -> None:
        kind = "scope" if isinstance(error.context, ScopedCancellationContext) else "run"
        self.seen.append(f"{kind}, run {'cancelled' if self.ctx.is_cancellation_requested else 'not cancelled'}")

    def after(self, what: str) -> Any:
        return self.ctx.schedule_activity("after", [what])

    def never(self) -> Any:
        return self.ctx.schedule_activity("never", [], queue="nobody")

    def timer(self) -> Generator[Any, Any, Any]:
        yield self.ctx.start_timer(600)

    def shielded(self, what: str) -> Generator[Any, Any, None]:
        with self.ctx.cancellation_shield():
            self.seen.append((yield self.after(what)))

    def cleaning(self, body: Callable[[], Any], what: str) -> Generator[Any, Any, None]:
        try:
            yield from body()
        except WorkflowCancelled:
            yield from self.shielded(what)
            raise

    def race(self) -> Generator[Any, Any, Any]:
        return (yield self.ctx.select({"soon": self.ctx.start_timer(1), "late": self.never()}))

    def awaiting(self, handle: Any) -> Generator[Any, Any, Any]:
        return (yield handle)

    def body(self, form: str) -> Generator[Any, Any, None]:
        ctx, scope = self.ctx, self.ctx.cancellation_scope

        def handled() -> Generator[Any, Any, None]:
            try:
                yield from self.timer()
            except WorkflowCancelled:
                self.seen.append("handled")

        def wrapped() -> Generator[Any, Any, None]:
            try:
                yield from self.timer()
            except WorkflowCancelled as error:
                raise RuntimeError("the order stopped") from error

        def replaced() -> Generator[Any, Any, None]:
            try:
                yield from self.timer()
            except WorkflowCancelled:
                raise RuntimeError("the order stopped") from None

        def side_effect() -> Generator[Any, Any, None]:
            try:
                yield from self.timer()
            except WorkflowCancelled:
                yield ctx.side_effect(lambda: 1)
                raise

        def shield() -> Generator[Any, Any, None]:
            with ctx.cancellation_shield():
                yield ctx.start_timer(4)
            yield from self.shielded("shielded step")
            yield from self.timer()

        def left() -> Generator[Any, Any, None]:
            yield (yield from scope(self.race)).handles["late"]

        def cancels(opened: Any) -> Generator[Any, Any, None]:
            yield opened.cancel("enough")
            try:
                yield from self.timer()
            except WorkflowCancelled:
                # The run is cancelled meanwhile.
                with ctx.cancellation_shield():
                    yield ctx.start_timer(4)
                self.seen.append("inside")
                raise

        single: dict[str, Callable[[], Any]] = {
            "activity": self.never,
            "child": lambda: ctx.start_child_workflow("tests.waits"),
            "condition": lambda: ctx.wait_condition(lambda: False, key="never"),
            "group": lambda: [ctx.start_timer(600), ctx.start_timer(601)],
            "race": lambda: ctx.select({"late": self.never(), "later": ctx.start_timer(600)}),
        }
        bodies: dict[str, Callable[..., Any]] = {
            "timer": self.timer, "wrapped": wrapped, "side effect before the exit": side_effect,
            "a shield in the scope": shield, "handled inside": handled, "a step of an ended scope inside": left,
            "nested": lambda: scope(self.timer),
            "cleanup in both scopes": lambda: self.cleaning(
                lambda: scope(lambda: self.cleaning(self.timer, "inner cleaned up")), "outer cleaned up"),
            "cancelled by the workflow first": cancels,
        }
        if form in single:
            def waits() -> Generator[Any, Any, None]:
                yield single[form]()

            yield from scope(waits)
        elif form == "a step of an ended scope":
            yield from left()
        elif form == "a step from before the scope":
            late = (yield from self.race()).handles["late"]
            yield from scope(lambda: self.awaiting(late))
        elif form == "a step from before a shielded scope":
            child = ctx.start_child_workflow("tests.waits", [5])
            race = yield ctx.select({"soon": ctx.start_timer(1), "late": child})
            yield from scope(lambda: self.awaiting(race.handles["late"]), shield_parent=True)
            self.seen.append("whole scope")
        elif form == "replaced inside":
            try:
                yield from scope(replaced)
            except RuntimeError:
                self.seen.append("another error")
        elif form == "a shield around the scope":
            def whole() -> Generator[Any, Any, None]:
                yield ctx.start_timer(4)
                self.seen.append("whole scope")

            with ctx.cancellation_shield():
                yield from scope(whole)
        else:
            yield from scope(bodies[form])
