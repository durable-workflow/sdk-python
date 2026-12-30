"""An outer scope that is cancelled after the scope inside it was cancelled (sdk-python#733)."""

from __future__ import annotations

from collections.abc import Callable, Generator
from typing import Any

from durable_workflow import CancellationScopeCancelled, WorkflowCancelled, workflow


@workflow.defn(name="tests.replay.outer-scope-after-inner")
class OuterScopeAfterInner:
    """Returns which step got which scope's cancellation.

    ``when`` is when the outer scope is cancelled, by the update ``stop`` or with the run:

    - ``after``: the inner scope is left, and the outer one waits for ``wait``
    - ``cleanup``: the inner scope's cleanup waits for ``wait``
    - ``together``: one update cancels both, before the workflow has seen either
    - ``self``: the workflow cancels the outer scope after it left the inner one
    """

    def run(self, ctx: workflow.WorkflowContext, when: str, wait: str = "timer") -> Any:
        self.ctx, self.scopes, self.names = ctx, [], {}  # type: ignore[var-annotated]
        self.together = when == "together"
        seen: list[str] = []

        def attempt(name: str, make: Callable[[], Any]) -> Generator[Any, Any, WorkflowCancelled | None]:
            try:
                yield make()
            except WorkflowCancelled as error:
                scope = error.scope_id if isinstance(error, CancellationScopeCancelled) else None
                seen.append(f"{name}: {self.names[scope] if scope else 'run'}")
                return error
            seen.append(f"{name}: ok")
            return None

        def activity(name: str) -> Any:
            return attempt(name, lambda: ctx.schedule_activity("step", [name]))

        def waiting() -> Any:
            return attempt("wait", lambda: ctx.start_timer(4)) if wait == "timer" else activity("wait")

        def inner(scope: workflow.CancellationScope) -> Any:
            self.names[scope.scope_id] = "inner"
            self.scopes.insert(0, scope.scope_id)
            if not self.together:
                yield scope.cancel("inner")
            error = yield from attempt("inner", lambda: ctx.start_timer(600))
            with ctx.cancellation_shield():
                if when == "cleanup":
                    yield from waiting()
                yield from attempt("cleanup timer", lambda: ctx.start_timer(1))
                if when in ("cleanup", "together"):
                    yield from activity("cleanup activity")
            raise error or AssertionError("the inner scope wasn't cancelled")

        def outer(scope: workflow.CancellationScope) -> Any:
            self.names[scope.scope_id] = "outer"
            self.scopes.append(scope.scope_id)
            try:
                yield from ctx.cancellation_scope(inner)
            except CancellationScopeCancelled as error:
                seen.append(f"left inner: {self.names[error.scope_id]}")
            if when == "self":
                yield scope.cancel("outer")
            error = yield from (waiting() if when == "after" else activity("outer"))
            with ctx.cancellation_shield():
                yield from activity("outer cleanup")
            if error:
                raise error

        cancelled = None
        try:
            yield from ctx.cancellation_scope(outer)
        except CancellationScopeCancelled as error:
            seen.append(f"left outer: {self.names[error.scope_id]}")
            cancelled = error if ctx.is_cancellation_requested else None
        yield from activity("after")
        if cancelled:
            yield ctx.schedule_activity("report", [seen])
            raise cancelled
        return seen

    @workflow.update("stop")
    def stop(self) -> str:
        for scope in self.scopes if self.together else self.scopes[-1:]:
            self.ctx.request_scope_cancellation(scope, "stop")
        return "stopping"
