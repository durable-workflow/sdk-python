"""The workflow behind the ended-*.json replay fixtures (sdk-python#643)."""

from __future__ import annotations

from collections.abc import Generator
from typing import Any

from durable_workflow import workflow
from durable_workflow.errors import WorkflowCancelled


@workflow.defn(name="tests.ended")
class EndedWorkflow:
    """Ends with an exception, and answers a query with what it did before."""

    def __init__(self) -> None:
        self.steps: list[str] = []

    @workflow.query("steps")
    def read_steps(self) -> list[str]:
        return self.steps

    def run(self, ctx: Any, ending: str) -> Generator[Any, Any, None]:
        self.steps.append("started")
        yield ctx.start_timer(1)
        if ending == "failed":
            raise ValueError("no stock")
        try:
            yield ctx.start_timer(3600)
        except WorkflowCancelled:
            with ctx.cancellation_shield():
                yield ctx.start_timer(1)
            self.steps.append("cleaned up")
            if ending == "cleanup-failed":
                raise ValueError("the cleanup failed") from None
            raise
