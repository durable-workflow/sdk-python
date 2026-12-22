"""The workflow behind the unnoticed-stop-*.json replay fixtures (sdk-python#661)."""

from __future__ import annotations

from typing import Any

from durable_workflow import workflow
from durable_workflow.errors import WorkflowCancelled


@workflow.defn(name="tests.unnoticed-stop")
class UnnoticedStopWorkflow:
    """Its activity ends without having noticed the run's cancellation. The cleanup still runs."""

    def run(self, ctx: Any, ends: str) -> Any:
        try:
            yield ctx.schedule_activity("step", [ends], cancellation_policy="wait_cancellation_completed",
                                        retry_policy={"max_attempts": 1})
        except WorkflowCancelled:
            with ctx.cancellation_shield():
                yield ctx.schedule_activity("step", ["clean"])
                yield ctx.start_timer(1)
            return "cleaned up"
        return "not cancelled"
