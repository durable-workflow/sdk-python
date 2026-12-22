"""The workflow behind the cancelled-local-*.json replay fixtures (sdk-python#651)."""

from __future__ import annotations

from typing import Any

from durable_workflow import workflow
from durable_workflow.errors import WorkflowCancelled


def prepare() -> None:
    """The recording run requests the cancellation while this runs."""


@workflow.defn(name="tests.cancelled-local-activity")
class CancelledLocalActivityWorkflow:
    """Runs a local activity, waits until the run is cancelled, and cleans up."""

    def run(self, ctx: Any, wait: str, cleanup: str) -> Any:
        waited = "local activity"
        try:
            yield ctx.local_activity("step", ["first"])
            waited = "side effect"
            yield ctx.side_effect(prepare)
            waited = wait
            if wait == "timer":
                yield ctx.start_timer(3600)
            else:
                yield ctx.schedule_activity("step", [wait])
        except WorkflowCancelled:
            with ctx.cancellation_shield():
                if cleanup == "same steps":
                    yield ctx.side_effect(prepare)
                    yield ctx.schedule_activity("step", [wait])
                else:
                    yield ctx.schedule_activity("step", ["clean"])
                    yield ctx.start_timer(1)
            return f"cancelled at the {waited}"
        return "not cancelled"
