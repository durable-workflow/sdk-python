"""The workflow behind the cancelled-race-run.json replay fixture (sdk-python#632)."""

from __future__ import annotations

from typing import Any

from durable_workflow import workflow
from durable_workflow.errors import WorkflowCancelled


@workflow.defn(name="tests.cancelled-race")
class CancelledRaceWorkflow:
    """Races an activity with a timer, and cleans up when the run is cancelled."""

    def run(self, ctx: Any) -> Any:
        try:
            selection = yield ctx.select([ctx.schedule_activity("tests.brief", []), ctx.start_timer(3600)])
        except WorkflowCancelled:
            with ctx.cancellation_shield():
                yield ctx.start_timer(1)
            return "cleaned up"
        return f"member {selection.index} won"
