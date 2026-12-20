"""The workflow the Native history budget checks and fixtures use (sdk-python#599).

It reads the budget each second and continues as new when native Server
recommends it; the successor returns every reading, its own included.
"""

from __future__ import annotations

from typing import Any

from durable_workflow import workflow
from durable_workflow.workflow import WorkflowContext


@workflow.defn(name="tests.native-history-budget")
class NativeHistoryBudgetLoop:
    """The loop the Native history budget fixtures were recorded with (sdk-python#599)."""

    def run(self, ctx: WorkflowContext, carried: list[dict[str, Any]] | None = None):  # type: ignore[no-untyped-def]
        readings = list(carried or [])
        while True:
            budget = yield ctx.history_budget()
            readings.append({
                "event_count": budget.event_count, "pressure": budget.pressure,
                "recommended": budget.continue_as_new_recommended, "dimensions": list(budget.pressure_dimensions),
            })
            if carried:
                return readings
            if budget.continue_as_new_recommended:
                return ctx.continue_as_new(readings)
            yield ctx.start_timer(1)
