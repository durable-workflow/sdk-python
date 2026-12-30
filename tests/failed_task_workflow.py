"""A workflow whose task failed after two local activities, and went on once its mistake was corrected."""

from __future__ import annotations

from typing import Any

from durable_workflow import workflow


@workflow.defn(name="tests.failed-task")
class FailedTask:
    #: True while the run was recorded, until its first task had failed.
    mistake = False

    def run(self, ctx: workflow.WorkflowContext) -> Any:
        first = yield ctx.local_activity("charge", [])
        second = yield ctx.local_activity("charge", [])
        if self.mistake:
            yield ctx.schedule_activity("charge", [object()])
        return [first, second]
