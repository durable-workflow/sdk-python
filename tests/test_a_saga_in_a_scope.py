"""A saga in a cancelled scope undoes its steps (sdk-python#758)."""

from __future__ import annotations

import json
from collections.abc import Generator
from pathlib import Path
from typing import Any

from durable_workflow import workflow
from durable_workflow.workflow import RecordLocalActivity, ScheduleActivity
from tests.saga_workflows import SagaInAScope

FIXTURES = Path(__file__).parent / "fixtures" / "replay_regressions"
EARLIER = "a-saga-in-a-cancelled-scope-2-64-3-83"


def commands(name: str, after: str, count: int = 1, cls: type = SagaInAScope) -> list[Any]:
    """What a worker does with the run, cut after the event ``after`` was recorded ``count`` times."""
    value = json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))
    run, history = value["workflow"], value["history"]
    cut = [index for index, event in enumerate(history) if event["event_type"] == after][count - 1]
    return workflow.replay(
        cls, history[:cut + 1], run["input"], workflow_id=run["workflow_id"], run_id=run["run_id"],
        payload_codec="avro",
    ).commands


def booked(found: list[Any]) -> list[Any]:
    assert all(isinstance(command, ScheduleActivity) for command in found)
    return [command.arguments for command in found]


def test_a_saga_undoes_its_steps_in_reverse_order() -> None:
    name = "a-saga-in-a-cancelled-scope-3-83"
    assert booked(commands(name, "CancellationScopeDelivered")) == [["undo car"]]
    assert booked(commands(name, "ActivityCompleted", 3)) == [["undo room"]]
    assert booked(commands(name, "ActivityCompleted", 4)) == [["report"]]


def test_a_run_of_2_64_that_still_waits_in_the_saga_undoes_its_steps() -> None:
    assert booked(commands(EARLIER, "CancellationScopeDelivered")) == [["undo car"]]


def test_a_run_of_2_64_that_went_past_the_saga_goes_on_as_it_was_recorded() -> None:
    assert commands(EARLIER, "ActivityScheduled", 3) == []
    assert [type(command).__name__ for command in commands(EARLIER, "ActivityCompleted", 3)] == ["StartTimer"]


def test_a_local_activity_in_the_cleanup_runs_too_if_an_update_cancelled_the_scope() -> None:
    class LocalCleanup(SagaInAScope):
        def run(self, ctx: workflow.WorkflowContext, where: str) -> Generator[Any, Any, Any]:
            def body(scope: Any) -> Generator[Any, Any, Any]:
                self.ctx, self.scope_id = ctx, scope.scope_id
                yield ctx.schedule_activity("tests.replay.book", ["room"])
                yield ctx.schedule_activity("tests.replay.book", ["car"])
                try:
                    yield ctx.start_timer(600)
                finally:
                    with ctx.cancellation_shield():
                        yield ctx.local_activity("undo", [])

            yield from ctx.cancellation_scope(body)

    found = commands(EARLIER, "CancellationScopeDelivered", cls=LocalCleanup)
    assert [type(command) for command in found] == [RecordLocalActivity]
