"""A cancellation that arrives at the step after a race's handle, replayed with changed code.

An awaited handle takes no sequence, so replay goes past it to the step that was cancelled.
That must not hide a change of the workflow's code.
"""

from __future__ import annotations

from typing import Any

import pytest

from durable_workflow import CancellationScopeCancelled, WorkflowCancelled, workflow
from durable_workflow.errors import NonDeterministicReplayError
from durable_workflow.workflow import ReplayOutcome, ScheduleActivity, WorkflowContext, replay
from tests.recorded_workflows import Recorded
from tests.test_recorded_runs import recorded

#: The run read the member that had lost: both members have their results.
LATE = ["from_3_76_0/handle-then-run-cancelled", "from_3_76_0/handle-then-scope-cancelled",
        "handle-then-run-cancelled", "handle-then-run-in-a-scope-cancelled", "handle-then-scope-cancelled"]
#: It read the winner, and the timer was still open.
EARLY = ["handle-then-run-cancelled-early", "handle-then-run-in-a-scope-cancelled-early",
         "handle-then-scope-cancelled-early"]


def cold(name: str, change: str = "") -> ReplayOutcome:
    run = recorded(name)
    history = run["history"]
    # Up to the task that takes the cancellation, which is the one that stood still.
    end = next(index for index, event in enumerate(history)
               if event["event_type"] in {"CooperativeCancellationDelivered", "CancellationScopeDelivered"}) + 1

    class Changed(Recorded):
        def run(self, ctx: WorkflowContext, scoped: bool, seconds: float, shield: bool, limit: int):  # type: ignore[no-untyped-def]
            self.ctx = ctx

            def body(_: Any):  # type: ignore[no-untyped-def]
                won = yield ctx.select({
                    "timer": ctx.start_timer(limit), "work": ctx.schedule_activity("recorded.work", [seconds, "done"]),
                })
                if change != "no handle":
                    yield won.handles[change if change in won.handles else "work"]
                if change == "another step":
                    yield ctx.schedule_activity("recorded.work", [0, "new"])
                if change == "a step more":
                    yield ctx.side_effect(lambda: 1)
                if change == "a group":
                    yield [ctx.start_timer(600), ctx.start_timer(601)]
                if change == "a second handle":
                    yield won.handles["timer"]
                yield ctx.start_timer(600)

            try:
                yield from (ctx.cancellation_scope(body) if scoped else body(None))
            except (CancellationScopeCancelled, WorkflowCancelled) as error:
                with ctx.cancellation_shield():
                    yield ctx.schedule_activity("recorded.work", [0, type(error).__name__])
                raise

    workflow.defn(name=run["workflow"])(Changed)
    return replay(Changed, history[:end], run["arguments"], workflow_id=run["workflow_id"], run_id=run["run_id"])


@pytest.mark.parametrize("name", LATE + EARLY)
def test_the_run_goes_on_with_its_cleanup(name: str) -> None:
    [command] = cold(name).commands
    assert isinstance(command, ScheduleActivity)


@pytest.mark.parametrize("change", ["another step", "a step more", "a group"])
@pytest.mark.parametrize("name", LATE + EARLY)
def test_changed_code_is_still_refused(name: str, change: str) -> None:
    with pytest.raises(NonDeterministicReplayError, match="Delivered|TimerScheduled"):
        cold(name, change)


@pytest.mark.parametrize("change", ["timer", "a second handle"])
@pytest.mark.parametrize("name", EARLY)
def test_reading_a_member_that_is_still_open_is_refused(name: str, change: str) -> None:
    with pytest.raises(NonDeterministicReplayError, match="Delivered|TimerScheduled"):
        cold(name, change)


@pytest.mark.parametrize(("name", "change"), [
    *((name, "no handle") for name in LATE + EARLY),
    *((name, change) for name in LATE for change in ("timer", "a second handle")),
])
def test_a_result_that_history_has_can_be_read_or_not(name: str, change: str) -> None:
    # Reading it leaves nothing in the history, whether the run is cancelled or not.
    [command] = cold(name, change).commands
    assert isinstance(command, ScheduleActivity)
