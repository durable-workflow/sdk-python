"""A cancellation doesn't go to a wait that the workflow has already passed.

sdk-python 2.63.1 recorded a wait on Server 3.76.0. The run was cancelled while the worker held the
task in which a signal ended the wait, so history has the wait, the request, the end of the wait and
the next step, a timer. Then this SDK continued the run on Server 3.77.0.
"""

from __future__ import annotations

import json
from collections.abc import Generator
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import CancellationScopeCancelled, WorkflowCancelled, workflow
from durable_workflow.workflow import FailWorkflow, ReplayOutcome, ScheduleActivity, WorkflowContext
from durable_workflow.workflow import replay as replay_run

RUNS: dict[str, dict[str, Any]] = json.loads(
    (Path(__file__).parent / "fixtures" / "cancelled-behind-a-passed-wait.json").read_text(encoding="utf-8"),
)


@workflow.defn(name="passed")
class Passed:
    def __init__(self) -> None:
        self.signals = 0

    @workflow.signal("go")
    def go(self) -> None:
        self.signals += 1

    def run(self, ctx: WorkflowContext, how: str) -> Generator[Any, Any, None]:
        def body(_: Any) -> Generator[Any, Any, None]:
            wait = ctx.wait_condition(lambda: self.signals > 0, key="go")
            # The predicate stood in another file when the run was recorded.
            yield replace(wait, condition_definition_fingerprint=None)
            yield ctx.start_timer(600)

        try:
            yield from (ctx.cancellation_scope(body) if how == "scope" else body(None))
        except (WorkflowCancelled, CancellationScopeCancelled):
            with ctx.cancellation_shield():
                yield ctx.schedule_activity("clean up", [])
            raise


def cold(how: str, last: str | None = None) -> ReplayOutcome:
    """The run up to and with the first event of this kind."""
    run = RUNS[how]
    kinds = [event["event_type"] for event in run["history"]]
    events = len(kinds) if last is None else kinds.index(last) + 1
    return replay_run(Passed, run["history"][:events], [how], workflow_id=run["workflow_id"], run_id=run["run_id"])


@pytest.mark.parametrize("how", RUNS)
def test_the_cancellation_goes_to_the_timer(how: str) -> None:
    kinds = [event["event_type"] for event in RUNS[how]["history"]]
    assert kinds.index("ConditionWaitOpened") < kinds.index("CooperativeCancellationRequested")
    assert kinds.index("CooperativeCancellationRequested") < kinds.index("ConditionWaitSatisfied")
    timer = RUNS[how]["history"][kinds.index("TimerScheduled")]["payload"]["sequence"]

    outcome = cold(how, "TimerScheduled")
    delivery = outcome.cancellation_scope_delivery if how == "scope" else outcome.cancellation_delivery
    assert delivery is not None
    assert (delivery.boundary if how == "scope" else delivery).sequence == timer  # type: ignore[union-attr]


@pytest.mark.parametrize("how", RUNS)
def test_the_cleanup_runs(how: str) -> None:
    delivered = "CancellationScopeDelivered" if how == "scope" else "CooperativeCancellationDelivered"
    [command] = cold(how, delivered).commands
    assert isinstance(command, ScheduleActivity)
    assert isinstance(cold(how).commands[-1], FailWorkflow)
