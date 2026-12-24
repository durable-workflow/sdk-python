"""A cancellation goes to the step where the workflow waits, also behind a race that was decided at once.

A race whose condition is already true records that condition alone, and no other member starts. The
runs are from Server 3.77.0. In "request-first", the run was cancelled while the worker still held the
task with the race. The rest of a name is what follows a wait for a signal: races, a side effect and
always a timer, at which the cancellation arrives.
"""

from __future__ import annotations

import json
from collections.abc import Generator
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import CancellationScopeCancelled, WorkflowCancelled, workflow
from durable_workflow.workflow import FailWorkflow, ReplayOutcome, ScheduleActivity, WaitCondition, WorkflowContext
from durable_workflow.workflow import replay as replay_run

RUNS: dict[str, dict[str, Any]] = json.loads(
    (Path(__file__).parent / "fixtures" / "cancelled-behind-a-decided-race.json").read_text(encoding="utf-8"),
)


def elsewhere(wait: WaitCondition) -> WaitCondition:
    """The predicate stood in another file when the run was recorded."""
    return replace(wait, condition_definition_fingerprint=None)


@workflow.defn(name="passed")
class Racing:
    def __init__(self) -> None:
        self.signals = 0

    @workflow.signal("go")
    def go(self) -> None:
        self.signals += 1

    def run(self, ctx: WorkflowContext, how: str) -> Generator[Any, Any, None]:
        def body(_: Any) -> Generator[Any, Any, None]:
            yield elsewhere(ctx.wait_condition(lambda: self.signals > 0, key="go"))
            for _ in range(how.count("race")):
                race = yield ctx.select({
                    "c": elsewhere(ctx.wait_condition(lambda: True, key="held")), "t": ctx.start_timer(900),
                })
                assert race.key == "c"
            if "side" in how:
                yield ctx.side_effect(lambda: 1)
            yield ctx.start_timer(600)

        try:
            yield from (ctx.cancellation_scope(body) if "scope" in how else body(None))
        except (WorkflowCancelled, CancellationScopeCancelled):
            with ctx.cancellation_shield():
                yield ctx.schedule_activity("clean up", [])
            raise


def cold(name: str, last: str | None = None) -> ReplayOutcome:
    """The run up to and with the last event of this kind."""
    run = RUNS[name]
    kinds = [event["event_type"] for event in run["history"]]
    events = len(kinds) if last is None else len(kinds) - kinds[::-1].index(last)
    return replay_run(
        Racing, run["history"][:events], [run["how"]], workflow_id=run["workflow_id"], run_id=run["run_id"],
    )


@pytest.mark.parametrize("name", RUNS)
def test_the_cancellation_goes_to_the_timer(name: str) -> None:
    kinds = [event["event_type"] for event in RUNS[name]["history"]]
    timer = RUNS[name]["history"][kinds.index("TimerScheduled")]["payload"]["sequence"]
    assert (kinds.index("CooperativeCancellationRequested") < kinds.index("TimerScheduled")) == (
        name.startswith("request-first")
    )
    if name.startswith("request-first"):
        requested = "TimerScheduled"
    else:
        requested = "CancellationScopeRequested" if "scope" in name else "CooperativeCancellationRequested"
    outcome = cold(name, requested)
    if "scope" in name:
        assert outcome.cancellation_scope_delivery is not None
        assert outcome.cancellation_scope_delivery.boundary.sequence == timer
    else:
        assert outcome.cancellation_delivery is not None
        assert outcome.cancellation_delivery.sequence == timer


@pytest.mark.parametrize("name", RUNS)
def test_the_cleanup_runs(name: str) -> None:
    delivered = "CancellationScopeDelivered" if "scope" in name else "CooperativeCancellationDelivered"
    [command] = cold(name, delivered).commands
    assert isinstance(command, ScheduleActivity)
    assert isinstance(cold(name).commands[-1], FailWorkflow)
