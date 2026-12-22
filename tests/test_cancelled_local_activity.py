"""Cancelling a run right after an inline local activity ended (sdk-python#651).

The histories were recorded live. A local activity's outcome is recorded with
the task's completion, so it stands after the request that came in between.
"""

from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import workflow
from durable_workflow.errors import NonDeterministicReplayError
from tests.cancelled_local_activity_workflow import CancelledLocalActivityWorkflow

FIXTURES = Path(__file__).parent / "fixtures" / "replay_regressions"
DELIVERY = "CooperativeCancellationDelivered"


def recorded(case: str) -> dict[str, Any]:
    return json.loads((FIXTURES / f"cancelled-local-{case}.json").read_text())  # type: ignore[no-any-return]


def replay(value: dict[str, Any], events: list[dict[str, Any]], **options: Any) -> workflow.ReplayOutcome:
    run = value["workflow"]
    return workflow.replay(
        CancelledLocalActivityWorkflow, deepcopy(events), options.pop("input", run["input"]),
        workflow_id=run["workflow_id"], run_id=run["run_id"], payload_codec="avro", **options,
    )


def until(events: list[dict[str, Any]], event_type: str) -> list[dict[str, Any]]:
    return events[:next(index for index, event in enumerate(events) if event["event_type"] == event_type)]


def test_the_wait_after_a_finished_local_activity_takes_the_cancellation() -> None:
    value = recorded("timer")
    before = [event for event in until(value["history"], DELIVERY) if event["event_type"] != "TimerCancelled"]
    outcome = replay(value, before)
    assert outcome.cancellation_delivery is not None
    assert (outcome.cancellation_delivery.sequence, outcome.cancellation_delivery.call_kind) == (3, "timer")
    assert outcome.commands == []


def test_a_local_activity_that_ended_before_the_workflow_went_on_still_takes_it() -> None:
    # A prepared outcome is recorded at once. Without a later step, the workflow is still there.
    value = recorded("timer")
    outcome = replay(value, until(value["history"], "SideEffectRecorded"), prepare_local_activities=True)
    assert outcome.cancellation_delivery is not None
    assert (outcome.cancellation_delivery.sequence, outcome.cancellation_delivery.call_kind) == (1, "local_activity")


@pytest.mark.parametrize("case", ["timer", "activity"])
def test_a_run_that_an_earlier_release_cancelled_at_the_local_activity_cleans_up(case: str) -> None:
    value = recorded(f"misplaced-{case}")
    stuck = until(value["history"], "RepairRequested")
    outcome = replay(value, stuck)
    assert outcome.cancellation_delivery is None
    assert [type(command) for command in outcome.commands] == [workflow.ScheduleActivity]
    assert replay(value, value["history"]).commands == [
        workflow.CompleteWorkflow(result=f"cancelled at the {case}"),
    ]


def test_a_cleanup_that_took_over_the_recorded_steps_keeps_its_reading() -> None:
    value = recorded("same-steps")
    assert replay(value, value["history"]).commands == [
        workflow.CompleteWorkflow(result="cancelled at the local activity"),
    ]


def test_a_changed_workflow_still_fails_the_replay() -> None:
    value = recorded("misplaced-timer")
    with pytest.raises(NonDeterministicReplayError):
        replay(value, value["history"], input=["activity", "other steps"])
