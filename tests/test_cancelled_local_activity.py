"""Cancelling a run right after an inline local activity ended (sdk-python#651).

The histories were recorded live. A local activity's outcome is recorded with
the task's completion, so it stands after the request that came in between.
"""

from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any

from durable_workflow import workflow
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


def test_a_local_activity_has_passed_even_if_the_workflow_has_done_nothing_since() -> None:
    # A prepared outcome is recorded at once.
    value = recorded("timer")
    outcome = replay(value, until(value["history"], "SideEffectRecorded"), prepare_local_activities=True)
    assert outcome.cancellation_delivery is not None
    assert (outcome.cancellation_delivery.sequence, outcome.cancellation_delivery.call_kind) == (3, "timer")
    assert [type(command).__name__ for command in outcome.commands] == ["RecordSideEffect"]


