"""Cancelling a run or a scope around condition waits (sdk-python#626, #627, #629).

The histories were recorded live. Each is replayed the way a worker does, up to
the task that has to deliver the cancellation and then to the end.
"""

from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import workflow
from durable_workflow._cancellation_scope import CAPABILITY_V1_WAITS
from tests.cancelled_wait_workflow import CancelledWaitWorkflow

FIXTURES = Path(__file__).parent / "fixtures"
DELIVERY = ("CancellationScopeDeliveryPrepared", "CooperativeCancellationDelivered")
CASES = ("timer-run", "timer-scope", "wait-run", "wait-scope", "after-scope", "woken-scope", "signalled-scope")


def recorded(case: str) -> dict[str, Any]:
    # Offline replay can't tell that the first two came from a Server with scoped
    # waits (sdk-python#628), and the last one replayed before the fix as well.
    # So they aren't in the replay corpus.
    folder = "cancelled_waits" if case in {"timer-scope", "after-scope", "earlier-run"} else "replay_regressions"
    return json.loads((FIXTURES / folder / f"cancelled-wait-{case}.json").read_text())  # type: ignore[no-any-return]


def replay(value: dict[str, Any], events: list[dict[str, Any]]) -> workflow.ReplayOutcome:
    run = value["workflow"]
    return workflow.replay(
        CancelledWaitWorkflow, deepcopy(events), run["input"], workflow_id=run["workflow_id"],
        run_id=run["run_id"], payload_codec="avro", allow_cancellation_scope_authoring=True,
        allow_cancellation_scope_delivery=True, cancellation_scope_capability=CAPABILITY_V1_WAITS,
        allow_ordered_condition_inputs=True, author_ordered_condition_inputs=True, pending_condition_input=(None,),
    )


@pytest.mark.parametrize("case", CASES)
def test_the_open_step_takes_the_cancellation(case: str) -> None:
    value = recorded(case)
    history = value["history"]
    delivered = next(index for index, event in enumerate(history) if event["event_type"] in DELIVERY)
    # The Server closes the open step in the same transaction as the delivery.
    before = [event for event in history[:delivered] if not (
        event["event_type"] in {"TimerCancelled", "ConditionWaitCancelled"}
        and event["payload"]["sequence"] == history[delivered]["payload"]["sequence"]
    )]
    outcome = replay(value, before)
    scoped = outcome.cancellation_scope_delivery
    delivery = scoped.boundary if scoped is not None else outcome.cancellation_delivery
    assert delivery is not None
    expected = history[delivered]["payload"]
    assert (delivery.sequence, delivery.call_kind) == (expected["sequence"], expected["call_kind"])
    assert outcome.commands == []


@pytest.mark.parametrize("case", (*CASES, "earlier-run"))
def test_the_open_step_raises_the_delivered_cancellation(case: str) -> None:
    value = recorded(case)
    outcome = replay(value, value["history"])
    assert outcome.commands == [workflow.CompleteWorkflow(result=value["expected"]["command_sequence"][0]["result"])]


def test_a_woken_wait_takes_the_cancellation_at_its_latest_opening() -> None:
    history = recorded("woken-scope")["history"]
    opened = [event["payload"]["sequence"] for event in history if event["event_type"] == "ConditionWaitOpened"]
    delivered = [event["payload"]["sequence"] for event in history if event["event_type"] == DELIVERY[0]]
    assert len(opened) == 3
    assert delivered == opened[-1:]


def test_a_run_that_an_earlier_release_cancelled_at_the_held_wait_keeps_its_cleanup() -> None:
    value = recorded("earlier-run")
    history = value["history"]
    started = next(index for index, event in enumerate(history)
                   if event["event_type"] == "TimerScheduled" and event["payload"].get("delay_seconds") == 2)
    # The cleanup timer is still open: nothing new runs, and nothing is contradicted.
    assert replay(value, history[:started + 1]).commands == []
    # Without a recorded cleanup, the run takes the corrected path.
    delivered = next(index for index, event in enumerate(history) if event["event_type"] in DELIVERY)
    [cleanup] = replay(value, history[:delivered + 1]).commands
    assert isinstance(cleanup, workflow.StartTimer)
    assert cleanup.delay_seconds == 3


def test_a_signal_wakes_a_scoped_wait_after_an_already_true_one() -> None:
    """The second wait was refused as if the Server had no scoped waits (sdk-python#629)."""
    value = recorded("signalled-scope")
    history = value["history"]
    woken = next(index for index, event in enumerate(history) if event["event_type"] == "ConditionWaitSatisfied")
    [command] = replay(value, history[:woken]).commands
    assert isinstance(command, workflow.WaitCondition)
    assert command.condition_key == "next"
