"""A scope cancelled around a group or a race, and the steps after it (sdk-python#633, #639).

The histories were recorded live, and each replays to its end. The other
cancelled-group-*.json are in the replay corpus. These four replay to the end on
2.56.3 too: its faults show at the task that takes the next step.
"""

from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import workflow
from durable_workflow._cancellation_scope import CAPABILITY_V1_WAITS
from tests.cancelled_group_workflow import CancelledGroupWorkflow

FIXTURES = Path(__file__).parent / "fixtures"
CORPUS = ("open", "finishing", "won-late", "next-race", "next-group")
AT_THE_NEXT_STEP = ("won", "failed")
AFTER_AN_UPDATE = ("update", "patched")


def recorded(shape: str) -> dict[str, Any]:
    folder = "replay_regressions" if shape in CORPUS else "cancelled_groups"
    return json.loads((FIXTURES / folder / f"cancelled-group-{shape}.json").read_text())  # type: ignore[no-any-return]


def replay(value: dict[str, Any], events: list[dict[str, Any]]) -> workflow.ReplayOutcome:
    run = value["workflow"]
    return workflow.replay(
        CancelledGroupWorkflow, deepcopy(events), run["input"], workflow_id=run["workflow_id"],
        run_id=run["run_id"], payload_codec="avro", allow_cancellation_scope_authoring=True,
        allow_cancellation_scope_delivery=True, cancellation_scope_capability=CAPABILITY_V1_WAITS,
        record_parallel_failure_order=True,
    )


@pytest.mark.parametrize("shape", (*CORPUS, *AT_THE_NEXT_STEP))
def test_the_step_the_workflow_waits_for_takes_the_cancellation(shape: str) -> None:
    value = recorded(shape)
    history = value["history"]
    prepared = next(index for index, event in enumerate(history)
                    if event["event_type"] == "CancellationScopeDeliveryPrepared")
    outcome = replay(value, history[:prepared])
    expected = history[prepared]["payload"]
    assert outcome.commands == []
    assert outcome.cancellation_scope_delivery is not None
    boundary = outcome.cancellation_scope_delivery.boundary
    assert (boundary.sequence, boundary.sequence_span, boundary.call_kind) == (
        expected["sequence"], expected["sequence_span"], expected["call_kind"],
    )


@pytest.mark.parametrize("shape", AT_THE_NEXT_STEP + AFTER_AN_UPDATE)
def test_the_whole_history_replays(shape: str) -> None:
    value = recorded(shape)
    outcome = replay(value, value["history"])
    assert outcome.commands == [workflow.CompleteWorkflow(result=value["expected"]["command_sequence"][0]["result"])]


@pytest.mark.parametrize("shape", AFTER_AN_UPDATE)
def test_a_version_marker_leaves_the_sequence_of_an_updates_request(shape: str) -> None:
    value = recorded(shape)
    history = value["history"]
    marker = next(index for index, event in enumerate(history) if event["event_type"] == "VersionMarkerRecorded")
    group = next(event["payload"] for event in history[marker:] if event["event_type"] == "ActivityScheduled")
    outcome = replay(value, history[:marker])
    [first] = [
        command for command in workflow.commands_to_server_commands(outcome.commands, "queue")
        if command["type"] == "schedule_activity"
    ]
    # The Server refuses the task when the group names another sequence.
    assert first["parallel_group_path"][0]["parallel_group_base_sequence"] == group["sequence"]
