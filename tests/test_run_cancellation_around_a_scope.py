"""The run is cancelled in a scope, and the code around the scope cleans up without a shield (.github#904).

The histories were recorded by tests/integration/test_run_cancellation_around_a_scope.py.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from durable_workflow.errors import NonDeterministicReplayError
from durable_workflow.workflow import FailWorkflow, ReplayOutcome, ScheduleActivity, replay
from tests.around_scope_workflow import EXIT, FORMS, AroundScope

FOLDER = Path(__file__).parent / "fixtures" / "around_scope"
AT_THE_EXIT = [form for form, (call, _, _) in FORMS.items() if call == EXIT]


def recorded(form: str) -> tuple[list[dict[str, Any]], int]:
    """The history, and where the run's cancellation is delivered."""
    history = json.loads((FOLDER / f"{form.replace(' ', '-')}.json").read_text(encoding="utf-8"))
    return history, [event["type"] for event in history].index("CooperativeCancellationDelivered")


def cold(form: str, history: list[dict[str, Any]]) -> ReplayOutcome:
    started = history[1]["payload"]
    return replay(AroundScope, history, [form], workflow_id=started["workflow_instance_id"],
                  run_id=started["workflow_run_id"], payload_codec="avro")


@pytest.mark.parametrize("form", FORMS)
def test_the_worker_asks_for_the_delivery_where_it_was_recorded(form: str) -> None:
    history, at = recorded(form)
    asked, delivered = cold(form, history[:at]).cancellation_delivery, history[at]["payload"]
    assert asked is not None
    assert (asked.request_id, asked.sequence, asked.call_kind) == (
        delivered["workflow_command_id"], delivered["sequence"], FORMS[form][0])


@pytest.mark.parametrize("form", FORMS)
def test_the_run_replays_to_its_end(form: str) -> None:
    [end] = cold(form, recorded(form)[0]).commands
    assert isinstance(end, FailWorkflow)
    # Another error is no clean end, nor is that of a scope which the workflow cancelled itself.
    assert end.interruption == (None if form in ("wrapped", "cancelled by the workflow first") else "cancellation")


@pytest.mark.parametrize("form", AT_THE_EXIT)
def test_the_first_step_after_the_scope_is_a_step_of_the_cleanup(form: str) -> None:
    history, at = recorded(form)
    [step] = cold(form, history[:at + 1]).commands
    assert isinstance(step, ScheduleActivity) and step.arguments == ["released"]


@pytest.mark.parametrize("form", AT_THE_EXIT)
def test_a_history_without_the_delivery_or_with_another_one_is_refused(form: str) -> None:
    history, at = recorded(form)
    with pytest.raises(NonDeterministicReplayError):
        cold(form, history[:at] + history[at + 1:])
    history[at]["payload"]["call_kind"] = "activity"
    with pytest.raises(NonDeterministicReplayError):
        cold(form, history)


def test_a_shielded_scope_holds_the_cancellation_back_at_a_step_from_before() -> None:
    history, at = recorded("a step from before a shielded scope")
    ended = [event["type"] for event in history].index("ChildRunCompleted")
    assert [event["type"] for event in history[:ended]].count("CooperativeCancellationRequested") == 1 and ended < at
    outcome = cold("a step from before a shielded scope", history[:ended])
    assert outcome.cancellation_delivery is None and outcome.commands == []


def test_a_delivery_at_an_exit_is_refused_where_the_error_was_handled_inside() -> None:
    history, at = recorded("handled inside")
    history[at]["payload"]["call_kind"] = EXIT
    with pytest.raises(NonDeterministicReplayError):
        cold("handled inside", history)
