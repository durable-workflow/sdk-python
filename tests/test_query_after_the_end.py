"""A query on a run whose workflow ended with an exception (sdk-python#643).

The histories were recorded live. The replay corpus checks the answers. These
tests check that a failure which history doesn't record is still refused.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import workflow
from durable_workflow.errors import QueryFailed
from tests.ended_workflow import EndedWorkflow

FIXTURES = Path(__file__).parent / "fixtures" / "replay_regressions"


def ask(history: str, ending: str, *, last: int | None = None, message: str | None = None) -> Any:
    value = json.loads((FIXTURES / f"ended-{history}.json").read_text())
    events = value["history"][:last]
    if message is not None:
        events[-1]["payload"]["message"] = message
    return workflow.query_state(
        EndedWorkflow, events, [ending], "steps", workflow_id=value["workflow"]["workflow_id"],
        run_id=value["workflow"]["run_id"], payload_codec="avro",
    )


@pytest.mark.parametrize(("history", "ending", "answer"), [
    ("failed", "failed", ["started"]),
    ("cancelled", "cancelled", ["started", "cleaned up"]),
])
def test_a_run_whose_last_task_still_runs_answers(history: str, ending: str, answer: list[str]) -> None:
    """The workflow has ended, and history doesn't say so yet (sdk-python#688)."""
    assert ask(history, ending, last=-1) == answer


def test_a_failure_before_the_last_recorded_step_is_refused() -> None:
    """Changed code that raises where the open run went on."""
    with pytest.raises(QueryFailed, match="workflow replay failed before query: no stock"):
        ask("cancelled", "failed", last=-1)


def test_another_failure_than_the_recorded_one_is_refused() -> None:
    with pytest.raises(QueryFailed, match="workflow replay failed before query: no stock"):
        ask("failed", "failed", message="another error")


def test_a_failure_before_the_cancellation_is_refused() -> None:
    with pytest.raises(QueryFailed, match="workflow replay failed before query: no stock"):
        ask("cancelled", "failed")
