"""A query on a run whose workflow ended with an exception (sdk-python#643).

The cancelled run's history was recorded live. The failed run has no steps.
"""

from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import workflow
from durable_workflow.errors import QueryFailed, WorkflowCancelled

HISTORY = Path(__file__).parent / "fixtures" / "replay_regressions" / "cancelled-wait-timer-run.json"


@workflow.defn(name="tests.cancelled-wait")
class Order:
    def __init__(self) -> None:
        self.steps: list[str] = []

    @workflow.query("steps")
    def read_steps(self) -> list[str]:
        return self.steps

    def run(self, ctx: Any, shape: str, scoped: bool) -> Any:
        self.steps.append("started")
        if shape == "fail":
            raise ValueError("no stock")
        yield ctx.wait_condition(lambda: True, key="held")
        if shape == "too early":
            raise ValueError("a mistake before the cancellation")
        try:
            yield ctx.start_timer(3600)
        except WorkflowCancelled:
            self.steps.append("cleaned up")
            if shape == "cleanup error":
                raise ValueError("the cleanup failed") from None
            raise


def ask(events: list[dict[str, Any]], shape: str) -> Any:
    run = json.loads(HISTORY.read_text())["workflow"]
    return workflow.query_state(
        Order, deepcopy(events), [shape, False], "steps", workflow_id=run["workflow_id"], run_id=run["run_id"],
        payload_codec="avro",
    )


def cancelled() -> list[dict[str, Any]]:
    return json.loads(HISTORY.read_text())["history"]  # type: ignore[no-any-return]


def failed(message: str) -> list[dict[str, Any]]:
    started = [event for event in cancelled() if event["event_type"] in {"StartAccepted", "WorkflowStarted"}]
    end = {"event_type": "WorkflowFailed", "sequence": 3, "payload": {"message": message}}
    return [*started, {**cancelled()[-1], **end}]


@pytest.mark.parametrize("shape", ["timer", "cleanup error"])
def test_a_cancelled_run_answers_with_its_last_state(shape: str) -> None:
    assert ask(cancelled(), shape) == ["started", "cleaned up"]


def test_a_failed_run_answers_with_its_last_state() -> None:
    assert ask(failed("no stock"), "fail") == ["started"]


@pytest.mark.parametrize(("events", "shape"), [
    (cancelled(), "too early"), (failed("another error"), "fail"), (failed("no stock")[:-1], "fail"),
], ids=["before-the-cancellation", "another-failure", "still-open"])
def test_a_failure_that_history_does_not_record_is_refused(events: list[dict[str, Any]], shape: str) -> None:
    with pytest.raises(QueryFailed, match="workflow replay failed before query"):
        ask(events, shape)
