"""The run is cancelled while the workflow waits in a race for a condition without any time.

History holds that condition alone, and the run's cancellation is delivered there, as for the same wait without a race.
In the recorded runs, from Server 3.84.0, the request came right after the wait's end. The tests put it before.
"""

from __future__ import annotations

import json
from collections.abc import Generator
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import workflow
from durable_workflow.workflow import WorkflowContext
from durable_workflow.workflow import replay as replay_run

RUNS: dict[str, dict[str, Any]] = json.loads(
    (Path(__file__).parent / "fixtures" / "run-cancelled-in-a-decided-race.json").read_text(encoding="utf-8"),
)


@workflow.defn(name="decidedrun")
class WaitsWithoutTime:
    def run(self, ctx: WorkflowContext, how: str) -> Generator[Any, Any, None]:
        yield ctx.side_effect(lambda: 1.0)
        # The predicate stood in another file when the run was recorded.
        wait = replace(ctx.wait_condition(lambda: False, key="go", timeout=0), condition_definition_fingerprint=None)
        timer = ctx.start_timer(600)
        yield ctx.select({"wait": wait, "timer": timer} if how == "first" else {"timer": timer, "wait": wait})


@pytest.mark.parametrize("how", RUNS)
@pytest.mark.parametrize("over", [False, True], ids=["open", "over since then"])
def test_the_cancellation_goes_to_the_condition(how: str, over: bool) -> None:
    run = RUNS[how]
    *before, end, request = run["history"]
    assert (end["event_type"], request["event_type"]) == ("TimerFired", "CooperativeCancellationRequested")
    history = [*before, request, *([end] if over else [])]
    outcome = replay_run(
        WaitsWithoutTime, [{**event, "sequence": place} for place, event in enumerate(history, 1)], [how],
        workflow_id=run["workflow_id"], run_id=run["run_id"],
    )
    delivery = outcome.cancellation_delivery
    assert delivery is not None
    assert (delivery.sequence, delivery.call_kind, delivery.sequence_span) == (2, "condition", 1)
