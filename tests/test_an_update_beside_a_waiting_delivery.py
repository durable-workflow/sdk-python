"""An update that cancels a scope stays open while another scope's delivery waits (server#2337)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from durable_workflow import workflow
from durable_workflow.workflow import CompleteUpdate, RequestScopeCancellation
from tests.own_scope_workflow import CancelsItsScope

RECORDED = json.loads((
    Path(__file__).parent / "fixtures/replay_regressions/update-beside-a-waiting-delivery.json"
).read_text(encoding="utf-8"))


def answers(upto: int) -> list[Any]:
    """How a worker answers updates if history has these events of the recorded run."""
    run = RECORDED["workflow"]
    events = [{**event, "event_type": event["type"]} for event in RECORDED["history"][:upto]]
    return workflow.replay(
        CancelsItsScope, events, run["input"], run_id=run["run_id"], workflow_id=run["workflow_id"],
        payload_codec="avro",
    ).update_answers


def after(kind: str, times: int) -> int:
    return [place for place, event in enumerate(RECORDED["history"]) if event["type"] == kind][times - 1] + 1


def test_only_the_other_update_is_answered_before_the_delivery() -> None:
    [answer] = answers(after("UpdateApplied", 3))
    assert isinstance(answer, CompleteUpdate) and answer.result == 1


def test_the_update_is_answered_after_the_delivery() -> None:
    request, answer = answers(after("CancellationScopeDelivered", 1))
    assert isinstance(request, RequestScopeCancellation) and isinstance(answer, CompleteUpdate)
    assert request.update_id == answer.update_id and answer.result == "asked"
