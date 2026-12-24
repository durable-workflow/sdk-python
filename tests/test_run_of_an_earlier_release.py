"""A run that began before Server 3.77.1 is refused with an error that says so, and nothing else is."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import RunOfAnEarlierRelease, Worker, serializer, workflow
from durable_workflow.workflow import _began_before_3_77, replay

FIXTURES = Path(__file__).parent / "fixtures"
STARTED = {"event_type": "WorkflowStarted", "payload": {}}


@workflow.defn(name="tests.waits")
class Waits:
    def run(self, ctx: workflow.WorkflowContext) -> Any:
        yield ctx.wait_condition(lambda: False, key="go")


def row(kind: str, **payload: Any) -> dict[str, Any]:
    return {"event_type": kind, "payload": payload}


@pytest.mark.parametrize("event", [
    row("ConditionWaitOpened", sequence=1, condition_key="go", condition_wait_occurrence_id="condition:1"),
    row("SignalApplied", sequence=1, signal_name="go", value=serializer.envelope([])),
    row("UpdateAccepted", update_name="up", ordering_state="ordered"),
    row("MessageCursorAdvanced", stream_key="inbox", new_position=1),
], ids=lambda event: event["event_type"])
def test_what_an_earlier_server_recorded_is_refused(event: dict[str, Any]) -> None:
    with pytest.raises(RunOfAnEarlierRelease) as refused:
        replay(Waits, [STARTED, event], [])
    assert str(refused.value) == (
        "This run began before Durable Workflow Server 3.77.1, and this SDK can't read what it recorded then. "
        "Your workflow's code isn't the reason. Let the run end with a worker on SDK 2.64.0, "
        "or continue it as new there, and update the SDK afterwards."
    )


@pytest.mark.parametrize("events", [
    [row("ConditionWaitOpened", sequence=1, condition_key="go", condition_wait_occurrence_id=None)],
    [row("SignalApplied", sequence=1, signal_name="go", value=None)],
    [row("SignalApplied", sequence=1, signal_name="go"), row("MessageCursorAdvanced", stream_key="inbox")],
    [row("MessageCursorAdvanced", stream_key="instance:order-1")],
    [row("MessageCursorAdvanced")],
])
def test_what_3_77_1_records_is_not_refused(events: list[dict[str, Any]]) -> None:
    assert not _began_before_3_77([STARTED, *events])


def test_no_run_that_2_64_recorded_is_refused() -> None:
    runs = [json.loads(path.read_text(encoding="utf-8")) for path in (FIXTURES / "recorded_runs").glob("*.json")]
    assert len(runs) > 30
    assert not [run["workflow"] for run in runs if _began_before_3_77(run["history"])]


@pytest.mark.asyncio
async def test_the_worker_reports_the_refusal_and_does_not_fail_the_run() -> None:
    client = AsyncMock()
    client.namespace = "default"
    worker = Worker(client, task_queue="q", workflows=[Waits], activities=[])
    opened = row("ConditionWaitOpened", sequence=1, condition_key="go", condition_wait_occurrence_id="condition:1")
    commands = await worker._run_workflow_task({
        "task_id": "task-1", "workflow_task_attempt": 1, "workflow_type": "tests.waits", "run_id": "run-1",
        "workflow_id": "order-1", "history_events": [STARTED, opened], "payload_codec": serializer.AVRO_CODEC,
    })
    assert commands is None
    client.complete_workflow_task.assert_not_awaited()
    [report] = [call.kwargs for call in client.fail_workflow_task.await_args_list]
    assert report["failure_type"] == "RunOfAnEarlierRelease"
    assert "Let the run end with a worker on SDK 2.64.0" in report["message"]
    assert "failure_reason" not in report
