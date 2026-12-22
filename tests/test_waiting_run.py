"""A client says why a run waits when no worker can take its next task (.github#921)."""

import asyncio
import logging
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import Client, _waiting
from durable_workflow._waiting import WaitingRun, describe_missing_worker, result_poll_delays
from durable_workflow.client import WorkflowExecution, WorkflowHandle

RUN = {"workflow_type": "greter", "task_queue": "hello", "wait_kind": "workflow-task",
       "wait_reason": "Workflow task ready"}
ACTIVITY_RUN = {**RUN, "wait_kind": "activity", "wait_reason": "Waiting for activity gret"}


def queue(kind: str, wanted: str, reason: str = "unsupported_type", **poller: Any) -> dict[str, Any]:
    return {
        "name": "hello",
        "stats": {"type_coverage": {"by_type": [
            {"task_queue": "hello", "task_kind": kind, "type": wanted, "ready_count": 1, "reason": reason},
        ]}},
        "pollers": [{"status": "active", "supported_workflow_types": [], "supported_activity_types": [], **poller}],
    }


@pytest.mark.parametrize(("run", "description", "text"), [
    (RUN, queue("workflow", "greter", supported_workflow_types=["greeter"]),
     'no worker on the task queue "hello" runs the workflow type "greter" yet; its workers run "greeter"'),
    (ACTIVITY_RUN, queue("activity", "gret", supported_activity_types=["wave", "greet"]),
     'no worker on the task queue "hello" runs the activity type "gret" yet; its workers run "greet", "wave"'),
    (ACTIVITY_RUN, queue("activity", "gret"),
     'no worker on the task queue "hello" runs the activity type "gret" yet; its workers run no activities'),
    (RUN, queue("workflow", "greter", "no_active_pollers"), 'no worker polls the task queue "hello" yet'),
    (RUN, queue("workflow", "greter", supported_workflow_types=[f"w{n}" for n in range(12)]),
     'no worker on the task queue "hello" runs the workflow type "greter" yet; its workers run '
     '"w0", "w1", "w10", "w11", "w2", "w3", "w4", "w5", "w6", "w7" and 2 more'),
    # Another run's task says nothing about this one.
    (RUN, queue("workflow", "other"), None),
    (RUN, queue("activity", "greter"), None),
    (ACTIVITY_RUN, queue("workflow", "greter"), None),
])
def test_the_texts_that_all_sdks_share(run: dict[str, Any], description: dict[str, Any], text: str | None) -> None:
    assert describe_missing_worker(run, description) == text


def waiting_client(*answers: Any) -> tuple[Client, WorkflowHandle]:
    client = Client("https://unused.example")
    client._describe_workflow_execution = AsyncMock(return_value=WorkflowExecution(
        workflow_id="order", run_id="run", workflow_type="greter", status="pending",
    ))
    client._request = AsyncMock(side_effect=answers)
    return client, WorkflowHandle(client, workflow_id="order", run_id="run", workflow_type="greter")


async def test_the_timeout_error_says_that_no_worker_runs_the_type(caplog: pytest.LogCaptureFixture) -> None:
    client, handle = waiting_client(RUN, queue("workflow", "greter", supported_workflow_types=["greeter"]))
    with pytest.raises(TimeoutError, match=r'\(status=pending\): no worker on the task queue "hello" runs'):
        await client.get_result(handle, timeout=0.3)
    assert [call.args[1] for call in client._request.await_args_list] == [
        "/workflows/order/runs/run", "/task-queues/hello",
    ]
    assert not caplog.records
    await client.aclose()


async def test_a_refused_question_leaves_the_wait_alone(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO)
    client, handle = waiting_client(RUN, RuntimeError("refused"))
    with pytest.raises(TimeoutError, match=r"\(status=pending\)$"):
        await client.get_result(handle, timeout=0.3)
    assert not caplog.records
    await client.aclose()


async def test_the_client_warns_twice_and_stops_when_a_worker_came(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(_waiting, "WARN_AFTER_SECONDS", (0.02, 0.06))
    missing = queue("workflow", "greter", "no_active_pollers")
    covered = {**missing, "stats": {"type_coverage": {"by_type": []}}}
    client, _ = waiting_client(RUN, missing, RUN, missing, RUN, covered)
    waiting = WaitingRun(client, "order", 0.2)
    while (delay := waiting.next_check()) != float("inf"):
        await asyncio.sleep(delay)
        await waiting.check("run")
    assert [record.getMessage() for record in caplog.records] == [
        'workflow "order" waits: no worker polls the task queue "hello" yet'] * 2
    assert waiting.missing is None
    await client.aclose()


def test_result_reads_start_fast_and_keep_to_the_callers_interval() -> None:
    delays = result_poll_delays(0.5)
    first = [next(delays) for _ in range(8)]
    assert first == pytest.approx([0.05, 0.075, 0.1125, 0.16875, 0.253125, 0.3796875, 0.5, 0.5])
    assert next(result_poll_delays(0.01)) == 0.01
