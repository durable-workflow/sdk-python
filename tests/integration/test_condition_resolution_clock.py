"""Live condition wait resolution clock against a Server that grants it (server#1424, .github#525).

A capable lease marks the root wait. After a signal, a cold replacement Worker
confirms the exact wait and reads the instant its task offered. The Server
records that instant on ``ConditionWaitSatisfied``; the run's later replay and
an offline replay of the export read the same value. A completion without the
confirmation is refused, while an unconfirmed ``fail_workflow`` closes the run
with no satisfaction. A Server that never grants authoring skips these tests.
"""

from __future__ import annotations

import asyncio
import re
import uuid
from datetime import datetime, timezone
from typing import Any

import pytest

from durable_workflow import Client, Replayer, Worker, activity, workflow
from durable_workflow.errors import ServerError
from durable_workflow.workflow import (
    CompleteWorkflow,
    FailWorkflow,
    WorkflowContext,
    commands_to_server_commands,
)
from tests.business_clock_workflows import clock_text
from tests.worker_observation import stop_and_drain

WORKFLOW_TYPE = "tests.condition-resolution-clock.live"
SCHEMA = "durable-workflow.condition-wait-resolution-clock/v1"
CANONICAL = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z")


@activity.defn(name="tests.condition-resolution-clock.first")
def first_step() -> str:
    return "done"


@activity.defn(name="tests.condition-resolution-clock.echo")
def echo(before: str | None, after: str | None) -> list[str | None]:
    return [before, after]


@workflow.defn(name=WORKFLOW_TYPE)
class LiveResolutionClock:
    def __init__(self) -> None:
        self.ready = False

    @workflow.signal("approve")
    def approve(self) -> None:
        self.ready = True

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.schedule_activity("tests.condition-resolution-clock.first", [])
        before = clock_text(ctx)
        yield ctx.wait_condition(lambda: self.ready, key="approval")
        after = clock_text(ctx)
        echoed = yield ctx.schedule_activity("tests.condition-resolution-clock.echo", [before, after])
        return {"before": before, "after": after, "echoed": echoed}


def _instant(value: Any) -> datetime:
    assert isinstance(value, str) and value
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def _recorded(event: dict[str, Any]) -> datetime:
    return _instant(event["timestamp"] if "timestamp" in event else event["recorded_at"])


async def _events(client: Client, workflow_id: str, run_id: str) -> list[dict[str, Any]]:
    return [event async for event in client.iter_history(workflow_id, run_id)]


def _of_type(events: list[dict[str, Any]], event_type: str) -> list[dict[str, Any]]:
    return [event for event in events if event.get("event_type") == event_type]


def _worker(client: Client, queue: str, name: str) -> Worker:
    return Worker(client, task_queue=queue, workflows=[LiveResolutionClock], activities=[first_step, echo],
                  worker_id=f"{queue}-{name}", poll_timeout=1.0, shutdown_timeout=5.0)


async def _open_marked_wait(client: Client, queue: str) -> tuple[Any, dict[str, Any]]:
    """Run one Worker until the wait opens, then stop it; skip if the Server granted no authoring."""
    handle = await client.start_workflow(workflow_type=WORKFLOW_TYPE, task_queue=queue,
                                         workflow_id=f"{queue}-run", input=[])
    assert handle.run_id is not None
    worker = _worker(client, queue, "first")
    runner = asyncio.create_task(worker.run())
    try:
        deadline = asyncio.get_running_loop().time() + 60
        while True:
            opened = _of_type(await _events(client, handle.workflow_id, handle.run_id), "ConditionWaitOpened")
            if opened:
                break
            assert asyncio.get_running_loop().time() < deadline, "the condition wait never opened"
            await asyncio.sleep(0.1)
    finally:
        await stop_and_drain([worker], [runner])
    (opening,) = opened
    if opening["payload"].get("condition_wait_resolution_clock_policy") != "task_start_v1":
        pytest.skip("Server did not grant condition_wait_resolution_clock authoring")
    assert opening["payload"]["condition_wait_occurrence_id"] == "python:condition-wait:0"
    return handle, opening


async def test_cold_replacement_confirms_and_offline_replay_reads_the_same_instant(
    server_url: str, server_token: str,
) -> None:
    queue = f"resolution-clock-{uuid.uuid4().hex[:10]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        handle, opening = await _open_marked_wait(client, queue)
        await handle.signal("approve")
        # A fresh Worker, with no cached state, takes the signal-resumed task.
        replacement = _worker(client, queue, "cold")
        completed = await replacement.run_until(workflow_id=handle.workflow_id, timeout=90.0, poll_interval=0.1)
        assert (completed.status or "").lower() == "completed"
        result = completed.output

        events = await _events(client, handle.workflow_id, handle.run_id)
        (satisfied,) = _of_type(events, "ConditionWaitSatisfied")
        assert satisfied["payload"]["condition_wait_id"] == opening["payload"]["condition_wait_id"]
        clock = satisfied["payload"]["condition_wait_resolution_clock"]
        assert clock["schema"] == SCHEMA and CANONICAL.fullmatch(clock["resolved_at"])
        resolved_at = _instant(clock["resolved_at"])
        (signal,) = _of_type(events, "SignalReceived")
        assert _recorded(opening) <= _recorded(signal) <= resolved_at <= _recorded(satisfied)

        # The first execution's read (echoed by the activity), the run's own
        # replay after the echo, and the recorded instant all agree.
        expected_after = resolved_at.isoformat(timespec="microseconds")
        assert result["after"] == expected_after
        assert result["echoed"] == [result["before"], expected_after]
        assert result["before"] is not None and _instant(result["before"]) < resolved_at

        export = await client.export_history(handle.workflow_id, handle.run_id)
        offline = Replayer(workflows=[LiveResolutionClock]).replay(export)
        assert offline.commands == [CompleteWorkflow(result=result)]


async def test_a_completion_without_confirmation_is_refused_and_fail_workflow_is_not(
    server_url: str, server_token: str,
) -> None:
    queue = f"resolution-clock-refusal-{uuid.uuid4().hex[:10]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        handle, opening = await _open_marked_wait(client, queue)
        await handle.signal("approve")
        manual = _worker(client, queue, "manual")
        await manual._register()
        task = None
        for _ in range(30):
            task = await client.poll_workflow_task(worker_id=manual.worker_id, task_queue=queue, timeout=2.0)
            if task:
                break
        assert task, "the signal-resumed workflow task was not delivered"
        wait_id = opening["payload"]["condition_wait_id"]
        assert task["resume_source_kind"] == "workflow_signal"
        assert task["condition_wait_resolution_clock_authoring"] is True
        assert task["condition_wait_resolution_clock_wait_id"] == wait_id
        assert task["condition_wait_resolution_clock"]["schema"] == SCHEMA
        attempt = task.get("workflow_task_attempt", 1)

        complete = commands_to_server_commands([CompleteWorkflow(result="unconfirmed")], queue)
        with pytest.raises(ServerError) as refused:
            await client.complete_workflow_task(task_id=task["task_id"], lease_owner=manual.worker_id,
                                                workflow_task_attempt=attempt, commands=complete)
        assert refused.value.status == 409
        assert refused.value.reason() == "condition_wait_resolution_clock_confirmation_required"

        failure = commands_to_server_commands([FailWorkflow("signal handler failed", non_retryable=True)], queue)
        await client.complete_workflow_task(task_id=task["task_id"], lease_owner=manual.worker_id,
                                            workflow_task_attempt=attempt, commands=failure)
        events = await _events(client, handle.workflow_id, handle.run_id)
        assert not _of_type(events, "ConditionWaitSatisfied")
        assert _of_type(events, "WorkflowFailed")
        description = await client.describe_workflow_run(handle.workflow_id, handle.run_id)
        assert (description.status or "").lower() == "failed"


@workflow.defn(name="tests.condition-resolution-clock.ordered-live")
class OrderedLiveResolutionClock:
    def __init__(self) -> None:
        self.approved = False

    @workflow.signal("approval")
    def approval(self, accepted: bool) -> None:
        self.approved = accepted

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.schedule_activity("tests.condition-resolution-clock.first", [])
        before = clock_text(ctx)
        satisfied = yield ctx.wait_condition(lambda: self.approved, key="approval", timeout=120)
        after = clock_text(ctx)
        echoed = yield ctx.schedule_activity("tests.condition-resolution-clock.echo", [before, after])
        return {"satisfied": satisfied, "before": before, "after": after, "echoed": echoed}


async def test_a_marked_ordered_wait_records_its_candidate_on_the_positive_resolution(
    server_url: str, server_token: str,
) -> None:
    queue = f"resolution-clock-ordered-{uuid.uuid4().hex[:10]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        handle = await client.start_workflow(workflow_type="tests.condition-resolution-clock.ordered-live",
                                             task_queue=queue, workflow_id=f"{queue}-run", input=[])
        assert handle.run_id is not None

        def worker(name: str) -> Worker:
            return Worker(client, task_queue=queue, workflows=[OrderedLiveResolutionClock],
                          activities=[first_step, echo], worker_id=f"{queue}-{name}",
                          poll_timeout=1.0, shutdown_timeout=5.0)

        first = worker("first")
        runner = asyncio.create_task(first.run())
        try:
            for _ in range(600):
                opened = _of_type(await _events(client, handle.workflow_id, handle.run_id), "ConditionWaitOpened")
                if opened:
                    break
                await asyncio.sleep(0.1)
        finally:
            await stop_and_drain([first], [runner])
        (opening,) = opened
        if (opening["payload"].get("condition_wait_input_order") != "durable_receipt_order"
                or opening["payload"].get("condition_wait_resolution_clock_policy") != "task_start_v1"):
            pytest.skip("Server did not grant ordered and resolution clock authoring")

        await handle.signal("approval", [True])
        completed = await worker("cold").run_until(workflow_id=handle.workflow_id, timeout=90.0, poll_interval=0.1)
        assert (completed.status or "").lower() == "completed"
        result = completed.output
        events = await _events(client, handle.workflow_id, handle.run_id)
        (satisfied,) = _of_type(events, "ConditionWaitSatisfied")
        assert satisfied["payload"]["input_receipt_sequence"] > 0
        clock = satisfied["payload"]["condition_wait_resolution_clock"]
        assert clock["schema"] == SCHEMA and CANONICAL.fullmatch(clock["resolved_at"])
        expected_after = _instant(clock["resolved_at"]).isoformat(timespec="microseconds")
        assert result == {"satisfied": True, "before": result["before"], "after": expected_after,
                          "echoed": [result["before"], expected_after]}
        export = await client.export_history(handle.workflow_id, handle.run_id)
        offline = Replayer(workflows=[OrderedLiveResolutionClock]).replay(export)
        assert offline.commands == [CompleteWorkflow(result=result)]


@activity.defn(name="tests.condition-resolution-clock.fast")
def fast_step() -> str:
    return "fast"


@workflow.defn(name="tests.condition-resolution-clock.empty-live")
class EmptyContinuationResolutionClock:
    """After the marked wait, only awaits a selection loser (a timer) that is still running."""

    def __init__(self) -> None:
        self.ready = False

    @workflow.signal("approve")
    def approve(self) -> None:
        self.ready = True

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        selected = yield ctx.select({
            "fast": ctx.schedule_activity("tests.condition-resolution-clock.fast", []),
            "later": ctx.start_timer(8),
        })
        before = clock_text(ctx)
        # No timeout: an unordered wait, settled by the signal task's confirmation.
        satisfied = yield ctx.wait_condition(lambda: self.ready, key="approval")
        after = clock_text(ctx)
        yield selected.handles["later"].await_result()
        return {"winner": selected.key, "satisfied": satisfied, "before": before, "after": after}


async def test_a_wake_with_no_new_commands_confirms_and_records_the_instant(
    server_url: str, server_token: str,
) -> None:
    queue = f"resolution-clock-empty-{uuid.uuid4().hex[:10]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        handle = await client.start_workflow(workflow_type="tests.condition-resolution-clock.empty-live",
                                             task_queue=queue, workflow_id=f"{queue}-run", input=[])
        assert handle.run_id is not None
        worker = Worker(client, task_queue=queue, workflows=[EmptyContinuationResolutionClock],
                        activities=[fast_step], worker_id=f"{queue}-worker",
                        poll_timeout=1.0, shutdown_timeout=10.0)
        runner = asyncio.create_task(worker.run())
        try:
            for _ in range(600):
                events = await _events(client, handle.workflow_id, handle.run_id)
                if _of_type(events, "ConditionWaitOpened"):
                    break
                await asyncio.sleep(0.1)
            (opening,) = _of_type(events, "ConditionWaitOpened")
            if opening["payload"].get("condition_wait_resolution_clock_policy") != "task_start_v1":
                pytest.skip("Server did not grant condition_wait_resolution_clock authoring")
            await handle.signal("approve")
            # The wake has nothing new to send while the loser timer runs; it
            # still confirms, so the satisfaction is recorded before the fire.
            for _ in range(300):
                events = await _events(client, handle.workflow_id, handle.run_id)
                if _of_type(events, "ConditionWaitSatisfied"):
                    break
                await asyncio.sleep(0.1)
            assert _of_type(events, "ConditionWaitSatisfied") and not _of_type(events, "TimerFired")
            result = await handle.result(timeout=60.0, poll_interval=0.2)
        finally:
            await stop_and_drain([worker], [runner])

        events = await _events(client, handle.workflow_id, handle.run_id)
        (satisfied,) = _of_type(events, "ConditionWaitSatisfied")
        assert not _of_type(events, "ConditionWaitTimedOut")
        clock = satisfied["payload"]["condition_wait_resolution_clock"]
        assert clock["schema"] == SCHEMA and CANONICAL.fullmatch(clock["resolved_at"])
        assert result == {"winner": "fast", "satisfied": True, "before": result["before"],
                          "after": _instant(clock["resolved_at"]).isoformat(timespec="microseconds")}
        export = await client.export_history(handle.workflow_id, handle.run_id)
        offline = Replayer(workflows=[EmptyContinuationResolutionClock]).replay(export)
        assert offline.commands == [CompleteWorkflow(result=result)]
