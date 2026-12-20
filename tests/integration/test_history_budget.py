"""``WorkflowContext.history_budget()`` through native Server (sdk-python#599).

Opt-in with ``DURABLE_WORKFLOW_HISTORY_BUDGET_QUALIFICATION=1`` against a
native Server 3.71.0 or later started with
``DW_V2_CONTINUE_AS_NEW_EVENT_THRESHOLD=40`` and
``DW_V2_HISTORY_EVENT_WARNING_THRESHOLD=20``, so a run reaches both
thresholds in seconds. A loop reads the budget each second and continues as
new when Native recommends it; the successor returns every reading.

With ``DURABLE_WORKFLOW_HISTORY_BUDGET_EVIDENCE=<file>`` the test also writes
both runs' history exports and the figures of every workflow task the worker
claimed, the evidence the replay fixtures are cut from.
"""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import Client, Replayer, Worker
from durable_workflow.workflow import CompleteWorkflow
from tests.history_budget_workflows import NativeHistoryBudgetLoop
from tests.worker_observation import stop_and_drain

BUDGET_FIELDS = (
    "total_history_events", "last_history_sequence", "history_size_bytes", "history_fan_out",
    "continue_as_new_recommended", "history_budget_pressure", "history_budget_pressure_dimensions",
)


@pytest.fixture
def qualification() -> None:
    if os.environ.get("DURABLE_WORKFLOW_HISTORY_BUDGET_QUALIFICATION") != "1":
        pytest.skip("needs native Server with lowered history budget thresholds; see the module docstring")


async def test_the_budget_drives_continue_as_new_and_replays_from_history(
    server_url: str, server_token: str, qualification: None, monkeypatch: pytest.MonkeyPatch,
) -> None:
    queue = f"history-budget-{uuid.uuid4().hex[:10]}"
    claims: list[dict[str, Any]] = []
    original = Worker._run_workflow_task

    async def observe(self: Worker, task: dict[str, Any]) -> Any:
        claims.append({"run_id": task.get("run_id"), **{key: task[key] for key in BUDGET_FIELDS if key in task}})
        return await original(self, task)

    monkeypatch.setattr(Worker, "_run_workflow_task", observe)
    async with Client(server_url, token=server_token, namespace="default") as client:
        worker = Worker(client, task_queue=queue, workflows=[NativeHistoryBudgetLoop], worker_id=f"{queue}-worker",
                        poll_timeout=1.0, shutdown_timeout=5.0)
        runner = asyncio.create_task(worker.run())
        try:
            handle = await client.start_workflow(
                workflow_type="tests.native-history-budget", task_queue=queue, workflow_id=queue, input=[],
            )
            readings = await handle.result(timeout=120.0, poll_interval=0.5)
        finally:
            await stop_and_drain([worker], [runner])

        assert isinstance(readings, list) and len(readings) >= 3, readings
        *first_run, successor = readings
        counts = [reading["event_count"] for reading in first_run]
        assert counts == sorted(counts) and len(set(counts)) == len(counts), readings
        assert first_run[0] == {"event_count": counts[0], "pressure": "ok", "recommended": False, "dimensions": []}
        assert any(reading["pressure"] == "approaching" and reading["dimensions"] == ["event_count"]
                   for reading in first_run), readings
        assert first_run[-1]["recommended"] is True
        assert first_run[-1]["pressure"] == "continue_as_new_recommended" and counts[-1] >= 40
        assert all(reading["event_count"] < 20 for reading in first_run if reading["pressure"] == "ok")
        assert successor["pressure"] == "ok" and successor["event_count"] < counts[0] + 10

        runs = [claim["run_id"] for claim in claims]
        first_run_id = runs[0]
        successor_run_id = next(run_id for run_id in runs if run_id != first_run_id)
        first_export = await client.export_history(queue, first_run_id)
        successor_export = await client.export_history(queue, successor_run_id)
        # Cold replay reads every recorded reading back and authors nothing new:
        # the continue-as-new is already recorded.
        cold = Replayer(workflows=[NativeHistoryBudgetLoop]).replay(first_export)
        assert cold.commands == []
        finished = Replayer(workflows=[NativeHistoryBudgetLoop]).replay(successor_export)
        assert finished.commands == [CompleteWorkflow(readings)]

    evidence = os.environ.get("DURABLE_WORKFLOW_HISTORY_BUDGET_EVIDENCE")
    if evidence:
        Path(evidence).write_text(json.dumps({
            "workflow_id": queue, "first_run_id": first_run_id, "successor_run_id": successor_run_id,
            "readings": readings, "claims": claims,
            "first_export": first_export, "successor_export": successor_export,
        }, indent=1, default=str))
