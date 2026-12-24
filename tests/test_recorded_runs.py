"""Runs that a Server recorded, replayed cold: complete, and at each workflow task.

``from_3_76_0`` holds runs that sdk-python 2.63.1 began on Server 3.76.0 and
this SDK finished on 3.77.0. Delete them together with
``durable_workflow._earlier_histories``.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import Replayer, serializer
from durable_workflow.workflow import (
    CompleteWorkflow,
    FailWorkflow,
    ReplayOutcome,
    commands_to_server_commands,
    replay,
)
from tests.recorded_workflows import WORKFLOWS

FOLDER = Path(__file__).parent / "fixtures" / "recorded_runs"
RUNS = sorted(path.relative_to(FOLDER).with_suffix("").as_posix() for path in FOLDER.rglob("*.json"))
#: 2.63.1 delivered the run's cancellation of a scope to a shield in it.
INTERRUPTED_IN_A_SHIELD = {
    f"from_3_76_0/{form}-{end}" for form in ("shield", "saga")
    for end in ("interrupted", "interrupted-cleaned-later", "prepared")
}
CLASSES = {cls.__workflow_name__: cls for cls in WORKFLOWS}  # type: ignore[attr-defined]


def recorded(name: str) -> dict[str, Any]:
    return json.loads((FOLDER / f"{name}.json").read_text(encoding="utf-8"))  # type: ignore[no-any-return]


def cold(run: dict[str, Any], events: int, started_at: str | None = None) -> ReplayOutcome:
    return replay(
        CLASSES[run["workflow"]], run["history"][:events], run["arguments"], workflow_id=run["workflow_id"],
        run_id=run["run_id"], task_started_at=started_at,
        record_parallel_failure_order=True,
    )


def sent(outcome: ReplayOutcome) -> list[dict[str, Any]]:
    commands = commands_to_server_commands(
        [*outcome.update_answers, *outcome.commands], "queue", size_warning=None,
    )
    return [{name: value for name, value in command.items() if name != "queue"} for command in commands]


@pytest.mark.parametrize("name", RUNS)
def test_a_finished_run_replays_to_what_it_did(name: str) -> None:
    run = recorded(name)
    last = cold(run, len(run["history"])).commands[-1]
    if run["status"] == "completed":
        assert isinstance(last, CompleteWorkflow)
        assert last.result == serializer.decode_envelope(run["history"][-1]["payload"]["output"])
    else:
        assert isinstance(last, FailWorkflow)


@pytest.mark.parametrize("name", RUNS)
def test_a_cold_worker_answers_each_task_as_the_live_one_did(name: str) -> None:
    run = recorded(name)
    assert run["tasks"]
    for task in run["tasks"]:
        expected = [{key: value for key, value in command.items() if key != "queue"} for command in task["commands"]]
        answer = sent(cold(run, task["events"], task["started_at"]))
        if run["recorded_by"]["sdk"] == "2.63.1":
            for command in answer:  # it didn't say yet that a run ends because of the cancellation
                command.pop("failure", None)
        assert answer == expected, task["events"]


def test_a_cold_worker_delivers_each_scope_cancellation_where_the_live_one_did() -> None:
    found = 0
    for name in RUNS:
        run = recorded(name)
        kinds = [event["event_type"] for event in run["history"]]
        for index, event in enumerate(run["history"]):
            if event["event_type"] != "CancellationScopeDelivered":
                continue
            before = index - kinds[index::-1].index("CancellationScopeDeliveryPrepared")
            if name in INTERRUPTED_IN_A_SHIELD:
                # Before the interruption was recorded, this SDK lets the shield end.
                assert cold(run, before).cancellation_scope_delivery is None, name
                before += 1
            delivery = cold(run, before).cancellation_scope_delivery
            assert delivery is not None, (name, index)
            assert delivery.boundary.sequence == event["payload"]["sequence"], (name, index)
            found += 1
    assert found


def test_an_export_of_a_run_with_scopes_replays_without_naming_the_run() -> None:
    run = recorded("scope")
    history = [{name: value for name, value in event.items() if name != "namespace"} for event in run["history"]]
    export = {"workflow": {"instance_id": run["workflow_id"], "run_id": run["run_id"]}, "history_events": history}
    outcome = Replayer(workflows=WORKFLOWS).replay(
        export, run["arguments"], workflow_type=run["workflow"],
    )
    assert outcome.commands == cold(run, len(run["history"])).commands
