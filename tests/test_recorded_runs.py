"""Runs that a Server recorded, replayed cold: complete, and at each workflow task."""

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
RUNS = sorted(path.relative_to(FOLDER).with_suffix("").as_posix() for path in FOLDER.glob("*.json"))
# In these runs, a scope was cancelled, the step in it ended, and only then the scope around it was cancelled.
# SDK 2.75.0 gave the workflow the step's own end. A cold worker gives the inner cancellation until history shows it.
ENDED_INSTEAD = {"overtaken-by-a-scope-2-75", "overtaken-by-the-run-2-75"}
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


@pytest.mark.parametrize("name", [name for name in RUNS if name not in ENDED_INSTEAD])
def test_a_cold_worker_answers_each_task_as_the_live_one_did(name: str) -> None:
    run = recorded(name)
    assert run["tasks"]
    for task in run["tasks"]:
        expected = [{key: value for key, value in command.items() if key != "queue"} for command in task["commands"]]
        for command in expected:
            if command["type"] == "start_child_workflow":
                # SDK 2.64.0 sent no policy if the workflow set none (.github#1002).
                command.setdefault("cancellation_policy", "try_cancel")
        answer = sent(cold(run, task["events"], task["started_at"]))
        assert answer == expected, task["events"]


def test_a_cold_worker_delivers_each_scope_cancellation_where_the_live_one_did() -> None:
    found = 0
    for name in RUNS:
        if name in ENDED_INSTEAD:
            continue
        run = recorded(name)
        kinds = [event["event_type"] for event in run["history"]]
        for index, event in enumerate(run["history"]):
            if event["event_type"] != "CancellationScopeDelivered":
                continue
            before = index - kinds[index::-1].index("CancellationScopeDeliveryPrepared")
            if "CooperativeCancellationRequested" in kinds[:before]:
                # The worker may have asked for this scope's own cancellation before it knew of the run's.
                asked = next(place for place, other in enumerate(run["history"])
                             if other["event_type"] == "CancellationScopeRequested"
                             and other["payload"]["request_id"] == event["payload"]["request_id"])
                cancelled = kinds.index("CooperativeCancellationRequested")
                before = before if cancelled < asked else cancelled
            delivery = cold(run, before).cancellation_scope_delivery
            assert delivery is not None, (name, index)
            for key in ("sequence", "call_kind"):
                assert getattr(delivery.boundary, key) == event["payload"][key], (name, index)
            found += 1
    assert found


@pytest.mark.parametrize(("name", "scopes"), [
    ("not-overtaken", [2]),  # Both were requested before the step ended.
    ("overtaken-by-a-scope", [1, 2]),
    ("overtaken-by-the-run", [1, 2]),
    ("overtaken-after-an-update", [1, 2]),
    ("overtaken-in-a-group", [1, 2]),
    ("overtaken-with-a-shield", [1, 2]),
    ("overtaken-with-an-abandoned-step", [1, 2]),
    ("overtaken-three-deep", [1, 3]),  # 2 and 3 were requested after the step's end, and only the outer one counts.
    ("overtaken-by-a-scope-2-75", [2]),
    ("overtaken-by-the-run-2-75", []),
])
def test_an_inner_cancellation_is_not_lost_to_a_later_outer_one(name: str, scopes: list[int]) -> None:
    """Scope 1 is the innermost. The step in it ended after its request and before the outer one."""
    run = recorded(name)
    opened = [event["payload"]["scope_id"] for event in run["history"]
              if event["event_type"] == "CancellationScopeOpened"][::-1]
    assert [opened.index(event["payload"]["scope_id"]) + 1 for event in run["history"]
            if event["event_type"] == "CancellationScopeDelivered"] == scopes
    for events in range(2, len(run["history"]) + 1):
        cold(run, events)  # doesn't find another program in history


def test_a_step_gets_only_one_cancellation() -> None:
    """The run is cancelled after the workflow cancelled and left a scope inside another one."""
    run = recorded("run-cancelled-before-a-delivery")
    kinds = [event["event_type"] for event in run["history"]]
    for events in range(kinds.index("CancellationScopeDelivered") + 1, len(kinds)):
        assert cold(run, events).cancellation_scope_delivery is None, events


def test_a_delivery_that_began_ends_before_the_next_one_begins() -> None:
    """The run is cancelled just before the worker delivers the cancellation of a scope inside another one."""
    run = recorded("run-cancelled-between-two-deliveries")
    kinds = [event["event_type"] for event in run["history"]]
    began, next_began = [place for place, kind in enumerate(kinds) if kind == "CancellationScopeDeliveryPrepared"]
    ended = kinds.index("CancellationScopeDelivered")
    for events in range(began + 1, next_began + 1):
        delivery = cold(run, events).cancellation_scope_delivery
        expected = began if events <= ended else next_began
        assert delivery is not None and delivery.boundary.sequence == run["history"][expected]["payload"]["sequence"]


def test_the_steps_of_a_task_are_sent_before_a_delivery_that_began() -> None:
    """The delivery is at step 3, and the task has a new step 6 before its wait, which is step 7."""
    run = recorded("run-cancelled-between-two-deliveries")
    timer = next(place for place, event in enumerate(run["history"]) if event["payload"].get("sequence") == 6)
    began = next(place for place, event in enumerate(run["history"])
                 if event["event_type"] == "CancellationScopeDeliveryPrepared")
    history = run["history"][:timer] + run["history"][timer + 1:began + 1]
    outcome = cold(run | {"arguments": [True, True], "history": history}, len(history))
    assert [type(command).__name__ for command in outcome.commands] == ["RecordSideEffect"]
    assert outcome.cancellation_scope_delivery is not None
    assert (outcome.cancellation_scope_delivery.boundary.sequence, outcome.record_before) == (3, 7)


def test_an_export_of_a_run_with_scopes_replays_without_naming_the_run() -> None:
    run = recorded("scope")
    history = [{name: value for name, value in event.items() if name != "namespace"} for event in run["history"]]
    export = {"workflow": {"instance_id": run["workflow_id"], "run_id": run["run_id"]}, "history_events": history}
    outcome = Replayer(workflows=WORKFLOWS).replay(
        export, run["arguments"], workflow_type=run["workflow"],
    )
    assert outcome.commands == cold(run, len(run["history"])).commands
