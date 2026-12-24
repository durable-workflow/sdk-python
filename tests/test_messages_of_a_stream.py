"""Messages of a stream reach the workflow once each and in order, also in a run that 2.63.1 began.

The histories are recorded: a run that began on Server 3.77.0, or one that sdk-python 2.63.1 began on
3.76.0 and this SDK finished on 3.77.0. The letters in a name are what the workflow does: read
``inbox`` (r) or ``other`` (o), read a batch of ``inbox`` (B), wait for an update (u), a timer (T), an
activity (a), and a cancellation scope around the steps in parentheses.
"""

from __future__ import annotations

import json
from collections.abc import Generator
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import _earlier_histories, workflow
from durable_workflow.workflow import (
    CompleteWorkflow,
    ReplayOutcome,
    WorkflowContext,
    commands_to_server_commands,
    replay,
)
from tests.test_recorded_runs import CLASSES, FOLDER

RUNS: dict[str, dict[str, Any]] = json.loads(
    (Path(__file__).parent / "fixtures" / "messages-of-a-stream.json").read_text(encoding="utf-8"),
)
NEW = [name for name in RUNS if name.startswith("new")]


@workflow.defn(name="mx")
class Reading:
    def __init__(self) -> None:
        self.signals = self.updates = 0

    @workflow.signal("go")
    def go(self) -> None:
        self.signals += 1

    @workflow.update("up")
    def up(self) -> int:
        self.updates += 1
        return self.updates

    def run(self, ctx: WorkflowContext, steps: str, seconds: int, got: list[str]) -> Generator[Any, Any, str]:
        def take(steps: str) -> Generator[Any, Any, None]:
            if steps.startswith("("):
                yield from ctx.cancellation_scope(lambda _: take(steps[1:-1]))
                return
            for index, step in enumerate(steps):
                if step == "(":
                    yield from take(steps[index:])
                    return
                if step == "B":
                    batch = yield from ctx.message_stream("inbox").receive(10)
                    got.append(f"[{' '.join(message.message_id for message in batch)}]")
                elif step in "ro":
                    message = yield from ctx.message_stream("inbox" if step == "r" else "other").receive_one()
                    got.append(message.message_id)
                elif step == "u":
                    wait = ctx.wait_condition(lambda: self.updates >= 1, key="u1")
                    # The predicate stood in another file when the run was recorded.
                    yield replace(wait, condition_definition_fingerprint=None)
                else:
                    yield ctx.start_timer(seconds) if step == "T" else ctx.schedule_activity("ok", [])

        yield from take(steps)
        return " ".join(got)


def cold(name: str, events: int | None = None) -> ReplayOutcome:
    run = RUNS[name]
    return replay(
        Reading, run["history"][:events], json.loads(json.dumps(run["arguments"])),
        workflow_id=run["workflow_id"], run_id=run["run_id"],
    )


@pytest.mark.parametrize("name", RUNS)
def test_the_workflow_reads_each_message_once_and_in_order(name: str) -> None:
    [last] = cold(name).commands
    assert isinstance(last, CompleteWorkflow)
    assert last.result == RUNS[name]["read"]


@pytest.mark.parametrize("name", RUNS)
def test_each_task_replays(name: str) -> None:
    history = RUNS[name]["history"]
    tasks = [index for index, event in enumerate(history) if event["event_type"] in {
        "SignalApplied", "TimerFired", "ActivityCompleted",
    }]
    for index in tasks:
        cold(name, index + 1)


def test_only_the_cursor_of_the_stream_shows_what_2_63_had_handed_over() -> None:
    """The recorded case has the sequence for which the cursor of the run isn't enough."""
    name = "upgraded-rTra"
    history = RUNS[name]["history"]
    kinds = [event["event_type"] for event in history]
    first_new = min(kinds.index("SignalApplied"), kinds.index("ConditionWaitOpened"))
    cursors = [event["payload"]["stream_key"] for event in history[:first_new]
               if event["event_type"] == "MessageCursorAdvanced"]
    assert cursors == ["inbox"]


def test_the_cursor_of_the_run_can_pass_a_message_that_nobody_read() -> None:
    history = RUNS["upgraded-uTra"]["history"]
    cursors = [event["payload"]["stream_key"] for event in history if event["event_type"] == "MessageCursorAdvanced"]
    assert [cursor.split(":")[0] for cursor in cursors] == ["instance", "instance", "inbox"]


def test_the_rules_for_2_63_change_nothing_in_a_run_that_began_on_3_77_0(monkeypatch: pytest.MonkeyPatch) -> None:
    def answer(cls: type, run: dict[str, Any], events: int) -> Any:
        try:
            outcome = replay(
                cls, run["history"][:events], json.loads(json.dumps(run["arguments"])),
                workflow_id=run["workflow_id"], run_id=run["run_id"],
            )
        except Exception as error:  # some prefixes are no task
            return repr(error)
        return commands_to_server_commands([*outcome.update_answers, *outcome.commands], "queue", size_warning=None)

    runs = [(Reading, RUNS[name]) for name in NEW]
    for path in sorted(FOLDER.glob("*.json")):
        run = json.loads(path.read_text(encoding="utf-8"))
        runs.append((CLASSES[run["workflow"]], run))
    cases = [(cls, run, events) for cls, run in runs for events in range(2, len(run["history"]) + 1)]
    expected = [answer(*case) for case in cases]
    monkeypatch.setattr(_earlier_histories.EarlierHistory, "_recorded_now", lambda *_: True)
    assert [answer(*case) for case in cases] == expected
