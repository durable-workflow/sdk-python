"""How a replay test compares the end of the run (sdk-python#786).

The files are those of ``conformance/recorded-ends`` in the ``.github`` repository.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import ContinueAsNew, NonDeterministicReplayError, Replayer, serializer, workflow
from durable_workflow.replay_verify import verify_replay
from durable_workflow.testing import replay_history, replay_history_file

FILES = Path(__file__).parent / "fixtures" / "recorded_ends"


class Refused(Exception):
    pass


class Declined(Exception):
    pass


def ends(**changed: Any) -> type:
    """The recorded workflow, or one that does something else for an argument."""

    @workflow.defn(name="ends")
    class Ends:
        def run(self, ctx: workflow.WorkflowContext, how: str) -> Any:
            end = changed.get(how, {
                "complete": "done", "fail": Refused("another message"),
                "continue": ContinueAsNew(arguments=["complete"]),
            }[how])
            if end == "waits":
                yield ctx.sleep(5)
            if isinstance(end, Exception):
                raise end
            return end

    return Ends


@pytest.mark.parametrize("file", ["complete", "fail", "continue"])
def test_the_same_end_passes(file: str) -> None:
    assert replay_history_file(ends(), FILES / f"{file}.json").arguments_not_compared == ()


@pytest.mark.parametrize(("file", "end", "message"), [
    ("complete", "changed", "completes with another result (recorded -> now):\n  result: 'done' -> 'changed'"),
    ("complete", "waits", "still waits, but this run completed"),
    ("complete", Refused("no"), "fails with Refused: no, but this run completed"),
    ("complete", ContinueAsNew(arguments=["complete"]), "continues as new, but this run completed"),
    ("fail", Declined("not today"), "fails with Declined: not today, but this run failed with Refused"),
    ("fail", "done", "completes, but this run failed with Refused"),
    ("fail", "waits", "still waits, but this run failed with Refused"),
    ("continue", "waits", "still waits, but this run continued as new"),
    ("continue", Refused("no"), "fails with Refused: no, but this run continued as new"),
])
def test_another_end_is_reported(file: str, end: Any, message: str) -> None:
    history = json.loads((FILES / f"{file}.json").read_text())
    with pytest.raises(NonDeterministicReplayError) as error:
        replay_history(ends(**{file: end}), history)
    assert str(error.value).startswith(f"The workflow now {message}\n")
    assert ("Authored at" in str(error.value)) is (end == "waits")
    assert verify_replay(ends(**{file: end}), history).status == "drifted"


def test_a_result_instead_of_a_continue_as_new_is_reported() -> None:
    with pytest.raises(NonDeterministicReplayError, match="finished without its recorded continuation"):
        replay_history_file(ends(**{"continue": "done"}), FILES / "continue.json")


def with_a_step(step: Any) -> type:
    """The recorded workflow with one more step before its end."""

    @workflow.defn(name="ends")
    class Ends(ends()):  # type: ignore[misc]
        def run(self, ctx: workflow.WorkflowContext, how: str) -> Any:
            yield from step(ctx)
            return (yield from super().run(ctx, how))

    return Ends


def condition(ctx: workflow.WorkflowContext) -> Any:
    yield ctx.wait_condition(lambda: True)


def side_effect(ctx: workflow.WorkflowContext) -> Any:
    yield ctx.side_effect(lambda: 1)


def search_attribute(ctx: workflow.WorkflowContext) -> Any:
    yield ctx.upsert_search_attributes({"Stage": "done"})


def patch(ctx: workflow.WorkflowContext) -> Any:
    if (yield ctx.patched("later")):
        yield ctx.sleep(5)


@pytest.mark.parametrize("file", ["complete", "fail", "continue"])
@pytest.mark.parametrize("step", [condition, side_effect, search_attribute])
def test_a_new_step_before_the_same_end_is_reported(file: str, step: Any) -> None:
    with pytest.raises(NonDeterministicReplayError):
        replay_history_file(with_a_step(step), FILES / f"{file}.json")


def test_the_new_step_is_named() -> None:
    with pytest.raises(NonDeterministicReplayError, match="takes another step .condition wait., but this run"):
        replay_history_file(with_a_step(condition), FILES / "complete.json")


@pytest.mark.parametrize("file", ["complete", "fail", "continue"])
def test_a_new_patch_takes_the_old_code(file: str) -> None:
    replay_history_file(with_a_step(patch), FILES / f"{file}.json")


def closed(event_type: str, **payload: Any) -> list[dict[str, Any]]:
    return [{"event_type": "WorkflowStarted", "payload": {"workflow_type": "ends"}},
            {"event_type": event_type, "payload": payload}]


def test_results_are_compared_like_arguments() -> None:
    history = closed("WorkflowCompleted", output=serializer.envelope({"a": 1, "b": None, "c": [2]}, "avro"))
    replay_history(ends(complete={"c": [2.0], "a": 1}), history, ["complete"])
    with pytest.raises(NonDeterministicReplayError, match=r"result\.c\[0\]: 2 -> 3"):
        replay_history(ends(complete={"c": [3], "a": 1}), history, ["complete"])


@pytest.mark.parametrize("payload", [{}, {"output": {"codec": "avro", "blob": "AAAA"}}])
def test_a_result_that_cannot_be_read_is_named(payload: dict[str, Any]) -> None:
    unread, = Replayer(workflows=[ends()]).replay(
        closed("WorkflowCompleted", **payload), ["complete"],
    ).arguments_not_compared
    assert unread.startswith("the workflow's result: ")


@pytest.mark.parametrize("event_type", ["WorkflowCancelled", "WorkflowTerminated", "WorkflowTimedOut"])
@pytest.mark.parametrize("end", ["changed", "waits", Refused("no")])
def test_a_run_that_did_not_end_by_itself_is_not_compared(event_type: str, end: Any) -> None:
    replay_history(ends(complete=end), closed(event_type), ["complete"])
