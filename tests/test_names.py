"""A new step that no Server can record as it is written fails the run, with the option's name (.github#989)."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from durable_workflow import WorkflowFailed, WorkflowStreamAppendItem, serializer, workflow
from durable_workflow._names import REMOVED
from durable_workflow.errors import NonDeterministicReplayError
from durable_workflow.testing import WorkflowEnvironment
from durable_workflow.workflow import CompleteWorkflow, FailWorkflow, UpsertMemo, WorkflowContext, replay

Step = Callable[[WorkflowContext, Any], Any]
STARTED = {"event_type": "WorkflowStarted", "payload": {}}
ITEM = WorkflowStreamAppendItem(payload=1)

NAMES: dict[str, tuple[str, Step]] = {
    "activity": ("activity_type", lambda ctx, name: ctx.schedule_activity(name, [])),
    "child": ("workflow_type", lambda ctx, name: ctx.start_child_workflow(name)),
    "version": ("change_id", lambda ctx, name: ctx.get_version(name, 1, 2)),
    "patch": ("change_id", lambda ctx, name: ctx.patched(name)),
    "old patch": ("change_id", lambda ctx, name: ctx.deprecate_patch(name)),
    "endpoint": ("endpoint_name", lambda ctx, name: ctx.call_nexus_service(name, "s", "o")),
    "service": ("service_name", lambda ctx, name: ctx.call_nexus_service("e", name, "o")),
    "operation": ("operation_name", lambda ctx, name: ctx.start_nexus_operation("e", "s", name)),
}
CONDITION: Step = lambda ctx, name: ctx.wait_condition(lambda: False, key=name)  # noqa: E731
AROUND = {
    **NAMES,
    "condition": ("key", CONDITION),
    "signal": ("signal_name", lambda ctx, name: ctx.signal_external_workflow("order-1", name)),
    "signal target": ("workflow_id", lambda ctx, name: ctx.signal_external_workflow(name, "go")),
    "signal run": ("run_id", lambda ctx, name: ctx.signal_external_workflow("order-1", "go", run_id=name)),
}


def _workflow(step: Step, value: Any) -> type:
    @workflow.defn(name="names")
    class Names:
        def run(self, ctx: WorkflowContext) -> Any:
            return (yield step(ctx, value))

    return Names


def _refusal(step: Step, value: Any) -> str:
    [command] = replay(_workflow(step, value), [STARTED], []).commands
    assert isinstance(command, FailWorkflow), command
    assert command.exception_type == "ValueError"
    return command.message


def _went_on(cls: type, history: list[dict[str, Any]]) -> bool:
    return not any(isinstance(command, FailWorkflow) for command in replay(cls, history, []).commands)


def _accepted(step: Step, value: Any) -> bool:
    return _went_on(_workflow(step, value), [STARTED])


@pytest.mark.parametrize("name", AROUND)
@pytest.mark.parametrize("value", [" x", "x ", "x\u200b", "\ufeffx"])
def test_a_name_with_a_space_at_its_end_is_refused(name: str, value: str) -> None:
    option, step = AROUND[name]
    assert _refusal(step, value) == f"{option} must not begin or end with a space: {value!r}"


@pytest.mark.parametrize("name", NAMES)
@pytest.mark.parametrize("value", ["", "   ", "\u200b"])
def test_an_empty_name_is_refused(name: str, value: str) -> None:
    option, step = NAMES[name]
    assert _refusal(step, value) == f"{option} must not be empty"


def test_a_name_that_is_no_text_is_refused() -> None:
    assert _refusal(NAMES["activity"][1], None) == "activity_type must be a text, not NoneType"


@pytest.mark.parametrize("value", ["x", "a b", "x\x1c", "größe", "a\u200bb"])
@pytest.mark.parametrize("name", [*NAMES, "condition"])
def test_a_name_that_the_server_keeps_is_accepted(name: str, value: str) -> None:
    assert _accepted(AROUND[name][1], value)


@pytest.mark.parametrize("key", [None, "", "  "])
def test_an_empty_condition_key_is_no_key(key: str | None) -> None:
    assert _accepted(CONDITION, key)


def test_every_character_that_the_server_removes_is_refused() -> None:
    assert len(REMOVED) == len(set(REMOVED)) == 65
    for character in REMOVED:
        assert "must not begin or end" in _refusal(NAMES["activity"][1], f"x{character}")


# -- A run that goes on today isn't failed --------------------------------


def _commands(body: Callable[[Any], Any], *history: dict[str, Any]) -> list[Any]:
    @workflow.defn(name="body")
    class Body:
        def run(self, ctx: WorkflowContext) -> Any:
            return (yield from body(ctx))

    return replay(Body, [STARTED, *history], []).commands


def _activity(sequence: int, name: str, result: str | None = None) -> list[dict[str, Any]]:
    payload = {"sequence": sequence, "activity_type": name}
    done = [] if result is None else [
        {"event_type": "ActivityCompleted", "payload": {**payload, "result": serializer.envelope(result)}}]
    return [{"event_type": "ActivityScheduled", "payload": payload}, *done]


def _patched(ctx: WorkflowContext) -> Any:
    if (yield ctx.patched("fix ")):
        return "new"
    return (yield ctx.schedule_activity("old", []))


def test_a_run_from_before_a_patch_takes_the_old_branch() -> None:
    [done] = _commands(_patched, *_activity(1, "old", "old"))
    assert isinstance(done, CompleteWorkflow) and done.result == "old"


def test_a_run_that_reaches_the_patch_now_fails() -> None:
    [failed] = _commands(_patched)
    assert isinstance(failed, FailWorkflow)
    assert failed.message == "change_id must not begin or end with a space: 'fix '"


def test_a_run_that_ended_before_a_patch_takes_the_old_branch() -> None:
    end = {"event_type": "WorkflowCompleted", "payload": {}}
    [done] = _commands(_patched, *_activity(1, "old", "old"), end)
    assert isinstance(done, CompleteWorkflow) and done.result == "old"

    def last(ctx: WorkflowContext) -> Any:
        return "new" if (yield ctx.patched("fix ")) else "old"

    [done] = _commands(last, end)
    assert isinstance(done, CompleteWorkflow) and done.result == "old"


def test_a_run_that_failed_at_a_patch_replays_to_its_failure() -> None:
    [failed] = _commands(_patched)
    end = {"event_type": "WorkflowFailed", "payload": {"message": failed.message}}
    assert _commands(_patched, end) == [failed]


@pytest.mark.parametrize("change_id", ["", "  ", None, []])
def test_an_empty_change_id_after_which_history_goes_on_is_changed_code(change_id: Any) -> None:
    def body(ctx: WorkflowContext) -> Any:
        yield ctx.patched(change_id)
        yield ctx.schedule_activity("old", [])

    [failed] = _commands(body)
    assert isinstance(failed, FailWorkflow) and failed.message.startswith("change_id must ")
    with pytest.raises(NonDeterministicReplayError):
        _commands(body, *_activity(1, "old"))


@pytest.mark.parametrize(("versions", "error"), [
    ((3, 2), "min_supported must not be greater than max_supported: 3 > 2"),
    ((1, "2"), "max_supported must be an integer, not '2'"),
])
def test_a_range_of_versions_that_is_empty(versions: Any, error: str) -> None:
    assert _refusal(lambda ctx, value: ctx.get_version("fix", *value), versions) == error


@pytest.mark.parametrize(("name", "kind", "payload"), [
    ("activity", "ActivityScheduled", {"activity_type": "x"}),
    ("child", "ChildWorkflowScheduled", {"child_workflow_type": "x"}),
    ("condition", "ConditionWaitOpened", {"condition_key": "x", "condition_wait_id": "wait-1"}),
    ("patch", "VersionMarkerRecorded", {"change_id": "x", "version": 1, "min_supported": -1, "max_supported": 1}),
])
def test_an_open_run_waits_for_the_corrected_name(name: str, kind: str, payload: dict[str, Any]) -> None:
    # The space can have come with a later deployment, and then failing would end every open run.
    recorded = {"event_type": kind, "payload": {"sequence": 1, **payload}}
    with pytest.raises(NonDeterministicReplayError):
        replay(_workflow(AROUND[name][1], "x "), [STARTED, recorded], [])
    assert _went_on(_workflow(AROUND[name][1], "x"), [STARTED, recorded])


def test_a_member_of_a_decided_race_never_begins() -> None:
    def body(ctx: WorkflowContext) -> Any:
        won = yield ctx.select({
            "ready": ctx.wait_condition(lambda: True, key="ready"), "charge": ctx.schedule_activity("charge ", []),
        })
        return won.key

    done = _commands(body)[-1]
    assert isinstance(done, CompleteWorkflow) and done.result == "ready"


# -- The failure ----------------------------------------------------------


def test_the_workflow_cannot_catch_it() -> None:
    # Its next step would stand in history where the refused one belongs, and the next replay would differ.
    def body(ctx: WorkflowContext) -> Any:
        try:
            yield ctx.patched(" fix")
            yield ctx.schedule_activity("charge ", [])
        except ValueError:
            yield ctx.start_timer(5)

    [failed] = _commands(body)
    assert isinstance(failed, FailWorkflow) and failed.message.startswith("change_id must not")


def test_the_steps_before_it_are_sent() -> None:
    def body(ctx: WorkflowContext) -> Any:
        yield ctx.upsert_memo({"stage": "charging"})
        yield ctx.patched("fix ")
        yield ctx.schedule_activity("charge", [])

    memo, failed = _commands(body)
    assert isinstance(memo, UpsertMemo) and isinstance(failed, FailWorkflow)


@pytest.mark.parametrize("group", [
    lambda ctx, steps: steps, lambda ctx, steps: ctx.select(steps), lambda ctx, steps: [steps[0], steps[1:]],
])
def test_a_group_is_not_sent_in_part(group: Callable[[Any, Any], Any]) -> None:
    def body(ctx: WorkflowContext) -> Any:
        yield ctx.upsert_memo({"stage": "charging"})
        yield group(ctx, [ctx.schedule_activity(name, []) for name in ("charge", "ship", "notify ")])

    memo, failed = _commands(body)
    assert isinstance(memo, UpsertMemo)
    assert isinstance(failed, FailWorkflow)
    assert failed.message == "activity_type must not begin or end with a space: 'notify '"


def test_a_query_after_the_failure_answers() -> None:
    @workflow.defn(name="asked")
    class Asked:
        def __init__(self) -> None:
            self.stage = "new"

        @workflow.query("stage")
        def ask(self) -> str:
            return self.stage

        def run(self, ctx: WorkflowContext) -> Any:
            yield ctx.schedule_activity("charge", [])
            self.stage = "charged"
            yield ctx.schedule_activity("ship ", [])

    history = [STARTED, *_activity(1, "charge", "paid")]
    [failed] = replay(Asked, history, []).commands
    end = {"event_type": "WorkflowFailed", "payload": {"message": failed.message}}  # type: ignore[union-attr]
    assert workflow.query_state(Asked, history, [], "stage") == "charged"
    assert workflow.query_state(Asked, [*history, end], [], "stage") == "charged"


async def test_a_local_activity_does_not_run() -> None:
    ran = []
    env = WorkflowEnvironment()
    env.register_activity("charge\u200b", ran.append)

    @workflow.defn(name="local")
    class Local:
        def run(self, ctx: WorkflowContext) -> Any:
            return (yield ctx.local_activity("charge\u200b", [1]))

    with pytest.raises(WorkflowFailed, match="activity_type must not begin or end with a space"):
        env.execute_workflow(Local)
    assert ran == []


def test_a_local_activity_keeps_leaving_ordinary_spaces_out() -> None:
    assert workflow.RecordLocalActivity(" charge\n", []).activity_type == "charge"


def test_the_queue_of_a_child() -> None:
    queue: Step = lambda ctx, name: ctx.start_child_workflow("x", task_queue=name)  # noqa: E731
    assert _refusal(queue, "  ") == "task_queue must not be empty"
    for works in (None, "", " orders "):
        assert _accepted(queue, works)


@pytest.mark.parametrize("finish", [
    lambda ctx, name: ctx.append_workflow_stream(name, [ITEM]),
    lambda ctx, name: ctx.close_workflow_stream(name),
    lambda ctx, name: ctx.error_workflow_stream(name, "why"),
])
def test_the_name_of_an_output_stream(finish: Step) -> None:
    assert _refusal(finish, " ") == "stream_name must not be empty"
    for wrong in ("a/b", "-a", "a b", "x" * 192):
        assert _refusal(finish, wrong) == (
            f"stream_name must be 1 to 191 ASCII letters, digits or ._:- and begin with a letter or digit: {wrong!r}"
        )
    for works in (" out ", "a.b_c:d-1"):
        assert _accepted(finish, works)


def test_the_reason_of_a_failed_output_stream() -> None:
    assert _refusal(lambda ctx, why: ctx.error_workflow_stream("out", why), "  ") == "error_reason must not be empty"


@pytest.mark.parametrize(("attributes", "error"), [
    ({"stage": {}}, "search attribute [stage] must be a string, number, boolean, string list or null"),
    ({"stage": ["a", 1]}, "search attribute [stage] list values must contain only strings"),
    ({"stage": float("nan")}, "search attribute [stage] must be a finite number"),
    ({"stage": 2**63}, "search attribute [stage] integer is outside the 64-bit range"),
    ({"my stage": "a"}, "a search attribute key (string) is not 1-64 URL-safe characters"),
    ({}, "search attributes must be a non-empty object"),
])
def test_a_search_attribute_that_no_type_can_hold(attributes: dict[str, Any], error: str) -> None:
    assert _refusal(lambda ctx, value: ctx.upsert_search_attributes(value), attributes) == error
