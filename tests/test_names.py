"""What no Server can record is refused at the workflow's own line, with the option's name (.github#989)."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from durable_workflow import WorkflowStreamAppendItem, workflow
from durable_workflow._names import REMOVED
from durable_workflow.workflow import FailWorkflow, StartTimer, WorkflowContext, replay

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


def _refusal(step: Step, value: Any, history: list[dict[str, Any]] | None = None) -> str:
    [command] = replay(_workflow(step, value), [STARTED, *(history or [])], []).commands
    assert isinstance(command, FailWorkflow), command
    assert command.exception_type == "ValueError"
    return command.message


def _accepted(step: Step, value: Any) -> bool:
    commands = replay(_workflow(step, value), [STARTED], []).commands
    return not any(isinstance(command, FailWorkflow) for command in commands)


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


@pytest.mark.parametrize(("name", "kind", "payload"), [
    ("activity", "ActivityScheduled", {"activity_type": "x"}),
    ("child", "ChildWorkflowScheduled", {"child_workflow_type": "x"}),
    ("condition", "ConditionWaitOpened", {"condition_key": "x"}),
    ("patch", "VersionMarkerRecorded", {"change_id": "x", "version": 1, "min_supported": -1, "max_supported": 1}),
])
def test_a_run_that_stood_still_with_such_a_name_fails(name: str, kind: str, payload: dict[str, Any]) -> None:
    recorded = {"event_type": kind, "payload": {"sequence": 1, **payload}}
    assert "must not begin or end with a space" in _refusal(AROUND[name][1], " x ", [recorded])


def test_a_workflow_that_catches_the_error_takes_the_same_way_again() -> None:
    @workflow.defn(name="catches")
    class Catches:
        def run(self, ctx: WorkflowContext) -> Any:
            try:
                yield ctx.schedule_activity(" charge ", [])
            except ValueError as error:
                yield ctx.start_timer(5)
                return str(error)

    [timer] = replay(Catches, [STARTED], []).commands
    assert timer == StartTimer(5)
    fired = [{"event_type": kind, "payload": {"sequence": 1, "delay_seconds": 5}}
             for kind in ("TimerScheduled", "TimerFired")]
    [done] = replay(Catches, [STARTED, *fired], []).commands
    assert done.result == "activity_type must not begin or end with a space: ' charge '"  # type: ignore[union-attr]


def test_a_local_activity_keeps_leaving_ordinary_spaces_out() -> None:
    assert workflow.RecordLocalActivity(" charge\n", []).activity_type == "charge"
    with pytest.raises(ValueError, match="activity_type must not begin or end with a space"):
        workflow.RecordLocalActivity("charge\u200b", [])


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
