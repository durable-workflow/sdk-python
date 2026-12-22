"""A forgotten ``yield`` fails the task and names the call (sdk-python 2.58.0)."""
from __future__ import annotations

from typing import Any

import pytest

from durable_workflow import serializer, workflow
from durable_workflow._unyielded import StepNeverYielded
from durable_workflow.workflow import CompleteWorkflow, ScheduleActivity, StartTimer, WorkflowContext, replay

ENCODED = serializer.encode("hello", codec="avro")
STARTED: list[dict[str, Any]] = [{"event_type": "WorkflowStarted", "payload": {}}]
TIMER_RUNS = [
    *STARTED,
    {"event_type": "TimerScheduled", "payload": {"sequence": 1, "timer_id": "t1", "delay_seconds": 5}},
]
TIMER_FIRED = [*TIMER_RUNS, {"event_type": "TimerFired", "payload": {"sequence": 1, "timer_id": "t1"}}]


def _workflow(run: Any) -> type:
    return workflow.defn(name=f"unyielded.{run.__name__}")(type("Flow", (), {"run": run}))


def dropped(self: Any, ctx: WorkflowContext) -> Any:
    ctx.schedule_activity("greet", ["Ada"])
    yield ctx.sleep(5)
    return "done"


def dropped_at_the_end(self: Any, ctx: WorkflowContext) -> Any:
    yield ctx.sleep(5)
    ctx.start_child_workflow("invoice", [])
    return "done"


def dropped_before_an_error(self: Any, ctx: WorkflowContext) -> Any:
    yield ctx.sleep(5)
    ctx.sleep(3)
    raise ValueError("the result is missing")


def returned(self: Any, ctx: WorkflowContext) -> Any:
    yield ctx.sleep(5)
    return ctx.schedule_activity("greet", ["Ada"])


def returned_inside(self: Any, ctx: WorkflowContext) -> Any:
    yield ctx.sleep(5)
    greeting = ctx.schedule_activity("greet", ["Ada"])
    return {"greetings": [greeting]}


def passed_on(self: Any, ctx: WorkflowContext) -> Any:
    yield ctx.sleep(5)
    price = ctx.schedule_activity("price", [])
    yield ctx.schedule_activity("charge", [{"price": price}])


def passed_on_in_a_group(self: Any, ctx: WorkflowContext) -> Any:
    yield ctx.sleep(5)
    price = ctx.schedule_activity("price", [])
    yield [ctx.schedule_activity("charge", [price]), ctx.schedule_activity("mail", [])]


def patched_condition(self: Any, ctx: WorkflowContext) -> Any:
    yield ctx.sleep(5)
    if ctx.patched("new-price"):
        return "new"
    return "old"


def caught_condition(self: Any, ctx: WorkflowContext) -> Any:
    yield ctx.sleep(5)
    try:
        return "in time" if ctx.wait_condition(lambda: False, timeout=5) else "late"
    except Exception:
        return "caught"


FORGOTTEN = [
    (dropped, STARTED, "ctx.schedule_activity('greet') was never yielded"),
    (dropped_at_the_end, TIMER_FIRED, "ctx.start_child_workflow('invoice') was never yielded"),
    (dropped_before_an_error, TIMER_FIRED, "ctx.sleep(...) was never yielded"),
    (returned, TIMER_FIRED, "ctx.schedule_activity('greet') was never yielded"),
    (returned_inside, TIMER_FIRED, "ctx.schedule_activity('greet') was never yielded"),
    (passed_on, TIMER_FIRED, "ctx.schedule_activity('price') was never yielded"),
    (passed_on_in_a_group, TIMER_FIRED, "ctx.schedule_activity('price') was never yielded"),
    (patched_condition, TIMER_FIRED, "ctx.patched('new-price') was never yielded"),
    (caught_condition, TIMER_FIRED, "ctx.wait_condition(...) was never yielded"),
]


@pytest.mark.parametrize(("run", "history", "text"), FORGOTTEN, ids=[run.__name__ for run, _, _ in FORGOTTEN])
def test_the_task_fails_with_the_call_and_its_line(run: Any, history: list[dict[str, Any]], text: str) -> None:
    with pytest.raises(StepNeverYielded) as raised:
        replay(_workflow(run), history, [])
    message = str(raised.value)
    assert message.startswith(text)
    lines = range(run.__code__.co_firstlineno, run.__code__.co_firstlineno + 8)
    assert any(f"{__file__}:{line}. Write `yield ctx." in message for line in lines)


@pytest.mark.parametrize("run", [dropped])
def test_a_run_that_already_passed_the_call_goes_on(run: Any) -> None:
    assert replay(_workflow(run), TIMER_RUNS, []).commands == []
    assert replay(_workflow(run), TIMER_FIRED, []).commands == [CompleteWorkflow(result="done")]


def dropped_before_a_selection(self: Any, ctx: WorkflowContext) -> Any:
    ctx.schedule_activity("greet", ["Ada"])
    yield ctx.select({"short": ctx.sleep(5), "long": ctx.sleep(50)})


def test_a_run_that_waits_in_a_selection_goes_on() -> None:
    flow = _workflow(dropped_before_a_selection)
    group = {"parallel_group_id": "g", "parallel_group_kind": "timer", "parallel_group_base_sequence": 1,
             "parallel_group_size": 2}
    history = [*STARTED, *(
        {"event_type": "TimerScheduled", "payload": {
            "sequence": index + 1, "timer_id": f"t{index}", "delay_seconds": seconds,
            **group, "parallel_group_index": index, "parallel_group_path": [{**group, "parallel_group_index": index}],
        }} for index, seconds in enumerate((5, 50))
    )]
    assert len(replay(flow, history, []).commands) in (0, 2)  # the open members, as before


def passed_patch(self: Any, ctx: WorkflowContext) -> Any:
    if ctx.patched("new-price"):
        yield ctx.sleep(5)
        return "new"
    return "old"


def test_a_run_that_already_took_the_branch_keeps_it() -> None:
    assert replay(_workflow(passed_patch), TIMER_FIRED, []).commands == [CompleteWorkflow(result="new")]


def corrected(self: Any, ctx: WorkflowContext) -> Any:
    if (yield ctx.patched("greet-with-yield")):
        yield ctx.schedule_activity("greet", ["Ada"])
    else:
        ctx.schedule_activity("greet", ["Ada"])
    yield ctx.sleep(5)
    return "done"


def test_the_corrected_line_behind_a_patch_serves_both() -> None:
    assert replay(_workflow(corrected), TIMER_FIRED, []).commands == [CompleteWorkflow(result="done")]
    assert isinstance(replay(_workflow(corrected), STARTED, []).commands[-1], ScheduleActivity)


def test_gather_names_the_list() -> None:
    with pytest.raises(TypeError, match=r"yield \[a, b\]"):
        {ScheduleActivity("greet", [])}


def test_a_closed_run_replays_as_before() -> None:
    closed = [*TIMER_FIRED, {"event_type": "WorkflowCompleted", "payload": {}}]
    assert replay(_workflow(dropped_at_the_end), closed, []).commands == [CompleteWorkflow(result="done")]


def kept(self: Any, ctx: WorkflowContext) -> Any:
    first, fallback = ctx.schedule_activity("greet", ["Ada"]), ctx.schedule_activity("wave", [])
    unused = [ctx.sleep(1) for _ in range(2)]
    assert fallback and unused
    yield first


def test_a_step_that_the_code_keeps_is_not_an_error() -> None:
    (command,) = replay(_workflow(kept), STARTED, []).commands
    assert isinstance(command, ScheduleActivity)
    assert command.activity_type == "greet"


def delegated(self: Any, ctx: WorkflowContext) -> Any:
    def pause() -> Any:
        yield ctx.sleep(5)

    yield from pause()


def test_a_step_in_a_helper_is_yielded() -> None:
    (command,) = replay(_workflow(delegated), STARTED, []).commands
    assert isinstance(command, StartTimer)
