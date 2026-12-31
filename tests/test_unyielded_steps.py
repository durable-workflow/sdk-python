"""A forgotten ``yield`` fails the task and names the call (sdk-python 2.58.0)."""
from __future__ import annotations

from typing import Any

import pytest

from durable_workflow import WorkflowStreamAppendItem, serializer, workflow
from durable_workflow._unyielded import StepNeverYielded
from durable_workflow.errors import WorkflowCancelled
from durable_workflow.workflow import (
    CompleteWorkflow,
    ContinueAsNew,
    FailWorkflow,
    ScheduleActivity,
    StartTimer,
    WorkflowContext,
    replay,
)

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


def dropped_stream_append(self: Any, ctx: WorkflowContext) -> Any:
    ctx.append_workflow_stream("output", [WorkflowStreamAppendItem(payload="a line")])
    yield ctx.sleep(5)


def dropped_stream_close(self: Any, ctx: WorkflowContext) -> Any:
    ctx.close_workflow_stream("output")
    yield ctx.sleep(5)


def dropped_stream_error(self: Any, ctx: WorkflowContext) -> Any:
    ctx.error_workflow_stream("output", "it fails")
    yield ctx.sleep(5)


def assigned_and_never_read(self: Any, ctx: WorkflowContext) -> Any:
    yield ctx.sleep(5)
    total = ctx.schedule_activity("sum", [1, 2])  # noqa: F841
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
    (dropped_stream_append, STARTED, "ctx.append_workflow_stream('output') was never yielded"),
    (dropped_stream_close, STARTED, "ctx.close_workflow_stream('output') was never yielded"),
    (dropped_stream_error, STARTED, "ctx.error_workflow_stream('output') was never yielded"),
    (assigned_and_never_read, TIMER_FIRED, "ctx.schedule_activity('sum') was never yielded"),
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


def no_yield(self: Any, ctx: WorkflowContext) -> Any:
    ctx.schedule_activity("greet", ["Ada"])
    return "done"


def no_yield_returned(self: Any, ctx: WorkflowContext) -> Any:
    return ctx.schedule_activity("greet", ["Ada"])


def no_yield_kept(self: Any, ctx: WorkflowContext) -> Any:
    greeting = ctx.schedule_activity("greet", ["Ada"])
    return f"{greeting}!"


def no_yield_read(self: Any, ctx: WorkflowContext) -> Any:
    greeting: Any = ctx.schedule_activity("greet", ["Ada"])
    return greeting["text"]


def no_yield_in_a_helper(self: Any, ctx: WorkflowContext) -> Any:
    return [_greeting(ctx)]


def _greeting(ctx: WorkflowContext) -> Any:
    return ctx.schedule_activity("greet", ["Ada"])


WITHOUT_YIELD = [no_yield, no_yield_returned, no_yield_kept, no_yield_read, no_yield_in_a_helper]


@pytest.mark.parametrize("run", WITHOUT_YIELD)
def test_a_run_without_any_yield_names_its_step(run: Any) -> None:
    with pytest.raises(StepNeverYielded) as raised:
        replay(_workflow(run), STARTED, [])
    code = (_greeting if run is no_yield_in_a_helper else run).__code__
    line = code.co_firstlineno + 1
    assert str(raised.value).split(". The workflow also raised")[0] == (
        f"ctx.schedule_activity('greet') was never yielded, at {__file__}:{line}. "
        "Write `yield ctx.schedule_activity('greet', ...)`: without `yield` the step doesn't run"
    )


@pytest.mark.parametrize("run", [no_yield, no_yield_kept])
def test_a_run_that_finished_without_its_step_replays_as_before(run: Any) -> None:
    closed = [*STARTED, {"event_type": "WorkflowCompleted", "payload": {}}]
    (command,) = replay(_workflow(run), closed, []).commands
    assert isinstance(command, CompleteWorkflow)


def test_a_workflow_that_needs_no_step_is_valid() -> None:
    def nothing(self: Any, ctx: WorkflowContext) -> Any:
        return ctx.workflow_id or "done"

    def again(self: Any, ctx: WorkflowContext) -> Any:
        return ctx.continue_as_new("Ada")

    def wrapped(self: Any, ctx: WorkflowContext) -> Any:
        pause = ctx.sleep(5)

        def steps() -> Any:
            yield pause

        return steps()

    assert replay(_workflow(nothing), STARTED, []).commands == [CompleteWorkflow(result="done")]
    assert isinstance(replay(_workflow(again), STARTED, []).commands[0], ContinueAsNew)
    assert isinstance(replay(_workflow(wrapped), STARTED, []).commands[0], StartTimer)


def test_a_failure_without_a_step_is_a_failure() -> None:
    def refuses(self: Any, ctx: WorkflowContext) -> Any:
        raise ValueError("no order")

    assert isinstance(replay(_workflow(refuses), STARTED, []).commands[0], FailWorkflow)


def test_a_variable_that_something_reads_is_not_dropped() -> None:
    def loops(self: Any, ctx: WorkflowContext) -> Any:
        first = ctx.schedule_activity("greet", ["Ada"])
        read_by_a_function = ctx.schedule_activity("wave", [])
        yield (lambda: read_by_a_function)()
        yield first

    (command,) = replay(_workflow(loops), STARTED, []).commands
    assert isinstance(command, ScheduleActivity) and command.activity_type == "wave"


def test_the_error_also_says_what_the_workflow_raised() -> None:
    def without_yield(self: Any, ctx: WorkflowContext) -> Any:
        receipt = ctx.schedule_activity("charge", [])
        return receipt["id"]

    with pytest.raises(StepNeverYielded, match=r"The workflow also raised: ValueError: the result is missing$"):
        replay(_workflow(dropped_before_an_error), TIMER_FIRED, [])
    with pytest.raises(StepNeverYielded, match=r"^ctx.schedule_activity\('charge'\).*also raised: TypeError: "):
        replay(_workflow(without_yield), STARTED, [])
    with pytest.raises(StepNeverYielded) as plain:
        replay(_workflow(dropped), STARTED, [])
    assert str(plain.value).endswith("the step doesn't run")


def subscript(ctx: WorkflowContext) -> Any:
    receipt = ctx.schedule_activity("charge", [])
    ctx.schedule_activity("greet", ["Ada"]).activity_type  # noqa: B018 -- a later step of the same kind
    return receipt["id"]  # type: ignore[index]


def attribute(ctx: WorkflowContext) -> Any:
    receipt: Any = ctx.schedule_activity("charge", [])
    return receipt.total


def add(ctx: WorkflowContext) -> Any:
    return ctx.schedule_activity("charge", []) + 1  # type: ignore[operator]


def iterate(ctx: WorkflowContext) -> Any:
    return [item for item in ctx.schedule_activity("charge", [])]  # type: ignore[attr-defined]


@pytest.mark.parametrize("use", [subscript, attribute, add, iterate])
def test_a_step_that_is_used_as_its_result_was_never_yielded(use: Any) -> None:
    def run(self: Any, ctx: WorkflowContext) -> Any:
        yield ctx.sleep(5)
        return use(ctx)

    with pytest.raises(StepNeverYielded, match=r"^ctx.schedule_activity\('charge'\) was never.*ScheduleActivity"):
        replay(_workflow(run), TIMER_FIRED, [])
    failed = [*TIMER_FIRED, {"event_type": "WorkflowFailed", "payload": {"message": "the error of an older release"}}]
    assert isinstance(replay(_workflow(run), failed, []).commands[0], FailWorkflow)


def test_other_errors_stay_the_workflows_own() -> None:
    def leaves_a_step_out(self: Any, ctx: WorkflowContext) -> Any:
        receipt = ctx.schedule_activity("charge", [])
        yield ctx.sleep(5)
        if not getattr(self, "orders", None):
            raise TypeError("no 'order'")
        yield receipt

    def cancelled(self: Any, ctx: WorkflowContext) -> Any:
        yield ctx.sleep(5)
        ctx.schedule_activity("charge", [])
        raise WorkflowCancelled("stop")

    for run, error in [(leaves_a_step_out, "TypeError"), (cancelled, "WorkflowCancelled")]:
        (command,) = replay(_workflow(run), TIMER_FIRED, []).commands
        assert isinstance(command, FailWorkflow) and command.exception_type == error
