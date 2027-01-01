"""Time limits and attempts that aren't written as an integer (durable-workflow/.github#879)."""

from __future__ import annotations

from datetime import timedelta
from decimal import Decimal
from fractions import Fraction
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest

from durable_workflow import Client, ScheduleAction, workflow
from durable_workflow.workflow import ActivityRetryPolicy, ChildWorkflowRetryPolicy

ACTIVITY = ("start_to_close_timeout", "schedule_to_start_timeout", "schedule_to_close_timeout", "heartbeat_timeout")
CHILD = ("execution_timeout_seconds", "run_timeout_seconds")


def sent(step: Any) -> dict[str, Any]:
    @workflow.defn(name="tests.whole-numbers")
    class Steps:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            yield from step(ctx)

    command: Any = workflow.replay(Steps, [], []).commands[0]
    if isinstance(command, workflow.FailWorkflow):
        raise ValueError(command.message)
    return dict(command.to_server_command("queue"))


def steps() -> dict[str, Any]:
    def activity(name: str) -> Any:
        return lambda value: lambda ctx: (yield ctx.schedule_activity("a", [], **{name: value}))

    def child(name: str) -> Any:
        return lambda value: lambda ctx: (yield ctx.start_child_workflow("c", [], **{name: value}))

    return {
        **{name: activity(name) for name in ACTIVITY}, **{name: child(name) for name in CHILD},
        "max_attempts": lambda value: lambda ctx: (
            yield ctx.schedule_activity("a", [], retry_policy={"max_attempts": value})),
        "backoff_seconds": lambda value: lambda ctx: (
            yield ctx.start_child_workflow("c", [], retry_policy={"max_attempts": 2, "backoff_seconds": [value]})),
        "wait_timeout_seconds": lambda value: lambda ctx: (
            yield ctx.call_nexus_service("e", "s", "o", [], wait_timeout_seconds=value)),
        "retention_seconds": lambda value: lambda ctx: (
            yield ctx.close_workflow_stream("out", retention_seconds=value)),
    }


def number(command: dict[str, Any], name: str) -> Any:
    if name in ("max_attempts", "backoff_seconds"):
        found = command["retry_policy"][name]
        return found[0] if name == "backoff_seconds" else found
    return command["workflow_stream"][name] if name == "retention_seconds" else command[name]


@pytest.mark.parametrize("name", steps())
@pytest.mark.parametrize("value", [60, 60.0, "60", " 60 "])
def test_a_whole_number_goes_out_as_an_integer(name: str, value: Any) -> None:
    # Server 3.76 took these, so a run that began with one of them has to go on.
    found = number(sent(steps()[name](value)), name)
    assert (found, type(found)) == (60, int)


@pytest.mark.parametrize("name", steps())
@pytest.mark.parametrize("value", [0.5, 1.5, float("inf"), "soon", "1.5", True, timedelta(seconds=60)])
def test_the_workflow_gets_an_error_that_names_the_option(name: str, value: Any) -> None:
    with pytest.raises(ValueError, match=f": {name} must be a whole number, not "):
        sent(steps()[name](value))


@pytest.mark.parametrize("name", steps())
def test_a_number_that_is_too_small_is_refused(name: str) -> None:
    with pytest.raises(ValueError, match=f": {name} must be >= "):
        sent(steps()[name](-1))


DURATIONS = {
    "start_timer": ("seconds", "delay_seconds", lambda ctx, value: ctx.start_timer(value)),
    "sleep": ("seconds", "delay_seconds", lambda ctx, value: ctx.sleep(value)),
    "wait_condition": ("timeout", "timeout_seconds", lambda ctx, value: ctx.wait_condition(
        lambda: False, key="paid", timeout=value)),
}


@pytest.mark.parametrize("method", DURATIONS)
@pytest.mark.parametrize(("value", "seconds"), [
    (60, 60), (60.0, 60), ("60", 60), (" 60 ", 60), (0.5, 1), (1.5, 2), (Decimal("1.5"), 2), (Fraction(3, 2), 2),
    (0, 0), (-0.5, 0), (-1, 0), (-(10**30), 0),
])
def test_a_duration_takes_any_number(method: str, value: Any, seconds: int) -> None:
    _, field, call = DURATIONS[method]
    found = sent(lambda ctx: (yield call(ctx, value)))[field]
    assert (found, type(found)) == (seconds, int)


@pytest.mark.parametrize("method", DURATIONS)
@pytest.mark.parametrize("value", [
    float("inf"), float("-inf"), float("nan"), "soon", "1.5", True, timedelta(seconds=60), Decimal("NaN"), 1j,
])
def test_a_duration_that_is_no_number_is_refused(method: str, value: Any) -> None:
    name, _, call = DURATIONS[method]
    with pytest.raises(ValueError, match=f"ctx.{method}.* was refused, .*: {name} must be a number of seconds, "):
        sent(lambda ctx: (yield call(ctx, value)))


@pytest.mark.parametrize("policy", [ActivityRetryPolicy, ChildWorkflowRetryPolicy])
def test_a_policy_is_checked_where_it_is_written(policy: Any) -> None:
    written = policy(max_attempts="3", initial_interval_seconds="2", maximum_interval_seconds=5.0)
    assert repr(written.to_dict()["max_attempts"]) == "3"
    assert repr(policy(max_attempts=2.0).to_dict()["max_attempts"]) == "2"
    assert written.to_dict()["backoff_seconds"] == [2, 4]
    for name, value in [
        ("max_attempts", 1.5), ("max_attempts", 0), ("max_attempts", "many"), ("max_attempts", timedelta(seconds=3)),
        ("initial_interval_seconds", -1), ("initial_interval_seconds", timedelta(seconds=1)),
        ("maximum_interval_seconds", "soon"), ("backoff_coefficient", 0.5),
        ("backoff_seconds", [timedelta(seconds=1)]), ("backoff_seconds", ["soon"]),
    ]:
        with pytest.raises(ValueError, match=f"^{name} must be "):
            policy(**{name: value})


def test_a_policy_keeps_what_it_took_before() -> None:
    waits: Any = [2, 1.5, "3", " 4 ", -1]
    policy = ActivityRetryPolicy(max_attempts=6, backoff_seconds=waits)
    assert policy.to_dict()["backoff_seconds"] == [2, 1, 3, 4, 0]
    assert ActivityRetryPolicy(initial_interval_seconds=0.5).to_dict()["backoff_seconds"] == [1, 1]


async def test_a_client_sends_an_integer() -> None:
    client = Client("http://server")
    assert ScheduleAction("t", execution_timeout_seconds=60.0).to_dict()["execution_timeout_seconds"] == 60  # type: ignore[arg-type]
    with patch.object(client, "_request", new_callable=AsyncMock) as request:
        request.return_value = {"workflow_id": "w", "run_id": "r", "workflow_type": "t"}
        limits: Any = {"execution_timeout_seconds": 60.0, "run_timeout_seconds": "30"}
        await client.start_workflow(workflow_type="t", task_queue="q", workflow_id="w", **limits)
        body = next(call.kwargs["json"] for call in request.await_args_list if "workflow_type" in call.kwargs["json"])
        assert repr([body[name] for name in limits]) == "[60, 30]"
        request.reset_mock()
        with pytest.raises(ValueError, match="^run_timeout_seconds must be a whole number, not 1.5"):
            wrong: Any = 1.5
            await client.start_workflow(workflow_type="t", task_queue="q", workflow_id="w", run_timeout_seconds=wrong)
        assert not any(call.args[0] == "POST" for call in request.await_args_list)
