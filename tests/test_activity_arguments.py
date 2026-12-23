"""An activity called with the wrong number of arguments fails for good."""
from __future__ import annotations

import functools
from collections.abc import Callable
from typing import Any

import pytest

from durable_workflow import workflow
from durable_workflow._activity_lease import _ThreadRun
from durable_workflow._failure_reporting import classify_activity_failure, require_matching_arguments
from durable_workflow.errors import ActivityFailed, NonRetryableError
from durable_workflow.testing import WorkflowEnvironment


def charge(order: str, amount: int = 1) -> str:
    return f"{order}: {amount}"


def with_database(fn: Callable[..., Any]) -> Callable[..., Any]:
    @functools.wraps(fn)
    def call(*arguments: Any) -> Any:
        return fn("database", *arguments)
    return call


@pytest.mark.parametrize(("arguments", "text"), [
    ([], "activity 'charge' was called with 0 arguments: missing a required argument: 'order'"),
    (["o-1", 2, 3], "activity 'charge' was called with 3 arguments: too many positional arguments"),
])
def test_the_failure_names_the_call_and_is_not_retried(arguments: list[Any], text: str) -> None:
    with pytest.raises(NonRetryableError) as raised:
        require_matching_arguments("charge", charge, arguments)
    assert str(raised.value) == text
    with pytest.raises(NonRetryableError):  # as the worker's thread runs it
        require_matching_arguments("charge", _ThreadRun("task").wrap(charge), arguments)
    assert classify_activity_failure(raised.value).non_retryable


def test_a_call_that_can_work_is_left_alone() -> None:
    for fn, arguments in (
        (charge, ["o-1"]), (charge, ["o-1", 2]), (with_database(lambda database, order: order), ["o-1"]), (max, [1, 2]),
        (_ThreadRun("task").wrap(charge), ["o-1"]),
    ):
        require_matching_arguments("charge", fn, arguments)


def test_the_test_environment_calls_it_once() -> None:
    @workflow.defn(name="tests.activity-arguments")
    class Order:
        def run(self, ctx: Any) -> Any:
            try:
                yield ctx.schedule_activity("charge", [])
            except ActivityFailed as failure:
                return str(failure)

    environment = WorkflowEnvironment()
    environment.register_activity("charge", charge)
    assert "was called with 0 arguments" in environment.execute_workflow(Order)
    assert [call.attempt_count for call in environment.mock_calls] == [1]
