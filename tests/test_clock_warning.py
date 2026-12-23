"""A worker warns about workflow code that reads the clock or makes an ID (sdk-python#684)."""

from __future__ import annotations

import warnings
from datetime import timedelta
from pathlib import Path

import pytest

from durable_workflow import Client, NonDeterministicCallWarning, Worker, _clock_warning
from durable_workflow.testing import WorkflowEnvironment
from tests import clock_workflows
from tests.clock_workflows import ClockWorkflow, OtherClocksWorkflow, RightWorkflow, StartWorkflow, charge


@pytest.fixture(autouse=True)
def _forget() -> None:
    _clock_warning._checked.clear()


def _worker(*workflows: type) -> Worker:
    return Worker(Client("http://127.0.0.1:9"), task_queue="q", workflows=list(workflows), activities=[charge])


def test_each_call_is_named_once_with_its_line() -> None:
    source = Path(clock_workflows.__file__)
    expected = [
        (line, *text.split("# expected: ")[1].split(" > "))
        for line, text in enumerate(source.read_text().splitlines(), 1) if "# expected: " in text
    ]
    with pytest.warns(NonDeterministicCallWarning) as caught:
        _worker(ClockWorkflow)
        _worker(ClockWorkflow)
    assert [(warning.filename, warning.lineno) for warning in caught] == [(str(source), line) for line, *_ in expected]
    for warning, (_, call, instead) in zip(caught, expected, strict=True):
        assert str(warning.message) == (
            f"workflow 'tests.clock' calls {call}, which returns another value on every replay. "
            f"Use {instead} instead, or call it in an activity."
        )


def test_now_is_named_once_per_workflow() -> None:
    source = Path(clock_workflows.__file__).read_text().splitlines()
    line = source.index("    return ctx.now()") + 1
    with pytest.warns(FutureWarning) as caught:
        _worker(StartWorkflow)
        _worker(StartWorkflow)
    assert [(warning.filename, warning.lineno, str(warning.message)) for warning in caught] == [(
        clock_workflows.__file__, line,
        "workflow 'tests.clock.start' calls ctx.now(), which returns the time the run started, not the current time. "
        "Use ctx.start_time for the start, or ctx.replay_now() for the current time.",
    )]


def test_now_of_another_object_is_silent() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        _worker(OtherClocksWorkflow)


def test_now_is_still_the_start_of_the_run() -> None:
    environment = WorkflowEnvironment()
    with pytest.warns(FutureWarning):
        environment.register_workflow(StartWorkflow)
    assert environment.execute_workflow(StartWorkflow) == timedelta(0)


def test_the_test_environment_warns() -> None:
    with pytest.warns(NonDeterministicCallWarning, match="uuid4"):
        WorkflowEnvironment().register_workflow(ClockWorkflow)


def test_recorded_values_activities_and_the_sdk_are_silent() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        _worker(RightWorkflow)


def test_a_workflow_without_source_is_silent() -> None:
    namespace: dict[str, object] = {"__name__": "generated"}
    exec("import time\nclass Generated:\n    def run(self, ctx):\n        return time.time(), ctx.now()\n", namespace)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        _clock_warning.check(namespace["Generated"])  # type: ignore[arg-type]
