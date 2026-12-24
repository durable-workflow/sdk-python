"""How a cancelled run says that its cleanup failed (server#2195)."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import ActivityFailure, Client, workflow
from durable_workflow.client import WorkflowExecution, WorkflowHandle, WorkflowRun
from durable_workflow.errors import SagaCompensationFailed, WorkflowCancelled
from durable_workflow.testing import WorkflowEnvironment
from durable_workflow.workflow import WorkflowContext

REFUND = {"type": "CardRefused", "message": "no funds", "activity_type": "refund", "sequence": 2}


def cancelled(body: Callable[[WorkflowContext], Any]) -> WorkflowCancelled:
    @workflow.defn(name="cancelled")
    class Cancelled:
        def run(self, ctx: WorkflowContext) -> Any:
            return (yield from body(ctx))

    def refuse(*args: Any) -> None:
        raise ActivityFailure("CardRefused", "no funds", non_retryable=True)

    env = WorkflowEnvironment()
    env.register_activity("refund", refuse)
    env.cancel()
    with pytest.raises(WorkflowCancelled) as caught:
        env.execute_workflow(Cancelled)
    return caught.value


def again(ctx: WorkflowContext) -> Any:
    try:
        yield ctx.start_timer(60)
    except WorkflowCancelled:
        yield ctx.start_timer(1)
        raise


def in_other_words(ctx: WorkflowContext) -> Any:
    try:
        yield ctx.start_timer(60)
    except WorkflowCancelled as error:
        raise WorkflowCancelled("the order was withdrawn") from error


def failed_refund(ctx: WorkflowContext) -> Any:
    try:
        yield ctx.start_timer(60)
    except WorkflowCancelled:
        yield ctx.schedule_activity("refund", [])


def own_error(ctx: WorkflowContext) -> Any:
    try:
        yield ctx.start_timer(60)
    except WorkflowCancelled as error:
        raise ValueError("no stock") from error


def own_cancellation(ctx: WorkflowContext) -> Any:
    try:
        yield ctx.start_timer(60)
    except WorkflowCancelled:
        raise WorkflowCancelled("in doubt")  # noqa: B904


def failed_saga(ctx: WorkflowContext) -> Any:
    saga = workflow.Saga(ctx)
    saga.add_compensation("refund", [])
    try:
        yield ctx.start_timer(60)
    except WorkflowCancelled as error:
        yield from saga.compensate(error)


@pytest.mark.parametrize("body", [again, in_other_words])
def test_a_cleanup_that_ends_with_the_cancellation_went_well(body: Callable[[WorkflowContext], Any]) -> None:
    assert cancelled(body).cleanup_failure is None


@pytest.mark.parametrize(("body", "failure", "message"), [
    (failed_refund, "CardRefused", "no funds"),
    (own_error, "ValueError", "no stock"),
    (own_cancellation, "WorkflowCancelled", "in doubt"),
    (failed_saga, SagaCompensationFailed.__name__,
     "saga compensation 'refund' failed: no funds (after WorkflowCancelled: workflow cancellation was requested)"),
])
def test_every_other_error_is_a_failed_cleanup(
    body: Callable[[WorkflowContext], Any], failure: str, message: str,
) -> None:
    error = cancelled(body)
    assert error.cleanup_failure is not None and error.cleanup_failure["type"] == failure
    assert message in error.cleanup_failure["message"]
    assert str(error) == f"workflow was cancelled (the cleanup failed: {failure}: {error.cleanup_failure['message']})"


def test_the_cancellation_of_a_scope_counts_only_if_the_run_was_cancelled() -> None:
    class InAScope:
        def run(self, ctx: WorkflowContext) -> Any:
            def body() -> Any:
                yield ctx.start_timer(10)

            yield from ctx.cancellation_scope(body)

    value = json.loads((Path(__file__).parent / "fixtures" / "run-inherited-scope-delivery.json").read_text())
    [failure] = workflow.replay(
        InAScope, value["history"][:value["history_ranges"]["scope_delivered"]], [], payload_codec="avro",
        workflow_id=value["task"]["workflow_id"], run_id=value["task"]["run_id"], prepare_local_activities=True,
    ).commands
    assert isinstance(failure, workflow.FailWorkflow)
    assert (failure.exception_type, failure.interruption) == ("CancellationScopeCancelled", "cancellation")

    ctx = WorkflowContext(run_id="run")
    delivered = ctx._delivered_cancellation("cancelled", request_id="request", context=None)
    assert ctx._workflow_failure(delivered, cancelled=False).interruption is None


@pytest.mark.parametrize(("payload", "text", "failure"), [
    ({"reason": "withdrawn", "cancellation_cleanup": {"outcome": "failed", "failure": REFUND}},
     "withdrawn (the cleanup failed: CardRefused: no funds)", REFUND),
    ({"cancellation_cleanup": {"outcome": "failed", "failure": {"type": None, "message": "no funds"}}},
     "workflow was cancelled (the cleanup failed: no funds)", {"type": None, "message": "no funds"}),
    ({"reason": "withdrawn", "cancellation_cleanup": {"outcome": "failed"}},
     "withdrawn (the cleanup failed: no error was recorded)", {}),
    ({"reason": "withdrawn", "cancellation_cleanup": {"outcome": "completed"}}, "withdrawn", None),
    ({"reason": None, "closed_reason": "invented", "cancellation_cleanup": {"outcome": "invented", "failure": 7}},
     "workflow was cancelled", None),
    ({"cancellation_cleanup": "invented"}, "workflow was cancelled", None),
])
async def test_a_client_gets_the_error_of_the_cleanup(
    payload: dict[str, Any], text: str, failure: dict[str, Any] | None,
) -> None:
    async with Client("https://unused.example") as client:
        client._describe_workflow_execution = AsyncMock(return_value=WorkflowExecution(  # type: ignore[method-assign]
            workflow_id="order", run_id="run", workflow_type="order", status="cancelled",
        ))
        client.get_history = AsyncMock(  # type: ignore[method-assign]
            return_value={"events": [{"event_type": "WorkflowCancelled", "payload": payload}]},
        )
        handle = WorkflowHandle(client, workflow_id="order", run_id="run", workflow_type="order")
        with pytest.raises(WorkflowCancelled) as caught:
            await client.get_result(handle, timeout=0)
    assert (str(caught.value), caught.value.cleanup_failure) == (text, failure)


def test_a_run_description_has_the_error_of_the_cleanup() -> None:
    run = WorkflowRun.from_dict({"closed_reason": "cleanup_failed", "cleanup_failure": REFUND})
    assert (run.closed_reason, run.cleanup_failure) == ("cleanup_failed", REFUND)
    assert WorkflowRun.from_dict({"closed_reason": "invented"}).cleanup_failure is None
