"""A parent names its child workflow with ``workflow_id`` (sdk-python#600)."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import Worker, serializer, workflow
from durable_workflow.errors import NonDeterministicReplayError
from durable_workflow.workflow import (
    CompleteWorkflow,
    StartChildWorkflow,
    WorkflowContext,
    commands_to_server_commands,
    replay,
)
from tests.test_worker import compatible_cluster_info, mock_client  # noqa: F401


def named(child_id: str | None, *, parallel: bool = False) -> type:
    class NamedChildWorkflow:
        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            child = ctx.start_child_workflow("child", ["argument"], workflow_id=child_id)
            if parallel:
                return (yield [child, ctx.start_child_workflow("child", [], workflow_id="second.child")])
            return (yield child)

    return NamedChildWorkflow


def scheduled(requested_child_id: object = None, *, sequence: int = 1) -> dict[str, Any]:
    payload: dict[str, Any] = {"sequence": sequence, "child_workflow_type": "child"}
    if requested_child_id is not None:
        payload["requested_child_id"] = requested_child_id
    return {"event_type": "ChildWorkflowScheduled", "payload": payload}


def completed(*, sequence: int = 1) -> dict[str, Any]:
    return {"event_type": "ChildRunCompleted", "payload": {
        "sequence": sequence, "child_workflow_type": "child", "result": serializer.envelope("shipped"),
    }}


def test_the_id_is_sent_only_when_set_by_both_encoders() -> None:
    child = StartChildWorkflow("child", ["argument"], workflow_id="order-42:shipment_1.a-b")
    assert child.to_server_command("queue")["workflow_id"] == "order-42:shipment_1.a-b"
    assert commands_to_server_commands([child], "queue")[0]["workflow_id"] == "order-42:shipment_1.a-b"
    unnamed = StartChildWorkflow("child")
    assert "workflow_id" not in unnamed.to_server_command("queue")
    assert "workflow_id" not in commands_to_server_commands([unnamed], "queue")[0]
    assert WorkflowContext().start_child_workflow("child", workflow_id="a").workflow_id == "a"


@pytest.mark.parametrize("value", ["", ".", "..", "a" * 129, "order 42", "order/42", "émile", 42, b"order"])
def test_invalid_ids_are_refused_before_scheduling(value: Any) -> None:
    with pytest.raises(ValueError, match="child workflow_id"):
        StartChildWorkflow("child", workflow_id=value)
    with pytest.raises(ValueError, match="child workflow_id"):
        WorkflowContext().start_child_workflow("child", workflow_id=value)


def test_the_longest_id_is_accepted() -> None:
    assert StartChildWorkflow("child", workflow_id="a" * 128).workflow_id == "a" * 128


def test_the_positional_constructor_is_preserved() -> None:
    child = StartChildWorkflow("child", ["argument"], "queue", "request_cancel", None, 60, 30)
    assert child.workflow_id is None


def test_replay_accepts_the_recorded_id_and_a_server_assigned_one() -> None:
    assert replay(named("order-42-shipment"), [scheduled("order-42-shipment"), completed()], []).commands == [
        CompleteWorkflow("shipped"),
    ]
    assert replay(named(None), [scheduled(), completed()], []).commands == [CompleteWorkflow("shipped")]
    parallel = replay(named("first.child", parallel=True), [
        scheduled("first.child"), scheduled("second.child", sequence=2),
        completed(), completed(sequence=2),
    ], [])
    assert parallel.commands == [CompleteWorkflow(["shipped", "shipped"])]


@pytest.mark.parametrize(
    ("recorded", "current", "detail"),
    [
        ("order-42-shipment", "order-43-shipment", "recorded 'order-42-shipment', but current workflow requested "
         "'order-43-shipment'"),
        ("order-42-shipment", None, "requested a Server-assigned ID"),
        (None, "order-42-shipment", "recorded a Server-assigned ID"),
    ],
)
def test_replay_refuses_a_changed_id(recorded: str | None, current: str | None, detail: str) -> None:
    history = [scheduled(recorded), completed()]
    with pytest.raises(NonDeterministicReplayError, match="child_workflow_id_changed") as refused:
        replay(named(current), history, [])
    assert detail in str(refused.value)
    assert refused.value.workflow_sequence == 1


def test_replay_refuses_a_changed_id_inside_a_parallel_group() -> None:
    history = [scheduled("first.child"), scheduled("renamed.child", sequence=2)]
    with pytest.raises(NonDeterministicReplayError, match="child_workflow_id_changed") as refused:
        replay(named("first.child", parallel=True), history, [])
    assert refused.value.workflow_sequence == 2


@pytest.mark.parametrize("value", ["", 42, ["order"]])
def test_a_malformed_recorded_id_is_refused(value: object) -> None:
    with pytest.raises(NonDeterministicReplayError, match="invalid_child_workflow_id_history"):
        replay(named("order"), [scheduled(value), completed()], [])


@workflow.defn(name="tests.child-workflow-id.parent")
class ParentWorkflow:
    def run(self, ctx: WorkflowContext, child_id: str | None):  # type: ignore[no-untyped-def]
        return (yield ctx.start_child_workflow("child", [], workflow_id=child_id))


def _capabilities(**overrides: Any) -> dict[str, object]:
    info = compatible_cluster_info()
    worker_protocol = dict(info["worker_protocol"])  # type: ignore[call-overload]
    capabilities = dict(worker_protocol["server_capabilities"])
    capabilities.pop("child_workflow_explicit_id", None)
    capabilities.update(overrides)
    worker_protocol["server_capabilities"] = capabilities
    info["worker_protocol"] = worker_protocol
    return info


async def _run_first_task(client: AsyncMock, info: dict[str, object], child_id: str | None) -> None:
    client.get_cluster_info = AsyncMock(return_value=info)
    worker = Worker(client, task_queue="q1", workflows=[ParentWorkflow], activities=[])
    await worker._register()
    client.complete_workflow_task.reset_mock()
    client.fail_workflow_task.reset_mock()
    await worker._run_workflow_task({
        "task_id": "child-task",
        "workflow_type": "tests.child-workflow-id.parent",
        "run_id": "parent-run",
        "workflow_task_attempt": 1,
        "history_events": [],
        "arguments": serializer.encode([child_id], codec="avro"),
        "payload_codec": "avro",
    })


class TestCapabilityGate:
    @pytest.mark.parametrize("advertised", [True, {"supported": True}])
    @pytest.mark.asyncio
    async def test_submits_the_id_when_the_server_advertises_it(
        self, mock_client: AsyncMock, advertised: object,  # noqa: F811
    ) -> None:
        await _run_first_task(mock_client, _capabilities(child_workflow_explicit_id=advertised), "order-42")
        mock_client.fail_workflow_task.assert_not_called()
        [command] = mock_client.complete_workflow_task.await_args.kwargs["commands"]
        assert command["type"] == "start_child_workflow"
        assert command["workflow_id"] == "order-42"

    @pytest.mark.parametrize("overrides", [{}, {"child_workflow_explicit_id": False},
                                           {"child_workflow_explicit_id": {"supported": False}}])
    @pytest.mark.asyncio
    async def test_refuses_before_submitting_without_the_capability(
        self, mock_client: AsyncMock, overrides: dict[str, Any],  # noqa: F811
    ) -> None:
        await _run_first_task(mock_client, _capabilities(**overrides), "order-42")
        mock_client.complete_workflow_task.assert_not_called()
        kwargs = mock_client.fail_workflow_task.await_args.kwargs
        assert kwargs["message"].startswith("child_workflow_explicit_id_unavailable:")
        assert kwargs["failure_type"] == "RuntimeCapabilityUnsupported"

    @pytest.mark.asyncio
    async def test_a_server_assigned_child_needs_no_capability(
        self, mock_client: AsyncMock,  # noqa: F811
    ) -> None:
        await _run_first_task(mock_client, _capabilities(), None)
        mock_client.fail_workflow_task.assert_not_called()
        [command] = mock_client.complete_workflow_task.await_args.kwargs["commands"]
        assert "workflow_id" not in command
