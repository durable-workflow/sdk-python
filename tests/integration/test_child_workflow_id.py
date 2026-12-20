"""A parent names its child workflow through an installed Server (sdk-python#600).

Needs a Server that advertises ``child_workflow_explicit_id`` (native Server)
and skips otherwise.
"""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import pytest

from durable_workflow import Client, Replayer, Worker, workflow
from durable_workflow.errors import NonDeterministicReplayError
from durable_workflow.workflow import CompleteWorkflow, WorkflowContext
from tests.worker_observation import stop_and_drain


@workflow.defn(name="tests.child-workflow-id.child")
class ShipmentWorkflow:
    def run(self, ctx: WorkflowContext, attempt: int):  # type: ignore[no-untyped-def]
        if attempt == 0:
            # The child keeps its workflow ID across continue-as-new.
            return ctx.continue_as_new(1)
        return "shipped"


@workflow.defn(name="tests.child-workflow-id.parent")
class NamingParentWorkflow:
    def run(self, ctx: WorkflowContext, queue: str, child_ids: list[str]):  # type: ignore[no-untyped-def]
        children = [
            ctx.start_child_workflow("tests.child-workflow-id.child", [0], task_queue=queue, workflow_id=child_id)
            for child_id in child_ids
        ]
        if len(children) == 1:
            return [(yield children[0])]
        return (yield children)


@workflow.defn(name="tests.child-workflow-id.parent")
class RenamingParentWorkflow:
    """The same workflow type with a changed child ID, for the replay refusal."""

    def run(self, ctx: WorkflowContext, queue: str, child_ids: list[str]):  # type: ignore[no-untyped-def]
        return [(yield ctx.start_child_workflow(
            "tests.child-workflow-id.child", [0], task_queue=queue, workflow_id=f"{child_ids[0]}-changed",
        ))]


WORKFLOWS = [ShipmentWorkflow, NamingParentWorkflow]


async def _advertised(client: Client) -> bool:
    info = await client.get_cluster_info()
    protocol = info.get("worker_protocol") if isinstance(info, dict) else None
    capabilities = protocol.get("server_capabilities") if isinstance(protocol, dict) else None
    return isinstance(capabilities, dict) and capabilities.get("child_workflow_explicit_id") is True


async def _events(client: Client, workflow_id: str, run_id: str) -> list[dict[str, Any]]:
    return [event async for event in client.iter_history(workflow_id, run_id)]


def _of_type(events: list[dict[str, Any]], event_type: str) -> list[dict[str, Any]]:
    return [event for event in events if event.get("event_type") == event_type]


async def test_a_parent_names_its_children_and_replay_checks_the_recorded_id(
    server_url: str, server_token: str,
) -> None:
    queue = f"child-id-{uuid.uuid4().hex[:10]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        if not await _advertised(client):
            pytest.skip("Server does not advertise child_workflow_explicit_id")
        worker = Worker(client, task_queue=queue, workflows=WORKFLOWS, worker_id=f"{queue}-worker",
                        poll_timeout=1.0, shutdown_timeout=5.0)
        runner = asyncio.create_task(worker.run())
        try:
            single_id = f"{queue}:order-42.shipment_1"
            single = await client.start_workflow(
                workflow_type="tests.child-workflow-id.parent", task_queue=queue,
                workflow_id=f"{queue}-single", input=[queue, [single_id]],
            )
            assert await single.result(timeout=60.0, poll_interval=0.1) == ["shipped"]
            child = await client.get_workflow_handle(single_id).describe()
            assert (child.status or "").lower() == "completed"
            assert child.workflow_type == "tests.child-workflow-id.child"

            group_ids = [f"{queue}-first", f"{queue}-second"]
            group = await client.start_workflow(
                workflow_type="tests.child-workflow-id.parent", task_queue=queue,
                workflow_id=f"{queue}-group", input=[queue, group_ids],
            )
            assert await group.result(timeout=60.0, poll_interval=0.1) == ["shipped", "shipped"]
            for group_id in group_ids:
                described = await client.get_workflow_handle(group_id).describe()
                assert (described.status or "").lower() == "completed"

            # An ID that already names a closed workflow: the Server refuses
            # the whole completion with child_workflow_id_unavailable and keeps
            # the task, so nothing is recorded and the parent stays running.
            taken = await client.start_workflow(
                workflow_type="tests.child-workflow-id.parent", task_queue=queue,
                workflow_id=f"{queue}-taken", input=[queue, [group_ids[0]]],
            )
            await asyncio.sleep(5.0)
            assert not runner.done()
            assert ((await taken.describe()).status or "").lower() in {"pending", "running"}
            assert taken.run_id is not None
            taken_events = await _events(client, taken.workflow_id, taken.run_id)
            assert not _of_type(taken_events, "ChildWorkflowScheduled")
            assert not _of_type(taken_events, "ChildRunStarted")
            await taken.terminate(reason="test cleanup")
        finally:
            await stop_and_drain([worker], [runner])

        assert single.run_id is not None and group.run_id is not None
        single_events = await _events(client, single.workflow_id, single.run_id)
        [scheduled] = _of_type(single_events, "ChildWorkflowScheduled")
        assert scheduled["payload"]["requested_child_id"] == single_id
        # The child's continue-as-new records a second ChildRunStarted under the same ID.
        started = _of_type(single_events, "ChildRunStarted")
        assert started and {event["payload"]["child_workflow_instance_id"] for event in started} == {single_id}
        group_events = await _events(client, group.workflow_id, group.run_id)
        assert [event["payload"]["requested_child_id"]
                for event in _of_type(group_events, "ChildWorkflowScheduled")] == group_ids

        # Cold replay of each export submits nothing new; a changed ID is refused.
        for handle, result in ((single, ["shipped"]), (group, ["shipped", "shipped"])):
            export = await client.export_history(handle.workflow_id, handle.run_id)
            offline = Replayer(workflows=[NamingParentWorkflow]).replay(export)
            assert offline.commands == [CompleteWorkflow(result)]
        export = await client.export_history(single.workflow_id, single.run_id)
        with pytest.raises(NonDeterministicReplayError, match="child_workflow_id_changed"):
            Replayer(workflows=[RenamingParentWorkflow]).replay(export)
