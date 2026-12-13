"""A Nexus call the Server would refuse raises in workflow code (sdk-python#517)."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import ServiceOperationsUnavailable, Worker, serializer, workflow
from durable_workflow.errors import NonDeterministicReplayError
from durable_workflow.workflow import (
    CompleteWorkflow,
    FailWorkflow,
    NexusServiceCall,
    StartTimer,
    WorkflowContext,
    commands_to_server_commands,
    replay,
)
from tests.test_nexus_durable_wait import DurableNexusCaller, _service_event
from tests.test_worker import compatible_cluster_info, mock_client  # noqa: F401

MESSAGE = "service_operations_unavailable: the connected runtime did not advertise start_service_operation support."


@workflow.defn(name="tests.nexus.gate.fallback")
class FallbackCaller:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        try:
            yield ctx.call_nexus_service("php-service", "greeter", "greet", ["world"])
        except ServiceOperationsUnavailable as error:
            yield ctx.start_timer(5)
            return error.reason
        return "called"


def _timer_events() -> list[dict[str, Any]]:
    timer = {"sequence": 1, "timer_id": "timer-1", "delay_seconds": 5}
    return [
        {"event_type": "TimerScheduled", "payload": timer},
        {"event_type": "TimerFired", "payload": timer},
    ]


class TestReplay:
    def test_unrecorded_call_raises_at_the_yield_and_fails_the_run(self) -> None:
        state = replay(DurableNexusCaller, [], [], workflow_id="caller", run_id="caller-run",
                       service_operations_supported=False)
        [command] = state.commands
        assert isinstance(command, FailWorkflow)
        assert command.exception_type == "ServiceOperationsUnavailable"
        assert command.message == MESSAGE
        assert command.non_retryable is True
        [wire] = commands_to_server_commands(state.commands, "q1")
        assert wire["type"] == "fail_workflow"
        assert wire["non_retryable"] is True

    def test_workflow_can_catch_the_refusal_and_take_another_path(self) -> None:
        state = replay(FallbackCaller, [], [], workflow_id="caller", run_id="caller-run",
                       service_operations_supported=False)
        [command] = state.commands
        assert isinstance(command, StartTimer)

    @pytest.mark.parametrize("tracking", [{}, {"allow_cancellation_scope_authoring": True}])
    def test_caught_refusal_keeps_no_sequence_on_cold_replay(self, tracking: dict[str, bool]) -> None:
        # With sequence tracking on, the timer must keep the sequence the Server gave it.
        state = replay(FallbackCaller, _timer_events(), [], workflow_id="caller", run_id="caller-run",
                       service_operations_supported=False, **tracking)
        [command] = state.commands
        assert isinstance(command, CompleteWorkflow)
        assert command.result == "service_operations_unavailable"

    def test_recorded_call_replays_without_the_command(self) -> None:
        started = _service_event("ServiceCallStarted", "started")
        completed = _service_event("ServiceCallCompleted", "completed", {"greeting": "hello"})
        state = replay(DurableNexusCaller, [started, completed], [], workflow_id="caller", run_id="caller-run",
                       service_operations_supported=False)
        [command] = state.commands
        assert isinstance(command, CompleteWorkflow)
        assert command.result == {"greeting": "hello"}

    def test_pending_recorded_call_waits_without_the_command(self) -> None:
        started = _service_event("ServiceCallStarted", "started")
        state = replay(DurableNexusCaller, [started], [], workflow_id="caller", run_id="caller-run",
                       service_operations_supported=False)
        assert state.commands == []

    def test_other_recorded_command_is_still_nondeterministic_when_supported(self) -> None:
        with pytest.raises(NonDeterministicReplayError):
            replay(DurableNexusCaller, _timer_events(), [], workflow_id="caller", run_id="caller-run")

    def test_offline_replay_default_authors_the_command(self) -> None:
        state = replay(DurableNexusCaller, [], [], workflow_id="caller", run_id="caller-run")
        [command] = state.commands
        assert isinstance(command, NexusServiceCall)


def _capabilities(commands: list[str] | None) -> dict[str, object]:
    info = compatible_cluster_info()
    worker_protocol = dict(info["worker_protocol"])  # type: ignore[call-overload]
    capabilities = dict(worker_protocol["server_capabilities"])
    if commands is None:
        capabilities.pop("supported_workflow_task_commands", None)
    else:
        capabilities["supported_workflow_task_commands"] = commands
    worker_protocol["server_capabilities"] = capabilities
    info["worker_protocol"] = worker_protocol
    # Cluster-info nexus is not the workflow-command contract.
    info["capabilities"] = {**dict(info.get("capabilities") or {}), "nexus": True}  # type: ignore[call-overload]
    return info


async def _first_task(client: AsyncMock, info: dict[str, object]) -> list[dict[str, Any]]:
    client.get_cluster_info = AsyncMock(return_value=info)
    worker = Worker(client, task_queue="q1", workflows=[DurableNexusCaller], activities=[])
    await worker._register()
    client.complete_workflow_task.reset_mock()
    client.fail_workflow_task.reset_mock()
    await worker._run_workflow_task({
        "task_id": "nexus-task",
        "workflow_id": "caller",
        "workflow_type": "tests.nexus.durable-wait",
        "run_id": "caller-run",
        "workflow_task_attempt": 1,
        "history_events": [],
        "arguments": serializer.encode([], codec="avro"),
        "payload_codec": "avro",
    })
    client.fail_workflow_task.assert_not_called()
    commands: list[dict[str, Any]] = client.complete_workflow_task.await_args.kwargs["commands"]
    return commands


class TestWorker:
    @pytest.mark.asyncio
    async def test_submits_when_the_server_lists_the_command(
        self, mock_client: AsyncMock,  # noqa: F811
    ) -> None:
        [command] = await _first_task(mock_client, _capabilities(["start_service_operation", "complete_workflow"]))
        assert command["type"] == "start_service_operation"

    @pytest.mark.parametrize("commands", [None, [], ["schedule_activity", "complete_workflow", "fail_workflow"]])
    @pytest.mark.asyncio
    async def test_fails_the_run_once_without_the_command(
        self, mock_client: AsyncMock, commands: list[str] | None,  # noqa: F811
    ) -> None:
        [command] = await _first_task(mock_client, _capabilities(commands))
        assert command["type"] == "fail_workflow"
        assert command["exception_type"] == "ServiceOperationsUnavailable"
        assert command["message"] == MESSAGE
        assert command["non_retryable"] is True
