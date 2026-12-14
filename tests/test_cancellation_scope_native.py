"""Native cancellation scopes v1: discovery, authoring and refusals (sdk-python#545)."""

from __future__ import annotations

from copy import deepcopy
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import (
    CancellationScope,
    CancellationScopeCancelled,
    CancellationScopeNotSupported,
    Replayer,
    workflow,
)
from durable_workflow._cancellation_scope import CAPABILITY_V1, read_capability
from durable_workflow.client import Client
from durable_workflow.errors import NonDeterministicReplayError, WorkflowCancelled
from durable_workflow.worker import Worker
from durable_workflow.workflow import LocalActivityExecutionAborted

ADVERTISED: dict[str, Any] = {
    "supported": True,
    "version": 1,
    "minimum_protocol_version": "1.20",
    "worker_capability": "cooperative_cancellation",
    "request_command": "request_scope_cancellation",
    "routes": ["open", "checkpoint", "prepare", "deliver"],
    "member_kinds": ["activity", "timer", "child_workflow"],
    "refused_member_kinds": ["signal_wait", "condition_wait", "local_activity"],
    "activity_cancellation_policies": ["try_cancel", "wait_cancellation_completed"],
    "child_cancellation_policies": ["try_cancel", "wait_cancellation_completed", "abandon"],
    "child_request_context": "durable-workflow.cancellation-context/v1",
    "competing_roots": "conflict_recorded",
}


def capabilities(**change: Any) -> dict[str, Any]:
    block = {**deepcopy(ADVERTISED), **change}
    return {"cancellation_scopes": block, "supported_workflow_task_commands": ["request_scope_cancellation"]}


def event(kind: str, payload: dict[str, Any], index: int) -> dict[str, Any]:
    return {"id": f"event-{index}", "sequence": index, "namespace": "tenant", "event_type": kind, "payload": payload}


def started() -> dict[str, Any]:
    return event("WorkflowStarted", {}, 1)


def opening(sequence: int = 1, scope_id: str = "scope-one", index: int = 2) -> dict[str, Any]:
    return event("CancellationScopeOpened", {
        "schema": "durable-workflow.cancellation-scope/v1", "workflow_run_id": "run-one", "sequence": sequence,
        "scope_id": scope_id, "parent_scope_id": "root", "shield_parent": False,
    }, index)


def requested(sequence: int, scope_id: str = "scope-one", index: int = 3) -> dict[str, Any]:
    return event("ScopeCancellationRequested", {
        "schema": "durable-workflow.scope-cancellation-request/v1", "workflow_run_id": "run-one",
        "sequence": sequence, "scope_id": scope_id, "request_outcome": "accepted", "request_id": "request-one",
        "reason": "stop", "cleanup_timeout_seconds": 30,
    }, index)


def native(cls: type, history: list[dict[str, Any]]) -> workflow.ReplayOutcome:
    return workflow.replay(
        cls, history, [], run_id="run-one", payload_codec="avro", allow_cancellation_scope_authoring=True,
        allow_cancellation_scope_delivery=True, cancellation_scope_capability=CAPABILITY_V1,
    )


def test_reads_only_a_complete_version_one_capability() -> None:
    capability = read_capability(capabilities())
    assert capability == CAPABILITY_V1
    assert read_capability({}) is None
    assert read_capability(None) is None
    for change in ({"supported": False}, {"version": 2}, {"version": True}, {"minimum_protocol_version": "1.21"},
                   {"worker_capability": "other"}, {"request_command": "other"}, {"routes": ["open"]},
                   {"member_kinds": "activity"}, {"child_cancellation_policies": None}):
        assert read_capability(capabilities(**change)) is None, change
    refused = capabilities()
    refused["supported_workflow_task_commands"] = ["start_timer"]
    assert read_capability(refused) is None
    narrower = read_capability(capabilities(member_kinds=["timer"]))
    assert narrower is not None and narrower.member_kinds == frozenset({"timer"})


@pytest.mark.parametrize("server", [capabilities(), {}])
async def test_worker_enables_scopes_only_from_discovery(
    server: dict[str, Any], monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", "1.20")
    monkeypatch.setattr("durable_workflow.worker._validate_server_compatibility", lambda info: None)
    client = AsyncMock(spec=Client)
    client.get_cluster_info.return_value = {
        "version": "3.58.0", "worker_protocol": {"version": "1.20", "server_capabilities": {
            "cooperative_cancellation": True, **server,
        }},
    }
    worker = Worker(client, task_queue="queue", worker_id="worker", capabilities=["cooperative_cancellation"])
    client.register_worker.side_effect = RuntimeError("stop after discovery")
    with pytest.raises(RuntimeError, match="stop after discovery"):
        await worker._register()
    enabled = bool(server)
    assert worker._allow_cancellation_scope_authoring is enabled
    assert worker._allow_cancellation_scope_delivery is enabled
    assert (worker._cancellation_scope_capability is not None) is enabled


def test_request_command_validates_its_fields_and_encodes_only_given_ones() -> None:
    scope = CancellationScope("scope-one", "root", False)
    assert scope.cancel().to_server_command("queue") == {
        "type": "request_scope_cancellation", "scope_id": "scope-one",
    }
    assert scope.cancel("stop", cleanup_timeout_seconds=60).to_server_command("queue") == {
        "type": "request_scope_cancellation", "scope_id": "scope-one", "reason": "stop",
        "cleanup_timeout_seconds": 60,
    }
    for reason, timeout in (("x" * 1001, None), (1, None), (None, 0), (None, 3601), (None, True), (None, 1.5)):
        with pytest.raises(ValueError):
            scope.cancel(reason, cleanup_timeout_seconds=timeout)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        CancellationScope("root", "root", False).cancel()


class RequestProbe:
    def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
        def body(scope: CancellationScope):  # type: ignore[no-untyped-def]
            yield scope.cancel("stop")
            try:
                yield ctx.start_timer(60)
            except CancellationScopeCancelled as error:
                return error.scope_id
            return "not cancelled"
        return (yield from ctx.cancellation_scope(body))


def test_request_is_authored_without_raising_and_matches_its_recorded_sequence() -> None:
    outcome = native(RequestProbe, [started(), opening()])
    wire = workflow.commands_to_server_commands(outcome.commands, "queue", size_warning=None)
    assert [command["type"] for command in wire] == ["request_scope_cancellation", "start_timer"]
    assert wire[0] == {"type": "request_scope_cancellation", "scope_id": "scope-one", "reason": "stop"}
    assert "cancellation_scope_id" not in wire[0]
    assert wire[1]["cancellation_scope_id"] == "scope-one"
    replayed = native(RequestProbe, [started(), opening(), requested(2)])
    assert [type(command).__name__ for command in replayed.commands] == ["StartTimer"]


def test_request_for_a_different_scope_is_nondeterministic() -> None:
    with pytest.raises(NonDeterministicReplayError, match="cancellation_scope_request_changed"):
        native(RequestProbe, [started(), opening(), requested(2, scope_id="scope-other")])


def test_request_at_another_sequence_is_nondeterministic() -> None:
    with pytest.raises(NonDeterministicReplayError):
        native(RequestProbe, [started(), opening(), event("TimerScheduled", {
            "sequence": 2, "delay_seconds": 60, "cancellation_scope_id": "scope-one",
        }, 3)])


def test_body_without_a_parameter_still_runs() -> None:
    class Probe:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            return (yield from ctx.cancellation_scope(lambda: "plain body"))

    assert native(Probe, [started(), opening()]).commands[0].result == "plain body"


def test_scopes_are_refused_in_workflow_code_without_discovery() -> None:
    class Probe:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            try:
                yield from ctx.cancellation_scope(lambda: ctx.start_timer(1))
            except CancellationScopeNotSupported as error:
                return error.reason
            return "opened"

    outcome = workflow.replay(Probe, [started()], [], run_id="run-one", payload_codec="avro")
    assert outcome.commands[0].result == "cancellation_scope_execution_not_supported"


@pytest.mark.parametrize("factory,reason", [
    (lambda ctx: ctx.wait_condition(lambda: False, key="never"), "cancellation_scope_member_not_supported"),
    (lambda ctx: ctx.local_activity("local", []), "cancellation_scope_member_not_supported"),
    (lambda ctx: ctx.schedule_activity("remote", [], cancellation_policy="abandon", schedule_to_close_timeout=60),
     "cancellation_scope_activity_abandon_not_supported"),
    (lambda ctx: [ctx.start_timer(1), ctx.wait_condition(lambda: False, key="never")],
     "cancellation_scope_member_not_supported"),
])
def test_unsupported_members_are_refused_at_their_call(factory: Any, reason: str) -> None:
    class Probe:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            def body():  # type: ignore[no-untyped-def]
                try:
                    yield factory(ctx)
                except CancellationScopeNotSupported as error:
                    return error.reason
                return "admitted"
            return (yield from ctx.cancellation_scope(body))

    outcome = native(Probe, [started(), opening()])
    assert outcome.commands == [workflow.CompleteWorkflow(result=reason)]


def test_supported_members_and_policies_are_admitted_and_root_calls_are_unchanged() -> None:
    class Probe:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            def body():  # type: ignore[no-untyped-def]
                yield [
                    ctx.schedule_activity("remote", [], cancellation_policy="wait_cancellation_completed"),
                    ctx.start_timer(1),
                    ctx.start_child_workflow("child", cancellation_policy="abandon"),
                ]
            yield from ctx.cancellation_scope(body)

    outcome = native(Probe, [started(), opening()])
    wire = workflow.commands_to_server_commands(outcome.commands, "queue", size_warning=None)
    assert [command["type"] for command in wire] == ["schedule_activity", "start_timer", "start_child_workflow"]
    assert {command["cancellation_scope_id"] for command in wire} == {"scope-one"}

    class Root:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            yield ctx.wait_condition(lambda: True, key="ready")
            yield ctx.schedule_activity("remote", [], cancellation_policy="abandon", schedule_to_close_timeout=60)

    root = native(Root, [started()])
    assert [type(command).__name__ for command in root.commands] == ["ScheduleActivity"]


def test_a_policy_the_server_does_not_list_is_refused() -> None:
    from durable_workflow._cancellation_scope import CancellationScopeCapability

    class Probe:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            def body():  # type: ignore[no-untyped-def]
                try:
                    yield ctx.start_child_workflow("child", cancellation_policy="abandon")
                except CancellationScopeNotSupported as error:
                    return error.reason
            return (yield from ctx.cancellation_scope(body))

    narrower = CancellationScopeCapability(
        CAPABILITY_V1.member_kinds, CAPABILITY_V1.activity_cancellation_policies, frozenset({"try_cancel"}),
    )
    outcome = workflow.replay(
        Probe, [started(), opening()], [], run_id="run-one", payload_codec="avro",
        allow_cancellation_scope_authoring=True, allow_cancellation_scope_delivery=True,
        cancellation_scope_capability=narrower,
    )
    assert outcome.commands[0].result == "cancellation_scope_policy_not_supported"


def test_scope_cancellation_is_a_workflow_cancellation_with_its_scope() -> None:
    error = CancellationScopeCancelled("scope cancellation was requested")
    assert isinstance(error, WorkflowCancelled)
    assert error.scope_id is None


def test_replayer_refuses_scope_history_unless_asked() -> None:
    @workflow.defn(name="tests.native-scope-replayer")
    class Probe:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            return (yield from ctx.cancellation_scope(lambda: "body"))

    history = [started(), opening()]
    replayer = Replayer(workflows=[Probe])
    with pytest.raises(LocalActivityExecutionAborted, match="cancellation_scope_execution_not_supported"):
        replayer.replay(deepcopy(history), [], workflow_type="tests.native-scope-replayer", run_id="run-one",
                        payload_codec="avro")
    replayed = replayer.replay(deepcopy(history), [], workflow_type="tests.native-scope-replayer", run_id="run-one",
                               payload_codec="avro", cancellation_scopes=True)
    assert replayed.commands[0].result == "body"


def test_a_selection_joins_a_scoped_child_with_a_root_condition_made_before_the_scope() -> None:
    class Probe:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            released = ctx.wait_condition(lambda: False, key="release")

            def body():  # type: ignore[no-untyped-def]
                yield ctx.select({
                    "release": released, "child": ctx.start_child_workflow("child", cancellation_policy="try_cancel"),
                })
            yield from ctx.cancellation_scope(body)

    outcome = native(Probe, [started(), opening()])
    wire = workflow.commands_to_server_commands(outcome.commands, "queue", size_warning=None)
    scopes = {command["type"]: command.get("cancellation_scope_id") for command in wire}
    assert scopes["start_child_workflow"] == "scope-one"
    assert scopes["open_condition_wait"] is None
