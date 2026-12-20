"""Starts reserve timeout-cleanup time with ``timeout_cleanup_seconds`` (sdk-python#599).

The client checks native Server's rule before a request, sends the field only
when set, and raises :class:`TimeoutCleanupNotSupported` for Native's 422
``timeout_cleanup_not_supported``. A child carries its own allowance on the
``start_child_workflow`` command.
"""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from durable_workflow import (
    Client,
    PayloadProtection,
    PreparedPayloadCommand,
    ServerError,
    SignalWithStartFailed,
    TimeoutCleanupNotSupported,
)
from durable_workflow.errors import InvalidArgument, _raise_for_status
from durable_workflow.sync import Client as SyncClient
from durable_workflow.workflow import StartChildWorkflow, WorkflowContext, commands_to_server_commands, replay

REFUSAL = {
    "reason": "timeout_cleanup_not_supported",
    "task_queue": "orders",
    "message": "No live worker on task queue [orders] advertises timeout cleanup.",
}


class Server:
    """Answers the start with ``answer`` and records the bodies it was sent."""

    def __init__(self, status: int = 201, answer: dict[str, Any] | None = None) -> None:
        self.status = status
        self.answer = answer or {"workflow_id": "wf", "workflow_type": "example", "run_id": "run"}
        self.bodies: list[dict[str, Any]] = []

    async def __call__(self, _http: httpx.AsyncClient, method: str, path: str, **kwargs: Any) -> httpx.Response:
        sent = httpx.Request(method, _http.base_url.copy_with(path=path))
        if path == "/api/cluster/info":
            return httpx.Response(200, request=sent, json={"capabilities": {"signal_with_start": True}})
        assert method == "POST"
        assert path in ("/api/workflows", "/api/workflows/wf/signal-with-start/wake")
        self.bodies.append(kwargs["json"])
        return httpx.Response(self.status, request=sent, json=self.answer)


def serve(monkeypatch: pytest.MonkeyPatch, server: Server) -> Server:
    async def request(http: httpx.AsyncClient, method: str, path: str, **kwargs: Any) -> httpx.Response:
        return await server(http, method, path, **kwargs)

    monkeypatch.setattr(httpx.AsyncClient, "request", request)
    return server


def protection(operation: str) -> PayloadProtection | None:
    if operation != "prepared":
        return None
    pytest.importorskip("nacl.bindings")
    return PayloadProtection({"test": bytes(range(32))}, active_key_id="test")


async def start(client: Client, operation: str, **options: Any) -> None:
    if operation == "start":
        await client.start_workflow(workflow_type="example", task_queue="q", workflow_id="wf", **options)
    elif operation == "atomic":
        await client.signal_with_start("wf", "wake", workflow_type="example", task_queue="q", **options)
    else:
        prepared = await client.prepare_signal_with_start(
            "wf", "wake", workflow_type="example", task_queue="q", **options,
        )
        await client.send_prepared_command(PreparedPayloadCommand.from_dict(prepared.to_dict()))


@pytest.mark.parametrize("operation", ["start", "atomic", "prepared"])
async def test_the_allowance_is_sent_only_when_set(monkeypatch: pytest.MonkeyPatch, operation: str) -> None:
    server = serve(monkeypatch, Server())
    async with Client("https://server.test", payload_protection=protection(operation)) as client:
        await start(client, operation, execution_timeout_seconds=600, run_timeout_seconds=300,
                    timeout_cleanup_seconds=60)
        await start(client, operation, execution_timeout_seconds=600)
    first, second = server.bodies
    assert first["timeout_cleanup_seconds"] == 60
    assert first["execution_timeout_seconds"] == 600
    assert "timeout_cleanup_seconds" not in second


def test_the_sync_client_sends_the_allowance(monkeypatch: pytest.MonkeyPatch) -> None:
    server = serve(monkeypatch, Server())
    with SyncClient("https://server.test") as client:
        client.start_workflow(workflow_type="example", task_queue="q", workflow_id="wf",
                              run_timeout_seconds=120, timeout_cleanup_seconds=30)
        client.signal_with_start("wf", "wake", workflow_type="example", task_queue="q",
                                 run_timeout_seconds=120, timeout_cleanup_seconds=30)
    assert [body["timeout_cleanup_seconds"] for body in server.bodies] == [30, 30]


LOCAL_REFUSALS = [
    pytest.param({"timeout_cleanup_seconds": 0, "execution_timeout_seconds": 600}, "from 1 to 86400", id="zero"),
    pytest.param({"timeout_cleanup_seconds": 86_401, "execution_timeout_seconds": 200_000}, "from 1 to 86400",
                 id="over-a-day"),
    pytest.param({"timeout_cleanup_seconds": True, "execution_timeout_seconds": 600}, "from 1 to 86400",
                 id="bool"),
    pytest.param({"timeout_cleanup_seconds": 1.5, "execution_timeout_seconds": 600}, "from 1 to 86400",
                 id="fraction"),
    pytest.param({"timeout_cleanup_seconds": 60}, "needs an execution or run timeout", id="no-timeout"),
    pytest.param({"timeout_cleanup_seconds": 60, "execution_timeout_seconds": 60}, "execution timeout",
                 id="as-long-as-execution"),
    pytest.param({"timeout_cleanup_seconds": 60, "execution_timeout_seconds": 600, "run_timeout_seconds": 30},
                 "run timeout", id="longer-than-run"),
]


@pytest.mark.parametrize("operation", ["start", "atomic", "prepared"])
@pytest.mark.parametrize(("options", "message"), LOCAL_REFUSALS)
async def test_an_allowance_native_would_refuse_is_refused_before_a_request(
    monkeypatch: pytest.MonkeyPatch, operation: str, options: dict[str, Any], message: str,
) -> None:
    server = serve(monkeypatch, Server())
    async with Client("https://server.test", payload_protection=protection(operation)) as client:
        with pytest.raises(ValueError, match=message):
            await start(client, operation, **options)
    assert server.bodies == []


async def test_the_longest_allowance_is_accepted(monkeypatch: pytest.MonkeyPatch) -> None:
    server = serve(monkeypatch, Server())
    async with Client("https://server.test") as client:
        await start(client, "start", execution_timeout_seconds=86_401, timeout_cleanup_seconds=86_400)
    assert server.bodies[0]["timeout_cleanup_seconds"] == 86_400


@pytest.mark.parametrize("operation", ["start", "atomic", "prepared"])
async def test_natives_refusal_is_typed_and_names_the_queue(
    monkeypatch: pytest.MonkeyPatch, operation: str,
) -> None:
    serve(monkeypatch, Server(422, REFUSAL))
    async with Client("https://server.test", payload_protection=protection(operation)) as client:
        with pytest.raises(TimeoutCleanupNotSupported) as raised:
            await start(client, operation, execution_timeout_seconds=600, timeout_cleanup_seconds=60)
    error = raised.value
    assert error.task_queue == "orders"
    assert error.status == 422
    assert error.reason() == "timeout_cleanup_not_supported"
    assert error.message == REFUSAL["message"]
    assert "orders" in str(error) and "nothing was started" in str(error)
    assert isinstance(error, ServerError)
    assert not isinstance(error, SignalWithStartFailed)


@pytest.mark.parametrize("operation", ["start", "atomic", "prepared"])
async def test_a_refusal_without_a_queue_names_the_requested_one(
    monkeypatch: pytest.MonkeyPatch, operation: str,
) -> None:
    serve(monkeypatch, Server(422, {"reason": "timeout_cleanup_not_supported",
                                    "control_plane": {"operation": "signal_with_start"}}))
    async with Client("https://server.test", payload_protection=protection(operation)) as client:
        with pytest.raises(TimeoutCleanupNotSupported) as raised:
            await start(client, operation, execution_timeout_seconds=600, timeout_cleanup_seconds=60)
    assert raised.value.task_queue == "q"
    assert "'q'" in str(raised.value)


def test_other_refusals_keep_their_types() -> None:
    with pytest.raises(InvalidArgument):
        _raise_for_status(422, {"reason": "validation_failed", "message": "bad"})
    with pytest.raises(SignalWithStartFailed):
        _raise_for_status(422, {"reason": "task_queue_conflict",
                                "control_plane": {"operation": "signal_with_start"}})
    with pytest.raises(ServerError) as other_status:
        _raise_for_status(409, {"reason": "timeout_cleanup_not_supported"})
    assert not isinstance(other_status.value, TimeoutCleanupNotSupported)


def test_a_child_carries_its_own_allowance_by_both_encoders() -> None:
    child = StartChildWorkflow("child", execution_timeout_seconds=300, timeout_cleanup_seconds=30)
    assert child.to_server_command("queue")["timeout_cleanup_seconds"] == 30
    assert commands_to_server_commands([child], "queue")[0]["timeout_cleanup_seconds"] == 30
    plain = StartChildWorkflow("child", execution_timeout_seconds=300)
    assert "timeout_cleanup_seconds" not in plain.to_server_command("queue")
    assert "timeout_cleanup_seconds" not in commands_to_server_commands([plain], "queue")[0]
    authored = WorkflowContext().start_child_workflow("child", run_timeout_seconds=60, timeout_cleanup_seconds=5)
    assert authored.timeout_cleanup_seconds == 5


@pytest.mark.parametrize(("options", "message"), LOCAL_REFUSALS)
def test_a_child_allowance_native_would_refuse_is_refused_at_the_call(
    options: dict[str, Any], message: str,
) -> None:
    with pytest.raises(ValueError, match=f"child timeout_cleanup_seconds.*{message}"):
        WorkflowContext().start_child_workflow("child", **options)


def test_the_child_allowance_is_not_compared_on_replay() -> None:
    class Parent:
        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            return (yield ctx.start_child_workflow("child", execution_timeout_seconds=300,
                                                   timeout_cleanup_seconds=30))

    history = [
        {"event_type": "ChildWorkflowScheduled", "payload": {"sequence": 1, "child_workflow_type": "child"}},
        {"event_type": "ChildRunCompleted", "payload": {"sequence": 1, "child_workflow_type": "child"}},
    ]
    outcome = replay(Parent, history, [])
    assert [type(command).__name__ for command in outcome.commands] == ["CompleteWorkflow"]
