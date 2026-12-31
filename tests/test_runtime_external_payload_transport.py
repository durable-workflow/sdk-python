from __future__ import annotations

import asyncio
import gc
import hashlib
import json
import logging
import weakref
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

import durable_workflow.client as client_module
from durable_workflow import PayloadProtection, PreparedPayloadCommand, Replayer, Worker, activity, serializer, workflow
from durable_workflow._payload_protection import ProtectionContext
from durable_workflow.client import Client
from durable_workflow.errors import (
    ExternalPayloadError,
    ExternalPayloadExpired,
    ExternalPayloadIntegrityMismatch,
    ExternalPayloadNotFound,
    ExternalPayloadOversized,
    ExternalPayloadUnauthorized,
    ExternalPayloadUnavailable,
    ExternalPayloadUnsupported,
    RuntimeCapabilityUnsupported,
    ServerError,
)
from durable_workflow.external_storage import (
    RUNTIME_EXTERNAL_PAYLOAD_REFERENCE_SCHEMA,
    ExternalPayloadCache,
)
from durable_workflow.retry_policy import TransportRetryPolicy
from durable_workflow.workflow import (
    CompleteWorkflow,
    LocalActivityExecutionAborted,
    WorkflowContext,
    commands_to_server_commands,
)
from tests.fake_server import activity_claim, lifecycle_answer, server_time


@workflow.defn(name="runtime-payload-replay")
class RuntimePayloadReplayWorkflow:
    def run(self, ctx: WorkflowContext, value: str):  # type: ignore[no-untyped-def]
        return value


class FakeRuntimePayloadServer:
    def __init__(self, *, threshold_bytes: int = 1, max_payload_bytes: int = 1024 * 1024) -> None:
        self.threshold_bytes = threshold_bytes
        self.max_payload_bytes = max_payload_bytes
        self.payloads: dict[str, bytes] = {}
        self.references: dict[str, dict[str, Any]] = {}
        self.requests: list[tuple[str, str, Any]] = []
        self.fetch_count = 0
        self.upload_count = 0
        self.responses: dict[tuple[str, str], object] = {}
        self.fetch_error: tuple[int, str, bool] | None = None
        self.fetch_bytes: bytes | None = None

    def cluster_info(self) -> dict[str, Any]:
        return {
            "namespace": {
                "name": "billing",
                "external_payload_storage": {
                    "schema": RUNTIME_EXTERNAL_PAYLOAD_REFERENCE_SCHEMA,
                    "configured": True,
                    "enabled": True,
                    "status": "available",
                    "threshold_bytes": self.threshold_bytes,
                    "provider_details_exposed": False,
                    "transport": {
                        "schema": "durable-workflow.v2.runtime-external-payload-transport.v1",
                        "version": 1,
                        "reference_schema": RUNTIME_EXTERNAL_PAYLOAD_REFERENCE_SCHEMA,
                        "mode": "authenticated_namespace_runtime",
                        "upload": {
                            "method": "POST",
                            "path": "/api/external-payloads/v1",
                        },
                        "fetch": {
                            "method": "GET",
                            "path_template": "/api/external-payloads/v1/{referenceId}",
                        },
                        "limits": {
                            "max_payload_bytes": self.max_payload_bytes,
                            "request_timeout_seconds": 5,
                        },
                    },
                },
            },
            "worker_protocol": {
                "server_capabilities": {
                    "runtime_external_payload_transport": True,
                    "query_tasks": True,
                },
            },
            "control_plane": {
                "request_contract": {
                    "operations": {
                        "update": {
                            "fields": {
                                "wait_for": {
                                    "canonical_values": ["accepted", "completed"],
                                },
                            },
                        },
                    },
                },
            },
        }

    def seed(self, blob: str) -> dict[str, Any]:
        data = blob.encode("utf-8")
        sha256 = hashlib.sha256(data).hexdigest()
        reference_id = f"ep_{len(self.references) + 1:026d}"
        reference = {
            "schema": RUNTIME_EXTERNAL_PAYLOAD_REFERENCE_SCHEMA,
            "reference_id": reference_id,
            "codec": "avro",
            "size_bytes": len(data),
            "sha256": sha256,
        }
        self.payloads[reference_id] = data
        self.references[reference_id] = reference
        return reference

    def handler(self, request: httpx.Request) -> httpx.Response:
        method = request.method
        path = request.url.path
        if path == "/api/cluster/info":
            return httpx.Response(200, json=self.cluster_info())
        claim = next((response["task"] for (_, polled), response in self.responses.items()
                      if polled.endswith("/poll") and isinstance(response, dict) and "task" in response), None)
        answer = lifecycle_answer(request, claim)
        if answer is not None:
            return answer

        if method == "POST" and path == "/api/external-payloads/v1":
            self.upload_count += 1
            data = request.content
            assert request.headers["x-namespace"] == "billing"
            assert request.headers["authorization"] == "Bearer runtime-role-token"
            assert request.headers["content-type"] == "application/octet-stream"
            assert int(request.headers["x-durable-workflow-payload-size"]) == len(data)
            assert request.headers["x-durable-workflow-payload-sha256"] == hashlib.sha256(data).hexdigest()
            reference = self.seed(data.decode("utf-8"))
            return httpx.Response(
                201,
                json={
                    "schema": "durable-workflow.v2.runtime-external-payload-upload.v1",
                    "transport_version": 1,
                    "reference": reference,
                },
            )

        if method == "GET" and path.startswith("/api/external-payloads/v1/"):
            self.fetch_count += 1
            if self.fetch_error is not None:
                status, reason, retryable = self.fetch_error
                return httpx.Response(
                    status,
                    json={
                        "schema": "durable-workflow.v2.runtime-external-payload-error.v1",
                        "reason": reason,
                        "message": reason.replace("_", " "),
                        "retryable": retryable,
                        "status": status,
                    },
                )
            reference_id = path.rsplit("/", 1)[1]
            reference = self.references[reference_id]
            data = self.fetch_bytes if self.fetch_bytes is not None else self.payloads[reference_id]
            return httpx.Response(
                200,
                content=data,
                headers={
                    "Content-Type": "application/octet-stream",
                    "X-Durable-Workflow-Payload-Codec": reference["codec"],
                    "X-Durable-Workflow-Payload-Size": str(reference["size_bytes"]),
                    "X-Durable-Workflow-Payload-SHA256": reference["sha256"],
                },
            )

        body = json.loads(request.content) if request.content else None
        self.requests.append((method, path, body))
        response = self.responses.get((method, path), {"ok": True})
        if callable(response):
            response = response(request)
        return httpx.Response(200, json=response)


class CompletionPayloadServer(FakeRuntimePayloadServer):
    def __init__(self, *, supported: bool = True, state: str = "draining", reject_bound: bool = False) -> None:
        super().__init__()
        self.supported = supported
        self.state = state
        self.reject_bound = reject_bound
        self.upload_requests: list[httpx.Request] = []

    def cluster_info(self) -> dict[str, Any]:
        info = super().cluster_info()
        if self.supported:
            info["namespace"]["external_payload_storage"]["transport"]["upload"]["completion_context"] = {
                "schema": "durable-workflow.v2.payload-completion-context.v1",
                "header": "X-Durable-Workflow-Payload-Completion",
            }
        return info

    def handler(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/api/external-payloads/v1":
            self.upload_requests.append(request)
            if self.state != "normal" and "X-Durable-Workflow-Payload-Completion" not in request.headers:
                return httpx.Response(503, json={"reason": "storage_pressure", "storage_state": self.state,
                    "request_admitted": False, "retryable": True, "retry_after_seconds": 1})
            if self.reject_bound:
                return httpx.Response(409, json={"reason": "external_payload_completion_lease_rejected",
                    "retryable": False, "message": "Lease rejected."})
        return super().handler(request)


def completion_cases() -> list[tuple[str, str, dict[str, Any], list[str | int]]]:
    envelope = serializer.envelope("x" * 100)
    activity = {"lease_owner": "worker", "activity_attempt_id": "attempt"}
    cases = [
        ("activity", "complete", {**activity, "result": envelope}, ["result"]),
        ("activity", "fail", {**activity, "failure": {"details": envelope}}, ["failure", "details"]),
    ]
    for kind, field in [("complete_workflow", "result"), ("schedule_activity", "arguments"),
                        ("upsert_memo", "entries"), ("start_service_operation", "request_payload")]:
        cases.append(("workflow", "complete", {"lease_owner": "worker", "workflow_task_attempt": 2,
            "commands": [{"type": kind, field: envelope}]}, ["commands", 0, field]))
    cases.append(("workflow", "complete", {"lease_owner": "worker", "workflow_task_attempt": 2,
        "commands": [{"type": "fail_workflow", "exception": {"details": envelope}}]},
        ["commands", 0, "exception", "details"]))
    cases.append(("workflow", "complete", {"lease_owner": "worker", "workflow_task_attempt": 2,
        "commands": [{"type": "record_side_effect", "result": serializer.encode("x" * 100)}]},
        ["commands", 0, "result"]))
    cases.append(("workflow", "complete", {"lease_owner": "worker", "workflow_task_attempt": 2,
        "commands": [{"type": "start_service_operation", "request_payload": serializer.encode(["x" * 100])}]},
        ["commands", 0, "request_payload"]))
    return cases


@pytest.mark.parametrize("kind,operation,body,slot", completion_cases())
async def test_draining_upload_retry_carries_current_completion_identity(
    kind: str, operation: str, body: dict[str, Any], slot: list[str | int],
) -> None:
    server = CompletionPayloadServer()
    async with runtime_client(server, retry_policy=TransportRetryPolicy(max_attempts=1)) as client:
        await client._request("POST", f"/worker/{kind}-tasks/task/{operation}", worker=True, json=body)
    first, bound = server.upload_requests
    assert "X-Durable-Workflow-Payload-Completion" not in first.headers
    assert json.loads(bound.headers["X-Durable-Workflow-Payload-Completion"]) == {
        "schema": "durable-workflow.v2.payload-completion-context.v1", "kind": kind,
        "task_id": "task", "attempt": "attempt" if kind == "activity" else 2,
        "lease_owner": "worker", "operation": operation, "slot": slot,
    }
    assert first.content == bound.content
    assert first.headers["authorization"] == bound.headers["authorization"]
    assert first.headers["x-namespace"] == bound.headers["x-namespace"]
    assert len(server.requests) == 1


@pytest.mark.parametrize("supported,worker,state", [(False, True, "draining"), (True, False, "draining"),
                                                    (True, True, "fenced")])
async def test_completion_upload_does_not_bypass_unsupported_client_or_fenced_admission(
    supported: bool, worker: bool, state: str,
) -> None:
    server = CompletionPayloadServer(supported=supported, state=state)
    async with runtime_client(server, retry_policy=TransportRetryPolicy(max_attempts=1)) as client:
        with pytest.raises((ServerError, ExternalPayloadError)):
            await client._request("POST", "/worker/activity-tasks/task/complete" if worker else "/workflows",
                worker=worker, json={"lease_owner": "worker", "activity_attempt_id": "attempt",
                    "result" if worker else "input": serializer.envelope("x" * 100)})
    assert len(server.upload_requests) == 1
    assert server.requests == []


async def test_rejected_bound_upload_does_not_loop_or_submit_completion() -> None:
    server = CompletionPayloadServer(reject_bound=True)
    async with runtime_client(server, retry_policy=TransportRetryPolicy(max_attempts=3)) as client:
        with pytest.raises((ServerError, ExternalPayloadError)):
            await client.complete_activity_task(task_id="task", activity_attempt_id="attempt", lease_owner="worker",
                result="x" * 100)
    assert len(server.upload_requests) == 2
    assert server.requests == []


async def test_normal_payload_upload_is_unchanged_when_completion_capability_exists() -> None:
    server = CompletionPayloadServer(state="normal")
    async with runtime_client(server) as client:
        await client.complete_activity_task(task_id="task", activity_attempt_id="attempt", lease_owner="worker",
            result="x" * 100)
    assert len(server.upload_requests) == 1
    assert "X-Durable-Workflow-Payload-Completion" not in server.upload_requests[0].headers


def runtime_client(
    server: FakeRuntimePayloadServer,
    *,
    cache: ExternalPayloadCache | None = None,
    retry_policy: TransportRetryPolicy | None = None,
    payload_protection: PayloadProtection | None = None,
) -> Client:
    client = Client(
        "https://runtime.example",
        token="runtime-role-token",
        namespace="billing",
        external_storage_cache=cache,
        retry_policy=retry_policy,
        payload_protection=payload_protection,
    )
    client._http = httpx.AsyncClient(
        base_url=client.base_url,
        transport=httpx.MockTransport(server.handler),
    )
    return client


async def test_restored_protected_command_reuses_the_original_runtime_payload_reference() -> None:
    pytest.importorskip("nacl.bindings")
    server = FakeRuntimePayloadServer()
    writer = PayloadProtection({"unit-test": bytes(range(32))}, active_key_id="unit-test")
    path = "/api/workflows/wf/update/change"
    value = ["opaque business value", None, -(2**63)]

    def lose_response(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadError("admission response lost", request=request)

    server.responses[("POST", path)] = lose_response
    async with runtime_client(
        server, payload_protection=writer, retry_policy=TransportRetryPolicy(max_attempts=1),
    ) as client:
        command = await client.prepare_update("wf", "change", args=value, request_id="lost-update")
        persisted = json.dumps(command.to_dict())
        assert server.requests == []
        with pytest.raises(httpx.ReadError):
            await client.send_prepared_command(command)

    server.responses[("POST", path)] = {"request_id": "lost-update", "update_status": "accepted", "retained": True}
    async with runtime_client(server, payload_protection=PayloadProtection({})) as client:
        restored = PreparedPayloadCommand.from_dict(json.loads(persisted))
        result = await client.send_prepared_command(restored)
    assert result["retained"] is True
    assert server.upload_count == 1 and server.fetch_count == 0
    assert len(server.requests) == 2
    assert server.requests[0] == server.requests[1]
    body = server.requests[0][2]
    assert body["input"] == json.loads(persisted)["input"]
    reference = body["input"]["external_payload"]
    blob = server.payloads[reference["reference_id"]].decode("ascii")
    assert writer.open(blob, ProtectionContext("billing", "update_input")) == value


@pytest.mark.parametrize("kind", ["workflow", "activity"])
async def test_worker_replays_identical_protected_completion_after_lost_response(
    kind: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    pytest.importorskip("nacl.bindings")
    server = CompletionPayloadServer()
    writer = PayloadProtection({"unit-test": bytes(range(32))}, active_key_id="unit-test")
    path = f"/api/worker/{kind}-tasks/task/complete"
    value = "private completion value"

    @activity.defn(name="private-result")
    async def protected_activity(argument: str) -> str:
        assert argument == "activity input"
        return value

    def lose_first_response(request: httpx.Request) -> dict[str, Any]:
        if len(server.requests) == 1:
            raise httpx.ReadError("completion response lost", request=request)
        return {"accepted": True}

    server.responses[("POST", path)] = lose_first_response
    async with runtime_client(
        server, payload_protection=writer, retry_policy=TransportRetryPolicy(max_attempts=1),
    ) as client:
        worker = Worker(client, task_queue="billing", worker_id="worker", activities=[protected_activity])
        monkeypatch.setattr(worker, "_sleep_before_retry", AsyncMock())
        scope = client._payload_protection_for_namespace()
        assert scope is not None
        with caplog.at_level(logging.INFO):
            if kind == "workflow":
                commands = commands_to_server_commands([CompleteWorkflow(value)], "billing", payload_protection=scope)
                await worker._send_workflow_task_completion(
                    task_id="task", attempt=2, commands=commands, payload_protection=scope,
                )
            else:
                task = {
                    "task_id": "task", "activity_attempt_id": "attempt", "activity_type": "private-result",
                    "namespace": "billing", "payload_codec": "avro",
                    "arguments": serializer.envelope(["activity input"], protection=scope.bind("activity_input")),
                }
                assert await worker._run_activity_task(task) == "completed"

    assert value not in caplog.text
    assert len(server.requests) == 2 and server.requests[0] == server.requests[1]
    assert server.upload_count == 1
    first, bound = server.upload_requests
    assert first.content == bound.content
    claim = json.loads(bound.headers["X-Durable-Workflow-Payload-Completion"])
    assert claim["lease_owner"] == "worker" and claim["task_id"] == "task" and claim["kind"] == kind
    expected_slot = ["commands", 0, "result"] if kind == "workflow" else ["result"]
    assert claim["slot"] == expected_slot
    binding = scope.bind("workflow_result" if kind == "workflow" else "activity_result")
    assert writer.open(bound.content.decode("ascii"), binding.context) == value


async def test_protected_query_completion_omits_plaintext_projection() -> None:
    pytest.importorskip("nacl.bindings")
    server = CompletionPayloadServer()
    writer = PayloadProtection({"unit-test": bytes(range(32))}, active_key_id="unit-test")
    result = {"private": "query answer", "number": 2**63 - 1}
    async with runtime_client(server, payload_protection=writer) as client:
        await client.complete_query_task(
            query_task_id="task", lease_owner="worker", query_task_attempt=2, result=result,
        )
    _, _, body = server.requests[0]
    assert "result" not in body
    assert server.upload_count == 1 and "external_payload" in body["result_envelope"]
    _, bound = server.upload_requests
    assert writer.open(bound.content.decode("ascii"), ProtectionContext("billing", "query_result")) == result


@pytest.mark.parametrize("unsupported", [
    {"workflow_type": "dw.standalone_activity"}, {"last_heartbeat_details": {"cursor": 1}},
])
async def test_worker_refuses_unmapped_activity_payload_paths(unsupported: dict[str, Any]) -> None:
    pytest.importorskip("nacl.bindings")
    server = FakeRuntimePayloadServer()
    writer = PayloadProtection({"unit-test": bytes(range(32))}, active_key_id="unit-test")
    async with runtime_client(server, payload_protection=writer) as client:
        worker = Worker(client, task_queue="billing", worker_id="worker")
        scope = client._payload_protection_for_namespace()
        assert scope is not None
        task = {
            "task_id": "task", "activity_attempt_id": "attempt", "activity_type": "private-result",
            "namespace": "billing", "payload_codec": "avro",
            "arguments": serializer.envelope(["private argument"], protection=scope.bind("activity_input")),
            **unsupported,
        }
        assert await worker._run_activity_task(task) == "decode_error"
    assert server.upload_count == 0
    method, path, body = server.requests[0]
    assert (method, path) == ("POST", "/api/worker/activity-tasks/task/fail")
    assert "payload_envelope_unsupported" in body["failure"]["message"]


def runtime_envelope(server: FakeRuntimePayloadServer, value: Any) -> dict[str, Any]:
    blob = serializer.encode(value)
    return {"codec": "avro", "external_payload": server.seed(blob)}


def payload_worker(client: Client) -> Worker:
    worker = Worker(client, task_queue="billing", worker_id="worker-1", workflows=[RuntimePayloadReplayWorkflow])
    worker._begin_run()
    worker._registration_done.set()
    return worker


@pytest.mark.asyncio
@pytest.mark.parametrize("history_page", [False, True])
async def test_worker_confirms_original_lease_before_and_after_payload_hydration(history_page: bool) -> None:
    server = FakeRuntimePayloadServer()
    client = runtime_client(server)
    payload_worker(client)
    task = {"task_id": "task-1", "lease_owner": "worker-1", "workflow_task_attempt": 3,
            "arguments": runtime_envelope(server, ["original-input"])}
    path = "/api/worker/workflow-tasks/task-1/history" if history_page else "/api/worker/workflow-tasks/poll"
    server.responses[("POST", path)] = {"history_events": [task]} if history_page else {"task": task}
    server.responses[("POST", "/api/worker/workflow-tasks/task-1/heartbeat")] = {
        "task_id": "task-1", "lease_owner": "worker-1", "workflow_task_attempt": 3, "renewed": True,
    }
    original_handler = server.handler

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and "/external-payloads/" in request.url.path:
            assert len([entry for entry in server.requests if entry[1].endswith("/heartbeat")]) == 1
        return original_handler(request)

    client._http = httpx.AsyncClient(base_url=client.base_url, transport=httpx.MockTransport(handler))
    try:
        if history_page:
            result = await client.workflow_task_history(task_id="task-1", lease_owner="worker-1",
                                                        workflow_task_attempt=3, next_history_page_token="page-2")
            resolved = result["history_events"][0]
        else:
            result = await client.poll_workflow_task(worker_id="worker-1", task_queue="billing", timeout=0)
            resolved = result
        assert serializer.decode_envelope(resolved["arguments"]) == ["original-input"]
        heartbeats = [entry for entry in server.requests if entry[1].endswith("/heartbeat")]
        assert len(heartbeats) == 2
        assert all(entry[2] == {"lease_owner": "worker-1", "workflow_task_attempt": 3} for entry in heartbeats)
    finally:
        await client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("changed_fence", [
    {"workflow_task_attempt": 4}, {"lease_owner": "worker-2"}, {"renewed": False},
])
async def test_worker_does_not_fetch_payload_when_original_claim_is_not_confirmed(
    changed_fence: dict[str, Any],
) -> None:
    server = FakeRuntimePayloadServer()
    client = runtime_client(server)
    payload_worker(client)
    server.responses[("POST", "/api/worker/workflow-tasks/poll")] = {"task": {
        "task_id": "task-1", "lease_owner": "worker-1", "workflow_task_attempt": 3,
        "arguments": runtime_envelope(server, ["never-executed"]),
    }}
    server.responses[("POST", "/api/worker/workflow-tasks/task-1/heartbeat")] = {
        "task_id": "task-1", "lease_owner": "worker-1", "workflow_task_attempt": 3, "renewed": True, **changed_fence,
    }
    try:
        with pytest.raises(LocalActivityExecutionAborted, match="workflow payload lease was not fenced"):
            await client.poll_workflow_task(worker_id="worker-1", task_queue="billing", timeout=0)
        assert server.fetch_count == 0
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_payload_renewal_preserves_new_cancellation_for_canonical_delivery() -> None:
    from tests.test_cooperative_cancellation import observation

    server = FakeRuntimePayloadServer()
    client = runtime_client(server)
    payload_worker(client)
    original = observation()
    server.responses[("POST", "/api/worker/workflow-tasks/poll")] = {"task": {
        "task_id": "task-1", "lease_owner": "worker-1", "workflow_task_attempt": 3,
        "arguments": runtime_envelope(server, ["original-input"]),
    }}
    server.responses[("POST", "/api/worker/workflow-tasks/task-1/heartbeat")] = {
        "task_id": "task-1", "lease_owner": "worker-1", "workflow_task_attempt": 3, "renewed": True,
        "cancellation_request": original,
    }
    try:
        result = await client.poll_workflow_task(worker_id="worker-1", task_queue="billing", timeout=0)
        assert result["cancellation_request"] == original
        assert "_delivered_cancellation_request_id" not in result
        assert not any("/cancellation/" in entry[1] for entry in server.requests)
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_stopped_worker_does_not_start_claim_payload_download() -> None:
    server = FakeRuntimePayloadServer()
    client = runtime_client(server)
    worker = payload_worker(client)
    worker._local_activity_shutdown.set()  # Its shutdown time is over.
    server.responses[("POST", "/api/worker/workflow-tasks/poll")] = {"task": {
        "task_id": "task-1", "lease_owner": "worker-1", "workflow_task_attempt": 3,
        "arguments": runtime_envelope(server, ["never-executed"]),
    }}
    try:
        with pytest.raises(LocalActivityExecutionAborted, match="shutdown stopped"):
            await client.poll_workflow_task(worker_id="worker-1", task_queue="billing", timeout=0)
        assert server.fetch_count == 0
        assert not any(entry[1].endswith("/heartbeat") for entry in server.requests)
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_payload_transfer_is_cancelled_when_its_periodic_lease_observer_loses_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server = FakeRuntimePayloadServer()
    client = runtime_client(server)
    payload_worker(client)


    server.responses[("POST", "/api/worker/workflow-tasks/poll")] = {"task": {
        "task_id": "task-1", "lease_owner": "worker-1", "workflow_task_attempt": 3,
        "arguments": runtime_envelope(server, ["never-executed"]),
    }}
    fetch_started = asyncio.Event()
    fetch_cancelled = asyncio.Event()
    observations = 0

    async def heartbeat(request: httpx.Request) -> httpx.Response:
        nonlocal observations
        if request.url.path.endswith("/heartbeat"):
            observations += 1
            if observations > 1:
                return httpx.Response(409, json={"reason": "lease_expired"})
            return httpx.Response(200, json={"task_id": "task-1", "lease_owner": "worker-1",
                                            "workflow_task_attempt": 3, "renewed": True})
        if request.method == "GET" and "/external-payloads/" in request.url.path:
            fetch_started.set()
            try:
                await asyncio.Event().wait()
            finally:
                fetch_cancelled.set()
        return server.handler(request)

    real_sleep = asyncio.sleep

    async def prompt_observation(delay: float) -> None:
        if delay == 5.0:
            await fetch_started.wait()
            await real_sleep(0)
        else:
            await real_sleep(delay)

    monkeypatch.setattr("durable_workflow.client.asyncio.sleep", prompt_observation)
    client._http = httpx.AsyncClient(base_url=client.base_url, transport=httpx.MockTransport(heartbeat))
    try:
        with pytest.raises(ServerError) as failure:
            await asyncio.wait_for(client.poll_workflow_task(worker_id="worker-1", task_queue="billing", timeout=0), 2)
        assert failure.value.reason() == "lease_expired"
        assert fetch_cancelled.is_set()
        assert observations == 2
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_shared_client_does_not_retain_unstarted_or_stopped_workers() -> None:
    client = runtime_client(FakeRuntimePayloadServer())
    worker = Worker(client, task_queue="billing", worker_id="worker-1", workflows=[RuntimePayloadReplayWorkflow])
    assert client._workflow_payload_observers == {}
    reference = weakref.ref(worker)
    worker._begin_run()
    worker._registration_done.set()
    assert "worker-1" in client._workflow_payload_observers
    await worker.stop()
    assert client._workflow_payload_observers == {}
    del worker
    await asyncio.sleep(0)
    gc.collect()
    assert reference() is None
    await client.aclose()


@pytest.mark.asyncio
async def test_stopping_old_worker_preserves_a_new_worker_observer() -> None:
    client = runtime_client(FakeRuntimePayloadServer())
    older = payload_worker(client)
    newer = payload_worker(client)
    await older.stop()
    assert client._workflow_payload_observers["worker-1"] == newer._renew_workflow_payload_lease
    await newer.stop()
    assert client._workflow_payload_observers == {}
    await client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("threshold_bytes", [1, 4096])
async def test_nexus_arguments_offload_without_changing_recorded_arguments(threshold_bytes: int) -> None:
    server = FakeRuntimePayloadServer(threshold_bytes=threshold_bytes)
    path = "/api/service-endpoints/greeter/services/shared/operations/greet/execute"
    server.responses[("POST", path)] = {"accepted": True, "id": "call-1", "status": "started"}
    client = runtime_client(server)
    arguments = ["hello" * 32, {"binary": b"\x00\xff"}]
    try:
        result = await client.execute_nexus_operation(
            "greeter", "shared", "greet", arguments, caller_namespace="caller",
            idempotency_key="original-call",
        )
    finally:
        await client.aclose()

    body = next(body for method, route, body in server.requests if method == "POST" and route == path)
    if threshold_bytes == 1:
        reference = body["arguments"]["external_payload"]
        assert body["arguments"]["codec"] == "avro"
        assert serializer.decode(server.payloads[reference["reference_id"]].decode(), codec="avro") == arguments
        assert server.upload_count == 1
        assert "external_storage" not in json.dumps(body)
    else:
        assert serializer.decode(body["arguments"], codec="avro") == arguments
        assert server.upload_count == 0
    assert body["caller_namespace"] == "caller"
    assert body["idempotency_key"] == "original-call"
    assert client.namespace == "billing"
    assert serializer.decode(result.request_payload["arguments"], codec="avro") == arguments
    assert result.request_payload["idempotency_key"] == "original-call"


@pytest.mark.asyncio
async def test_nexus_oversized_arguments_fail_before_upload_or_admission() -> None:
    server = FakeRuntimePayloadServer(threshold_bytes=1, max_payload_bytes=32)
    client = runtime_client(server)
    try:
        with pytest.raises(ExternalPayloadOversized):
            await client.execute_nexus_operation("greeter", "shared", "greet", ["x" * 128])
    finally:
        await client.aclose()
    assert server.upload_count == 0
    assert not server.requests


@pytest.mark.asyncio
async def test_client_start_and_result_use_runtime_credentials_without_provider_setup() -> None:
    server = FakeRuntimePayloadServer()
    result_envelope = runtime_envelope(server, {"result": "x" * 128})
    server.responses[("POST", "/api/workflows")] = {
        "workflow_id": "runtime-payload-workflow",
        "run_id": "run-1",
        "workflow_type": "runtime-payload-replay",
    }
    server.responses[("GET", "/api/workflows/runtime-payload-workflow/runs/run-1")] = {
        "workflow_id": "runtime-payload-workflow",
        "run_id": "run-1",
        "workflow_type": "runtime-payload-replay",
        "status": "completed",
        "payload_codec": "avro",
    }
    server.responses[("GET", "/api/workflows/runtime-payload-workflow/runs/run-1/history")] = {
        "events": [
            {
                "event_type": "WorkflowCompleted",
                "payload": {"payload_codec": "avro", "output": result_envelope},
            },
        ],
    }
    client = runtime_client(server)

    try:
        handle = await client.start_workflow(
            workflow_type="runtime-payload-replay",
            task_queue="python",
            workflow_id="runtime-payload-workflow",
            input=["x" * 128],
        )
        result = await handle.result(poll_interval=0, timeout=1)
    finally:
        await client.aclose()

    start_body = next(body for method, path, body in server.requests if method == "POST" and path == "/api/workflows")
    assert start_body["input"]["external_payload"]["schema"] == RUNTIME_EXTERNAL_PAYLOAD_REFERENCE_SCHEMA
    assert "blob" not in start_body["input"]
    assert "external_storage" not in start_body["input"]
    assert result == {"result": "x" * 128}
    assert server.upload_count == 1
    assert server.fetch_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("worker", "path", "body"),
    [
        (False, "/workflows/wf/signal/change", {"input": serializer.envelope(["signal" * 32])}),
        (False, "/workflows/wf/query/state", {"input": serializer.envelope(["query" * 32])}),
        (False, "/workflows/wf/update/change", {"input": serializer.envelope(["update" * 32])}),
        (False, "/schedules", {"action": {"input": serializer.envelope(["schedule" * 32])}}),
        (False, "/workflows/wf/runs/run-1/streams/items", {"payload": serializer.envelope("stream" * 32)}),
        (
            True,
            "/worker/workflow-tasks/task-1/complete",
            {"commands": [{"result": serializer.envelope("workflow" * 32)}]},
        ),
        (True, "/worker/activity-tasks/task-2/complete", {"result": serializer.envelope("activity" * 32)}),
        (
            True,
            "/worker/workflow-tasks/task-4/complete",
            {
                "commands": [
                    {
                        "type": "record_side_effect",
                        "result": serializer.encode("side-effect" * 32),
                    },
                ],
            },
        ),
    ],
)
async def test_payload_bearing_operations_externalize_at_the_runtime_boundary(
    worker: bool,
    path: str,
    body: dict[str, Any],
) -> None:
    server = FakeRuntimePayloadServer()
    client = runtime_client(server)
    try:
        await client._request("POST", path, worker=worker, json=body)
    finally:
        await client.aclose()

    sent_body = server.requests[-1][2]
    rendered = json.dumps(sent_body)
    assert '"external_payload"' in rendered
    assert '"external_storage"' not in rendered
    assert '"blob"' not in rendered


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("worker", "path"),
    [
        (True, "/worker/workflow-tasks/poll"),
        (True, "/worker/activity-tasks/poll"),
        (True, "/worker/workflow-tasks/task-1/history"),
        (False, "/workflows/wf/runs/run-1/history"),
        (False, "/workflows/wf/runs/run-1/history/export"),
        (False, "/workflows/wf/runs/run-1/streams/items"),
    ],
)
async def test_polls_history_replay_and_streams_fetch_references_before_return(
    worker: bool,
    path: str,
) -> None:
    server = FakeRuntimePayloadServer()
    expected = {"path": path, "value": "x" * 128}
    server.responses[("GET", f"/api{path}")] = {"payload": runtime_envelope(server, expected)}
    client = runtime_client(server)
    try:
        result = await client._request("GET", path, worker=worker)
    finally:
        await client.aclose()

    assert serializer.decode_envelope(result["payload"]) == expected
    assert "external_payload" not in json.dumps(result)


@pytest.mark.asyncio
async def test_history_fetched_from_runtime_can_replay_offline() -> None:
    server = FakeRuntimePayloadServer()
    history = {
        "events": [
            {
                "event_type": "WorkflowStarted",
                "payload": {
                    "workflow_type": "runtime-payload-replay",
                    "arguments": runtime_envelope(server, ["replayed"]),
                },
            },
        ],
    }
    server.responses[("GET", "/api/workflows/wf/runs/run-1/history")] = history
    client = runtime_client(server)
    try:
        resolved_history = await client.get_history("wf", "run-1")
    finally:
        await client.aclose()

    outcome = Replayer(workflows=[RuntimePayloadReplayWorkflow]).replay(resolved_history)
    assert isinstance(outcome.commands[0], CompleteWorkflow)
    assert outcome.commands[0].result == "replayed"


INLINE = serializer.envelope("x" * 200)


@pytest.mark.parametrize(("path", "body"), [
    ("/worker/query-tasks/task/complete", {"result_envelope": INLINE}),
    ("/worker/workflow-tasks/task/local-activities/checkpoint-group",
     {"checkpoint_id": "group", "commands": [{"type": "prepare_local_activity", "arguments": INLINE}]}),
    ("/worker/workflow-tasks/task/local-activities/outcome", {"report": {"outcome": "completed", "result": INLINE}}),
    *[("/worker/workflow-tasks/task/complete", {"commands": [command]}) for command in (
        {"type": "start_child_workflow", "arguments": INLINE},
        {"type": "continue_as_new", "arguments": INLINE},
        {"type": "signal_external_workflow", "arguments": INLINE},
        {"type": "complete_update", "result": INLINE},
        {"type": "record_side_effect", "workflow_stream": {"items": [{"payload": INLINE, "payload_codec": "avro"}]}},
    )],
])
async def test_a_payload_stays_inline_where_the_server_takes_no_reference(path: str, body: dict[str, Any]) -> None:
    server = FakeRuntimePayloadServer()
    info = server.cluster_info()
    server.cluster_info = lambda: info  # type: ignore[method-assign]
    async with runtime_client(server) as client:
        await client._request("POST", path, worker=True, json=body)
        assert server.requests[-1][2] == body
        assert server.upload_count == 0
        # Above the Server's limit for one payload, storage wouldn't help.
        info["limits"] = {"max_payload_bytes": 100}
        await client._current_payload_transport()
        with pytest.raises(ExternalPayloadOversized, match=r"of \d+ bytes is over the Server's limit of 100$"):
            await client._request("POST", path, worker=True, json=body)


@pytest.mark.parametrize("path", ["/worker/workflow-tasks/task/complete", "/worker/activity-tasks/task/complete"])
async def test_what_fits_goes_inline_while_the_storage_is_away(path: str) -> None:
    server = FakeRuntimePayloadServer()
    info = server.cluster_info()
    info["limits"] = {"max_payload_bytes": 300, "max_workflow_task_completion_bytes": 1000}
    server.cluster_info = lambda: info  # type: ignore[method-assign]
    uploads = 0
    respond = server.handler

    def away(request: httpx.Request) -> httpx.Response:
        nonlocal uploads
        if request.url.path == "/api/external-payloads/v1":
            uploads += 1
            return httpx.Response(503, json={"reason": "external_payload_unavailable", "retryable": True})
        return respond(request)

    def body(*sizes: int) -> dict[str, Any]:
        return {"commands": [
            {"type": "record_side_effect", "result": serializer.envelope("x" * size)["blob"]} for size in sizes
        ]}

    server.handler = away  # type: ignore[method-assign]
    async with runtime_client(server, retry_policy=TransportRetryPolicy(max_attempts=1)) as client:
        await client._request("POST", path, worker=True, json=body(100, 120))
        assert (server.requests[-1][2], uploads) == (body(100, 120), 1)
        # Values above the inline limit wait for the storage, and so do those that don't fit together.
        for sizes in ((400,), (200, 201, 202, 203)):
            with pytest.raises(ExternalPayloadUnavailable):
                await client._request("POST", path, worker=True, json=body(*sizes))
        # The namespace says so itself, and nothing is tried.
        info["namespace"]["external_payload_storage"]["status"] = "driver_unavailable"
        await client._current_payload_transport()
        uploads = 0
        await client._request("POST", path, worker=True, json=body(100))
        assert (server.requests[-1][2], uploads) == (body(100), 0)


async def test_a_storage_that_hangs_costs_one_short_try(monkeypatch: pytest.MonkeyPatch) -> None:
    server = FakeRuntimePayloadServer()
    info = server.cluster_info()
    info["limits"] = {"max_payload_bytes": 300}
    server.cluster_info = lambda: info  # type: ignore[method-assign]
    tries: list[float] = []

    async def hangs(*args: Any, **kwargs: Any) -> httpx.Response:
        if args[1] != "/api/external-payloads/v1":
            return await request(*args, **kwargs)
        tries.append(asyncio.get_running_loop().time())
        await asyncio.Event().wait()
        raise AssertionError

    assert client_module._OPTIONAL_UPLOAD_SECONDS <= 10
    monkeypatch.setattr(client_module, "_OPTIONAL_UPLOAD_SECONDS", 0.05)
    async with runtime_client(server) as client:
        request = client._http.request
        monkeypatch.setattr(client._http, "request", hangs)
        body = {"commands": [
            {"type": "record_side_effect", "result": serializer.envelope("x" * size)["blob"]}
            for size in range(100, 120)
        ]}
        await client._request("POST", "/worker/workflow-tasks/task/complete", worker=True, json=body)
        assert (server.requests[-1][2], len(tries)) == (body, 1)
        # A value that has to be stored gets the storage's own time.
        body["commands"].append({"type": "record_side_effect", "result": serializer.envelope("x" * 400)["blob"]})
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(
                client._request("POST", "/worker/workflow-tasks/task/complete", worker=True, json=body), 0.5,
            )
        assert len(tries) == 2


@pytest.mark.parametrize("fits_alone", [False, True])
async def test_a_refusal_reads_the_policy_again(fits_alone: bool) -> None:
    """The storage may have been set up since the worker started. The request has to keep the limit as a whole."""
    server = FakeRuntimePayloadServer(threshold_bytes=1000 if fits_alone else 1)
    info = server.cluster_info()
    info["limits"] = {"max_payload_bytes": 300 if fits_alone else 100}
    assert len(serializer.envelope("x" * 200)["blob"]) < 300
    storage = info["namespace"]["external_payload_storage"]
    server.cluster_info = lambda: info  # type: ignore[method-assign]
    for status, error in (
        ("unconfigured", ExternalPayloadOversized), ("driver_unavailable", ExternalPayloadUnavailable),
    ):
        storage.update(configured=status != "unconfigured", enabled=status != "unconfigured", status=status)
        async with runtime_client(server) as client:
            async def complete() -> None:
                await client.complete_activity_task(
                    task_id="task", activity_attempt_id="attempt", lease_owner="worker", result="x" * 200,
                )

            with pytest.raises(error):
                await complete()
            info["namespace"]["external_payload_storage"] = {
                **storage, "configured": True, "enabled": True, "status": "available",
            }
            await complete()
            assert "external_payload" in server.requests[-1][2]["result"]
            info["namespace"]["external_payload_storage"] = storage


async def test_a_query_answer_above_the_servers_limit_is_not_sent() -> None:
    server = FakeRuntimePayloadServer()
    async with runtime_client(server) as client:
        async def answer(size: int) -> None:
            await client.complete_query_task(
                query_task_id="query", lease_owner="worker", query_task_attempt=1, result="x" * size,
            )

        await answer(196_580)
        assert set(server.requests[-1][2]) == {"lease_owner", "query_task_attempt", "result_envelope"}
        with pytest.raises(ExternalPayloadOversized, match="the query's encoded result of 2621.. bytes is over"):
            await answer(196_610)
        assert len(server.requests) == 1


@pytest.mark.asyncio
async def test_query_response_hydrates_user_result_from_externalized_envelope() -> None:
    server = FakeRuntimePayloadServer()
    expected = {"query": "x" * 128}
    server.responses[("POST", "/api/workflows/wf/query/state")] = {
        "result": None,
        "result_envelope": runtime_envelope(server, expected),
    }
    client = runtime_client(server)
    try:
        result = await client.query_workflow("wf", "state")
    finally:
        await client.aclose()

    assert result["result"] == expected


@pytest.mark.asyncio
async def test_worker_restart_uses_a_new_bounded_cache_and_fetches_again() -> None:
    server = FakeRuntimePayloadServer()
    envelope = runtime_envelope(server, {"restart": "safe"})
    server.responses[("GET", "/api/worker/activity-tasks/poll")] = {
        "task": activity_claim(arguments=envelope), "server_time": server_time(),
    }

    first = runtime_client(server, cache=ExternalPayloadCache(max_entries=1, max_bytes=1024))
    try:
        first_poll = await first._request(
            "GET", "/worker/activity-tasks/poll", worker=True, json={"worker_id": "worker", "task_queue": "queue"},
        )
    finally:
        await first.aclose()

    second = runtime_client(server, cache=ExternalPayloadCache(max_entries=1, max_bytes=1024))
    try:
        second_poll = await second._request(
            "GET", "/worker/activity-tasks/poll", worker=True, json={"worker_id": "worker", "task_queue": "queue"},
        )
    finally:
        await second.aclose()

    assert serializer.decode_envelope(first_poll["task"]["arguments"]) == {"restart": "safe"}
    assert serializer.decode_envelope(second_poll["task"]["arguments"]) == {"restart": "safe"}
    assert server.fetch_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "reason", "retryable", "error_type"),
    [
        (404, "external_payload_not_found", False, ExternalPayloadNotFound),
        (410, "external_payload_expired", False, ExternalPayloadExpired),
        (403, "external_payload_unauthorized", False, ExternalPayloadUnauthorized),
        (413, "external_payload_oversized", False, ExternalPayloadOversized),
        (415, "external_payload_unsupported", False, ExternalPayloadUnsupported),
        (422, "external_payload_integrity_mismatch", False, ExternalPayloadIntegrityMismatch),
    ],
)
async def test_runtime_fetch_failures_are_typed_and_non_retryable(
    status: int,
    reason: str,
    retryable: bool,
    error_type: type[ExternalPayloadError],
) -> None:
    server = FakeRuntimePayloadServer()
    server.fetch_error = (status, reason, retryable)
    server.responses[("GET", "/api/reference")] = {"payload": runtime_envelope(server, "typed")}
    client = runtime_client(
        server,
        retry_policy=TransportRetryPolicy(max_attempts=3, initial_backoff_seconds=0, jitter=False),
    )
    try:
        with pytest.raises(error_type) as raised:
            await client._request("GET", "/reference")
    finally:
        await client.aclose()

    assert raised.value.retryable is retryable
    assert server.fetch_count == 1


@pytest.mark.asyncio
async def test_runtime_unavailable_fetch_retries_then_raises_typed_failure() -> None:
    server = FakeRuntimePayloadServer()
    server.fetch_error = (503, "external_payload_unavailable", True)
    server.responses[("GET", "/api/reference")] = {"payload": runtime_envelope(server, "retry")}
    client = runtime_client(
        server,
        retry_policy=TransportRetryPolicy(max_attempts=2, initial_backoff_seconds=0, jitter=False),
    )
    try:
        with pytest.raises(ExternalPayloadUnavailable) as raised:
            await client._request("GET", "/reference")
    finally:
        await client.aclose()

    assert raised.value.retryable is True
    assert server.fetch_count == 2


@pytest.mark.asyncio
async def test_malformed_runtime_reference_is_rejected_without_fetch() -> None:
    server = FakeRuntimePayloadServer()
    malformed = runtime_envelope(server, "malformed")
    malformed["external_payload"]["reference_id"] = "s3://provider-secret/bucket/key"
    server.responses[("GET", "/api/reference")] = {"payload": malformed}
    client = runtime_client(server)
    try:
        with pytest.raises(ExternalPayloadUnsupported):
            await client._request("GET", "/reference")
    finally:
        await client.aclose()

    assert server.fetch_count == 0


@pytest.mark.asyncio
async def test_fetch_verifies_size_and_sha256_before_avro_decode() -> None:
    server = FakeRuntimePayloadServer()
    envelope = runtime_envelope(server, {"trusted": True})
    original = server.payloads[envelope["external_payload"]["reference_id"]]
    server.fetch_bytes = b"x" * len(original)
    server.responses[("GET", "/api/reference")] = {"payload": envelope}
    client = runtime_client(server)
    try:
        with pytest.raises(ExternalPayloadIntegrityMismatch, match="hash"):
            await client._request("GET", "/reference")
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_runtime_limit_rejects_oversized_payload_before_upload() -> None:
    server = FakeRuntimePayloadServer(max_payload_bytes=64)
    client = runtime_client(server)
    try:
        with pytest.raises(ExternalPayloadOversized):
            await client._request("POST", "/workflows", json={"input": serializer.envelope("x" * 1024)})
    finally:
        await client.aclose()

    assert server.upload_count == 0


def test_serializer_never_exposes_an_unresolved_runtime_reference_as_user_data() -> None:
    reference = {
        "schema": RUNTIME_EXTERNAL_PAYLOAD_REFERENCE_SCHEMA,
        "reference_id": "ep_00000000000000000000000001",
        "codec": "avro",
        "size_bytes": 10,
        "sha256": "0" * 64,
    }
    with pytest.raises(ExternalPayloadUnsupported, match="resolved by Client"):
        serializer.decode_envelope({"codec": "avro", "external_payload": reference})


@pytest.mark.asyncio
async def test_legacy_provider_discovery_does_not_select_a_direct_adapter() -> None:
    seen_body: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/cluster/info":
            return httpx.Response(
                200,
                json={
                    "namespace": {
                        "external_payload_storage": {
                            "enabled": True,
                            "driver": "s3",
                            "threshold_bytes": 1,
                            "config": {"bucket": "must-not-be-used"},
                        },
                    },
                    "worker_protocol": {"server_capabilities": {}},
                },
            )
        seen_body.update(json.loads(request.content))
        return httpx.Response(
            200,
            json={
                "workflow_id": "wf",
                "run_id": "run",
                "workflow_type": "runtime-payload-replay",
            },
        )

    client = Client("https://runtime.example", token="runtime-role-token", namespace="billing")
    client._http = httpx.AsyncClient(base_url=client.base_url, transport=httpx.MockTransport(handler))
    try:
        await client.start_workflow(
            workflow_type="runtime-payload-replay",
            task_queue="python",
            workflow_id="wf",
            input=["x" * 128],
        )
    finally:
        await client.aclose()

    assert "blob" in seen_body["input"]
    assert "external_payload" not in seen_body["input"]
    assert "external_storage" not in seen_body["input"]


@pytest.mark.asyncio
async def test_runtime_requires_explicit_capability_for_direct_provider_references() -> None:
    server = FakeRuntimePayloadServer()
    client = runtime_client(server)
    direct_reference = {
        "codec": "avro",
        "external_storage": {
            "schema": "durable-workflow.v2.external-payload-reference.v1",
            "uri": "s3://application-owned/payload",
            "codec": "avro",
            "size_bytes": 7,
            "sha256": "0" * 64,
        },
    }
    try:
        with pytest.raises(RuntimeCapabilityUnsupported, match="runtime-mediated"):
            await client._request(
                "POST",
                "/workflows",
                json={"input": direct_reference},
            )
    finally:
        await client.aclose()

    assert server.requests == []
