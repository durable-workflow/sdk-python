from __future__ import annotations

import hashlib
import json
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest

from durable_workflow import Client, PayloadProtection, PayloadProtectionError, ScheduleAction, ScheduleSpec, serializer
from durable_workflow._payload_protection import ProtectionContext
from durable_workflow.client import WorkflowStreamAppendItem
from durable_workflow.external_storage import LocalFilesystemExternalStorage
from durable_workflow.retry_policy import TransportRetryPolicy

pytest.importorskip("nacl.bindings")

NAMESPACE = "protected-ns"
WRITER = PayloadProtection({"test": bytes(range(32))}, active_key_id="test")
CAPABILITIES = {
    "capabilities": {"signal_with_start": True, "update_outcome_reads": True},
    "worker_protocol": {"server_capabilities": {"query_tasks": True}},
    "control_plane": {"request_contract": {"operations": {
        "update": {"fields": {"wait_for": {"canonical_values": ["accepted", "completed"]}}},
    }}},
}


@asynccontextmanager
async def protected_client(handler, configuration=WRITER, **options):
    async with Client(
        "https://server.test", namespace=NAMESPACE, payload_protection=configuration,
        retry_policy=TransportRetryPolicy(initial_backoff_seconds=0, jitter=False), **options,
    ) as client:
        await client._http.aclose()
        client._http = httpx.AsyncClient(base_url=client.base_url, transport=httpx.MockTransport(handler))
        client._cluster_info = CAPABILITIES
        yield client


def protected(value, kind):
    return {"codec": "avro", "blob": WRITER.protect(value, ProtectionContext(NAMESPACE, kind))}


def open_request(envelope, kind):
    return WRITER.open(envelope["blob"], ProtectionContext(NAMESPACE, kind))


async def test_workflow_admission_retry_and_result_use_the_bound_envelopes():
    wire_requests = []
    result = {"uint": 2**63 - 1, "word": "café", "bytes": b"\x00\xff", "null": None}
    workflow_output = protected(result, "workflow_result")
    input_value = ["hidden-workflow-argument", None, 2**63 - 1]

    def respond(request):
        assert request.headers["x-namespace"] == NAMESPACE
        if request.method == "POST":
            wire_requests.append(request.content)
            if len(wire_requests) == 1:
                raise httpx.ReadError("admission response lost", request=request)
            assert len(wire_requests) == 2
            return httpx.Response(200, json={"workflow_type": "echo", "workflow_id": "wf", "run_id": "r1"})
        assert request.url.path == "/api/workflows/wf/runs/r1"
        return httpx.Response(200, json={
            "workflow_id": "wf", "run_id": "r1", "namespace": NAMESPACE, "status": "completed",
            "input_envelope": json.loads(wire_requests[0])["input"], "output_envelope": workflow_output,
            "output": {"$type": "protected", "version": 1},
        })

    async with protected_client(respond) as client:
        handle = await client.start_workflow(workflow_type="echo", workflow_id="wf", task_queue="q", input=input_value)
        assert await handle.result() == result
    assert wire_requests[0] == wire_requests[1]
    assert b"hidden-workflow-argument" not in wire_requests[0]
    assert open_request(json.loads(wire_requests[0])["input"], "workflow_input") == input_value


async def test_client_offloads_only_the_protected_payload_bytes(tmp_path):
    storage = LocalFilesystemExternalStorage(tmp_path)
    memo = {"metadata": {"codec": "avro", "blob": "application metadata"}}

    def respond(request):
        body = json.loads(request.content)
        assert body["memo"] == memo
        reference = body["input"]["external_storage"]
        payload = storage.get(reference["uri"])
        assert len(payload) == reference["size_bytes"]
        assert hashlib.sha256(payload).hexdigest() == reference["sha256"]
        assert b"hidden-argument" not in payload
        context = ProtectionContext(NAMESPACE, "workflow_input")
        assert WRITER.open(payload.decode("ascii"), context) == ["hidden-argument"]
        return httpx.Response(200, json={"workflow_type": "echo", "workflow_id": "wf"})

    async with protected_client(respond, external_storage=storage, external_storage_threshold_bytes=1) as client:
        await client.start_workflow(
            workflow_type="echo", workflow_id="wf", task_queue="q", input=["hidden-argument"], memo=memo,
        )


async def test_implicit_arguments_are_protected_for_schedules_and_control_commands():
    calls = []

    def respond(request):
        body = json.loads(request.content)
        path = request.url.path
        calls.append(path)
        if path.startswith("/api/schedules"):
            assert open_request(body["action"]["input"], "workflow_input") == []
            return httpx.Response(200, json={"schedule_id": "daily"})
        if "signal-with-start" in path:
            assert open_request(body["input"], "workflow_input") == []
            assert open_request(body["signal_input"], "signal_input") == []
            return httpx.Response(202, json={"request_id": body["request_id"]})
        if "/signal/" in path:
            assert open_request(body["input"], "signal_input") == []
            return httpx.Response(202, json={"request_id": body["request_id"]})
        if "/query/" in path:
            assert open_request(body["input"], "query_input") == []
            return httpx.Response(200, json={"result": None, "result_envelope": protected(2**63 - 1, "query_result")})
        assert "/update/" in path
        assert open_request(body["input"], "update_input") == []
        return httpx.Response(200, json={
            "update_status": "completed", "result_envelope": protected(None, "update_result"),
        })

    async with protected_client(respond) as client:
        await client.create_schedule(spec=ScheduleSpec(), action=ScheduleAction("echo"), schedule_id="daily")
        await client.update_schedule("daily", action=ScheduleAction("echo"))
        await client.signal_with_start(
            "wf", "created", workflow_type="echo", task_queue="q", request_id="start-and-signal",
        )
        assert (await client.signal_workflow("wf", "pause", request_id="signal-once"))["request_id"] == "signal-once"
        assert (await client.query_workflow("wf", "state"))["result"] == 2**63 - 1
        assert (await client.update_workflow("wf", "set", wait_for="completed"))["result"] is None
    assert len(calls) == 6


@pytest.mark.parametrize("projection", [{"result": "plain"}, {"control_plane": {"result": "plain"}}])
async def test_strict_query_never_uses_a_plain_projection_even_with_an_envelope(projection):
    def respond(request):
        assert "/query/" in request.url.path
        return httpx.Response(200, json=projection | {"result_envelope": protected("secure", "query_result")})

    async with protected_client(respond) as client:
        with pytest.raises(PayloadProtectionError, match="^payload_protection_required$"):
            await client.query_workflow("wf", "state")


async def test_pending_and_completed_update_reads_use_the_retained_envelope():
    completed = protected("secure", "update_result")
    answers = iter([
        {"update_id": "u1", "update_status": "accepted", "result_envelope": None},
        {"update_id": "u1", "update_status": "completed", "result_envelope": completed},
    ])

    def respond(request):
        assert request.method == "GET"
        assert request.url.path == "/api/workflows/wf/updates/u1"
        return httpx.Response(200, json=next(answers))

    async with protected_client(respond) as client:
        assert (await client.update_outcome_receipt("wf", "u1"))["update_status"] == "accepted"
        assert await client.update_outcome("wf", "u1", result_type=str) == "secure"


@pytest.mark.parametrize("response, reason", [
    (
        {"namespace": "elsewhere", "output_envelope": protected("valid", "workflow_result")},
        "payload_authentication_failed",
    ),
    ({"output": "plain"}, "payload_protection_required"),
    ({"output_envelope": serializer.envelope("plain")}, "payload_protection_required"),
    ({"output_envelope": protected("wrong role", "update_result")}, "payload_authentication_failed"),
])
async def test_workflow_description_does_not_trust_raw_values_or_claimed_context(response, reason):
    async with protected_client(lambda _: httpx.Response(200, json=response)) as client:
        with pytest.raises(PayloadProtectionError, match=f"^{reason}$"):
            await client.describe_workflow("wf")


async def test_migration_reader_accepts_a_plain_avro_envelope():
    body = {"output_envelope": serializer.envelope("old result")}
    reader = PayloadProtection({}, allow_plaintext=True)
    async with protected_client(lambda _: httpx.Response(200, json=body), configuration=reader) as client:
        assert (await client.describe_workflow("wf")).output == "old result"


async def test_unsupported_calls_refuse_before_transport():
    def unexpected_request(request: httpx.Request) -> Any:
        pytest.fail(f"unexpected {request.method} {request.url.path}")

    async with protected_client(unexpected_request) as client:
        for call in (
            client.append_message_stream("wf", "stream", "msg"),
            client.append_workflow_stream("wf", "r1", "stream", [WorkflowStreamAppendItem(payload_reference="uri")]),
            client.subscribe_workflow_stream("wf", "r1", "stream"),
            client.start_activity(activity_type="work", task_queue="q"),
            client.send_webhook_bridge_event("alert", action="signal", idempotency_key="id-1", target={}),
            client.complete_activity_task(task_id="t", activity_attempt_id="a", lease_owner="w", result="secret"),
        ):
            with pytest.raises(PayloadProtectionError, match="^payload_envelope_unsupported$"):
                await call
