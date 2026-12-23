from __future__ import annotations

import asyncio
import hashlib
import json
import sys
import textwrap
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest

from durable_workflow import (
    Client,
    PayloadProtection,
    PayloadProtectionError,
    PreparedPayloadCommand,
    ScheduleAction,
    ScheduleSpec,
    serializer,
)
from durable_workflow._payload_protection import ProtectionContext
from durable_workflow.client import WorkflowStreamAppendItem
from durable_workflow.errors import UnrecognizedUpdateOutcome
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


PLACEHOLDER = {"$type": "protected", "version": 1}


async def ask(command, answer):
    """What the client makes of one answer, in the shape in which the Server sends it."""
    named = {"workflow_id": "order", "run_id": "r1"}
    kind = "query_result" if command == "query" else "update_result"
    if command == "query":
        named |= {"query_name": "total"}
    else:
        named |= {"update_id": "u1", "update_name": "total", "update_status": "completed"}
    body = named | {"result": PLACEHOLDER, "result_envelope": protected("secret", kind)}
    body |= {"control_plane": body | {"operation": command}}
    body = answer(body) if answer else body

    async with protected_client(lambda _: httpx.Response(200, json=body)) as client:
        if command == "query":
            return (await client.query_workflow("order", "total"))["result"]
        if command == "update":
            return (await client.update_workflow("order", "total", wait_for="completed"))["result"]
        return await client.update_outcome("order", "u1")


COMMANDS = ["query", "update", "update read later"]


@pytest.mark.parametrize("command", COMMANDS)
async def test_the_server_s_placeholder_does_not_hide_the_encrypted_result(command):
    assert await ask(command, None) == "secret"


def body_kind(body):
    return "query_result" if "query_name" in body else "update_result"


def without(name):
    return lambda body: {key: value for key, value in body.items() if key != name}


def both(value):
    return lambda body: body | {"result": value, "control_plane": body["control_plane"] | {"result": value}}


@pytest.mark.parametrize("command", COMMANDS)
@pytest.mark.parametrize("answer, reason", [
    pytest.param(both(PLACEHOLDER | {"value": "x"}), "payload_protection_required", id="another field"),
    pytest.param(both({"$type": "protected", "version": 2}), "payload_protection_required", id="another version"),
    pytest.param(both({"$type": "protected", "version": True}), "payload_protection_required", id="true as version"),
    pytest.param(both({"$type": "protected"}), "payload_protection_required", id="no version"),
    pytest.param(both({"$type": "plain", "version": 1}), "payload_protection_required", id="another type"),
    pytest.param(lambda body: body | {"result": "text"}, "payload_protection_required", id="readable result"),
    pytest.param(
        lambda body: body | {"control_plane": body["control_plane"] | {"result": "text"}},
        "payload_protection_required", id="readable result in control_plane",
    ),
    pytest.param(without("result_envelope"), "payload_protection_required", id="placeholder alone"),
    pytest.param(
        lambda body: body | {"result_envelope": serializer.envelope("text")},
        "payload_protection_required", id="unencrypted envelope",
    ),
    pytest.param(
        lambda body: body | {"result_envelope": protected("secret", "workflow_result")},
        "payload_authentication_failed", id="envelope of another kind",
    ),
    pytest.param(
        lambda body: body | {"result_envelope": {"codec": "avro", "blob": WRITER.protect(
            "secret", ProtectionContext("elsewhere", body_kind(body)),
        )}},
        "payload_authentication_failed", id="envelope of another namespace",
    ),
])
async def test_a_result_that_is_not_certainly_encrypted_is_refused(command, answer, reason):
    with pytest.raises(PayloadProtectionError, match=f"^{reason}$"):
        await ask(command, answer)


@pytest.mark.parametrize("place", ["answer", "control_plane", "missing"])
@pytest.mark.parametrize("command, name", [
    ("query", "workflow_id"), ("query", "query_name"), ("query", "run_id"),
    ("update", "workflow_id"), ("update", "update_name"), ("update", "run_id"),
    ("update read later", "workflow_id"), ("update read later", "update_id"), ("update read later", "run_id"),
])
async def test_a_result_of_something_else_is_refused(command, name, place):
    def answer(body):
        if place == "missing":
            return without(name)(body)
        if place == "control_plane":
            return body | {"control_plane": body["control_plane"] | {name: "other"}}
        return body | {name: "other"}

    # The later read has its own error for an answer that names another update or workflow.
    unknown = command == "update read later" and (name, place) in {
        ("workflow_id", "answer"), ("update_id", "answer"), ("update_id", "missing"),
    }
    error = UnrecognizedUpdateOutcome if unknown else PayloadProtectionError
    with pytest.raises(error, match=None if unknown else "^payload_authentication_failed$"):
        await ask(command, answer)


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
            client.heartbeat_activity_task(task_id="t", activity_attempt_id="a", lease_owner="w", details={"value": 1}),
            client.fail_activity_task(
                task_id="t", activity_attempt_id="a", lease_owner="w", message="failed", details=1,
            ),
            client.complete_workflow_task(
                task_id="t", lease_owner="w", workflow_task_attempt=1,
                commands=[{"type": "complete_workflow", "result": serializer.envelope("plain")}],
            ),
            client.prepared_local_activity_operation(
                task_id="t", lease_owner="w", workflow_task_attempt=1, operation="prepare",
            ),
        ):
            with pytest.raises(PayloadProtectionError, match="^payload_envelope_unsupported$"):
                await call


async def test_prepared_signal_retries_after_process_restart_without_a_writer_key(tmp_path):
    sent = []
    captured_record = tmp_path / "signal.json"

    def lost_response(request):
        assert request.method == "POST"
        sent.append(request.content)
        raise httpx.ReadError("the admission response was lost", request=request)

    async with protected_client(lost_response) as client:
        prepared = await client.prepare_signal("workflow", "resume", args=["private input"], run_id="old-run")
        captured_record.write_text(json.dumps(prepared.to_dict()), encoding="utf-8")
        assert sent == []
        with pytest.raises(httpx.ReadError) as caught:
            await client.send_prepared_command(prepared)
        assert caught.value.request_id == prepared.request_id

    assert len(sent) == 3 and sent[0] == sent[1] == sent[2]
    record = captured_record.read_text(encoding="utf-8")
    assert "private input" not in record
    assert bytes(range(32)).hex() not in record
    assert json.loads(record)["boundary_kind"] == "signal_input"

    process = await asyncio.create_subprocess_exec(
        sys.executable, "-c", textwrap.dedent('''
            import asyncio
            import json
            import sys
            from pathlib import Path

            import httpx
            from durable_workflow import Client, PayloadProtection, PreparedPayloadCommand

            async def main():
                record = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
                command = PreparedPayloadCommand.from_dict(record)

                def respond(request):
                    assert request.method == "POST"
                    assert request.url.path == "/api/workflows/workflow/runs/old-run/signal/resume"
                    assert request.headers["x-namespace"] == command.namespace
                    print(request.content.hex())
                    return httpx.Response(202, json={"request_id": command.request_id, "retained": True})

                async with Client("https://server.test", namespace=command.namespace,
                                  payload_protection=PayloadProtection({})) as client:
                    await client._http.aclose()
                    client._http = httpx.AsyncClient(base_url=client.base_url, transport=httpx.MockTransport(respond))
                    receipt = await client.send_prepared_command(command)
                    assert receipt["retained"] is True

            asyncio.run(main())
        '''), str(captured_record), stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=30)
    except asyncio.TimeoutError:
        process.kill()
        await process.wait()
        raise
    assert process.returncode == 0, stderr.decode()
    assert bytes.fromhex(stdout.decode()) == sent[0]


async def test_restored_prepared_update_preserves_the_original_provider_reference(tmp_path):
    storage = LocalFilesystemExternalStorage(tmp_path)
    seen = []

    def respond(request):
        assert request.url.path == "/api/workflows/wf/update/change"
        body = json.loads(request.content)
        seen.append(body)
        return httpx.Response(200, json={
            "request_id": body["request_id"], "update_status": "completed",
            "result_envelope": protected({"success": True}, "update_result"),
        })

    async with protected_client(respond, external_storage=storage, external_storage_threshold_bytes=1) as client:
        prepared = await client.prepare_update(
            "wf", "change", args=[None, 2**63 - 1], wait_for="completed", wait_timeout_seconds=20,
        )
    record = json.loads(json.dumps(prepared.to_dict()))
    stored = record["input"]["external_storage"]
    payload = storage.get(stored["uri"])
    assert len(payload) == stored["size_bytes"]
    assert hashlib.sha256(payload).hexdigest() == stored["sha256"]
    assert WRITER.open(payload.decode("ascii"), ProtectionContext(NAMESPACE, "update_input")) == [None, 2**63 - 1]
    assert seen == []

    reader = PayloadProtection({"test": bytes(range(32))})
    async with protected_client(respond, configuration=reader) as new_client:
        receipt = await new_client.send_prepared_command(PreparedPayloadCommand.from_dict(record))
    assert receipt["result"] == {"success": True}
    assert len(seen) == 1
    assert seen[0] == {
        "input": record["input"], "request_id": prepared.request_id,
        "wait_for": "completed", "wait_timeout_seconds": 20,
    }


async def test_prepared_command_rejects_wrong_authority_and_nonprotected_records():
    def unexpected_http(request):
        pytest.fail(f"unexpected {request.method} {request.url.path}")

    async with protected_client(unexpected_http) as client:
        command = await client.prepare_signal("wf", "wake", args=[True])
        record = command.to_dict()
        with pytest.raises(PayloadProtectionError, match="^payload_envelope_unsupported$"):
            PreparedPayloadCommand.from_dict(record | {"input": serializer.envelope([True])})
        with pytest.raises(ValueError, match="boundary does not match"):
            PreparedPayloadCommand.from_dict(record | {"boundary_kind": "query_input"})
        with pytest.raises(ValueError, match="unsupported prepared payload command record"):
            PreparedPayloadCommand.from_dict(record | {"token": "must never be accepted"})
        with pytest.raises(ValueError, match="nonempty path segment"):
            await client.prepare_signal("wf", "..", args=[True])
        client.namespace = "different"
        with pytest.raises(PayloadProtectionError, match="^payload_authentication_failed$"):
            await client.send_prepared_command(command)


async def test_prepared_signal_with_start_recovers_the_two_sealed_inputs_after_a_lost_reply():
    captured = []

    def lost(request):
        assert request.url.path == "/api/workflows/wf/signal-with-start/receive"
        captured.append(json.loads(request.content))
        raise httpx.ReadError("lost response", request=request)

    def retained(request):
        assert request.url.path == "/api/workflows/wf/signal-with-start/receive"
        captured.append(json.loads(request.content))
        return httpx.Response(201, json={"retained": True, "namespace": NAMESPACE})

    async with protected_client(lost) as writer:
        command = await writer.prepare_signal_with_start(
            "wf", "receive", workflow_type="echo", task_queue="q", input=[-(2**63), None, "private λ"],
            request_id="atomic", closed_run_policy="start_new_run", business_key="business-1",
        )
        persisted = json.dumps(command.to_dict())
        assert "private" not in persisted
        with pytest.raises(httpx.ReadError) as caught:
            await writer.send_prepared_command(command)
        assert caught.value.request_id == "atomic"

    restored = PreparedPayloadCommand.from_dict(json.loads(persisted))
    async with protected_client(retained, PayloadProtection({"test": bytes(range(32))})) as reader:
        assert (await reader.send_prepared_command(restored))["retained"] is True
        request_count = len(captured)
        swapped = json.loads(persisted)
        swapped["signal_input"] = swapped["input"]
        with pytest.raises(PayloadProtectionError, match="payload_authentication_failed"):
            await reader.send_prepared_command(PreparedPayloadCommand.from_dict(swapped))
        assert len(captured) == request_count

    assert captured[0] == captured[-1]
    assert open_request(captured[-1]["input"], "workflow_input") == [-(2**63), None, "private λ"]
    assert open_request(captured[-1]["signal_input"], "signal_input") == []
    assert captured[-1]["closed_run_policy"] == "start_new_run"
    assert captured[-1]["business_key"] == "business-1"


async def test_prepared_signal_transport_never_retries_under_a_changed_namespace():
    namespaces = []

    def lose_response(request):
        namespaces.append(request.headers["x-namespace"])
        client.namespace = "changed-after-admission"
        raise httpx.ReadError("response lost", request=request)

    async with protected_client(lose_response) as client:
        command = await client.prepare_signal("wf", "wake")
        with pytest.raises(PayloadProtectionError, match="^payload_authentication_failed$") as caught:
            await client.send_prepared_command(command)
        assert caught.value.request_id == command.request_id
    assert namespaces == [NAMESPACE]
