"""New workflow starts send only deadlines the caller supplied."""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from durable_workflow import Client, PayloadProtection, PreparedPayloadCommand
from durable_workflow.sync import Client as SyncClient

TIMEOUT_FIELDS = ("execution_timeout_seconds", "run_timeout_seconds")
TIMEOUT_CASES = [
    pytest.param({}, {}, id="omitted"),
    pytest.param(dict.fromkeys(TIMEOUT_FIELDS), {}, id="explicit-none"),
    pytest.param(
        {"execution_timeout_seconds": 3600, "run_timeout_seconds": 600},
        {"execution_timeout_seconds": 3600, "run_timeout_seconds": 600},
        id="both-explicit",
    ),
    pytest.param({"execution_timeout_seconds": 900}, {"execution_timeout_seconds": 900}, id="execution-only"),
    pytest.param({"run_timeout_seconds": 120}, {"run_timeout_seconds": 120}, id="run-only"),
]


@pytest.fixture
def starts(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    bodies: list[dict[str, Any]] = []

    async def request(_http: httpx.AsyncClient, method: str, path: str, **kwargs: Any) -> httpx.Response:
        sent = httpx.Request(method, _http.base_url.copy_with(path=path))
        if path == "/api/cluster/info":
            return httpx.Response(200, request=sent, json={"capabilities": {"signal_with_start": True}})
        assert method == "POST"
        assert path in ("/api/workflows", "/api/workflows/wf/signal-with-start/wake")
        bodies.append(kwargs["json"])
        receipt = {"workflow_id": "wf", "workflow_type": "example", "run_id": "run"}
        return httpx.Response(201, request=sent, json=receipt)

    monkeypatch.setattr(httpx.AsyncClient, "request", request)
    return bodies


def protection(operation: str) -> PayloadProtection | None:
    if operation != "prepared":
        return None
    pytest.importorskip("nacl.bindings")
    return PayloadProtection({"test": bytes(range(32))}, active_key_id="test")


def deadline_fields(body: dict[str, Any]) -> dict[str, Any]:
    return {field: body[field] for field in TIMEOUT_FIELDS if field in body}


@pytest.mark.parametrize("operation", ["start", "atomic", "prepared"])
@pytest.mark.parametrize(("options", "expected"), TIMEOUT_CASES)
async def test_async_start_deadlines(
    starts: list[dict[str, Any]], operation: str, options: dict[str, Any], expected: dict[str, Any],
) -> None:
    async with Client("https://server.test", payload_protection=protection(operation)) as client:
        if operation == "start":
            await client.start_workflow(workflow_type="example", task_queue="q", workflow_id="wf", **options)
        elif operation == "atomic":
            await client.signal_with_start("wf", "wake", workflow_type="example", task_queue="q", **options)
        else:
            prepared = await client.prepare_signal_with_start(
                "wf", "wake", workflow_type="example", task_queue="q", **options,
            )
            stored = prepared.to_dict()
            assert deadline_fields(stored["start"]) == expected
            await client.send_prepared_command(PreparedPayloadCommand.from_dict(stored))

    (body,) = starts
    assert deadline_fields(body) == expected


@pytest.mark.parametrize("operation", ["start", "atomic", "prepared"])
@pytest.mark.parametrize(("options", "expected"), TIMEOUT_CASES)
def test_sync_start_deadlines(
    starts: list[dict[str, Any]], operation: str, options: dict[str, Any], expected: dict[str, Any],
) -> None:
    with SyncClient("https://server.test", payload_protection=protection(operation)) as client:
        if operation == "start":
            client.start_workflow(workflow_type="example", task_queue="q", workflow_id="wf", **options)
        elif operation == "atomic":
            client.signal_with_start("wf", "wake", workflow_type="example", task_queue="q", **options)
        else:
            prepared = client.prepare_signal_with_start(
                "wf", "wake", workflow_type="example", task_queue="q", **options,
            )
            stored = prepared.to_dict()
            assert deadline_fields(stored["start"]) == expected
            client.send_prepared_command(PreparedPayloadCommand.from_dict(stored))

    (body,) = starts
    assert deadline_fields(body) == expected
