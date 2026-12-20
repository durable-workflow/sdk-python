from __future__ import annotations

import json
import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from durable_workflow import serializer
from durable_workflow.client import (
    CONTROL_PLANE_VERSION,
    PORTABLE_WORKER_AFFINITY_CAPABILITY_MANIFEST,
    PROTOCOL_VERSION,
    Client,
    NexusOperationResult,
    ScheduleAction,
    ScheduleSpec,
    WorkflowExecution,
    WorkflowHandle,
)
from durable_workflow.errors import (
    DurableWorkflowError,
    InvalidArgument,
    NexusOperationFailed,
    QueryFailed,
    RuntimeCapabilityUnsupported,
    RuntimeDiscoveryUnavailable,
    ServerError,
    SignalFailed,
    Unauthorized,
    UpdateFailed,
    UpdateRejected,
    WorkflowAlreadyStarted,
    WorkflowNotFound,
)
from durable_workflow.retry_policy import TransportRetryPolicy

SYNTHETIC_EXTERNAL_CAPABILITY_MANIFEST = {
    "local_activities": {
        "supported": False,
        "minimum_protocol_version": "1.18",
        "reason": "external_test_worker_does_not_execute_record_local_activity",
    },
    "worker_sessions": {
        "supported": False,
        "minimum_protocol_version": "1.18",
        "reason": "external_test_worker_has_no_session_lifecycle",
    },
    "sticky_execution": {
        "supported": False,
        "minimum_protocol_version": "1.18",
        "reason": "external_test_worker_uses_complete_durable_history_replay",
    },
}


def _mock_response(status: int = 200, json_data: dict | None = None, text: str = "") -> httpx.Response:
    content = json.dumps(json_data).encode() if json_data is not None else text.encode()
    return httpx.Response(
        status_code=status,
        content=content,
        headers={"content-type": "application/json"} if json_data is not None else {},
        request=httpx.Request("GET", "http://test"),
    )


def _supported_runtime_info() -> dict[str, object]:
    return {
        "control_plane": {
            "request_contract": {
                "operations": {
                    "update": {
                        "fields": {
                            "wait_for": {"canonical_values": ["accepted", "completed"]},
                        },
                    },
                },
            },
        },
        "worker_protocol": {
            "server_capabilities": {"query_tasks": True},
        },
    }


@pytest.fixture
def client() -> Client:
    result = Client("http://localhost:8080", token="test-token", namespace="ns1")
    result._cluster_info = _supported_runtime_info()
    return result


class TestClientBaseUrl:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("base_url", "expected"),
        [
            pytest.param(
                "http://localhost:8080/",
                "http://localhost:8080",
                id="self-hosted-root",
            ),
            pytest.param(
                "https://self-hosted.example/durable-workflow/",
                "https://self-hosted.example/durable-workflow",
                id="self-hosted-path-prefix",
            ),
            pytest.param(
                "https://cloud.example/api/runtime/v1/namespaces/acme/",
                "https://cloud.example/api/runtime/v1/namespaces/acme",
                id="managed-runtime-prefix",
            ),
        ],
    )
    async def test_accepts_server_and_runtime_prefixes(self, base_url: str, expected: str) -> None:
        client = Client(base_url)

        assert client.base_url == expected
        assert str(client._http.build_request("GET", "/api/health").url) == f"{expected}/api/health"

        await client.aclose()

    @pytest.mark.parametrize(
        "base_url",
        [
            pytest.param("http://localhost:8080/api", id="self-hosted"),
            pytest.param("http://localhost:8080/api/", id="self-hosted-trailing-slash"),
            pytest.param(
                "https://cloud.example/api/runtime/v1/namespaces/acme/api",
                id="managed-runtime",
            ),
            pytest.param(
                "https://cloud.example/api/runtime/v1/namespaces/acme/api/",
                id="managed-runtime-trailing-slash",
            ),
        ],
    )
    def test_rejects_sdk_owned_api_suffix(self, base_url: str) -> None:
        with pytest.raises(ValueError, match=r"remove the trailing '/api'"):
            Client(base_url)

    @pytest.mark.parametrize(
        "base_url",
        [
            pytest.param("http://localhost:8080?region=local", id="self-hosted-query"),
            pytest.param(
                "https://cloud.example/api/runtime/v1/namespaces/acme#workers",
                id="managed-runtime-fragment",
            ),
        ],
    )
    def test_rejects_query_and_fragment(self, base_url: str) -> None:
        with pytest.raises(ValueError, match="query or fragment"):
            Client(base_url)


class TestHeaders:
    def test_control_plane_headers(self, client: Client) -> None:
        h = client._headers(worker=False)
        assert h["Authorization"] == "Bearer test-token"
        assert h["X-Namespace"] == "ns1"
        assert h["X-Durable-Workflow-Control-Plane-Version"] == CONTROL_PLANE_VERSION

    def test_worker_headers(self, client: Client) -> None:
        h = client._headers(worker=True)
        assert PROTOCOL_VERSION == "1.20"
        assert h["X-Durable-Workflow-Protocol-Version"] == PROTOCOL_VERSION
        assert "X-Durable-Workflow-Control-Plane-Version" not in h

    def test_explicit_previous_worker_protocol(self, client: Client, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", "1.19")
        assert client._headers(worker=True)["X-Durable-Workflow-Protocol-Version"] == "1.19"
        assert client._headers(worker=False)["X-Durable-Workflow-Control-Plane-Version"] == "2"

    def test_conformance_protocol_header_overrides(self, client: Client, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DURABLE_WORKFLOW_CONTROL_PLANE_VERSION", "3")
        monkeypatch.setenv("DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", "2.0")

        h = client._headers(worker=False)
        assert h["X-Durable-Workflow-Control-Plane-Version"] == "3"

        worker_headers = client._headers(worker=True)
        assert worker_headers["X-Durable-Workflow-Protocol-Version"] == "2.0"

    def test_no_token(self) -> None:
        c = Client("http://localhost:8080")
        h = c._headers()
        assert "Authorization" not in h

    def test_plane_scoped_tokens(self) -> None:
        c = Client(
            "http://localhost:8080",
            token="legacy-token",
            control_token="operator-token",
            worker_token="worker-token",
        )

        control_headers = c._headers(worker=False)
        worker_headers = c._headers(worker=True)

        assert control_headers["Authorization"] == "Bearer operator-token"
        assert worker_headers["Authorization"] == "Bearer worker-token"

    @pytest.mark.asyncio
    async def test_worker_request_rejects_control_only_token_before_transport(self) -> None:
        client = Client("http://localhost:8080", control_token="operator-token")

        with (
            patch.object(client._http, "request", new_callable=AsyncMock) as request,
            pytest.raises(ValueError, match="worker_token or the shared token"),
        ):
            await client.register_worker(
                worker_id="worker-1",
                task_queue="orders",
                capability_manifest=PORTABLE_WORKER_AFFINITY_CAPABILITY_MANIFEST,
            )

        request.assert_not_awaited()
        await client.aclose()

    @pytest.mark.asyncio
    async def test_control_request_rejects_worker_only_token_before_transport(self) -> None:
        client = Client("http://localhost:8080", worker_token="worker-token")

        with (
            patch.object(client._http, "request", new_callable=AsyncMock) as request,
            pytest.raises(ValueError, match="control_token or the shared token"),
        ):
            await client.list_namespaces()

        request.assert_not_awaited()
        await client.aclose()

    @pytest.mark.asyncio
    async def test_shared_token_authorizes_both_protocol_planes(self) -> None:
        client = Client("http://localhost:8080", token="shared-token", namespace="orders")
        responses = [
            _mock_response(200, {"version": "2.0.0"}),
            _mock_response(200, {"worker_id": "worker-1", "acknowledged": True}),
        ]

        with patch.object(client._http, "request", new_callable=AsyncMock, side_effect=responses) as request:
            await client.get_cluster_info()
            await client.heartbeat_worker(worker_id="worker-1")

        control_headers = request.await_args_list[0].kwargs["headers"]
        worker_headers = request.await_args_list[1].kwargs["headers"]
        assert control_headers["Authorization"] == "Bearer shared-token"
        assert control_headers["X-Durable-Workflow-Control-Plane-Version"] == CONTROL_PLANE_VERSION
        assert worker_headers["Authorization"] == "Bearer shared-token"
        assert worker_headers["X-Durable-Workflow-Protocol-Version"] == PROTOCOL_VERSION

        await client.aclose()


class TestNexusOperations:
    @pytest.mark.asyncio
    async def test_execute_nexus_operation_records_request_and_evidence(self, client: Client) -> None:
        resp = _mock_response(200, {
            "accepted": True,
            "service_call_id": "svc-call-1",
            "status": "completed",
            "operation_name": "greet",
            "caller_workflow_instance_id": "wf-caller",
            "caller_workflow_run_id": "run-caller",
            "result": {"greeting": "hello Ada"},
        })

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.execute_nexus_operation(
                "greeter",
                "shared",
                "greet",
                ["Ada"],
                mode="sync",
                wait_for="completed",
                wait_timeout_seconds=30,
                idempotency_key="idem-1",
                caller_workflow_instance_id="wf-caller",
                caller_workflow_run_id="run-caller",
                service_sdk_language="workflow-php",
                artifact_tuple={"sdk-python": "0.4.95", "workflow": "2.0.0-alpha.249"},
                published_artifact_worker_execution=True,
            )

        assert isinstance(result, NexusOperationResult)
        assert result.service_call_id == "svc-call-1"
        assert result.caller_sdk_language == "sdk-python"
        assert result.service_sdk_language == "workflow-php"
        assert result.result == {"greeting": "hello Ada"}
        assert mock.call_args.args[:2] == (
            "POST",
            "/api/service-endpoints/greeter/services/shared/operations/greet/execute",
        )
        body = mock.call_args.kwargs["json"]
        assert body["payload_codec"] == "avro"
        assert serializer.decode(body["arguments"], codec=body["payload_codec"]) == ["Ada"]
        assert body["mode_override"] == "sync"
        assert body["wait_for"] == "completed"
        assert body["idempotency_key"] == "idem-1"
        assert body["caller_namespace"] == "ns1"
        assert body["caller_workflow_instance_id"] == "wf-caller"
        assert body["caller_workflow_run_id"] == "run-caller"

        recorded = result.to_recorded_payload()
        assert recorded["caller_workflow_instance_id"] == "wf-caller"
        assert recorded["caller_workflow_run_id"] == "run-caller"
        assert recorded["caller_sdk_language"] == "sdk-python"
        assert recorded["service_sdk_language"] == "workflow-php"
        assert recorded["operation_name"] == "greet"
        assert serializer.decode(recorded["request_payload"]["arguments"], codec="avro") == ["Ada"]
        assert recorded["response_or_failure_surface"]["result"] == {"greeting": "hello Ada"}
        assert recorded["service_call_id"] == "svc-call-1"
        assert recorded["artifact_tuple"]["sdk-python"] == "0.4.95"
        assert recorded["published_artifact_worker_execution"] is True

    @pytest.mark.asyncio
    async def test_execute_nexus_operation_preserves_typed_failure(self, client: Client) -> None:
        resp = _mock_response(409, {
            "accepted": False,
            "service_call_id": "svc-call-failed",
            "status": "failed",
            "outcome": "handler_failed",
            "operation_name": "fail",
            "service_error_type": "SharedGreeterUnavailable",
            "caller_observed_error_type": "SharedGreeterUnavailable",
            "typed_error_message": "shared greeter is unavailable",
        })

        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(NexusOperationFailed) as exc,
        ):
            await client.execute_nexus_operation(
                "greeter",
                "shared",
                "fail",
                ["Ada"],
                wait_for="completed",
                idempotency_key="idem-failed",
                service_sdk_language="workflow-php",
            )

        assert exc.value.service_call_id == "svc-call-failed"
        assert exc.value.service_error_type == "SharedGreeterUnavailable"
        assert exc.value.caller_observed_error_type == "SharedGreeterUnavailable"
        assert exc.value.typed_error_message == "shared greeter is unavailable"

    @pytest.mark.asyncio
    async def test_execute_nexus_operation_can_return_typed_failure_result(self, client: Client) -> None:
        resp = _mock_response(409, {
            "accepted": False,
            "service_call_id": "svc-call-failed",
            "status": "failed",
            "service_error_type": "DomainFailure",
            "typed_error_message": "domain failure",
        })

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp):
            result = await client.execute_nexus_operation(
                "greeter",
                "shared",
                "fail",
                ["Ada"],
                raise_on_failure=False,
            )

        assert result.is_failure is True
        assert result.service_error_type == "DomainFailure"
        assert result.to_recorded_payload()["typed_error_message"] == "domain failure"


class TestStartWorkflow:
    @pytest.mark.asyncio
    async def test_success(self, client: Client) -> None:
        resp = _mock_response(201, {
            "workflow_id": "wf-1",
            "run_id": "run-1",
            "workflow_type": "greeter",
            "namespace": "ns1",
            "status": "running",
        })
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            handle = await client.start_workflow(
                workflow_type="greeter",
                task_queue="q1",
                workflow_id="wf-1",
                input=["hello"],
            )
            assert isinstance(handle, WorkflowHandle)
            assert handle.workflow_id == "wf-1"
            assert handle.run_id == "run-1"
            call_args = mock.call_args
            body = call_args.kwargs.get("json") or call_args[1].get("json")
            assert body["workflow_type"] == "greeter"
            assert body["input"]["codec"] == "avro"
            assert serializer.decode(body["input"]["blob"], codec="avro") == ["hello"]

    @pytest.mark.asyncio
    async def test_start_request_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-start-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        expected = sdk["expected_body"]
        envelope_contract = sdk["payload_envelope"]

        resp = _mock_response(201, {
            "workflow_id": fixture["semantic_body"]["workflow_id"],
            "run_id": "run-polyglot-231",
            "workflow_type": fixture["semantic_body"]["workflow_type"],
            "namespace": "ns1",
            "status": "running",
        })

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            handle = await client.start_workflow(**sdk["kwargs"])

        assert handle.workflow_id == fixture["semantic_body"]["workflow_id"]

        call_args = mock.call_args
        assert call_args.args[0] == fixture["request"]["method"]
        assert call_args.args[1] == f"/api{fixture['request']['path']}"
        body = call_args.kwargs.get("json") or call_args[1].get("json")

        for field, value in expected.items():
            assert body[field] == value

        envelope = body[envelope_contract["field"]]
        assert envelope["codec"] == envelope_contract["codec"]
        assert serializer.decode(envelope["blob"], codec=envelope["codec"]) == envelope_contract["decoded"]

        semantic = fixture["semantic_body"]
        for field in ["workflow_type", "workflow_id", "task_queue", "memo", "search_attributes", "duplicate_policy"]:
            assert body[field] == semantic[field]

    @pytest.mark.asyncio
    async def test_warns_when_start_input_approaches_payload_limit(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        client = Client(
            "http://localhost:8080",
            token="test-token",
            namespace="ns1",
            payload_size_limit_bytes=10,
            payload_size_warning_threshold_percent=50,
        )
        resp = _mock_response(201, {
            "workflow_id": "wf-1",
            "run_id": "run-1",
            "workflow_type": "greeter",
        })

        with (
            caplog.at_level(logging.WARNING, logger="durable_workflow.serializer"),
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
        ):
            await client.start_workflow(
                workflow_type="greeter",
                task_queue="q1",
                workflow_id="wf-1",
                input=["this payload is intentionally large"],
            )

        payload = caplog.records[0].durable_workflow_payload
        assert payload["kind"] == "workflow_input"
        assert payload["workflow_id"] == "wf-1"
        assert payload["task_queue"] == "q1"
        assert payload["namespace"] == "ns1"
        assert payload["threshold_bytes"] == 5
        await client.aclose()

    @pytest.mark.asyncio
    async def test_warns_when_search_attributes_approach_payload_limit(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        client = Client(
            "http://localhost:8080",
            namespace="ns1",
            payload_size_limit_bytes=10,
            payload_size_warning_threshold_percent=50,
        )
        resp = _mock_response(201, {
            "workflow_id": "wf-1",
            "run_id": "run-1",
            "workflow_type": "greeter",
        })

        with (
            caplog.at_level(logging.WARNING, logger="durable_workflow.serializer"),
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
        ):
            await client.start_workflow(
                workflow_type="greeter",
                task_queue="q1",
                workflow_id="wf-1",
                search_attributes={"CustomerId": "customer-" + ("x" * 20)},
            )

        payloads = [record.durable_workflow_payload for record in caplog.records]
        search_payload = next(payload for payload in payloads if payload["kind"] == "search_attributes")
        assert search_payload["workflow_id"] == "wf-1"
        assert search_payload["task_queue"] == "q1"
        assert search_payload["codec"] == "http-json"
        await client.aclose()

    @pytest.mark.asyncio
    async def test_duplicate_raises(self, client: Client) -> None:
        resp = _mock_response(409, {"reason": "duplicate_not_allowed", "message": "dup"})
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(WorkflowAlreadyStarted),
        ):
            await client.start_workflow(
                workflow_type="greeter", task_queue="q1", workflow_id="wf-1"
            )

    @pytest.mark.asyncio
    async def test_priority_and_fairness_are_forwarded_on_start(self, client: Client) -> None:
        resp = _mock_response(201, {
            "workflow_id": "wf-prio",
            "run_id": "run-prio",
            "workflow_type": "greeter",
        })
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.start_workflow(
                workflow_type="greeter",
                task_queue="shared",
                workflow_id="wf-prio",
                priority=1,
                fairness_key="tenant-a",
                fairness_weight=3,
            )

        body = mock.call_args.kwargs.get("json") or mock.call_args[1].get("json")
        assert body["priority"] == 1
        assert body["fairness_key"] == "tenant-a"
        assert body["fairness_weight"] == 3

    @pytest.mark.asyncio
    async def test_build_id_and_compatibility_are_forwarded_on_start(self, client: Client) -> None:
        resp = _mock_response(201, {
            "workflow_id": "wf-build",
            "run_id": "run-build",
            "workflow_type": "greeter",
        })
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.start_workflow(
                workflow_type="greeter",
                task_queue="shared",
                workflow_id="wf-build",
                build_id="php-v1",
                compatibility="ignored-when-build-id-present",
            )

        body = mock.call_args.kwargs.get("json") or mock.call_args[1].get("json")
        assert body["build_id"] == "php-v1"
        assert body["compatibility"] == "ignored-when-build-id-present"

    @pytest.mark.asyncio
    async def test_priority_and_fairness_are_omitted_when_unset(self, client: Client) -> None:
        resp = _mock_response(201, {
            "workflow_id": "wf-nopri",
            "run_id": "run-nopri",
            "workflow_type": "greeter",
        })
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.start_workflow(
                workflow_type="greeter",
                task_queue="shared",
                workflow_id="wf-nopri",
            )

        body = mock.call_args.kwargs.get("json") or mock.call_args[1].get("json")
        # Server-version skew: callers that don't opt in must not send the fields
        # so the server defaults (priority=5, no fairness key) take effect.
        assert "priority" not in body
        assert "fairness_key" not in body
        assert "fairness_weight" not in body


class TestDescribeWorkflow:
    @pytest.mark.asyncio
    async def test_success(self, client: Client) -> None:
        resp = _mock_response(200, {
            "workflow_id": "wf-1",
            "run_id": "run-1",
            "workflow_type": "greeter",
            "status": "running",
        })
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp):
            desc = await client.describe_workflow("wf-1")
            assert isinstance(desc, WorkflowExecution)
            assert desc.status == "running"

    @pytest.mark.asyncio
    async def test_describe_request_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-describe-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]

        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            desc = await client.describe_workflow(**sdk["args"])

        call_args = mock.call_args
        assert call_args.args[0] == fixture["request"]["method"]
        assert call_args.args[1] == f"/api{fixture['request']['path']}"
        assert call_args.kwargs.get("json") is None

        semantic = fixture["semantic_body"]
        response = fixture["response_body"]
        assert sdk["args"]["workflow_id"] == semantic["workflow_id"]
        assert desc.workflow_id == semantic["workflow_id"]
        assert desc.run_id == response["run_id"]
        assert desc.workflow_type == response["workflow_type"]
        assert desc.namespace == response["namespace"]
        assert desc.task_queue == response["task_queue"]
        assert desc.status == response["status"]
        assert desc.payload_codec == response["payload_codec"]
        assert desc.input == response["input"]
        assert desc.memo == response["memo"]
        assert desc.search_attributes == response["search_attributes"]

    @pytest.mark.asyncio
    async def test_envelope_fields(self, client: Client) -> None:
        input_envelope = serializer.envelope(["Ada"], codec="avro")
        output_envelope = serializer.envelope({"greeting": "Hello, Ada!"}, codec="avro")
        resp = _mock_response(200, {
            "workflow_id": "wf-1",
            "run_id": "run-1",
            "workflow_type": "greeter",
            "status": "completed",
            "input": ["Ada"],
            "output": {"greeting": "Hello, Ada!"},
            "input_envelope": input_envelope,
            "output_envelope": output_envelope,
            "payload_codec": "avro",
        })
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp):
            desc = await client.describe_workflow("wf-1")
            assert desc.input == ["Ada"]
            assert desc.output == {"greeting": "Hello, Ada!"}
            assert desc.payload_codec == "avro"

    @pytest.mark.asyncio
    async def test_envelope_fields_decode_in_one_batch(self, client: Client) -> None:
        input_envelope = serializer.envelope(["Ada"], codec="avro")
        output_envelope = serializer.envelope({"greeting": "Hello, Ada!"}, codec="avro")
        resp = _mock_response(200, {
            "workflow_id": "wf-1",
            "run_id": "run-1",
            "workflow_type": "greeter",
            "status": "completed",
            "input_envelope": input_envelope,
            "output_envelope": output_envelope,
        })

        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            patch.object(
                serializer,
                "decode_envelopes",
                return_value=[["Ada"], {"greeting": "Hello, Ada!"}],
            ) as decode_envelopes,
        ):
            desc = await client.describe_workflow("wf-1")

        decode_envelopes.assert_called_once_with(
            [
                input_envelope,
                output_envelope,
            ],
            external_storage=client.external_storage,
            external_storage_cache=client.external_storage_cache,
        )
        assert desc.input == ["Ada"]
        assert desc.output == {"greeting": "Hello, Ada!"}

    @pytest.mark.asyncio
    async def test_not_found(self, client: Client) -> None:
        resp = _mock_response(404, {"reason": "workflow_not_found", "message": "not found"})
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(WorkflowNotFound),
        ):
            await client.describe_workflow("wf-missing")


class TestGetHistory:
    @pytest.mark.asyncio
    async def test_history_request_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-history-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]

        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            history = await client.get_history(**sdk["args"])

        call_args = mock.call_args
        assert call_args.args[0] == fixture["request"]["method"]
        assert call_args.args[1] == f"/api{fixture['request']['path']}"
        assert call_args.kwargs.get("json") is None

        semantic = fixture["semantic_body"]
        assert sdk["args"]["workflow_id"] == semantic["workflow_id"]
        assert sdk["args"]["run_id"] == semantic["run_id"]
        assert history == fixture["response_body"]

    @pytest.mark.asyncio
    async def test_history_export_request_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-history-export-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]

        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            bundle = await client.export_history(**sdk["args"])

        call_args = mock.call_args
        assert call_args.args[0] == fixture["request"]["method"]
        assert call_args.args[1] == f"/api{fixture['request']['path']}"
        assert call_args.kwargs.get("json") is None

        semantic = fixture["semantic_body"]
        assert sdk["args"]["workflow_id"] == semantic["workflow_id"]
        assert sdk["args"]["run_id"] == semantic["run_id"]
        assert bundle["schema"] == semantic["schema"]
        assert bundle["workflow"]["instance_id"] == semantic["workflow_id"]
        assert bundle["workflow"]["run_id"] == semantic["run_id"]
        assert len(bundle["history_events"]) == semantic["event_count"]
        assert bundle["history_events"][0]["type"] == "WorkflowStarted"
        assert bundle["history_events"][0]["recorded_at"] == "2026-04-22T06:24:00Z"
        assert "events" not in bundle
        assert "event_type" not in bundle["history_events"][0]
        assert "timestamp" not in bundle["history_events"][0]
        assert bundle == fixture["response_body"]


class TestWorkflowRunVisibility:
    @pytest.mark.asyncio
    async def test_list_runs_request_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-list-runs-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]

        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.list_workflow_runs(**sdk["args"])

        call_args = mock.call_args
        assert call_args.args[0] == fixture["request"]["method"]
        assert call_args.args[1] == f"/api{fixture['request']['path']}"
        assert call_args.kwargs.get("json") is None

        semantic = fixture["semantic_body"]
        assert sdk["args"]["workflow_id"] == semantic["workflow_id"]
        assert result.workflow_id == semantic["workflow_id"]
        assert result.run_count == semantic["run_count"]
        assert [run.run_id for run in result.runs] == semantic["run_ids"]
        assert result.runs[0].workflow_type == fixture["response_body"]["runs"][0]["workflow_type"]
        assert result.runs[1].is_current_run is True

    @pytest.mark.asyncio
    async def test_describe_run_request_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-show-run-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]

        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            run = await client.describe_workflow_run(**sdk["args"])

        call_args = mock.call_args
        assert call_args.args[0] == fixture["request"]["method"]
        assert call_args.args[1] == f"/api{fixture['request']['path']}"
        assert call_args.kwargs.get("json") is None

        semantic = fixture["semantic_body"]
        response = fixture["response_body"]
        assert sdk["args"]["workflow_id"] == semantic["workflow_id"]
        assert sdk["args"]["run_id"] == semantic["run_id"]
        assert run.workflow_id == semantic["workflow_id"]
        assert run.run_id == semantic["run_id"]
        assert run.workflow_type == response["workflow_type"]
        assert run.status == response["status"]
        assert run.status_bucket == response["status_bucket"]
        assert run.business_key == response["business_key"]
        assert run.memo == response["memo"]
        assert run.search_attributes == response["search_attributes"]
        assert run.actions == response["actions"]


class TestWorkflowHandleControlPlane:
    @pytest.mark.asyncio
    async def test_export_selects_revision_for_the_explicit_run(self, client: Client) -> None:
        handle = WorkflowHandle(client, workflow_id="wf-1", run_id="r1")
        response = _mock_response(200, {"schema_version": 3, "workflow_task_turns": []})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=response) as request:
            assert await handle.export_history(schema_version=3) == response.json()
        assert request.call_args.args[:2] == ("GET", "/api/workflows/wf-1/runs/r1/history/export?schema_version=3")

    @pytest.mark.asyncio
    async def test_explicit_export_refuses_a_different_revision(self, client: Client) -> None:
        response = _mock_response(200, {"schema_version": 2})
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=response),
            pytest.raises(DurableWorkflowError, match="did not return history export schema version 3"),
        ):
            await client.export_history("wf-1", "r1", schema_version=3)

    @pytest.mark.asyncio
    async def test_history_page_token_is_encoded(self, client: Client) -> None:
        response = _mock_response(200, {"events": [], "next_page_token": None})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=response) as request:
            page = await client.get_history("wf-1", "run-1", page_size=1000, next_page_token="opaque+/=")

        assert page["events"] == []
        assert request.call_args.args[1] == (
            "/api/workflows/wf-1/runs/run-1/history?page_size=1000&next_page_token=opaque%2B%2F%3D"
        )

    @pytest.mark.asyncio
    async def test_run_visibility_delegates_to_client(self, client: Client) -> None:
        handle = WorkflowHandle(client, workflow_id="wf-1", run_id="r1", workflow_type="greeter")
        client.get_history = AsyncMock(return_value={"events": []})
        client.export_history = AsyncMock(return_value={"schema": "durable.workflow.history.v2"})
        client.list_workflow_runs = AsyncMock(return_value="runs")
        client.describe_workflow_run = AsyncMock(return_value="run")

        assert await handle.get_history() == {"events": []}
        assert await handle.export_history() == {"schema": "durable.workflow.history.v2"}
        assert await handle.list_runs() == "runs"
        assert await handle.describe_run() == "run"

        client.get_history.assert_awaited_once_with("wf-1", "r1")
        client.export_history.assert_awaited_once_with("wf-1", "r1")
        client.list_workflow_runs.assert_awaited_once_with("wf-1")
        client.describe_workflow_run.assert_awaited_once_with("wf-1", "r1")

    @pytest.mark.asyncio
    async def test_run_specific_methods_require_run_id(self, client: Client) -> None:
        handle = WorkflowHandle(client, workflow_id="wf-1")

        with pytest.raises(ValueError, match="run_id is required"):
            await handle.get_history()
        with pytest.raises(ValueError, match="run_id is required"):
            await handle.export_history()
        with pytest.raises(ValueError, match="run_id is required"):
            await handle.describe_run()

    @pytest.mark.asyncio
    async def test_describe_run_accepts_explicit_run_id(self, client: Client) -> None:
        handle = WorkflowHandle(client, workflow_id="wf-1")
        client.describe_workflow_run = AsyncMock(return_value="run")

        assert await handle.describe_run("r2") == "run"
        client.describe_workflow_run.assert_awaited_once_with("wf-1", "r2")

    @pytest.mark.asyncio
    async def test_maintenance_delegates_to_client(self, client: Client) -> None:
        handle = WorkflowHandle(client, workflow_id="wf-1", run_id="r1", workflow_type="greeter")
        client.repair_workflow = AsyncMock(return_value="repair")
        client.redrive_workflow = AsyncMock(return_value="redrive")
        client.archive_workflow = AsyncMock(return_value="archive")

        assert await handle.repair() == "repair"
        assert await handle.redrive(request_id="retry-1") == "redrive"
        assert await handle.archive(reason="retention") == "archive"

        client.repair_workflow.assert_awaited_once_with("wf-1")
        client.redrive_workflow.assert_awaited_once_with("wf-1", "r1", request_id="retry-1")
        client.archive_workflow.assert_awaited_once_with("wf-1", reason="retention")

        with pytest.raises(ValueError, match="run_id is required"):
            await WorkflowHandle(client, workflow_id="wf-1").redrive()


class TestSignalWorkflow:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("use_handle", [False, True])
    async def test_signal_keeps_original_run_and_business_key(self, client: Client, use_handle: bool) -> None:
        seen = []

        def receive(request: httpx.Request) -> httpx.Response:
            seen.append(request)
            return httpx.Response(202, json={"outcome": "received"})

        await client._http.aclose()
        client._http = httpx.AsyncClient(base_url=client.base_url, transport=httpx.MockTransport(receive))
        async with client:
            if use_handle:
                handle = client.get_workflow_handle("invoice-42", run_id="original-run")
                await handle.signal("payment_recorded", ["payment-17"], request_id="payment:17")
            else:
                await client.signal_workflow("invoice-42", "payment_recorded", args=["payment-17"],
                                             run_id="original-run", request_id="payment:17")
        assert len(seen) == 1
        assert seen[0].url.path == "/api/workflows/invoice-42/runs/original-run/signal/payment_recorded"
        body = json.loads(seen[0].content)
        assert body["request_id"] == "payment:17"
        assert serializer.decode_envelope(body["input"]) == ["payment-17"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("run_id", ["", False, 1])
    async def test_invalid_run_pin_never_falls_back_to_current(self, client: Client, run_id: Any) -> None:
        with (
            patch.object(client._http, "request", new_callable=AsyncMock) as request,
            pytest.raises(ValueError, match="run_id"),
        ):
            await client.signal_workflow("invoice-42", "payment_recorded", run_id=run_id)
        request.assert_not_awaited()
        await client.aclose()

    @pytest.mark.asyncio
    async def test_signal(self, client: Client) -> None:
        resp = _mock_response(200, {"ok": True})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            receipt = await client.signal_workflow("wf-1", "my-signal", args=["data"])
            call_args = mock.call_args
            assert "/signal/my-signal" in call_args[0][1]
            body = call_args.kwargs.get("json") or call_args[1].get("json")
            assert body["input"]["codec"] == "avro"
            assert serializer.decode(body["input"]["blob"], codec="avro") == ["data"]
            assert receipt == {"ok": True, "request_id": body["request_id"]}

    @pytest.mark.asyncio
    async def test_signal_request_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-signal-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        expected = sdk["expected_body"]
        envelope_contract = sdk["payload_envelope"]

        resp = _mock_response(200, {"ok": True})

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.signal_workflow(**sdk["args"])

        call_args = mock.call_args
        assert call_args.args[0] == fixture["request"]["method"]
        assert call_args.args[1] == f"/api{fixture['request']['path']}"
        body = call_args.kwargs.get("json") or call_args[1].get("json")

        for field, value in expected.items():
            assert body[field] == value

        envelope = body[envelope_contract["field"]]
        assert envelope["codec"] == envelope_contract["codec"]
        assert serializer.decode(envelope["blob"], codec=envelope["codec"]) == envelope_contract["decoded"]

        semantic = fixture["semantic_body"]
        assert sdk["args"]["workflow_id"] == semantic["workflow_id"]
        assert sdk["args"]["signal_name"] == semantic["signal_name"]

    @pytest.mark.asyncio
    async def test_unknown_signal_raises_signal_failed(self, client: Client) -> None:
        resp = _mock_response(404, {"reason": "unknown_signal", "message": "signal [missing] not declared"})
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(SignalFailed) as excinfo,
        ):
            await client.signal_workflow("wf-1", "missing")

        assert excinfo.value.reason == "unknown_signal"
        assert excinfo.value.status == 404

    @pytest.mark.asyncio
    async def test_malformed_signal_payload_raises_signal_failed(self, client: Client) -> None:
        body = {
            "reason": "invalid_signal_arguments",
            "message": "signal argument validation failed",
            "validation_errors": {"n": ["The n argument must be an integer."]},
        }
        resp = _mock_response(422, body)
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(SignalFailed) as excinfo,
        ):
            await client.signal_workflow("wf-1", "increment", args=["not-an-int"])

        assert excinfo.value.reason == "invalid_signal_arguments"
        assert excinfo.value.status == 422
        assert excinfo.value.validation_errors == {"n": ["The n argument must be an integer."]}


class TestWebhookBridgeAdapters:
    @pytest.mark.asyncio
    async def test_start_workflow_bridge_event_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "bridge-webhook-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]

        resp = _mock_response(202, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            outcome = await client.send_webhook_bridge_event(**sdk["args"], **sdk["kwargs"])

        assert outcome.accepted is True
        assert outcome.outcome == "accepted"
        assert outcome.workflow_id == fixture["semantic_body"]["workflow_id"]
        assert outcome.control_plane_outcome == "started_new"
        assert outcome.target is not None
        assert outcome.target["business_key"] == fixture["semantic_body"]["target"]["business_key"]

        call_args = mock.call_args
        assert call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        body = call_args.kwargs.get("json") or call_args[1].get("json")
        assert body == sdk["expected_body"]

    @pytest.mark.asyncio
    async def test_signal_bridge_event_returns_rejected_outcome_for_422(self, client: Client) -> None:
        resp = _mock_response(422, {
            "schema": "durable-workflow.v2.bridge-adapter-outcome.contract",
            "version": 1,
            "adapter": "pagerduty",
            "action": "signal_workflow",
            "accepted": False,
            "outcome": "rejected",
            "reason": "unknown_target",
            "idempotency_key": "pagerduty-event-3003",
            "target": {
                "workflow_id": "wf-remediation-42",
                "signal_name": "incident_escalated",
            },
            "correlation": {
                "provider": "pagerduty",
                "event_type": "incident.triggered",
            },
        })

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp):
            outcome = await client.send_webhook_bridge_event(
                "pagerduty",
                action="signal_workflow",
                idempotency_key="pagerduty-event-3003",
                target={
                    "workflow_id": "wf-remediation-42",
                    "signal_name": "incident_escalated",
                },
                input={
                    "severity": "critical",
                    "service": "checkout",
                },
                correlation={
                    "provider": "pagerduty",
                    "event_type": "incident.triggered",
                },
            )

        assert outcome.accepted is False
        assert outcome.outcome == "rejected"
        assert outcome.reason == "unknown_target"
        assert outcome.idempotency_key == "pagerduty-event-3003"

    @pytest.mark.asyncio
    async def test_bridge_adapter_path_escapes_adapter_segment(self, client: Client) -> None:
        resp = _mock_response(202, {
            "schema": "durable-workflow.v2.bridge-adapter-outcome.contract",
            "version": 1,
            "adapter": "ops/foo",
            "action": "update_workflow",
            "accepted": True,
            "outcome": "accepted",
        })

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.send_webhook_bridge_event(
                "ops/foo",
                action="update_workflow",
                idempotency_key="evt-1",
                target={"workflow_id": "wf-1", "update_name": "acknowledge"},
            )

        assert mock.call_args.args[1] == "/api/bridge-adapters/webhook/ops%2Ffoo"


class TestCancelWorkflow:
    @pytest.mark.asyncio
    async def test_cancel(self, client: Client) -> None:
        resp = _mock_response(200, {"ok": True})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.cancel_workflow("wf-1", reason="test")
            call_args = mock.call_args
            assert "/cancel" in call_args[0][1]
            body = call_args.kwargs.get("json") or call_args[1].get("json")
            assert body["reason"] == "test"

    @pytest.mark.asyncio
    async def test_cancel_request_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-cancel-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]

        resp = _mock_response(200, {"ok": True})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.cancel_workflow(**sdk["args"])

        call_args = mock.call_args
        assert call_args.args[0] == fixture["request"]["method"]
        assert call_args.args[1] == f"/api{fixture['request']['path']}"
        body = call_args.kwargs.get("json") or call_args[1].get("json")

        assert body == sdk["expected_body"]
        assert body["reason"] == fixture["semantic_body"]["reason"]
        assert sdk["args"]["workflow_id"] == fixture["semantic_body"]["workflow_id"]


class TestTerminateWorkflow:
    @pytest.mark.asyncio
    async def test_terminate(self, client: Client) -> None:
        resp = _mock_response(200, {"ok": True})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.terminate_workflow("wf-1", reason="done")
            call_args = mock.call_args
            assert "/terminate" in call_args[0][1]

    @pytest.mark.asyncio
    async def test_terminate_request_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-terminate-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]

        resp = _mock_response(200, {"ok": True})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.terminate_workflow(**sdk["args"])

        call_args = mock.call_args
        assert call_args.args[0] == fixture["request"]["method"]
        assert call_args.args[1] == f"/api{fixture['request']['path']}"
        body = call_args.kwargs.get("json") or call_args[1].get("json")

        assert body == sdk["expected_body"]
        assert body["reason"] == fixture["semantic_body"]["reason"]
        assert sdk["args"]["workflow_id"] == fixture["semantic_body"]["workflow_id"]


class TestWorkflowMaintenanceCommands:
    @pytest.mark.asyncio
    async def test_redrive_returns_successor_and_sends_optional_request_id(self, client: Client) -> None:
        resp = _mock_response(202, {
            "workflow_id": "wf-1",
            "run_id": "run-2",
            "outcome": "redriven",
            "command_status": "accepted",
            "resume_step_sequence": 2,
        })
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.redrive_workflow("wf-1", "run-1", request_id="retry-1")

        assert mock.call_args.args == ("POST", "/api/workflows/wf-1/runs/run-1/redrive")
        assert mock.call_args.kwargs["json"] == {"request_id": "retry-1"}
        assert result.workflow_id == "wf-1"
        assert result.run_id == "run-2"
        assert result.outcome == "redriven"
        assert result.raw is not None and result.raw["resume_step_sequence"] == 2

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.redrive_workflow("wf-1", "run-1")
        assert mock.call_args.kwargs["json"] == {}

    @pytest.mark.asyncio
    async def test_redrive_rejection_is_not_reported_as_success(self, client: Client) -> None:
        resp = _mock_response(409, {"reason": "run_not_failed", "message": "Run is not failed."})
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(ServerError),
        ):
            await client.redrive_workflow("wf-1", "run-1")

    @pytest.mark.asyncio
    async def test_repair_request_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-repair-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]

        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.repair_workflow(**sdk["args"])

        call_args = mock.call_args
        assert call_args.args[0] == fixture["request"]["method"]
        assert call_args.args[1] == f"/api{fixture['request']['path']}"
        assert (call_args.kwargs.get("json") or call_args[1].get("json")) == sdk["expected_body"]

        assert result.workflow_id == fixture["semantic_body"]["workflow_id"]
        assert result.outcome == fixture["response_body"]["outcome"]
        assert result.command_status == fixture["response_body"]["command_status"]
        assert result.command_id == fixture["response_body"]["command_id"]

    @pytest.mark.asyncio
    async def test_archive_request_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-archive-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]

        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.archive_workflow(**sdk["args"])

        call_args = mock.call_args
        assert call_args.args[0] == fixture["request"]["method"]
        assert call_args.args[1] == f"/api{fixture['request']['path']}"
        body = call_args.kwargs.get("json") or call_args[1].get("json")

        assert body == sdk["expected_body"]
        assert body["reason"] == fixture["semantic_body"]["reason"]
        assert result.workflow_id == fixture["semantic_body"]["workflow_id"]
        assert result.outcome == fixture["response_body"]["outcome"]
        assert result.command_status == fixture["response_body"]["command_status"]
        assert result.command_id == fixture["response_body"]["command_id"]


class TestQueryWorkflow:
    @pytest.mark.asyncio
    async def test_discovers_query_task_support_before_first_query(self) -> None:
        client = Client("http://localhost:8080", token="test-token")
        responses = [
            _mock_response(200, _supported_runtime_info()),
            _mock_response(200, {"result": "active"}),
        ]
        with patch.object(
            client._http,
            "request",
            new_callable=AsyncMock,
            side_effect=responses,
        ) as request:
            result = await client.query_workflow("wf-1", "status")

        assert result == {"result": "active"}
        assert request.await_args_list[0].args[:2] == ("GET", "/api/cluster/info")
        assert request.await_args_list[1].args[:2] == (
            "POST",
            "/api/workflows/wf-1/query/status",
        )
        await client.aclose()

    @pytest.mark.asyncio
    async def test_explicitly_unsupported_query_tasks_raise_typed_error(self) -> None:
        client = Client("http://localhost:8080", token="test-token")
        info = {
            "worker_protocol": {
                "server_capabilities": {"query_tasks": False},
            },
        }

        with (
            patch.object(
                client._http,
                "request",
                new_callable=AsyncMock,
                return_value=_mock_response(200, info),
            ),
            pytest.raises(RuntimeCapabilityUnsupported) as exc_info,
        ):
            await client.query_workflow("wf-1", "status")

        assert exc_info.value.operation == "Client.query_workflow"
        assert (
            exc_info.value.capability
            == "worker_protocol.server_capabilities.query_tasks"
        )
        assert "Upgrade Server" in str(exc_info.value)
        await client.aclose()

    @pytest.mark.asyncio
    async def test_undiscoverable_query_support_raises_typed_error(self) -> None:
        client = Client("http://localhost:8080", token="test-token")
        with (
            patch.object(
                client._http,
                "request",
                new_callable=AsyncMock,
                return_value=_mock_response(200, {"version": "2.0.0"}),
            ),
            pytest.raises(RuntimeDiscoveryUnavailable) as exc_info,
        ):
            await client.query_workflow("wf-1", "status")

        assert exc_info.value.operation == "Client.query_workflow"
        assert "discovery authorization" in str(exc_info.value)
        await client.aclose()

    @pytest.mark.asyncio
    async def test_query(self, client: Client) -> None:
        resp = _mock_response(200, {"result": "active"})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp):
            result = await client.query_workflow("wf-1", "status")
            assert result == {"result": "active"}

    @pytest.mark.asyncio
    async def test_query_request_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-query-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        expected = sdk["expected_body"]
        envelope_contract = sdk["payload_envelope"]

        resp = _mock_response(200, {"result": {"status": "processing", "line_items": 3, "currency": "USD"}})

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.query_workflow(**sdk["args"])

        assert result["result"]["status"] == "processing"

        call_args = mock.call_args
        assert call_args.args[0] == fixture["request"]["method"]
        assert call_args.args[1] == f"/api{fixture['request']['path']}"
        body = call_args.kwargs.get("json") or call_args[1].get("json")

        for field, value in expected.items():
            assert body[field] == value

        envelope = body[envelope_contract["field"]]
        assert envelope["codec"] == envelope_contract["codec"]
        assert serializer.decode(envelope["blob"], codec=envelope["codec"]) == envelope_contract["decoded"]

        semantic = fixture["semantic_body"]
        assert sdk["args"]["workflow_id"] == semantic["workflow_id"]
        assert sdk["args"]["query_name"] == semantic["query_name"]

    @pytest.mark.asyncio
    async def test_query_not_found(self, client: Client) -> None:
        resp = _mock_response(404, {"reason": "query_not_found", "message": "query [status] not declared"})
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(QueryFailed),
        ):
            await client.query_workflow("wf-1", "status")

    @pytest.mark.asyncio
    async def test_worker_routed_unknown_query_raises_query_failed(self, client: Client) -> None:
        resp = _mock_response(404, {"reason": "rejected_unknown_query", "message": "unknown query 'status'"})
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(QueryFailed),
        ):
            await client.query_workflow("wf-1", "status")

    @pytest.mark.asyncio
    async def test_malformed_query_payload_raises_query_failed(self, client: Client) -> None:
        body = {
            "reason": "invalid_query_arguments",
            "message": "query argument validation failed",
            "validation_errors": {"n": ["The n argument must be an integer."]},
        }
        resp = _mock_response(422, body)
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(QueryFailed) as excinfo,
        ):
            await client.query_workflow("wf-1", "current", args=["not-an-int"])

        assert excinfo.value.reason == "invalid_query_arguments"
        assert excinfo.value.status == 422
        assert excinfo.value.body == body
        assert excinfo.value.validation_errors == {"n": ["The n argument must be an integer."]}

    @pytest.mark.asyncio
    async def test_query_rejected(self, client: Client) -> None:
        resp = _mock_response(409, {"reason": "query_rejected", "message": "workflow unavailable"})
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(QueryFailed),
        ):
            await client.query_workflow("wf-1", "status")

    @pytest.mark.asyncio
    async def test_worker_routed_query_unavailable_raises_query_failed(self, client: Client) -> None:
        resp = _mock_response(409, {"reason": "query_worker_unavailable", "message": "no worker"})
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(QueryFailed) as excinfo,
        ):
            await client.query_workflow("wf-1", "status")

        assert excinfo.value.reason == "query_worker_unavailable"

    @pytest.mark.asyncio
    async def test_worker_routed_query_incompatible_raises_query_failed(self, client: Client) -> None:
        resp = _mock_response(
            409,
            {
                "reason": "query_worker_incompatible",
                "message": "no compatible worker supports this workflow type",
            },
        )
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(QueryFailed) as excinfo,
        ):
            await client.query_workflow("wf-1", "status")

        assert excinfo.value.reason == "query_worker_incompatible"

    @pytest.mark.asyncio
    async def test_worker_routed_query_state_unavailable_raises_query_failed(self, client: Client) -> None:
        resp = _mock_response(
            409,
            {
                "reason": "query_workflow_state_unavailable",
                "message": "workflow state is not queryable yet",
            },
        )
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(QueryFailed) as excinfo,
        ):
            await client.query_workflow("wf-1", "status")

        assert excinfo.value.reason == "query_workflow_state_unavailable"

    @pytest.mark.asyncio
    async def test_worker_routed_query_timeout_raises_query_failed(self, client: Client) -> None:
        resp = _mock_response(504, {"reason": "query_worker_timeout", "message": "timed out"})
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(QueryFailed) as excinfo,
        ):
            await client.query_workflow("wf-1", "status")

        assert excinfo.value.reason == "query_worker_timeout"

    @pytest.mark.asyncio
    async def test_worker_routed_query_not_claimed_timeout_raises_query_failed(self, client: Client) -> None:
        resp = _mock_response(
            504,
            {
                "reason": "query_task_not_claimed",
                "message": "timed out waiting for a compatible worker to claim the query",
            },
        )
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(QueryFailed) as excinfo,
        ):
            await client.query_workflow("wf-1", "status")

        assert excinfo.value.reason == "query_task_not_claimed"

    @pytest.mark.asyncio
    async def test_worker_routed_query_execution_timeout_raises_query_failed(self, client: Client) -> None:
        resp = _mock_response(
            504,
            {
                "reason": "query_worker_execution_timeout",
                "message": "worker leased the query but did not complete it",
            },
        )
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(QueryFailed) as excinfo,
        ):
            await client.query_workflow("wf-1", "status")

        assert excinfo.value.reason == "query_worker_execution_timeout"


class TestListWorkflows:
    @pytest.mark.asyncio
    async def test_list(self, client: Client) -> None:
        resp = _mock_response(200, {
            "workflows": [
                {
                    "workflow_id": "wf-1",
                    "run_id": "r1",
                    "workflow_type": "greeter",
                    "status": "running",
                    "namespace": "ns1",
                    "task_queue": "q1",
                    "payload_codec": "avro",
                    "memo": {"source": "php-writer"},
                    "search_attributes": {
                        "customer_id": "cust-php-1",
                        "order_total_cents": 9200,
                        "discount_ratio": 0.125,
                        "is_vip": True,
                        "tags": ["urgent", "renewal"],
                    },
                },
                {"workflow_id": "wf-2", "run_id": "r2", "workflow_type": "greeter", "status": "completed"},
            ],
            "next_page_token": "abc",
        })
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp):
            result = await client.list_workflows(workflow_type="greeter", page_size=10)
            assert len(result.executions) == 2
            assert result.next_page_token == "abc"
            assert result.executions[0].workflow_id == "wf-1"
            assert result.executions[0].namespace == "ns1"
            assert result.executions[0].task_queue == "q1"
            assert result.executions[0].payload_codec == "avro"
            assert result.executions[0].memo == {"source": "php-writer"}
            assert result.executions[0].search_attributes == {
                "customer_id": "cust-php-1",
                "order_total_cents": 9200,
                "discount_ratio": 0.125,
                "is_vip": True,
                "tags": ["urgent", "renewal"],
            }

    @pytest.mark.asyncio
    async def test_list_request_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-list-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk_args = fixture["sdk_python"]["args"]

        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.list_workflows(**sdk_args)

        call_args = mock.call_args
        assert call_args.args[0] == fixture["request"]["method"]

        url = urlsplit(call_args.args[1])
        assert url.path == f"/api{fixture['request']['path']}"
        assert parse_qs(url.query) == {
            "workflow_type": [fixture["semantic_body"]["workflow_type"]],
            "status": [fixture["semantic_body"]["status"]],
            "query": [fixture["semantic_body"]["query"]],
            "page_size": [str(fixture["semantic_body"]["page_size"])],
        }

        assert [execution.workflow_id for execution in result.executions] == fixture["semantic_body"]["workflow_ids"]
        assert result.next_page_token == fixture["semantic_body"]["next_page_token"]


class TestNamespaces:
    @pytest.mark.asyncio
    async def test_list_namespaces_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "namespace-list-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.list_namespaces(**fixture["sdk_python"]["args"])

        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert [namespace.name for namespace in result.namespaces] == fixture["semantic_body"]["namespace_names"]

        retention_days = {namespace.name: namespace.retention_days for namespace in result.namespaces}
        assert retention_days == fixture["semantic_body"]["retention_days"]

    @pytest.mark.asyncio
    async def test_describe_namespace_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "namespace-describe-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.describe_namespace(**fixture["sdk_python"]["args"])

        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert result.name == fixture["semantic_body"]["name"]
        assert result.description == fixture["semantic_body"]["description"]
        assert result.retention_days == fixture["semantic_body"]["retention_days"]
        assert result.status == fixture["semantic_body"]["status"]
        assert result.default_activity_start_to_close_timeout_seconds is None

    @pytest.mark.asyncio
    async def test_create_namespace_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "namespace-create-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.create_namespace(**fixture["sdk_python"]["args"])

        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert mock.call_args.kwargs["json"] == fixture["request"]["body"]
        assert result.name == fixture["semantic_body"]["name"]
        assert result.retention_days == fixture["semantic_body"]["retention_days"]

    @pytest.mark.asyncio
    async def test_update_namespace_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "namespace-update-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.update_namespace(**fixture["sdk_python"]["args"])

        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert mock.call_args.kwargs["json"] == fixture["request"]["body"]
        assert result.description == fixture["semantic_body"]["description"]
        assert result.retention_days == fixture["semantic_body"]["retention_days"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("timeout", [120, None])
    async def test_create_and_update_namespace_send_remote_activity_deadline(
        self, client: Client, timeout: int | None
    ) -> None:
        name = "billing"
        field = "default_activity_start_to_close_timeout_seconds"
        effective_timeout = 3600 if timeout is None else timeout
        response = _mock_response(200, {"name": name, field: effective_timeout})

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=response) as mock:
            created = await client.create_namespace(name, default_activity_start_to_close_timeout_seconds=timeout)
            assert mock.call_args.args[:2] == ("POST", "/api/namespaces")
            assert mock.call_args.kwargs["json"][field] == timeout

            updated = await client.update_namespace(name, default_activity_start_to_close_timeout_seconds=timeout)
            assert mock.call_args.args[:2] == ("PUT", f"/api/namespaces/{name}")
            assert mock.call_args.kwargs["json"] == {field: timeout}

        assert created.default_activity_start_to_close_timeout_seconds == effective_timeout
        assert updated.default_activity_start_to_close_timeout_seconds == effective_timeout

    @pytest.mark.asyncio
    async def test_delete_namespace_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "namespace-delete-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.delete_namespace(**fixture["sdk_python"]["args"])

        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert mock.call_args.kwargs.get("json") is None
        assert result.name == fixture["semantic_body"]["name"]
        assert result.status == fixture["semantic_body"]["status"]
        assert result.deleted is not None
        assert sorted(result.deleted) == sorted(fixture["semantic_body"]["deleted_keys"])

    @pytest.mark.asyncio
    async def test_set_namespace_external_storage_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "namespace-set-storage-driver-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.set_namespace_external_storage(**fixture["sdk_python"]["args"])

        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert mock.call_args.kwargs["json"] == fixture["request"]["body"]
        assert result.name == fixture["semantic_body"]["namespace"]
        assert result.external_payload_storage is not None
        assert result.external_payload_storage.driver == fixture["semantic_body"]["driver"]
        assert result.external_payload_storage.enabled is fixture["semantic_body"]["enabled"]
        assert result.external_payload_storage.threshold_bytes == fixture["semantic_body"]["threshold_bytes"]
        assert dict(result.external_payload_storage.config) == {"uri": fixture["semantic_body"]["uri"]}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("method", "args", "reason"),
        [
            ("set_namespace_external_storage",
             {"name": "billing", "driver": "s3", "config": {"bucket": "dw-payloads"}},
             "development_external_storage_driver_unqualified"),
            ("test_external_storage",
             {"driver": "s3", "small_payload_bytes": 128, "large_payload_bytes": 1024},
             "storage_driver_unavailable"),
        ],
    )
    async def test_non_local_drivers_are_sent_as_given_and_native_refusals_are_typed(
        self, client: Client, method: str, args: dict[str, Any], reason: str,
    ) -> None:
        resp = _mock_response(422, {"reason": reason, "message": reason})

        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock,
            pytest.raises(InvalidArgument, match=reason),
        ):
            await getattr(client, method)(**args)

        sent = mock.call_args.kwargs["json"]
        assert sent["driver"] == "s3"
        if "config" in args:
            assert sent["config"] == args["config"]

    @pytest.mark.asyncio
    async def test_set_namespace_external_storage_accepts_deprecated_namespace_alias(
        self, client: Client
    ) -> None:
        resp = _mock_response(200, {"name": "billing"})

        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock,
            pytest.warns(DeprecationWarning, match="namespace.*deprecated"),
        ):
            await client.set_namespace_external_storage(namespace="billing", driver="local")

        assert mock.call_args.args[:2] == ("PUT", "/api/namespaces/billing/external-storage")

    @pytest.mark.asyncio
    async def test_set_namespace_external_storage_rejects_both_name_and_alias(
        self, client: Client
    ) -> None:
        with pytest.raises(TypeError, match="both 'name' and the deprecated alias"):
            await client.set_namespace_external_storage(
                "billing", namespace="other", driver="local"
            )

    @pytest.mark.asyncio
    async def test_set_namespace_external_storage_requires_name(self, client: Client) -> None:
        with pytest.raises(TypeError, match="missing required argument: 'name'"):
            await client.set_namespace_external_storage(driver="local")

    @pytest.mark.asyncio
    async def test_namespace_name_is_url_encoded(self, client: Client) -> None:
        resp = _mock_response(200, {"name": "billing reports"})

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.describe_namespace("billing reports")

        assert mock.call_args.args[:2] == ("GET", "/api/namespaces/billing%20reports")


class TestStorage:
    @pytest.mark.asyncio
    async def test_external_storage_probe_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "storage-test-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.test_external_storage(**fixture["sdk_python"]["args"])

        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert mock.call_args.kwargs["json"] == fixture["request"]["body"]
        assert result.status == fixture["semantic_body"]["status"]
        assert result.namespace == fixture["semantic_body"]["namespace"]
        assert result.driver == fixture["semantic_body"]["driver"]
        assert result.small_payload is not None
        assert result.small_payload.bytes == fixture["semantic_body"]["small_payload_bytes"]
        assert result.large_payload is not None
        assert result.large_payload.bytes == fixture["semantic_body"]["large_payload_bytes"]
        assert result.large_payload.reference_uri is None
        assert result.large_payload.reference_identity_sha256 == (
            fixture["semantic_body"]["large_payload_reference_identity_sha256"]
        )


class TestSystemMaintenance:
    @pytest.mark.asyncio
    async def test_repair_status_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = (
            Path(__file__).parent / "fixtures" / "control-plane" / "system-repair-status-parity.json"
        )
        fixture = json.loads(fixture_path.read_text())
        assert fixture["operation"] == "system.repair.status"
        sdk = fixture["sdk_python"]

        resp = _mock_response(200, fixture["response_body"])

        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=resp
        ) as mock:
            result = await client.repair_status(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"
        assert mock.call_args.kwargs.get("json") is None

        assert result == fixture["response_body"]

        semantic = fixture["semantic_body"]
        candidates = result["candidates"]
        assert candidates["total_candidates"] == semantic["total_candidates"]
        assert candidates["existing_task_candidates"] == semantic["existing_task_candidates"]
        assert candidates["missing_task_candidates"] == semantic["missing_task_candidates"]
        assert candidates["scan_pressure"] is semantic["scan_pressure"]
        assert result["policy"]["scan_limit"] == semantic["scan_limit"]
        assert result["policy"]["scan_strategy"] == semantic["scan_strategy"]
        assert [scope["scope_key"] for scope in candidates["scopes"]] == semantic["scope_keys"]

    @pytest.mark.asyncio
    async def test_repair_pass_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = (
            Path(__file__).parent / "fixtures" / "control-plane" / "system-repair-pass-parity.json"
        )
        fixture = json.loads(fixture_path.read_text())
        assert fixture["operation"] == "system.repair.pass"
        sdk = fixture["sdk_python"]

        resp = _mock_response(200, fixture["response_body"])

        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=resp
        ) as mock:
            result = await client.repair_pass(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"
        assert mock.call_args.kwargs.get("json") == fixture["request"]["body"]

        assert result == fixture["response_body"]

        semantic = fixture["semantic_body"]
        assert result["repaired_existing_tasks"] == semantic["repaired_existing_tasks"]
        assert result["repaired_missing_tasks"] == semantic["repaired_missing_tasks"]
        assert result["dispatched_tasks"] == semantic["dispatched_tasks"]
        assert result["existing_task_failures"] == semantic["existing_task_failures"]
        assert result["missing_run_failures"] == semantic["missing_run_failures"]

    @pytest.mark.asyncio
    async def test_repair_pass_sends_empty_body_without_filters(self, client: Client) -> None:
        resp = _mock_response(200, {
            "throttled": False,
            "selected_existing_task_candidates": 0,
            "selected_missing_task_candidates": 0,
            "repaired_existing_tasks": 0,
            "repaired_missing_tasks": 0,
            "dispatched_tasks": 0,
            "selected_command_contract_candidates": 0,
            "backfilled_command_contracts": 0,
            "command_contract_backfill_unavailable": 0,
            "command_contract_failures": [],
            "existing_task_failures": [],
            "missing_run_failures": [],
        })

        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=resp
        ) as mock:
            await client.repair_pass()

        assert mock.call_args.args[0] == "POST"
        assert mock.call_args.args[1] == "/api/system/repair/pass"
        assert mock.call_args.kwargs.get("json") == {}

    @pytest.mark.asyncio
    async def test_retention_status_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = (
            Path(__file__).parent / "fixtures" / "control-plane" / "system-retention-status-parity.json"
        )
        fixture = json.loads(fixture_path.read_text())
        assert fixture["operation"] == "system.retention.status"
        sdk = fixture["sdk_python"]

        resp = _mock_response(200, fixture["response_body"])

        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=resp
        ) as mock:
            result = await client.retention_status(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"
        assert mock.call_args.kwargs.get("json") is None

        assert result == fixture["response_body"]

        semantic = fixture["semantic_body"]
        assert result["namespace"] == semantic["namespace"]
        assert result["retention_days"] == semantic["retention_days"]
        assert result["cutoff"] == semantic["cutoff"]
        assert result["expired_run_count"] == semantic["expired_run_count"]
        assert result["expired_run_ids"] == semantic["expired_run_ids"]
        assert result["scan_limit"] == semantic["scan_limit"]
        assert result["scan_pressure"] is semantic["scan_pressure"]

    @pytest.mark.asyncio
    async def test_retention_pass_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = (
            Path(__file__).parent / "fixtures" / "control-plane" / "system-retention-pass-parity.json"
        )
        fixture = json.loads(fixture_path.read_text())
        assert fixture["operation"] == "system.retention.pass"
        sdk = fixture["sdk_python"]

        resp = _mock_response(200, fixture["response_body"])

        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=resp
        ) as mock:
            result = await client.retention_pass(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"
        assert mock.call_args.kwargs.get("json") == fixture["request"]["body"]

        assert result == fixture["response_body"]

        semantic = fixture["semantic_body"]
        assert result["processed"] == semantic["processed"]
        assert result["pruned"] == semantic["pruned"]
        assert result["skipped"] == semantic["skipped"]
        assert result["failed"] == semantic["failed"]

        pruned_ids = [r["run_id"] for r in result["results"] if r["outcome"] == "pruned"]
        skipped_ids = [r["run_id"] for r in result["results"] if r["outcome"] == "skipped"]
        assert pruned_ids == semantic["pruned_run_ids"]
        assert skipped_ids == semantic["skipped_run_ids"]

    @pytest.mark.asyncio
    async def test_retention_pass_sends_empty_body_without_filters(self, client: Client) -> None:
        resp = _mock_response(200, {
            "processed": 0,
            "pruned": 0,
            "skipped": 0,
            "failed": 0,
            "results": [],
        })

        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=resp
        ) as mock:
            await client.retention_pass()

        assert mock.call_args.args[0] == "POST"
        assert mock.call_args.args[1] == "/api/system/retention/pass"
        assert mock.call_args.kwargs.get("json") == {}

    @pytest.mark.asyncio
    async def test_activity_timeout_status_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = (
            Path(__file__).parent / "fixtures" / "control-plane" / "system-activity-timeout-status-parity.json"
        )
        fixture = json.loads(fixture_path.read_text())
        assert fixture["operation"] == "system.activity_timeout.status"
        sdk = fixture["sdk_python"]

        resp = _mock_response(200, fixture["response_body"])

        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=resp
        ) as mock:
            result = await client.activity_timeout_status(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"
        assert mock.call_args.kwargs.get("json") is None

        assert result == fixture["response_body"]

        semantic = fixture["semantic_body"]
        assert result["expired_count"] == semantic["expired_count"]
        assert result["expired_execution_ids"] == semantic["expired_execution_ids"]
        assert result["scan_limit"] == semantic["scan_limit"]
        assert result["scan_pressure"] is semantic["scan_pressure"]

    @pytest.mark.asyncio
    async def test_activity_timeout_pass_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = (
            Path(__file__).parent / "fixtures" / "control-plane" / "system-activity-timeout-pass-parity.json"
        )
        fixture = json.loads(fixture_path.read_text())
        assert fixture["operation"] == "system.activity_timeout.pass"
        sdk = fixture["sdk_python"]

        resp = _mock_response(200, fixture["response_body"])

        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=resp
        ) as mock:
            result = await client.activity_timeout_pass(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"
        assert mock.call_args.kwargs.get("json") == fixture["request"]["body"]

        assert result == fixture["response_body"]

        semantic = fixture["semantic_body"]
        assert result["processed"] == semantic["processed"]
        assert result["enforced"] == semantic["enforced"]
        assert result["skipped"] == semantic["skipped"]
        assert result["failed"] == semantic["failed"]

        enforced_ids = [r["execution_id"] for r in result["results"] if r["outcome"] == "enforced"]
        skipped_ids = [r["execution_id"] for r in result["results"] if r["outcome"] == "skipped"]
        assert enforced_ids == semantic["enforced_execution_ids"]
        assert skipped_ids == semantic["skipped_execution_ids"]

    @pytest.mark.asyncio
    async def test_activity_timeout_pass_sends_empty_body_without_filters(self, client: Client) -> None:
        resp = _mock_response(200, {
            "processed": 0,
            "enforced": 0,
            "skipped": 0,
            "failed": 0,
            "results": [],
        })

        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=resp
        ) as mock:
            await client.activity_timeout_pass()

        assert mock.call_args.args[0] == "POST"
        assert mock.call_args.args[1] == "/api/system/activity-timeouts/pass"
        assert mock.call_args.kwargs.get("json") == {}


class TestTaskQueues:
    @pytest.mark.asyncio
    async def test_list_task_queues_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "task-queue-list-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.list_task_queues(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"

        semantic = fixture["semantic_body"]
        assert result.namespace == semantic["namespace"]
        assert [queue.name for queue in result.task_queues] == semantic["task_queue_names"]

        statuses = {
            queue.name: queue.admission.workflow_tasks.status
            for queue in result.task_queues
            if queue.admission is not None and queue.admission.workflow_tasks is not None
        }
        assert statuses == semantic["workflow_admission_statuses"]

    @pytest.mark.asyncio
    async def test_describe_task_queue_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "task-queue-describe-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.describe_task_queue(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"

        semantic = fixture["semantic_body"]
        assert result.namespace == semantic["namespace"]
        assert result.name == semantic["task_queue"]
        assert result.stats is not None
        assert result.stats["pollers"]["active_count"] == semantic["active_pollers"]
        assert result.admission is not None
        assert result.admission.workflow_tasks is not None
        assert result.admission.activity_tasks is not None
        assert result.admission.query_tasks is not None
        assert result.admission.workflow_tasks.status == semantic["workflow_admission_status"]
        assert result.admission.activity_tasks.status == semantic["activity_admission_status"]
        assert result.admission.query_tasks.status == semantic["query_admission_status"]
        assert [lease["task_id"] for lease in result.current_leases or []] == semantic["current_lease_ids"]

    @pytest.mark.asyncio
    async def test_list_task_queue_build_ids_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = (
            Path(__file__).parent
            / "fixtures"
            / "control-plane"
            / "task-queue-build-ids-parity.json"
        )
        fixture = json.loads(fixture_path.read_text())
        assert fixture["operation"] == "task_queue.build_ids"
        sdk = fixture["sdk_python"]
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=resp
        ) as mock:
            result = await client.list_task_queue_build_ids(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"

        semantic = fixture["semantic_body"]
        assert result.namespace == semantic["namespace"]
        assert result.task_queue == semantic["task_queue"]
        assert result.stale_after_seconds == fixture["response_body"]["stale_after_seconds"]
        assert [cohort.build_id for cohort in result.build_ids] == semantic["build_ids"]

        rollout_statuses = {
            (cohort.build_id if cohort.build_id is not None else "unversioned"): cohort.rollout_status
            for cohort in result.build_ids
        }
        assert rollout_statuses == semantic["rollout_statuses"]

    @pytest.mark.asyncio
    async def test_list_task_queue_build_ids_surfaces_cohort_worker_counts(
        self, client: Client
    ) -> None:
        resp = _mock_response(
            200,
            {
                "namespace": "default",
                "task_queue": "orders",
                "stale_after_seconds": 90,
                "build_ids": [
                    {
                        "build_id": "build-alpha",
                        "rollout_status": "active_with_draining",
                        "active_worker_count": 2,
                        "draining_worker_count": 1,
                        "stale_worker_count": 0,
                        "total_worker_count": 3,
                        "runtimes": ["worker-runtime"],
                        "sdk_versions": ["polyglot-sdk/2.0.0"],
                        "drain_intent": "active",
                        "drained_at": None,
                        "promoted_at": "2026-04-22T10:00:00Z",
                        "new_start_selected": True,
                        "workflow_definition_fingerprint_count": 2,
                        "workflow_definition_fingerprint_conflicts": [
                            {
                                "workflow_type": "orders.Checkout",
                                "fingerprint_count": 2,
                            }
                        ],
                        "last_heartbeat_at": "2026-04-22T09:30:00Z",
                        "first_seen_at": "2026-04-22T08:00:00Z",
                    },
                    {
                        "build_id": None,
                        "rollout_status": "stale_only",
                        "active_worker_count": 0,
                        "draining_worker_count": 0,
                        "stale_worker_count": 1,
                        "total_worker_count": 1,
                        "runtimes": [],
                        "sdk_versions": [],
                        "last_heartbeat_at": None,
                        "first_seen_at": None,
                    },
                ],
            },
        )

        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=resp
        ) as mock:
            result = await client.list_task_queue_build_ids("orders")

        assert mock.call_args.args[0] == "GET"
        assert mock.call_args.args[1] == "/api/task-queues/orders/build-ids"
        assert result.task_queue == "orders"
        assert result.stale_after_seconds == 90
        assert len(result.build_ids) == 2

        alpha, unversioned = result.build_ids
        assert alpha.build_id == "build-alpha"
        assert alpha.rollout_status == "active_with_draining"
        assert alpha.active_worker_count == 2
        assert alpha.draining_worker_count == 1
        assert alpha.total_worker_count == 3
        assert alpha.runtimes == ["worker-runtime"]
        assert alpha.sdk_versions == ["polyglot-sdk/2.0.0"]
        assert alpha.drain_intent == "active"
        assert alpha.promoted_at == "2026-04-22T10:00:00Z"
        assert alpha.new_start_selected is True
        assert alpha.workflow_definition_fingerprint_count == 2
        assert alpha.workflow_definition_fingerprint_conflicts == [
            {
                "workflow_type": "orders.Checkout",
                "fingerprint_count": 2,
            }
        ]
        assert unversioned.build_id is None
        assert unversioned.rollout_status == "stale_only"
        assert unversioned.stale_worker_count == 1
        assert unversioned.last_heartbeat_at is None
        assert unversioned.first_seen_at is None

    @pytest.mark.asyncio
    async def test_drain_task_queue_build_id_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = (
            Path(__file__).parent
            / "fixtures"
            / "control-plane"
            / "task-queue-build-id-drain-parity.json"
        )
        fixture = json.loads(fixture_path.read_text())
        assert fixture["operation"] == "task_queue.build_id.drain"
        sdk = fixture["sdk_python"]
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=resp
        ) as mock:
            result = await client.drain_task_queue_build_id(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"
        body = mock.call_args.kwargs.get("json")
        assert body == fixture["request"]["body"]

        semantic = fixture["semantic_body"]
        assert result.namespace == semantic["namespace"]
        assert result.task_queue == semantic["task_queue"]
        assert result.build_id == semantic["build_id"]
        assert result.drain_intent == semantic["drain_intent"]
        assert result.drained_at == semantic["drained_at"]

    @pytest.mark.asyncio
    async def test_promote_task_queue_build_id_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = (
            Path(__file__).parent
            / "fixtures"
            / "control-plane"
            / "task-queue-build-id-promote-parity.json"
        )
        fixture = json.loads(fixture_path.read_text())
        assert fixture["operation"] == "task_queue.build_id.promote"
        sdk = fixture["sdk_python"]
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=resp
        ) as mock:
            result = await client.promote_task_queue_build_id(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"
        body = mock.call_args.kwargs.get("json")
        assert body == fixture["request"]["body"]

        semantic = fixture["semantic_body"]
        assert result.namespace == semantic["namespace"]
        assert result.task_queue == semantic["task_queue"]
        assert result.build_id == semantic["build_id"]
        assert result.drain_intent == semantic["drain_intent"]
        assert result.drained_at is None
        assert result.promoted_at == semantic["promoted_at"]
        assert result.new_start_selected == semantic["new_start_selected"]

    @pytest.mark.asyncio
    async def test_resume_task_queue_build_id_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = (
            Path(__file__).parent
            / "fixtures"
            / "control-plane"
            / "task-queue-build-id-resume-parity.json"
        )
        fixture = json.loads(fixture_path.read_text())
        assert fixture["operation"] == "task_queue.build_id.resume"
        sdk = fixture["sdk_python"]
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=resp
        ) as mock:
            result = await client.resume_task_queue_build_id(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"
        body = mock.call_args.kwargs.get("json")
        assert body == fixture["request"]["body"]

        semantic = fixture["semantic_body"]
        assert result.namespace == semantic["namespace"]
        assert result.task_queue == semantic["task_queue"]
        assert result.build_id == semantic["build_id"]
        assert result.drain_intent == semantic["drain_intent"]
        assert result.drained_at is None

    @pytest.mark.asyncio
    async def test_drain_task_queue_build_id_targets_unversioned_cohort_with_null_body(
        self, client: Client
    ) -> None:
        resp = _mock_response(
            200,
            {
                "namespace": "default",
                "task_queue": "orders",
                "build_id": None,
                "drain_intent": "draining",
                "drained_at": "2026-04-22T09:50:00Z",
            },
        )

        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=resp
        ) as mock:
            result = await client.drain_task_queue_build_id("orders", None)

        assert mock.call_args.args[0] == "POST"
        assert mock.call_args.args[1] == "/api/task-queues/orders/build-ids/drain"
        assert mock.call_args.kwargs.get("json") == {"build_id": None}
        assert result.build_id is None
        assert result.drain_intent == "draining"
        assert result.drained_at == "2026-04-22T09:50:00Z"

    @pytest.mark.asyncio
    async def test_resume_task_queue_build_id_clears_drained_at(self, client: Client) -> None:
        resp = _mock_response(
            200,
            {
                "namespace": "default",
                "task_queue": "orders",
                "build_id": "build-alpha",
                "drain_intent": "active",
                "drained_at": None,
            },
        )

        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=resp
        ) as mock:
            result = await client.resume_task_queue_build_id("orders", "build-alpha")

        assert mock.call_args.args[1] == "/api/task-queues/orders/build-ids/resume"
        assert mock.call_args.kwargs.get("json") == {"build_id": "build-alpha"}
        assert result.drain_intent == "active"
        assert result.drained_at is None

    @pytest.mark.asyncio
    async def test_list_task_queues_parses_admission(self, client: Client) -> None:
        resp = _mock_response(200, {
            "namespace": "ns1",
            "task_queues": [
                {
                    "name": "orders",
                    "stats": {"approximate_backlog_count": 2},
                    "admission": {
                        "workflow_tasks": {
                            "status": "throttled",
                            "budget_source": "worker_registration.max_concurrent_workflow_tasks",
                            "active_worker_count": 2,
                            "configured_slot_count": 10,
                            "leased_count": 1,
                            "ready_count": 2,
                            "available_slot_count": 9,
                            "server_budget_source": "server.admission.workflow_tasks.max_active_leases_per_queue",
                            "server_max_active_leases_per_queue": 1,
                            "server_active_lease_count": 1,
                            "server_remaining_active_lease_capacity": 0,
                            "server_max_active_leases_per_namespace": 8,
                            "server_namespace_active_lease_count": 7,
                            "server_remaining_namespace_active_lease_capacity": 1,
                            "server_max_dispatches_per_minute": 60,
                            "server_dispatch_count_this_minute": 60,
                            "server_remaining_dispatch_capacity": 0,
                            "server_max_dispatches_per_minute_per_namespace": 240,
                            "server_namespace_dispatch_count_this_minute": 200,
                            "server_remaining_namespace_dispatch_capacity": 40,
                            "server_dispatch_budget_group": "downstream-openai",
                            "server_max_dispatches_per_minute_per_budget_group": 75,
                            "server_budget_group_dispatch_count_this_minute": 75,
                            "server_remaining_budget_group_dispatch_capacity": 0,
                            "server_lock_required": True,
                            "server_lock_supported": True,
                        },
                        "activity_tasks": {"status": "accepting", "configured_slot_count": 5},
                        "query_tasks": {
                            "status": "full",
                            "budget_source": "server.query_tasks.max_pending_per_queue",
                            "max_pending_per_queue": 10,
                            "approximate_pending_count": 10,
                            "remaining_pending_capacity": 0,
                            "lock_required": True,
                            "lock_supported": True,
                        },
                    },
                }
            ],
        })
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.list_task_queues()

            assert result.namespace == "ns1"
            assert len(result.task_queues) == 1
            queue = result.task_queues[0]
            assert queue.name == "orders"
            assert queue.stats == {"approximate_backlog_count": 2}
            assert queue.admission is not None
            assert queue.admission.workflow_tasks is not None
            assert queue.admission.workflow_tasks.status == "throttled"
            assert queue.admission.workflow_tasks.server_remaining_active_lease_capacity == 0
            assert queue.admission.workflow_tasks.server_max_active_leases_per_namespace == 8
            assert queue.admission.workflow_tasks.server_namespace_active_lease_count == 7
            assert queue.admission.workflow_tasks.server_remaining_namespace_active_lease_capacity == 1
            assert queue.admission.workflow_tasks.server_max_dispatches_per_minute == 60
            assert queue.admission.workflow_tasks.server_dispatch_count_this_minute == 60
            assert queue.admission.workflow_tasks.server_remaining_dispatch_capacity == 0
            assert queue.admission.workflow_tasks.server_max_dispatches_per_minute_per_namespace == 240
            assert queue.admission.workflow_tasks.server_namespace_dispatch_count_this_minute == 200
            assert queue.admission.workflow_tasks.server_remaining_namespace_dispatch_capacity == 40
            assert queue.admission.workflow_tasks.server_dispatch_budget_group == "downstream-openai"
            assert queue.admission.workflow_tasks.server_max_dispatches_per_minute_per_budget_group == 75
            assert queue.admission.workflow_tasks.server_budget_group_dispatch_count_this_minute == 75
            assert queue.admission.workflow_tasks.server_remaining_budget_group_dispatch_capacity == 0
            assert queue.admission.activity_tasks is not None
            assert queue.admission.activity_tasks.configured_slot_count == 5
            assert queue.admission.query_tasks is not None
            assert queue.admission.query_tasks.status == "full"
            assert queue.admission.query_tasks.lock_supported is True
            assert queue.admission.raw is not None
            assert queue.admission.raw["query_tasks"]["max_pending_per_queue"] == 10
            assert mock.call_args.args[:2] == ("GET", "/api/task-queues")

    @pytest.mark.asyncio
    async def test_describe_task_queue_parses_details_and_escapes_name(self, client: Client) -> None:
        resp = _mock_response(200, {
            "name": "orders/high priority",
            "namespace": "ns1",
            "stats": {"pollers": {"active_count": 1}},
            "pollers": [{"worker_id": "w1", "status": "active"}],
            "current_leases": [{"task_id": "t1", "task_type": "workflow"}],
            "admission": {"workflow_tasks": {"status": "accepting"}},
        })
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.describe_task_queue("orders/high priority")

            assert result.name == "orders/high priority"
            assert result.namespace == "ns1"
            assert result.pollers == [{"worker_id": "w1", "status": "active"}]
            assert result.current_leases == [{"task_id": "t1", "task_type": "workflow"}]
            assert result.admission is not None
            assert result.admission.workflow_tasks is not None
            assert result.admission.workflow_tasks.status == "accepting"
            assert mock.call_args.args[:2] == ("GET", "/api/task-queues/orders%2Fhigh%20priority")

    @pytest.mark.asyncio
    async def test_describe_task_queue_rejects_non_object_response(self, client: Client) -> None:
        resp = httpx.Response(
            status_code=200,
            content=b"[]",
            headers={"content-type": "application/json"},
            request=httpx.Request("GET", "http://test"),
        )
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(ServerError, match="invalid_task_queue_response"),
        ):
            await client.describe_task_queue("orders")


class TestSearchAttributes:
    @pytest.mark.asyncio
    async def test_list_search_attributes_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "search-attribute-list-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.list_search_attributes(**fixture["sdk_python"]["args"])

        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert result.system_attributes == fixture["semantic_body"]["system_attributes"]
        assert result.custom_attributes == fixture["semantic_body"]["custom_attributes"]

    @pytest.mark.asyncio
    async def test_create_search_attribute_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "search-attribute-create-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.create_search_attribute(**fixture["sdk_python"]["args"])

        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert mock.call_args.kwargs["json"] == fixture["request"]["body"]
        assert result == fixture["response_body"]

    @pytest.mark.asyncio
    async def test_delete_search_attribute_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "search-attribute-delete-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.delete_search_attribute(**fixture["sdk_python"]["args"])

        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert result == fixture["response_body"]

    @pytest.mark.asyncio
    async def test_search_attribute_name_is_url_encoded(self, client: Client) -> None:
        resp = _mock_response(200, {"name": "Customer Status", "outcome": "deleted"})

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.delete_search_attribute("Customer Status")

        assert mock.call_args.args[:2] == ("DELETE", "/api/search-attributes/Customer%20Status")


class TestSchedules:
    @pytest.mark.asyncio
    async def test_create_schedule_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "schedule-create-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        resp = _mock_response(201, fixture["response_body"])

        kwargs = sdk["kwargs"].copy()
        kwargs["spec"] = self._schedule_spec(kwargs["spec"])
        kwargs["action"] = self._schedule_action(kwargs["action"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            handle = await client.create_schedule(**kwargs)

        assert handle.schedule_id == fixture["semantic_body"]["schedule_id"]
        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"

        body = mock.call_args.kwargs["json"]
        expected = fixture["request"]["body"]
        assert body["schedule_id"] == expected["schedule_id"]
        assert body["spec"] == expected["spec"]
        assert body["overlap_policy"] == expected["overlap_policy"]
        assert body["jitter_seconds"] == expected["jitter_seconds"]
        assert body["max_runs"] == expected["max_runs"]
        assert body["paused"] == expected["paused"]
        assert body["note"] == expected["note"]
        self._assert_schedule_action_matches_fixture(body["action"], expected["action"], sdk["payload_envelope"])

    @pytest.mark.asyncio
    async def test_list_schedules_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "schedule-list-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.list_schedules(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"

        semantic = fixture["semantic_body"]
        assert [schedule.schedule_id for schedule in result.schedules] == semantic["schedule_ids"]
        assert [schedule.action["workflow_type"] for schedule in result.schedules] == semantic["workflow_types"]
        assert result.next_page_token == semantic["next_page_token"]

        statuses = {schedule.schedule_id: schedule.status for schedule in result.schedules}
        assert statuses == semantic["statuses"]

    @pytest.mark.asyncio
    async def test_describe_schedule_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "schedule-describe-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.describe_schedule(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"

        semantic = fixture["semantic_body"]
        assert result.schedule_id == semantic["schedule_id"]
        assert result.status == semantic["status"]
        assert result.action is not None
        assert result.action["workflow_type"] == semantic["workflow_type"]
        assert result.action["task_queue"] == semantic["task_queue"]
        assert result.overlap_policy == semantic["overlap_policy"]
        assert result.fires_count == semantic["fires_count"]
        assert result.remaining_actions == semantic["remaining_actions"]

    @pytest.mark.asyncio
    async def test_update_schedule_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "schedule-update-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        resp = _mock_response(200, fixture["response_body"])

        kwargs = sdk["kwargs"].copy()
        kwargs["spec"] = self._schedule_spec(kwargs["spec"])
        kwargs["action"] = self._schedule_action(kwargs["action"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.update_schedule(**kwargs)

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"

        body = mock.call_args.kwargs["json"]
        expected = fixture["request"]["body"]
        assert body["spec"] == expected["spec"]
        assert body["overlap_policy"] == expected["overlap_policy"]
        assert body["jitter_seconds"] == expected["jitter_seconds"]
        assert body["max_runs"] == expected["max_runs"]
        assert body["note"] == expected["note"]
        self._assert_schedule_action_matches_fixture(body["action"], expected["action"], sdk["payload_envelope"])

    @pytest.mark.asyncio
    async def test_pause_schedule_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "schedule-pause-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.pause_schedule(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"
        assert mock.call_args.kwargs["json"] == fixture["request"]["body"]

    @pytest.mark.asyncio
    async def test_resume_schedule_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "schedule-resume-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.resume_schedule(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"
        assert mock.call_args.kwargs["json"] == fixture["request"]["body"]

    @pytest.mark.asyncio
    async def test_trigger_schedule_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "schedule-trigger-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.trigger_schedule(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"
        assert mock.call_args.kwargs["json"] == fixture["request"]["body"]

        semantic = fixture["semantic_body"]
        assert result.schedule_id == semantic["schedule_id"]
        assert result.outcome == semantic["outcome"]
        assert result.workflow_id == semantic["workflow_id"]
        assert result.run_id == semantic["run_id"]

    @pytest.mark.asyncio
    async def test_backfill_schedule_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "schedule-backfill-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.backfill_schedule(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"
        assert mock.call_args.kwargs["json"] == fixture["request"]["body"]

        semantic = fixture["semantic_body"]
        assert result.schedule_id == semantic["schedule_id"]
        assert result.outcome == semantic["outcome"]
        assert result.fires_attempted == semantic["fires_attempted"]

    @pytest.mark.asyncio
    async def test_delete_schedule_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "schedule-delete-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.delete_schedule(**sdk["args"])

        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}"
        assert mock.call_args.kwargs.get("json") is None

    @pytest.mark.asyncio
    async def test_get_schedule_history_matches_polyglot_fixture(self, client: Client) -> None:
        from urllib.parse import urlencode

        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "schedule-history-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            page = await client.get_schedule_history(**sdk["args"])

        expected_query = urlencode(fixture["request"]["query"])
        assert mock.call_args.args[0] == fixture["request"]["method"]
        assert mock.call_args.args[1] == f"/api{fixture['request']['path']}?{expected_query}"
        assert mock.call_args.kwargs.get("json") is None

        semantic = fixture["semantic_body"]
        assert page.namespace == semantic["namespace"]
        assert page.schedule_id == semantic["schedule_id"]
        assert page.has_more == semantic["has_more"]
        assert page.next_cursor == semantic["next_cursor"]
        assert [event.event_type for event in page.events] == semantic["event_types"]
        assert [event.sequence for event in page.events] == semantic["sequences"]
        for sequence_str, expected_refs in semantic["workflow_refs"].items():
            sequence = int(sequence_str)
            matching = [event for event in page.events if event.sequence == sequence]
            assert len(matching) == 1
            assert matching[0].workflow_instance_id == expected_refs["workflow_instance_id"]
            assert matching[0].workflow_run_id == expected_refs["workflow_run_id"]

        wire_events = fixture["response_body"]["events"]
        assert len(page.events) == len(wire_events)
        for parsed, wire in zip(page.events, wire_events, strict=True):
            assert parsed.id == wire["id"]
            assert parsed.sequence == wire["sequence"]
            assert parsed.event_type == wire["event_type"]
            assert parsed.recorded_at == wire["recorded_at"]
            assert parsed.workflow_instance_id == wire["workflow_instance_id"]
            assert parsed.workflow_run_id == wire["workflow_run_id"]
            assert parsed.payload == wire["payload"]

    @pytest.mark.asyncio
    async def test_iter_schedule_history_walks_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "schedule-history-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        wire_events = fixture["response_body"]["events"]

        first_page = dict(fixture["response_body"])
        last_sequence = wire_events[-1]["sequence"]
        terminal_page = {
            "schedule_id": fixture["response_body"]["schedule_id"],
            "namespace": fixture["response_body"].get("namespace"),
            "events": [],
            "has_more": False,
            "next_cursor": None,
        }
        responses = [_mock_response(200, first_page), _mock_response(200, terminal_page)]

        mock = AsyncMock(side_effect=responses)
        with patch.object(client._http, "request", new=mock):
            collected = [event async for event in client.iter_schedule_history(**sdk["args"])]

        assert [event.sequence for event in collected] == [event["sequence"] for event in wire_events]
        assert [event.event_type for event in collected] == [event["event_type"] for event in wire_events]
        assert mock.call_count == 2
        second_path = mock.call_args_list[1].args[1]
        assert f"after_sequence={last_sequence}" in second_path

    @staticmethod
    def _schedule_spec(data: dict) -> ScheduleSpec:
        return ScheduleSpec(
            cron_expressions=data.get("cron_expressions"),
            intervals=data.get("intervals"),
            timezone=data.get("timezone"),
        )

    @staticmethod
    def _schedule_action(data: dict) -> ScheduleAction:
        return ScheduleAction(
            workflow_type=data["workflow_type"],
            task_queue=data.get("task_queue"),
            input=data.get("input"),
            execution_timeout_seconds=data.get("execution_timeout_seconds"),
            run_timeout_seconds=data.get("run_timeout_seconds"),
        )

    @staticmethod
    def _assert_schedule_action_matches_fixture(
        actual: dict,
        expected: dict,
        envelope_contract: dict,
    ) -> None:
        for field in ("workflow_type", "task_queue", "execution_timeout_seconds", "run_timeout_seconds"):
            assert actual[field] == expected[field]

        envelope = actual["input"]
        assert envelope["codec"] == envelope_contract["codec"]
        assert serializer.decode(envelope["blob"], codec=envelope["codec"]) == envelope_contract["decoded"]


class TestErrorMapping:
    @pytest.mark.asyncio
    async def test_401_unauthorized(self, client: Client) -> None:
        resp = _mock_response(401, {"message": "invalid token"})
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(Unauthorized),
        ):
            await client.describe_workflow("wf-1")

    @pytest.mark.asyncio
    async def test_422_invalid_argument(self, client: Client) -> None:
        resp = _mock_response(422, {"message": "bad input", "errors": {"field": ["required"]}})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp):
            with pytest.raises(InvalidArgument) as exc_info:
                await client.start_workflow(workflow_type="x", task_queue="q", workflow_id="w")
            assert exc_info.value.errors == {"field": ["required"]}

    @pytest.mark.asyncio
    async def test_500_server_error(self, client: Client) -> None:
        resp = _mock_response(500, {"message": "internal"})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp):
            with pytest.raises(ServerError) as exc_info:
                await client.describe_workflow("wf-1")
            assert exc_info.value.status == 500


class TestFailWorkflowTask:
    @pytest.mark.asyncio
    async def test_poll_workflow_task_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-task-poll-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            task = await client.poll_workflow_task(**fixture["sdk_python"]["kwargs"])

        assert task == fixture["response_body"]["task"]
        assert task["task_id"] == fixture["semantic_body"]["task_id"]
        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        request_body = mock.call_args.kwargs["json"]
        assert request_body["worker_id"] == fixture["request"]["body"]["worker_id"]
        assert request_body["task_queue"] == fixture["request"]["body"]["task_queue"]
        assert isinstance(request_body["poll_request_id"], str)
        assert request_body["poll_request_id"] != ""

    @pytest.mark.asyncio
    async def test_typed_poll_capacity_refusal_reaches_worker_after_one_http_request(
        self, client: Client,
    ) -> None:
        requests: list[httpx.Request] = []

        async def refused(method: str, path: str, **kwargs: object) -> httpx.Response:
            request = httpx.Request(
                method, "http://localhost:8080" + path,
                headers=kwargs["headers"], json=kwargs["json"],
            )
            requests.append(request)
            return httpx.Response(429, request=request, json={
                "task": None,
                "poll_status": "long_poll_capacity_exhausted",
                "reason": "long_poll_capacity_exhausted",
                "task_kind": "workflow_task",
                "task_queue": "q1",
                "retryable": True,
                "retry_after_seconds": 2,
            })

        with patch.object(client._http, "request", side_effect=refused), pytest.raises(ServerError) as refusal:
            await client.poll_workflow_task(worker_id="worker-1", task_queue="q1")

        assert len(requests) == 1
        assert refusal.value.poll_capacity_backpressure_delay("workflow_task", "q1") == 2

    @pytest.mark.asyncio
    async def test_poll_workflow_task_response_preserves_no_compatible_status(self, client: Client) -> None:
        response = {
            "task": None,
            "poll_status": "no_compatible_worker",
        }

        with patch.object(client, "_request", new_callable=AsyncMock, return_value=response) as mock:
            envelope = await client.poll_workflow_task_response(
                worker_id="worker-v2",
                task_queue="queue-1",
                build_id="build-v2",
                history_page_size=100,
                timeout=3.0,
            )

        assert envelope == response
        request_body = mock.await_args.kwargs["json"]
        assert request_body["worker_id"] == "worker-v2"
        assert request_body["task_queue"] == "queue-1"
        assert request_body["build_id"] == "build-v2"
        assert request_body["history_page_size"] == 100
        assert request_body["timeout_seconds"] == 3
        assert isinstance(request_body["poll_request_id"], str)
        assert mock.await_args.kwargs["timeout"] == 8.0

    @pytest.mark.asyncio
    async def test_poll_workflow_task_sends_multiplexed_task_kinds(self, client: Client) -> None:
        response = {
            "task": {
                "task_kind": "update_validation",
                "update_validation_task_id": "validation-1",
            },
            "poll_status": "leased",
        }

        with patch.object(client, "_request", new_callable=AsyncMock, return_value=response) as mock:
            task = await client.poll_workflow_task(
                worker_id="worker-v2",
                task_queue="queue-1",
                task_kinds=("workflow", "update_validation"),
            )

        assert task == response["task"]
        assert mock.await_args.kwargs["json"]["task_kinds"] == [
            "workflow",
            "update_validation",
        ]
        assert mock.await_args.args[:2] == ("POST", "/worker/workflow-tasks/poll")

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "task_kinds",
        [(), ("workflow", "workflow"), ("workflow", ""), "workflow"],
    )
    async def test_poll_workflow_task_rejects_invalid_task_kinds(
        self, client: Client, task_kinds: tuple[str, ...] | str
    ) -> None:
        with pytest.raises(ValueError, match="task_kinds"):
            await client.poll_workflow_task(
                worker_id="worker-v2",
                task_queue="queue-1",
                task_kinds=task_kinds,
            )

    @pytest.mark.asyncio
    async def test_poll_workflow_task_keeps_returning_none_for_no_compatible_status(self, client: Client) -> None:
        response = {
            "task": None,
            "poll_status": "no_compatible_worker",
        }

        with patch.object(client, "poll_workflow_task_response", new_callable=AsyncMock, return_value=response) as mock:
            task = await client.poll_workflow_task(
                worker_id="worker-v2",
                task_queue="queue-1",
                build_id="build-v2",
            )

        assert task is None
        assert mock.await_args.kwargs["build_id"] == "build-v2"

    @pytest.mark.asyncio
    async def test_poll_workflow_task_retries_once_with_same_poll_request_id_after_timeout(
        self, client: Client
    ) -> None:
        response_task = {"task": {"task_id": "task-123"}}

        with patch.object(
            client,
            "_request",
            new_callable=AsyncMock,
            side_effect=[httpx.TimeoutException("timeout"), response_task],
        ) as mock:
            task = await client.poll_workflow_task(worker_id="worker-1", task_queue="queue-1")

        assert task == response_task["task"]
        assert mock.await_count == 2

        first_body = mock.await_args_list[0].kwargs["json"]
        second_body = mock.await_args_list[1].kwargs["json"]
        assert first_body["worker_id"] == "worker-1"
        assert first_body["task_queue"] == "queue-1"
        assert first_body["poll_request_id"] == second_body["poll_request_id"]

    @pytest.mark.asyncio
    async def test_poll_activity_task_sends_poll_request_id(self, client: Client) -> None:
        response_task = {"task": {"task_id": "activity-task-123"}}

        with patch.object(client, "_request", new_callable=AsyncMock, return_value=response_task) as mock:
            task = await client.poll_activity_task(
                worker_id="worker-1",
                task_queue="queue-1",
                build_id="build-1",
            )

        assert task == response_task["task"]
        request_body = mock.await_args.kwargs["json"]
        assert request_body["worker_id"] == "worker-1"
        assert request_body["task_queue"] == "queue-1"
        assert request_body["build_id"] == "build-1"
        assert request_body["timeout_seconds"] == 35
        assert isinstance(request_body["poll_request_id"], str)
        assert request_body["poll_request_id"] != ""

    @pytest.mark.asyncio
    async def test_poll_query_task_sends_build_id(self, client: Client) -> None:
        response_task = {"task": {"query_task_id": "query-task-123"}}

        with patch.object(client, "_request", new_callable=AsyncMock, return_value=response_task) as mock:
            task = await client.poll_query_task(
                worker_id="worker-1",
                task_queue="queue-1",
                build_id="build-1",
            )

        assert task == response_task["task"]
        request_body = mock.await_args.kwargs["json"]
        assert request_body["worker_id"] == "worker-1"
        assert request_body["task_queue"] == "queue-1"
        assert request_body["build_id"] == "build-1"
        assert request_body["timeout_seconds"] == 35
        assert isinstance(request_body["poll_request_id"], str)
        assert request_body["poll_request_id"] != ""

    @pytest.mark.asyncio
    async def test_poll_activity_task_retries_once_with_same_poll_request_id_after_timeout(
        self, client: Client
    ) -> None:
        response_task = {"task": {"task_id": "activity-task-123"}}

        with patch.object(
            client,
            "_request",
            new_callable=AsyncMock,
            side_effect=[httpx.TimeoutException("timeout"), response_task],
        ) as mock:
            task = await client.poll_activity_task(worker_id="worker-1", task_queue="queue-1")

        assert task == response_task["task"]
        assert mock.await_count == 2

        first_body = mock.await_args_list[0].kwargs["json"]
        second_body = mock.await_args_list[1].kwargs["json"]
        assert first_body["worker_id"] == "worker-1"
        assert first_body["task_queue"] == "queue-1"
        assert first_body["poll_request_id"] == second_body["poll_request_id"]

    @pytest.mark.asyncio
    async def test_complete_workflow_task_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-task-complete-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.complete_workflow_task(**fixture["sdk_python"]["kwargs"])

        assert result == fixture["response_body"]
        assert result["outcome"] == fixture["semantic_body"]["outcome"]
        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert mock.call_args.kwargs["json"] == fixture["request"]["body"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("metadata", [
        {"message_stream_cursors": [{"stream_name": "input", "sequence": 7}]},
        {"message_stream_waits": [{"stream_name": "input"}]},
    ])
    async def test_empty_completion_does_not_discard_message_stream_metadata(
        self, client: Client, metadata: dict
    ) -> None:
        with (
            patch.object(client._http, "request", new_callable=AsyncMock,
                         return_value=_mock_response(200, {"completed": True})) as mock,
            pytest.raises(ValueError, match="nonempty commands"),
        ):
            await client.complete_workflow_task(
                task_id="task", lease_owner="owner", workflow_task_attempt=3,
                commands=[], **metadata,
            )
        mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_fail_workflow_task_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-task-fail-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.fail_workflow_task(**fixture["sdk_python"]["kwargs"])

        assert result == fixture["response_body"]
        assert result["outcome"] == fixture["semantic_body"]["outcome"]
        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert mock.call_args.kwargs["json"] == fixture["request"]["body"]

    @pytest.mark.asyncio
    async def test_heartbeat_workflow_task_uses_worker_credential_and_lease_fence(self) -> None:
        client = Client(
            "http://localhost:8080",
            control_token="control-token",
            worker_token="worker-token",
        )
        resp = _mock_response(200, {"renewed": True})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.heartbeat_workflow_task(
                task_id="task-1",
                lease_owner="worker-1",
                workflow_task_attempt=2,
            )

        assert result == {"renewed": True}
        assert mock.call_args.args[:2] == ("POST", "/api/worker/workflow-tasks/task-1/heartbeat")
        assert mock.call_args.kwargs["headers"]["Authorization"] == "Bearer worker-token"
        assert mock.call_args.kwargs["json"] == {
            "lease_owner": "worker-1",
            "workflow_task_attempt": 2,
        }
        await client.aclose()

    @pytest.mark.asyncio
    async def test_workflow_task_history_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-task-history-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            page = await client.workflow_task_history(**fixture["sdk_python"]["kwargs"])

        assert page == fixture["response_body"]
        assert "history_events" in page
        assert "total_history_events" in page
        assert "next_history_page_token" in page
        assert "events" not in page
        assert "next_page_token" not in page
        assert page["next_history_page_token"] == fixture["semantic_body"]["response_next_history_page_token"]
        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert mock.call_args.kwargs["json"] == fixture["request"]["body"]

    @pytest.mark.asyncio
    async def test_body_shape(self, client: Client) -> None:
        resp = _mock_response(200, {"task_id": "t1", "outcome": "failed"})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.fail_workflow_task(
                task_id="t1",
                lease_owner="w1",
                workflow_task_attempt=1,
                message="replay error",
                failure_type="RuntimeError",
                stack_trace="traceback...",
            )
            body = mock.call_args.kwargs.get("json") or mock.call_args[1].get("json")
            assert "failure" in body
            assert body["failure"]["message"] == "replay error"
            assert body["failure"]["type"] == "RuntimeError"
            assert body["failure"]["stack_trace"] == "traceback..."
            assert "message" not in body  # must be nested in failure, not top-level


class TestFailActivityTask:
    @pytest.mark.asyncio
    async def test_complete_activity_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "activity-complete-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        expected = sdk["expected_body"]

        resp = _mock_response(200, fixture["response_body"])
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.complete_activity_task(**sdk["kwargs"])

        assert result == fixture["response_body"]
        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")

        body = mock.call_args.kwargs["json"]
        assert body["activity_attempt_id"] == expected["activity_attempt_id"]
        assert body["lease_owner"] == expected["lease_owner"]

        envelope = body[sdk["payload_envelope"]["field"]]
        assert envelope["codec"] == sdk["payload_envelope"]["codec"]
        assert serializer.decode_envelope(envelope) == sdk["payload_envelope"]["decoded"]

    @pytest.mark.asyncio
    async def test_fail_activity_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "activity-fail-parity.json"
        fixture = json.loads(fixture_path.read_text())

        resp = _mock_response(200, fixture["response_body"])
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.fail_activity_task(**fixture["sdk_python"]["kwargs"])

        assert result == fixture["response_body"]
        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert mock.call_args.kwargs["json"] == fixture["request"]["body"]

    @pytest.mark.asyncio
    async def test_body_shape(self, client: Client) -> None:
        resp = _mock_response(200, {"task_id": "t1", "outcome": "failed"})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.fail_activity_task(
                task_id="t1",
                activity_attempt_id="a1",
                lease_owner="w1",
                message="activity error",
                failure_type="TypedActivityError",
                failure_class="app.activities.TypedActivityError",
                failure_code=409,
                non_retryable=True,
            )
            body = mock.call_args.kwargs.get("json") or mock.call_args[1].get("json")
            assert "failure" in body
            assert body["failure"]["message"] == "activity error"
            assert body["failure"]["type"] == "TypedActivityError"
            assert body["failure"]["class"] == "app.activities.TypedActivityError"
            assert body["failure"]["code"] == 409
            assert body["failure"]["non_retryable"] is True

    @pytest.mark.asyncio
    async def test_details_are_sent_as_payload_envelope(self, client: Client) -> None:
        resp = _mock_response(200, {"task_id": "t1", "outcome": "failed"})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.fail_activity_task(
                task_id="t1",
                activity_attempt_id="a1",
                lease_owner="w1",
                message="activity error",
                details={"retry_after": 30},
                codec=serializer.AVRO_CODEC,
            )
            body = mock.call_args.kwargs.get("json") or mock.call_args[1].get("json")
            envelope = body["failure"]["details"]

            assert envelope["codec"] == serializer.AVRO_CODEC
            assert serializer.decode_envelope(envelope) == {"retry_after": 30}


class TestHeartbeatActivityTask:
    @pytest.mark.asyncio
    async def test_heartbeat(self, client: Client) -> None:
        resp = _mock_response(200, {"task_id": "t1", "cancel_requested": False})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp):
            result = await client.heartbeat_activity_task(
                task_id="t1",
                activity_attempt_id="a1",
                lease_owner="w1",
            )
            assert result["cancel_requested"] is False


class TestCommandRequestIds:
    """Caller command keys on signal and update calls (shared issue #216)."""

    _CONFLICT_FIELDS = ("request_id", "retained_command_id", "retained_command_type", "retained_outcome", "conflict")

    @staticmethod
    async def _transport_client(
        handler: Callable[[httpx.Request], httpx.Response], *, max_attempts: int = 3,
    ) -> Client:
        client = Client(
            "http://localhost:8080",
            token="test-token",
            namespace="ns1",
            retry_policy=TransportRetryPolicy(max_attempts=max_attempts, initial_backoff_seconds=0, jitter=False),
        )
        client._cluster_info = _supported_runtime_info()
        await client._http.aclose()
        client._http = httpx.AsyncClient(base_url=client.base_url, transport=httpx.MockTransport(handler))
        return client

    @staticmethod
    async def _send(client: Client, command: str, **kwargs: Any) -> dict[str, Any]:
        if command == "signal":
            return await client.signal_workflow("wf-1", "approve", args=["x"], **kwargs)
        result: dict[str, Any] = await client.update_workflow(
            "wf-1", "adjust", args=["x"], wait_for="accepted", **kwargs,
        )
        return result

    @pytest.mark.asyncio
    async def test_signal_generates_request_id_once_per_call_and_returns_it(self, client: Client) -> None:
        resp = _mock_response(202, {"outcome": "received", "command_id": "cmd-1"})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            first = await client.signal_workflow("wf-1", "approve")
            second = await client.signal_workflow("wf-1", "approve")

        keys = [call.kwargs["json"]["request_id"] for call in mock.await_args_list]
        for key in keys:
            assert key.startswith("sdk-python-signal-")
            assert len(key) == len("sdk-python-signal-") + 32
        assert keys[0] != keys[1]
        assert first == {"outcome": "received", "command_id": "cmd-1", "request_id": keys[0]}
        assert second["request_id"] == keys[1]

    @pytest.mark.asyncio
    async def test_explicit_request_id_is_sent_verbatim(self, client: Client) -> None:
        key = "Order-42:Approve"
        resp = _mock_response(202, {"outcome": "received"})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            signal = await client.signal_workflow("wf-1", "approve", args=["x"], request_id=key)
            update = await client.update_workflow("wf-1", "adjust", args=["x"], request_id=key)

        assert [call.kwargs["json"]["request_id"] for call in mock.await_args_list] == [key, key]
        assert signal["request_id"] == key
        assert update["request_id"] == key

    @pytest.mark.parametrize("command", ["signal", "update"])
    @pytest.mark.asyncio
    async def test_transport_retry_resends_identical_body_and_request_id(self, command: str) -> None:
        attempts: list[bytes] = []

        def handler(request: httpx.Request) -> httpx.Response:
            attempts.append(request.content)
            if len(attempts) == 1:
                raise httpx.ConnectError("connection reset", request=request)
            sent = json.loads(request.content)
            return httpx.Response(202, json={"outcome": "received", "request_id": sent["request_id"]})

        client = await self._transport_client(handler)
        try:
            receipt = await self._send(client, command)
        finally:
            await client.aclose()

        assert len(attempts) == 2
        assert attempts[0] == attempts[1]
        key = json.loads(attempts[0])["request_id"]
        assert key.startswith(f"sdk-python-{command}-")
        assert receipt["request_id"] == key

    @pytest.mark.asyncio
    async def test_signal_retries_after_remote_disconnect_with_same_request_id(self) -> None:
        # A proxy that closes the socket after the Server already admitted the
        # signal surfaces as RemoteProtocolError; the retry carries the same key
        # and the Server answers it from the retained receipt.
        attempts: list[bytes] = []

        def handler(request: httpx.Request) -> httpx.Response:
            attempts.append(request.content)
            if len(attempts) == 1:
                raise httpx.RemoteProtocolError("Server disconnected without sending a response.", request=request)
            sent = json.loads(request.content)
            return httpx.Response(202, json={
                "outcome": "received", "command_id": "cmd-1", "request_id": sent["request_id"],
                "retained": True, "intent_verified": True,
            })

        client = await self._transport_client(handler)
        try:
            receipt = await client.signal_workflow("wf-1", "approve", args=["x"])
        finally:
            await client.aclose()

        assert len(attempts) == 2
        assert attempts[0] == attempts[1]
        key = json.loads(attempts[0])["request_id"]
        assert key.startswith("sdk-python-signal-")
        assert receipt == {
            "outcome": "received", "command_id": "cmd-1", "request_id": key,
            "retained": True, "intent_verified": True,
        }

    @pytest.mark.parametrize("command", ["signal", "update"])
    @pytest.mark.asyncio
    async def test_request_id_conflict_raises_typed_failure(self, client: Client, command: str) -> None:
        conflict = {
            "reason": "request_id_conflict",
            "message": "request id order-42 is retained for a different intent",
            "request_id": "order-42",
            "retained_command_id": "cmd-7",
            "retained_command_type": command,
            "retained_outcome": "received" if command == "signal" else "accepted",
            "conflict": ["arguments"],
        }
        expected = SignalFailed if command == "signal" else UpdateFailed
        with (
            patch.object(
                client._http, "request", new_callable=AsyncMock, return_value=_mock_response(409, conflict),
            ) as mock,
            pytest.raises(expected) as excinfo,
        ):
            await self._send(client, command, request_id="order-42")

        error = excinfo.value
        assert mock.await_count == 1
        assert error.reason == "request_id_conflict"
        assert error.request_id == "order-42"
        assert error.status == 409
        assert error.body == conflict
        assert error.details == {name: conflict[name] for name in self._CONFLICT_FIELDS}

    @pytest.mark.parametrize("command", ["signal", "update"])
    @pytest.mark.asyncio
    async def test_request_id_conflict_without_command_type_is_mapped_by_the_call_site(
        self, client: Client, command: str,
    ) -> None:
        conflict = {
            "reason": "request_id_conflict",
            "message": "retained",
            "request_id": "order-42",
            "retained_command_id": "cmd-7",
        }
        expected = SignalFailed if command == "signal" else UpdateFailed
        with (
            patch.object(
                client._http, "request", new_callable=AsyncMock, return_value=_mock_response(409, conflict),
            ),
            pytest.raises(expected) as excinfo,
        ):
            await self._send(client, command, request_id="order-42")

        error = excinfo.value
        assert error.reason == "request_id_conflict"
        assert error.request_id == "order-42"
        assert error.status == 409
        assert error.details == {"request_id": "order-42", "retained_command_id": "cmd-7"}
        assert isinstance(error.__cause__, ServerError)

    @pytest.mark.parametrize("command", ["signal", "update"])
    @pytest.mark.asyncio
    async def test_request_id_ambiguous_raises_typed_failure_sent_once(self, client: Client, command: str) -> None:
        ambiguous = {
            "workflow_id": "wf-1",
            "reason": "request_id_ambiguous",
            "outcome": "rejected_request_id_ambiguous",
            "command_status": "rejected",
            "rejection_reason": "request_id_ambiguous",
            "retained": True,
            "intent_verified": False,
            "retryable": False,
            "message": "The request_id matches an ambiguous retained command identity.",
        }
        expected = SignalFailed if command == "signal" else UpdateFailed
        with (
            patch.object(
                client._http, "request", new_callable=AsyncMock, return_value=_mock_response(409, ambiguous),
            ) as mock,
            pytest.raises(expected) as excinfo,
        ):
            await self._send(client, command, request_id="legacy-key")

        error = excinfo.value
        assert mock.await_count == 1
        assert error.reason == "request_id_ambiguous"
        assert error.request_id == "legacy-key"
        assert error.status == 409
        assert error.body == ambiguous
        assert error.details == {
            "outcome": "rejected_request_id_ambiguous",
            "retained": True,
            "intent_verified": False,
            "retryable": False,
        }

    @pytest.mark.parametrize("command", ["signal", "update"])
    @pytest.mark.asyncio
    async def test_legacy_unverified_receipt_is_returned_not_raised(self, client: Client, command: str) -> None:
        legacy = {
            "outcome": "received" if command == "signal" else "accepted",
            "command_id": "cmd-legacy",
            "run_id": "run-1",
            "request_id": "legacy-key",
            "retained": True,
            "intent_verified": False,
        }
        if command == "update":
            legacy.update({"update_status": "accepted", "update_id": "upd-legacy"})
        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=_mock_response(202, legacy),
        ) as mock:
            receipt = await self._send(client, command, request_id="legacy-key")

        assert mock.await_count == 1
        assert receipt == legacy
        assert receipt["intent_verified"] is False

    @pytest.mark.parametrize("command", ["signal", "update"])
    @pytest.mark.asyncio
    async def test_transport_failure_carries_request_id(self, command: str) -> None:
        attempts: list[bytes] = []

        def handler(request: httpx.Request) -> httpx.Response:
            attempts.append(request.content)
            raise httpx.ConnectError("connection refused", request=request)

        client = await self._transport_client(handler, max_attempts=2)
        try:
            with pytest.raises(httpx.ConnectError) as excinfo:
                await self._send(client, command)
        finally:
            await client.aclose()

        assert len(attempts) == 2
        key = json.loads(attempts[0])["request_id"]
        assert key.startswith(f"sdk-python-{command}-")
        assert json.loads(attempts[1])["request_id"] == key
        assert excinfo.value.request_id == key

    @pytest.mark.parametrize("command", ["signal", "update"])
    @pytest.mark.asyncio
    async def test_retained_receipt_is_returned_unchanged(self, client: Client, command: str) -> None:
        retained = {
            "outcome": "received" if command == "signal" else "accepted",
            "command_id": "cmd-7",
            "request_id": "order-42",
            "retained": True,
            "intent_verified": True,
        }
        if command == "update":
            retained.update({"update_status": "accepted", "update_id": "upd-7"})
        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=_mock_response(202, retained),
        ):
            receipt = await self._send(client, command, request_id="order-42")

        assert receipt == retained

    @pytest.mark.asyncio
    async def test_signal_and_update_do_not_send_x_request_id_header(self) -> None:
        seen: list[httpx.Headers] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request.headers)
            return httpx.Response(202, json={"outcome": "received"})

        client = await self._transport_client(handler)
        try:
            await self._send(client, "signal", request_id="order-42")
            await self._send(client, "update", request_id="order-42")
        finally:
            await client.aclose()

        assert len(seen) == 2
        assert all("x-request-id" not in headers for headers in seen)

    @pytest.mark.asyncio
    async def test_handle_signal_forwards_request_id_and_returns_receipt(self, client: Client) -> None:
        receipt = {"outcome": "received", "request_id": "order-42"}
        client.signal_workflow = AsyncMock(return_value=receipt)
        handle = WorkflowHandle(client, workflow_id="wf-1")

        assert await handle.signal("approve", ["x"], request_id="order-42") == receipt
        client.signal_workflow.assert_awaited_once_with("wf-1", "approve", args=["x"], request_id="order-42")


class TestUpdateWorkflow:
    @pytest.mark.asyncio
    async def test_failed_update_retries_preserve_failure_identity(self, client: Client) -> None:
        body = {
            "update_status": "failed", "accepted": True,
            "failure_message": "inventory unavailable", "workflow_id": "wf-1",
            "run_id": "run-1", "update_id": "update-1", "failure_id": "failure-1",
        }
        with patch.object(
            client._http, "request", new_callable=AsyncMock, return_value=_mock_response(422, body),
        ) as request:
            failures = []
            for _ in range(2):
                with pytest.raises(UpdateFailed) as exc_info:
                    await client.update_workflow(
                        "wf-1", "reserve", wait_for="completed", request_id="request-1",
                    )
                failures.append(exc_info.value)
            assert request.await_count == 2
            assert all(call.kwargs["json"]["request_id"] == "request-1"
                       for call in request.await_args_list)
        for error in failures:
            assert str(error) == "inventory unavailable"
            assert error.status == 422
            assert error.body == body
            assert (error.workflow_id, error.run_id, error.update_id, error.failure_id) == (
                "wf-1", "run-1", "update-1", "failure-1",
            )

    @pytest.mark.asyncio
    async def test_unsupported_wait_stage_raises_typed_error_before_update(self) -> None:
        client = Client("http://localhost:8080", token="test-token")
        with (
            patch.object(
                client._http,
                "request",
                new_callable=AsyncMock,
                return_value=_mock_response(200, _supported_runtime_info()),
            ) as request,
            pytest.raises(RuntimeCapabilityUnsupported) as exc_info,
        ):
            await client.update_workflow(
                "wf-1",
                "my-update",
                wait_for="validated",
            )

        assert exc_info.value.operation == "Client.update_workflow"
        assert exc_info.value.supported_values == ("accepted", "completed")
        assert request.await_count == 1
        await client.aclose()

    @pytest.mark.asyncio
    async def test_missing_update_wait_discovery_raises_typed_error(self) -> None:
        client = Client("http://localhost:8080", token="test-token")
        with (
            patch.object(
                client._http,
                "request",
                new_callable=AsyncMock,
                return_value=_mock_response(200, {"control_plane": {}}),
            ),
            pytest.raises(RuntimeDiscoveryUnavailable) as exc_info,
        ):
            await client.update_workflow(
                "wf-1",
                "my-update",
                wait_for="completed",
            )

        assert exc_info.value.operation == "Client.update_workflow"
        assert "supported update wait stages" in str(exc_info.value)
        await client.aclose()

    @pytest.mark.asyncio
    async def test_update(self, client: Client) -> None:
        resp = _mock_response(200, {"outcome": "completed", "result": "updated"})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.update_workflow(
                "wf-1", "my-update", args=["data"], wait_for="completed", wait_timeout_seconds=10
            )
            assert result["outcome"] == "completed"
            call_args = mock.call_args
            assert "/update/my-update" in call_args[0][1]
            body = call_args.kwargs.get("json") or call_args[1].get("json")
            assert body["input"]["codec"] == "avro"
            assert serializer.decode(body["input"]["blob"], codec="avro") == ["data"]
            assert body["wait_for"] == "completed"
            assert body["wait_timeout_seconds"] == 10

    @pytest.mark.asyncio
    async def test_update_rejected(self, client: Client) -> None:
        resp = _mock_response(409, {"reason": "update_rejected", "message": "rejected"})
        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(UpdateRejected),
        ):
            await client.update_workflow("wf-1", "my-update")

    @pytest.mark.asyncio
    async def test_update_no_args(self, client: Client) -> None:
        resp = _mock_response(200, {"outcome": "accepted"})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.update_workflow("wf-1", "my-update")
            body = mock.call_args.kwargs.get("json") or mock.call_args[1].get("json")
            assert "input" not in body
            assert body["request_id"].startswith("sdk-python-update-")
            assert result == {"outcome": "accepted", "request_id": body["request_id"]}

    @pytest.mark.asyncio
    async def test_update_with_request_id(self, client: Client) -> None:
        resp = _mock_response(200, {"outcome": "accepted"})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.update_workflow("wf-1", "my-update", request_id="req-123")
            body = mock.call_args.kwargs.get("json") or mock.call_args[1].get("json")
            assert body["request_id"] == "req-123"
            assert result["request_id"] == "req-123"

    @pytest.mark.asyncio
    async def test_update_request_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "workflow-update-parity.json"
        fixture = json.loads(fixture_path.read_text())
        sdk = fixture["sdk_python"]
        expected = sdk["expected_body"]
        envelope_contract = sdk["payload_envelope"]

        resp = _mock_response(200, {"outcome": "update_completed", "result": {"quota": 50}})

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.update_workflow(**sdk["args"])

        assert result["outcome"] == "update_completed"

        call_args = mock.call_args
        assert call_args.args[0] == fixture["request"]["method"]
        assert call_args.args[1] == f"/api{fixture['request']['path']}"
        body = call_args.kwargs.get("json") or call_args[1].get("json")

        for field, value in expected.items():
            assert body[field] == value

        envelope = body[envelope_contract["field"]]
        assert envelope["codec"] == envelope_contract["codec"]
        assert serializer.decode(envelope["blob"], codec=envelope["codec"]) == envelope_contract["decoded"]

        semantic = fixture["semantic_body"]
        assert sdk["args"]["workflow_id"] == semantic["workflow_id"]
        assert sdk["args"]["update_name"] == semantic["update_name"]
        assert sdk["args"]["wait_for"] == semantic["wait_for"]


class TestGetResult:
    @pytest.mark.asyncio
    async def test_completed_result_on_later_history_page(self, client: Client) -> None:
        handle = WorkflowHandle(client, workflow_id="wf-1", run_id="run-1", workflow_type="greeter")
        client._describe_workflow_execution = AsyncMock(
            return_value=WorkflowExecution(
                workflow_id="wf-1", run_id="run-1", workflow_type="greeter", status="completed",
            )
        )
        client.get_history = AsyncMock(side_effect=[
            {"events": [{"event_type": "WorkflowStarted"}], "next_page_token": "page two"},
            {"events": [{"event_type": "WorkflowCompleted", "payload": {
                "output": serializer.encode(42, codec="avro"), "payload_codec": "avro",
            }}], "next_page_token": None},
        ])

        assert await client.get_result(handle) == 42
        assert client.get_history.await_args_list[0].args == ("wf-1", "run-1")
        assert client.get_history.await_args_list[0].kwargs == {"page_size": 1000, "next_page_token": None}
        assert client.get_history.await_args_list[1].kwargs == {
            "page_size": 1000, "next_page_token": "page two",
        }

    @pytest.mark.asyncio
    async def test_repeated_history_page_token_fails(self, client: Client) -> None:
        handle = WorkflowHandle(client, workflow_id="wf-1", run_id="run-1", workflow_type="greeter")
        client._describe_workflow_execution = AsyncMock(
            return_value=WorkflowExecution(
                workflow_id="wf-1", run_id="run-1", workflow_type="greeter", status="completed",
            )
        )
        client.get_history = AsyncMock(return_value={"events": [], "next_page_token": "same"})

        with pytest.raises(RuntimeError, match="repeated a page token"):
            await client.get_result(handle)
        assert client.get_history.await_count == 2

    @pytest.mark.asyncio
    async def test_completed_result_uses_event_payload_codec(self, client: Client) -> None:
        handle = WorkflowHandle(client, workflow_id="wf-1", run_id="run-1", workflow_type="greeter")
        client._describe_workflow_execution = AsyncMock(
            return_value=WorkflowExecution(
                workflow_id="wf-1",
                run_id="run-1",
                workflow_type="greeter",
                status="completed",
                payload_codec="avro",
            )
        )
        client.get_history = AsyncMock(
            return_value={
                "events": [
                    {
                        "event_type": "WorkflowCompleted",
                        "payload": {
                            "output": serializer.encode({"greeting": "hello"}, codec="avro"),
                            "payload_codec": "avro",
                        },
                    }
                ]
            }
        )

        result = await client.get_result(handle)

        assert result == {"greeting": "hello"}

    @pytest.mark.asyncio
    async def test_completed_result_uses_describe_payload_codec_fallback(self, client: Client) -> None:
        handle = WorkflowHandle(client, workflow_id="wf-1", run_id="run-1", workflow_type="greeter")
        client._describe_workflow_execution = AsyncMock(
            return_value=WorkflowExecution(
                workflow_id="wf-1",
                run_id="run-1",
                workflow_type="greeter",
                status="completed",
                payload_codec="avro",
            )
        )
        client.get_history = AsyncMock(
            return_value={
                "events": [
                    {
                        "event_type": "WorkflowCompleted",
                        "payload": {
                            "output": serializer.encode({"greeting": "hello"}, codec="avro"),
                        },
                    }
                ]
            }
        )

        result = await client.get_result(handle)

        assert result == {"greeting": "hello"}

    # Regression guards for #432: the server emits PascalCase event_type
    # strings and stores the workflow return value under `output`. The SDK
    # used to accept snake_case event names and fall back to `result` —
    # both forms of protocol drift are now refused.

    @pytest.mark.asyncio
    async def test_snake_case_workflow_completed_is_not_accepted(self, client: Client) -> None:
        handle = WorkflowHandle(client, workflow_id="wf-1", run_id="run-1", workflow_type="greeter")
        client._describe_workflow_execution = AsyncMock(
            return_value=WorkflowExecution(
                workflow_id="wf-1",
                run_id="run-1",
                workflow_type="greeter",
                status="completed",
                payload_codec="avro",
            )
        )
        client.get_history = AsyncMock(
            return_value={
                "events": [
                    {
                        "event_type": "workflow_completed",
                        "payload": {
                            "output": serializer.encode({"greeting": "hello"}, codec="avro"),
                            "payload_codec": "avro",
                        },
                    }
                ]
            }
        )

        assert await client.get_result(handle) is None

    @pytest.mark.asyncio
    async def test_snake_case_workflow_failed_is_not_accepted(self, client: Client) -> None:
        handle = WorkflowHandle(client, workflow_id="wf-1", run_id="run-1", workflow_type="greeter")
        client._describe_workflow_execution = AsyncMock(
            return_value=WorkflowExecution(
                workflow_id="wf-1",
                run_id="run-1",
                workflow_type="greeter",
                status="failed",
                payload_codec="avro",
            )
        )
        client.get_history = AsyncMock(
            return_value={
                "events": [
                    {
                        "event_type": "workflow_failed",
                        "payload": {"message": "boom", "exception_class": "RuntimeError"},
                    }
                ]
            }
        )

        assert await client.get_result(handle) is None

    @pytest.mark.asyncio
    async def test_result_field_is_not_read_as_output_fallback(self, client: Client) -> None:
        handle = WorkflowHandle(client, workflow_id="wf-1", run_id="run-1", workflow_type="greeter")
        client._describe_workflow_execution = AsyncMock(
            return_value=WorkflowExecution(
                workflow_id="wf-1",
                run_id="run-1",
                workflow_type="greeter",
                status="completed",
                payload_codec="avro",
            )
        )
        client.get_history = AsyncMock(
            return_value={
                "events": [
                    {
                        "event_type": "WorkflowCompleted",
                        "payload": {
                            "result": serializer.encode({"greeting": "hello"}, codec="avro"),
                            "payload_codec": "avro",
                        },
                    }
                ]
            }
        )

        assert await client.get_result(handle) is None


class TestRegisterWorker:
    @pytest.mark.asyncio
    async def test_register_requires_capability_manifest_before_transport(self, client: Client) -> None:
        with (
            patch.object(client._http, "request", new_callable=AsyncMock) as request,
            pytest.raises(TypeError, match="capability_manifest"),
        ):
            await client.register_worker(worker_id="w1", task_queue="q1")  # type: ignore[call-arg]

        request.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_register_rejects_none_capability_manifest_before_transport(self, client: Client) -> None:
        with (
            patch.object(client._http, "request", new_callable=AsyncMock) as request,
            pytest.raises(ValueError, match="capability_manifest is required"),
        ):
            await client.register_worker(
                worker_id="w1",
                task_queue="q1",
                capability_manifest=None,  # type: ignore[arg-type]
            )

        request.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_register_worker_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "worker-register-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(201, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.register_worker(**fixture["sdk_python"]["kwargs"])

        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert mock.call_args.kwargs["json"] == fixture["request"]["body"]
        assert result == fixture["response_body"]
        assert result["worker_id"] == fixture["semantic_body"]["worker_id"]

    @pytest.mark.asyncio
    async def test_register(self, client: Client) -> None:
        resp = _mock_response(201, {"worker_id": "w1", "registered": True})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.register_worker(
                worker_id="w1",
                task_queue="q1",
                supported_workflow_types=["greeter"],
                workflow_definition_fingerprints={"greeter": "sha256:abc"},
                workflow_command_contracts={
                    "greeter": {
                        "queries": [],
                        "signals": [],
                        "updates": ["replace"],
                    }
                },
                supported_activity_types=["greet"],
                capability_manifest=PORTABLE_WORKER_AFFINITY_CAPABILITY_MANIFEST,
            )
            assert result["registered"] is True
            body = mock.call_args.kwargs.get("json") or mock.call_args[1].get("json")
            assert body["runtime"] == "python"
            assert body["capability_manifest"] == PORTABLE_WORKER_AFFINITY_CAPABILITY_MANIFEST
            assert body["workflow_definition_fingerprints"] == {"greeter": "sha256:abc"}
            assert body["workflow_command_contracts"] == {
                "greeter": {
                    "queries": [],
                    "signals": [],
                    "updates": ["replace"],
                }
            }

    @pytest.mark.asyncio
    async def test_register_preserves_explicit_worker_capabilities(self, client: Client) -> None:
        resp = _mock_response(201, {"worker_id": "w1", "registered": True})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.register_worker(
                worker_id="w1",
                task_queue="q1",
                runtime="external",
                sdk_version="custom-sdk/9.9.9",
                capabilities=["custom_capability", "typed_search_attributes"],
                capability_manifest=SYNTHETIC_EXTERNAL_CAPABILITY_MANIFEST,
            )
            body = mock.call_args.kwargs.get("json") or mock.call_args[1].get("json")
            assert body == {
                "worker_id": "w1",
                "task_queue": "q1",
                "runtime": "external",
                "sdk_version": "custom-sdk/9.9.9",
                "supported_workflow_types": [],
                "supported_activity_types": [],
                "capabilities": ["custom_capability", "typed_search_attributes"],
                "capability_manifest": SYNTHETIC_EXTERNAL_CAPABILITY_MANIFEST,
            }

    @pytest.mark.asyncio
    async def test_register_sends_worker_capacity_when_configured(self, client: Client) -> None:
        resp = _mock_response(201, {"worker_id": "w1", "registered": True})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.register_worker(
                worker_id="w1",
                task_queue="q1",
                max_concurrent_workflow_tasks=3,
                max_concurrent_activity_tasks=7,
                capability_manifest=PORTABLE_WORKER_AFFINITY_CAPABILITY_MANIFEST,
            )
            body = mock.call_args.kwargs.get("json") or mock.call_args[1].get("json")
            assert body["max_concurrent_workflow_tasks"] == 3
            assert body["max_concurrent_activity_tasks"] == 7

    @pytest.mark.asyncio
    async def test_register_sends_worker_process_state_when_configured(self, client: Client) -> None:
        resp = _mock_response(201, {"worker_id": "w1", "registered": True})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.register_worker(
                worker_id="w1",
                task_queue="q1",
                task_slots={"workflow_available": 2, "activity_available": 5},
                process_metrics={
                    "host": "worker-host",
                    "process_id": 1234,
                    "process_started_at": "2026-05-18T21:00:00Z",
                },
                capability_manifest=PORTABLE_WORKER_AFFINITY_CAPABILITY_MANIFEST,
            )
            body = mock.call_args.kwargs.get("json") or mock.call_args[1].get("json")
            assert body["task_slots"] == {"workflow_available": 2, "activity_available": 5}
            assert body["process_metrics"] == {
                "host": "worker-host",
                "process_id": 1234,
                "process_started_at": "2026-05-18T21:00:00Z",
            }

    @pytest.mark.asyncio
    async def test_register_rejects_non_positive_worker_capacity(self, client: Client) -> None:
        with pytest.raises(ValueError, match="max_concurrent_workflow_tasks"):
            await client.register_worker(
                worker_id="w1",
                task_queue="q1",
                max_concurrent_workflow_tasks=0,
                capability_manifest=PORTABLE_WORKER_AFFINITY_CAPABILITY_MANIFEST,
            )

        with pytest.raises(ValueError, match="max_concurrent_activity_tasks"):
            await client.register_worker(
                worker_id="w1",
                task_queue="q1",
                max_concurrent_activity_tasks=0,
                capability_manifest=PORTABLE_WORKER_AFFINITY_CAPABILITY_MANIFEST,
            )

    @pytest.mark.asyncio
    async def test_register_advertises_installed_package_version(self, client: Client) -> None:
        from importlib.metadata import version as _pkg_version

        import durable_workflow

        installed = _pkg_version("durable-workflow")
        assert durable_workflow.__version__ == installed

        resp = _mock_response(201, {"worker_id": "w1", "registered": True})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.register_worker(
                worker_id="w1",
                task_queue="q1",
                capability_manifest=PORTABLE_WORKER_AFFINITY_CAPABILITY_MANIFEST,
            )
            body = mock.call_args.kwargs.get("json") or mock.call_args[1].get("json")
            assert body["sdk_version"] == f"durable-workflow-python/{installed}"

    @pytest.mark.asyncio
    async def test_register_honors_explicit_sdk_version_override(self, client: Client) -> None:
        resp = _mock_response(201, {"worker_id": "w1", "registered": True})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.register_worker(
                worker_id="w1",
                task_queue="q1",
                sdk_version="custom-runtime/9.9.9",
                capability_manifest=PORTABLE_WORKER_AFFINITY_CAPABILITY_MANIFEST,
            )
            body = mock.call_args.kwargs.get("json") or mock.call_args[1].get("json")
            assert body["sdk_version"] == "custom-runtime/9.9.9"

    @pytest.mark.asyncio
    async def test_deregister_registration_uses_worker_plane_route_and_headers(self) -> None:
        client = Client(
            "http://localhost:8080",
            control_token="operator-token",
            worker_token="worker-token",
            namespace="workers",
        )
        response_body = {
            "worker_id": "worker / one",
            "outcome": "deregistered",
            "recovered_workflow_task_count": 2,
        }
        resp = _mock_response(200, response_body)

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.deregister_worker_registration("worker / one")

        assert result == response_body
        assert result["worker_id"] == "worker / one"
        assert result["outcome"] == "deregistered"
        assert result["recovered_workflow_task_count"] == 2
        assert mock.call_args.args[:2] == (
            "DELETE",
            "/api/worker/registrations/worker%20%2F%20one",
        )
        headers = mock.call_args.kwargs["headers"]
        assert headers["Authorization"] == "Bearer worker-token"
        assert headers["X-Namespace"] == "workers"
        assert headers["X-Durable-Workflow-Protocol-Version"] == PROTOCOL_VERSION
        assert "X-Durable-Workflow-Control-Plane-Version" not in headers

        await client.aclose()

    @pytest.mark.asyncio
    async def test_deregister_registration_propagates_http_403(self, client: Client) -> None:
        resp = _mock_response(
            403,
            {
                "reason": "worker_registration_forbidden",
                "message": "worker token cannot deregister this registration",
            },
        )

        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(ServerError) as exc_info,
        ):
            await client.deregister_worker_registration("worker-1")

        assert exc_info.value.status == 403
        assert exc_info.value.reason() == "worker_registration_forbidden"

    @pytest.mark.asyncio
    async def test_deregister_registration_treats_absent_worker_as_already_removed(
        self, client: Client
    ) -> None:
        resp = _mock_response(
            404,
            {
                "reason": "worker_not_found",
                "message": "worker is already absent",
            },
        )

        with patch.object(
            client._http,
            "request",
            new_callable=AsyncMock,
            return_value=resp,
        ):
            result = await client.deregister_worker_registration("worker-1")

        assert result == {
            "worker_id": "worker-1",
            "outcome": "already_deregistered",
            "recovered_workflow_task_count": 0,
        }


class TestWorkers:
    @pytest.mark.asyncio
    async def test_list_workers_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "worker-list-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.list_workers(**fixture["sdk_python"]["kwargs"])

        method, path = mock.call_args.args[:2]
        split = urlsplit(path)
        assert method == fixture["request"]["method"]
        assert split.path == f"/api{fixture['request']['path']}"
        assert {key: values[0] for key, values in parse_qs(split.query).items()} == fixture["request"]["query"]
        assert result.namespace == fixture["semantic_body"]["namespace"]
        assert [worker.worker_id for worker in result.workers] == fixture["semantic_body"]["worker_ids"]
        assert result.workers[0].task_queue == fixture["semantic_body"]["task_queue"]

    @pytest.mark.asyncio
    async def test_describe_worker_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "worker-describe-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.describe_worker(**fixture["sdk_python"]["args"])

        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert result.worker_id == fixture["semantic_body"]["worker_id"]
        assert result.namespace == fixture["semantic_body"]["namespace"]
        assert result.runtime == fixture["semantic_body"]["runtime"]
        assert result.status == fixture["semantic_body"]["status"]
        assert result.supported_activity_types == fixture["response_body"]["supported_activity_types"]

    @pytest.mark.asyncio
    async def test_deregister_worker_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "worker-deregister-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.deregister_worker(**fixture["sdk_python"]["args"])

        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert result == fixture["response_body"]
        assert result["outcome"] == fixture["semantic_body"]["outcome"]

    @pytest.mark.asyncio
    async def test_worker_id_is_url_encoded(self, client: Client) -> None:
        resp = _mock_response(200, {"worker_id": "worker with spaces", "status": "active"})

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.describe_worker("worker with spaces")

        assert mock.call_args.args[:2] == ("GET", "/api/workers/worker%20with%20spaces")

    @pytest.mark.asyncio
    async def test_list_workers_rejects_non_object_response(self, client: Client) -> None:
        resp = _mock_response(200, ["not", "an", "object"])  # type: ignore[arg-type]

        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp),
            pytest.raises(ServerError, match="invalid_worker_response"),
        ):
            await client.list_workers()


class TestQueryTasks:
    @pytest.mark.asyncio
    async def test_poll_keeps_fixture_request_but_refuses_missing_query_lease(self, client: Client) -> None:
        from durable_workflow.errors import QueryTaskAuthorityLost

        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "query-task-poll-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with (
            patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock,
            pytest.raises(QueryTaskAuthorityLost) as refusal,
        ):
            await client.poll_query_task(**fixture["sdk_python"]["kwargs"])

        assert refusal.value.query_task_id == fixture["semantic_body"]["query_task_id"]
        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        request_body = mock.call_args.kwargs["json"]
        assert request_body["worker_id"] == fixture["request"]["body"]["worker_id"]
        assert request_body["task_queue"] == fixture["request"]["body"]["task_queue"]
        assert isinstance(request_body["poll_request_id"], str)
        assert request_body["poll_request_id"] != ""

    @pytest.mark.asyncio
    async def test_complete_query_task_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "query-task-complete-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.complete_query_task(**fixture["sdk_python"]["kwargs"])

        assert result == fixture["response_body"]
        assert result["outcome"] == fixture["semantic_body"]["outcome"]
        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert mock.call_args.kwargs["json"] == fixture["sdk_python"]["request_body"]

    @pytest.mark.asyncio
    async def test_fail_query_task_matches_polyglot_fixture(self, client: Client) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "control-plane" / "query-task-fail-parity.json"
        fixture = json.loads(fixture_path.read_text())
        resp = _mock_response(200, fixture["response_body"])

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.fail_query_task(**fixture["sdk_python"]["kwargs"])

        assert result == fixture["response_body"]
        assert result["outcome"] == fixture["semantic_body"]["outcome"]
        assert mock.call_args.args[:2] == (fixture["request"]["method"], f"/api{fixture['request']['path']}")
        assert mock.call_args.kwargs["json"] == fixture["request"]["body"]

    @pytest.mark.asyncio
    async def test_poll_query_task_returns_task_payload(self, client: Client) -> None:
        from tests.query_task_helpers import query_task_delivery

        response_task = query_task_delivery({"query_task_id": "qt1"}, worker_id="w1", task_queue="q1")
        resp = _mock_response(200, {"task": response_task})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            task = await client.poll_query_task(worker_id="w1", task_queue="q1", timeout=5.0)

            assert task == response_task
            assert mock.call_args.args[:2] == ("POST", "/api/worker/query-tasks/poll")
            body = mock.call_args.kwargs["json"]
            assert body["worker_id"] == "w1"
            assert body["task_queue"] == "q1"
            assert body["timeout_seconds"] == 5
            assert mock.call_args.kwargs["timeout"] == 10.0
            assert isinstance(body["poll_request_id"], str)
            assert body["poll_request_id"] != ""

    @pytest.mark.asyncio
    async def test_poll_query_task_retries_once_with_same_poll_request_id_after_timeout(
        self, client: Client
    ) -> None:
        from tests.query_task_helpers import query_task_delivery

        response_task = {"task": query_task_delivery({"query_task_id": "qt1"}, worker_id="w1", task_queue="q1")}

        with patch.object(
            client._http,
            "request",
            new_callable=AsyncMock,
            side_effect=[httpx.TimeoutException("timeout"), _mock_response(200, response_task)],
        ) as mock:
            task = await client.poll_query_task(worker_id="w1", task_queue="q1", timeout=5.0)

        assert task == response_task["task"]
        assert mock.await_count == 2

        first_body = mock.await_args_list[0].kwargs["json"]
        second_body = mock.await_args_list[1].kwargs["json"]
        assert first_body["worker_id"] == "w1"
        assert first_body["task_queue"] == "q1"
        assert first_body["poll_request_id"] == second_body["poll_request_id"]

    @pytest.mark.asyncio
    async def test_complete_query_task_sends_avro_result_envelope(self, client: Client) -> None:
        resp = _mock_response(200, {"outcome": "completed"})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            result = await client.complete_query_task(
                query_task_id="qt1",
                lease_owner="w1",
                query_task_attempt=2,
                result={"ok": True},
                codec="avro",
            )

            assert result["outcome"] == "completed"
            body = mock.call_args.kwargs["json"]
            assert body["lease_owner"] == "w1"
            assert body["query_task_attempt"] == 2
            assert body["result"] == {"ok": True}
            assert body["result_envelope"]["codec"] == "avro"
            assert serializer.decode_envelope(body["result_envelope"]) == {"ok": True}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("nested", [False, True])
    async def test_complete_query_task_encodes_bytes_through_real_http_transport(
        self, client: Client, nested: bool,
    ) -> None:
        fixture_path = Path(__file__).parent / "fixtures/codec_regressions/query-result-nested-bytes.json"
        fixture = json.loads(fixture_path.read_text())
        value = serializer.decode(fixture["framing"]["wire_base64"], codec="avro")
        result_value = value if nested else value["payload"]
        seen = []

        def receive(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content)
            seen.append(body)
            assert request.url.path == "/api/worker/query-tasks/qt-bytes/complete"
            assert "result" not in body
            assert body["result_envelope"]["codec"] == "avro"
            assert serializer.decode_envelope(body["result_envelope"]) == result_value
            if nested:
                assert body["result_envelope"]["blob"] == fixture["framing"]["wire_base64"]
            return httpx.Response(200, json={"outcome": "completed"})

        client._cluster_info = _supported_runtime_info()
        await client._http.aclose()
        client._http = httpx.AsyncClient(base_url=client.base_url, transport=httpx.MockTransport(receive))
        async with client:
            receipt = await client.complete_query_task(
                query_task_id="qt-bytes", lease_owner="worker-bytes", query_task_attempt=1, result=result_value,
            )
        assert receipt["outcome"] == "completed"
        assert len(seen) == 1

    @pytest.mark.asyncio
    async def test_complete_query_task_rejects_json_payload_codec(self, client: Client) -> None:
        with pytest.raises(ValueError, match="unsupported_payload_codec.*HTTP document transport"):
            await client.complete_query_task(
                query_task_id="qt-json",
                lease_owner="w1",
                query_task_attempt=1,
                result={"stale": True},
                codec="json",
            )

    @pytest.mark.asyncio
    async def test_fail_query_task_sends_failure_reason(self, client: Client) -> None:
        resp = _mock_response(200, {"outcome": "failed"})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as mock:
            await client.fail_query_task(
                query_task_id="qt1",
                lease_owner="w1",
                query_task_attempt=3,
                message="unknown query",
                reason="rejected_unknown_query",
                failure_type="QueryFailed",
            )

            body = mock.call_args.kwargs["json"]
            assert body["failure"] == {
                "message": "unknown query",
                "reason": "rejected_unknown_query",
                "type": "QueryFailed",
            }

    @pytest.mark.asyncio
    async def test_update_validation_worker_protocol_methods(self, client: Client) -> None:
        responses = [
            _mock_response(200, {"task": {"update_validation_task_id": "uv1"}}),
            _mock_response(200, {"outcome": "approved"}),
            _mock_response(200, {"outcome": "rejected"}),
        ]
        with patch.object(
            client._http,
            "request",
            new_callable=AsyncMock,
            side_effect=responses,
        ) as mock:
            task = await client.poll_update_validation_task(worker_id="w1", task_queue="q1", timeout=5.0)
            await client.approve_update_validation_task(
                update_validation_task_id="uv1",
                lease_owner="w1",
                update_validation_attempt=2,
            )
            await client.reject_update_validation_task(
                update_validation_task_id="uv1",
                lease_owner="w1",
                update_validation_attempt=2,
                message="approval required",
                reason="update_validator_rejected",
                failure_type="ValueError",
                validation_errors={"approved": ["must be true"]},
            )

        assert task == {"update_validation_task_id": "uv1"}
        assert mock.await_args_list[0].args[:2] == (
            "POST",
            "/api/worker/update-validation-tasks/poll",
        )
        assert mock.await_args_list[1].args[:2] == (
            "POST",
            "/api/worker/update-validation-tasks/uv1/approve",
        )
        rejection = mock.await_args_list[2].kwargs["json"]
        assert rejection["update_validation_attempt"] == 2
        assert rejection["failure"]["reason"] == "update_validator_rejected"
        assert rejection["failure"]["validation_errors"] == {"approved": ["must be true"]}


class TestGetClusterInfo:
    @pytest.mark.asyncio
    async def test_worker_token_authenticates_discovery(self) -> None:
        client = Client("http://localhost:8080", worker_token="worker-token", namespace="workers")
        resp = _mock_response(200, {"version": "2.0.0"})

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as request:
            info = await client.get_cluster_info()

        assert info == {"version": "2.0.0"}
        headers = request.call_args.kwargs["headers"]
        assert headers["Authorization"] == "Bearer worker-token"
        assert headers["X-Namespace"] == "workers"
        assert headers["X-Durable-Workflow-Protocol-Version"] == PROTOCOL_VERSION
        assert "X-Durable-Workflow-Control-Plane-Version" not in headers

        await client.aclose()

    @pytest.mark.asyncio
    async def test_control_token_authenticates_discovery(self) -> None:
        client = Client("http://localhost:8080", control_token="operator-token", namespace="operations")
        resp = _mock_response(200, {"version": "2.0.0"})

        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp) as request:
            info = await client.get_cluster_info()

        assert info == {"version": "2.0.0"}
        headers = request.call_args.kwargs["headers"]
        assert headers["Authorization"] == "Bearer operator-token"
        assert headers["X-Namespace"] == "operations"
        assert headers["X-Durable-Workflow-Control-Plane-Version"] == CONTROL_PLANE_VERSION
        assert "X-Durable-Workflow-Protocol-Version" not in headers

        await client.aclose()

    @pytest.mark.asyncio
    async def test_returns_dict_payload(self, client: Client) -> None:
        payload = {"version": "2.0.0", "capabilities": {"workflow": True}}
        resp = _mock_response(200, payload)
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp):
            info = await client.get_cluster_info()
            assert info == payload

    @pytest.mark.asyncio
    async def test_accepts_empty_dict(self, client: Client) -> None:
        resp = _mock_response(200, {})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp):
            info = await client.get_cluster_info()
            assert info == {}

    @pytest.mark.asyncio
    async def test_rejects_list_payload(self, client: Client) -> None:
        resp = httpx.Response(200, content=b"[]", headers={"content-type": "application/json"},
                              request=httpx.Request("GET", "http://test"))
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp):
            with pytest.raises(ServerError) as exc:
                await client.get_cluster_info()
            assert exc.value.reason() == "invalid_cluster_info"

    @pytest.mark.asyncio
    async def test_rejects_string_payload(self, client: Client) -> None:
        resp = httpx.Response(200, content=b'"oops"', headers={"content-type": "application/json"},
                              request=httpx.Request("GET", "http://test"))
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp):
            with pytest.raises(ServerError) as exc:
                await client.get_cluster_info()
            assert exc.value.reason() == "invalid_cluster_info"


class TestHealth:
    @pytest.mark.asyncio
    async def test_returns_dict_payload(self, client: Client) -> None:
        resp = _mock_response(200, {"status": "ok"})
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp):
            assert await client.health() == {"status": "ok"}

    @pytest.mark.asyncio
    async def test_rejects_non_dict(self, client: Client) -> None:
        resp = httpx.Response(200, content=b"true", headers={"content-type": "application/json"},
                              request=httpx.Request("GET", "http://test"))
        with patch.object(client._http, "request", new_callable=AsyncMock, return_value=resp):
            with pytest.raises(ServerError) as exc:
                await client.health()
            assert exc.value.reason() == "invalid_health_response"
