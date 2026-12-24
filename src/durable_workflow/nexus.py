"""Nexus service-operation request and replay result helpers."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from . import serializer
from ._search_attributes import as_sent
from .errors import NexusOperationFailed

NEXUS_CALLER_SDK_LANGUAGE = "sdk-python"

_FAILURE_STATUSES = {"failed", "cancelled", "canceled", "timed_out", "timeout"}
_FAILURE_OUTCOMES = {
    "failed",
    "handler_failed",
    "cancelled",
    "canceled",
    "timed_out",
    "timeout",
    "dispatch_failed",
    "handler_unavailable",
    "worker_unavailable",
}


def _optional_str(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


def _json_default(value: Any) -> str:
    return str(value)


def _clean_dict(values: Mapping[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in values.items() if value is not None}


def stable_nexus_idempotency_key(
    *,
    workflow_id: str,
    run_id: str,
    ordinal: int,
    endpoint_name: str,
    service_name: str,
    operation_name: str,
    arguments: Sequence[Any],
    target_namespace: str | None = None,
) -> str:
    """Return a deterministic idempotency key for one workflow-side Nexus call."""
    source = {
        "schema": "durable-workflow.v2.sdk-python.nexus-idempotency-key",
        "workflow_id": workflow_id,
        "run_id": run_id,
        "ordinal": ordinal,
        "endpoint_name": endpoint_name,
        "service_name": service_name,
        "operation_name": operation_name,
        "arguments": list(arguments),
    }
    if target_namespace is not None:
        source["target_namespace"] = target_namespace
    encoded = json.dumps(source, sort_keys=True, separators=(",", ":"), default=_json_default)
    return f"dw-py-nexus-{hashlib.sha256(encoded.encode()).hexdigest()}"


def nexus_request_payload(
    *,
    arguments: Sequence[Any],
    payload_codec: str | None = None,
    mode: str | None = None,
    wait_for: str | None = None,
    wait_timeout_seconds: int | None = None,
    idempotency_key: str | None = None,
    caller_namespace: str | None = None,
    caller_workflow_instance_id: str | None = None,
    caller_workflow_run_id: str | None = None,
    target_workflow_instance_id: str | None = None,
    target_workflow_run_id: str | None = None,
    connection: str | None = None,
    queue: str | None = None,
    business_key: str | None = None,
    labels: Mapping[str, Any] | None = None,
    memo: Mapping[str, Any] | None = None,
    search_attributes: Mapping[str, Any] | None = None,
    duplicate_start_policy: str | None = None,
) -> dict[str, Any]:
    """Build the server execute-operation request body."""
    codec = payload_codec or serializer.AVRO_CODEC
    return _clean_dict({
        "arguments": serializer.encode(list(arguments), codec=codec),
        "payload_codec": codec,
        "mode_override": mode,
        "wait_for": wait_for,
        "wait_timeout_seconds": wait_timeout_seconds,
        "idempotency_key": idempotency_key,
        "caller_namespace": caller_namespace,
        "caller_workflow_instance_id": caller_workflow_instance_id,
        "caller_workflow_run_id": caller_workflow_run_id,
        "target_workflow_instance_id": target_workflow_instance_id,
        "target_workflow_run_id": target_workflow_run_id,
        "connection": connection,
        "queue": queue,
        "business_key": business_key,
        "labels": dict(labels) if labels is not None else None,
        "memo": dict(memo) if memo is not None else None,
        "search_attributes": as_sent(search_attributes) if search_attributes is not None else None,
        "duplicate_start_policy": duplicate_start_policy,
    })


@dataclass(frozen=True)
class NexusOperationResult:
    """Durable result recorded for a Nexus service operation."""

    accepted: bool
    service_call_id: str
    endpoint_name: str
    service_name: str
    operation_name: str
    caller_workflow_instance_id: str | None = None
    caller_workflow_run_id: str | None = None
    caller_sdk_language: str = NEXUS_CALLER_SDK_LANGUAGE
    service_sdk_language: str | None = None
    request_payload: dict[str, Any] = field(default_factory=dict)
    response_or_failure_surface: dict[str, Any] = field(default_factory=dict)
    artifact_tuple: dict[str, Any] | None = None
    published_artifact_worker_execution: bool | None = None
    status: str | None = None
    outcome: str | None = None
    reason: str | None = None
    message: str | None = None
    service_error_type: str | None = None
    caller_observed_error_type: str | None = None
    typed_error_message: str | None = None
    result: Any = None
    target_namespace: str | None = None

    @classmethod
    def from_response(
        cls,
        data: Mapping[str, Any],
        *,
        endpoint_name: str,
        service_name: str,
        operation_name: str,
        request_payload: Mapping[str, Any],
        service_sdk_language: str | None = None,
        artifact_tuple: Mapping[str, Any] | None = None,
        published_artifact_worker_execution: bool | None = None,
        target_namespace: str | None = None,
    ) -> NexusOperationResult:
        call = data.get("service_call")
        source = call if isinstance(call, Mapping) else data
        service_call_id = (
            _optional_str(source.get("service_call_id"))
            or _optional_str(source.get("id"))
            or _optional_str(data.get("service_call_id"))
            or _optional_str(data.get("id"))
            or ""
        )
        accepted = data.get("accepted", source.get("accepted", True)) is not False
        raw = dict(data)
        response_value = source.get("result", data.get("result"))
        return cls(
            accepted=accepted,
            service_call_id=service_call_id,
            endpoint_name=endpoint_name,
            service_name=service_name,
            operation_name=_optional_str(source.get("operation_name")) or operation_name,
            caller_workflow_instance_id=_optional_str(source.get("caller_workflow_instance_id"))
            or _optional_str(data.get("caller_workflow_instance_id"))
            or _optional_str(request_payload.get("caller_workflow_instance_id")),
            caller_workflow_run_id=_optional_str(source.get("caller_workflow_run_id"))
            or _optional_str(data.get("caller_workflow_run_id"))
            or _optional_str(request_payload.get("caller_workflow_run_id")),
            service_sdk_language=service_sdk_language,
            request_payload=dict(request_payload),
            response_or_failure_surface=raw,
            artifact_tuple=dict(artifact_tuple) if artifact_tuple is not None else None,
            published_artifact_worker_execution=published_artifact_worker_execution,
            status=_optional_str(source.get("status")) or _optional_str(data.get("status")),
            outcome=_optional_str(data.get("outcome")) or _optional_str(source.get("outcome")),
            reason=_optional_str(data.get("reason")) or _optional_str(source.get("reason")),
            message=_optional_str(data.get("message")) or _optional_str(source.get("message")),
            service_error_type=_optional_str(source.get("service_error_type"))
            or _optional_str(data.get("service_error_type")),
            caller_observed_error_type=_optional_str(source.get("caller_observed_error_type"))
            or _optional_str(data.get("caller_observed_error_type")),
            typed_error_message=_optional_str(source.get("typed_error_message"))
            or _optional_str(data.get("typed_error_message")),
            result=response_value,
            target_namespace=target_namespace,
        )

    @property
    def is_failure(self) -> bool:
        status = (self.status or "").lower()
        outcome = (self.outcome or "").lower()
        return (
            not self.accepted
            or status in _FAILURE_STATUSES
            or outcome in _FAILURE_OUTCOMES
            or outcome.startswith("rejected")
            or self.service_error_type is not None
            or self.caller_observed_error_type is not None
            or self.typed_error_message is not None
        )

    def to_failure(self) -> NexusOperationFailed:
        message = (
            self.typed_error_message
            or self.message
            or self.reason
            or self.outcome
            or self.status
            or "Nexus service operation failed"
        )
        return NexusOperationFailed(
            message,
            service_call_id=self.service_call_id or None,
            endpoint_name=self.endpoint_name,
            service_name=self.service_name,
            operation_name=self.operation_name,
            status=self.status,
            outcome=self.outcome,
            reason=self.reason,
            service_error_type=self.service_error_type,
            caller_observed_error_type=self.caller_observed_error_type,
            typed_error_message=self.typed_error_message,
            body=self.response_or_failure_surface,
        )

