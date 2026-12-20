"""Persistable protected workflow commands."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Literal, cast
from urllib.parse import urlsplit

from ._payload_protection import BoundaryKind, check_protected_frame
from .errors import PayloadProtectionError
from .external_storage import ExternalPayloadReference, RuntimeExternalPayloadReference
from .serializer import AVRO_CODEC

PreparedOperation = Literal["signal", "update", "signal-with-start"]
_ProtectedInput = str | ExternalPayloadReference | RuntimeExternalPayloadReference
_SCHEMA = "durable-workflow.prepared-payload-command.v1"
_FIELDS = frozenset({
    "schema", "operation", "namespace", "boundary_kind", "workflow_id", "name", "request_id",
    "input", "run_id", "wait_for", "wait_timeout_seconds",
})
_ATOMIC_FIELDS = _FIELDS | {"start", "signal_input"}
_START_FIELDS = frozenset({
    "workflow_type", "task_queue", "execution_timeout_seconds", "run_timeout_seconds", "duplicate_policy",
    "closed_run_policy", "memo", "search_attributes", "business_key", "priority", "fairness_key", "fairness_weight",
    # Written from 2.56.0 when a start reserves cleanup time (sdk-python#599).
    "timeout_cleanup_seconds",
})


def _parse_prepared_input(envelope: object) -> _ProtectedInput:
    if not isinstance(envelope, dict) or envelope.get("codec") != AVRO_CODEC:
        raise PayloadProtectionError("payload_envelope_unsupported")
    if set(envelope) == {"codec", "blob"} and isinstance(envelope["blob"], str):
        return envelope["blob"]
    if set(envelope) == {"codec", "external_payload"}:
        return RuntimeExternalPayloadReference.from_dict(envelope["external_payload"])
    if set(envelope) == {"codec", "external_storage"}:
        reference = ExternalPayloadReference.from_dict(envelope["external_storage"])
        if type(reference.size_bytes) is int and reference.to_dict() == envelope["external_storage"]:
            return reference
    raise PayloadProtectionError("payload_envelope_unsupported")


def _validate_prepared_target(
    operation: PreparedOperation,
    namespace: str,
    workflow_id: str,
    name: str,
    request_id: str,
    run_id: str | None,
    wait_for: str | None,
    wait_timeout_seconds: int | None,
) -> None:
    if operation not in ("signal", "update", "signal-with-start"):
        raise ValueError("unsupported prepared payload command operation")
    if not isinstance(namespace, str) or not namespace:
        raise ValueError("prepared payload command namespace must be a nonempty string")
    for label, value in (("workflow_id", workflow_id), ("name", name), ("run_id", run_id)):
        if label == "run_id" and value is None:
            continue
        if not isinstance(value, str) or value in ("", ".", ".."):
            raise ValueError(f"prepared payload command {label} must be a nonempty path segment")
    if not isinstance(request_id, str) or not 1 <= len(request_id) <= 255:
        raise ValueError("prepared payload command request_id must contain 1 to 255 characters")
    if operation != "update" and (wait_for is not None or wait_timeout_seconds is not None):
        raise ValueError("prepared signals do not accept wait options")
    if run_id is not None:
        if operation == "update":
            raise ValueError("prepared updates target the workflow rather than a specific run")
        if operation == "signal-with-start":
            raise ValueError("prepared signal-with-start targets the workflow rather than a specific run")
    if wait_for is not None and wait_for not in ("accepted", "completed"):
        raise ValueError("prepared update wait_for must be 'accepted' or 'completed'")
    if wait_timeout_seconds is not None and (type(wait_timeout_seconds) is not int or wait_timeout_seconds < 1):
        raise ValueError("prepared update wait_timeout_seconds must be a positive integer")


@dataclass(frozen=True, slots=True)
class PreparedPayloadCommand:
    """A protected command that can be saved before admission and sent again.

    Save :meth:`to_dict` as JSON, then pass :meth:`from_dict` the saved record
    to retry. Keep the record in application-controlled storage. It carries
    the original request identity and payload, with credentials and key
    material supplied separately by the sending client.
    """

    operation: PreparedOperation
    namespace: str
    workflow_id: str
    name: str
    request_id: str
    _input: _ProtectedInput = field(repr=False)
    run_id: str | None = None
    wait_for: str | None = None
    wait_timeout_seconds: int | None = None
    _signal_input: _ProtectedInput | None = field(default=None, repr=False)
    _start: str | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        _validate_prepared_target(
            self.operation, self.namespace, self.workflow_id, self.name, self.request_id,
            self.run_id, self.wait_for, self.wait_timeout_seconds,
        )
        self._validate_input(self._input)
        if self.operation == "signal-with-start":
            self._validate_input(self._signal_input)
            start = self._start_options()
            required = (start.get("workflow_type"), start.get("task_queue"))
            if not set(start) <= _START_FIELDS or not all(isinstance(value, str) and value for value in required):
                raise ValueError("invalid prepared signal-with-start metadata")
        elif self._signal_input is not None or self._start is not None:
            raise ValueError("unexpected prepared signal-with-start metadata")

    @staticmethod
    def _validate_input(value: _ProtectedInput | None) -> None:
        if isinstance(value, str):
            check_protected_frame(value)
        elif isinstance(value, ExternalPayloadReference):
            uri = urlsplit(value.uri)
            if (
                not uri.scheme or not uri.path.startswith("/") or uri.username is not None
                or any(marker in value.uri for marker in ("?", "#"))
            ):
                raise ValueError("prepared payload references require a stable URI without embedded credentials")
        elif not isinstance(value, RuntimeExternalPayloadReference):
            raise PayloadProtectionError("payload_envelope_unsupported")

    @property
    def boundary_kind(self) -> BoundaryKind:
        if self.operation == "signal-with-start":
            return "workflow_input"
        return "signal_input" if self.operation == "signal" else "update_input"

    def _input_envelope(self) -> dict[str, Any]:
        return self._envelope(self._input)

    def _signal_envelope(self) -> dict[str, Any]:
        assert self._signal_input is not None
        return self._envelope(self._signal_input)

    @staticmethod
    def _envelope(value: _ProtectedInput) -> dict[str, Any]:
        if isinstance(value, str):
            return {"codec": AVRO_CODEC, "blob": value}
        if isinstance(value, ExternalPayloadReference):
            return {"codec": AVRO_CODEC, "external_storage": value.to_dict()}
        return {"codec": AVRO_CODEC, "external_payload": value.to_dict()}

    def _start_options(self) -> dict[str, Any]:
        options = json.loads(self._start) if self._start is not None else None
        if not isinstance(options, dict):
            raise ValueError("invalid prepared signal-with-start metadata")
        return options

    def to_dict(self) -> dict[str, Any]:
        """Return a detached, JSON-compatible record of the encrypted request."""
        record = {
            "schema": _SCHEMA,
            "operation": self.operation,
            "namespace": self.namespace,
            "boundary_kind": self.boundary_kind,
            "workflow_id": self.workflow_id,
            "name": self.name,
            "request_id": self.request_id,
            "input": self._input_envelope(),
            "run_id": self.run_id,
            "wait_for": self.wait_for,
            "wait_timeout_seconds": self.wait_timeout_seconds,
        }
        if self.operation == "signal-with-start":
            record.update(start=self._start_options(), signal_input=self._signal_envelope())
        return record

    @classmethod
    def from_dict(cls, data: object) -> PreparedPayloadCommand:
        """Restore a protected request without re-encoding, encrypting, or uploading it."""
        if not isinstance(data, dict) or data.get("schema") != _SCHEMA:
            raise ValueError("unsupported prepared payload command record")
        atomic = data.get("operation") == "signal-with-start"
        if set(data) != (_ATOMIC_FIELDS if atomic else _FIELDS):
            raise ValueError("unsupported prepared payload command record")
        command = cls(
            operation=cast(PreparedOperation, data["operation"]),
            namespace=data["namespace"],
            workflow_id=data["workflow_id"],
            name=data["name"],
            request_id=data["request_id"],
            _input=_parse_prepared_input(data["input"]),
            run_id=data["run_id"],
            wait_for=data["wait_for"],
            wait_timeout_seconds=data["wait_timeout_seconds"],
            _signal_input=_parse_prepared_input(data["signal_input"]) if atomic else None,
            _start=json.dumps(data["start"], allow_nan=False) if atomic else None,
        )
        if data["boundary_kind"] != command.boundary_kind:
            raise ValueError("prepared payload command boundary does not match its operation")
        return command
