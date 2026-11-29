"""Persistable protected signal and update commands."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal, cast
from urllib.parse import urlsplit

from ._payload_protection import BoundaryKind, check_protected_frame
from .errors import PayloadProtectionError
from .external_storage import ExternalPayloadReference, RuntimeExternalPayloadReference
from .serializer import AVRO_CODEC

PreparedOperation = Literal["signal", "update"]
_ProtectedInput = str | ExternalPayloadReference | RuntimeExternalPayloadReference
_SCHEMA = "durable-workflow.prepared-payload-command.v1"
_FIELDS = frozenset({
    "schema", "operation", "namespace", "boundary_kind", "workflow_id", "name", "request_id",
    "input", "run_id", "wait_for", "wait_timeout_seconds",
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
    if operation not in ("signal", "update"):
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
    if operation == "signal" and (wait_for is not None or wait_timeout_seconds is not None):
        raise ValueError("prepared signals do not accept wait options")
    if operation == "update" and run_id is not None:
        raise ValueError("prepared updates target the workflow rather than a specific run")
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

    def __post_init__(self) -> None:
        _validate_prepared_target(
            self.operation, self.namespace, self.workflow_id, self.name, self.request_id,
            self.run_id, self.wait_for, self.wait_timeout_seconds,
        )
        if isinstance(self._input, str):
            check_protected_frame(self._input)
        elif isinstance(self._input, ExternalPayloadReference):
            uri = urlsplit(self._input.uri)
            if (
                not uri.scheme or not uri.path.startswith("/") or uri.username is not None
                or any(marker in self._input.uri for marker in ("?", "#"))
            ):
                raise ValueError("prepared payload references require a stable URI without embedded credentials")
        elif not isinstance(self._input, RuntimeExternalPayloadReference):
            raise PayloadProtectionError("payload_envelope_unsupported")

    @property
    def boundary_kind(self) -> BoundaryKind:
        return "signal_input" if self.operation == "signal" else "update_input"

    def _input_envelope(self) -> dict[str, Any]:
        if isinstance(self._input, str):
            return {"codec": AVRO_CODEC, "blob": self._input}
        if isinstance(self._input, ExternalPayloadReference):
            return {"codec": AVRO_CODEC, "external_storage": self._input.to_dict()}
        return {"codec": AVRO_CODEC, "external_payload": self._input.to_dict()}

    def to_dict(self) -> dict[str, Any]:
        """Return a detached, JSON-compatible record of the encrypted request."""
        return {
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

    @classmethod
    def from_dict(cls, data: object) -> PreparedPayloadCommand:
        """Restore a protected request without re-encoding, encrypting, or uploading it."""
        if not isinstance(data, dict) or set(data) != _FIELDS or data["schema"] != _SCHEMA:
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
        )
        if data["boundary_kind"] != command.boundary_kind:
            raise ValueError("prepared payload command boundary does not match its operation")
        return command
