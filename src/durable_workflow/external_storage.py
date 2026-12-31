"""Large values, which the Server stores outside of a run's history."""

from __future__ import annotations

import re
import threading
from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from .errors import ExternalPayloadIntegrityMismatch, ExternalPayloadUnsupported

RUNTIME_EXTERNAL_PAYLOAD_REFERENCE_SCHEMA = (
    "durable-workflow.v2.runtime-external-payload-reference.v1"
)
PUBLIC_PAYLOAD_CODEC = "avro"
_RUNTIME_REFERENCE_ID = re.compile(r"\Aep_[0-9A-HJKMNP-TV-Z]{26}\Z")


def _unsupported_payload_codec(codec: object) -> ValueError:
    found = "no codec" if codec is None or codec == "" else f"the codec {codec!r}"
    return ValueError(f"unsupported_payload_codec: the payload has {found}; only 'avro' works")


def _require_public_payload_codec(codec: object) -> str:
    if codec != PUBLIC_PAYLOAD_CODEC:
        raise _unsupported_payload_codec(codec)
    return PUBLIC_PAYLOAD_CODEC


class ExternalPayloadIntegrityError(ExternalPayloadIntegrityMismatch, ValueError):
    """Raised when fetched external payload bytes do not match their reference.

    ``codec_error`` names the failed check: ``external_payload_size_mismatch``
    or ``external_payload_sha256_mismatch``.
    """


@dataclass(frozen=True)
class ExternalPayloadStoragePolicy:
    """Normalized external payload storage policy from server or Cloud APIs."""

    enabled: bool
    driver: str | None = None
    threshold_bytes: int | None = None
    config: Mapping[str, Any] = field(default_factory=dict)
    reference: str | None = None
    prefix: str = ""
    mode: str | None = None
    status: str | None = None
    integrity_required: bool = True

    @classmethod
    def from_dict(cls, data: object) -> ExternalPayloadStoragePolicy:
        """Parse a server namespace or Cloud organization storage policy."""
        policy = _extract_policy(data)
        driver = _optional_string(policy.get("driver"), "external payload storage driver")
        enabled = _optional_bool(policy.get("enabled"), "enabled", default=driver is not None)
        threshold_bytes = _optional_positive_int(policy.get("threshold_bytes"), "threshold_bytes")
        config = _optional_mapping(policy.get("config"), "config")
        prefix = _optional_string(policy.get("prefix"), "prefix") or _optional_string(
            config.get("prefix"),
            "config.prefix",
        )
        integrity_required = _optional_bool(
            policy.get("integrity_required"),
            "integrity_required",
            default=True,
        )

        return cls(
            enabled=enabled,
            driver=driver,
            threshold_bytes=threshold_bytes,
            config=config,
            reference=_optional_string(policy.get("reference"), "reference"),
            prefix=prefix or "",
            mode=_optional_string(policy.get("mode"), "mode"),
            status=_optional_string(policy.get("status"), "status"),
            integrity_required=integrity_required,
        )


@dataclass(frozen=True)
class RuntimeExternalPayloadReference:
    """Provider-neutral reference owned by the authenticated namespace runtime."""

    reference_id: str
    sha256: str
    size_bytes: int
    codec: str
    schema: str = RUNTIME_EXTERNAL_PAYLOAD_REFERENCE_SCHEMA

    def __post_init__(self) -> None:
        if self.schema != RUNTIME_EXTERNAL_PAYLOAD_REFERENCE_SCHEMA:
            raise ExternalPayloadUnsupported(
                "unsupported runtime external payload reference schema"
            )
        if _RUNTIME_REFERENCE_ID.fullmatch(self.reference_id) is None:
            raise ExternalPayloadUnsupported(
                "runtime external payload reference_id is malformed",
                reference_id=self.reference_id,
            )
        try:
            _require_public_payload_codec(self.codec)
        except ValueError as exc:
            raise ExternalPayloadUnsupported(str(exc), reference_id=self.reference_id) from exc
        if type(self.size_bytes) is not int or self.size_bytes < 0:
            raise ExternalPayloadUnsupported(
                "runtime external payload size_bytes must be a non-negative integer",
                reference_id=self.reference_id,
            )
        if (
            len(self.sha256) != 64
            or self.sha256 != self.sha256.lower()
            or any(char not in "0123456789abcdef" for char in self.sha256)
        ):
            raise ExternalPayloadUnsupported(
                "runtime external payload sha256 must be a lowercase hex digest",
                reference_id=self.reference_id,
            )

    def to_dict(self) -> dict[str, str | int]:
        return {
            "schema": self.schema,
            "reference_id": self.reference_id,
            "codec": self.codec,
            "size_bytes": self.size_bytes,
            "sha256": self.sha256,
        }

    @classmethod
    def from_dict(cls, data: object) -> RuntimeExternalPayloadReference:
        if not isinstance(data, dict):
            raise ExternalPayloadUnsupported(
                "runtime external payload reference must be an object"
            )
        required_keys = {"schema", "reference_id", "codec", "size_bytes", "sha256"}
        if set(data) != required_keys:
            raise ExternalPayloadUnsupported(
                "runtime external payload reference must contain exactly schema, "
                "reference_id, codec, size_bytes, and sha256"
            )
        reference_id = data.get("reference_id")
        schema = data.get("schema")
        codec = data.get("codec")
        size_bytes = data.get("size_bytes")
        sha256 = data.get("sha256")
        return cls(
            schema=schema if isinstance(schema, str) else "",
            reference_id=reference_id if isinstance(reference_id, str) else "",
            codec=codec if isinstance(codec, str) else "",
            size_bytes=size_bytes if type(size_bytes) is int else -1,
            sha256=sha256 if isinstance(sha256, str) else "",
        )


class ExternalPayloadCache:
    """Bounded cache for verified external payload bytes during replay.

    Cache entries are keyed by the complete reference identity. The client
    puts bytes in only after it has checked their size and SHA-256.
    """

    def __init__(self, *, max_entries: int = 1024, max_bytes: int = 16 * 1024 * 1024) -> None:
        if max_entries < 1:
            raise ValueError("external payload cache max_entries must be at least 1")
        if max_bytes < 1:
            raise ValueError("external payload cache max_bytes must be at least 1")
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self.current_bytes = 0
        self._entries: OrderedDict[tuple[str, str, int, str], bytes] = OrderedDict()
        # A worker answers queries in a thread of its own, with the same cache.
        self._lock = threading.Lock()

    def get(self, reference: RuntimeExternalPayloadReference) -> bytes | None:
        key = self._key(reference)
        with self._lock:
            data = self._entries.get(key)
            if data is not None:
                self._entries.move_to_end(key)
            return data

    def put(self, reference: RuntimeExternalPayloadReference, data: bytes) -> None:
        if len(data) > self.max_bytes:
            return

        key = self._key(reference)
        with self._lock:
            existing = self._entries.pop(key, None)
            if existing is not None:
                self.current_bytes -= len(existing)

            self._entries[key] = data
            self.current_bytes += len(data)
            self._evict()

    def discard(self, reference: RuntimeExternalPayloadReference) -> None:
        """Remove verified bytes for *reference* after external retention cleanup."""
        with self._lock:
            data = self._entries.pop(self._key(reference), None)
            if data is not None:
                self.current_bytes -= len(data)

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
            self.current_bytes = 0

    def __len__(self) -> int:
        return len(self._entries)

    @staticmethod
    def _key(reference: RuntimeExternalPayloadReference) -> tuple[str, str, int, str]:
        return (reference.reference_id, reference.sha256, reference.size_bytes, reference.codec)

    def _evict(self) -> None:
        while len(self._entries) > self.max_entries or self.current_bytes > self.max_bytes:
            _, data = self._entries.popitem(last=False)
            self.current_bytes -= len(data)


def _extract_policy(data: object) -> Mapping[str, Any]:
    if not isinstance(data, Mapping):
        raise ValueError("external payload storage policy must be an object")
    nested = data.get("external_payload_storage")
    if nested is not None:
        if not isinstance(nested, Mapping):
            raise ValueError("external_payload_storage must be an object")
        return nested
    return data


def _optional_mapping(data: object, field_name: str) -> Mapping[str, Any]:
    if data is None:
        return {}
    if not isinstance(data, Mapping):
        raise ValueError(f"external payload storage policy {field_name} must be an object")
    return data


def _optional_string(data: object, field_name: str) -> str | None:
    if data is None:
        return None
    if not isinstance(data, str):
        raise ValueError(f"external payload storage policy {field_name} must be a string")
    return data


def _optional_bool(data: object, field_name: str, *, default: bool) -> bool:
    if data is None:
        return default
    if not isinstance(data, bool):
        raise ValueError(f"external payload storage policy {field_name} must be a boolean")
    return data


def _optional_positive_int(data: object, field_name: str) -> int | None:
    if data is None:
        return None
    if type(data) is not int or data < 1:
        raise ValueError(f"external payload storage policy {field_name} must be a positive integer")
    return data
