"""The authenticated Avro ProtectedValue v1 transform."""

from __future__ import annotations

import base64
import io
import re
import secrets
from collections.abc import Mapping
from dataclasses import dataclass
from functools import lru_cache
from types import MappingProxyType
from typing import Any, Literal, get_args

from . import _avro
from .errors import AvroDecodeLimitExceeded, PayloadProtectionError

BoundaryKind = Literal[
    "workflow_input", "workflow_result", "activity_input", "activity_result", "signal_input",
    "update_input", "update_result", "query_input", "query_result", "side_effect_result",
]
PROTECTED_WORKFLOW_PAYLOADS: Mapping[str, tuple[str, BoundaryKind]] = MappingProxyType({
    "schedule_activity": ("arguments", "activity_input"),
    "start_child_workflow": ("arguments", "workflow_input"),
    "continue_as_new": ("arguments", "workflow_input"),
    "complete_workflow": ("result", "workflow_result"),
    "complete_update": ("result", "update_result"),
    "record_side_effect": ("result", "side_effect_result"),
})
_BOUNDARY_KINDS = frozenset(get_args(BoundaryKind))
_VERSION = 1
_ALGORITHM = "xchacha20poly1305-ietf"
_KEY_ID_PATTERN = re.compile(r"[A-Za-z0-9._:-]{1,128}")
_NONCE_BYTES = 24
_KEY_BYTES = 32
_TAG_BYTES = 16
_PROTECTED_FRAME = _avro.SINGLE_OBJECT_MAGIC + _avro.PROTECTED_VALUE_SCHEMA_FINGERPRINT
_PLAIN_FRAME = _avro.SINGLE_OBJECT_MAGIC + _avro.VALUE_SCHEMA_FINGERPRINT
_AAD_PREFIX = b"durable-workflow.payload-protection\0"


@dataclass(frozen=True)
class ProtectionContext:
    """Authoritative namespace and logical payload boundary from the protocol."""

    namespace: str
    kind: BoundaryKind

    def __post_init__(self) -> None:
        if not isinstance(self.namespace, str) or not self.namespace:
            raise ValueError("Payload protection requires a nonempty namespace")
        if self.kind not in _BOUNDARY_KINDS:
            raise ValueError("Unsupported payload protection boundary")

    def _aad(self, key_id: str) -> bytes:
        fields = (_ALGORITHM, key_id, self.namespace, self.kind)
        parts = [field.encode("utf-8") for field in fields]
        return _AAD_PREFIX + bytes([_VERSION]) + b"".join(
            len(part).to_bytes(4, "big") + part for part in parts
        )


@lru_cache(maxsize=1)
def _protected_schema() -> Any:
    from fastavro import parse_schema

    return parse_schema({
        "type": "record",
        "name": "ProtectedValue",
        "namespace": "durable_workflow.protocol",
        "fields": [
            {"name": "dw_protected", "type": "int"},
            {"name": "alg", "type": "string"},
            {"name": "key_id", "type": "string"},
            {"name": "nonce", "type": "bytes"},
            {"name": "ciphertext", "type": "bytes"},
        ],
    })


class PayloadProtection:
    """Process-local key configuration for Avro v1 write and read operations."""

    def __init__(
        self,
        keys: Mapping[str, bytes],
        *,
        active_key_id: str | None = None,
        allow_plaintext: bool = False,
    ) -> None:
        try:
            from nacl.bindings import (
                crypto_aead_xchacha20poly1305_ietf_decrypt,
                crypto_aead_xchacha20poly1305_ietf_encrypt,
            )
            from nacl.exceptions import CryptoError
        except ImportError:
            raise ImportError("Payload protection requires durable-workflow[protection]") from None

        configured: dict[str, bytes] = {}
        for key_id, key in keys.items():
            if not isinstance(key_id, str) or _KEY_ID_PATTERN.fullmatch(key_id) is None:
                raise ValueError("Invalid payload protection key ID")
            if not isinstance(key, bytes) or len(key) != _KEY_BYTES:
                raise ValueError("Payload protection keys must be 32 bytes")
            if key_id in configured:
                raise ValueError("Duplicate payload protection key ID")
            configured[key_id] = key
        if active_key_id is not None and active_key_id not in configured:
            raise ValueError("The active payload protection key is not configured")
        if type(allow_plaintext) is not bool:
            raise TypeError("allow_plaintext must be a boolean")

        self._keys = MappingProxyType(configured)
        self._active_key_id = active_key_id
        self._allow_plaintext = allow_plaintext
        self._encrypt = crypto_aead_xchacha20poly1305_ietf_encrypt
        self._decrypt = crypto_aead_xchacha20poly1305_ietf_decrypt
        self._crypto_error = CryptoError

    def __getstate__(self) -> Any:
        raise TypeError("Payload protection keys cannot be serialized")

    def protect(self, value: Any, context: ProtectionContext) -> str:
        """Encode once at admission, retaining the returned text for retries."""
        from fastavro import schemaless_writer

        key_id = self._active_key_id
        if key_id is None:
            raise PayloadProtectionError("payload_key_unavailable")
        plaintext = base64.b64decode(_avro.encode(value), validate=True)
        nonce = secrets.token_bytes(_NONCE_BYTES)
        ciphertext = self._encrypt(plaintext, context._aad(key_id), nonce, self._keys[key_id])
        frame = io.BytesIO(_PROTECTED_FRAME)
        frame.seek(len(_PROTECTED_FRAME))
        schemaless_writer(frame, _protected_schema(), {
            "dw_protected": _VERSION,
            "alg": _ALGORITHM,
            "key_id": key_id,
            "nonce": nonce,
            "ciphertext": ciphertext,
        })
        return base64.b64encode(frame.getvalue()).decode("ascii")

    def open(self, blob: str, context: ProtectionContext) -> Any:
        """Open a v1 envelope, using the named key and the exact context."""
        raw = _decode_frame(blob)
        if raw.startswith(_PLAIN_FRAME):
            if not self._allow_plaintext:
                raise PayloadProtectionError("payload_protection_required")
            return _avro.decode(blob)
        key_id, nonce, ciphertext = _read_protected_frame(blob, raw)
        key = self._keys.get(key_id)
        if key is None:
            raise PayloadProtectionError("payload_key_unavailable")
        try:
            plaintext = self._decrypt(ciphertext, context._aad(key_id), nonce, key)
        except self._crypto_error:
            raise PayloadProtectionError("payload_authentication_failed") from None
        if not plaintext.startswith(_PLAIN_FRAME):
            raise PayloadProtectionError("payload_plaintext_invalid")
        try:
            return _avro.decode(base64.b64encode(plaintext).decode("ascii"))
        except AvroDecodeLimitExceeded:
            # Authentic plaintext over a configured limit keeps its own code.
            raise
        except (ValueError, RecursionError):
            raise PayloadProtectionError("payload_plaintext_invalid") from None


@dataclass(frozen=True)
class BoundPayloadProtection:
    """Bind one process-local configuration to one authoritative boundary."""

    configuration: PayloadProtection
    context: ProtectionContext


@dataclass(frozen=True)
class NamespacePayloadProtection:
    """Bind one configuration to the workflow's authoritative namespace."""

    configuration: PayloadProtection
    namespace: str

    def __post_init__(self) -> None:
        ProtectionContext(self.namespace, "workflow_input")

    def bind(self, kind: BoundaryKind) -> BoundPayloadProtection:
        return BoundPayloadProtection(self.configuration, ProtectionContext(self.namespace, kind))


def check_protected_frame(blob: str) -> None:
    """Check an already encoded protected request without using any key."""
    _read_protected_frame(blob, _decode_frame(blob))


def _decode_frame(blob: str) -> bytes:
    try:
        return base64.b64decode(blob, validate=True)
    except (ValueError, TypeError):
        raise PayloadProtectionError("payload_envelope_unsupported") from None


def _read_protected_frame(blob: str, raw: bytes) -> tuple[str, bytes, bytes]:
    if not raw.startswith(_PROTECTED_FRAME) or base64.b64encode(raw).decode("ascii") != blob:
        raise PayloadProtectionError("payload_envelope_unsupported")
    return _parse_envelope(raw)


def _parse_envelope(raw: bytes) -> tuple[str, bytes, bytes]:
    from fastavro import schemaless_reader

    buffer = io.BytesIO(raw)
    buffer.seek(len(_PROTECTED_FRAME))
    try:
        envelope = schemaless_reader(buffer, _protected_schema())
    except (EOFError, ValueError, OverflowError):
        raise PayloadProtectionError("payload_envelope_unsupported") from None
    if not isinstance(envelope, dict):
        raise PayloadProtectionError("payload_envelope_unsupported")
    key_id = envelope.get("key_id")
    nonce = envelope.get("nonce")
    ciphertext = envelope.get("ciphertext")
    version = envelope.get("dw_protected")
    if (
        buffer.read(1)
        or type(version) is not int
        or version != _VERSION
        or envelope.get("alg") != _ALGORITHM
        or not isinstance(key_id, str)
        or _KEY_ID_PATTERN.fullmatch(key_id) is None
        or not isinstance(nonce, bytes)
        or len(nonce) != _NONCE_BYTES
        or not isinstance(ciphertext, bytes)
        or len(ciphertext) < _TAG_BYTES
    ):
        raise PayloadProtectionError("payload_envelope_unsupported")
    return key_id, nonce, ciphertext
