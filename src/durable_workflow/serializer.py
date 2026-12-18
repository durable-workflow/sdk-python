"""Payload serialization for the Durable Workflow worker protocol.

Every payload on the wire carries a ``payload_codec`` tag alongside its opaque
blob.

Supported codec:

- ``"avro"`` — the blob is standard Avro single-object encoding for the fixed
  recursive ``durable_workflow.protocol.Value`` schema (see
  :mod:`durable_workflow._avro`). It is the default for new v2 workflows and
  preserves distinct null, boolean, signed integer, finite double, bytes, text,
  list, and string-keyed map branches. Class-carrying values such as
  dataclasses, attrs classes, pydantic models, pendulum values, datetimes,
  UUIDs, ``Decimal``, and plain ``Enum`` values need an explicit adapter to a
  supported branch before encode; ``IntEnum`` and ``StrEnum`` round-trip as
  their scalar value, not as the original class.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass, fields, is_dataclass
from datetime import date, datetime, time
from decimal import Decimal
from enum import Enum
from typing import Any, TypeGuard, cast
from uuid import UUID

from . import _avro
from ._avro import DEFAULT_AVRO_DECODE_LIMITS as DEFAULT_AVRO_DECODE_LIMITS
from ._avro import DEFAULT_MAX_DECODED_VALUES as DEFAULT_MAX_DECODED_VALUES
from ._avro import DEFAULT_MAX_DEPTH as DEFAULT_MAX_DEPTH
from ._avro import AvroDecodeLimits as AvroDecodeLimits
from ._payload_protection import BoundPayloadProtection
from .errors import ExternalPayloadUnsupported, PayloadProtectionError
from .external_storage import (
    ExternalPayloadCache,
    ExternalPayloadIntegrityError,
    ExternalPayloadReference,
    ExternalStorageDriver,
    fetch_external_payload,
    store_external_payload,
)

AVRO_CODEC = "avro"
SUPPORTED_CODECS = (AVRO_CODEC,)
#: Marks a runtime external payload reference in a workflow claim whose object
#: failed verification. Set only by the client, never sent to the Server.
_REFUSED_EXTERNAL_PAYLOAD = "durable_workflow_refused_external_payload"
_EXTERNAL_PAYLOAD_REFUSALS = frozenset({
    "external_payload_sha256_mismatch",
    "external_payload_size_mismatch",
    "external_payload_integrity_mismatch",
})
DEFAULT_PAYLOAD_SIZE_BYTES = 2_097_152
DEFAULT_WARNING_THRESHOLD_PERCENT = 80

log = logging.getLogger("durable_workflow.serializer")


@dataclass(frozen=True)
class PayloadSizeWarningConfig:
    """Configuration for pre-flight payload-size warnings."""

    limit_bytes: int = DEFAULT_PAYLOAD_SIZE_BYTES
    threshold_percent: int = DEFAULT_WARNING_THRESHOLD_PERCENT

    @property
    def threshold_bytes(self) -> int:
        return max(1, (self.limit_bytes * self.threshold_percent) // 100)

    def __post_init__(self) -> None:
        if self.limit_bytes < 1:
            raise ValueError("payload size warning limit must be at least 1 byte")
        if self.threshold_percent < 1 or self.threshold_percent > 100:
            raise ValueError("payload size warning threshold percent must be between 1 and 100")


@dataclass(frozen=True)
class PayloadSizeWarningContext:
    """Structured context attached to payload-size warning logs."""

    kind: str
    workflow_id: str | None = None
    workflow_type: str | None = None
    run_id: str | None = None
    activity_name: str | None = None
    signal_name: str | None = None
    update_name: str | None = None
    query_name: str | None = None
    schedule_id: str | None = None
    task_queue: str | None = None
    namespace: str | None = None

    def to_log_context(self) -> dict[str, str]:
        values = {
            "kind": self.kind,
            "workflow_id": self.workflow_id,
            "workflow_type": self.workflow_type,
            "run_id": self.run_id,
            "activity_name": self.activity_name,
            "signal_name": self.signal_name,
            "update_name": self.update_name,
            "query_name": self.query_name,
            "schedule_id": self.schedule_id,
            "task_queue": self.task_queue,
            "namespace": self.namespace,
        }
        return {key: value for key, value in values.items() if value is not None}


DEFAULT_PAYLOAD_SIZE_WARNING = PayloadSizeWarningConfig()
PayloadWarningContext = PayloadSizeWarningContext | Mapping[str, Any] | None
PayloadWarningContexts = PayloadWarningContext | Sequence[PayloadWarningContext]


def get_avro_decode_limits() -> AvroDecodeLimits:
    """The :class:`AvroDecodeLimits` that binary Avro payload decodes use here.

    That is the limits of the innermost :func:`avro_decode_limits` block, else
    the process default from :func:`set_avro_decode_limits`, else
    ``DEFAULT_AVRO_DECODE_LIMITS``.
    """
    return _avro.get_decode_limits()


def set_avro_decode_limits(limits: AvroDecodeLimits | None) -> None:
    """Set the process-wide limits for decoding binary Avro payloads.

    Every payload decode in the process uses them: client results, worker
    task arguments, history replay, protected payloads and external payloads.
    Pass ``None`` to restore ``DEFAULT_AVRO_DECODE_LIMITS``. A payload with
    too many values raises
    :class:`~durable_workflow.errors.AvroDecodeLimitExceeded`; one nested too
    deeply raises an ``invalid_payload_framing`` ``ValueError``.
    """
    _avro.set_decode_limits(limits)


def avro_decode_limits(limits: AvroDecodeLimits) -> AbstractContextManager[AvroDecodeLimits]:
    """Use *limits* for binary Avro payload decodes inside a ``with`` block.

    The override is held in a context variable, so it covers ``asyncio``
    tasks started inside the block and leaves other tasks and threads on the
    process default::

        with serializer.avro_decode_limits(AvroDecodeLimits(max_depth=64)):
            value = serializer.decode(blob, codec="avro")
    """
    return _avro.decode_limits(limits)


def to_avro_payload_value(value: Any) -> Any:
    """Convert common rich Python values to fixed Avro Value kinds.

    This helper is the explicit boundary for class-carrying values: callers opt
    in before encode and the returned canonical value becomes part of durable
    history.
    """
    if isinstance(value, Enum):
        return to_avro_payload_value(value.value)

    if value is None or isinstance(value, str | bytes | int | float | bool):
        return value

    if isinstance(value, datetime):
        return value.isoformat()

    if isinstance(value, date | time):
        return value.isoformat()

    if isinstance(value, UUID | Decimal):
        return str(value)

    if isinstance(value, Mapping):
        converted: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError("invalid_map_key: Avro Value maps require string keys")
            converted[key] = to_avro_payload_value(item)
        return converted

    if is_dataclass(value) and not isinstance(value, type):
        return {
            field.name: to_avro_payload_value(getattr(value, field.name))
            for field in fields(value)
        }

    pydantic_dump = _pydantic_model_dump(value)
    if pydantic_dump is not None:
        return to_avro_payload_value(pydantic_dump)

    attrs_dump = _attrs_payload_dict(value)
    if attrs_dump is not None:
        return attrs_dump

    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return [to_avro_payload_value(item) for item in value]

    raise TypeError(
        f"Object of type {type(value).__name__} is not Avro Value safe; "
        "adapt it to None, bool, int, finite float, bytes, str, list, "
        "or dict[str, value] first."
    )


def to_avro_payload_values(values: Sequence[Any]) -> list[Any]:
    """Convert several values with :func:`to_avro_payload_value`."""
    return [to_avro_payload_value(value) for value in values]


def _pydantic_model_dump(value: Any) -> Any | None:
    if not (
        hasattr(value, "__pydantic_fields__")
        or hasattr(value, "__fields__")
        or value.__class__.__module__.startswith("pydantic.")
    ):
        return None

    model_dump = getattr(value, "model_dump", None)
    if callable(model_dump):
        return model_dump(mode="json")

    dict_dump = getattr(value, "dict", None)
    if callable(dict_dump):
        return dict_dump()

    return None


def _attrs_payload_dict(value: Any) -> dict[str, Any] | None:
    attrs_fields = getattr(value.__class__, "__attrs_attrs__", None)
    if attrs_fields is None:
        return None
    return {
        field.name: to_avro_payload_value(getattr(value, field.name))
        for field in attrs_fields
    }


def encode(
    value: Any,
    codec: str = AVRO_CODEC,
    *,
    size_warning: PayloadSizeWarningConfig | None = DEFAULT_PAYLOAD_SIZE_WARNING,
    warning_context: PayloadSizeWarningContext | Mapping[str, Any] | None = None,
    protection: BoundPayloadProtection | None = None,
) -> str:
    """Encode a Python value as a payload blob for *codec*.

    Raises ``ValueError`` for unknown codecs and
    :class:`~durable_workflow.errors.AvroNotInstalledError` when the Avro
    runtime dependency is missing from a broken or partial installation.
    """
    if codec == AVRO_CODEC:
        blob = (
            _avro.encode(value) if protection is None
            else protection.configuration.protect(value, protection.context)
        )
    else:
        raise _unsupported_payload_codec(codec)
    warn_if_payload_near_limit(
        blob,
        codec=codec,
        size_warning=size_warning,
        warning_context=warning_context,
    )
    return blob


def encode_many(
    values: Sequence[Any],
    codec: str = AVRO_CODEC,
    *,
    size_warning: PayloadSizeWarningConfig | None = DEFAULT_PAYLOAD_SIZE_WARNING,
    warning_context: PayloadWarningContexts = None,
    protection: BoundPayloadProtection | None = None,
) -> list[str]:
    """Encode several payload blobs through one codec hook.

    The default implementation intentionally preserves the single-value
    encoder semantics and warning behavior. Codecs that can safely batch or
    parallelize work can specialize behind this boundary without changing
    call sites.
    """
    contexts = _warning_contexts_for_values(values, warning_context)
    if codec == AVRO_CODEC:
        blobs = (
            _avro.encode_many(list(values)) if protection is None
            else [protection.configuration.protect(value, protection.context) for value in values]
        )
    else:
        raise _unsupported_payload_codec(codec)

    for index, blob in enumerate(blobs):
        warn_if_payload_near_limit(
            blob,
            codec=codec,
            size_warning=size_warning,
            warning_context=contexts[index],
        )
    return blobs


def envelope(
    value: Any,
    codec: str = AVRO_CODEC,
    *,
    size_warning: PayloadSizeWarningConfig | None = DEFAULT_PAYLOAD_SIZE_WARNING,
    warning_context: PayloadSizeWarningContext | Mapping[str, Any] | None = None,
    protection: BoundPayloadProtection | None = None,
) -> dict[str, str]:
    """Wrap a value in a ``{codec, blob}`` payload envelope."""
    return {
        "codec": codec,
        "blob": encode(
            value,
            codec=codec,
            size_warning=size_warning,
            warning_context=warning_context,
            protection=protection,
        ),
    }


def external_storage_envelope(
    value: Any,
    *,
    external_storage: ExternalStorageDriver,
    threshold_bytes: int,
    codec: str = AVRO_CODEC,
    size_warning: PayloadSizeWarningConfig | None = DEFAULT_PAYLOAD_SIZE_WARNING,
    warning_context: PayloadSizeWarningContext | Mapping[str, Any] | None = None,
    protection: BoundPayloadProtection | None = None,
) -> dict[str, Any]:
    """Wrap a value in a normal envelope or an external-payload reference.

    Payloads whose encoded UTF-8 size is greater than *threshold_bytes* are
    stored through *external_storage* and represented as ``{codec,
    external_storage}`` so workflow history carries a stable reference instead
    of the large payload bytes.
    """
    if threshold_bytes < 1:
        raise ValueError("external storage threshold must be at least 1 byte")

    blob = encode(
        value,
        codec=codec,
        size_warning=size_warning,
        warning_context=warning_context,
        protection=protection,
    )
    data = blob.encode("utf-8")
    if len(data) <= threshold_bytes:
        return {"codec": codec, "blob": blob}

    reference = store_external_payload(external_storage, data, codec=codec)
    return {
        "codec": codec,
        "external_storage": reference.to_dict(),
    }


def external_storage_envelope_many(
    values: Sequence[Any],
    *,
    external_storage: ExternalStorageDriver,
    threshold_bytes: int,
    codec: str = AVRO_CODEC,
    size_warning: PayloadSizeWarningConfig | None = DEFAULT_PAYLOAD_SIZE_WARNING,
    warning_context: PayloadWarningContexts = None,
    protection: BoundPayloadProtection | None = None,
) -> list[dict[str, Any]]:
    """Wrap several values, offloading payloads above *threshold_bytes*."""
    if threshold_bytes < 1:
        raise ValueError("external storage threshold must be at least 1 byte")

    contexts = _warning_contexts_for_values(values, warning_context)
    blobs = encode_many(
        values,
        codec=codec,
        size_warning=size_warning,
        warning_context=contexts,
        protection=protection,
    )
    envelopes: list[dict[str, Any]] = []
    for blob in blobs:
        data = blob.encode("utf-8")
        if len(data) <= threshold_bytes:
            envelopes.append({"codec": codec, "blob": blob})
            continue

        reference = store_external_payload(external_storage, data, codec=codec)
        envelopes.append(
            {
                "codec": codec,
                "external_storage": reference.to_dict(),
            }
        )
    return envelopes


def envelope_many(
    values: Sequence[Any],
    codec: str = AVRO_CODEC,
    *,
    size_warning: PayloadSizeWarningConfig | None = DEFAULT_PAYLOAD_SIZE_WARNING,
    warning_context: PayloadWarningContexts = None,
    protection: BoundPayloadProtection | None = None,
) -> list[dict[str, str]]:
    """Wrap several values in ``{codec, blob}`` payload envelopes."""
    return [
        {"codec": codec, "blob": blob}
        for blob in encode_many(
            values,
            codec=codec,
            size_warning=size_warning,
            warning_context=warning_context,
            protection=protection,
        )
    ]


def warn_if_json_payload_near_limit(
    value: Any,
    *,
    size_warning: PayloadSizeWarningConfig | None = DEFAULT_PAYLOAD_SIZE_WARNING,
    warning_context: PayloadSizeWarningContext | Mapping[str, Any] | None = None,
) -> None:
    """Warn when a raw JSON request payload approaches the configured limit."""
    blob = json.dumps(value, separators=(",", ":"), ensure_ascii=False)
    warn_if_payload_near_limit(
        blob,
        codec="http-json",
        size_warning=size_warning,
        warning_context=warning_context,
    )


def warn_if_payload_near_limit(
    blob: str,
    *,
    codec: str,
    size_warning: PayloadSizeWarningConfig | None = DEFAULT_PAYLOAD_SIZE_WARNING,
    warning_context: PayloadSizeWarningContext | Mapping[str, Any] | None = None,
) -> None:
    """Emit a structured warning when an encoded payload is close to the server limit."""
    if size_warning is None:
        return

    payload_size = len(blob.encode("utf-8"))
    threshold = size_warning.threshold_bytes
    if payload_size < threshold:
        return

    context = _normalize_warning_context(warning_context)
    log.warning(
        "encoded payload size %d bytes is at or above warning threshold %d bytes "
        "(limit %d bytes)",
        payload_size,
        threshold,
        size_warning.limit_bytes,
        extra={
            "durable_workflow_payload": {
                **context,
                "codec": codec,
                "payload_size": payload_size,
                "threshold_bytes": threshold,
                "limit_bytes": size_warning.limit_bytes,
            },
        },
    )


def _normalize_warning_context(
    context: PayloadSizeWarningContext | Mapping[str, Any] | None,
) -> dict[str, str]:
    if context is None:
        return {"kind": "payload"}
    if isinstance(context, PayloadSizeWarningContext):
        return context.to_log_context()
    normalized: dict[str, str] = {}
    for key, value in context.items():
        if value is not None:
            normalized[str(key)] = str(value)
    if "kind" not in normalized:
        normalized["kind"] = "payload"
    return normalized


def _warning_contexts_for_values(
    values: Sequence[Any],
    context: PayloadWarningContexts,
) -> list[PayloadWarningContext]:
    if not _is_context_sequence(context):
        single_context = cast(PayloadWarningContext, context)
        return [single_context] * len(values)
    if len(context) != len(values):
        raise ValueError("payload warning context count must match value count")
    return list(context)


def _is_context_sequence(
    context: PayloadWarningContexts,
) -> TypeGuard[Sequence[PayloadWarningContext]]:
    return isinstance(context, Sequence) and not isinstance(
        context,
        str | bytes | bytearray | PayloadSizeWarningContext | Mapping,
    )


def decode_envelope(
    value: Any,
    codec: str | None = None,
    *,
    external_storage: ExternalStorageDriver | None = None,
    external_storage_cache: ExternalPayloadCache | None = None,
    protection: BoundPayloadProtection | None = None,
) -> Any:
    """Decode a value that may be a ``{codec, blob}`` envelope or a raw blob.

    When *value* is an envelope, its inner ``codec`` takes precedence over
    the *codec* argument.  When *value* is a raw blob, *codec* selects the
    decoder. Untagged raw durable payload blobs are rejected. External payload
    references require an *external_storage* driver and verify size/hash before decode.
    """
    if protection is not None and not isinstance(value, (dict, str)):
        raise PayloadProtectionError("payload_protection_required")
    if isinstance(value, dict) and "codec" in value:
        _validate_payload_codec(value["codec"])
    if protection is not None and isinstance(value, dict):
        representations = sum(field in value for field in ("blob", "external_storage", "external_payload"))
        if representations != 1:
            raise PayloadProtectionError("payload_envelope_unsupported")
    if isinstance(value, dict) and "codec" in value and "blob" in value:
        return decode(value["blob"], codec=value["codec"], protection=protection)
    if isinstance(value, dict) and "external_storage" in value:
        if external_storage is None:
            raise ValueError("external payload reference requires an external storage driver")
        reference = ExternalPayloadReference.from_dict(value["external_storage"])
        envelope_codec = value.get("codec")
        if envelope_codec is not None and envelope_codec != reference.codec:
            raise ValueError("external payload reference codec does not match envelope codec")
        data = fetch_external_payload(external_storage, reference, cache=external_storage_cache)
        try:
            blob = data.decode("ascii" if protection is not None else "utf-8")
        except UnicodeDecodeError:
            if protection is None:
                raise
            raise PayloadProtectionError("payload_envelope_unsupported") from None
        return decode(blob, codec=reference.codec, protection=protection)
    if isinstance(value, dict) and "external_payload" in value:
        refusal = value.get(_REFUSED_EXTERNAL_PAYLOAD)
        if refusal in _EXTERNAL_PAYLOAD_REFUSALS:
            raise ExternalPayloadIntegrityError(
                "external payload bytes do not match their reference", codec_error=refusal,
            )
        raise ExternalPayloadUnsupported(
            "runtime external payload references must be resolved by Client before payload decode"
        )
    return decode(value, codec=codec, protection=protection)


def refused_external_payload(envelope: dict[str, Any], codec_error: str) -> dict[str, Any]:
    """A runtime reference whose object failed verification, kept for replay to refuse.

    :func:`decode_envelope` raises :class:`ExternalPayloadIntegrityError` with
    *codec_error* for it, so replay faults the workflow task at the event that
    recorded the reference instead of the whole claim failing.
    """
    code = codec_error if codec_error in _EXTERNAL_PAYLOAD_REFUSALS else "external_payload_integrity_mismatch"
    return {**envelope, _REFUSED_EXTERNAL_PAYLOAD: code}


def decode_envelopes(
    values: Sequence[Any],
    codec: str | None = None,
    *,
    external_storage: ExternalStorageDriver | None = None,
    external_storage_cache: ExternalPayloadCache | None = None,
    protection: BoundPayloadProtection | None = None,
) -> list[Any]:
    """Decode several raw blobs or ``{codec, blob}`` envelopes in order."""
    if protection is not None or external_storage is not None or any(
        isinstance(value, dict) and ("external_storage" in value or "external_payload" in value) for value in values
    ):
        return [
            decode_envelope(
                value,
                codec=codec,
                external_storage=external_storage,
                external_storage_cache=external_storage_cache,
                protection=protection,
            )
            for value in values
        ]

    jobs: list[tuple[str | None, str | None]] = []
    passthroughs: dict[int, Any] = {}
    for index, value in enumerate(values):
        if isinstance(value, dict) and "codec" in value:
            _validate_payload_codec(value["codec"])
        if isinstance(value, dict) and "codec" in value and "blob" in value:
            jobs.append((value["blob"], value["codec"]))
        elif value is None and codec is None:
            passthroughs[index] = None
            jobs.append((None, None))
        else:
            jobs.append((value, codec))

    results: list[Any] = [None] * len(values)
    grouped: dict[str | None, list[tuple[int, str | None]]] = {}
    for index, (blob, item_codec) in enumerate(jobs):
        if index in passthroughs:
            continue
        grouped.setdefault(item_codec, []).append((index, blob))

    for item_codec, group in grouped.items():
        decoded = decode_many([blob for _, blob in group], codec=item_codec)
        for (index, _), value in zip(group, decoded, strict=True):
            results[index] = value

    return results


def decode_many(
    blobs: Sequence[str | None],
    codec: str | None = None,
    *,
    protection: BoundPayloadProtection | None = None,
) -> list[Any]:
    """Decode several payload blobs with one codec visit when possible."""
    if protection is not None:
        _validate_payload_codec(codec)
        return [decode(blob, codec, protection=protection) for blob in blobs]
    if codec == AVRO_CODEC:
        decoded: list[Any] = [None] * len(blobs)
        avro_jobs: list[tuple[int, str]] = []
        for index, blob in enumerate(blobs):
            if blob is None:
                continue
            avro_jobs.append((index, blob))
        if not avro_jobs:
            return decoded
        avro_values = _avro.decode_many([blob for _, blob in avro_jobs])
        for (index, _), value in zip(avro_jobs, avro_values, strict=True):
            decoded[index] = value
        return decoded

    raise _unsupported_payload_codec(codec)


def decode(
    blob: str | None,
    codec: str | None = None,
    *,
    protection: BoundPayloadProtection | None = None,
) -> Any:
    """Decode a payload blob into a Python value.

    Raises ``ValueError`` for unknown codecs or malformed blobs (including
    nesting past :func:`get_avro_decode_limits`),
    :class:`~durable_workflow.errors.AvroDecodeLimitExceeded` (also a
    ``ValueError``) for a blob with too many values or an impossible block,
    and :class:`~durable_workflow.errors.AvroNotInstalledError` when the Avro
    runtime dependency is missing from a broken or partial installation.
    """
    if protection is not None:
        _validate_payload_codec(codec)
        if blob is None:
            raise PayloadProtectionError("payload_protection_required")
        return protection.configuration.open(blob, protection.context)
    if blob is None and codec is None:
        return None

    _validate_payload_codec(codec)
    if blob is None:
        return None
    return _avro.decode(blob)


def _validate_payload_codec(codec: object) -> None:
    if codec != AVRO_CODEC:
        raise _unsupported_payload_codec(codec)


def _unsupported_payload_codec(codec: object) -> ValueError:
    rendered = "missing" if codec is None else repr(codec)
    return ValueError(
        "unsupported_payload_codec: workflow payload codec "
        f"{rendered} is not supported by Durable Workflow 2.0; use codec='avro' "
        "with the fixed Avro Value schema and single-object framing. JSON remains "
        "the HTTP document transport, not a workflow payload codec."
    )
