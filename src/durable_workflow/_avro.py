"""Fixed typed Avro Value protocol support.

The wire form is standard Avro single-object encoding:

    C3 01 || CRC-64-AVRO fingerprint || Avro datum

The immutable ``durable_workflow.protocol.Value`` schema preserves booleans,
signed 64-bit integers, finite doubles, bytes, UTF-8 strings, lists, and
string-keyed maps without workflow-specific schemas or a schema registry.

Encoding goes through fastavro. Decoding uses the bounded reader in this
module instead: fastavro has no nesting or value-count limits, so a compact
hostile frame could exhaust the stack or memory before any check ran. The
reader walks the fixed schema without recursion, refuses an array or map block
whose declared count is impossible or over the value limit before it reads any
item, and refuses nesting past the depth limit (see :class:`AvroDecodeLimits`).
"""
from __future__ import annotations

import base64
import io
import json
import math
import struct
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from functools import lru_cache
from typing import Any

from .errors import AvroDecodeLimitExceeded, AvroNotInstalledError, PayloadProtectionError

VALUE_SCHEMA_JSON = (
    '{"type":"record","name":"Value","namespace":"durable_workflow.protocol",'
    '"fields":[{"name":"value","type":["null",'
    '{"type":"record","name":"BooleanValue","fields":[{"name":"boolean","type":"boolean"}]},'
    '{"type":"record","name":"LongValue","fields":[{"name":"long","type":"long"}]},'
    '{"type":"record","name":"DoubleValue","fields":[{"name":"double","type":"double"}]},'
    '{"type":"record","name":"BytesValue","fields":[{"name":"bytes","type":"bytes"}]},'
    '{"type":"record","name":"StringValue","fields":[{"name":"string","type":"string"}]},'
    '{"type":"record","name":"ArrayValue","fields":[{"name":"items",'
    '"type":{"type":"array","items":"Value"}}]},'
    '{"type":"record","name":"MapValue","fields":[{"name":"entries",'
    '"type":{"type":"map","values":"Value"}}]}]}]}'
)
VALUE_SCHEMA_FINGERPRINT_HEX = "e2a33dff55802237"
VALUE_SCHEMA_FINGERPRINT = bytes.fromhex(VALUE_SCHEMA_FINGERPRINT_HEX)
PROTECTED_VALUE_SCHEMA_FINGERPRINT = bytes.fromhex("0ba70c3fd6c311ca")
SINGLE_OBJECT_MAGIC = b"\xC3\x01"
_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1

#: Default cap on decoded values per payload, the same in every SDK.
DEFAULT_MAX_DECODED_VALUES = 1_048_576
#: Default cap on nested arrays and maps per payload, the same in every SDK.
DEFAULT_MAX_DEPTH = 1_024

# Union branch indexes of the Value schema, in schema order.
_NULL, _BOOLEAN, _LONG, _DOUBLE, _BYTES, _STRING, _ARRAY, _MAP = range(8)
_unpack_double = struct.Struct("<d").unpack_from


@dataclass(frozen=True)
class AvroDecodeLimits:
    """Limits the binary Avro decoder enforces on every payload, and the encoder too.

    ``max_values`` caps the decoded values in one payload: the top-level
    value, each array item, and each map entry's key and value count as one
    each; the schema's wrapper records and union branches do not count.
    ``max_depth`` caps how many arrays and maps may nest inside one another:
    ``max_depth=1`` allows a list of scalars but not a list of lists.

    A payload over ``max_values`` is refused with
    :class:`~durable_workflow.errors.AvroDecodeLimitExceeded`
    (``avro_value_limit_exceeded``). Nesting past ``max_depth`` is refused as
    ``invalid_payload_framing``, like the Go SDK.

    The defaults (1,048,576 values and depth 1,024) are shared by the Go,
    PHP, Python and Rust SDKs. ``max_depth`` can only be lowered, for example
    to the Server's 64 for inline ``avro-json``: the encoder never writes
    values deeper than 1,024. Lowering either limit can refuse histories
    recorded under the defaults, so they stop replaying.
    """

    max_values: int = DEFAULT_MAX_DECODED_VALUES
    max_depth: int = DEFAULT_MAX_DEPTH

    def __post_init__(self) -> None:
        for name in ("max_values", "max_depth"):
            value = getattr(self, name)
            if type(value) is not int or value < 1:
                raise ValueError(f"Avro decode limit {name} must be a positive integer")
        if self.max_depth > DEFAULT_MAX_DEPTH:
            raise ValueError(f"Avro decode limit max_depth must not exceed {DEFAULT_MAX_DEPTH}")


DEFAULT_AVRO_DECODE_LIMITS = AvroDecodeLimits()
_process_limits = DEFAULT_AVRO_DECODE_LIMITS
_scoped_limits: ContextVar[AvroDecodeLimits | None] = ContextVar(
    "durable_workflow_avro_decode_limits", default=None
)


def get_decode_limits() -> AvroDecodeLimits:
    """The limits the decoder applies here: a scoped override, else the process default."""
    scoped = _scoped_limits.get()
    return _process_limits if scoped is None else scoped


def set_decode_limits(limits: AvroDecodeLimits | None) -> None:
    """Replace the process-wide default limits; ``None`` restores the SDK defaults."""
    global _process_limits
    if limits is not None and not isinstance(limits, AvroDecodeLimits):
        raise TypeError("Avro decode limits must be an AvroDecodeLimits")
    _process_limits = DEFAULT_AVRO_DECODE_LIMITS if limits is None else limits


@contextmanager
def decode_limits(limits: AvroDecodeLimits) -> Iterator[AvroDecodeLimits]:
    """Apply *limits* to decodes in this context, including tasks it starts."""
    if not isinstance(limits, AvroDecodeLimits):
        raise TypeError("Avro decode limits must be an AvroDecodeLimits")
    token = _scoped_limits.set(limits)
    try:
        yield limits
    finally:
        _scoped_limits.reset(token)


@lru_cache(maxsize=1)
def _load_avro_schema() -> Any:
    try:
        from fastavro import parse_schema
    except ImportError as exc:
        raise AvroNotInstalledError(
            "The 'fastavro' package is required for the Avro Value codec. "
            "Reinstall durable-workflow with its runtime dependencies."
        ) from exc

    return parse_schema(json.loads(VALUE_SCHEMA_JSON))


def encode(value: Any) -> str:
    """Encode one native value as a base64 Avro single-object payload."""
    return encode_many([value])[0]


def encode_many(values: list[Any]) -> list[str]:
    """Encode independent payloads while reusing the parsed production schema."""
    if not values:
        return []

    try:
        from fastavro import schemaless_writer
    except ImportError as exc:
        raise AvroNotInstalledError(
            "The 'fastavro' package is required for the Avro Value codec. "
            "Reinstall durable-workflow with its runtime dependencies."
        ) from exc

    schema = _load_avro_schema()
    limits = get_decode_limits()
    encoded: list[str] = []
    for value in values:
        buffer = io.BytesIO()
        buffer.write(SINGLE_OBJECT_MAGIC)
        buffer.write(VALUE_SCHEMA_FINGERPRINT)
        schemaless_writer(buffer, schema, _to_datum(value, limits.max_depth))
        raw = buffer.getvalue()
        # Every value and map key takes at least one byte, so most payloads needn't be counted.
        # No worker can read one with more values, and in a run's history it would stop the run.
        if len(raw) - 10 > limits.max_values:
            _read_datum(raw, 10, limits.max_values, limits.max_depth)
        encoded.append(base64.b64encode(raw).decode("ascii"))
    return encoded


def decode(blob: str, *, limits: AvroDecodeLimits | None = None) -> Any:
    """Decode one base64 Avro single-object Value payload."""
    return decode_many([blob], limits=limits)[0]


def decode_many(blobs: list[str], *, limits: AvroDecodeLimits | None = None) -> list[Any]:
    """Decode independent payloads, each within *limits* (default: :func:`get_decode_limits`)."""
    if not blobs:
        return []

    active = get_decode_limits() if limits is None else limits
    decoded: list[Any] = []
    for blob in blobs:
        raw = _decode_base64(blob)
        if len(raw) < 10 or raw[:2] != SINGLE_OBJECT_MAGIC:
            raise ValueError(
                "invalid_payload_framing: expected Avro single-object magic c301."
            )
        _check_fingerprint(raw[2:10])
        decoded.append(_read_datum(raw, 10, active.max_values, active.max_depth))
    return decoded


_TRUNCATED = "invalid_payload_framing: truncated Avro Value datum."


def _read_long(data: bytes, pos: int) -> tuple[int, int]:
    """Read one zig-zag varint long; refuse encodings wider than 64 bits."""
    shift = 0
    accumulated = 0
    while True:
        byte = data[pos]
        pos += 1
        if shift == 63 and byte > 1:
            raise ValueError("invalid_payload_framing: Avro long exceeds 64 bits.")
        accumulated |= (byte & 0x7F) << shift
        if byte < 0x80:
            return (accumulated >> 1) ^ -(accumulated & 1), pos
        shift += 7


def _read_text(data: bytes, pos: int, end: int) -> tuple[str, int]:
    length, pos = _read_long(data, pos)
    if length < 0:
        raise ValueError("invalid_payload_framing: negative Avro string length.")
    if length > end - pos:
        raise ValueError(_TRUNCATED)
    stop = pos + length
    try:
        return data[pos:stop].decode("utf-8"), stop
    except UnicodeDecodeError:
        raise ValueError("invalid_payload_framing: Avro Value string is not valid UTF-8.") from None


def _read_datum(data: bytes, pos: int, max_values: int, max_depth: int) -> Any:
    """Read one Value datum that must end exactly at the end of *data*.

    Iterative, so nesting never touches the Python stack. Every array or map
    block header is checked before its items are read: a count larger than the
    remaining bytes is impossible (every Value takes at least one byte), and
    the running value count must stay within *max_values*.
    """
    try:
        return _read_datum_unchecked(data, pos, max_values, max_depth)
    except IndexError:
        raise ValueError(_TRUNCATED) from None


def _read_datum_unchecked(data: bytes, pos: int, max_values: int, max_depth: int) -> Any:
    end = len(data)
    values = 1
    root: Any = None
    # One frame per open array or map: [container, is_map, items left in the
    # current block, end offset of a sized block or -1, key of the next entry].
    stack: list[list[Any]] = []
    while True:
        branch = data[pos]
        pos += 1
        if branch < 0x80:
            branch = (branch >> 1) ^ -(branch & 1)
        else:
            branch, pos = _read_long(data, pos - 1)
        value: Any
        if branch == _STRING:
            value, pos = _read_text(data, pos, end)
        elif branch == _LONG:
            value, pos = _read_long(data, pos)
        elif branch == _NULL:
            value = None
        elif branch == _BOOLEAN:
            byte = data[pos]
            pos += 1
            if byte > 1:
                raise ValueError("invalid_payload_framing: invalid Avro boolean byte.")
            value = byte == 1
        elif branch == _DOUBLE:
            if end - pos < 8:
                raise ValueError(_TRUNCATED)
            value = _unpack_double(data, pos)[0]
            pos += 8
            if not math.isfinite(value):
                raise ValueError("invalid_payload_framing: Avro Value doubles must be finite.")
        elif branch == _BYTES:
            length, pos = _read_long(data, pos)
            if length < 0:
                raise ValueError("invalid_payload_framing: negative Avro bytes length.")
            if length > end - pos:
                raise ValueError(_TRUNCATED)
            value = data[pos:pos + length]
            pos += length
        elif branch in (_ARRAY, _MAP):
            if len(stack) >= max_depth:
                raise _nesting_exceeded(max_depth)
            value = {} if branch == _MAP else []
        else:
            raise ValueError("invalid_payload_framing: unknown named Value branch.")

        if stack:
            parent = stack[-1]
            if parent[1]:
                parent[0][parent[4]] = value
            else:
                parent[0].append(value)
        else:
            root = value
        if branch in (_ARRAY, _MAP):
            stack.append([value, branch == _MAP, 0, -1, None])

        # Find the next Value to read: the next item of the innermost open
        # container, reading block headers and closing finished containers.
        while stack:
            frame = stack[-1]
            if frame[2] == 0:
                if frame[3] >= 0 and pos != frame[3]:
                    raise ValueError(
                        "invalid_payload_framing: Avro block byte size does not match its items."
                    )
                count, pos = _read_long(data, pos)
                if count == 0:
                    stack.pop()
                    continue
                frame[3] = -1
                if count < 0:
                    if count == _INT64_MIN:
                        raise ValueError("invalid_payload_framing: invalid Avro block count.")
                    count = -count
                    size, pos = _read_long(data, pos)
                    if size < 0 or size > end - pos:
                        raise ValueError(
                            "invalid_payload_framing: Avro block byte size exceeds the remaining input."
                        )
                    frame[3] = pos + size
                if count > end - pos:
                    raise AvroDecodeLimitExceeded(
                        "avro_block_count_exceeds_input",
                        f"an Avro block declares {count} items but only {end - pos} bytes remain.",
                    )
                values += 2 * count if frame[1] else count
                if values > max_values:
                    raise AvroDecodeLimitExceeded(
                        "avro_value_limit_exceeded",
                        f"the Avro payload holds more than {max_values} values.",
                        limit=max_values,
                    )
                frame[2] = count
            frame[2] -= 1
            if frame[1]:
                frame[4], pos = _read_text(data, pos, end)
            break
        else:
            break

    if pos != end:
        raise ValueError("invalid_payload_framing: trailing bytes after Avro Value datum.")
    return root


def _nesting_exceeded(max_depth: int) -> ValueError:
    return ValueError(f"invalid_payload_framing: Avro Value nesting exceeds {max_depth} levels.")


def _to_datum(value: Any, max_depth: int, depth: int = 0) -> dict[str, Any]:
    """The Avro datum of *value*, which is inside *depth* arrays and maps."""
    if depth == max_depth and isinstance(value, list | dict):
        raise _nesting_exceeded(max_depth)
    if value is None:
        return {"value": None}
    if isinstance(value, bool):
        return {
            "value": (
                "durable_workflow.protocol.BooleanValue",
                {"boolean": value},
            )
        }
    if isinstance(value, int):
        if value < _INT64_MIN or value > _INT64_MAX:
            raise ValueError(
                "integer_overflow: Avro Value long must be within signed 64-bit range."
            )
        return {
            "value": (
                "durable_workflow.protocol.LongValue",
                {"long": value},
            )
        }
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("non_finite_float: Avro Value doubles must be finite.")
        return {
            "value": (
                "durable_workflow.protocol.DoubleValue",
                {"double": value},
            )
        }
    if isinstance(value, bytes):
        return {
            "value": (
                "durable_workflow.protocol.BytesValue",
                {"bytes": value},
            )
        }
    if isinstance(value, str):
        return {
            "value": (
                "durable_workflow.protocol.StringValue",
                {"string": value},
            )
        }
    if isinstance(value, list):
        return {
            "value": (
                "durable_workflow.protocol.ArrayValue",
                {"items": [_to_datum(item, max_depth, depth + 1) for item in value]},
            )
        }
    if isinstance(value, dict):
        entries: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError(
                    "invalid_map_key: Avro Value maps require string keys; "
                    "keys are never stringified."
                )
            entries[key] = _to_datum(item, max_depth, depth + 1)
        return {
            "value": (
                "durable_workflow.protocol.MapValue",
                {"entries": entries},
            )
        }

    raise TypeError(
        f"unsupported_value_type: adapt {type(value).__name__} to a canonical "
        "Avro Value kind before encoding."
    )


def _decode_base64(blob: str) -> bytes:
    try:
        raw = base64.b64decode(blob, validate=True)
    except (ValueError, TypeError) as exc:
        _diagnose_ingress(blob, exc)
    if not raw:
        raise ValueError("invalid_payload_framing: Avro payload is empty.")
    # validate=True refuses whitespace and missing padding but ignores the
    # padding bits, so the last quantum must re-encode to the blob's last four
    # characters: a blob is only the canonical text of its bytes.
    if base64.b64encode(raw[-(len(raw) % 3 or 3):]).decode("ascii") != blob[-4:]:
        raise ValueError(
            "invalid_payload_framing: Avro payload blob is not canonical base64."
        )
    return raw


def _check_fingerprint(fingerprint: bytes) -> None:
    if fingerprint == PROTECTED_VALUE_SCHEMA_FINGERPRINT:
        raise PayloadProtectionError("payload_envelope_unsupported")
    if fingerprint != VALUE_SCHEMA_FINGERPRINT:
        raise ValueError(
            "unsupported_payload_schema: unknown CRC-64-AVRO fingerprint "
            f"{fingerprint.hex()}."
        )


def _diagnose_ingress(blob: str, cause: Exception) -> None:
    stripped = blob.lstrip() if isinstance(blob, str) else ""
    looks_like_json = stripped[:1] in {"{", "[", '"', "-", "t", "f", "n"} or (
        stripped[:1].isdigit() if stripped else False
    )
    if looks_like_json:
        raise ValueError(
            "invalid_payload_framing: payload bytes look like JSON, not base64-encoded Avro. "
            "JSON is the HTTP document transport, not a workflow payload codec; encode durable "
            "values with the fixed Avro Value schema and single-object framing."
        ) from cause
    raise ValueError(
        "invalid_payload_framing: failed to base64-decode Avro payload bytes. Avro payloads must be "
        "strict base64 containing a c301 single-object frame."
    ) from cause
