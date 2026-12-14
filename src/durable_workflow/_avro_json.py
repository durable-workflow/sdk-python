"""Avro JSON form of the fixed Avro Value schema (server#1598).

Binary single-object Avro stays the SDK's payload codec. An opted-in client
may send a payload as ``{"codec": "avro-json", "value": <datum>}`` where the
server advertises it, and an opted-in worker may receive one. This module
converts one payload between the two forms:

- `blob_to_datum` turns a base64 binary frame into an Avro JSON datum;
- `transcode` reads Avro JSON text the way the server does and returns the
  base64 frame;
- `datum_to_blob` does the same for a datum already parsed by `json`.

Map order is the writer's in both directions (server#1794): a frame's map
entries become JSON members in entry order, and JSON members become map
entries in member order, at every depth. So a Python ``dict`` keeps its
insertion order, and converting a server's answer back reproduces the stored
bytes. The frame also writes an exact signed 64-bit ``long``, a finite
``double`` that keeps ``-0.0``, and ``bytes`` as code points U+0000 to
U+00FF. It is checked against the server's shared vectors (version 2 for
map order).
"""
from __future__ import annotations

import json
import math
import re
from typing import Any

from . import _avro

CODEC = "avro-json"
BINARY_CODEC = "avro"
MAX_DEPTH = 64
MAX_VALUES = 16_384

_NAMESPACE = "durable_workflow.protocol."
_BRANCHES = {
    "BooleanValue": "boolean",
    "LongValue": "long",
    "DoubleValue": "double",
    "BytesValue": "bytes",
    "StringValue": "string",
    "ArrayValue": "items",
    "MapValue": "entries",
}
_FIELDS = {_NAMESPACE + name: field for name, field in _BRANCHES.items()}
_WHITESPACE = " \t\n\r"
_NUMBER_CHARACTERS = frozenset("0123456789+-.eE")
_JSON_NUMBER = re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?")
_LONG = re.compile(r"-?(?:0|[1-9][0-9]*)")
_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1


class AvroJsonError(ValueError):
    """An Avro JSON datum is not one valid Value.

    ``code`` names the refusal with the server's vector error names:
    ``invalid_datum``, ``duplicate_map_key``, ``invalid_long``,
    ``invalid_double``, ``invalid_bytes``, ``depth_limit``, ``value_limit``,
    ``input_size`` or ``output_size``.
    """

    def __init__(self, code: str) -> None:
        super().__init__(f"invalid_avro_json: {code}")
        self.code = code


def is_binary_envelope(value: Any) -> bool:
    """Whether ``value`` is exactly an inline ``{"codec": "avro", "blob": str}`` envelope."""
    return (
        isinstance(value, dict)
        and len(value) == 2
        and value.get("codec") == BINARY_CODEC
        and isinstance(value.get("blob"), str)
    )


# Binary -> Avro JSON -------------------------------------------------------


def blob_to_datum(blob: str) -> dict[str, Any]:
    """Return the Avro JSON datum of one base64 binary Value frame.

    Raises for a frame that is not one complete plain Value (including a
    protected frame), a non-finite double, or a Value over the server's depth
    or count bounds. A caller then keeps the binary envelope.
    """
    native = _avro.decode(blob)
    counter = [MAX_VALUES]
    return _native_datum(native, 0, counter)


def _native_datum(value: Any, depth: int, counter: list[int]) -> dict[str, Any]:
    if depth > MAX_DEPTH:
        raise AvroJsonError("depth_limit")
    counter[0] -= 1
    if counter[0] < 0:
        raise AvroJsonError("value_limit")
    if value is None:
        return {"value": None}
    if isinstance(value, bool):
        return _branch("BooleanValue", value)
    if isinstance(value, int):
        if not _INT64_MIN <= value <= _INT64_MAX:
            raise AvroJsonError("invalid_long")
        return _branch("LongValue", value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise AvroJsonError("invalid_double")
        return _branch("DoubleValue", value)
    if isinstance(value, bytes):
        return _branch("BytesValue", value.decode("latin-1"))
    if isinstance(value, str):
        return _branch("StringValue", value)
    if isinstance(value, list):
        return _branch("ArrayValue", [_native_datum(item, depth + 1, counter) for item in value])
    if isinstance(value, dict):
        return _branch(
            "MapValue",
            {key: _native_datum(item, depth + 1, counter) for key, item in value.items()},
        )
    raise AvroJsonError("invalid_datum")


def _branch(name: str, value: Any) -> dict[str, Any]:
    return {"value": {_NAMESPACE + name: {_BRANCHES[name]: value}}}


# Avro JSON text -> binary --------------------------------------------------


def transcode(text: str | bytes, max_payload_bytes: int | None = None) -> str:
    """Read one Avro JSON Value datum and return its base64 frame.

    This follows the server's reader: one fixed-shape datum, JSON whitespace
    only, duplicate names refused, map entries in member order, an exact
    decimal ``long``, a finite ``double`` and ``bytes`` code points up to
    U+00FF.
    """
    if isinstance(text, bytes):
        if max_payload_bytes is not None and len(text) > max_payload_bytes:
            raise AvroJsonError("input_size")
        try:
            text = text.decode("utf-8")
        except UnicodeDecodeError:
            raise AvroJsonError("invalid_datum") from None
    elif max_payload_bytes is not None and len(text.encode("utf-8", "surrogatepass")) > max_payload_bytes:
        raise AvroJsonError("input_size")
    reader = _Reader(text)
    native = reader.value(0)
    if reader.peek() is not None:
        raise AvroJsonError("invalid_datum")
    return _encode(native, max_payload_bytes)


def _encode(native: Any, max_payload_bytes: int | None) -> str:
    blob = _avro.encode(native)
    if max_payload_bytes is not None and len(blob) > max_payload_bytes:
        raise AvroJsonError("output_size")
    return blob


class _Reader:
    """Fixed-shape cursor, one recursion step per Value, as the server reads."""

    def __init__(self, text: str) -> None:
        self.text = text
        self.position = 0
        self.values_left = MAX_VALUES

    def value(self, depth: int) -> Any:
        if depth > MAX_DEPTH:
            raise AvroJsonError("depth_limit")
        if self.values_left == 0:
            raise AvroJsonError("value_limit")
        self.values_left -= 1
        self.expect("{")
        self.field("value")
        if self.literal("null"):
            value: Any = None
        else:
            value = self.branch(depth)
            self.expect("}")
        self.expect("}")
        return value

    def branch(self, depth: int) -> Any:
        self.expect("{")
        name = self.string()
        field = _FIELDS.get(name)
        if field is None:
            raise AvroJsonError("invalid_datum")
        self.expect(":")
        self.expect("{")
        self.field(field)
        value: Any
        if field == "boolean":
            if self.literal("true"):
                value = True
            elif self.literal("false"):
                value = False
            else:
                raise AvroJsonError("invalid_datum")
        elif field == "long":
            value = _long(self.number())
        elif field == "double":
            value = _double(self.number())
        elif field == "bytes":
            value = _bytes(self.string())
        elif field == "string":
            value = self.string()
        elif field == "items":
            value = self.array(depth + 1)
        else:
            value = self.map(depth + 1)
        self.expect("}")
        return value

    def array(self, depth: int) -> list[Any]:
        self.expect("[")
        items: list[Any] = []
        if not self.take("]"):
            while True:
                items.append(self.value(depth))
                if self.take("]"):
                    break
                self.expect(",")
        return items

    def map(self, depth: int) -> dict[str, Any]:
        self.expect("{")
        entries: dict[str, Any] = {}
        if not self.take("}"):
            while True:
                key = self.string()
                if key in entries:
                    raise AvroJsonError("duplicate_map_key")
                self.expect(":")
                entries[key] = self.value(depth)
                if self.take("}"):
                    break
                self.expect(",")
        return entries

    def field(self, expected: str) -> None:
        if self.string() != expected:
            raise AvroJsonError("invalid_datum")
        self.expect(":")

    def string(self) -> str:
        if self.peek() != '"':
            raise AvroJsonError("invalid_datum")
        text = self.text
        index = self.position + 1
        while True:
            index = _next_quote_or_escape(text, index)
            if index < 0:
                raise AvroJsonError("invalid_datum")
            if text[index] == "\\":
                index += 2
                continue
            break
        token = text[self.position:index + 1]
        self.position = index + 1
        try:
            decoded = json.loads(token)
        except ValueError:
            raise AvroJsonError("invalid_datum") from None
        if not isinstance(decoded, str) or _has_surrogate(decoded):
            raise AvroJsonError("invalid_datum")
        return decoded

    def number(self) -> str:
        self.skip_whitespace()
        start = self.position
        text = self.text
        end = start
        while end < len(text) and text[end] in _NUMBER_CHARACTERS:
            end += 1
        self.position = end
        return text[start:end]

    def skip_whitespace(self) -> None:
        text = self.text
        position = self.position
        while position < len(text) and text[position] in _WHITESPACE:
            position += 1
        self.position = position

    def peek(self) -> str | None:
        self.skip_whitespace()
        return self.text[self.position] if self.position < len(self.text) else None

    def literal(self, literal: str) -> bool:
        self.skip_whitespace()
        if self.text.startswith(literal, self.position):
            self.position += len(literal)
            return True
        return False

    def take(self, character: str) -> bool:
        if self.peek() == character:
            self.position += 1
            return True
        return False

    def expect(self, character: str) -> None:
        if not self.take(character):
            raise AvroJsonError("invalid_datum")


def _next_quote_or_escape(text: str, start: int) -> int:
    quote = text.find('"', start)
    escape = text.find("\\", start, quote if quote >= 0 else len(text))
    return escape if escape >= 0 else quote


def _has_surrogate(text: str) -> bool:
    return any("\ud800" <= character <= "\udfff" for character in text)


def _long(token: str) -> int:
    if _LONG.fullmatch(token) is None:
        raise AvroJsonError("invalid_long")
    value = int(token)
    if not _INT64_MIN <= value <= _INT64_MAX:
        raise AvroJsonError("invalid_long")
    return value


def _double(token: str) -> float:
    if _JSON_NUMBER.fullmatch(token) is None:
        raise AvroJsonError("invalid_double")
    value = float(token)
    if not math.isfinite(value):
        raise AvroJsonError("invalid_double")
    return value


def _bytes(text: str) -> bytes:
    try:
        return text.encode("latin-1")
    except UnicodeEncodeError:
        raise AvroJsonError("invalid_bytes") from None


# Parsed Avro JSON -> binary ------------------------------------------------


def datum_to_blob(datum: Any, max_payload_bytes: int | None = None) -> str:
    """Return the base64 frame of a datum parsed by `json`, maps in member order.

    The response normalizer uses this on server answers, which `json` has
    already parsed: duplicate names and number spellings are no longer
    visible, so the shape, types and ranges are checked instead.
    """
    counter = [MAX_VALUES]
    return _encode(_parsed_native(datum, 0, counter), max_payload_bytes)


def _parsed_native(datum: Any, depth: int, counter: list[int]) -> Any:
    if depth > MAX_DEPTH:
        raise AvroJsonError("depth_limit")
    counter[0] -= 1
    if counter[0] < 0:
        raise AvroJsonError("value_limit")
    if not isinstance(datum, dict) or len(datum) != 1 or "value" not in datum:
        raise AvroJsonError("invalid_datum")
    union = datum["value"]
    if union is None:
        return None
    if not isinstance(union, dict) or len(union) != 1:
        raise AvroJsonError("invalid_datum")
    ((name, record),) = union.items()
    field = _FIELDS.get(name)
    if field is None or not isinstance(record, dict) or len(record) != 1 or field not in record:
        raise AvroJsonError("invalid_datum")
    value = record[field]
    if field == "boolean":
        if type(value) is not bool:
            raise AvroJsonError("invalid_datum")
        return value
    if field == "long":
        if type(value) is not int or not _INT64_MIN <= value <= _INT64_MAX:
            raise AvroJsonError("invalid_long")
        return value
    if field == "double":
        if type(value) is int:
            try:
                value = float(value)
            except OverflowError:
                raise AvroJsonError("invalid_double") from None
        if type(value) is not float or not math.isfinite(value):
            raise AvroJsonError("invalid_double")
        return value
    if field == "bytes":
        if not isinstance(value, str) or _has_surrogate(value):
            raise AvroJsonError("invalid_datum")
        return _bytes(value)
    if field == "string":
        if not isinstance(value, str) or _has_surrogate(value):
            raise AvroJsonError("invalid_datum")
        return value
    if field == "items":
        if not isinstance(value, list):
            raise AvroJsonError("invalid_datum")
        return [_parsed_native(item, depth + 1, counter) for item in value]
    if not isinstance(value, dict):
        raise AvroJsonError("invalid_datum")
    for key in value:
        if _has_surrogate(key):
            raise AvroJsonError("invalid_datum")
    return {key: _parsed_native(item, depth + 1, counter) for key, item in value.items()}
