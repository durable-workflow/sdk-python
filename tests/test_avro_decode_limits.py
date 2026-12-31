"""Decode limits for binary Avro Value payloads (sdk-python#564).

Every SDK shares the defaults and the counting rule (sdk-go#412): at most
1,048,576 decoded values (the top-level value, each array item, each map key
and each map value) and 1,024 nested arrays or maps per payload. Block headers
are checked before any item is read, so a compact hostile frame is refused
without a large allocation.
"""

from __future__ import annotations

import asyncio
import base64
import io
import json
import random
import sys
import time
import tracemalloc
from pathlib import Path
from typing import Any

import pytest
from fastavro import parse_schema, schemaless_reader

from durable_workflow import AvroDecodeLimitExceeded, AvroDecodeLimits, _avro, serializer
from durable_workflow._payload_protection import PayloadProtection, ProtectionContext
from durable_workflow.errors import PAYLOAD_CODEC_ERRORS, payload_codec_error

VALUE_SCHEMA = parse_schema(json.loads(_avro.VALUE_SCHEMA_JSON))
NULL = b"\x00"
ARRAY = b"\x0c"
MAP = b"\x0e"
END = b"\x00"
DEPTH_REFUSAL = "^invalid_payload_framing: Avro Value nesting exceeds"


def _long(value: int) -> bytes:
    """Zig-zag varint, as Avro writes ints and longs."""
    encoded = (value << 1) ^ (value >> 63)
    out = bytearray()
    while True:
        byte = encoded & 0x7F
        encoded >>= 7
        if encoded:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _frame(datum: bytes) -> str:
    return base64.b64encode(
        _avro.SINGLE_OBJECT_MAGIC + _avro.VALUE_SCHEMA_FINGERPRINT + datum
    ).decode("ascii")


def _long_value(value: int) -> bytes:
    return b"\x04" + _long(value)


def _string(text: str) -> bytes:
    raw = text.encode()
    return _long(len(raw)) + raw


def _nested_arrays(depth: int, leaf: bytes = NULL) -> bytes:
    """*depth* arrays, each holding the next, around *leaf*."""
    return (ARRAY + _long(1)) * depth + leaf + END * depth


def _nested_maps(depth: int, leaf: bytes = NULL) -> bytes:
    return (MAP + _long(1) + _string("k")) * depth + leaf + END * depth


def _depth_of(value: Any) -> int:
    depth = 0
    while isinstance(value, list | dict):
        depth += 1
        value = value[0] if isinstance(value, list) else value["k"]
    return depth


def _refusal(blob: str, **limits: int) -> AvroDecodeLimitExceeded:
    with pytest.raises(AvroDecodeLimitExceeded) as caught:
        _avro.decode(blob, limits=AvroDecodeLimits(**limits) if limits else None)
    return caught.value


@pytest.fixture(autouse=True)
def _restore_process_limits() -> Any:
    yield
    serializer.set_avro_decode_limits(None)


def test_defaults_are_the_shared_cross_sdk_values() -> None:
    assert AvroDecodeLimits() == serializer.DEFAULT_AVRO_DECODE_LIMITS
    assert serializer.DEFAULT_AVRO_DECODE_LIMITS.max_values == 1_048_576
    assert serializer.DEFAULT_AVRO_DECODE_LIMITS.max_depth == 1_024
    assert serializer.get_avro_decode_limits() == serializer.DEFAULT_AVRO_DECODE_LIMITS


class TestValueCount:
    def test_a_compact_payload_declaring_millions_of_items_is_refused_unread(self) -> None:
        # Every Value takes at least one byte, so the Value schema has no
        # zero-width items: millions of declared items in a few bytes is
        # impossible and is refused at the block header.
        blob = _frame(ARRAY + _long(4_000_000) + NULL * 8 + END)
        error = _refusal(blob)
        assert error.codec_error == "avro_block_count_exceeds_input"

    def test_one_more_value_than_the_default_limit_is_refused_before_reading_items(self) -> None:
        # The top-level array is one value and each null item another, so
        # 1,048,576 items make 1,048,577 values.
        items = serializer.DEFAULT_AVRO_DECODE_LIMITS.max_values
        blob = _frame(ARRAY + _long(items) + NULL * items + END)
        tracemalloc.start()
        try:
            error = _refusal(blob)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert error.codec_error == "avro_value_limit_exceeded"
        assert error.limit == 1_048_576
        assert str(error).startswith("avro_value_limit_exceeded: ")
        # Only the base64-decoded frame is held: the items are never built.
        assert peak < 3 * items

    def test_one_fewer_item_than_the_default_limit_decodes(self) -> None:
        # The shared rule: 1,048,575 items plus the array itself is exactly
        # the 1,048,576-value default.
        items = serializer.DEFAULT_AVRO_DECODE_LIMITS.max_values - 1
        decoded = _avro.decode(_frame(ARRAY + _long(items) + NULL * items + END))
        assert len(decoded) == items

    def test_exactly_the_limit_decodes(self) -> None:
        blob = _frame(ARRAY + _long(9) + NULL * 9 + END)
        assert _avro.decode(blob, limits=AvroDecodeLimits(max_values=10)) == [None] * 9
        assert _refusal(blob, max_values=9).codec_error == "avro_value_limit_exceeded"

    def test_map_entries_count_their_key_and_value(self) -> None:
        entries = b"".join(_string(f"k{i}") + NULL for i in range(4))
        blob = _frame(MAP + _long(4) + entries + END)
        assert _avro.decode(blob, limits=AvroDecodeLimits(max_values=9)) == {f"k{i}": None for i in range(4)}
        assert _refusal(blob, max_values=8).codec_error == "avro_value_limit_exceeded"

    def test_values_count_across_blocks_and_nesting(self) -> None:
        inner = ARRAY + _long(2) + NULL + NULL + END
        blob = _frame(ARRAY + _long(1) + inner + _long(2) + NULL + NULL + END)
        # outer, inner, two inner nulls, two outer nulls
        assert _avro.decode(blob, limits=AvroDecodeLimits(max_values=6)) == [[None, None], None, None]
        assert _refusal(blob, max_values=5).codec_error == "avro_value_limit_exceeded"

    def test_legitimate_large_arrays_under_the_limit_still_decode(self) -> None:
        value = list(range(-50_000, 50_000))
        assert _avro.decode(_avro.encode(value)) == value
        strings = {f"key-{i}": [f"v{i}", i, float(i), b"\x00"] for i in range(20_000)}
        assert _avro.decode(_avro.encode(strings)) == strings


class TestBlockCounts:
    @pytest.mark.parametrize("count", [10, 2**31, 2**40, 2**62, 2**63 - 1])
    def test_a_count_larger_than_the_remaining_input_is_refused_at_once(self, count: int) -> None:
        blob = _frame(ARRAY + _long(count) + NULL * 8 + END)
        tracemalloc.start()
        try:
            started = time.perf_counter()
            error = _refusal(blob)
            elapsed = time.perf_counter() - started
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert error.codec_error == "avro_block_count_exceeds_input"
        assert error.limit is None
        assert peak < 64 * 1024
        assert elapsed < 0.5

    def test_map_block_counts_are_checked_too(self) -> None:
        blob = _frame(MAP + _long(2**40) + _string("k") + NULL + END)
        assert _refusal(blob).codec_error == "avro_block_count_exceeds_input"

    def test_negative_counts_carry_a_byte_size_and_decode(self) -> None:
        items = _long_value(1) + _long_value(2) + _long_value(3)
        datum = ARRAY + _long(-3) + _long(len(items)) + items + _long(-1) + _long(1) + NULL + END
        blob = _frame(datum)
        assert _avro.decode(blob) == [1, 2, 3, None]
        reference = schemaless_reader(io.BytesIO(datum), VALUE_SCHEMA, VALUE_SCHEMA)
        assert [item["value"] for item in reference["value"]["items"]] == [
            {"long": 1}, {"long": 2}, {"long": 3}, None,
        ]

    def test_a_negative_count_larger_than_the_input_is_refused(self) -> None:
        blob = _frame(ARRAY + _long(-(2**40)) + _long(1) + NULL + END)
        assert _refusal(blob).codec_error == "avro_block_count_exceeds_input"

    @pytest.mark.parametrize(
        "datum",
        [
            ARRAY + _long(-1) + _long(64) + NULL + END,  # byte size beyond the input
            ARRAY + _long(-1) + _long(-1) + NULL + END,  # negative byte size
            ARRAY + _long(-1) + _long(2) + NULL + END + END,  # byte size disagrees with the items
            ARRAY + b"\xff" * 10 + b"\x01",  # count wider than 64 bits
            ARRAY + _long(-(2**63)) + _long(1) + NULL + END,  # most negative count
        ],
        ids=["size-beyond-input", "negative-size", "size-mismatch", "count-over-64-bits", "most-negative-count"],
    )
    def test_malformed_block_headers_are_framing_errors(self, datum: bytes) -> None:
        with pytest.raises(ValueError, match="^invalid_payload_framing"):
            _avro.decode(_frame(datum))


class TestDepth:
    def test_the_default_depth_decodes_without_recursion(self) -> None:
        depth = serializer.DEFAULT_AVRO_DECODE_LIMITS.max_depth
        assert _depth_of(_avro.decode(_frame(_nested_arrays(depth)))) == depth
        assert _depth_of(_avro.decode(_frame(_nested_maps(depth)))) == depth

    @pytest.mark.parametrize("nested", [_nested_arrays, _nested_maps])
    def test_one_level_deeper_than_the_default_is_a_framing_error(self, nested: Any) -> None:
        with pytest.raises(ValueError, match=f"{DEPTH_REFUSAL} 1024 levels") as caught:
            _avro.decode(_frame(nested(1_025)))
        assert not isinstance(caught.value, AvroDecodeLimitExceeded)
        assert payload_codec_error(caught.value) == "invalid_payload_framing"

    def test_hostile_depth_is_refused_quickly_and_without_a_recursion_error(self) -> None:
        started = time.perf_counter()
        with pytest.raises(ValueError, match=DEPTH_REFUSAL):
            _avro.decode(_frame(_nested_arrays(200_000)))
        assert time.perf_counter() - started < 0.5

    def test_depth_can_be_lowered_to_the_servers_inline_limit(self) -> None:
        limits = AvroDecodeLimits(max_depth=64)
        assert _depth_of(_avro.decode(_frame(_nested_arrays(64)), limits=limits)) == 64
        with pytest.raises(ValueError, match=f"{DEPTH_REFUSAL} 64 levels"):
            _avro.decode(_frame(_nested_arrays(65)), limits=limits)

    def test_depth_one_allows_a_list_of_scalars_but_not_a_list_of_lists(self) -> None:
        limits = AvroDecodeLimits(max_depth=1)
        assert _avro.decode(_avro.encode([1, "a"]), limits=limits) == [1, "a"]
        assert _avro.decode(_avro.encode(7), limits=limits) == 7
        with pytest.raises(ValueError, match=f"{DEPTH_REFUSAL} 1 levels"):
            _avro.decode(_avro.encode([[1]]), limits=limits)


class TestEncoder:
    """The encoder writes nothing that its own limits don't let the decoder read (.github#1058)."""

    @pytest.mark.parametrize("value", [[None] * 9, {f"k{i}": None for i in range(5)}, [[None] * 4] * 2])
    def test_one_value_too_many_is_refused(self, value: Any) -> None:
        count = 11 if isinstance(value, dict) or isinstance(value[0], list) else 10
        with serializer.avro_decode_limits(AvroDecodeLimits(max_values=count)):
            assert _avro.decode(_avro.encode(value)) == value
        with (
            serializer.avro_decode_limits(AvroDecodeLimits(max_values=count - 1)),
            pytest.raises(AvroDecodeLimitExceeded, match=f"holds more than {count - 1} values"),
        ):
            _avro.encode(value)

    def test_the_default_limit(self) -> None:
        with pytest.raises(AvroDecodeLimitExceeded, match="holds more than 1048576 values"):
            _avro.encode([None] * 1_048_576)

    def test_a_lowered_depth(self) -> None:
        with serializer.avro_decode_limits(AvroDecodeLimits(max_depth=2)):
            assert _avro.decode(_avro.encode([[1]])) == [[1]]
            with pytest.raises(ValueError, match=f"{DEPTH_REFUSAL} 2 levels"):
                _avro.encode([[[]]])

    @pytest.mark.parametrize("wrap", [lambda value: [value], lambda value: {"in": value}], ids=["lists", "maps"])
    def test_the_default_depth_does_not_need_the_recursion_limit(self, wrap: Any) -> None:
        value: Any = None
        for _ in range(1024):
            value = wrap(value)
        before = sys.getrecursionlimit()
        sys.setrecursionlimit(5000)
        try:
            encoded = _avro.encode(value)
            with pytest.raises(ValueError, match=f"{DEPTH_REFUSAL} 1024 levels"):
                _avro.encode(wrap(value))
        finally:
            sys.setrecursionlimit(before)
        _avro.decode(encoded)


class TestOptions:
    @pytest.mark.parametrize(
        "kwargs",
        [{"max_values": 0}, {"max_depth": 0}, {"max_values": -1}, {"max_depth": True}, {"max_values": 1.5}],
    )
    def test_limits_must_be_positive_integers(self, kwargs: dict[str, Any]) -> None:
        with pytest.raises(ValueError, match="positive integer"):
            AvroDecodeLimits(**kwargs)

    def test_depth_can_only_be_lowered(self) -> None:
        assert AvroDecodeLimits(max_depth=1_024).max_depth == 1_024
        with pytest.raises(ValueError, match="must not exceed 1024"):
            AvroDecodeLimits(max_depth=1_025)
        assert AvroDecodeLimits(max_values=10_000_000).max_values == 10_000_000

    def test_the_process_default_applies_to_every_serializer_decode(self) -> None:
        blob = serializer.encode([[1]], codec="avro")
        serializer.set_avro_decode_limits(AvroDecodeLimits(max_values=2))
        assert serializer.get_avro_decode_limits().max_values == 2
        for decode in (
            lambda: serializer.decode(blob, codec="avro"),
            lambda: serializer.decode_many([blob], codec="avro"),
            lambda: serializer.decode_envelope({"codec": "avro", "blob": blob}),
            lambda: serializer.decode_envelopes([{"codec": "avro", "blob": blob}]),
        ):
            with pytest.raises(AvroDecodeLimitExceeded):
                decode()
        serializer.set_avro_decode_limits(None)
        assert serializer.decode(blob, codec="avro") == [[1]]

    def test_set_refuses_other_types(self) -> None:
        with pytest.raises(TypeError):
            serializer.set_avro_decode_limits({"max_depth": 1})  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            serializer.avro_decode_limits({"max_depth": 1}).__enter__()  # type: ignore[arg-type]

    def test_a_scoped_override_wins_and_is_restored(self) -> None:
        blob = serializer.encode(list(range(10)), codec="avro")
        with serializer.avro_decode_limits(AvroDecodeLimits(max_values=5)) as limits:
            assert serializer.get_avro_decode_limits() is limits
            with pytest.raises(AvroDecodeLimitExceeded, match="^avro_value_limit_exceeded"):
                serializer.decode(blob, codec="avro")
        assert serializer.decode(blob, codec="avro") == list(range(10))

    def test_a_scoped_override_covers_tasks_it_starts_and_no_others(self) -> None:
        blob = serializer.encode(list(range(10)), codec="avro")

        async def decode() -> Any:
            await asyncio.sleep(0)
            try:
                return serializer.decode(blob, codec="avro")
            except AvroDecodeLimitExceeded as error:
                return error.codec_error

        async def main() -> tuple[Any, Any]:
            outside = asyncio.ensure_future(decode())
            with serializer.avro_decode_limits(AvroDecodeLimits(max_values=5)):
                inside = asyncio.ensure_future(decode())
            return await inside, await outside

        assert asyncio.run(main()) == ("avro_value_limit_exceeded", list(range(10)))


class TestErrorMapping:
    def test_limit_errors_are_value_errors_with_fixed_codec_error_codes(self) -> None:
        assert {"avro_value_limit_exceeded", "avro_block_count_exceeds_input"} <= PAYLOAD_CODEC_ERRORS
        assert "avro_depth_limit_exceeded" not in PAYLOAD_CODEC_ERRORS
        blobs = {
            "avro_value_limit_exceeded": _frame(ARRAY + _long(3) + NULL * 3 + END),
            "avro_block_count_exceeds_input": _frame(ARRAY + _long(99) + NULL + END),
        }
        limits = AvroDecodeLimits(max_values=3)
        for code, blob in blobs.items():
            with pytest.raises(ValueError) as caught:
                _avro.decode(blob, limits=limits)
            assert isinstance(caught.value, AvroDecodeLimitExceeded)
            assert caught.value.codec_error == code
            assert payload_codec_error(caught.value) == code
            wrapped = RuntimeError("replay failed")
            wrapped.__cause__ = caught.value
            assert payload_codec_error(wrapped) == code

    def test_protected_plaintext_over_a_limit_keeps_its_code(self) -> None:
        pytest.importorskip("nacl.bindings")
        protection = PayloadProtection({"key-1": bytes(range(32))}, active_key_id="key-1")
        context = ProtectionContext("default", "workflow_input")
        blob = protection.protect([1, 2], context)
        assert protection.open(blob, context) == [1, 2]
        with (
            serializer.avro_decode_limits(AvroDecodeLimits(max_values=2)),
            pytest.raises(AvroDecodeLimitExceeded, match="^avro_value_limit_exceeded"),
        ):
            protection.open(blob, context)


class TestStrictFraming:
    @pytest.mark.parametrize(
        "datum",
        [
            b"\x02\x02",  # boolean byte other than 0 or 1
            b"\x04" + b"\xff" * 9 + b"\x02",  # long wider than 64 bits
            b"\x0a\x01",  # negative string length
            b"\x08\x01",  # negative bytes length
            b"\x01",  # negative union branch
            b"\x10",  # union branch past the schema
            MAP + _long(1) + b"\x02\xff" + NULL + END,  # map key that is not UTF-8
        ],
    )
    def test_malformed_datums_are_framing_errors(self, datum: bytes) -> None:
        with pytest.raises(ValueError, match="^invalid_payload_framing"):
            _avro.decode(_frame(datum))

    def test_cross_language_golden_vectors_still_decode(self) -> None:
        fixture = json.loads(
            (Path(__file__).parents[1] / "schema" / "avro-value-v1-golden.json").read_text()
        )
        for case in fixture["cases"]:
            decoded = _avro.decode(case["wire_base64"])
            assert _avro.encode(decoded) == case["wire_base64"], case["name"]


def _random_value(rng: random.Random, depth: int = 0) -> Any:
    kinds = ["null", "bool", "long", "double", "bytes", "string"]
    if depth < 5:
        kinds += ["array", "map"]
    kind = rng.choice(kinds)
    if kind == "null":
        return None
    if kind == "bool":
        return rng.random() < 0.5
    if kind == "long":
        return rng.choice([0, -1, 1, 63, -64, 64, 2**63 - 1, -(2**63), rng.randint(-(2**63), 2**63 - 1)])
    if kind == "double":
        return rng.choice([0.0, -0.0, 1.5, -2.25, 1e308, 5e-324, rng.uniform(-1e9, 1e9)])
    if kind == "bytes":
        return rng.randbytes(rng.randint(0, 200))
    if kind == "string":
        alphabet = [0x41, 0xE9, 0x4E2D, 0x1F600, rng.randint(0x20, 0x7E)]
        return "".join(chr(rng.choice(alphabet)) for _ in range(rng.randint(0, 150)))
    if kind == "array":
        return [_random_value(rng, depth + 1) for _ in range(rng.randint(0, 6))]
    return {f"k{rng.randint(0, 1000)}": _random_value(rng, depth + 1) for _ in range(rng.randint(0, 6))}


def _from_fastavro(datum: Any) -> Any:
    """fastavro's record-shaped Value datum as a native value (reference reader)."""
    branch = datum["value"]
    if branch is None:
        return None
    (field, item), = branch.items()
    if field == "items":
        return [_from_fastavro(element) for element in item]
    if field == "entries":
        return {key: _from_fastavro(element) for key, element in item.items()}
    return item


def test_the_bounded_reader_agrees_with_fastavro_on_random_values() -> None:
    rng = random.Random(564)
    for _ in range(300):
        value = _random_value(rng)
        blob = _avro.encode(value)
        datum = base64.b64decode(blob)[10:]
        reference = _from_fastavro(schemaless_reader(io.BytesIO(datum), VALUE_SCHEMA, VALUE_SCHEMA))
        decoded = _avro.decode(blob)
        assert decoded == reference == value
        assert _avro.encode(decoded) == blob
