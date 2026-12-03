"""A declared map reads an empty Avro list as an empty map (sdk-python#440).

PHP encodes every list-shaped array as an Avro list, so its ordinary ``[]``
arrives as an empty list. The decode-side rule from durable-workflow/.github#529
lets a typed ``dict`` binding, including a nested map field, accept it.
Nonempty lists and null keep the declared type's refusals, and untyped decoding
keeps the list and map kinds distinct.

The fixture is ``conformance/payloads/php-rust-empty-collections-v1.json`` from
durable-workflow/.github#551 (merged at af9ba207), vendored byte for byte and
pinned by SHA-256.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional
from unittest.mock import AsyncMock

import pytest

from durable_workflow import TypedValueError, activity, serializer
from durable_workflow._typed_values import decode_payload_value, from_payload_value

FIXTURE = Path(__file__).parent / "fixtures" / "payload_decode" / "php-rust-empty-collections-v1.json"
FIXTURE_SHA256 = "e8c5fadd4c91c2c0388510993a442d3e1e32b5cd1ad9b3b5ba63c232092d8814"


def fixture() -> dict[str, Any]:
    raw = FIXTURE.read_bytes()
    assert hashlib.sha256(raw).hexdigest() == FIXTURE_SHA256
    document: dict[str, Any] = json.loads(raw)
    assert document["schema"] == "durable-workflow.php-rust-empty-collections.v1"
    return document


@dataclass
class Tags:
    name: str
    labels: dict[str, str]
    overrides: Optional[dict[str, int]] = None  # noqa: UP045 - typing.Optional is part of the contract
    extra: dict[str, str] = field(default_factory=dict)


# Focused decoding cases.
@pytest.mark.parametrize("annotation", [dict, dict[str, str], dict[str, Any], dict[str, Tags],
                                        Optional[dict[str, str]]])  # noqa: UP045
def test_an_empty_list_decodes_as_an_empty_map(annotation: Any) -> None:
    decoded = from_payload_value([], annotation)
    assert decoded == {} and type(decoded) is dict


def test_each_decoded_empty_map_is_a_new_dict() -> None:
    first = from_payload_value([], dict[str, str])
    first["k"] = "v"
    assert from_payload_value([], dict[str, str]) == {}


def test_an_empty_explicit_map_still_decodes() -> None:
    assert from_payload_value({}, dict[str, str]) == {}


def test_a_nested_map_field_accepts_an_empty_list() -> None:
    decoded = from_payload_value({"name": "n", "labels": [], "overrides": [], "extra": []}, Tags)
    assert decoded == Tags("n", {}, {}, {})


def test_a_map_of_maps_and_a_list_of_maps_accept_empty_lists() -> None:
    assert from_payload_value({"a": [], "b": {"k": "v"}}, dict[str, dict[str, str]]) == {"a": {}, "b": {"k": "v"}}
    assert from_payload_value([[], {}], list[dict[str, str]]) == [{}, {}]


def test_optional_map_keeps_null() -> None:
    assert from_payload_value(None, Optional[dict[str, str]]) is None  # noqa: UP045
    assert from_payload_value({"name": "n", "labels": {}, "overrides": None}, Tags).overrides is None


@pytest.mark.parametrize(("value", "annotation", "path", "detail"), [
    (["secret-a"], dict[str, str], "value", "got array"),
    ([[]], dict[str, str], "value", "got array"),
    ([["secret-k", "secret-v"]], Optional[dict[str, str]], "value", "got array"),  # noqa: UP045
    ({"name": "n", "labels": ["secret-a"]}, Tags, "value.labels", "got array"),
    ({"a": ["secret-a"]}, dict[str, dict[str, str]], "value[entry 0]", "got array"),
    (None, dict[str, str], "value", "got null"),
    (None, dict, "value", "got null"),
    ({"name": "n", "labels": None}, Tags, "value.labels", "got null"),
])
def test_nonempty_lists_and_null_keep_the_map_refusal(value: Any, annotation: Any, path: str, detail: str) -> None:
    with pytest.raises(TypedValueError) as raised:
        decode_payload_value(value, annotation, "value")
    assert (raised.value.path, raised.value.detail) == (path, detail)
    assert "secret" not in str(raised.value)


def test_other_declared_types_still_refuse_an_empty_list() -> None:
    for annotation in (Tags, str, int):
        with pytest.raises(TypedValueError) as raised:
            from_payload_value([], annotation)
        assert raised.value.detail == "got array"


def test_untyped_and_list_decoding_keep_the_kinds_distinct() -> None:
    for annotation in (Any, object, list, list[str]):
        decoded = from_payload_value([], annotation)
        assert decoded == [] and type(decoded) is list
    assert type(from_payload_value({}, Any)) is dict
    with pytest.raises(TypedValueError):
        from_payload_value({}, list[str])


# The shared PHP and Rust golden frame.
EmptyShapes = dataclasses.make_dataclass("EmptyShapes", [
    ("list", dict[str, str]),
    ("map", dict[str, str]),
    ("none", Optional[dict[str, str]]),  # noqa: UP045
])

KindShapes = dataclasses.make_dataclass("KindShapes", [
    ("list", list[str]),
    ("map", dict[str, str]),
    ("none", Optional[list[str]]),  # noqa: UP045
])


def test_untyped_decoding_of_the_golden_frame_keeps_every_kind() -> None:
    document = fixture()
    decoded = serializer.decode(document["wire_base64"], codec="avro")
    assert decoded == document["arguments"]
    assert [type(value) for value in decoded] == [list, dict, type(None), dict, dict]
    assert [type(value) for value in decoded[4].values()] == [list, dict, type(None)]
    assert serializer.encode(decoded) == document["wire_base64"]


@activity.defn(name="tests.typed.empty-collections", typed=True)
def receive(
    empty: dict[str, str],
    explicit: dict[str, str],
    missing: Optional[dict[str, str]],  # noqa: UP045
    numeric: dict[str, str],
    nested: EmptyShapes,  # type: ignore[valid-type]
) -> dict[str, Any]:
    assert type(empty) is dict and type(explicit) is dict and type(nested.list) is dict
    return {"empty": empty, "explicit": explicit, "missing": missing, "numeric": numeric,
            "nested": dataclasses.asdict(nested)}


@activity.defn(name="tests.typed.empty-collection-kinds", typed=True)
def receive_kinds(
    empty: list[str],
    explicit: dict[str, str],
    missing: Optional[list[str]],  # noqa: UP045
    numeric: dict[str, str],
    nested: KindShapes,  # type: ignore[valid-type]
) -> dict[str, Any]:
    return {"empty": empty, "nested": dataclasses.asdict(nested)}


def _worker_and_client(fn: Any) -> tuple[Any, AsyncMock]:
    from durable_workflow.client import Client
    from durable_workflow.worker import Worker

    client = AsyncMock(spec=Client)
    client.complete_activity_task = AsyncMock(return_value={"outcome": "completed"})
    client.fail_activity_task = AsyncMock(return_value={"outcome": "failed"})
    return Worker(client, task_queue="q1", workflows=[], activities=[fn]), client


def _activity_task(activity_type: str, wire: str) -> dict[str, Any]:
    return {"task_id": "t1", "activity_attempt_id": "a1", "activity_type": activity_type,
            "arguments": wire, "payload_codec": "avro"}


@pytest.mark.asyncio
async def test_a_typed_activity_binds_the_golden_frame_to_map_parameters() -> None:
    document = fixture()
    worker, client = _worker_and_client(receive)
    status = await worker._run_activity_task(_activity_task("tests.typed.empty-collections", document["wire_base64"]))
    assert status == "completed", client.fail_activity_task.await_args
    assert client.complete_activity_task.await_args.kwargs["result"] == {
        "empty": {}, "explicit": {}, "missing": None, "numeric": {"042": "padded", "42": "answer"},
        "nested": {"list": {}, "map": {}, "none": None},
    }


@pytest.mark.asyncio
async def test_list_parameters_still_receive_the_golden_frame_lists() -> None:
    document = fixture()
    worker, client = _worker_and_client(receive_kinds)
    status = await worker._run_activity_task(
        _activity_task("tests.typed.empty-collection-kinds", document["wire_base64"]))
    assert status == "completed", client.fail_activity_task.await_args
    assert client.complete_activity_task.await_args.kwargs["result"] == {
        "empty": [], "nested": {"list": [], "map": {}, "none": None},
    }


@pytest.mark.asyncio
async def test_null_in_the_golden_frame_is_refused_by_a_required_map() -> None:
    @activity.defn(name="tests.typed.empty-collections-required", typed=True)
    def required(empty: dict[str, str], explicit: dict[str, str], missing: dict[str, str], *rest: Any) -> None:
        return None

    worker, client = _worker_and_client(required)
    status = await worker._run_activity_task(
        _activity_task("tests.typed.empty-collections-required", fixture()["wire_base64"]))
    assert status == "failed_non_retryable"
    failure = client.fail_activity_task.await_args.kwargs
    assert failure["failure_type"] == "TypedValueError"
    assert failure["message"] == "missing: expected dict[str, str]; got null"
    client.complete_activity_task.assert_not_awaited()
