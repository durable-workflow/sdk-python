"""A payload holds up to 1,024 nested lists and maps, and Python ends a recursion after 1,000 calls."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum
from typing import Any

import pytest

from durable_workflow import serializer, workflow
from durable_workflow._argument_comparison import differences
from durable_workflow._avro_json_transport import normalize
from durable_workflow._nesting import detached, maps_in
from durable_workflow._typed_values import to_payload_value
from durable_workflow._unyielded import step_origin
from durable_workflow.testing import WorkflowEnvironment

LEVELS = 1024


def nested(levels: int, kind: str = "maps") -> Any:
    value: Any = None
    for _ in range(levels):
        value = {"k": value} if kind == "maps" else [value]
    return value


def depth(value: Any) -> int:
    levels = 0
    while isinstance(value, dict | list):
        value, levels = value["k"] if isinstance(value, dict) else value[0], levels + 1
    return levels


@workflow.defn(name="deepest")
class Deepest:
    def run(self, ctx: workflow.WorkflowContext, kind: str) -> Any:
        # The arguments are a list around the value.
        given = nested(LEVELS - 1, kind)
        results = [
            (yield ctx.side_effect(lambda: nested(LEVELS, kind))),
            (yield ctx.schedule_activity("echo", [given])),
            (yield ctx.local_activity("echo", [given])),
            (yield ctx.start_child_workflow("echo", [given], task_queue="queue")),
        ]
        yield ctx.upsert_memo({"note": given})
        yield ctx.sleep(1)
        assert [depth(result) for result in results] == [LEVELS, LEVELS - 1, LEVELS - 1, LEVELS - 1]
        return results[0]


@pytest.mark.parametrize("kind", ["maps", "lists"])
def test_a_workflow_records_passes_on_and_returns_the_deepest_value(kind: str) -> None:
    environment = WorkflowEnvironment()
    environment.register_activity("echo", lambda value: value)
    environment.register_child_workflow("echo", lambda value: value)
    assert depth(environment.execute_workflow(Deepest, kind)) == LEVELS


@pytest.mark.parametrize("kind", ["maps", "lists"])
@pytest.mark.parametrize("walk", [to_payload_value, serializer.to_avro_payload_value, detached])
def test_a_copy_is_as_deep_and_shares_nothing(walk: Callable[[Any], Any], kind: str) -> None:
    value = nested(LEVELS, kind)
    copy = walk(value)
    assert depth(copy) == LEVELS
    while value is not None:
        assert copy is not value
        value, copy = (value["k"], copy["k"]) if kind == "maps" else (value[0], copy[0])


def test_a_deep_value_can_be_searched_and_compared() -> None:
    value, other = nested(LEVELS), {"k": nested(LEVELS, "lists")}
    assert step_origin(value) is None
    assert len([*maps_in(value)]) == LEVELS
    assert [*differences(value, nested(LEVELS))] == []
    assert [path for path, _, _ in differences(value, other)] == [".k"]


def test_each_envelope_in_a_deep_answer_is_found() -> None:
    answer = nested(LEVELS)
    answer["k"]["k"] = {"envelope": {"codec": "avro-json", "value": {"value": None}}, "rest": answer["k"]["k"]}
    found = normalize(answer)["k"]["k"]
    assert found["envelope"] == {"codec": "avro", "blob": serializer.encode(None)}
    assert depth(found["rest"]) == LEVELS - 2


@pytest.mark.parametrize("kind", ["maps", "lists"])
def test_one_level_more_is_refused(kind: str) -> None:
    value = nested(LEVELS + 1, kind)
    with pytest.raises(ValueError, match="nesting exceeds 1024 levels"):
        serializer.encode(value)
    for walk in (to_payload_value, serializer.to_avro_payload_value, step_origin):
        with pytest.raises(RecursionError, match="more than 1024 nested lists and maps"):
            walk(value)


def test_a_value_inside_itself_is_refused() -> None:
    value: list[Any] = []
    value += [value, value]
    copy = detached(value)
    assert copy[0] is copy
    with pytest.raises(ValueError, match="nesting exceeds"):
        serializer.encode(value)
    for walk in (to_payload_value, step_origin):
        with pytest.raises(RecursionError):
            walk(value)


class Size(Enum):
    LARGE = "large"


@dataclass
class Box:
    size: Size
    inside: Any


def test_a_deep_copy_keeps_objects_and_shared_parts() -> None:
    shared = {"id": 1}
    copy = detached([shared, nested(LEVELS), Box(Size.LARGE, [shared, nested(LEVELS, "lists")]), (shared,)])
    assert copy[0] == shared and copy[0] is not shared
    assert copy[2].inside[0] is copy[0] and copy[3][0] is copy[0]
    assert depth(copy[1]) == LEVELS and depth(copy[2].inside[1]) == LEVELS
    assert copy[2].size is Size.LARGE


def test_dataclasses_and_enums_become_plain_values_at_every_level() -> None:
    plain = {"size": "large", "inside": [{"size": "large", "inside": None}]}
    assert to_payload_value(Box(Size.LARGE, [Box(Size.LARGE, None)])) == plain
    assert serializer.to_avro_payload_value(Box(Size.LARGE, (Box(Size.LARGE, None),))) == plain
