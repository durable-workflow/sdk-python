from __future__ import annotations

import hashlib
import json
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from itertools import permutations
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import serializer, workflow
from durable_workflow.errors import ActivityFailed, NonDeterministicReplayError, PayloadTypeMismatch, TypedValueError
from durable_workflow.replay_clock_math import canonical_milliseconds, from_canonical_milliseconds
from durable_workflow.workflow import WorkflowContext, query_state, replay
from tests.business_clock_workflows import (
    ParallelChildBusinessClockWorkflow,
    ParallelMixedBusinessClockWorkflow,
    ParallelTimerBusinessClockWorkflow,
    clock_text,
)
from tests.test_business_replay_clock import result
from tests.test_business_replay_clock_child import child_rows

START = "2026-01-01T00:00:00.000000+00:00"
FIRST = "2026-01-01T00:00:03.123100+00:00"
TIED = "2026-01-01T00:00:03.123400+00:00"
REFERENCE = Path(__file__).parent / "fixtures" / "replay_clock_carbon_reference.json"
VECTORS = json.loads(REFERENCE.read_text())["vectors"]
CANONICAL = json.loads(REFERENCE.with_name("replay_clock_canonical_v1_reference.json").read_text())


def test_retained_carbon_reference_identity_is_exact() -> None:
    assert hashlib.sha256(REFERENCE.read_bytes()).hexdigest() == (
        "09a9051249a6dc4c0e3c177d26f058b393d563cf9f42b120c48f5d86371ea38f"
    )
    reference = json.loads(REFERENCE.read_text())
    assert (reference["php"], reference["carbon"], reference["source"], reference["timestamp_source_sha256"]) == (
        "8.4.27", "3.15.1", "ce0e5636fae7d1e99856eb70cae4c719a284aa08",
        "57b2a235656f8edad7c333087a64e45491adaaf1b01ac9c40e53185b73db356d",
    )


@pytest.mark.parametrize("vector", VECTORS, ids=lambda vector: vector["input"])
def test_canonical_v1_agrees_with_these_specific_retained_php84_observations(vector: dict[str, Any]) -> None:
    time = datetime.fromisoformat(vector["input"].replace("Z", "+00:00"))
    observed = canonical_milliseconds(time)
    assert observed == vector["milliseconds"]
    reconstructed = from_canonical_milliseconds(vector["milliseconds"])
    assert reconstructed is not None
    assert reconstructed.isoformat(timespec="microseconds").replace(
        "+00:00", "Z",
    ) == vector["reconstructed"]


@pytest.mark.parametrize("sign", [-1, 1])
def test_canonical_v1_qualifies_exact_integer_times_beyond_the_prior_float_profile(sign: int) -> None:
    time = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=sign * ((1 << 53) + 1))
    assert canonical_milliseconds(time) == sign * 9007199254741


@pytest.mark.parametrize("vector", CANONICAL["vectors"], ids=lambda vector: vector["input"])
def test_canonical_v1_fixed_signed_utc_microsecond_and_reconstruction_vectors(vector: dict[str, Any]) -> None:
    time = datetime.fromisoformat(vector["input"].replace("Z", "+00:00"))
    delta = time - datetime(1970, 1, 1, tzinfo=timezone.utc)
    assert (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds == vector["utc_microseconds"]
    assert canonical_milliseconds(time) == vector["milliseconds"]
    reconstructed = from_canonical_milliseconds(vector["milliseconds"])
    expected = vector["reconstructed"]
    if expected is None:
        assert reconstructed is None
    else:
        assert reconstructed is not None
        assert reconstructed == datetime.fromisoformat(expected.replace("Z", "+00:00"))


@pytest.mark.parametrize("case", CANONICAL["groups"], ids=lambda case: case["id"])
def test_canonical_v1_authored_comparison_and_selected_failure_vectors(case: dict[str, Any]) -> None:
    value = result(history(case["times"], order=(1, 0)), ParallelProbe)
    expected = datetime.fromisoformat(case["times"][case["success_member"]].replace("Z", "+00:00"))
    assert value["clock"] == expected.isoformat(timespec="microseconds")
    failure = result(history(case["times"], failures={0, 1}, order=(1, 0)), ParallelProbe)
    assert failure["failure"] == ("group.0", "failure-0")
    time = case["failure_time"]
    assert failure["clock"] == (datetime.fromisoformat(time.replace("Z", "+00:00")).isoformat(
        timespec="microseconds",
    ) if time is not None else None)


def test_reconstruction_overflow_refuses_time_without_changing_the_selected_failure() -> None:
    rows = history(["9999-12-31T23:59:59.999500Z", FIRST], failures={0})
    value = result(rows, ParallelProbe)
    assert value["failure"] == ("group.0", "failure-0")
    assert value["clock"] is None


def group_path(base: int, size: int, index: int, *, nested: bool = False) -> list[dict[str, Any]]:
    def entry(start: int, count: int, position: int) -> dict[str, Any]:
        return {"parallel_group_id": f"parallel-activities:{start}:{count}", "parallel_group_kind": "activity",
                "parallel_group_base_sequence": start, "parallel_group_size": count, "parallel_group_index": position}

    path = [entry(base, size, index)]
    if nested and index:
        path.append(entry(base + 1, size - 1, index - 1))
    return path


def history(
    times: list[Any] | None = None, *, failures: set[int] | None = None, order: tuple[int, ...] | None = None,
    nested: bool = False,
) -> list[dict[str, Any]]:
    times = [FIRST, TIED] if times is None else times
    failures = failures or set()
    size = len(times)
    rows: list[dict[str, Any]] = [{"event_type": "WorkflowStarted", "recorded_at": START, "payload": {}}]
    terminals = []
    for index, time in enumerate(times):
        path = group_path(1, size, index, nested=nested)
        payload = {"sequence": index + 1, "activity_execution_id": f"group-execution-{index}",
                   "activity_type": f"group.{index}", **path[-1], "parallel_group_path": path}
        rows.append({"event_type": "ActivityScheduled", "recorded_at": START, "payload": deepcopy(payload)})
        if index in failures:
            payload["message"] = f"failure-{index}"
        else:
            payload["result"] = serializer.envelope(f"value-{index}")
        terminals.append({"event_type": "ActivityFailed" if index in failures else "ActivityCompleted",
                          "recorded_at": time, "payload": payload})
    rows.extend(terminals[index] for index in (order if order is not None else range(size)))
    return rows


@workflow.defn(name="tests.business-clock-parallel-probe")
class ParallelProbe:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        self.ctx = ctx
        commands = [ctx.schedule_activity(f"group.{index}", []) for index in range(self.size)]
        if self.nested:
            commands = [commands[0], commands[1:]]
        self.failure = None
        try:
            self.values = yield commands
        except ActivityFailed as error:
            self.values = None
            self.failure = (error.activity_type, str(error))
        self.time = clock_text(ctx)
        return {"values": self.values, "failure": self.failure, "clock": self.time,
                "repeated": clock_text(ctx) == self.time, "legacy": ctx.now().isoformat(timespec="microseconds")}

    size = 2
    nested = False

    @workflow.query("clock")
    def clock(self) -> str | None:
        return clock_text(self.ctx)

    @workflow.query("body-clock")
    def body_clock(self) -> str | None:
        return self.time


def timer_group_history(order: tuple[int, int] = (0, 1), times: list[str] | None = None) -> list[dict[str, Any]]:
    rows = history(times, order=order)
    for row in rows[1:]:
        sequence = row["payload"]["sequence"]
        path = [{**group_path(1, 2, sequence - 1)[0], "parallel_group_id": "parallel-timers:1:2",
                 "parallel_group_kind": "timer"}]
        row["event_type"] = "TimerScheduled" if row["event_type"] == "ActivityScheduled" else "TimerFired"
        row["payload"] = {"timer_id": f"timer-{sequence}", "sequence": sequence, "delay_seconds": sequence,
                          **path[0], "parallel_group_path": path}
    return rows


@pytest.mark.parametrize("order", [(0, 1), (1, 0)])
def test_timer_group_uses_the_first_authored_timer_on_a_canonical_tie(order: tuple[int, int]) -> None:
    rows = timer_group_history(order)
    rows.append({"event_type": "WorkflowTaskCompleted", "recorded_at": "2099-01-01T00:00:00Z", "payload": {}})
    original = deepcopy(rows)
    assert result(rows, ParallelTimerBusinessClockWorkflow) == [[None, None], FIRST, FIRST]
    assert result(rows, ParallelTimerBusinessClockWorkflow) == [[None, None], FIRST, FIRST]
    assert query_state(ParallelTimerBusinessClockWorkflow, rows, [], "body-clock", payload_codec="avro") is None
    assert rows == original


def test_timer_group_selects_the_later_timer_even_when_it_was_recorded_first() -> None:
    later = "2026-01-01T00:00:03.123500+00:00"
    rows = timer_group_history((1, 0), [FIRST, later])
    assert result(rows, ParallelTimerBusinessClockWorkflow) == [[None, None], later, later]


def test_exported_timer_history_supplies_the_same_clock_as_worker_history() -> None:
    rows = timer_group_history()
    for row in rows[1:]:
        row["timestamp"] = row.pop("recorded_at")
    assert result(rows, ParallelTimerBusinessClockWorkflow) == [[None, None], FIRST, FIRST]
    rows[-1]["recorded_at"] = "2099-01-01T00:00:00Z"
    assert result(rows, ParallelTimerBusinessClockWorkflow) == [[None, None], None, None]


@pytest.mark.parametrize("field,value", [("timer_id", "different-timer"), ("timer_kind", "unexpected"),
                                         ("reused_recorded_at", FIRST)])
def test_unproved_timer_group_keeps_its_results_without_certifying_time(field: str, value: str) -> None:
    rows = timer_group_history()
    rows[-1]["payload"][field] = value
    assert result(rows, ParallelTimerBusinessClockWorkflow) == [[None, None], None, None]


def child_group_history(
    times: list[str] | None = None, *, order: tuple[int, ...] = (1, 0),
    failures: dict[int, str] | None = None, nested: bool = False,
) -> list[dict[str, Any]]:
    times = [FIRST, TIED] if times is None else times
    rows: list[dict[str, Any]] = [{"event_type": "WorkflowStarted", "recorded_at": START, "payload": {}}]
    terminals = []
    for offset, time in enumerate(times):
        kind = (failures or {}).get(offset, "ChildRunCompleted")
        lifecycle = child_rows(offset + 1, kind, time)
        path = [
            {**entry, "parallel_group_kind": "child",
             "parallel_group_id": entry["parallel_group_id"].replace("parallel-activities:", "parallel-children:")}
            for entry in group_path(1, len(times), offset, nested=nested)
        ]
        for row in lifecycle:
            row["payload"].update(deepcopy(path[-1]), parallel_group_path=deepcopy(path))
        if kind == "ChildRunCompleted":
            lifecycle[-1]["payload"]["result"] = serializer.envelope(f"child-value-{offset}")
        rows.extend(lifecycle[:-1])
        terminals.append(lifecycle[-1])
    rows.extend(terminals[offset] for offset in order)
    return rows


@pytest.mark.parametrize("order", [(0, 1), (1, 0)])
def test_child_group_preserves_authored_ties_and_excludes_later_history(order: tuple[int, ...]) -> None:
    rows = child_group_history(order=order)
    rows.append({"event_type": "WorkflowTaskCompleted", "recorded_at": "2099-01-01T00:00:00Z", "payload": {}})
    original = deepcopy(rows)
    wanted = {"values": ["child-value-0", "child-value-1"], "failure": None, "clock": FIRST, "repeated": FIRST}
    assert result(rows, ParallelChildBusinessClockWorkflow) == wanted
    assert result(rows, ParallelChildBusinessClockWorkflow) == wanted
    assert rows == original
    for query in ("clock", "body-clock"):
        assert query_state(ParallelChildBusinessClockWorkflow, rows, [], query, payload_codec="avro") is None


def test_nested_child_group_uses_the_latest_consumed_member_from_public_history() -> None:
    class Nested(ParallelChildBusinessClockWorkflow):
        size = 3
        nested = True

    later = "2026-01-01T00:00:03.123500+00:00"
    rows = child_group_history([FIRST, TIED, later], order=(2, 1, 0), nested=True)
    for row in rows[1:]:
        row["timestamp"] = row.pop("recorded_at")
    observed = result(rows, Nested)
    assert observed == {"values": ["child-value-0", ["child-value-1", "child-value-2"]],
                        "failure": None, "clock": later, "repeated": later}
    rows[-3]["recorded_at"] = FIRST
    assert result(rows, Nested) == {**observed, "clock": None, "repeated": None}


@pytest.mark.parametrize(("terminal", "failure_kind"), [
    ("ChildRunFailed", "child_workflow"), ("ChildRunCancelled", "cancelled"), ("ChildRunTerminated", "terminated"),
])
def test_child_group_failure_keeps_its_exception_and_clock(terminal: str, failure_kind: str) -> None:
    rows = child_group_history([FIRST, "2099-01-01T00:00:00Z"], failures={0: terminal})
    clock = "2026-01-01T00:00:03.123000+00:00"
    observed = result(rows, ParallelChildBusinessClockWorkflow)
    assert observed == {"values": None, "failure": [failure_kind, "run-1", "recorded child failure"],
                        "clock": clock, "repeated": clock}


def test_child_group_keeps_legacy_failure_when_a_different_member_would_set_the_clock() -> None:
    later = "2026-01-01T00:00:03.130000+00:00"
    rows = child_group_history([later, FIRST], failures={0: "ChildRunFailed", 1: "ChildRunFailed"})
    assert result(rows, ParallelChildBusinessClockWorkflow) == {
        "values": None, "failure": ["child_workflow", "run-1", "recorded child failure"],
        "clock": None, "repeated": None,
    }


@pytest.mark.parametrize(("field", "replacement"), [
    ("child_workflow_run_id", "unexpected-run"), ("child_call_id", "unexpected-call"),
    ("child_workflow_instance_id", "unexpected-instance"), ("parallel_group_path", []),
])
def test_unproved_child_lifecycle_preserves_results_without_clock(field: str, replacement: Any) -> None:
    rows = child_group_history()
    if field == "parallel_group_path":
        rows[1]["payload"].pop("parallel_group_id")
    rows[1]["payload"][field] = replacement
    assert result(rows, ParallelChildBusinessClockWorkflow) == {
        "values": ["child-value-0", "child-value-1"], "failure": None, "clock": None, "repeated": None,
    }


def test_two_different_child_calls_can_share_the_target_run() -> None:
    rows = child_group_history()
    for row in rows[1:]:
        if row["payload"]["sequence"] == 2:
            row["payload"].update(child_workflow_instance_id="child-1", child_workflow_run_id="run-1")
    assert result(rows, ParallelChildBusinessClockWorkflow)["clock"] == FIRST


@pytest.mark.parametrize("order", [(0, 1), (1, 0)])
def test_success_uses_authored_tie_order_and_full_precision_not_arrival_or_history_max(order: tuple[int, ...]) -> None:
    rows = history(order=order)
    rows.append({"event_type": "WorkflowTaskCompleted", "recorded_at": "2099-01-01T00:00:00Z", "payload": {}})
    original = deepcopy(rows)
    expected = {"values": ["value-0", "value-1"], "failure": None, "clock": FIRST,
                "repeated": True, "legacy": START}
    assert result(rows, ParallelProbe) == expected
    assert result(rows, ParallelProbe) == expected
    assert rows == original


@pytest.mark.parametrize("times,expected", [
    ([FIRST, "2026-01-01T00:00:03.123500Z"], "2026-01-01T00:00:03.123500+00:00"),
    ([TIED, FIRST], TIED),
    (["1969-12-31T23:59:59.999500Z", "1969-12-31T23:59:59.999501Z"],
     "1969-12-31T23:59:59.999501+00:00"),
])
def test_success_uses_canonical_millisecond_comparison_without_replacing_full_precision(
    times: list[str], expected: str,
) -> None:
    assert result(history(times), ParallelProbe)["clock"] == expected


@pytest.mark.parametrize("order", [(0, 1), (1, 0)])
def test_caught_failure_ignores_successful_sibling_time_and_reconstructs_canonical_milliseconds(
    order: tuple[int, ...],
) -> None:
    value = result(history(["1969-12-31T23:59:59.999500Z", "2099-01-01T00:00:00Z"],
                           failures={0}, order=order), ParallelProbe)
    assert value == {"values": None, "failure": ("group.0", "failure-0"),
                     "clock": "1969-12-31T23:59:59.999000+00:00", "repeated": True, "legacy": START}


@pytest.mark.parametrize("times,expected", [
    ([FIRST, TIED], "2026-01-01T00:00:03.123000+00:00"),
    ([TIED, FIRST], "2026-01-01T00:00:03.123000+00:00"),
    ([FIRST, "2026-01-01T00:00:01Z"], None),
])
def test_multiple_failures_preserve_legacy_winner_and_refuse_a_different_canonical_winner(
    times: list[str], expected: str | None,
) -> None:
    value = result(history(times, failures={0, 1}, order=(1, 0)), ParallelProbe)
    assert value["failure"] == ("group.0", "failure-0")
    assert value["clock"] == expected


@pytest.mark.parametrize("order", list(permutations(range(3))))
def test_nested_all_activity_paths_follow_authored_order(order: tuple[int, ...]) -> None:
    class Nested(ParallelProbe):
        size = 3
        nested = True

    value = result(history([FIRST, TIED, "2026-01-01T00:00:02Z"], order=order, nested=True), Nested)
    assert value["values"] == ["value-0", ["value-1", "value-2"]]
    assert value["clock"] == FIRST


@pytest.mark.parametrize("bad", [None, False, 17, "", "bad", "2026-02-30T00:00:00Z", "2026-01-01T24:00:00Z",
                                 "2026-01-01T00:00:00.1234567Z"])
def test_missing_invalid_or_unproved_required_time_does_not_borrow_a_sibling(bad: Any) -> None:
    assert result(history([FIRST, bad]), ParallelProbe)["clock"] is None


def test_literal_core_time_precedence_and_actual_created_at_fallback_are_family_specific() -> None:
    rows = history()
    rows[-2]["payload"]["reused_recorded_at"] = "2099-01-01T00:00:00Z"
    rows[-2]["created_at"] = "2098-01-01T00:00:00Z"
    assert result(rows, ParallelProbe)["clock"] == FIRST
    rows[-2]["recorded_at"] = None
    rows[-2]["created_at"] = FIRST
    assert result(rows, ParallelProbe)["clock"] == FIRST
    rows[-2]["recorded_at"] = "bad"
    assert result(rows, ParallelProbe)["clock"] is None


@pytest.mark.parametrize("query", ["clock", "body-clock"])
@pytest.mark.parametrize("failed", [False, True])
def test_query_body_and_callback_cannot_borrow_the_executor_group_aggregate(query: str, failed: bool) -> None:
    rows = history(failures={0} if failed else set())
    assert result(rows, ParallelProbe)["clock"] is not None
    assert query_state(ParallelProbe, rows, [], query, payload_codec="avro") is None


@pytest.mark.parametrize("field,value", [("activity_execution_id", "foreign"), ("activity_execution_id", None),
    ("sequence", "1"), ("sequence", True), ("workflow_sequence", "1"),
    ("parallel_group_base_sequence", "1"), ("parallel_group_index", True)])
def test_unproved_opening_keeps_the_legacy_outcome_without_certifying_time(field: str, value: Any) -> None:
    rows = history()
    rows[1]["payload"][field] = value
    actual = result(rows, ParallelProbe)
    assert actual["values"] == ["value-0", "value-1"]
    assert actual["clock"] is None


def test_duplicate_numeric_claim_and_unindexed_same_execution_cannot_evade_group_qualification() -> None:
    for sequence in ("1", "not-a-counter"):
        rows = history()
        duplicate = deepcopy(rows[1])
        duplicate["payload"]["sequence"] = sequence
        rows.insert(1, duplicate)
        assert result(rows, ParallelProbe)["clock"] is None


def test_absent_lifecycle_and_duplicate_starts_preserve_values_without_proving_time() -> None:
    rows = history()
    rows.pop(1)
    assert result(rows, ParallelProbe)["clock"] is None
    rows = history()
    started = deepcopy(rows[1])
    started["event_type"] = "ActivityStarted"
    rows[2:2] = [started, deepcopy(started)]
    assert result(rows, ParallelProbe)["clock"] is None


def test_original_activity_type_mismatch_remains_a_replay_error() -> None:
    rows = history()
    for row in rows[1:]:
        if row["payload"]["sequence"] == 1:
            row["payload"]["activity_type"] = "different"
    with pytest.raises(NonDeterministicReplayError):
        result(rows, ParallelProbe)


@pytest.mark.parametrize("kind", ["ActivityFailed", "ActivityTimedOut", "ActivityCancelled"])
def test_each_persisted_failure_kind_keeps_its_exception_and_group_reconstruction(kind: str) -> None:
    rows = history(failures={0})
    rows[-2]["event_type"] = kind
    value = result(rows, ParallelProbe)
    assert value["failure"] == ("group.0", "failure-0")
    assert value["clock"] == "2026-01-01T00:00:03.123000+00:00"


def test_failed_member_needs_its_time_but_does_not_require_a_successful_sibling_time() -> None:
    value = result(history([FIRST, None], failures={0}), ParallelProbe)
    assert value["clock"] == "2026-01-01T00:00:03.123000+00:00"
    assert result(history([FIRST, None], failures={0, 1}), ParallelProbe)["clock"] is None


def test_none_result_remains_a_success_and_does_not_become_a_selected_failure() -> None:
    rows = history()
    rows[-2]["payload"]["result"] = serializer.envelope(None)
    value = result(rows, ParallelProbe)
    assert value["values"] == [None, "value-1"]
    assert value["failure"] is None
    assert value["clock"] == FIRST


@pytest.mark.parametrize("empty_path", [False, True])
def test_complete_flat_metadata_also_binds_without_a_nested_path(empty_path: bool) -> None:
    rows = history()
    for row in rows[1:]:
        if empty_path:
            row["payload"]["parallel_group_path"] = []
        else:
            row["payload"].pop("parallel_group_path")
    assert result(rows, ParallelProbe)["clock"] == FIRST


def test_unrepresented_or_conflicting_time_alias_stays_unavailable() -> None:
    rows = history()
    rows[-1]["timestamp"] = "2099-01-01T00:00:00Z"
    assert result(rows, ParallelProbe)["clock"] is None
    rows[-1]["timestamp"] = rows[-1].pop("recorded_at")
    assert result(rows, ParallelProbe)["clock"] is None  # No model-field carrier to qualify.


def test_empty_group_preserves_a_proved_boundary_and_a_later_group_can_move_backwards() -> None:
    class Multiple:
        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            yield ctx.schedule_activity("group.0", [])
            before = clock_text(ctx)
            yield []
            after_empty = clock_text(ctx)
            values = yield [ctx.schedule_activity("group.0", []), ctx.schedule_activity("group.1", [])]
            return before, after_empty, clock_text(ctx), values

    rows = history(["2026-01-01T00:00:08Z"])
    for row in rows[1:]:
        for field in _metadata_fields():
            row["payload"].pop(field)
    later = history()
    for row in later[1:]:
        row["payload"]["sequence"] += 1
        row["payload"]["activity_execution_id"] += "-later"
        path = group_path(2, 2, row["payload"]["sequence"] - 2)
        row["payload"].update(**path[-1], parallel_group_path=path)
    rows.extend(later[1:])
    assert result(rows, Multiple) == (
        "2026-01-01T00:00:08.000000+00:00", "2026-01-01T00:00:08.000000+00:00", FIRST,
        ["value-0", "value-1"],
    )


def _metadata_fields() -> tuple[str, ...]:
    return ("parallel_group_id", "parallel_group_kind", "parallel_group_base_sequence", "parallel_group_size",
            "parallel_group_index", "parallel_group_path")


def test_pending_and_unmarked_legacy_groups_do_not_receive_a_proved_clock() -> None:
    rows = history()
    rows.pop()
    pending = replay(ParallelProbe, rows, [], payload_codec="avro")
    try:
        # The open group is already scheduled; nothing is sent again.
        assert pending.commands == []
    finally:
        pending.close()
    rows = history()
    for row in rows[1:]:
        for field in _metadata_fields():
            row["payload"].pop(field)
    assert result(rows, ParallelProbe)["clock"] is None


def mixed_group_history(
    times: list[str], *, activity_failed: bool = False, child_failed: bool = False,
    order: tuple[int, ...] = (2, 1, 0),
) -> list[dict[str, Any]]:
    rows = history(times, order=order, failures={0} if activity_failed else None)
    child = child_rows(3, "ChildRunFailed" if child_failed else "ChildRunCompleted", times[2])
    mixed = [rows[0]]
    for row in rows[1:]:
        payload = row["payload"]
        group = {**payload["parallel_group_path"][0], "parallel_group_id": "parallel-calls:1:3",
                 "parallel_group_kind": "mixed"}
        payload.update(group, parallel_group_path=[group])
        if payload["sequence"] == 2:
            row["event_type"] = "TimerScheduled" if row["event_type"] == "ActivityScheduled" else "TimerFired"
            for field in ("activity_type", "activity_execution_id", "result"):
                payload.pop(field, None)
            payload.update(timer_id="group-timer", delay_seconds=1)
        if payload["sequence"] == 3:
            replacements = child[:-1] if row["event_type"] == "ActivityScheduled" else child[-1:]
            for replacement in replacements:
                replacement["payload"].pop("reused_recorded_at", None)
                replacement["payload"].update(group, parallel_group_path=[group])
            mixed.extend(replacements)
        else:
            mixed.append(row)
    return mixed


@pytest.mark.parametrize("order", [(0, 1, 2), (2, 1, 0)])
@pytest.mark.parametrize("timer_time,expected", [(TIED, FIRST), ("2026-01-01T00:00:03.123500+00:00",
                                                                  "2026-01-01T00:00:03.123500+00:00")])
def test_mixed_remote_group_uses_only_the_proved_consumed_members(
    order: tuple[int, ...], timer_time: str, expected: str,
) -> None:
    rows = mixed_group_history([FIRST, timer_time, TIED], order=order)
    rows.append({"event_type": "WorkflowTaskCompleted", "recorded_at": "2099-01-01T00:00:00Z", "payload": {}})
    original = deepcopy(rows)
    wanted = {"values": ["value-0", None, "recorded"], "failure": None, "clock": expected,
              "repeated": expected, "legacy": START}
    assert result(rows, ParallelMixedBusinessClockWorkflow) == wanted
    assert result(rows, ParallelMixedBusinessClockWorkflow) == wanted
    assert rows == original
    for query in ("body-clock", "clock"):
        assert query_state(ParallelMixedBusinessClockWorkflow, rows, [], query, payload_codec="avro") is None


def test_unproved_mixed_timer_keeps_the_result_without_certifying_time() -> None:
    rows = mixed_group_history([FIRST, TIED, TIED])
    timer = next(row for row in rows if row["event_type"] == "TimerFired")
    timer["payload"]["timer_kind"] = "durable_timer"
    actual = result(rows, ParallelMixedBusinessClockWorkflow)
    assert actual["values"] == ["value-0", None, "recorded"]
    assert actual["clock"] is None


def test_mixed_group_clock_survives_the_native_public_history_projection() -> None:
    rows = mixed_group_history([FIRST, TIED, TIED])
    expected = result(rows, ParallelMixedBusinessClockWorkflow)
    assert expected["clock"] == FIRST
    for sequence, row in enumerate(rows[1:], start=2):
        row["sequence"] = sequence
        row["principal"] = None
        row["timestamp"] = row.pop("recorded_at")
    assert result(rows, ParallelMixedBusinessClockWorkflow) == expected

    activity = next(row for row in rows if row["event_type"] == "ActivityCompleted")
    activity.pop("principal")
    assert result(rows, ParallelMixedBusinessClockWorkflow)["clock"] is None
    activity["principal"] = None
    activity["recorded_at"] = TIED
    assert result(rows, ParallelMixedBusinessClockWorkflow)["clock"] is None


def test_mixed_group_retains_the_executors_selected_failure() -> None:
    earlier_child = "2026-01-01T00:00:02.500400+00:00"
    rows = mixed_group_history([FIRST, TIED, earlier_child], child_failed=True)
    actual = result(rows, ParallelMixedBusinessClockWorkflow)
    assert actual["failure"] == ["run-3", "recorded child failure"]
    assert actual["clock"] == "2026-01-01T00:00:02.500000+00:00"

    rows = mixed_group_history([FIRST, TIED, earlier_child], activity_failed=True, child_failed=True)
    actual = result(rows, ParallelMixedBusinessClockWorkflow)
    assert actual["failure"] == ["group.0", "failure-0"]
    assert actual["clock"] is None


def test_recorded_local_group_remains_explicitly_unqualified() -> None:
    class Local:
        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            values = yield [ctx.local_activity("prepared.first", []), ctx.local_activity("prepared.second", [])]
            return values, clock_text(ctx)

    fixture = json.loads((REFERENCE.parent / "replay_regressions/prepared-local-group-cold-results.json").read_text())
    assert result(fixture["history"], Local) == (["fast-value", "fast-value"], None)


def test_typed_adapter_failure_faults_the_task_before_any_group_clock_is_claimed() -> None:
    class Typed:
        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            try:
                yield [ctx.schedule_activity("group.0", [], result_type=int), ctx.schedule_activity("group.1", [])]
            except TypedValueError:
                raise AssertionError("a result-binding mismatch reached workflow code") from None
            raise AssertionError("the mismatched result was delivered")

    # sdk-python#421: the workflow task faults; workflow code never observes the group.
    with pytest.raises(PayloadTypeMismatch):
        result(history(), Typed)


def test_a_later_independent_scalar_boundary_recovers_query_authority_after_a_group() -> None:
    class Later(ParallelProbe):
        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            self.ctx = ctx
            yield [ctx.schedule_activity("group.0", []), ctx.schedule_activity("group.1", [])]
            group_time = clock_text(ctx)
            yield ctx.schedule_activity("after", [])
            self.time = clock_text(ctx)
            return group_time, self.time

    rows = history()
    later = {"sequence": 3, "activity_execution_id": "after-group", "activity_type": "after"}
    rows.extend([
        {"event_type": "ActivityScheduled", "payload": dict(later)},
        {"event_type": "ActivityCompleted", "recorded_at": "2026-01-01T00:00:02Z",
         "payload": {**later, "result": serializer.envelope("after")}},
    ])
    assert result(rows, Later) == (FIRST, "2026-01-01T00:00:02.000000+00:00")
    assert query_state(Later, rows, [], "clock", payload_codec="avro") == "2026-01-01T00:00:02.000000+00:00"


def test_optional_started_events_do_not_contribute_their_times() -> None:
    rows = history()
    starts = []
    for row in rows[1:3]:
        started = deepcopy(row)
        started.update(event_type="ActivityStarted", recorded_at="2098-01-01T00:00:00Z")
        starts.append(started)
    rows[3:3] = starts
    assert result(rows, ParallelProbe)["clock"] == FIRST


@pytest.mark.parametrize("field,value", [("parallel_group_mode", "unknown"),
    ("selection_member_key", "other"), ("parallel_group_base_sequence", "1")])
def test_unqualified_mode_selection_alias_and_raw_path_counter_cannot_be_overwritten_by_a_later_valid_row(
    field: str, value: Any,
) -> None:
    rows = history()
    if field == "parallel_group_base_sequence":
        rows[1]["payload"]["parallel_group_path"][0][field] = value
    else:
        rows[1]["payload"][field] = value
    observed = result(rows, ParallelProbe)
    assert observed["values"] == ["value-0", "value-1"]
    assert observed["clock"] is None
