"""Scoped condition waits and selection-handle delivery on Native 3.63.0 and later (sdk-python#563)."""

from __future__ import annotations

import hashlib
import json
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import CancellationScopeCancelled, CancellationScopeNotSupported, Replayer, workflow
from durable_workflow._cancellation_scope import (
    CAPABILITY_V1,
    CAPABILITY_V1_WAITS,
    DEFAULT_DELIVERY_CALL_KINDS,
    offline_capability,
    read_capability,
)
from durable_workflow._cancellation_scope_history import (
    CommittedCancellationScopeHistory,
    _group_path,
    _hash,
    assert_wait_receipts,
    frozen_wait_members,
)
from durable_workflow._cooperative_cancellation import CancellationDelivery
from durable_workflow.client import Client
from durable_workflow.errors import NonDeterministicReplayError
from durable_workflow.workflow import LocalActivityExecutionAborted
from tests.integration.test_cancellation_scope_waits import WAITS, ScopeWaitsWorkflow
from tests.test_cancellation_scope_native import ADVERTISED, opening, started

FIXTURES = Path(__file__).parent / "fixtures" / "replay_regressions"
CASES = ("direct", "handle", "timer", "resolved", "kept", "nested", "run")


def native_3_63(**change: Any) -> dict[str, Any]:
    block = {
        **deepcopy(ADVERTISED),
        "member_kinds": ["activity", "timer", "child_workflow", "local_activity", "signal_wait", "condition_wait"],
        "refused_member_kinds": [],
        "delivery_call_kinds": [
            "activity", "local_activity", "timer", "condition", "signal", "child", "parallel", "selection_handle",
        ],
        **change,
    }
    return {"cancellation_scopes": block, "supported_workflow_task_commands": ["request_scope_cancellation"]}


def export(case: str) -> dict[str, Any]:
    return json.loads((FIXTURES / f"cancellation-scope-wait-native-{case}.json").read_text())  # type: ignore[no-any-return]


def replay(value: dict[str, Any], cls: type = ScopeWaitsWorkflow) -> workflow.ReplayOutcome:
    run = value["workflow"]
    return Replayer(workflows=[cls]).replay(
        deepcopy(value["history"]), run["input"], workflow_type=WAITS, workflow_id=run["workflow_id"],
        run_id=run["run_id"], payload_codec="avro", cancellation_scopes=True,
    )


def events(value: dict[str, Any], kind: str) -> list[dict[str, Any]]:
    return [event for event in value["history"] if event["event_type"] == kind]


def committed(value: dict[str, Any]) -> CommittedCancellationScopeHistory:
    return CommittedCancellationScopeHistory.read(
        value["history"], value["workflow"]["run_id"], value["workflow"]["workflow_id"],
    )


# Discovery


def test_native_3_63_lists_waits_and_selection_handles() -> None:
    capability = read_capability(native_3_63())
    assert capability == CAPABILITY_V1_WAITS
    assert {"signal_wait", "condition_wait"} <= capability.member_kinds
    assert "selection_handle" in capability.delivery_call_kinds


def test_a_capability_without_delivery_call_kinds_delivers_at_every_kind_but_a_selection_handle() -> None:
    older = read_capability(native_3_63(delivery_call_kinds=None) | {})
    assert older is None
    block = native_3_63()
    del block["cancellation_scopes"]["delivery_call_kinds"]
    capability = read_capability(block)
    assert capability is not None
    assert capability.delivery_call_kinds == DEFAULT_DELIVERY_CALL_KINDS
    assert "selection_handle" not in capability.delivery_call_kinds
    assert CAPABILITY_V1.delivery_call_kinds == DEFAULT_DELIVERY_CALL_KINDS
    for malformed in ([], "selection_handle", [""], [1]):
        assert read_capability(native_3_63(delivery_call_kinds=malformed)) is None, malformed


# Authoring


class ScopedWait:
    def __init__(self) -> None:
        self.ready = False

    def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
        def body():  # type: ignore[no-untyped-def]
            try:
                return (yield ctx.wait_condition(lambda: self.ready, key="ready", timeout=60))
            except CancellationScopeNotSupported as error:
                return error.reason
        return (yield from ctx.cancellation_scope(body))


def author(cls: type, history: list[dict[str, Any]], capability: Any) -> workflow.ReplayOutcome:
    return workflow.replay(
        cls, history, [], run_id="run-one", payload_codec="avro", allow_cancellation_scope_authoring=True,
        allow_cancellation_scope_delivery=True, cancellation_scope_capability=capability,
    )


def test_a_scoped_condition_wait_joins_its_scope_when_the_server_lists_condition_wait() -> None:
    outcome = author(ScopedWait, [started(), opening()], CAPABILITY_V1_WAITS)
    wire = workflow.commands_to_server_commands(outcome.commands, "queue", size_warning=None)
    assert [command["type"] for command in wire] == ["open_condition_wait"]
    assert wire[0]["cancellation_scope_id"] == "scope-one"
    assert wire[0]["timeout_seconds"] == 60
    # A scoped wait never asks for the task-start resolution clock, which
    # Native refuses for it.
    assert "resolution_clock_policy" not in wire[0]


def test_a_scoped_condition_wait_is_still_refused_without_condition_wait() -> None:
    outcome = author(ScopedWait, [started(), opening()], CAPABILITY_V1)
    assert outcome.commands == [workflow.CompleteWorkflow(result="cancellation_scope_member_not_supported")]


def test_a_refusal_recorded_on_an_older_server_still_replays() -> None:
    class Refused:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            def body():  # type: ignore[no-untyped-def]
                try:
                    yield ctx.wait_condition(lambda: False, key="never")
                except CancellationScopeNotSupported:  # recorded on an older Server
                    self.refused = True
                yield ctx.start_timer(5)
                return "after refusal"
            return (yield from ctx.cancellation_scope(body))

    timer = {"id": "event-3", "sequence": 3, "namespace": "tenant", "event_type": "TimerScheduled",
             "payload": {"sequence": 2, "delay_seconds": 5, "timer_id": "timer-one",
                         "cancellation_scope_id": "scope-one"}}
    # History goes on past the wait with nothing at its sequence: it was refused.
    recorded = author(Refused, [started(), opening(), timer], CAPABILITY_V1_WAITS)
    assert [type(command).__name__ for command in recorded.commands] == []
    # At the frontier the same call opens the wait.
    fresh = author(Refused, [started(), opening()], CAPABILITY_V1_WAITS)
    wire = workflow.commands_to_server_commands(fresh.commands, "queue", size_warning=None)
    assert [command["type"] for command in wire] == ["open_condition_wait"]


def test_offline_replay_lists_waits_only_for_a_history_that_records_them() -> None:
    assert offline_capability([started(), opening()]) == CAPABILITY_V1
    for case in CASES:
        assert offline_capability(export(case)["history"]) == CAPABILITY_V1_WAITS, case


# Native 3.63.2 exports


@pytest.mark.parametrize("case", CASES)
def test_native_exports_replay_to_their_recorded_decision(case: str) -> None:
    value = export(case)
    outcome = replay(value)
    expected = value["expected"]["command_sequence"]
    assert [type(command).__name__ for command in outcome.commands] == [doc["command_type"] for doc in expected]
    if expected[0]["type"] == "complete_workflow":
        assert outcome.commands[0].result == expected[0]["result"]


@pytest.mark.parametrize("case", CASES)
def test_wait_members_are_recomputed_from_history_with_their_descriptor_hash(case: str) -> None:
    value = export(case)
    preparation = events(value, "CancellationScopeDeliveryPrepared")[0]
    frozen = frozen_wait_members(preparation["payload"])
    assert [member["kind"] for _, member in frozen] == ["condition"]
    (scope_id, member), = frozen
    members = [member]
    # The nested case freezes the wait as its inner scope's member.
    assert (scope_id == preparation["payload"]["scope_id"]) is (case != "nested")
    committed(value)  # recomputes and compares every frozen projection
    opened = next(event for event in events(value, "ConditionWaitOpened")
                  if event["payload"]["condition_wait_id"] == members[0]["wait_id"])
    timer = next(event for event in events(value, "TimerScheduled")
                 if event["payload"].get("condition_wait_id") == members[0]["wait_id"])
    payload = opened["payload"]
    facts = [
        scope_id, opened["id"], "condition", payload["sequence"],
        payload["condition_wait_id"], timer["id"], timer["payload"]["timer_id"], payload["timeout_seconds"], None,
        payload["condition_wait_occurrence_id"], payload["condition_key"],
        payload["condition_definition_fingerprint"], _group_path(payload),
    ]
    assert members[0]["descriptor_hash"] == _hash(facts)
    if not facts[-1]:
        # PHP's json_encode of ASCII facts, as Native's own test computes it.
        encoded = json.dumps(facts, separators=(",", ":")).replace("/", "\\/")
        assert members[0]["descriptor_hash"] == hashlib.sha256(encoded.encode()).hexdigest()


def test_a_changed_wait_member_is_refused() -> None:
    value = export("direct")
    member = events(value, "CancellationScopeDeliveryPrepared")[0]["payload"]["wait_members"][0]
    member["descriptor_hash"] = "0" * 64
    with pytest.raises(ValueError, match="changes its original member projection"):
        committed(value)
    with pytest.raises((ValueError, LocalActivityExecutionAborted, NonDeterministicReplayError)):
        replay(value)


def test_a_wait_in_another_scope_is_refused() -> None:
    value = export("direct")

    @workflow.defn(name=WAITS)
    class Unscoped(ScopeWaitsWorkflow):
        def run(self, ctx: workflow.WorkflowContext, case: str):  # type: ignore[no-untyped-def]
            def body(scope: workflow.CancellationScope):  # type: ignore[no-untyped-def]
                yield scope.cancel("stop waiting")
                return "no wait in the scope"

            yield from ctx.cancellation_scope(body)
            yield ctx.wait_condition(lambda: self.ready, key="ready", timeout=3600)

    with pytest.raises(NonDeterministicReplayError):
        replay(value, Unscoped)


@pytest.mark.parametrize("change", [
    {"schema": "durable-workflow.scoped-timer-cancellation/v1"},
    {"request_id": "another-request"},
    {"preparation_history_event_id": "another-preparation"},
    {"workflow_run_id": "another-run"},
    {"scope_id": "another-scope"},
])
def test_an_edited_wait_cancellation_block_is_refused(change: dict[str, Any]) -> None:
    value = export("direct")
    events(value, "ConditionWaitCancelled")[0]["payload"]["cancellation_scope"].update(change)
    with pytest.raises(ValueError, match="scope wait cancellation"):
        committed(value)


@pytest.mark.parametrize("field,replacement", [("sequence", 9), ("timer_id", "another-timer"),
                                               ("condition_wait_id", "another-wait")])
def test_a_wait_cancellation_for_another_wait_is_refused(field: str, replacement: Any) -> None:
    value = export("direct")
    events(value, "ConditionWaitCancelled")[0]["payload"][field] = replacement
    with pytest.raises(ValueError, match="scope wait cancellation"):
        committed(value)


def test_a_cancelled_wait_with_another_outcome_is_refused() -> None:
    value = export("direct")
    cancelled = events(value, "ConditionWaitCancelled")[0]
    satisfied = deepcopy(cancelled)
    satisfied.update({"id": "satisfied-after-fence", "event_type": "ConditionWaitSatisfied"})
    del satisfied["payload"]["cancellation_scope"]
    history = value["history"]
    at = history.index(cancelled) + 1
    for event in history[at:]:
        event["sequence"] += 1
    satisfied["sequence"] = cancelled["sequence"] + 1
    history.insert(at, satisfied)
    with pytest.raises(ValueError, match="also records another outcome"):
        committed(value)


def test_a_signal_received_before_the_fence_is_applied_by_a_later_task() -> None:
    value = export("kept")
    kinds = [event["event_type"] for event in value["history"]]
    assert (kinds.index("SignalReceived") < kinds.index("ScopeCancellationRequested")
            < kinds.index("ConditionWaitCancelled") < kinds.index("CancellationScopeDelivered")
            < kinds.index("SignalApplied") < kinds.index("WorkflowCompleted"))
    delivered = events(value, "CancellationScopeDelivered")[0]
    applied = events(value, "SignalApplied")[0]
    assert applied["workflow_task_id"] != delivered["workflow_task_id"]
    assert "ConditionWaitSatisfied" not in kinds
    result = replay(value).commands[0].result
    assert (result["scope"], result["after"]) == ("cancelled at handle", True)


# The deliver route's receipts


def receipts_for(value: dict[str, Any]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    preparation = events(value, "CancellationScopeDeliveryPrepared")[0]["payload"]
    member = preparation["wait_members"][0]
    cancelled = events(value, "ConditionWaitCancelled")
    outcome = cancelled[0] if cancelled else next(
        event for event in events(value, "ConditionWaitSatisfied")
        if event["payload"]["condition_wait_id"] == member["wait_id"]
    )
    return [{"kind": "condition", "wait_id": member["wait_id"], "sequence": member["sequence"],
             "cancelled": bool(cancelled), "history_event_id": outcome["id"]}], preparation


@pytest.mark.parametrize("case", ["direct", "resolved"])
def test_wait_receipts_name_each_frozen_waits_recorded_outcome(case: str) -> None:
    value = export(case)
    receipts, preparation = receipts_for(value)
    assert_wait_receipts(receipts, preparation, value["history"])
    assert receipts[0]["cancelled"] is (case == "direct")


@pytest.mark.parametrize("edit", [
    lambda receipts: receipts.clear(),
    lambda receipts: receipts.append(dict(receipts[0])),
    lambda receipts: receipts[0].update(cancelled=not receipts[0]["cancelled"]),
    lambda receipts: receipts[0].update(history_event_id="another-event"),
    lambda receipts: receipts[0].update(sequence=receipts[0]["sequence"] + 1),
    lambda receipts: receipts[0].update(wait_id="another-wait"),
    lambda receipts: receipts[0].update(kind="signal"),
    lambda receipts: receipts[0].pop("cancelled"),
])
@pytest.mark.parametrize("case", ["direct", "resolved"])
def test_a_wait_receipt_that_differs_from_history_is_refused(case: str, edit: Any) -> None:
    value = export(case)
    receipts, preparation = receipts_for(value)
    edit(receipts)
    with pytest.raises(ValueError, match="invalid_cancellation_scope_history"):
        assert_wait_receipts(receipts, preparation, value["history"])
    with pytest.raises(ValueError, match="invalid_cancellation_scope_history"):
        assert_wait_receipts(None, preparation, value["history"])


def test_no_wait_receipts_are_needed_without_frozen_waits() -> None:
    assert_wait_receipts(None, {"scope_id": "scope", "wait_members": [], "descendant_members": []}, [])
    assert_wait_receipts([], {"scope_id": "scope", "wait_members": [], "descendant_members": []}, [])


# Selection handles


def test_a_selection_handle_delivery_names_its_members_range() -> None:
    value = export("handle")
    delivery = committed(value).deliveries
    (boundary,) = [item.boundary for item in delivery.values()]
    assert (boundary.call_kind, boundary.operation_sequence, boundary.operation_sequence_span) == (
        "selection_handle", 3, 1,
    )
    assert boundary.sequence == 5


@pytest.mark.parametrize("operation,span", [(1, 1), (3, 2), (2, 2)])
def test_a_selection_handle_over_no_selection_member_is_refused(operation: int, span: int) -> None:
    value = export("handle")
    for event in events(value, "CancellationScopeDeliveryPrepared") + events(value, "CancellationScopeDelivered"):
        event["payload"].update(operation_sequence=operation, operation_sequence_span=span)
    with pytest.raises(ValueError, match="selection handle|invalid_cancellation_scope_history"):
        committed(value)


def test_a_selection_handle_over_another_member_is_nondeterministic() -> None:
    value = export("handle")
    for event in events(value, "CancellationScopeDeliveryPrepared") + events(value, "CancellationScopeDelivered"):
        event["payload"]["operation_sequence"] = 2
    committed(value)  # the child is a member of the same selection
    with pytest.raises(NonDeterministicReplayError):
        replay(value)


def boundary_arguments(boundary: CancellationDelivery) -> dict[str, Any]:
    return {"task_id": "task", "run_id": "run", "workflow_id": "workflow", "lease_owner": "owner",
            "workflow_task_attempt": 1, "scope_id": "scope", "boundary": boundary, "phase": "prepare"}


@pytest.mark.parametrize("boundary", [
    CancellationDelivery("request", 5, "selection_handle"),
    CancellationDelivery("request", 5, "timer", 1, 3, 1),
    CancellationDelivery("request", 5, "signal"),
])
async def test_scope_boundaries_carry_an_operation_range_only_at_a_selection_handle(
    boundary: CancellationDelivery, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", "1.20")
    async with Client("http://server", namespace="default") as client:
        with pytest.raises(ValueError, match="original claim, authored call"):
            await client.cancellation_scope_boundary_on_claim(**boundary_arguments(boundary))


def test_a_selection_handle_is_not_a_scope_boundary_without_delivery_call_kinds() -> None:
    value = export("handle")
    history = value["history"]
    cut = next(index for index, event in enumerate(history)
               if event["event_type"] == "CancellationScopeDeliveryPrepared")
    run = value["workflow"]
    older = read_capability({**native_3_63(), "cancellation_scopes": {
        key: item for key, item in native_3_63()["cancellation_scopes"].items() if key != "delivery_call_kinds"
    }})
    with pytest.raises(LocalActivityExecutionAborted, match="this boundary needs its scope consumer"):
        workflow.replay(
            ScopeWaitsWorkflow, deepcopy(history[:cut]), run["input"], workflow_id=run["workflow_id"],
            run_id=run["run_id"], payload_codec="avro", allow_cancellation_scope_authoring=True,
            allow_cancellation_scope_delivery=True, cancellation_scope_capability=older,
        )
    current = workflow.replay(
        ScopeWaitsWorkflow, deepcopy(history[:cut]), run["input"], workflow_id=run["workflow_id"],
        run_id=run["run_id"], payload_codec="avro", allow_cancellation_scope_authoring=True,
        allow_cancellation_scope_delivery=True, cancellation_scope_capability=CAPABILITY_V1_WAITS,
    )
    intent = current.cancellation_scope_delivery
    assert intent is not None
    assert (intent.boundary.call_kind, intent.boundary.sequence, intent.boundary.operation_sequence) == (
        "selection_handle", 5, 3,
    )


def test_awaiting_a_wait_its_scope_cancelled_elsewhere_raises_that_cancellation() -> None:
    value = export("timer")
    outcome = replay(value)
    result = outcome.commands[0].result
    assert result["timer"] == "cancelled"
    assert result["scope"] == "cancelled at handle"
    assert result["cancelled"] == result["scope_id"]
    assert events(value, "CancellationScopeDelivered")[0]["payload"]["call_kind"] == "timer"


# Receipt-ordered waits on Native 3.67.0 (sdk-python#583)

ORDERED_CASES = ("direct", "handle", "timer", "nested", "kept")


def ordered_export(case: str) -> dict[str, Any]:
    path = FIXTURES / f"cancellation-scope-wait-native-ordered-{case}.json"
    return json.loads(path.read_text())  # type: ignore[no-any-return]


def claim(value: dict[str, Any], through: int, pending: int | None) -> workflow.ReplayOutcome:
    """Replay a live claim of the export's first ``through`` events with its input snapshot."""
    run = value["workflow"]
    return workflow.replay(
        ScopeWaitsWorkflow, deepcopy(value["history"][:through]), run["input"], workflow_id=run["workflow_id"],
        run_id=run["run_id"], payload_codec="avro", allow_cancellation_scope_authoring=True,
        allow_cancellation_scope_delivery=True, cancellation_scope_capability=CAPABILITY_V1_WAITS,
        allow_ordered_condition_inputs=True, author_ordered_condition_inputs=True, pending_condition_input=(pending,),
    )


def sequence_of(value: dict[str, Any], kind: str) -> int:
    return int(events(value, kind)[0]["sequence"])


@pytest.mark.parametrize("case", ORDERED_CASES)
def test_ordered_exports_replay_offline_to_the_live_decision(case: str) -> None:
    value = ordered_export(case)
    opened = [event["payload"] for event in events(value, "ConditionWaitOpened")]
    assert all(payload["condition_wait_input_order"] == "durable_receipt_order" for payload in opened)
    assert len(events(value, "ConditionWaitCancelled")) == 1
    # The claim decides the root wait, which history has not settled.
    assert not events(value, "ConditionWaitSatisfied")
    outcome = replay(value)
    expected = value["expected"]["command_sequence"]
    assert [type(command).__name__ for command in outcome.commands] == [doc["command_type"] for doc in expected]
    decision = outcome.commands[0]
    assert decision.wait_id == opened[-1]["condition_wait_id"] == expected[0]["condition_wait_id"]
    assert (decision.satisfied, decision.receipt) == (True, expected[0].get("input_receipt_sequence"))
    assert outcome.commands[-1].result == expected[-1]["result"]
    # The live claim's snapshot named no pending input, as history shows.
    assert replay_commands(claim(value, len(value["history"]), None)) == replay_commands(outcome)


def replay_commands(outcome: workflow.ReplayOutcome) -> list[dict[str, Any]]:
    return workflow.commands_to_server_commands(outcome.commands, "queue", size_warning=None)


def test_offline_replay_of_an_unapplied_input_still_needs_the_snapshot() -> None:
    value = ordered_export("kept")
    # Before the signal's task, its receipt is pending; only the claim knew.
    through = sequence_of(value, "MessageCursorAdvanced") - 1
    run = value["workflow"]
    with pytest.raises(LocalActivityExecutionAborted, match="requires the Server input snapshot"):
        Replayer(workflows=[ScopeWaitsWorkflow]).replay(
            deepcopy(value["history"][:through]), run["input"], workflow_type=WAITS, workflow_id=run["workflow_id"],
            run_id=run["run_id"], payload_codec="avro", cancellation_scopes=True,
        )


def test_a_signal_an_ordered_wait_held_at_its_fence_is_applied_at_the_delivery() -> None:
    value = ordered_export("kept")
    received = sequence_of(value, "SignalReceived")
    assert received < sequence_of(value, "ScopeCancellationRequested")
    # The delivery task opens the root wait with the signal still pending.
    delivered = sequence_of(value, "CancellationScopeDelivered")
    opening = claim(value, delivered, received)
    assert [command["type"] for command in replay_commands(opening)] == ["open_condition_wait"]
    # The signal's own task leaves its application to Native.
    opened_through = sequence_of(value, "MessageCursorAdvanced") - 1
    assert claim(value, opened_through, received).commands == []
    # The evaluation after it applies the signal at the fence, so the root
    # wait is satisfied with no input of its own. Before sdk-python#583 the
    # signal stayed with the cancelled wait and this claim authored nothing.
    outcome = claim(value, len(value["history"]), None)
    decision, complete = replay_commands(outcome)
    assert decision == {
        "type": "resolve_condition_wait", "condition_wait_id": events(value, "ConditionWaitOpened")[-1]["payload"][
            "condition_wait_id"], "satisfied": True,
    }
    assert complete["type"] == "complete_workflow"
    result = outcome.commands[-1].result
    assert (result["scope"], result["winner"], result["after"]) == ("cancelled at handle", "child", True)


__all__ = ["CancellationScopeCancelled"]
