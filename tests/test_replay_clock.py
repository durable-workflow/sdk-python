from __future__ import annotations

import json
from copy import deepcopy
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest

from durable_workflow import serializer, workflow
from durable_workflow.errors import NonDeterministicReplayError, WorkflowCancelled
from durable_workflow.workflow import CompleteWorkflow, WaitCondition, WorkflowContext, query_state, replay
from tests.redrive_fixture_registry import VALID_SUCCESSORS


@workflow.defn(name="tests.replay.persisted-clock")
class PersistedClockWorkflow:
    def run(self, ctx: WorkflowContext) -> str:
        return ctx.now().isoformat(timespec="microseconds")


@workflow.defn(name="tests.replay.persisted-uuid7")
class PersistedUUID7Workflow:
    def run(self, ctx: WorkflowContext) -> str:
        return str(ctx.uuid7())


@workflow.defn(name="tests.replay.marker-clock")
class MarkerClockWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        before = ctx.now().isoformat(timespec="microseconds")
        version = yield ctx.get_version("clock-case", 0, 7)
        after = ctx.now().isoformat(timespec="microseconds")
        return [before, version, after, str(ctx.uuid7())]


def result(workflow_cls: type, history: list[dict[str, Any]]) -> Any:
    outcome = replay(workflow_cls, history, [], run_id="original-clock-run", payload_codec="avro")
    assert len(outcome.commands) == 1
    command = outcome.commands[0]
    assert isinstance(command, CompleteWorkflow)
    return command.result


@pytest.mark.parametrize("time_field", ["recorded_at", "timestamp"])
def test_recorded_start_time_survives_repeated_cold_reads_and_later_marker(time_field: str) -> None:
    history = [
        {"event_type": "WorkflowStarted", time_field: "2026-06-01T12:00:00.123456Z", "payload": {}},
        {"event_type": "VersionMarkerRecorded", time_field: "2026-06-01T12:00:03.987654Z",
         "payload": {"sequence": 1, "change_id": "clock-case", "version": 7,
                     "min_supported": 0, "max_supported": 7}},
    ]
    original = deepcopy(history)
    first = result(MarkerClockWorkflow, history)
    second = result(MarkerClockWorkflow, history)
    assert first == second
    assert first[:3] == ["2026-06-01T12:00:00.123456+00:00", 7, "2026-06-01T12:00:00.123456+00:00"]
    assert UUID(first[3]).int >> 80 == int(datetime.fromisoformat(first[0]).timestamp() * 1000)
    assert history == original


def test_explicit_payload_time_retains_precedence() -> None:
    history = [{"event_type": "WorkflowStarted", "recorded_at": "2026-06-01T12:00:00.123456Z",
                "timestamp": "2026-06-01T12:03:00.000000Z",
                "payload": {"timestamp": "2026-06-01T14:01:02.654321+02:00"}}]
    assert result(PersistedClockWorkflow, history) == "2026-06-01T14:01:02.654321+02:00"


def test_recorded_at_retains_precedence_over_paginated_timestamp() -> None:
    history = [{"event_type": "WorkflowStarted", "recorded_at": "2026-06-01T12:00:00.123456Z",
                "timestamp": "2026-06-01T12:03:00.000000Z", "payload": {}}]
    assert result(PersistedClockWorkflow, history) == "2026-06-01T12:00:00.123456+00:00"


@pytest.mark.parametrize("invalid", [None, False, 123, "", "not-a-time", "2026-06-01T12:00:00"])
@pytest.mark.parametrize("source", ["recorded_at", "timestamp", "payload.timestamp"])
@pytest.mark.parametrize("workflow_cls", [PersistedClockWorkflow, PersistedUUID7Workflow])
def test_clock_helpers_refuse_invalid_time_without_fallback(
    invalid: Any, source: str, workflow_cls: type,
) -> None:
    event: dict[str, Any] = {"event_type": "WorkflowStarted", "payload": {},
                            "timestamp": "2026-06-01T12:03:00.000000Z"}
    if source == "payload.timestamp":
        event["recorded_at"] = "2026-06-01T12:00:00.123456Z"
        event["payload"]["timestamp"] = invalid
    else:
        event[source] = invalid
    with pytest.raises(NonDeterministicReplayError, match="Workflow replay clock unavailable"):
        result(workflow_cls, [event])


@pytest.mark.parametrize("history", [
    [{"event_type": "WorkflowStarted", "payload": {}}],
    [{"event_type": "SignalReceived", "payload": {"signal_name": "unhandled"}}],
])
def test_missing_replay_time_is_explicit(history: list[dict[str, Any]]) -> None:
    with pytest.raises(NonDeterministicReplayError, match="Workflow replay clock unavailable"):
        result(PersistedClockWorkflow, history)


def test_empty_local_authoring_remains_available() -> None:
    assert datetime.fromisoformat(result(PersistedClockWorkflow, [])).tzinfo is not None
    assert UUID(result(PersistedUUID7Workflow, [])).version == 7


@workflow.defn(name="tests.replay.redrive-clock")
class RedriveClockWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        before = ctx.now().isoformat(timespec="microseconds")
        token = str(ctx.uuid7())
        recorded = yield ctx.schedule_activity("tests.first", [before])
        return [before, token, recorded]


def redriven_history(**start_payload: Any) -> list[dict[str, Any]]:
    return [
        {"event_type": "WorkflowStarted", "recorded_at": "2026-06-01T10:05:00.000000Z", "payload": start_payload},
        {"event_type": "ActivityCompleted", "recorded_at": "2026-06-01T10:05:00.500000Z",
         "payload": {"sequence": 1, "activity_type": "tests.first",
                     "result": serializer.encode("recorded", codec="avro"), "payload_codec": "avro",
                     "reused_from_run_id": "failed-run",
                     "reused_recorded_at": "2026-06-01T10:00:01.000000Z"}},
    ]


def test_redriven_run_replays_from_the_failed_run_start_time() -> None:
    history = redriven_history(recovery_kind="redrive", replayed_started_at="2026-06-01T10:00:00.000000Z")
    before, token, recorded = result(RedriveClockWorkflow, history)
    assert before == "2026-06-01T10:00:00.000000+00:00"
    assert UUID(token).int >> 80 == int(datetime.fromisoformat(before).timestamp() * 1000)
    assert recorded == "recorded"


def test_replayed_start_time_requires_a_redrive_start() -> None:
    history = redriven_history(replayed_started_at="2026-06-01T10:00:00.000000Z")
    assert result(RedriveClockWorkflow, history)[0] == "2026-06-01T10:05:00.000000+00:00"


@pytest.mark.parametrize("invalid", [None, 123, "", "not-a-time", "2026-06-01T10:00:00"])
def test_invalid_replayed_start_time_is_refused_without_fallback(invalid: Any) -> None:
    history = redriven_history(recovery_kind="redrive", replayed_started_at=invalid)
    with pytest.raises(NonDeterministicReplayError, match="replayed_started_at"):
        replay(RedriveClockWorkflow, history, [], run_id="redriven-run", payload_codec="avro")


# Core 2.19 lets redrive reuse memo and search-attribute upserts (workflow#1001)
# and an applied signal wait (workflow#1002). Core replays now() after them at
# payload.reused_recorded_at. This SDK's now() is the persisted start time, so
# none of these five events is a clock source: on a redriven run now() is the
# failed run's start (WorkflowStarted.replayed_started_at), whatever time the
# reused events carry.
REDRIVE_FIXTURES = Path(__file__).parent / "fixtures" / "replay_regressions"
REDRIVE_SOURCE_RUN = "01JBREDRIVESOURCERUN000000"
REDRIVE_REPLAYED_START = "2026-11-03T00:00:00+00:00"


@workflow.defn(name="tests.replay.redrive-visibility")
class RedriveVisibilityWorkflow:
    """Python counterpart of Core's TestRedriveVisibilityWorkflow."""

    stage = "greeting"

    def __init__(self) -> None:
        self.times: dict[str, str] = {}

    def run(self, ctx: WorkflowContext, name: str):  # type: ignore[no-untyped-def]
        yield ctx.upsert_memo({"stage": "greeting", "customer": name})
        self.times["after_memo"] = ctx.now().isoformat()
        yield ctx.upsert_search_attributes({"Stage": self.stage})
        self.times["after_search_attributes"] = ctx.now().isoformat()
        greeting = yield ctx.schedule_activity("tests.redrive.first", [name])
        return (yield ctx.schedule_activity("tests.redrive.second", [greeting]))

    @workflow.query("replay_times")
    def replay_times(self) -> dict[str, str]:
        return self.times


@workflow.defn(name="tests.replay.redrive-signal")
class RedriveSignalWorkflow:
    """Python counterpart of Core's TestRedriveSignalWorkflow.

    The SDK has no signal-wait primitive; a handler plus a condition waits for
    the signal. SignalWaitOpened and SignalApplied are preserved, not replayed.
    """

    applied: list[Any] = []

    def __init__(self) -> None:
        self.approved_by: Any = None
        self.time_after_signal: str | None = None

    @workflow.signal("approve")
    def approve(self, approved_by: Any) -> None:
        type(self).applied.append(approved_by)
        self.approved_by = approved_by

    def run(self, ctx: WorkflowContext, name: str):  # type: ignore[no-untyped-def]
        yield ctx.wait_condition(lambda: self.approved_by is not None, key="approve")
        self.time_after_signal = ctx.now().isoformat()
        greeting = yield ctx.schedule_activity("tests.redrive.first", [name])
        return (yield ctx.schedule_activity("tests.redrive.second", [greeting]))

    @workflow.query("replay_state")
    def replay_state(self) -> dict[str, Any]:
        return {"approved_by": self.approved_by, "time_after_signal": self.time_after_signal}


@workflow.defn(name="tests.replay.redrive-visibility-changed-stage")
class RedriveChangedStageWorkflow(RedriveVisibilityWorkflow):
    """The visibility workflow after a deploy changed its search attribute."""

    stage = "approval"


@workflow.defn(name="tests.replay.redrive-visibility-cleanup")
class RedriveVisibilityCleanupWorkflow(RedriveVisibilityWorkflow):
    """Observes the cancellation budget when a cancel reaches the first activity."""

    def run(self, ctx: WorkflowContext, name: str):  # type: ignore[no-untyped-def]
        try:
            return (yield from super().run(ctx, name))
        except WorkflowCancelled as error:
            assert error.context is not None
            return {**self.times, "remaining": error.context.remaining()}


@workflow.defn(name="tests.replay.redrive-signal-cleanup")
class RedriveSignalCleanupWorkflow(RedriveSignalWorkflow):
    """Observes the cancellation budget if a cancel reaches the first activity."""

    def run(self, ctx: WorkflowContext, name: str):  # type: ignore[no-untyped-def]
        try:
            return (yield from super().run(ctx, name))
        except WorkflowCancelled as error:
            assert error.context is not None
            return {"approved_by": self.approved_by, "remaining": error.context.remaining()}


REUSED_UPSERT_EVENTS = ("MemoUpserted", "SearchAttributesUpserted")
REUSED_SIGNAL_EVENTS = ("SignalWaitOpened", "SignalReceived", "SignalApplied")


def redrive_fixture(name: str) -> dict[str, Any]:
    fixture = json.loads((REDRIVE_FIXTURES / f"{name}.json").read_text(encoding="utf-8"))
    assert isinstance(fixture, dict)
    return fixture


def redriven(name: str) -> list[dict[str, Any]]:
    history = redrive_fixture(name)["history"]
    assert isinstance(history, list)
    return history


def only_event(history: list[dict[str, Any]], event_type: str) -> dict[str, Any]:
    matches = [event for event in history if event["event_type"] == event_type]
    assert len(matches) == 1, event_type
    return matches[0]


def replay_redriven(workflow_cls: type, history: list[dict[str, Any]]) -> list[Any]:
    outcome = replay(workflow_cls, history, ["Taylor"], run_id="redriven-run", payload_codec="avro")
    return list(outcome.commands)


def visibility_times(history: list[dict[str, Any]]) -> dict[str, str]:
    times = query_state(RedriveVisibilityWorkflow, history, ["Taylor"], "replay_times",
                        run_id="redriven-run", payload_codec="avro")
    assert isinstance(times, dict)
    return times


def signal_state(history: list[dict[str, Any]]) -> dict[str, Any]:
    state = query_state(RedriveSignalWorkflow, history, ["Taylor"], "replay_state",
                        run_id="redriven-run", payload_codec="avro")
    assert isinstance(state, dict)
    return state


@pytest.mark.parametrize(("fixture", "event_types", "declared"), [
    ("redrive-reused-upserts-clock", REUSED_UPSERT_EVENTS,
     lambda fixture: [step["event_type"] for step in fixture["redrive_reused_upserts"]["reused_steps"]]),
    ("redrive-reused-signal-wait-clock", REUSED_SIGNAL_EVENTS,
     lambda fixture: fixture["redrive_reused_signal_wait"]["reused_events"]),
])
def test_redrive_fixture_carries_reuse_provenance_on_each_named_event(
    fixture: str, event_types: tuple[str, ...], declared: Any,
) -> None:
    document = redrive_fixture(fixture)
    history = document["history"]
    assert declared(document) == list(event_types)
    started = only_event(history, "WorkflowStarted")["payload"]
    assert started["recovery_kind"] == "redrive"
    assert started["replayed_started_at"] == REDRIVE_REPLAYED_START
    for event_type in event_types:
        event = only_event(history, event_type)
        payload = event["payload"]
        assert payload["reused_from_run_id"] == REDRIVE_SOURCE_RUN, event_type
        assert payload["reused_recorded_at"] == "2026-11-03T00:00:00+00:00", event_type
        # Redrive recorded the event again at 00:05; the source run recorded it at 00:00.
        assert event["recorded_at"] == "2026-11-03T00:05:00+00:00", event_type


def test_redriven_upserts_replay_at_the_failed_run_start_without_reupserting() -> None:
    history = redriven("redrive-reused-upserts-clock")
    assert visibility_times(history) == {
        "after_memo": REDRIVE_REPLAYED_START,
        "after_search_attributes": REDRIVE_REPLAYED_START,
    }
    # Only the step after the reused upserts is new; neither upsert is issued again.
    commands = replay_redriven(RedriveVisibilityWorkflow, history)
    assert [(type(command).__name__, getattr(command, "activity_type", None)) for command in commands] == [
        ("ScheduleActivity", "tests.redrive.first"),
    ]
    assert commands[0].arguments == ["Taylor"]
    memo = only_event(history, "MemoUpserted")["payload"]
    assert serializer.decode_envelope(memo["entries"]) == {"customer": "Taylor", "stage": "greeting"}
    assert serializer.decode_envelope(memo["merged"]) == {"customer": "Taylor", "stage": "greeting"}
    attributes = only_event(history, "SearchAttributesUpserted")["payload"]
    assert attributes["attributes"] == attributes["merged"] == {"Stage": "greeting"}


def test_redriven_memo_value_cannot_change_on_replay() -> None:
    history = deepcopy(redriven("redrive-reused-upserts-clock"))

    @workflow.defn(name="tests.replay.redrive-visibility-changed")
    class ChangedMemo(RedriveVisibilityWorkflow):
        def run(self, ctx: WorkflowContext, name: str):  # type: ignore[no-untyped-def]
            return (yield from super().run(ctx, "Someone else"))

    with pytest.raises(NonDeterministicReplayError, match="memo entries differ"):
        replay_redriven(ChangedMemo, history)


def test_redriven_signal_wait_replays_at_the_failed_run_start_and_applies_once() -> None:
    history = redriven("redrive-reused-signal-wait-clock")
    RedriveSignalWorkflow.applied = []
    assert signal_state(history) == {"approved_by": "Grace", "time_after_signal": REDRIVE_REPLAYED_START}
    assert RedriveSignalWorkflow.applied == ["Grace"]
    RedriveSignalWorkflow.applied = []
    commands = replay_redriven(RedriveSignalWorkflow, history)
    assert RedriveSignalWorkflow.applied == ["Grace"]
    assert [(type(command).__name__, getattr(command, "activity_type", None)) for command in commands] == [
        ("ScheduleActivity", "tests.redrive.first"),
    ]
    assert commands[0].arguments == ["Taylor"]
    applied = only_event(history, "SignalApplied")["payload"]
    assert serializer.decode(applied["value"], codec="avro") == "Grace"
    received = only_event(history, "SignalReceived")["payload"]
    assert serializer.decode(received["arguments"], codec="avro") == ["Grace"]


def test_a_cold_worker_replays_reused_signal_wait_events_without_reopening_the_wait() -> None:
    # #235 scope: the SDK cannot author a Core signal wait, so these reused
    # events replay for history validity only. A cold replay applies the
    # recorded signal once and opens no wait again. This does not qualify
    # Python workers for Core signal waits: the counterpart's next call is
    # numbered from 1, while Core's wait occupies step 1.
    history = redriven("redrive-reused-signal-wait-clock")
    for _ in range(2):
        RedriveSignalWorkflow.applied = []
        commands = replay_redriven(RedriveSignalWorkflow, history)
        assert not any(isinstance(command, WaitCondition) for command in commands)
        assert RedriveSignalWorkflow.applied == ["Grace"]
    # Control: without the recorded signal the same replay opens the wait.
    unsignalled = [deepcopy(event) for event in history
                   if event["event_type"] not in ("SignalReceived", "SignalApplied")]
    for number, event in enumerate(unsignalled, start=1):
        event["sequence"] = number
    RedriveSignalWorkflow.applied = []
    assert [type(command) for command in replay_redriven(RedriveSignalWorkflow, unsignalled)] == [WaitCondition]
    assert RedriveSignalWorkflow.applied == []


def _retimed(history: list[dict[str, Any]], event_type: str, mode: str) -> list[dict[str, Any]]:
    changed = deepcopy(history)
    event = only_event(changed, event_type)
    if mode == "recorded_at":
        event["recorded_at"] = "2026-11-03T09:09:09+00:00"
    elif mode == "reused_recorded_at":
        event["payload"]["reused_recorded_at"] = "2026-11-02T22:22:22+00:00"
    else:
        del event["payload"]["reused_recorded_at"]
        del event["payload"]["reused_from_run_id"]
    return changed


@pytest.mark.parametrize("mode", ["recorded_at", "reused_recorded_at", "without_reuse_keys"])
@pytest.mark.parametrize("event_type", REUSED_UPSERT_EVENTS)
def test_reused_upsert_time_is_not_a_replay_clock_source(event_type: str, mode: str) -> None:
    history = _retimed(redriven("redrive-reused-upserts-clock"), event_type, mode)
    assert visibility_times(history) == {
        "after_memo": REDRIVE_REPLAYED_START,
        "after_search_attributes": REDRIVE_REPLAYED_START,
    }
    assert replay_redriven(RedriveVisibilityWorkflow, history) == replay_redriven(
        RedriveVisibilityWorkflow, redriven("redrive-reused-upserts-clock"),
    )


@pytest.mark.parametrize("mode", ["recorded_at", "reused_recorded_at", "without_reuse_keys"])
@pytest.mark.parametrize("event_type", REUSED_SIGNAL_EVENTS)
def test_reused_signal_wait_time_is_not_a_replay_clock_source(event_type: str, mode: str) -> None:
    history = _retimed(redriven("redrive-reused-signal-wait-clock"), event_type, mode)
    assert signal_state(history) == {"approved_by": "Grace", "time_after_signal": REDRIVE_REPLAYED_START}
    assert replay_redriven(RedriveSignalWorkflow, history) == replay_redriven(
        RedriveSignalWorkflow, redriven("redrive-reused-signal-wait-clock"),
    )


# Cancellation controls. Redrive writes WorkflowStarted with the reused prefix
# in one write, so a cancellation is requested and delivered only after the
# prefix, at later times. The cancellation clock starts at the delivery and
# only moves on results consumed after it, so a reused event's time cannot be
# observed through remaining() in such a history. These controls prove that
# retiming each reused event changes neither remaining() nor the commands.
def _retime_both(history: list[dict[str, Any]], event_type: str) -> list[dict[str, Any]]:
    changed = deepcopy(history)
    event = only_event(changed, event_type)
    event["recorded_at"] = "2026-11-03T00:05:01+00:00"
    event["payload"]["reused_recorded_at"] = "2026-11-02T23:59:30+00:00"
    return changed


def replay_cleanup(workflow_cls: type, history: list[dict[str, Any]], fixture: dict[str, Any]) -> list[Any]:
    outcome = replay(workflow_cls, history, ["Taylor"], run_id=fixture["workflow"]["run_id"],
                     workflow_id=fixture["workflow"]["workflow_id"], payload_codec="avro")
    return list(outcome.commands)


def test_reused_upserts_do_not_move_the_cancellation_budget() -> None:
    fixture = redrive_fixture("redrive-successor-reused-upserts-cancellation-clock")
    history = fixture["history"]
    kinds = [event["event_type"] for event in history]
    assert kinds.index("CooperativeCancellationRequested") > max(kinds.index(kind) for kind in REUSED_UPSERT_EVENTS)
    expected = [CompleteWorkflow({"after_memo": REDRIVE_REPLAYED_START,
                                  "after_search_attributes": REDRIVE_REPLAYED_START, "remaining": 26.0})]
    assert replay_cleanup(RedriveVisibilityCleanupWorkflow, history, fixture) == expected
    for event_type in REUSED_UPSERT_EVENTS:
        retimed = _retime_both(history, event_type)
        assert replay_cleanup(RedriveVisibilityCleanupWorkflow, retimed, fixture) == expected, event_type


def _signal_successor_with_cancellation() -> tuple[list[dict[str, Any]], dict[str, Any]]:
    upserts = redrive_fixture("redrive-successor-reused-upserts-cancellation-clock")
    # The same post-prefix request and delivery, bound to the signal workflow.
    instance = upserts["workflow"]["workflow_id"]
    tail = json.loads(json.dumps(upserts["history"][-2:]).replace(instance, "regression-corpus-redrive-signal"))
    upserts["workflow"]["workflow_id"] = "regression-corpus-redrive-signal"
    upserts["workflow"]["type"] = RedriveSignalCleanupWorkflow.__workflow_name__  # type: ignore[attr-defined]
    for event in tail:
        event["sequence"] += 1
    # The reused signal wait is workflow sequence 1, so the next call is 2.
    tail[1]["payload"]["sequence"] = 2
    history = redriven("redrive-reused-signal-wait-clock") + tail
    history[0]["payload"]["workflow_type"] = upserts["workflow"]["type"]
    return history, upserts


def test_reused_signal_wait_events_do_not_move_the_cancellation_budget() -> None:
    history, fixture = _signal_successor_with_cancellation()
    kinds = [event["event_type"] for event in history]
    assert kinds.index("CooperativeCancellationRequested") > max(kinds.index(kind) for kind in REUSED_SIGNAL_EVENTS)
    RedriveSignalCleanupWorkflow.applied = []
    baseline = replay_cleanup(RedriveSignalCleanupWorkflow, history, fixture)
    assert RedriveSignalCleanupWorkflow.applied == ["Grace"]
    # Limitation: the SDK authors no signal waits, so its counterpart's wait is
    # not a numbered call and its first activity is call 1. The delivery
    # recorded at call 2 is therefore not reached and no remaining() is read.
    # Such a history comes only from a Core-authored workflow.
    assert [type(command).__name__ for command in baseline] == ["ScheduleActivity"]
    for event_type in REUSED_SIGNAL_EVENTS:
        retimed = _retime_both(history, event_type)
        assert replay_cleanup(RedriveSignalCleanupWorkflow, retimed, fixture) == baseline, event_type


# A redrive successor must be one Workflow 2.19 can write: a redrive
# WorkflowStarted bound to its source run and successor identity, then the
# reused prefix in the same write, then the successor's own events at or after
# its start. Redrive resumes at the step after the last one it reused.
REDRIVE_START_IDENTITY = (
    "workflow_type", "workflow_instance_id", "workflow_run_id", "workflow_command_id", "workflow_link_id",
    "continued_from_run_id", "replayed_started_at",
)
REDRIVE_START_DEADLINES = ("execution_deadline_at", "run_deadline_at")
REDRIVE_START_KEYS = (*REDRIVE_START_IDENTITY, "recovery_kind", "resume_step_sequence", *REDRIVE_START_DEADLINES)

# The identity Core writes on each event kind these fixtures use. Every field
# is required and non-blank; an event kind not listed here is refused.
REDRIVE_EVENT_IDENTITY: dict[str, tuple[str, ...]] = {
    "MemoUpserted": ("sequence",),
    "SearchAttributesUpserted": ("sequence",),
    "SignalWaitOpened": ("sequence", "signal_name", "signal_wait_id"),
    "SignalReceived": (
        "workflow_command_id", "signal_id", "workflow_instance_id", "workflow_run_id", "signal_name", "signal_wait_id",
    ),
    "SignalApplied": ("workflow_command_id", "signal_id", "signal_name", "signal_wait_id", "sequence"),
    "CooperativeCancellationRequested": ("workflow_command_id", "workflow_instance_id", "workflow_run_id"),
    "CooperativeCancellationDelivered": ("workflow_command_id", "workflow_run_id", "sequence"),
    # Core FailedRunRedrivePlan::successorEvents (workflow 28893f97) writes a
    # reused activity as one ActivityCompleted with a new execution id, and a
    # reused timer as a copied TimerScheduled (new timer_id, no reuse keys)
    # followed by the reused TimerFired.
    "ActivityScheduled": ("sequence", "activity_type", "activity_execution_id"),
    "ActivityCompleted": ("sequence", "activity_type", "activity_execution_id"),
    "ActivityFailed": ("sequence", "activity_type", "activity_execution_id"),
    "ActivityTimedOut": ("sequence", "activity_type", "activity_execution_id"),
    "ActivityCancelled": ("sequence", "activity_type", "activity_execution_id"),
    "TimerScheduled": ("sequence", "timer_id"),
    "TimerFired": ("sequence", "timer_id"),
    "TimerCancelled": ("sequence", "timer_id"),
    "SideEffectRecorded": ("sequence",),
    "VersionMarkerRecorded": ("sequence", "change_id"),
}
# The events one reused workflow step writes, in order. SignalReceived belongs
# to its wait and has no step of its own, and a copied TimerScheduled is not a
# reused event.
REDRIVE_STEP_SHAPES = {
    ("MemoUpserted",), ("SearchAttributesUpserted",), ("SignalWaitOpened", "SignalApplied"),
    ("ActivityCompleted",), ("TimerFired",), ("SideEffectRecorded",), ("VersionMarkerRecorded",),
}
# Successor events that occupy a workflow step of their own.
REDRIVE_SUCCESSOR_STEP_EVENTS = frozenset({
    "MemoUpserted", "SearchAttributesUpserted", "SignalWaitOpened", "SignalApplied", "ActivityScheduled",
    "ActivityCompleted", "ActivityFailed", "ActivityTimedOut", "ActivityCancelled", "TimerScheduled", "TimerFired",
    "TimerCancelled", "SideEffectRecorded",
    "VersionMarkerRecorded", "CooperativeCancellationDelivered",
})


# Core FailedRunRedrivePlan::isPlainTimer: redrive copies only plain timers.
_NON_PLAIN_TIMER_KEYS = (
    "timer_kind", "cancellation_cleanup", "cancellation_scope_id", "parallel_group_id", "condition_wait_id",
    "signal_wait_id",
)


def _copied_timer_schedule(history: list[dict[str, Any]], index: int, started: dict[str, Any]) -> bool:
    """Core's copy of a reused timer's schedule (FailedRunRedrivePlan.php:437-455).

    Accepted in the reused prefix only when it carries neither reuse key, is
    recorded at the successor start, is a plain timer (Core isPlainTimer,
    FailedRunRedrivePlan.php:497), keeps the source run if it names one, and
    is directly followed by the reused TimerFired for the same non-blank
    timer_id and the same step.
    """
    event = history[index]
    payload = event.get("payload") or {}
    source = (started.get("payload") or {}).get("continued_from_run_id")
    if event.get("event_type") != "TimerScheduled" or "reused_from_run_id" in payload or (
        "reused_recorded_at" in payload
    ) or event.get("recorded_at") != started.get("recorded_at") or index + 1 >= len(history):
        return False
    # The copy is the source run's schedule payload: any run it names is the
    # source, never the successor or another run.
    if "workflow_run_id" in payload and payload["workflow_run_id"] != source:
        return False
    if any(payload.get(key) is not None for key in _NON_PLAIN_TIMER_KEYS):
        return False
    fired = history[index + 1]
    fired_payload = fired.get("payload") or {}
    timer_id = payload.get("timer_id")
    return (fired.get("event_type") == "TimerFired" and "reused_from_run_id" in fired_payload
            and isinstance(timer_id, str) and bool(timer_id.strip())
            and fired_payload.get("timer_id") == timer_id
            and fired_payload.get("sequence") == payload.get("sequence"))


def redrive_time(value: Any) -> datetime:
    """Parse a history time on every supported Python; 3.10 rejects a trailing Z."""
    if not isinstance(value, str):
        raise AssertionError("history time must be a string")
    parsed = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
    if parsed.tzinfo is None:
        raise AssertionError("history time must carry an offset")
    return parsed


# This is a deliberately smaller model than Core's CALL_SHAPES. Condition,
# child, service-operation and internal timeout calls need their own identity
# and terminal ledgers before they can qualify here. Grouped/scoped calls are
# also excluded. A supported call has one opener and matching later terminals.
# Core 28893f97: WorkflowStepHistory and CooperativeCancellationDelivery.
REDRIVE_CALL_LEDGER = {
    "activity": ("ActivityScheduled", "activity_execution_id", frozenset({
        "ActivityCompleted", "ActivityFailed", "ActivityTimedOut", "ActivityCancelled",
    })),
    "local_activity": ("ActivityScheduled", "activity_execution_id", frozenset({
        "ActivityCompleted", "ActivityFailed", "ActivityTimedOut", "ActivityCancelled",
    })),
    "timer": ("TimerScheduled", "timer_id", frozenset({"TimerFired", "TimerCancelled"})),
    "signal": ("SignalWaitOpened", "signal_wait_id", frozenset({"SignalApplied"})),
}
REDRIVE_CANCELLABLE_EVENTS = frozenset(shape[0] for shape in REDRIVE_CALL_LEDGER.values())
REDRIVE_DELIVERY_CALL_KINDS = frozenset(REDRIVE_CALL_LEDGER)
REDRIVE_RESOLUTION_EVENTS = frozenset(kind for shape in REDRIVE_CALL_LEDGER.values() for kind in shape[2])


def _recorded_call_kind(event: dict[str, Any]) -> str:
    """The admitted shape, including Core WorkflowStepHistory's local mode."""
    payload = event["payload"]
    if event["event_type"].startswith("Activity"):
        return "local_activity" if payload.get("local_activity") is True or payload.get("execution_mode") == "local" \
            else "activity"
    if event["event_type"].startswith("Timer"):
        return "timer"
    return "signal"


def check_redrive_successor(history: list[dict[str, Any]], workflow: dict[str, Any]) -> None:
    """Check the fixture's redrive identity/prefix and admitted single-call ledger.

    This is bounded evidence validation, not a full Core history validator or
    proof that arbitrary workflow code can reach every structurally valid row.
    The concrete positive replay witnesses remain separate from this model.
    """

    def require(condition: bool, message: str) -> None:
        if not condition:
            raise AssertionError(message)

    def present(payload: dict[str, Any], key: str) -> bool:
        value = payload.get(key)
        return type(value) is int and value > 0 if key == "sequence" else isinstance(value, str) and bool(value.strip())

    require(bool(history) and history[0].get("event_type") == "WorkflowStarted",
            "history must open with WorkflowStarted")
    started = history[0]
    require(started.get("sequence") == 1, "history order")
    start = started["payload"]
    for key in REDRIVE_START_KEYS:
        require(key in start, f"WorkflowStarted lacks {key}")
    require(start["recovery_kind"] == "redrive", "recovery_kind")
    for key in REDRIVE_START_IDENTITY:
        require(isinstance(start[key], str) and bool(start[key].strip()), key)
    for key in REDRIVE_START_DEADLINES:
        deadline = start[key]
        if deadline is not None:
            require(isinstance(deadline, str) and redrive_time(deadline) is not None, key)
    # The start binds the fixture's workflow type, instance and successor run.
    require(start["workflow_type"] == workflow.get("type"), "workflow_type must be the fixture workflow")
    require(start["workflow_instance_id"] == workflow.get("workflow_id"), "workflow_instance_id must be the fixture's")
    require(start["workflow_run_id"] == workflow.get("run_id"), "workflow_run_id must be the fixture's")
    instance, run, source = start["workflow_instance_id"], start["workflow_run_id"], start["continued_from_run_id"]
    require(run != source, "the successor is a new run")
    started_at = redrive_time(started["recorded_at"])
    require(redrive_time(start["replayed_started_at"]) <= started_at, "replayed_started_at")

    prefix = True
    steps: list[tuple[int, list[str]]] = []
    signals: dict[str, dict[str, Any]] = {}
    successor_events: list[dict[str, Any]] = []
    successor_steps: list[int] = []
    for index, event in enumerate(history[1:], start=2):
        require(event.get("sequence") == index, "history order")
        kind = event.get("event_type")
        require(kind in REDRIVE_EVENT_IDENTITY, f"unexpected event {kind}")
        payload = event["payload"]
        for key in REDRIVE_EVENT_IDENTITY[kind]:
            require(present(payload, key), f"{kind} lacks {key}")
        if kind == "SignalReceived":
            require("sequence" not in payload, "SignalReceived has no step sequence")
        if "workflow_instance_id" in payload:
            require(payload["workflow_instance_id"] == instance, "event belongs to another workflow instance")
        reused = "reused_from_run_id" in payload or "reused_recorded_at" in payload
        if prefix and not reused and _copied_timer_schedule(history, index - 1, started):
            continue
        if reused:
            require(prefix, "reused events must directly follow WorkflowStarted")
            for key in ("reused_from_run_id", "reused_recorded_at"):
                require(present(payload, key), f"reused event lacks {key}")
            require(payload["reused_from_run_id"] == source, "reused_from_run_id must match continued_from_run_id")
            # A reused event keeps the run it was first recorded in.
            if "workflow_run_id" in payload:
                require(payload["workflow_run_id"] == source, "reused event belongs to another run")
            require(event["recorded_at"] == started["recorded_at"], "reused events are recorded with the start")
            require(redrive_time(payload["reused_recorded_at"]) <= started_at, "reused_recorded_at")
            if kind == "TimerFired":
                # Core always writes the copied schedule directly before it.
                require(_copied_timer_schedule(history, index - 2, started),
                        "reused TimerFired lacks its copied TimerScheduled")
            if kind != "SignalReceived":
                if steps and steps[-1][0] == payload["sequence"]:
                    steps[-1][1].append(kind)
                else:
                    steps.append((payload["sequence"], [kind]))
        else:
            prefix = False
            if "workflow_run_id" in payload:
                require(payload["workflow_run_id"] == run, "successor event belongs to another run")
            require(redrive_time(event["recorded_at"]) >= started_at,
                    "successor event predates the successor start")
            if kind in REDRIVE_SUCCESSOR_STEP_EVENTS:
                successor_steps.append(payload["sequence"])
            successor_events.append(event)
        if kind.startswith("Signal"):
            if kind != "SignalWaitOpened":
                require(payload["signal_wait_id"] in signals, "signal event has no opened wait")
            wait = signals.setdefault(payload["signal_wait_id"], {})
            for key in ("signal_name", "workflow_command_id", "signal_id"):
                if key in payload:
                    require(wait.setdefault(key, payload[key]) == payload[key], f"signal events disagree on {key}")
    # The reused steps are the contiguous prefix 1..resume-1, in order, one
    # whole step each.
    require(bool(steps), "no reused workflow step")
    require([sequence for sequence, _ in steps] == list(range(1, len(steps) + 1)),
            "reused steps must be the contiguous prefix from 1")
    for sequence, kinds in steps:
        require(tuple(kinds) in REDRIVE_STEP_SHAPES, f"reused step {sequence} is not one whole step")
    resume = start.get("resume_step_sequence")
    require(type(resume) is int and resume == len(steps) + 1,
            "resume_step_sequence must follow the last reused step")
    # The successor never records, or delivers to, a step it reused.
    require(all(step >= resume for step in successor_steps), "successor event reuses a reused step")
    if any(event["event_type"].startswith("CooperativeCancellation") for event in successor_events):
        _check_successor_cancellation(successor_events, instance, run, resume, started_at)


def _check_successor_cancellation(
    events: list[dict[str, Any]], instance: str, run: str, resume: Any, started_at: datetime,
) -> None:
    """The successor's own cancellation: one request, then one delivery of it.

    Shapes follow Workflow 28893f97: WorkflowStub::requestCancellation,
    through recordCancellationRequest, writes the request and a root
    CancellationContext (CancellationContext::fromArray), and
    CooperativeCancellationDelivery::record and ::validateCallBoundary write
    and gate the delivery. Parallel and selection_handle deliveries are
    deliberately refused, as are condition/child/service and internal-timeout
    rows: no complete resource/terminal ledger is modeled for those shapes.
    """

    def require(condition: bool, message: str) -> None:
        if not condition:
            raise AssertionError(message)

    def text(value: Any) -> bool:
        return isinstance(value, str) and bool(value.strip())

    requests = [event for event in events if event["event_type"] == "CooperativeCancellationRequested"]
    deliveries = [event for event in events if event["event_type"] == "CooperativeCancellationDelivered"]
    require(len(requests) == 1 and len(deliveries) == 1,
            "a successor cancellation is exactly one request and one delivery")
    request, delivery = requests[0], deliveries[0]
    require(request["sequence"] < delivery["sequence"], "the delivery follows its request")
    require(redrive_time(delivery["recorded_at"]) >= redrive_time(request["recorded_at"]),
            "the delivery is not earlier than its request")
    asked, delivered = request["payload"], delivery["payload"]
    command = asked["workflow_command_id"]
    require(asked.get("command_type") == "request_cancellation", "the request's command_type is request_cancellation")
    require(delivered["workflow_command_id"] == command, "the delivery names its request")
    context = asked.get("cancellation")
    require(isinstance(context, dict) and bool(context), "the request carries its cancellation context")
    require(delivered.get("cancellation") == context, "the delivery carries its request's context")
    assert isinstance(context, dict)
    # A run's own cancellation is a root v1 context: it names itself as its
    # root, has no parent, and its lineage is exactly its own address. A
    # propagated (parent or scope) context is rooted at another run and is
    # not a successor's own cancellation.
    require(context.get("schema") == "durable-workflow.cancellation-context/v1"
            and "scope_origin" not in context and "scope_authority_deadline_at" not in context,
            "the context schema is a root durable-workflow.cancellation-context/v1")
    require(context.get("request_id") == command, "the context is this request")
    require(context.get("root_workflow_run_id") == run and context.get("root_workflow_instance_id") == instance,
            "successor cancellation must be rooted at the successor run")
    require(context.get("lineage") == [
        {"request_id": command, "workflow_instance_id": instance, "workflow_run_id": run},
    ], "successor cancellation must be rooted at the successor run")
    require("parent_request_id" in context and context["parent_request_id"] is None
            and context.get("root_request_id") == command, "a root request is its own root")
    requester = context.get("requester")
    require(isinstance(requester, dict) and bool(requester)
            and all(key in {"type", "id", "label"} and isinstance(value, str) and value != ""
                    for key, value in requester.items()),
            "the context requester identifies its caller")
    require(text(context.get("source")), "the context names its source")
    require(context.get("reason") is None or isinstance(context.get("reason"), str), "the context reason")
    require(asked.get("reason") == context.get("reason"), "the request's reason is its context's")
    requested_at = redrive_time(context.get("requested_at"))
    require(started_at <= requested_at <= redrive_time(request["recorded_at"]),
            "the context requested_at is the request's time")
    require(asked.get("cleanup_deadline_at") == context.get("cleanup_deadline_at")
            and redrive_time(asked["cleanup_deadline_at"]) > requested_at,
            "the request's cleanup deadline is its context's and follows it")
    # One single call: span and selection operands are other delivery shapes.
    call_kind = delivered.get("call_kind")
    require(call_kind in REDRIVE_DELIVERY_CALL_KINDS, "the delivery's call_kind is a single call kind")
    require(not any(key in delivered for key in ("sequence_span", "operation_sequence", "operation_sequence_span")),
            "the delivery is one single call")
    # Validate the whole admitted successor ledger, not just rows at the
    # delivery step. A foreign resource, family, mode or out-of-order terminal
    # cannot prove that an earlier sequential call finished.
    openers: dict[int, dict[str, Any]] = {}
    closed: set[int] = set()
    for event in events:
        payload = event["payload"]
        require(not any(payload.get(key) is not None for key in (
            "parallel_group_id", "selection_group_id", "cancellation_scope_id",
        )), "grouped and scoped rows are outside the single-call model")
        require(not (event["event_type"].startswith("Timer") and payload.get("timer_kind") in {
            "condition_timeout", "signal_timeout",
        }), "internal timeout rows are outside the plain-timer model")
        kind = event["event_type"]
        if kind not in REDRIVE_CANCELLABLE_EVENTS | REDRIVE_RESOLUTION_EVENTS:
            continue
        sequence = payload["sequence"]
        if kind in REDRIVE_CANCELLABLE_EVENTS:
            require(sequence not in openers, "one sequential call occupies each successor step")
            openers[sequence] = event
            continue
        opener = openers.get(sequence)
        require(opener is not None, "a terminal follows its recorded opener at the same step")
        assert opener is not None
        opener_kind = _recorded_call_kind(opener)
        _, identity, terminals = REDRIVE_CALL_LEDGER[opener_kind]
        require(kind in terminals and _recorded_call_kind(event) == opener_kind
                and payload.get(identity) == opener["payload"].get(identity)
                and (not kind.startswith("Activity")
                     or payload["activity_type"] == opener["payload"]["activity_type"]),
                "a terminal matches its recorded call's family, resource and mode")
        require(sequence not in closed, "a recorded call has at most one terminal")
        closed.add(sequence)
    step = delivered["sequence"]
    at_step = [event for event in events if event is not delivery and event["payload"].get("sequence") == step
               and event["event_type"] in REDRIVE_SUCCESSOR_STEP_EVENTS]
    opened = [event for event in at_step
              if event["event_type"] in REDRIVE_CANCELLABLE_EVENTS and event["sequence"] < delivery["sequence"]]
    if opened:
        # A cancellable call the successor recorded, still open at the request
        # (Core resolvedBeforeRequest), of the kind the delivery names.
        require(call_kind == _recorded_call_kind(opened[0]),
                "the delivery's call_kind is the recorded call's kind")
        require(not any(event["event_type"] in REDRIVE_RESOLUTION_EVENTS and event["sequence"] < request["sequence"]
                        for event in at_step), "the delivery targets a call resolved before its request")
    else:
        # Core nextDurableCommandSequence is one past the highest typed step
        # already recorded. This single-call model also requires earlier calls
        # to have resolved before delivery; it cannot infer parallel progress.
        before_delivery = [event for event in events if event["sequence"] < delivery["sequence"]
                           and event["event_type"] in REDRIVE_SUCCESSOR_STEP_EVENTS]
        next_step = max((event["payload"]["sequence"] for event in before_delivery), default=resume - 1) + 1
        require(step == next_step and not at_step, "the delivery targets a successor step the successor reached")
        for earlier in before_delivery:
            if earlier["event_type"] not in REDRIVE_CANCELLABLE_EVENTS:
                continue
            _, identity, kinds = REDRIVE_CALL_LEDGER[_recorded_call_kind(earlier)]
            require(any(
                terminal["sequence"] > earlier["sequence"] and terminal["event_type"] in kinds
                and terminal["payload"]["sequence"] == earlier["payload"]["sequence"]
                and terminal["payload"][identity] == earlier["payload"][identity]
                for terminal in before_delivery
            ), "the delivery targets a successor step the successor reached: an earlier call is unresolved")


REDRIVE_SUCCESSOR_FIXTURES = VALID_SUCCESSORS


@pytest.mark.parametrize(("fixture", "resume"), REDRIVE_SUCCESSOR_FIXTURES.items())
def test_redrive_fixture_is_a_valid_successor(fixture: str, resume: int) -> None:
    document = redrive_fixture(fixture)
    assert document["history"][0]["payload"]["resume_step_sequence"] == resume
    check_redrive_successor(document["history"], document["workflow"])


def test_signal_successor_with_cancellation_is_a_valid_successor() -> None:
    history, fixture = _signal_successor_with_cancellation()
    check_redrive_successor(history, fixture["workflow"])


def _broken(fixture: str, change: Any) -> list[dict[str, Any]]:
    history = deepcopy(redriven(fixture))
    change(history)
    return history


def _set_start(key: str, value: Any) -> Any:
    return lambda history: history[0]["payload"].__setitem__(key, value)


def _drop_start(key: str) -> Any:
    return lambda history: history[0]["payload"].pop(key)


@pytest.mark.parametrize("fixture", ["redrive-reused-upserts-clock", "redrive-reused-signal-wait-clock"])
@pytest.mark.parametrize(("change", "message"), [
    (lambda resume: resume - 1, "resume_step_sequence"),
    (lambda resume: resume + 1, "resume_step_sequence"),
    (lambda resume: None, "resume_step_sequence"),
    (lambda resume: str(resume), "resume_step_sequence"),
])
def test_successor_check_rejects_a_wrong_resume_step(fixture: str, change: Any, message: str) -> None:
    resume = REDRIVE_SUCCESSOR_FIXTURES[fixture]
    with pytest.raises(AssertionError, match=message):
        check_redrive_successor(_broken(fixture, _set_start("resume_step_sequence", change(resume))),
                                redrive_fixture(fixture)["workflow"])


def _last_reused(history: list[dict[str, Any]]) -> dict[str, Any]:
    return [event for event in history if "reused_from_run_id" in event["payload"]][-1]


@pytest.mark.parametrize(("change", "message"), [
    (_set_start("recovery_kind", "continue_as_new"), "recovery_kind"),
    *[(_drop_start(key), key) for key in REDRIVE_START_IDENTITY],
    *[(_set_start(key, ""), key) for key in REDRIVE_START_IDENTITY],
    (_set_start("continued_from_run_id", "01JBREDRIVESUCCESSORRUN0000"), "new run"),
    (lambda history: _last_reused(history)["payload"].__setitem__("reused_from_run_id", "other-run"),
     "continued_from_run_id"),
    (lambda history: _last_reused(history)["payload"].pop("reused_recorded_at"), "lacks reused_recorded_at"),
    (lambda history: _last_reused(history)["payload"].__setitem__("reused_recorded_at", ""),
     "lacks reused_recorded_at"),
    (lambda history: _last_reused(history)["payload"].__setitem__("reused_from_run_id", None),
     "lacks reused_from_run_id"),
    (_set_start("workflow_type", "tests.replay.other"), "fixture workflow"),
    (_set_start("workflow_instance_id", "other-instance"), "workflow_instance_id must be the fixture"),
    (_set_start("workflow_run_id", "other-successor-run"), "workflow_run_id must be the fixture"),
    (_set_start("workflow_type", "   "), "workflow_type"),
    (lambda history: _last_reused(history).__setitem__("recorded_at", "2026-11-03T00:05:01+00:00"),
     "recorded with the start"),
    (lambda history: [history[1]["payload"].pop(key) for key in ("reused_from_run_id", "reused_recorded_at")],
     "directly follow"),
    (lambda history: history.append({"sequence": len(history) + 1, "event_type": "UpdateApplied",
                                     "recorded_at": "2026-11-03T00:05:01+00:00", "payload": {"sequence": 3}}),
     "unexpected event"),
    (lambda history: history[1].__setitem__("sequence", 9), "history order"),
])
def test_successor_check_rejects_an_invalid_envelope_or_order(change: Any, message: str) -> None:
    with pytest.raises(AssertionError, match=message):
        check_redrive_successor(_broken("redrive-reused-upserts-clock", change),
                                redrive_fixture("redrive-reused-upserts-clock")["workflow"])


def _event(history: list[dict[str, Any]], event_type: str) -> dict[str, Any]:
    return next(event for event in history if event["event_type"] == event_type)


@pytest.mark.parametrize(("fixture", "change", "message"), [
    ("redrive-reused-signal-wait-clock",
     lambda history: _event(history, "SignalReceived")["payload"].__setitem__("workflow_run_id", "other-run"),
     "reused event belongs to another run"),
    ("redrive-reused-signal-wait-clock",
     lambda history: _event(history, "SignalReceived")["payload"].__setitem__("workflow_instance_id", "other"),
     "another workflow instance"),
    ("redrive-reused-signal-wait-clock",
     lambda history: _event(history, "SignalApplied")["payload"].pop("reused_from_run_id"),
     "lacks reused_from_run_id"),
    ("redrive-reused-signal-wait-clock",
     lambda history: _event(history, "SignalWaitOpened")["payload"].pop("reused_recorded_at"),
     "lacks reused_recorded_at"),
    ("redrive-successor-reused-upserts-cancellation-clock",
     lambda history: _event(history, "CooperativeCancellationRequested")["payload"].__setitem__(
         "workflow_run_id", REDRIVE_SOURCE_RUN),
     "successor event belongs to another run"),
    ("redrive-successor-reused-upserts-cancellation-clock",
     lambda history: _event(history, "CooperativeCancellationRequested")["payload"].__setitem__(
         "workflow_instance_id", "other"),
     "another workflow instance"),
    ("redrive-successor-reused-upserts-cancellation-clock",
     lambda history: _event(history, "CooperativeCancellationRequested").__setitem__(
         "recorded_at", "2026-11-03T00:04:59+00:00"),
     "predates"),
    ("redrive-successor-reused-upserts-cancellation-clock",
     lambda history: _event(history, "CooperativeCancellationDelivered")["payload"].__setitem__(
         "workflow_command_id", "other-cancel"),
     "the delivery names its request"),
    ("redrive-reused-signal-wait-clock",
     lambda history: _event(history, "SignalApplied")["payload"].__setitem__("signal_wait_id", "other-wait"),
     "no opened wait"),
    ("redrive-reused-signal-wait-clock",
     lambda history: _event(history, "SignalApplied")["payload"].__setitem__("signal_id", "other-signal"),
     "disagree on signal_id"),
])
def test_successor_check_binds_every_event_to_the_run_and_instance(fixture: str, change: Any, message: str) -> None:
    check_redrive_successor(redriven(fixture), redrive_fixture(fixture)["workflow"])
    with pytest.raises(AssertionError, match=message):
        check_redrive_successor(_broken(fixture, change), redrive_fixture(fixture)["workflow"])


def _check_fixture(fixture: str, history: list[dict[str, Any]]) -> None:
    check_redrive_successor(history, redrive_fixture(fixture)["workflow"])


@pytest.mark.parametrize("fixture", REDRIVE_SUCCESSOR_FIXTURES)
@pytest.mark.parametrize("key", REDRIVE_START_KEYS)
def test_successor_check_requires_every_envelope_field(fixture: str, key: str) -> None:
    with pytest.raises(AssertionError, match=f"lacks {key}"):
        _check_fixture(fixture, _broken(fixture, _drop_start(key)))


@pytest.mark.parametrize("key", REDRIVE_START_DEADLINES)
@pytest.mark.parametrize("value", ["", "not-a-time", "2026-11-03T00:00:00", 5, True, []])
def test_successor_check_requires_a_null_or_valid_deadline(key: str, value: Any) -> None:
    fixture = "redrive-reused-upserts-clock"
    with pytest.raises((AssertionError, ValueError, TypeError)):
        _check_fixture(fixture, _broken(fixture, _set_start(key, value)))
    _check_fixture(fixture, _broken(fixture, _set_start(key, "2026-11-04T00:00:00+00:00")))


def _event_identity_cases() -> list[tuple[str, int, str]]:
    cases = []
    for fixture in REDRIVE_SUCCESSOR_FIXTURES:
        for index, event in enumerate(redriven(fixture)[1:], start=1):
            for key in REDRIVE_EVENT_IDENTITY[event["event_type"]]:
                cases.append((fixture, index, key))
    return cases


EVENT_IDENTITY_CASES = _event_identity_cases()


@pytest.mark.parametrize(("fixture", "index", "key"), EVENT_IDENTITY_CASES)
@pytest.mark.parametrize("mode", ["deleted", "blank"])
def test_successor_check_requires_every_event_identity_field(fixture: str, index: int, key: str, mode: str) -> None:
    def change(history: list[dict[str, Any]]) -> None:
        payload = history[index]["payload"]
        if mode == "deleted":
            del payload[key]
        else:
            payload[key] = 0 if key == "sequence" else " "

    with pytest.raises(AssertionError, match=f"lacks {key}"):
        _check_fixture(fixture, _broken(fixture, change))


@pytest.mark.parametrize("fixture", REDRIVE_SUCCESSOR_FIXTURES)
@pytest.mark.parametrize("field", ["sequence", "event_type"])
def test_successor_check_requires_every_event_id(fixture: str, field: str) -> None:
    for index in range(1, len(redriven(fixture))):
        with pytest.raises(AssertionError, match="history order|unexpected event"):
            _check_fixture(fixture, _broken(fixture, lambda history, i=index: history[i].pop(field)))


def _upsert(history: list[dict[str, Any]], event_type: str) -> dict[str, Any]:
    return _event(history, event_type)["payload"]


@pytest.mark.parametrize(("fixture", "change", "message"), [
    # Missing step: the reused prefix skips step 2.
    ("redrive-reused-upserts-clock", lambda history: (
        _upsert(history, "SearchAttributesUpserted").__setitem__("sequence", 3),
        history[0]["payload"].__setitem__("resume_step_sequence", 4)), "contiguous prefix"),
    # Prefix does not start at 1.
    ("redrive-reused-upserts-clock", lambda history: (
        _upsert(history, "MemoUpserted").__setitem__("sequence", 2),
        _upsert(history, "SearchAttributesUpserted").__setitem__("sequence", 3),
        history[0]["payload"].__setitem__("resume_step_sequence", 4)), "contiguous prefix"),
    # Duplicate step: both upserts claim step 1.
    ("redrive-reused-upserts-clock", lambda history: (
        _upsert(history, "SearchAttributesUpserted").__setitem__("sequence", 1),
        history[0]["payload"].__setitem__("resume_step_sequence", 2)), "one whole step"),
    # Duplicate event: the memo step written twice.
    ("redrive-reused-upserts-clock", lambda history: (
        history.insert(2, {**deepcopy(history[1]), "sequence": 3}),
        history[3].__setitem__("sequence", 4)), "one whole step"),
    # Descending: the steps appear in reverse order.
    ("redrive-reused-upserts-clock", lambda history: (
        _upsert(history, "MemoUpserted").__setitem__("sequence", 2),
        _upsert(history, "SearchAttributesUpserted").__setitem__("sequence", 1)), "contiguous prefix"),
    # SignalReceived given a step of its own.
    ("redrive-reused-signal-wait-clock",
     lambda history: _event(history, "SignalReceived")["payload"].__setitem__("sequence", 1), "no step sequence"),
    ("redrive-reused-signal-wait-clock", lambda history: (
        _event(history, "SignalReceived")["payload"].__setitem__("sequence", 2),
        history[0]["payload"].__setitem__("resume_step_sequence", 3)), "no step sequence"),
    # A signal wait split across two steps.
    ("redrive-reused-signal-wait-clock", lambda history: (
        _event(history, "SignalApplied")["payload"].__setitem__("sequence", 2),
        history[0]["payload"].__setitem__("resume_step_sequence", 3)), "one whole step"),
])
def test_successor_check_requires_contiguous_whole_reused_steps(fixture: str, change: Any, message: str) -> None:
    with pytest.raises(AssertionError, match=message):
        _check_fixture(fixture, _broken(fixture, change))
