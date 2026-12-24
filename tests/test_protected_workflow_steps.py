"""Steps that payload protection doesn't cover, and the reason for cancelling a scope."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

import httpx
import pytest

from durable_workflow import (
    CancellationScopeCancelled,
    Client,
    PayloadProtection,
    PayloadProtectionError,
    Worker,
    serializer,
    workflow,
)
from durable_workflow._payload_protection import BoundaryKind, NamespacePayloadProtection
from durable_workflow.workflow import replay
from tests.applied_messages import applied
from tests.begun_without_protection import (
    CUSTOMER,
    BegunWithoutProtection,
    ReadWithoutProtection,
    local,
    nexus,
    signal,
    stream,
)

pytest.importorskip("nacl.bindings")

NAMESPACE = "protected-steps"
PROTECTION = PayloadProtection({"v1": bytes(range(32))}, active_key_id="v1")
SEALING = NamespacePayloadProtection(PROTECTION, NAMESPACE)
FIXTURES = Path(__file__).parent / "fixtures"
RECORDING = FIXTURES / "recorded_runs" / "scope-goes-on.json"


def sealed(value: Any, kind: BoundaryKind) -> dict[str, str]:
    return serializer.envelope(value, protection=SEALING.bind(kind))


def recorded_until(event_type: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """The recorded run up to an event, with its payloads encrypted."""
    run = json.loads(RECORDING.read_text(encoding="utf-8").replace('"stopped"', json.dumps(CUSTOMER)))
    events = run["history"]
    events = events[:next(index for index, event in enumerate(events) if event["event_type"] == event_type) + 1]
    kinds: dict[str, BoundaryKind] = {"arguments": "update_input", "result": "update_result"}
    for event in events:
        for field, kind in kinds.items():
            if field in event["payload"]:
                event["payload"][field] = sealed(serializer.decode_envelope(event["payload"][field]), kind)
    return run, events


NOT_COVERED = {
    local: "Payload protection doesn't cover local activities, so this workflow can't run one while protection is on.",
    signal: "Payload protection doesn't cover signals to other workflows, "
            "so this workflow can't send one while protection is on.",
    nexus: "Payload protection doesn't cover Nexus operations, "
           "so this workflow can't start one while protection is on.",
    stream: "Payload protection doesn't cover workflow streams, "
            "so this workflow can't write to one while protection is on.",
}


@pytest.mark.parametrize("place", ["alone", "list", "parallel", "race", "parallel in a race", "scope"])
@pytest.mark.parametrize("step", NOT_COVERED, ids=lambda step: step.__name__)
def test_a_step_that_protection_does_not_cover_ends_the_run(step: Any, place: str) -> None:
    @workflow.defn(name="recorded.scope-goes-on")
    class NotCovered:
        def run(self, ctx):  # type: ignore[no-untyped-def]
            def body(_: Any):  # type: ignore[no-untyped-def]
                return (yield step(ctx))

            try:
                if place == "scope":
                    return (yield from ctx.cancellation_scope(body))
                timer = ctx.start_timer(5)
                yield {
                    "alone": lambda: step(ctx),
                    "list": lambda: [timer, step(ctx)],
                    "parallel": lambda: ctx.parallel([timer, step(ctx)], on_failure="propagate"),
                    "race": lambda: ctx.select({"timer": timer, "step": step(ctx)}),
                    "parallel in a race": lambda: ctx.select(
                        {"timer": timer, "steps": ctx.parallel([step(ctx)], on_failure="propagate")}),
                }[place]()
            except Exception:
                return "the workflow's code got the error"

    run, events = recorded_until("CancellationScopeOpened")
    outcome = replay(
        NotCovered, events if place == "scope" else [], [], workflow_id=run["workflow_id"], run_id=run["run_id"],
        payload_protection=SEALING, parallel_group_policies=("propagate",),
    )
    (command,) = outcome.commands
    assert isinstance(command, workflow.FailWorkflow)
    assert (command.message, command.non_retryable) == (NOT_COVERED[step], True)
    assert command.exception_type == "PayloadProtectionError"


READS_OLD_VALUES = NamespacePayloadProtection(
    PayloadProtection({"v1": bytes(range(32))}, active_key_id="v1", allow_plaintext=True), "default",
)
READS_A_STREAM = (
    "Payload protection doesn't cover message streams, so this workflow can't read from one while protection is on."
)


def turned_on(name: str) -> tuple[dict[str, Any], dict[str, Any]]:
    """A run that began without protection, and what its replay with protection needs."""
    run = json.loads((FIXTURES / name).read_text(encoding="utf-8"))
    return run, {
        "workflow_id": run["workflow_id"], "run_id": run["run_id"], "payload_protection": READS_OLD_VALUES,
    }


def woken(run: dict[str, Any]) -> list[dict[str, Any]]:
    """The history after a client with protection sent the signal that the run waits for."""
    last = run["history"][-1]
    return applied([*run["history"], {
        **last, "sequence": last["sequence"] + 1, "id": "signal", "type": "SignalReceived", "payload": {
            "signal_name": "go", "arguments": serializer.envelope([], protection=READS_OLD_VALUES.bind("signal_input")),
        },
    }])


@pytest.mark.parametrize("then", [None, *NOT_COVERED], ids=lambda then: getattr(then, "__name__", "nothing more"))
def test_only_a_new_step_ends_a_run_that_began_without_protection(then: Any) -> None:
    run, options = turned_on("protection-turned-on.json")
    arguments = [then and then.__name__]
    assert replay(BegunWithoutProtection, run["history"], arguments, **options).commands == []

    last = replay(BegunWithoutProtection, woken(run), arguments, **options).commands[-1]
    if then is None:
        assert last == workflow.CompleteWorkflow([CUSTOMER, "target_not_found", "no endpoint", "scope cancelled"])
    else:
        assert isinstance(last, workflow.FailWorkflow)
        assert last.message == NOT_COVERED[then]


def test_a_new_read_of_a_message_stream_ends_the_run() -> None:
    (command,) = replay(ReadWithoutProtection, [], [], payload_protection=SEALING).commands
    assert isinstance(command, workflow.FailWorkflow)
    assert (command.message, command.non_retryable) == (READS_A_STREAM, True)


@pytest.mark.parametrize("read_again", [False, True])
def test_the_messages_that_a_run_read_before_protection_stay_valid(read_again: bool) -> None:
    run, options = turned_on("protection-turned-on-stream.json")
    # It waits for its first message, for the timer, for the second message and for the signal.
    waits = [i for i, event in enumerate(run["history"], 1) if event["type"] in {
        "ConditionWaitOpened", "TimerScheduled"}]
    assert len(waits) == 4
    for events in waits:
        outcome = replay(ReadWithoutProtection, run["history"][:events], [read_again], **options)
        assert outcome.commands == []
        assert outcome.recorded_message_streams >= {"in"}

    last = replay(ReadWithoutProtection, woken(run), [read_again], **options).commands[-1]
    if read_again:
        assert isinstance(last, workflow.FailWorkflow)
        assert last.message == READS_A_STREAM
    else:
        assert last == workflow.CompleteWorkflow([["Ada"], ["Lovelace"]])


FAR = 2**63


@pytest.mark.parametrize(("cursors", "waits", "refusal"), [
    pytest.param([{"stream_name": "in", "through_position": 2}], [], None, id="a position"),
    pytest.param([], [{"stream_name": "in", "after_position": 0}], None, id="a wait"),
    pytest.param([{"stream_name": "new", "through_position": 2}], [], READS_A_STREAM, id="unknown stream"),
    pytest.param([], [{"stream_name": "new", "after_position": 0}], READS_A_STREAM, id="wait in an unknown stream"),
    *(pytest.param([{"stream_name": "in", "through_position": position}], [], "payload_envelope_unsupported",
                   id=f"position {position!r}") for position in (-1, 1.5, 1.0, FAR, True, "2", None)),
    *(pytest.param([], [{"stream_name": "in", "after_position": position}], "payload_envelope_unsupported",
                   id=f"wait after {position!r}") for position in (-1, 1.5, FAR, True)),
    pytest.param([{"stream_name": "in", "through_position": 2, "note": CUSTOMER}], [],
                 "payload_envelope_unsupported", id="a further field"),
    pytest.param([], [{"stream_name": "in", "after_position": 2, "note": CUSTOMER}],
                 "payload_envelope_unsupported", id="a further field in a wait"),
    pytest.param([{"stream_name": "in"}], [], "payload_envelope_unsupported", id="no position"),
    pytest.param([{"stream_name": "in", "after_position": 2}], [], "payload_envelope_unsupported",
                 id="the field of a wait"),
])
async def test_only_a_position_in_a_known_stream_leaves_a_protected_worker(
    cursors: list[Any], waits: list[Any], refusal: str | None,
) -> None:
    sent: list[Any] = []

    def server(request: httpx.Request) -> httpx.Response:
        sent.append(json.loads(request.content))
        return httpx.Response(200, json={"recorded": True})

    async with Client("http://test", worker_token="w", namespace=NAMESPACE, payload_protection=PROTECTION) as client:
        client._http._transport = httpx.MockTransport(server)
        worker = Worker(client, task_queue="q", workflows=[])

        async def send(recorded: frozenset[str]) -> None:
            await worker._send_workflow_task_completion(
                task_id="t", attempt=1, commands=[{"type": "start_timer", "delay_seconds": 1}],
                message_stream_cursors=cursors, message_stream_waits=waits, recorded_message_streams=recorded,
                payload_protection=SEALING,
            )

        if refusal is None:
            await send(frozenset({"in"}))
            assert [(b.get("message_stream_cursors", []), b.get("message_stream_waits", [])) for b in sent] == [
                (cursors, waits)]
            sent.clear()
            # The same position is refused if the run's history doesn't name the stream.
            with pytest.raises(PayloadProtectionError, match=f"^{READS_A_STREAM}$"):
                await send(frozenset())
        else:
            with pytest.raises(PayloadProtectionError, match=f"^{refusal}$"):
                await send(frozenset({"in"}))
    assert sent == []


@pytest.mark.parametrize("prepared", [True, False])
def test_a_local_activity_between_two_attempts_does_not_run_again_under_protection(prepared: bool) -> None:
    run, options = turned_on("protection-turned-on.json")
    scheduled = next(i for i, event in enumerate(run["history"]) if event["type"] == "ActivityStarted") + 1
    outcome = replay(
        BegunWithoutProtection, run["history"][:scheduled], [None], **options, prepare_local_activities=prepared,
        local_activity_executor=lambda command: pytest.fail("the local activity ran"),
    )
    (command,) = outcome.commands
    assert isinstance(command, workflow.FailWorkflow)
    assert command.message == NOT_COVERED[local]


@pytest.mark.parametrize("prepared", [True, False])
def test_a_group_of_local_activities_does_not_run_under_protection(prepared: bool) -> None:
    @workflow.defn(name="local-group")
    class LocalGroup:
        def run(self, ctx):  # type: ignore[no-untyped-def]
            yield [local(ctx), local(ctx)]

    outcome = replay(
        LocalGroup, [], [], payload_protection=SEALING, prepare_local_activities=prepared,
        prepare_local_activity_groups=prepared,
        local_activity_executor=lambda commands: pytest.fail("a local activity ran"),
    )
    (command,) = outcome.commands
    assert isinstance(command, workflow.FailWorkflow)
    assert command.message == NOT_COVERED[local]


async def test_steps_that_are_sent_before_a_scope_opens_are_encrypted() -> None:
    @workflow.defn(name="recorded.scope-goes-on")
    class EffectThenScope:
        def run(self, ctx):  # type: ignore[no-untyped-def]
            yield ctx.side_effect(lambda: CUSTOMER)
            yield ctx.get_version("change", 1, 2)
            yield from ctx.cancellation_scope(lambda _: (yield ctx.start_timer(1)))

    run, _ = recorded_until("CancellationScopeOpened")
    sent = await requests_of(EffectThenScope, [], run, protected=True)
    checkpoint = json.loads(next(body for body in sent if "record_side_effect" in body))
    assert "checkpoint_id" in checkpoint
    effect = next(command for command in checkpoint["commands"] if command["type"] == "record_side_effect")
    assert serializer.decode(effect["result"], codec="avro", protection=SEALING.bind("side_effect_result")) == CUSTOMER
    with pytest.raises(PayloadProtectionError):
        serializer.decode(effect["result"], codec="avro")


@workflow.defn(name="recorded.scope-goes-on")
class CancelsWithAReason:
    """Cancels its scope itself or from an update, and returns the reason that it sees."""

    itself = False

    @workflow.update("stop")
    def stop(self) -> str:
        self.ctx.request_scope_cancellation(self.scope, CUSTOMER)
        return "stopping"

    def run(self, ctx):  # type: ignore[no-untyped-def]
        self.ctx = ctx

        def body(scope: Any):  # type: ignore[no-untyped-def]
            self.scope = scope.scope_id
            if self.itself:
                yield scope.cancel(CUSTOMER)
            yield ctx.start_timer(600)

        try:
            yield from ctx.cancellation_scope(body)
        except CancellationScopeCancelled as cancelled:
            return [cancelled.context.reason, cancelled.scope_id == self.scope]


@workflow.defn(name="recorded.scope-goes-on")
class CancelsItself(CancelsWithAReason):
    itself = True


async def requests_of(
    workflow_class: type, events: list[dict[str, Any]], run: dict[str, Any], protected: bool, tasks: int = 1,
) -> list[str]:
    """What the worker sends for a workflow task."""
    sent: list[str] = []

    def server(request: httpx.Request) -> httpx.Response:
        if "/worker/workflow-tasks/" in request.url.path:
            sent.append(request.content.decode())
        return httpx.Response(200, json={"recorded": True})

    options: dict[str, Any] = {"payload_protection": PROTECTION} if protected else {}
    async with Client("http://test", worker_token="worker", namespace=NAMESPACE, **options) as client:
        client._cluster_info = {}
        client._http._transport = httpx.MockTransport(server)
        worker = Worker(client, task_queue="q", worker_id=workflow_class.__name__, workflows=[workflow_class])
        for _ in range(tasks):
            await worker._run_workflow_task({
                "task_id": "task", "workflow_task_attempt": 1, "workflow_id": run["workflow_id"],
                "run_id": run["run_id"], "namespace": NAMESPACE, "workflow_type": run["workflow"],
                "history_events": events, "payload_codec": "avro",
                "arguments": sealed([], "workflow_input") if protected else serializer.envelope([]),
            })
    return sent


@pytest.mark.parametrize("protected", [True, False], ids=["protected", "unprotected"])
async def test_the_reason_for_cancelling_a_scope_stays_in_a_protected_worker(
    protected: bool, caplog: pytest.LogCaptureFixture,
) -> None:
    run, events = recorded_until("CancellationScopeOpened")
    with caplog.at_level(logging.WARNING, logger="durable_workflow.worker"):
        sent = await requests_of(CancelsItself, events, run, protected, tasks=2)
    assert len(sent) == 2
    for body in sent:
        request = next(c for c in json.loads(body)["commands"] if c["type"] == "request_scope_cancellation")
        assert ("reason" in request, CUSTOMER in body) == (not protected, not protected)
    notices = [record.getMessage() for record in caplog.records if "leaves out the reason" in record.getMessage()]
    assert len(notices) == int(protected)
    assert CUSTOMER not in caplog.text


@pytest.mark.parametrize(("step", "name"), [
    pytest.param(lambda ctx: [ctx.start_timer(1), ctx.side_effect(lambda: CUSTOMER)], "RecordSideEffect", id="group"),
    pytest.param(lambda ctx: ctx.select({"memo": ctx.upsert_memo({"customer": CUSTOMER})}), "UpsertMemo", id="race"),
    pytest.param(lambda ctx: [ctx.continue_as_new(CUSTOMER, workflow_type="order")], "ContinueAsNew 'order'",
                 id="with a type"),
    pytest.param(lambda ctx: {"customer": CUSTOMER}, "dict", id="no step"),
])
@pytest.mark.parametrize("protected", [True, False], ids=["protected", "unprotected"])
async def test_the_error_for_a_shape_that_is_not_supported_leaves_out_the_arguments(
    step: Any, name: str, protected: bool,
) -> None:
    @workflow.defn(name="unsupported-shape")
    class UnsupportedShape:
        def run(self, ctx):  # type: ignore[no-untyped-def]
            yield step(ctx)

    (body,) = await requests_of(
        UnsupportedShape, [], {"workflow_id": "w", "run_id": "r", "workflow": "unsupported-shape"}, protected,
    )
    (command,) = json.loads(body)["commands"]
    assert command["type"] == "fail_workflow"
    assert command["message"].endswith(name)
    assert CUSTOMER not in body


async def test_an_update_handler_s_reason_stays_in_a_protected_worker() -> None:
    run, events = recorded_until("UpdateApplied")
    (body,) = await requests_of(CancelsWithAReason, events, run, protected=True)
    assert "request_scope_cancellation" in [command["type"] for command in json.loads(body)["commands"]]
    assert '"reason"' not in body
    assert CUSTOMER not in body


@pytest.mark.parametrize(("protection", "reason"), [(SEALING, None), (None, CUSTOMER)])
def test_a_history_that_has_the_reason_replays_as_if_it_had_none(protection: Any, reason: str | None) -> None:
    run, events = recorded_until("CancellationScopeDelivered")
    assert CUSTOMER in json.dumps(events)
    if protection is None:
        for event in events:
            for field in ("arguments", "result"):
                if field in event["payload"]:
                    event["payload"][field] = serializer.envelope([] if field == "arguments" else "stopping")
    outcome = replay(
        CancelsWithAReason, events, [], workflow_id=run["workflow_id"], run_id=run["run_id"],
        payload_protection=protection,
    )
    assert outcome.commands == [workflow.CompleteWorkflow([reason, True])]


async def test_the_client_refuses_a_readable_reason_before_it_sends_anything() -> None:
    async with Client("http://test", worker_token="w", namespace=NAMESPACE, payload_protection=PROTECTION) as client:
        client._http._transport = httpx.MockTransport(lambda request: pytest.fail(f"sent {request.url.path}"))
        with pytest.raises(PayloadProtectionError, match="^payload_envelope_unsupported$"):
            await client.complete_workflow_task(
                task_id="t", lease_owner="w", workflow_task_attempt=1,
                commands=[{"type": "request_scope_cancellation", "scope_id": "s", "reason": CUSTOMER}],
            )
