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
from tests.begun_without_protection import CUSTOMER, BegunWithoutProtection, local, nexus, signal, stream

pytest.importorskip("nacl.bindings")

NAMESPACE = "protected-steps"
PROTECTION = PayloadProtection({"v1": bytes(range(32))}, active_key_id="v1")
SEALING = NamespacePayloadProtection(PROTECTION, NAMESPACE)
RECORDING = Path(__file__).parent / "fixtures" / "recorded_runs" / "scope-goes-on.json"
TURNED_ON = Path(__file__).parent / "fixtures" / "protection-turned-on.json"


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


@pytest.mark.parametrize("then", [None, *NOT_COVERED], ids=lambda then: getattr(then, "__name__", "nothing more"))
def test_only_a_new_step_ends_a_run_that_began_without_protection(then: Any) -> None:
    run = json.loads(TURNED_ON.read_text(encoding="utf-8"))
    both = NamespacePayloadProtection(
        PayloadProtection({"v1": bytes(range(32))}, active_key_id="v1", allow_plaintext=True), "default",
    )
    options: dict[str, Any] = {
        "workflow_id": run["workflow_id"], "run_id": run["run_id"], "payload_protection": both,
    }
    arguments = [then and then.__name__]
    assert replay(BegunWithoutProtection, run["history"], arguments, **options).commands == []

    signal_received = {**run["history"][-1], "id": "signal", "type": "SignalReceived", "payload": {
        "signal_name": "go", "arguments": serializer.envelope([], protection=both.bind("signal_input")),
    }}
    signal_received["sequence"] += 1
    events = applied([*run["history"], signal_received])
    last = replay(BegunWithoutProtection, events, arguments, **options).commands[-1]
    if then is None:
        assert last == workflow.CompleteWorkflow([CUSTOMER, "target_not_found", "no endpoint", "scope cancelled"])
    else:
        assert isinstance(last, workflow.FailWorkflow)
        assert last.message == NOT_COVERED[then]


@pytest.mark.parametrize("prepared", [True, False])
def test_a_local_activity_between_two_attempts_does_not_run_again_under_protection(prepared: bool) -> None:
    run = json.loads(TURNED_ON.read_text(encoding="utf-8"))
    scheduled = next(i for i, event in enumerate(run["history"]) if event["type"] == "ActivityStarted") + 1
    outcome = replay(
        BegunWithoutProtection, run["history"][:scheduled], [None], workflow_id=run["workflow_id"],
        run_id=run["run_id"], payload_protection=SEALING, prepare_local_activities=prepared,
        local_activity_executor=lambda command: pytest.fail("the local activity ran"),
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
