"""A call that the SDK refuses fails the workflow task with its reason, whatever the workflow does with the error."""
from __future__ import annotations

import contextlib
import json
import logging
import re
from collections.abc import Callable
from typing import Any

import httpx
import pytest

from durable_workflow import Client, PayloadProtection, Worker, serializer, workflow
from durable_workflow._payload_protection import NamespacePayloadProtection
from durable_workflow._unyielded import RefusedCall
from durable_workflow.workflow import CompleteUpdate, FailUpdate, FailWorkflow, WorkflowContext, replay

NAMESPACE = "refused-calls"
CUSTOMER = "Ada Lovelace"


# What the workflow yields, and the start of the reason.
CALLS: dict[str, tuple[Callable[[WorkflowContext], Any], str]] = {
    "an option that isn't a number": (
        lambda ctx: ctx.schedule_activity("charge", [], heartbeat_timeout=CUSTOMER),  # type: ignore[arg-type]
        "ctx.schedule_activity('charge') was refused, at {here}: heartbeat_timeout must be a whole number"),
    "an abandoned activity without a limit": (
        lambda ctx: ctx.schedule_activity("charge", [], cancellation_policy="abandon"),
        "ctx.schedule_activity('charge') was refused, at {here}: remote activity Abandon requires"),
    "a child's ID": (
        lambda ctx: ctx.start_child_workflow("child", [], workflow_id="a b"),
        "ctx.start_child_workflow('child') was refused, at {here}: child workflow_id must be"),
    "a race without members": (lambda ctx: ctx.select({}), "ctx.select(...) was refused, at {here}: "),
    "a message stream": (
        lambda ctx: ctx.message_stream("a b"),
        "WorkflowContext.message_stream() was refused, at {here}: message stream name contains"),
    "a compensation": (
        lambda ctx: ctx.saga().add_compensation(" "),
        "Saga.add_compensation() was refused, at {here}: compensation activity_type must be"),
    "something that isn't a step": (lambda ctx: CUSTOMER, "`yield` was refused, at {here}: "),
    "a condition in a group": (
        lambda ctx: [ctx.wait_condition(lambda: False, key="paid"), ctx.start_timer(1)],
        "`yield` was refused, at {here}: ordinary parallel list groups do not support WaitCondition"),
}


@workflow.defn(name="calls")
class Flow:
    """Makes the call and then goes on, in one of the ways in which code can miss its error."""

    def run(self, ctx: WorkflowContext, call: str, how: str) -> Any:
        make, _ = CALLS[call]
        if how == "uncaught":
            yield make(ctx)
        elif how == "finally":
            try:
                yield make(ctx)
            finally:
                return "done"  # noqa: B012
        elif how == "its own error":
            try:
                yield make(ctx)
            except ValueError:
                raise KeyError(CUSTOMER) from None
        else:
            with contextlib.suppress(Exception if how == "exception" else BaseException):
                yield make(ctx)
        yield ctx.schedule_activity("next", [])
        return "done"


def pattern(reason: str) -> str:
    return "^" + rf"{re.escape(__file__)}:\d+".join(map(re.escape, reason.split("{here}")))


@pytest.mark.parametrize("how", ["uncaught", "exception", "base", "finally", "its own error"])
@pytest.mark.parametrize("call", CALLS)
def test_a_refused_call_fails_the_task(call: str, how: str) -> None:
    with pytest.raises(RefusedCall, match=pattern(CALLS[call][1])):
        replay(Flow, [], [call, how])


def test_the_first_refused_call_is_reported() -> None:
    @workflow.defn(name="two-calls")
    class Two:
        def run(self, ctx: WorkflowContext) -> Any:
            for policy in ("first", "second"):
                try:
                    yield ctx.schedule_activity(policy, [], cancellation_policy="abandon")
                except ValueError:
                    continue

    with pytest.raises(RefusedCall, match="first"):
        replay(Two, [], [])


def test_an_error_of_the_workflow_itself_still_fails_the_run() -> None:
    @workflow.defn(name="own-error")
    class Own:
        def run(self, ctx: WorkflowContext) -> Any:
            yield ctx.side_effect(lambda: 1)
            raise ValueError("no stock")

    command = replay(Own, [], []).commands[-1]
    assert isinstance(command, FailWorkflow)
    assert command.message == "no stock"


@pytest.mark.parametrize("protected", [True, False], ids=["protected", "unprotected"])
@pytest.mark.parametrize("call", CALLS)
async def test_the_server_gets_the_reason_and_under_protection_no_value(
    call: str, protected: bool, caplog: pytest.LogCaptureFixture,
) -> None:
    if protected:
        pytest.importorskip("nacl.bindings")
    protection = PayloadProtection({"v1": bytes(range(32))}, active_key_id="v1")
    sealing = NamespacePayloadProtection(protection, NAMESPACE)
    arguments = [call, "exception"]
    sent: list[tuple[str, str]] = []

    def server(request: httpx.Request) -> httpx.Response:
        sent.append((request.url.path, request.content.decode()))
        return httpx.Response(200, json={"recorded": True})

    options: dict[str, Any] = {"payload_protection": protection} if protected else {}
    async with Client("http://test", worker_token="worker", namespace=NAMESPACE, **options) as client:
        client._cluster_info = {}
        client._http._transport = httpx.MockTransport(server)
        worker = Worker(client, task_queue="q", workflows=[Flow])
        with caplog.at_level(logging.DEBUG, logger="durable_workflow"):
            await worker._run_workflow_task({
                "task_id": "task", "workflow_task_attempt": 1, "workflow_id": "w", "run_id": "r",
                "namespace": NAMESPACE, "workflow_type": "calls", "history_events": [], "payload_codec": "avro",
                "arguments": serializer.envelope(
                    arguments, **({"protection": sealing.bind("workflow_input")} if protected else {})),
            })
    ((path, body),) = sent
    assert path.endswith("/fail")
    message = json.loads(body)["failure"]["message"].removeprefix("replay failed: ")
    # Under protection the first argument of a call stays in the worker, too.
    reason = re.sub(r"\('\w+'\)", "(...)", CALLS[call][1]) if protected else CALLS[call][1]
    assert re.search(pattern(reason), message), message
    if protected:
        assert CUSTOMER not in body
    if call == "an option that isn't a number":
        assert (f"not {CUSTOMER!r}" in message) == (not protected)
        assert f"not {CUSTOMER!r}" in caplog.text


@workflow.defn(name="pays")
class Pays:
    """An update makes the call while the workflow waits."""

    @workflow.update("pay")
    def pay(self, catches: bool) -> str:
        try:
            self.ctx.schedule_activity("charge", [], heartbeat_timeout=CUSTOMER)  # type: ignore[arg-type]
        except ValueError:
            if not catches:
                raise
        return "caught"

    def run(self, ctx: WorkflowContext) -> Any:
        self.ctx = ctx
        yield ctx.start_timer(60)
        yield ctx.start_timer(61)


@pytest.mark.parametrize("catches", [True, False])
def test_a_refused_call_in_an_update_never_holds_up_the_run(catches: bool) -> None:
    timer = {"sequence": 1, "timer_id": "t", "delay_seconds": 60}
    update = {"update_id": "u", "update_name": "pay", "arguments": serializer.envelope([catches])}
    history = [
        {"event_type": "TimerScheduled", "payload": timer},
        {"event_type": "UpdateAccepted", "payload": update},
        {"event_type": "UpdateApplied", "payload": update},
    ]

    def answer(events: list[dict[str, Any]]) -> tuple[Any, list[Any]]:
        outcome = replay(Pays, events, [])
        (said,) = outcome.update_answers
        if catches:
            assert isinstance(said, CompleteUpdate) and said.result == "caught"
        else:
            assert isinstance(said, FailUpdate)
            assert said.message.endswith(f"heartbeat_timeout must be a whole number, not {CUSTOMER!r}")
        return said, outcome.commands

    answer(history)
    _, commands = answer([*history, {"event_type": "TimerFired", "payload": timer}])
    assert [getattr(command, "delay_seconds", None) for command in commands] == [61]


@pytest.mark.parametrize("protected", [False, True])
async def test_the_value_of_a_wrong_call_in_an_update_stays_in_the_worker_under_protection(
    protected: bool, caplog: pytest.LogCaptureFixture,
) -> None:
    protection = PayloadProtection(keys={"v1": bytes(range(32))}, active_key_id="v1")
    sealing = NamespacePayloadProtection(protection, NAMESPACE)
    sent: list[str] = []

    def seal(value: Any, **options: Any) -> Any:
        return serializer.envelope(value, **(options if protected else {}))

    def server(request: httpx.Request) -> httpx.Response:
        sent.append(request.content.decode())
        return httpx.Response(200, json={"recorded": True})

    update = {"update_id": "u", "update_name": "pay", "arguments": seal(
        [False], protection=sealing.bind("update_input"))}
    history = [
        {"event_type": "TimerScheduled", "payload": {"sequence": 1, "timer_id": "t", "delay_seconds": 60}},
        {"event_type": "UpdateAccepted", "payload": update}, {"event_type": "UpdateApplied", "payload": update},
    ]
    options: dict[str, Any] = {"payload_protection": protection} if protected else {}
    async with Client("http://test", worker_token="worker", namespace=NAMESPACE, **options) as client:
        client._cluster_info = {}
        client._http._transport = httpx.MockTransport(server)
        worker = Worker(client, task_queue="q", workflows=[Pays])
        with caplog.at_level(logging.DEBUG, logger="durable_workflow"):
            await worker._run_workflow_task({
                "task_id": "task", "workflow_task_attempt": 1, "workflow_id": "w", "run_id": "r",
                "namespace": NAMESPACE, "workflow_type": "pays", "payload_codec": "avro",
                "arguments": seal([], protection=sealing.bind("workflow_input")),
                "history_events": [{"sequence": number, **event} for number, event in enumerate(history, start=1)],
            })
    body = "".join(sent)
    assert '"fail_update"' in body, body
    assert (CUSTOMER in body) == (not protected), body
    assert CUSTOMER in body + caplog.text
