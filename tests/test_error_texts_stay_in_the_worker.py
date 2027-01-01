"""Under payload protection, no error tells the Server a value, whatever the application writes into it.

Each route runs without protection, too. That proves that the test would see the value.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

from durable_workflow import (
    ActivityFailure,
    Client,
    FailureCause,
    PayloadProtection,
    UpdateRejected,
    Worker,
    activity,
    serializer,
    workflow,
)
from durable_workflow._payload_protection import BoundaryKind, NamespacePayloadProtection
from tests.fake_server import query_status
from tests.query_task_helpers import leased_query_task

pytest.importorskip("nacl.bindings")

NAMESPACE = "errors-stay"
PROTECTION = PayloadProtection({"v1": bytes(range(32))}, active_key_id="v1")
SEALING = NamespacePayloadProtection(PROTECTION, NAMESPACE)
SECRET = "4111-SECRET"
NOT_SENT = "Payload protection is on, so its message is only in the worker's log."


class CardRefused(Exception):
    pass


def refuse(card: str) -> None:
    raise CardRefused(f"no credit for {card}")


@activity.defn(name="raises")
def raises(card: str) -> None:
    refuse(card)


@activity.defn(name="raises-with-a-cause")
def raises_with_a_cause(card: str) -> None:
    raise ActivityFailure("CardDeclined", f"declined {card}", details={"card": card}) from FailureCause(
        "Bank", f"the bank knows {card}",
    )


@activity.defn(name="exits")
def exits(card: str) -> None:
    raise SystemExit(f"gave up on {card}")


@activity.defn(name="wants-a-number")
def wants_a_number(card: str) -> int:
    return int(card)


@workflow.defn(name="raises")
class Raises:
    def run(self, ctx: workflow.WorkflowContext, card: str) -> Any:
        refuse(card)
        yield ctx.start_timer(1)


@workflow.defn(name="raises-with-a-cause")
class RaisesWithACause:
    def run(self, ctx: workflow.WorkflowContext, card: str) -> Any:
        try:
            refuse(card)
        except CardRefused as error:
            raise RuntimeError(f"can't charge {card}") from error
        yield ctx.start_timer(1)


@workflow.defn(name="compares-in-a-condition")
class ComparesInACondition:
    def run(self, ctx: workflow.WorkflowContext, card: str) -> Any:
        yield ctx.wait_condition(lambda: int(card) > 0, key="number")


@workflow.defn(name="forgets-to-yield")
class ForgetsToYield:
    def run(self, ctx: workflow.WorkflowContext, card: str) -> Any:
        ctx.continue_as_new(card)
        yield ctx.start_timer(1)


@workflow.defn(name="handles")
class Handles:
    def run(self, ctx: workflow.WorkflowContext, card: str) -> Any:
        self.card = card
        yield ctx.wait_condition(lambda: False, key="forever")

    @workflow.signal("signal")
    def signal(self, card: str) -> None:
        refuse(card)

    @workflow.update("update")
    def update(self, card: str) -> None:
        refuse(card)

    @workflow.update("validated")
    def validated(self, card: str) -> None:
        pass

    @workflow.update_validator("validated")
    def validate(self, card: str) -> None:
        raise UpdateRejected(f"no {card}", validation_errors={"card": [card]})

    @workflow.query("query")
    def query(self) -> None:
        refuse(self.card)


def envelope(value: Any, kind: BoundaryKind, protected: bool) -> dict[str, str]:
    return serializer.envelope(value, protection=SEALING.bind(kind) if protected else None)


async def sent_by(run: Callable[[Worker], Any], protected: bool, **options: Any) -> str:
    """Everything that the worker sends."""
    requests: list[httpx.Request] = []
    answer = {
        "recorded": True, "task_id": "act", "activity_attempt_id": "attempt", "lease_owner": "owner",
        "can_continue": True, "cancel_requested": False, "reason": None, "heartbeat_recorded": False,
        "lease_expires_at": "2100-01-01T00:00:00Z", "deadlines": None, "worker_session": None,
    }
    protection: dict[str, Any] = {"payload_protection": PROTECTION} if protected else {}
    async with Client("http://test", worker_token="worker", namespace=NAMESPACE, **protection) as client:
        client._cluster_info = {}
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json=answer),
        )
        worker = Worker(
            client, task_queue="q", worker_id="owner",
            workflows=[Raises, RaisesWithACause, ComparesInACondition, ForgetsToYield, Handles],
            activities=[raises, raises_with_a_cause, exits, wants_a_number],
            **options,
        )
        try:
            await run(worker)
        finally:
            await worker.stop()
    return "\n".join(f"{request.url.path} {request.content.decode()}" for request in requests)


def activity_task(name: str, protected: bool) -> Callable[[Worker], Any]:
    return lambda worker: worker._run_activity_task({
        "task_id": "act", "activity_attempt_id": "attempt", "activity_type": name, "namespace": NAMESPACE,
        "payload_codec": "avro", "arguments": envelope([SECRET], "activity_input", protected),
    })


def event(event_type: str, **payload: Any) -> dict[str, Any]:
    return {"event_type": event_type, "payload": payload}


def messages(name: str, protected: bool) -> list[dict[str, Any]]:
    signal = {"signal_name": name, "signal_id": "s1", "arguments": envelope([SECRET], "signal_input", protected)}
    update = {"update_name": name, "update_id": "u1", "arguments": envelope([SECRET], "update_input", protected)}
    waits = [
        {**event("WorkflowStarted", workflow_type="handles"), "sequence": 1},
        {**event("ConditionWaitOpened", sequence=1, condition_wait_id="c1", condition_key="forever"), "sequence": 2},
    ]
    return waits + {
        "signal": [{**event("SignalReceived", **signal), "sequence": 3},
                   {**event("SignalApplied", **signal, workflow_sequence=1), "sequence": 4}],
        "update": [{**event("UpdateAccepted", **update), "sequence": 3},
                   {**event("UpdateApplied", **update, workflow_sequence=1), "sequence": 4}],
    }.get(name, [])


def workflow_task(name: str, protected: bool, history: list[dict[str, Any]] | None = None) -> Callable[[Worker], Any]:
    return lambda worker: worker._dispatch_workflow_task({
        "task_id": "task", "workflow_task_attempt": 1, "workflow_id": "wf", "run_id": "run", "namespace": NAMESPACE,
        "workflow_type": name, "history_events": history or [], "payload_codec": "avro",
        "arguments": envelope([SECRET], "workflow_input", protected),
    })


def query_task(protected: bool) -> Callable[[Worker], Any]:
    async def run(worker: Worker) -> None:
        task = leased_query_task(worker, {
            "query_task_id": "query", "query_task_attempt": 1, "workflow_type": "handles", "query_name": "query",
            "namespace": NAMESPACE, "history_events": messages("", protected), "payload_codec": "avro",
            "workflow_arguments": envelope([SECRET], "workflow_input", protected),
            "query_arguments": envelope([], "query_input", protected),
        })
        worker.client.query_task_status = AsyncMock(return_value=query_status(task))  # type: ignore[method-assign]
        await worker._run_query_task(task)

    return run


def validation_task(protected: bool) -> Callable[[Worker], Any]:
    return lambda worker: worker._run_update_validation_task({
        "update_validation_task_id": "validation", "update_validation_attempt": 1, "workflow_type": "handles",
        "update_name": "validated", "namespace": NAMESPACE, "history_events": messages("", protected),
        "payload_codec": "avro", "workflow_arguments": envelope([SECRET], "workflow_input", protected),
        "update_arguments": envelope([SECRET], "update_input", protected),
    })


ROUTES: dict[str, Callable[[bool], Callable[[Worker], Any]]] = {
    **{f"activity {name}": lambda protected, name=name: activity_task(name, protected) for name in (
        "raises", "raises-with-a-cause", "wants-a-number",
    )},
    **{f"workflow {name}": lambda protected, name=name: workflow_task(name, protected) for name in (
        "raises", "raises-with-a-cause", "compares-in-a-condition",
    )},
    "signal": lambda protected: workflow_task("handles", protected, messages("signal", protected)),
    "update": lambda protected: workflow_task("handles", protected, messages("update", protected)),
    "update validation": validation_task,
    "query": query_task,
}


@pytest.mark.parametrize("route", ROUTES)
async def test_no_error_tells_the_server_a_value(route: str, caplog: pytest.LogCaptureFixture) -> None:
    assert SECRET in await sent_by(ROUTES[route](False), protected=False), "this route shows no value at all"
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        sent = await sent_by(ROUTES[route](True), protected=True)
    assert sent and SECRET not in sent
    assert SECRET in caplog.text, "the worker's log has to say what happened"


@pytest.mark.parametrize("name", ["raises", "raises-with-a-cause", "exits", "wants-a-number"])
async def test_nor_does_an_activity_in_a_process_of_its_own(name: str) -> None:
    assert SECRET in await sent_by(activity_task(name, False), protected=False, activity_processes=True)
    sent = await sent_by(activity_task(name, True), protected=True, activity_processes=True)
    assert "/fail" in sent and SECRET not in sent


async def test_a_step_that_was_not_yielded_is_named_without_its_argument() -> None:
    assert SECRET in await sent_by(workflow_task("forgets-to-yield", False), protected=False)
    sent = await sent_by(workflow_task("forgets-to-yield", True), protected=True)
    assert "ctx.continue_as_new(...) was never yielded, at " in sent and SECRET not in sent


async def test_the_server_gets_the_type_and_a_fixed_sentence() -> None:
    sent = await sent_by(workflow_task("raises", True), protected=True)
    (command,) = json.loads(sent.split(" ", 1)[1])["commands"]
    assert (command["type"], command["exception_type"]) == ("fail_workflow", "CardRefused")
    assert command["message"] == f"CardRefused was raised. {NOT_SENT}"
