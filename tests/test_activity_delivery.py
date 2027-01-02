"""Provisional activity delivery (``activity_delivery_release_v1``) and Avro JSON activity arguments.

The server contracts are ``activity-delivery-admission.md`` and
``avro-json-activity-poll.md`` in durable-workflow/server. These tests drive
the public client and worker methods against a fake Server and read the
request bodies on the wire.
"""
from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import pytest

from durable_workflow import PayloadProtection, Worker, _activity_delivery, _avro, _avro_json_transport, activity
from durable_workflow._activity_lease import current_activity_authority
from tests.test_avro_json import (
    ADVERTISED,
    ADVERTISED_V2,
    TOKEN,
    FakeServer,
    avro_json,
    client_for,
    v2_vectors,
)

DELIVERY = _activity_delivery.CAPABILITY
ARGUMENTS_V1 = "avro_json_activity_arguments_v1"
ARGUMENTS_V2 = _avro_json_transport.ACTIVITY_ARGUMENTS
POLL = "/worker/activity-tasks/poll"
ADMIT = "/worker/activity-tasks/at-1/admit"
RELEASE = "/worker/activity-tasks/at-1/release"
SERVER_TIME = "2026-12-14T10:00:00.000000Z"


def at(offset: float) -> str:
    instant = datetime(2026, 12, 14, 10, tzinfo=timezone.utc) + timedelta(seconds=offset)
    return instant.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class DeliveryServer(FakeServer):
    """A fake Native that advertises provisional delivery and Avro JSON arguments."""

    def __init__(self, *, arguments: tuple[int, ...] = (1, 2)) -> None:
        super().__init__()
        self.arguments = arguments

    def cluster_info(self) -> dict[str, Any]:
        info = super().cluster_info()
        capabilities = info["worker_protocol"]["server_capabilities"]
        capabilities[DELIVERY] = {**ADVERTISED, "receipt_retention_seconds": 600}
        if 1 in self.arguments:
            capabilities[ARGUMENTS_V1] = dict(ADVERTISED)
        if 2 in self.arguments:
            capabilities[ARGUMENTS_V2] = dict(ADVERTISED_V2)
        return info


def reserved(arguments: Any = None, *, lease: float = 300.0, owner: str = "worker") -> dict[str, Any]:
    task = {
        "task_id": "at-1", "workflow_id": "wf", "run_id": "run-1", "workflow_instance_id": "wf",
        "workflow_run_id": "run-1", "namespace": "default", "queue": "queue", "task_queue": "queue",
        "lease_owner": owner, "lease_expires_at": at(lease), "activity_execution_id": "act-1",
        "activity_attempt_id": "attempt-1", "attempt_number": 1, "activity_type": "greet",
        "idempotency_key": "act-1", "payload_codec": "avro", "admission_required": True, "deadlines": {},
        "arguments": arguments if arguments is not None else {"codec": "avro", "blob": _avro.encode([])},
    }
    return {"task": task, "poll_status": "leased", "server_time": SERVER_TIME}


def admitted(**overrides: Any) -> dict[str, Any]:
    return {"task_id": "at-1", "activity_attempt_id": "attempt-1", "lease_owner": "worker", "attempt_number": 1,
            "outcome": "admitted", "lease_expires_at": at(301), "deadlines": {"start_to_close": at(600)},
            **overrides}


RELEASED = {"task_id": "at-1", "activity_attempt_id": "attempt-1", "lease_owner": "worker", "outcome": "released"}


async def registered(server: FakeServer, *, activities: list[Any] | None = None,
                     **options: Any) -> tuple[Any, Worker]:
    client = client_for(server, **options)
    worker = Worker(client, task_queue="queue", worker_id="worker",
                    activities=activities if activities is not None else [greet])
    await worker._register()
    return client, worker


seen: list[list[str]] = []


@activity.defn(name="greet")
async def greet(person: dict[str, Any]) -> str:
    seen.append(list(person))
    return "ok"


# Negotiation ----------------------------------------------------------------


async def test_an_activity_worker_negotiates_provisional_delivery_by_default() -> None:
    server = DeliveryServer()
    client, _ = await registered(server)
    async with client:
        (registration,) = server.bodies("/worker/register")
        assert DELIVERY in registration["capabilities"]
        # Binary unless the client opts in to Avro JSON.
        assert ARGUMENTS_V2 not in registration["capabilities"]
        assert ARGUMENTS_V1 not in registration["capabilities"]
        assert client.activity_delivery_negotiated("worker")
        assert client._activity_delivery_tokens == {"worker": TOKEN}
        await client.poll_activity_task(worker_id="worker", task_queue="queue", timeout=1)
    assert "registration_token" not in server.bodies(POLL)[0]


async def test_a_workflow_only_worker_does_not_list_it() -> None:
    from tests.test_avro_json import Greeter

    server = DeliveryServer()
    client = client_for(server)
    async with client:
        worker = Worker(client, task_queue="queue", worker_id="worker", workflows=[Greeter])
        await worker._register()
    (registration,) = server.bodies("/worker/register")
    assert DELIVERY not in registration["capabilities"]
    assert client._activity_delivery_tokens == {}


@pytest.mark.parametrize("reply", [
    {"capabilities": []},
    {"task_queue": "other"},
    {"namespace": "other"},
], ids=["not_echoed", "queue", "namespace"])
async def test_only_an_exact_confirmation_negotiates_it(reply: dict[str, Any]) -> None:
    server = DeliveryServer()
    server.registration = reply
    client, _ = await registered(server, avro_json=True)
    async with client:
        pass
    assert client._activity_delivery_tokens == {}
    assert client._avro_json_argument_tokens == {}


# Admission -------------------------------------------------------------------


async def test_a_reserved_delivery_is_admitted_before_it_is_returned() -> None:
    server = DeliveryServer()
    server.answers[POLL] = reserved()
    server.answers[ADMIT] = admitted()
    client, _ = await registered(server)
    async with client:
        answer = await client.poll_activity_task(worker_id="worker", task_queue="queue", timeout=1)
    assert server.bodies(ADMIT) == [{
        "activity_attempt_id": "attempt-1", "lease_owner": "worker", "registration_token": TOKEN,
    }]
    assert server.bodies(RELEASE) == []
    assert answer["activity_attempt_id"] == "attempt-1" and answer["attempt_number"] == 1
    assert "admission_required" not in answer
    assert answer["lease_expires_at"] == at(301)
    assert answer["deadlines"] == {"start_to_close": at(600)}


async def test_a_draining_worker_releases_the_delivery_instead() -> None:
    server = DeliveryServer()
    server.answers[POLL] = reserved()
    server.answers[RELEASE] = RELEASED
    client, _ = await registered(server)
    async with client:
        answer = await client.poll_activity_task(worker_id="worker", task_queue="queue", timeout=1,
                                                 release_provisional=lambda: True)
    assert answer is None
    assert server.bodies(ADMIT) == []
    assert server.bodies(RELEASE) == [{
        "activity_attempt_id": "attempt-1", "lease_owner": "worker", "registration_token": TOKEN,
    }]


@pytest.mark.parametrize("refusal", [
    httpx.Response(409, json={"reason": "stale_activity_delivery"}),
    httpx.Response(409, json={"reason": "activity_deadline_expired"}),
    httpx.Response(409, json={"reason": "activity_delivery_cancelled"}),
    httpx.Response(404, json={"reason": "task_not_found"}),
])
async def test_a_refused_admission_runs_nothing_and_says_why(
    refusal: httpx.Response, caplog: pytest.LogCaptureFixture,
) -> None:
    server = DeliveryServer()
    server.answers[POLL] = reserved()
    server.refuse = lambda path, body: refusal if path == ADMIT else None
    client, _ = await registered(server)
    async with client:
        for _ in range(2):  # The Server offers it again.
            assert await client.poll_activity_task(worker_id="worker", task_queue="queue", timeout=1) is None
    assert len(server.bodies(ADMIT)) == 2
    (warning,) = [record for record in caplog.records if record.levelname == "WARNING"]
    assert warning.getMessage() == (
        "the Server refused to start activity greet (workflow wf, run run-1, attempt 1): "
        f"{refusal.json()['reason']}. It didn't run"
    )


async def test_an_ambiguous_admission_is_resent_once_with_the_same_fence() -> None:
    server = DeliveryServer()
    server.answers[POLL] = reserved()
    server.answers[ADMIT] = admitted()
    outages = [httpx.Response(503, json={"reason": "backend_unavailable"})]
    server.refuse = lambda path, body: outages.pop() if path == ADMIT and outages else None
    client, _ = await registered(server)
    async with client:
        answer = await client.poll_activity_task(worker_id="worker", task_queue="queue", timeout=1)
    first, second = server.bodies(ADMIT)
    assert first == second
    assert answer["lease_expires_at"] == at(301)


async def test_a_slow_server_does_not_cost_the_attempt() -> None:
    server = DeliveryServer()
    server.answers[POLL] = reserved()
    server.answers[ADMIT] = admitted()
    outages = [httpx.Response(503, json={"reason": "backend_unavailable"}) for _ in range(3)]
    server.refuse = lambda path, body: outages.pop() if path == ADMIT and outages else None
    client, _ = await registered(server)
    async with client:
        answer = await client.poll_activity_task(worker_id="worker", task_queue="queue", timeout=1)
    assert answer["lease_expires_at"] == at(301)
    assert len(server.bodies(ADMIT)) == 4


async def test_a_stopping_worker_asks_for_an_admission_twice() -> None:
    server = DeliveryServer()
    server.answers[POLL] = reserved()
    server.refuse = lambda path, body: (
        httpx.Response(503, json={"reason": "backend_unavailable"}) if path == ADMIT else None)
    client, _ = await registered(server)
    async with client:
        answer = await client.poll_activity_task(
            worker_id="worker", task_queue="queue", timeout=1,
            # The worker starts to stop while its first admission is on the way.
            release_provisional=lambda: bool(server.bodies(ADMIT)),
        )
    assert answer is None
    assert len(server.bodies(ADMIT)) == 2


@pytest.mark.parametrize("repeat", [
    httpx.Response(200, json=admitted()),
    httpx.Response(409, json={"reason": "stale_activity_delivery"}),
])
async def test_only_the_server_says_that_a_delivery_is_lost(repeat: httpx.Response) -> None:
    """The process stood still after it had asked, until the reservation was over."""
    server = DeliveryServer()
    server.answers[POLL] = reserved(lease=0.2)
    client, _ = await registered(server)
    send = client._http.request
    asked = 0

    async def frozen(method: str, url: str, **options: Any) -> httpx.Response:
        nonlocal asked
        if url.endswith("/renew-lease"):
            raise httpx.ReadTimeout("")
        if not url.endswith("/admit"):
            return await send(method, url, **options)
        asked += 1
        if asked == 1:
            await asyncio.sleep(0.4)
            raise httpx.ReadTimeout("")
        return httpx.Response(repeat.status_code, json=repeat.json(), request=httpx.Request(method, url))

    client._http.request = frozen  # type: ignore[method-assign]
    began = time.monotonic()
    async with client:
        answer = await client.poll_activity_task(worker_id="worker", task_queue="queue", timeout=5)
    assert asked == 2
    if repeat.status_code == 409:
        assert answer is None
        return
    assert answer is not None
    assert answer["lease_expires_at"] == at(301)
    # The lease counts from the poll's answer, so the time that the process stood still is over.
    authority = current_activity_authority.get()
    assert authority is not None
    assert authority.lease_until - began == pytest.approx(301, abs=0.2)


async def test_a_poll_that_waited_for_longer_than_the_reservation_lasts_is_admitted() -> None:
    """In a cleanup the reservation lasts 10 seconds at most, and a poll stays open for about 30."""
    server = DeliveryServer()
    server.answers[POLL] = reserved(lease=0.5)
    server.answers[ADMIT] = admitted()
    client, _ = await registered(server)
    send = client._http.request

    async def after_a_wait(method: str, url: str, **options: Any) -> httpx.Response:
        if url.endswith(POLL):
            await asyncio.sleep(0.8)
        return await send(method, url, **options)

    client._http.request = after_a_wait  # type: ignore[method-assign]
    async with client:
        answer = await client.poll_activity_task(worker_id="worker", task_queue="queue", timeout=5)
    assert answer is not None and answer["lease_expires_at"] == at(301)
    assert len(server.bodies(ADMIT)) == 1


@pytest.mark.parametrize("receipt", [
    admitted(outcome="released"),
    admitted(activity_attempt_id="attempt-2"),
    admitted(lease_owner="other"),
    admitted(task_id="at-2"),
    admitted(attempt_number=2),
    admitted(lease_expires_at=None),
    admitted(deadlines=None),
], ids=["outcome", "attempt", "owner", "task", "number", "lease", "deadlines"])
async def test_an_invalid_grant_runs_nothing(receipt: dict[str, Any]) -> None:
    server = DeliveryServer()
    server.answers[POLL] = reserved()
    server.answers[ADMIT] = receipt
    client, _ = await registered(server)
    async with client:
        assert await client.poll_activity_task(worker_id="worker", task_queue="queue", timeout=1) is None


@pytest.mark.parametrize("answer", [
    reserved(owner="other"),
    {**reserved(), "task": {**reserved()["task"], "activity_attempt_id": ""}},
    {**reserved(), "task": {**reserved()["task"], "attempt_number": 0}},
], ids=["owner", "attempt_id", "attempt_number"])
async def test_an_invalid_delivery_is_never_admitted(answer: dict[str, Any]) -> None:
    server = DeliveryServer()
    server.answers[POLL] = answer
    client, _ = await registered(server)
    async with client:
        assert await client.poll_activity_task(worker_id="worker", task_queue="queue", timeout=1) is None
    assert server.bodies(ADMIT) == []


async def test_a_delivery_without_a_negotiated_registration_is_never_admitted() -> None:
    server = DeliveryServer()
    server.registration = {"capabilities": []}
    server.answers[POLL] = reserved()
    client, _ = await registered(server)
    async with client:
        assert await client.poll_activity_task(worker_id="worker", task_queue="queue", timeout=1) is None
    assert server.bodies(ADMIT) == []


def test_the_admitted_lease_is_measured_from_the_time_of_the_admission() -> None:
    delivery = _activity_delivery.Delivery.from_answer(reserved(), "worker")
    # Without the length of a limit, the poll's server time is the nearest one before the admission.
    assert delivery.lease_reference({}, {"start_to_close": at(600)}) == SERVER_TIME
    # The admitting Server's clock can be behind the one that answered the poll.
    for admitted in (-2, 0.25):
        for limit in ("heartbeat", "start_to_close"):
            task = {"retry_policy": {f"{limit}_timeout": 30}}
            assert delivery.lease_reference(task, {limit: at(admitted + 30)}) == at(admitted)


async def test_an_admitted_heartbeat_activity_confirms_its_lease_from_the_admission_instant() -> None:
    server = DeliveryServer()
    answer = reserved()
    answer["task"]["retry_policy"] = {"heartbeat_timeout": 30}
    server.answers[POLL] = answer
    server.answers[ADMIT] = admitted(deadlines={"heartbeat": at(30.5), "start_to_close": at(600)})
    client, _ = await registered(server)
    async with client:
        task = await client.poll_activity_task(worker_id="worker", task_queue="queue", timeout=1)
    assert task["deadlines"]["heartbeat"] == at(30.5)


# Avro JSON activity arguments ------------------------------------------------


async def test_an_avro_json_worker_asks_for_v2_arguments_and_reads_member_order() -> None:
    server = DeliveryServer()
    server.answers[POLL] = reserved(avro_json([{"b": 1, "a": 2}]))
    server.answers[ADMIT] = admitted()
    client, worker = await registered(server, avro_json=True)
    async with client:
        (registration,) = server.bodies("/worker/register")
        assert DELIVERY in registration["capabilities"] and ARGUMENTS_V2 in registration["capabilities"]
        assert ARGUMENTS_V1 not in registration["capabilities"]
        assert client._avro_json_argument_tokens == {"worker": TOKEN}
        task = await client.poll_activity_task(worker_id="worker", task_queue="queue", timeout=1)
        # The stored binary, maps in the order their members arrived.
        assert task["arguments"]["codec"] == "avro"
        assert list(_avro.decode(task["arguments"]["blob"])[0]) == ["b", "a"]
        seen.clear()
        server.answers["/worker/activity-tasks/at-1/complete"] = {"recorded": True}
        assert await worker._run_activity_task(task) == "completed"
        assert seen == [["b", "a"]]
    # The projection is granted only on a poll that names its registration.
    assert server.bodies(POLL)[0]["registration_token"] == TOKEN
    (completion,) = server.bodies("/worker/activity-tasks/at-1/complete")
    assert completion["activity_attempt_id"] == "attempt-1"


@pytest.mark.parametrize("case", [
    "not_opted_in", "v1_only", "not_advertised", "not_confirmed", "not_echoed", "protected",
])
async def test_v2_arguments_need_the_opt_in_both_descriptors_and_the_acknowledgement(case: str) -> None:
    arguments = {"v1_only": (1,), "not_advertised": ()}.get(case, (1, 2))
    server = DeliveryServer(arguments=arguments)
    if case == "not_confirmed":
        server.registration = {"server_capabilities": {DELIVERY: {"supported": True, "version": 1}}}
    if case == "not_echoed":
        server.registration = {"capabilities": [DELIVERY]}
    options: dict[str, Any] = {} if case == "not_opted_in" else {"avro_json": True}
    if case == "protected":
        options["payload_protection"] = PayloadProtection(keys={"k": b"\x01" * 32}, active_key_id="k")
    client, _ = await registered(server, **options)
    async with client:
        await client.poll_activity_task(worker_id="worker", task_queue="queue", timeout=1)
    (registration,) = server.bodies("/worker/register")
    flags = registration["capabilities"]
    assert ARGUMENTS_V1 not in flags
    assert (ARGUMENTS_V2 in flags) is (case in {"not_confirmed", "not_echoed"})
    assert client._avro_json_argument_tokens == {}
    assert "registration_token" not in server.bodies(POLL)[0]


async def test_binary_arguments_are_still_accepted_after_opting_in() -> None:
    server = DeliveryServer()
    server.answers[POLL] = reserved(serializer_envelope := {"codec": "avro", "blob": _avro.encode([{"b": 1}])})
    server.answers[ADMIT] = admitted()
    client, _ = await registered(server, avro_json=True)
    async with client:
        task = await client.poll_activity_task(worker_id="worker", task_queue="queue", timeout=1)
    assert task["arguments"] == serializer_envelope


@pytest.mark.parametrize("case", v2_vectors()["valid"], ids=lambda case: case["id"])
async def test_shared_v2_vectors_arrive_as_their_stored_bytes(case: dict[str, Any]) -> None:
    server = DeliveryServer()
    server.answers[POLL] = reserved({"codec": "avro-json", "value": json.loads(case["avro_json"])})
    server.answers[ADMIT] = admitted()
    client, _ = await registered(server, avro_json=True)
    async with client:
        task = await client.poll_activity_task(worker_id="worker", task_queue="queue", timeout=1)
    assert task["arguments"] == {"codec": "avro", "blob": case["wire_base64"]}


async def test_deregistration_forgets_the_delivery_and_argument_tokens() -> None:
    server = DeliveryServer()
    server.answers["/worker/registrations/worker/deregister"] = {
        "worker_id": "worker", "outcome": "deregistered", "recovered_workflow_task_count": 0,
        "registration_token": TOKEN,
    }
    client, _ = await registered(server, avro_json=True)
    async with client:
        await client.deregister_worker_registration("worker", registration_token=TOKEN)
    assert client._activity_delivery_tokens == {} and client._avro_json_argument_tokens == {}
