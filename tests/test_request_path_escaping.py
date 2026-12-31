"""Identifiers placed in request paths stay one segment of the named endpoint.

Every SDK call that interpolates an identifier into its request path is driven
through a fake transport with identifiers containing path, query, fragment and
percent characters, whitespace and non-ASCII text. The exact path the
transport receives and the metric route label it produces are asserted for
each family of call sites. Identifiers that no encoding keeps in place (empty,
"." and "..") are refused before any request is sent.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from durable_workflow._cancellation_scope_history import CancellationScopeBudget
from durable_workflow._metric_routes import ROUTES, route_for_metrics
from durable_workflow.client import Client, WorkflowStreamAppendItem
from durable_workflow.metrics import CLIENT_REQUESTS, InMemoryMetrics
from durable_workflow.retry_policy import TransportRetryPolicy
from tests.test_cancellation_scope_boundary import exchange, page

# Caller identifier -> the exact segment the server must receive. Written out
# literally so a change to the escaping rules fails here.
IDENTIFIERS = [
    ("other/terminate?", "other%2Fterminate%3F"),
    ("a/b", "a%2Fb"),
    ("a?b=c", "a%3Fb%3Dc"),
    ("a#b", "a%23b"),
    ("a%2Fb", "a%252Fb"),
    ("a b", "a%20b"),
    ("café-订单", "caf%C3%A9-%E8%AE%A2%E5%8D%95"),
    ("order:1.v_2-~", "order:1.v_2-~"),
]

Call = Callable[[Client, str], Awaitable[Any]]


async def _first_stream_item(client: Client, ident: str) -> None:
    async for _ in client.iter_workflow_stream(ident, ident, ident, wait_seconds=0):
        break


async def _scope_boundary(client: Client, ident: str) -> Any:
    _, _, arguments = exchange()
    return await client.cancellation_scope_boundary_on_claim(
        **{**arguments, "task_id": ident}, budget=CancellationScopeBudget.start(),
    )


async def _scope_delivery(client: Client, ident: str) -> Any:
    # Delivery needs a proved preparation; prove it without the transport so
    # the delivery request is the first one the fake transport sees.
    receipt, history, arguments = exchange()
    client.namespace = history[0]["namespace"]
    budget = CancellationScopeBudget.start()
    replies = [{**receipt, "task_id": ident}, {**page(history), "task_id": ident}]
    with patch.object(client, "_request", new_callable=AsyncMock, side_effect=replies):
        prepared = await client.cancellation_scope_boundary_on_claim(**{**arguments, "task_id": ident}, budget=budget)
    _, _, delivery = exchange(True)
    return await client.cancellation_scope_boundary_on_claim(
        **{**delivery, "task_id": ident}, preparation=prepared, budget=budget,
    )


WORKFLOW_TASK = {"lease_owner": "owner", "workflow_task_attempt": 1}


def _local_activity(operation: str, body: dict[str, Any] | None, *, attempt: bool = False) -> Call:
    def call(client: Client, ident: str) -> Awaitable[Any]:
        return client.prepared_local_activity_operation(
            task_id=ident, operation=operation, body=body, activity_attempt_id=ident if attempt else None,
            **WORKFLOW_TASK,
        )
    return call

ACTIVITY_TASK = {"activity_attempt_id": "attempt-1", "lease_owner": "owner"}
QUERY_TASK = {"lease_owner": "owner", "query_task_attempt": 1}
UPDATE_TASK = {"lease_owner": "owner", "update_validation_attempt": 1}

# (route template, SDK call). Every placeholder in the template receives the
# identifier under test.
FAMILIES: list[tuple[str, Call]] = [
    ("/activities/{activity_id}", lambda c, i: c.describe_activity(i)),
    ("/namespaces/{name}", lambda c, i: c.describe_namespace(i)),
    ("/namespaces/{name}", lambda c, i: c.update_namespace(i, description="d")),
    ("/namespaces/{name}", lambda c, i: c.delete_namespace(i)),
    ("/namespaces/{name}/external-storage", lambda c, i: c.set_namespace_external_storage(i, driver="local")),
    ("/search-attributes/{name}", lambda c, i: c.delete_search_attribute(i)),
    ("/task-queues/{task_queue}", lambda c, i: c.describe_task_queue(i)),
    ("/task-queues/{task_queue}/build-ids", lambda c, i: c.list_task_queue_build_ids(i)),
    ("/task-queues/{task_queue}/build-ids/drain", lambda c, i: c.drain_task_queue_build_id(i, "build-1")),
    ("/task-queues/{task_queue}/build-ids/promote", lambda c, i: c.promote_task_queue_build_id(i, "build-1")),
    ("/task-queues/{task_queue}/build-ids/resume", lambda c, i: c.resume_task_queue_build_id(i, "build-1")),
    ("/workers/{worker_id}", lambda c, i: c.describe_worker(i)),
    ("/workers/{worker_id}", lambda c, i: c.deregister_worker(i)),
    ("/worker/registrations/{worker_id}", lambda c, i: c.deregister_worker_registration(i)),
    ("/worker/registrations/{worker_id}/deregister",
     lambda c, i: c.deregister_worker_registration(i, registration_token="0" * 32)),
    ("/worker/sessions/{session_id}", lambda c, i: c.close_worker_session("worker", i)),
    ("/worker/sessions/{session_id}/heartbeat", lambda c, i: c.renew_worker_session("worker", i, 60)),
    ("/worker/workflow-tasks/{task_id}/complete",
     lambda c, i: c.complete_workflow_task(task_id=i, commands=[{"type": "complete_workflow"}], **WORKFLOW_TASK)),
    ("/worker/workflow-tasks/{task_id}/fail",
     lambda c, i: c.fail_workflow_task(task_id=i, message="m", **WORKFLOW_TASK)),
    ("/worker/workflow-tasks/{task_id}/heartbeat", lambda c, i: c.heartbeat_workflow_task(task_id=i, **WORKFLOW_TASK)),
    ("/worker/workflow-tasks/{task_id}/history",
     lambda c, i: c.workflow_task_history(task_id=i, next_history_page_token="page", **WORKFLOW_TASK)),
    ("/worker/workflow-tasks/{task_id}/deliver-cancellation",
     lambda c, i: c.deliver_workflow_cancellation(
         task_id=i, request_id="r", sequence=1, call_kind="activity", **WORKFLOW_TASK)),
    ("/worker/workflow-tasks/{task_id}/cancellation-scopes/open",
     lambda c, i: c.open_cancellation_scope_on_claim(task_id=i, run_id="run", sequence=1, **WORKFLOW_TASK)),
    ("/worker/workflow-tasks/{task_id}/cancellation-scopes/checkpoint",
     lambda c, i: c.checkpoint_cancellation_scope_prefix_on_claim(
         task_id=i, run_id="run", start_sequence=1, commands=[{"type": "record_side_effect"}], **WORKFLOW_TASK)),
    ("/worker/workflow-tasks/{task_id}/cancellation-scopes/prepare", _scope_boundary),
    ("/worker/workflow-tasks/{task_id}/cancellation-scopes/deliver", _scope_delivery),
    *[(f"/worker/workflow-tasks/{{task_id}}/local-activities/{operation}", _local_activity(operation, body))
      for operation, body in (("checkpoint", {"checkpoint_id": "c"}), ("checkpoint-group", {"checkpoint_id": "c"}),
                              ("prepare", {"sequence": 1}), ("recover", {"sequence": 1}))],
    *[(f"/worker/workflow-tasks/{{task_id}}/local-activities/{{activity_attempt_id}}/{operation}",
       _local_activity(operation, None, attempt=True))
      for operation in ("control", "heartbeat", "outcome", "acknowledge-cancellation")],
    ("/worker/activity-tasks/{task_id}/complete",
     lambda c, i: c.complete_activity_task(task_id=i, result=None, **ACTIVITY_TASK)),
    ("/worker/activity-tasks/{task_id}/fail",
     lambda c, i: c.fail_activity_task(task_id=i, message="m", **ACTIVITY_TASK)),
    ("/worker/activity-tasks/{task_id}/heartbeat", lambda c, i: c.heartbeat_activity_task(task_id=i, **ACTIVITY_TASK)),
    ("/worker/activity-tasks/{task_id}/status", lambda c, i: c.activity_task_status(task_id=i, **ACTIVITY_TASK)),
    ("/worker/activity-tasks/{task_id}/renew-lease",
     lambda c, i: c.renew_activity_task_lease(task_id=i, **ACTIVITY_TASK)),
    ("/worker/activity-tasks/{task_id}/acknowledge-cancellation",
     lambda c, i: c.acknowledge_activity_cancellation(task_id=i, request_id="r", **ACTIVITY_TASK)),
    ("/worker/query-tasks/{task_id}/complete",
     lambda c, i: c.complete_query_task(query_task_id=i, result=None, **QUERY_TASK)),
    ("/worker/query-tasks/{task_id}/fail", lambda c, i: c.fail_query_task(query_task_id=i, message="m", **QUERY_TASK)),
    ("/worker/query-tasks/{task_id}/history",
     lambda c, i: c.observed_task_history("query", {"query_task_id": i, **QUERY_TASK}, "page-2")),
    ("/worker/query-tasks/{task_id}/status", lambda c, i: c.query_task_status(query_task_id=i, **QUERY_TASK)),
    ("/worker/update-validation-tasks/{task_id}/approve",
     lambda c, i: c.approve_update_validation_task(update_validation_task_id=i, **UPDATE_TASK)),
    ("/worker/update-validation-tasks/{task_id}/history",
     lambda c, i: c.observed_task_history(
         "update_validation", {"update_validation_task_id": i, **UPDATE_TASK}, "page-2")),
    ("/worker/update-validation-tasks/{task_id}/reject",
     lambda c, i: c.reject_update_validation_task(
         update_validation_task_id=i, message="m", reason="invalid", **UPDATE_TASK)),
    ("/workflows/{workflow_id}", lambda c, i: c.describe_workflow(i)),
    ("/workflows/{workflow_id}/archive", lambda c, i: c.archive_workflow(i)),
    ("/workflows/{workflow_id}/cancel", lambda c, i: c.cancel_workflow(i)),
    ("/workflows/{workflow_id}/repair", lambda c, i: c.repair_workflow(i)),
    ("/workflows/{workflow_id}/terminate", lambda c, i: c.terminate_workflow(i)),
    ("/workflows/{workflow_id}/runs", lambda c, i: c.list_workflow_runs(i)),
    ("/workflows/{workflow_id}/signal/{name}", lambda c, i: c.signal_workflow(i, i)),
    ("/workflows/{workflow_id}/signal-with-start/{name}",
     lambda c, i: c.signal_with_start(i, i, workflow_type="type", task_queue="queue")),
    ("/workflows/{workflow_id}/query/{name}", lambda c, i: c.query_workflow(i, i)),
    ("/workflows/{workflow_id}/update/{name}", lambda c, i: c.update_workflow(i, i)),
    ("/workflows/{workflow_id}/updates/{update_id}", lambda c, i: c.update_outcome_receipt(i, i)),
    ("/workflows/{workflow_id}/message-streams/{name}/messages",
     lambda c, i: c.append_message_stream(i, i, "message-1")),
    ("/workflows/{workflow_id}/runs/{run_id}", lambda c, i: c.describe_workflow_run(i, i)),
    ("/workflows/{workflow_id}/runs/{run_id}/history", lambda c, i: c.get_history(i, i)),
    ("/workflows/{workflow_id}/runs/{run_id}/history/export", lambda c, i: c.export_history(i, i)),
    ("/workflows/{workflow_id}/runs/{run_id}/activities", lambda c, i: c.get_run_activities(i, i)),
    ("/workflows/{workflow_id}/runs/{run_id}/signal/{name}", lambda c, i: c.signal_workflow(i, i, run_id=i)),
    ("/workflows/{workflow_id}/runs/{run_id}/redrive", lambda c, i: c.redrive_workflow(i, i)),
    ("/workflows/{workflow_id}/runs/{run_id}/cancel",
     lambda c, i: c.cancel_workflow(i, run_id=i)),
    ("/workflows/{workflow_id}/runs/{run_id}/streams", lambda c, i: c.list_workflow_streams(i, i)),
    ("/workflows/{workflow_id}/runs/{run_id}/streams/{name}", lambda c, i: c.describe_workflow_stream(i, i, i)),
    ("/workflows/{workflow_id}/runs/{run_id}/streams/{name}/items",
     lambda c, i: c.append_workflow_stream(i, i, i, [WorkflowStreamAppendItem(payload="x")])),
    ("/workflows/{workflow_id}/runs/{run_id}/streams/{name}/items", _first_stream_item),
    ("/workflows/{workflow_id}/runs/{run_id}/streams/{name}/close", lambda c, i: c.close_workflow_stream(i, i, i)),
    ("/schedules/{schedule_id}", lambda c, i: c.describe_schedule(i)),
    ("/schedules/{schedule_id}", lambda c, i: c.update_schedule(i, note="n")),
    ("/schedules/{schedule_id}", lambda c, i: c.delete_schedule(i)),
    ("/schedules/{schedule_id}/backfill",
     lambda c, i: c.backfill_schedule(i, start_time="2026-01-01T00:00:00Z", end_time="2026-01-02T00:00:00Z")),
    ("/schedules/{schedule_id}/pause", lambda c, i: c.pause_schedule(i)),
    ("/schedules/{schedule_id}/resume", lambda c, i: c.resume_schedule(i)),
    ("/schedules/{schedule_id}/trigger", lambda c, i: c.trigger_schedule(i)),
    ("/schedules/{schedule_id}/history", lambda c, i: c.get_schedule_history(i)),
    ("/bridge-adapters/webhook/{adapter}",
     lambda c, i: c.send_webhook_bridge_event(i, action="start", idempotency_key="k", target={})),
    ("/service-endpoints/{endpoint_name}/services/{service_name}/operations/{operation_name}/execute",
     lambda c, i: c.execute_nexus_operation(i, i, i)),
]


def _expected_path(template: str, segment: str) -> str:
    return "/api/" + "/".join(
        segment if part.startswith("{") else part for part in template[1:].split("/")
    )


class _Recorder:
    def __init__(self) -> None:
        self.paths: list[str] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.raw_path.decode("ascii").split("?", 1)[0]
        if path == "/api/cluster/info":
            # Discovery that admits the capability-gated worker calls.
            return httpx.Response(200, json={"worker_protocol": {"server_capabilities": {
                "activity_lease_renewal": True, "query_task_authority": True,
            }}})
        self.paths.append(path)
        return httpx.Response(200, json={})


@pytest.fixture
async def recorded() -> AsyncIterator[tuple[Client, InMemoryMetrics, _Recorder]]:
    metrics = InMemoryMetrics()
    recorder = _Recorder()
    client = Client(
        "https://runtime.example", token="synthetic-credential", metrics=metrics,
        retry_policy=TransportRetryPolicy(max_attempts=1),
    )
    client._http = httpx.AsyncClient(base_url=client.base_url, transport=httpx.MockTransport(recorder))
    client._runtime_external_payload_transport_resolved = True
    # Capability gates read cluster info first; the paths under test follow them.
    for name in dir(client):
        if name.startswith("_require_") and inspect.iscoroutinefunction(getattr(client, name)):
            setattr(client, name, AsyncMock(return_value=None))
    async with client:
        yield client, metrics, recorder


def _routes(metrics: InMemoryMetrics) -> set[str]:
    return {dict(tags)["route"] for name, tags in metrics.counters if name == CLIENT_REQUESTS}


async def _drive(call: Call, client: Client, ident: str) -> None:
    # Only the outgoing request matters; the fake reply is an empty object that
    # most response parsers reject after the request has been sent.
    with contextlib.suppress(Exception):
        await asyncio.wait_for(call(client, ident), timeout=5)


@pytest.mark.parametrize("ident,segment", IDENTIFIERS, ids=[segment for _, segment in IDENTIFIERS])
@pytest.mark.parametrize("template,call", FAMILIES, ids=[f"{n}:{t}" for n, (t, _) in enumerate(FAMILIES)])
async def test_identifier_is_one_escaped_segment_of_the_named_endpoint(
    template: str, call: Call, ident: str, segment: str,
    recorded: tuple[Client, InMemoryMetrics, _Recorder],
) -> None:
    client, metrics, recorder = recorded
    await _drive(call, client, ident)
    expected = _expected_path(template, segment)
    assert recorder.paths, "no request was sent"
    assert recorder.paths[0] == expected
    assert route_for_metrics(expected[len("/api"):]) == template
    assert template in _routes(metrics)
    assert "unknown" not in _routes(metrics)


@pytest.mark.parametrize("ident", ["", ".", ".."], ids=["empty", "dot", "dot-dot"])
@pytest.mark.parametrize("template,call", FAMILIES, ids=[f"{n}:{t}" for n, (t, _) in enumerate(FAMILIES)])
async def test_identifier_that_cannot_stay_in_place_is_refused_before_sending(
    template: str, call: Call, ident: str, recorded: tuple[Client, InMemoryMetrics, _Recorder],
) -> None:
    client, _, recorder = recorded
    with pytest.raises(ValueError):
        await asyncio.wait_for(call(client, ident), timeout=5)
    assert recorder.paths == []


def test_every_route_with_an_identifier_is_covered() -> None:
    covered = {template for template, _ in FAMILIES}
    assert covered <= set(ROUTES)
    assert {route for route in ROUTES if "{" in route} == covered
