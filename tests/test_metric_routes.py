from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest

from durable_workflow._metric_routes import ROUTES as TEMPLATES
from durable_workflow._metric_routes import route_for_metrics
from durable_workflow.client import Client
from durable_workflow.errors import ServerError
from durable_workflow.metrics import CLIENT_REQUEST_DURATION_SECONDS, CLIENT_REQUESTS, InMemoryMetrics
from durable_workflow.retry_policy import TransportRetryPolicy

ROUTES = [
    ("/workflows/wf-{id}/signal/signal-{id}", "/workflows/{workflow_id}/signal/{name}"),
    ("/workflows/wf-{id}/runs/run-{id}/signal/signal-{id}", "/workflows/{workflow_id}/runs/{run_id}/signal/{name}"),
    ("/workflows/wf-{id}/signal-with-start/signal-{id}", "/workflows/{workflow_id}/signal-with-start/{name}"),
    ("/workflows/wf-{id}/runs/run-{id}/activities", "/workflows/{workflow_id}/runs/{run_id}/activities"),
    ("/workflows/wf-{id}/runs/run-{id}/history/export", "/workflows/{workflow_id}/runs/{run_id}/history/export"),
    ("/workflows/wf-{id}/updates/update-{id}", "/workflows/{workflow_id}/updates/{update_id}"),
    ("/worker/workflow-tasks/task-{id}/complete", "/worker/workflow-tasks/{task_id}/complete"),
    ("/worker/activity-tasks/task-{id}/heartbeat", "/worker/activity-tasks/{task_id}/heartbeat"),
    ("/worker/query-tasks/task-{id}/status", "/worker/query-tasks/{task_id}/status"),
    ("/worker/update-validation-tasks/task-{id}/approve", "/worker/update-validation-tasks/{task_id}/approve"),
    ("/worker/update-validation-tasks/task-{id}/reject", "/worker/update-validation-tasks/{task_id}/reject"),
    ("/worker/registrations/worker-{id}", "/worker/registrations/{worker_id}"),
    ("/worker/sessions/session-{id}/heartbeat", "/worker/sessions/{session_id}/heartbeat"),
    ("/worker/sessions/session-{id}", "/worker/sessions/{session_id}"),
    ("/activities/activity-{id}", "/activities/{activity_id}"),
    ("/workers/worker-{id}", "/workers/{worker_id}"),
    ("/schedules/schedule-{id}/history", "/schedules/{schedule_id}/history"),
    ("/namespaces/namespace-{id}/external-storage", "/namespaces/{name}/external-storage"),
    ("/task-queues/queue-{id}/build-ids/drain", "/task-queues/{task_queue}/build-ids/drain"),
    ("/workflows/wf-{id}/message-streams/stream-{id}/messages",
     "/workflows/{workflow_id}/message-streams/{name}/messages"),
    ("/workflows/wf-{id}/runs/run-{id}/streams/stream-{id}/items",
     "/workflows/{workflow_id}/runs/{run_id}/streams/{name}/items"),
    ("/service-endpoints/endpoint-{id}/services/service-{id}/operations/operation-{id}/execute",
     "/service-endpoints/{endpoint_name}/services/{service_name}/operations/{operation_name}/execute"),
    ("/worker/workflow-tasks/task-{id}/local-activities/attempt-{id}/heartbeat",
     "/worker/workflow-tasks/{task_id}/local-activities/{activity_attempt_id}/heartbeat"),
    ("/unrecognized/private-{id}", "unknown"),
    ("/worker/sessions/session-{id}/unrecognized/private-{id}", "unknown"),
    ("/workflows/wf-{id}/unrecognized/private-{id}", "unknown"),
]


# Every path the SDK sends through its metered request methods, beside the
# label it must produce. Both columns are written out literally so a change to
# a production template, placeholder or literal segment fails here. Variable
# segments end in "-alpha"; the tests swap in other, escaped and empty values.
SDK_REQUEST_PATHS = [
    ("/health", "/health"),
    ("/cluster/info", "/cluster/info"),
    ("/activities", "/activities"),
    ("/activities/activity-alpha", "/activities/{activity_id}"),
    ("/namespaces", "/namespaces"),
    ("/namespaces/tenant-alpha", "/namespaces/{name}"),
    ("/namespaces/tenant-alpha/external-storage", "/namespaces/{name}/external-storage"),
    ("/search-attributes", "/search-attributes"),
    ("/search-attributes/region-alpha", "/search-attributes/{name}"),
    ("/storage/test", "/storage/test"),
    ("/task-queues", "/task-queues"),
    ("/task-queues/queue-alpha", "/task-queues/{task_queue}"),
    ("/task-queues/queue-alpha/build-ids", "/task-queues/{task_queue}/build-ids"),
    ("/task-queues/queue-alpha/build-ids/drain", "/task-queues/{task_queue}/build-ids/drain"),
    ("/task-queues/queue-alpha/build-ids/promote", "/task-queues/{task_queue}/build-ids/promote"),
    ("/task-queues/queue-alpha/build-ids/resume", "/task-queues/{task_queue}/build-ids/resume"),
    ("/system/activity-timeouts", "/system/activity-timeouts"),
    ("/system/activity-timeouts/pass", "/system/activity-timeouts/pass"),
    ("/system/repair", "/system/repair"),
    ("/system/repair/pass", "/system/repair/pass"),
    ("/system/retention", "/system/retention"),
    ("/system/retention/pass", "/system/retention/pass"),
    ("/workers", "/workers"),
    ("/workers/worker-alpha", "/workers/{worker_id}"),
    ("/worker/register", "/worker/register"),
    ("/worker/heartbeat", "/worker/heartbeat"),
    ("/worker/registrations/worker-alpha", "/worker/registrations/{worker_id}"),
    ("/worker/registrations/worker-alpha/deregister", "/worker/registrations/{worker_id}/deregister"),
    ("/worker/sessions", "/worker/sessions"),
    ("/worker/sessions/session-alpha", "/worker/sessions/{session_id}"),
    ("/worker/sessions/session-alpha/heartbeat", "/worker/sessions/{session_id}/heartbeat"),
    ("/worker/workflow-tasks/poll", "/worker/workflow-tasks/poll"),
    ("/worker/activity-tasks/poll", "/worker/activity-tasks/poll"),
    ("/worker/query-tasks/poll", "/worker/query-tasks/poll"),
    ("/worker/update-validation-tasks/poll", "/worker/update-validation-tasks/poll"),
    ("/worker/workflow-tasks/task-alpha/complete", "/worker/workflow-tasks/{task_id}/complete"),
    ("/worker/workflow-tasks/task-alpha/fail", "/worker/workflow-tasks/{task_id}/fail"),
    ("/worker/workflow-tasks/task-alpha/heartbeat", "/worker/workflow-tasks/{task_id}/heartbeat"),
    ("/worker/workflow-tasks/task-alpha/history", "/worker/workflow-tasks/{task_id}/history"),
    ("/worker/workflow-tasks/task-alpha/deliver-cancellation",
     "/worker/workflow-tasks/{task_id}/deliver-cancellation"),
    ("/worker/activity-tasks/task-alpha/complete", "/worker/activity-tasks/{task_id}/complete"),
    ("/worker/activity-tasks/task-alpha/fail", "/worker/activity-tasks/{task_id}/fail"),
    ("/worker/activity-tasks/task-alpha/heartbeat", "/worker/activity-tasks/{task_id}/heartbeat"),
    ("/worker/activity-tasks/task-alpha/status", "/worker/activity-tasks/{task_id}/status"),
    ("/worker/activity-tasks/task-alpha/renew-lease", "/worker/activity-tasks/{task_id}/renew-lease"),
    ("/worker/activity-tasks/task-alpha/acknowledge-cancellation",
     "/worker/activity-tasks/{task_id}/acknowledge-cancellation"),
    ("/worker/query-tasks/task-alpha/complete", "/worker/query-tasks/{task_id}/complete"),
    ("/worker/query-tasks/task-alpha/fail", "/worker/query-tasks/{task_id}/fail"),
    ("/worker/query-tasks/task-alpha/history", "/worker/query-tasks/{task_id}/history"),
    ("/worker/query-tasks/task-alpha/status", "/worker/query-tasks/{task_id}/status"),
    ("/worker/update-validation-tasks/task-alpha/approve", "/worker/update-validation-tasks/{task_id}/approve"),
    ("/worker/update-validation-tasks/task-alpha/history", "/worker/update-validation-tasks/{task_id}/history"),
    ("/worker/update-validation-tasks/task-alpha/reject", "/worker/update-validation-tasks/{task_id}/reject"),
    ("/worker/workflow-tasks/task-alpha/cancellation-scopes/open",
     "/worker/workflow-tasks/{task_id}/cancellation-scopes/open"),
    ("/worker/workflow-tasks/task-alpha/cancellation-scopes/checkpoint",
     "/worker/workflow-tasks/{task_id}/cancellation-scopes/checkpoint"),
    ("/worker/workflow-tasks/task-alpha/cancellation-scopes/prepare",
     "/worker/workflow-tasks/{task_id}/cancellation-scopes/prepare"),
    ("/worker/workflow-tasks/task-alpha/cancellation-scopes/deliver",
     "/worker/workflow-tasks/{task_id}/cancellation-scopes/deliver"),
    ("/worker/workflow-tasks/task-alpha/local-activities/checkpoint",
     "/worker/workflow-tasks/{task_id}/local-activities/checkpoint"),
    ("/worker/workflow-tasks/task-alpha/local-activities/checkpoint-group",
     "/worker/workflow-tasks/{task_id}/local-activities/checkpoint-group"),
    ("/worker/workflow-tasks/task-alpha/local-activities/prepare",
     "/worker/workflow-tasks/{task_id}/local-activities/prepare"),
    ("/worker/workflow-tasks/task-alpha/local-activities/recover",
     "/worker/workflow-tasks/{task_id}/local-activities/recover"),
    ("/worker/workflow-tasks/task-alpha/local-activities/attempt-alpha/control",
     "/worker/workflow-tasks/{task_id}/local-activities/{activity_attempt_id}/control"),
    ("/worker/workflow-tasks/task-alpha/local-activities/attempt-alpha/heartbeat",
     "/worker/workflow-tasks/{task_id}/local-activities/{activity_attempt_id}/heartbeat"),
    ("/worker/workflow-tasks/task-alpha/local-activities/attempt-alpha/outcome",
     "/worker/workflow-tasks/{task_id}/local-activities/{activity_attempt_id}/outcome"),
    ("/worker/workflow-tasks/task-alpha/local-activities/attempt-alpha/acknowledge-cancellation",
     "/worker/workflow-tasks/{task_id}/local-activities/{activity_attempt_id}/acknowledge-cancellation"),
    ("/workflows", "/workflows"),
    ("/workflows/order-alpha", "/workflows/{workflow_id}"),
    ("/workflows/order-alpha/archive", "/workflows/{workflow_id}/archive"),
    ("/workflows/order-alpha/cancel", "/workflows/{workflow_id}/cancel"),
    ("/workflows/order-alpha/repair", "/workflows/{workflow_id}/repair"),
    ("/workflows/order-alpha/terminate", "/workflows/{workflow_id}/terminate"),
    ("/workflows/order-alpha/runs", "/workflows/{workflow_id}/runs"),
    ("/workflows/order-alpha/signal/approve-alpha", "/workflows/{workflow_id}/signal/{name}"),
    ("/workflows/order-alpha/signal-with-start/approve-alpha", "/workflows/{workflow_id}/signal-with-start/{name}"),
    ("/workflows/order-alpha/query/status-alpha", "/workflows/{workflow_id}/query/{name}"),
    ("/workflows/order-alpha/update/confirm-alpha", "/workflows/{workflow_id}/update/{name}"),
    ("/workflows/order-alpha/updates/update-alpha", "/workflows/{workflow_id}/updates/{update_id}"),
    ("/workflows/order-alpha/message-streams/inbox-alpha/messages",
     "/workflows/{workflow_id}/message-streams/{name}/messages"),
    ("/workflows/order-alpha/runs/run-alpha", "/workflows/{workflow_id}/runs/{run_id}"),
    ("/workflows/order-alpha/runs/run-alpha/history", "/workflows/{workflow_id}/runs/{run_id}/history"),
    ("/workflows/order-alpha/runs/run-alpha/history/export", "/workflows/{workflow_id}/runs/{run_id}/history/export"),
    ("/workflows/order-alpha/runs/run-alpha/activities", "/workflows/{workflow_id}/runs/{run_id}/activities"),
    ("/workflows/order-alpha/runs/run-alpha/signal/approve-alpha",
     "/workflows/{workflow_id}/runs/{run_id}/signal/{name}"),
    ("/workflows/order-alpha/runs/run-alpha/redrive", "/workflows/{workflow_id}/runs/{run_id}/redrive"),
    ("/workflows/order-alpha/runs/run-alpha/cancel",
     "/workflows/{workflow_id}/runs/{run_id}/cancel"),
    ("/workflows/order-alpha/runs/run-alpha/streams", "/workflows/{workflow_id}/runs/{run_id}/streams"),
    ("/workflows/order-alpha/runs/run-alpha/streams/progress-alpha",
     "/workflows/{workflow_id}/runs/{run_id}/streams/{name}"),
    ("/workflows/order-alpha/runs/run-alpha/streams/progress-alpha/items",
     "/workflows/{workflow_id}/runs/{run_id}/streams/{name}/items"),
    ("/workflows/order-alpha/runs/run-alpha/streams/progress-alpha/close",
     "/workflows/{workflow_id}/runs/{run_id}/streams/{name}/close"),
    ("/schedules", "/schedules"),
    ("/schedules/schedule-alpha", "/schedules/{schedule_id}"),
    ("/schedules/schedule-alpha/backfill", "/schedules/{schedule_id}/backfill"),
    ("/schedules/schedule-alpha/pause", "/schedules/{schedule_id}/pause"),
    ("/schedules/schedule-alpha/resume", "/schedules/{schedule_id}/resume"),
    ("/schedules/schedule-alpha/trigger", "/schedules/{schedule_id}/trigger"),
    ("/schedules/schedule-alpha/history", "/schedules/{schedule_id}/history"),
    ("/bridge-adapters/webhook/adapter-alpha", "/bridge-adapters/webhook/{adapter}"),
    ("/service-endpoints/endpoint-alpha/services/service-alpha/operations/operation-alpha/execute",
     "/service-endpoints/{endpoint_name}/services/{service_name}/operations/{operation_name}/execute"),
]
SECRET_SUFFIXES = (
    "", "?token=synthetic-query-secret", "#synthetic-fragment-secret",
    "?next_page_token=synthetic-query-secret#synthetic-fragment-secret", "?", "#",
)
UNKNOWN_PATHS = [
    "", "/", "//", "?token=synthetic-query-secret", "workflows", "workflows/order-alpha", "//workflows",
    "/workflows/", "/workflows/order-alpha/", "/api/workflows", "/WORKFLOWS", "/unrecognized/private-alpha",
    "/workflows/order-alpha/unrecognized", "/workflows/order-alpha/runs/run-alpha/query/status-alpha",
    "/workflows/order-alpha/runs/run-alpha/update/confirm-alpha", "/workflows/order-alpha/updates",
    "/worker/sessions/session-alpha/unrecognized/private-alpha", "/worker/activity-tasks/task-alpha/renew",
    "/worker/workflow-tasks/task-alpha/local-activities/attempt-alpha/unrecognized",
    "/schedules/schedule-alpha/history/export", "/health/private-alpha",
]


def _variant(path: str, identifier: str) -> str:
    """Replace every variable segment of a golden path with one identifier."""
    return "/".join(identifier if "-alpha" in segment else segment for segment in path.split("/"))


def test_template_inventory_is_exactly_the_sdk_request_paths() -> None:
    expected = [template for _, template in SDK_REQUEST_PATHS]
    assert len(expected) == len(set(expected)), "each SDK operation has its own template"
    assert len(TEMPLATES) == len(set(TEMPLATES))
    assert sorted(TEMPLATES) == sorted(expected)


def test_templates_are_placeholders_or_literal_segments() -> None:
    for template in TEMPLATES:
        assert template.startswith("/") and "?" not in template and "#" not in template
        for segment in template[1:].split("/"):
            assert segment, template
            if "{" in segment or "}" in segment:
                assert segment.startswith("{") and segment.endswith("}"), template
                assert segment[1:-1].replace("_", "").isalpha() and segment[1:-1].islower(), template


def test_no_two_templates_can_claim_the_same_path() -> None:
    def unify(left: str, right: str) -> bool:
        a, b = left[1:].split("/"), right[1:].split("/")
        return len(a) == len(b) and all(
            x == y or x.startswith("{") or y.startswith("{") for x, y in zip(a, b, strict=True)
        )

    overlaps = [(a, b) for i, a in enumerate(TEMPLATES) for b in TEMPLATES[i + 1:] if unify(a, b)]
    assert overlaps == []


@pytest.mark.parametrize("path,expected", SDK_REQUEST_PATHS, ids=[template for _, template in SDK_REQUEST_PATHS])
def test_sdk_request_path_maps_to_its_literal_template(path: str, expected: str) -> None:
    # Two ordinary IDs, escaped IDs carrying "/", "?" and "#", and IDs that
    # spell a literal segment of another template all produce one label.
    identifiers = (
        "order-alpha", "order-beta", "order%2Fbeta%3Ftoken%3Dsynthetic-secret%23fragment", "%20",
        "poll", "runs", "{workflow_id}",
    )
    for identifier in identifiers:
        for suffix in SECRET_SUFFIXES:
            assert route_for_metrics(_variant(path, identifier) + suffix) == expected
    segments = path.split("/")
    for index, segment in enumerate(segments):
        if "-alpha" in segment:
            empty = "/".join(segments[:index] + [""] + segments[index + 1:])
            for suffix in SECRET_SUFFIXES:
                assert route_for_metrics(empty + suffix) == "unknown", empty


@pytest.mark.parametrize("path", UNKNOWN_PATHS)
def test_unrecognized_paths_use_the_bounded_fallback(path: str) -> None:
    for suffix in SECRET_SUFFIXES:
        assert route_for_metrics(path + suffix) == "unknown"


@pytest.fixture
async def instrumented_client() -> AsyncIterator[tuple[Client, InMemoryMetrics]]:
    metrics = InMemoryMetrics()
    client = Client(
        "https://runtime.example", token="synthetic-credential", metrics=metrics,
        retry_policy=TransportRetryPolicy(max_attempts=1),
    )
    client._http = httpx.AsyncClient(
        base_url=client.base_url, transport=httpx.MockTransport(lambda _: httpx.Response(200, json={})),
    )
    client._runtime_external_payload_transport_resolved = True
    async with client:
        yield client, metrics


@pytest.mark.parametrize("path,expected", ROUTES)
async def test_request_emissions_have_bounded_routes(
    path: str, expected: str, instrumented_client: tuple[Client, InMemoryMetrics],
) -> None:
    client, metrics = instrumented_client
    for identifier in ("synthetic-a", "synthetic-b"):
        actual = path.replace("{id}", identifier) + "?token=synthetic-query-secret&cursor=" + identifier
        await client._request("POST", actual, json={})
    tags = {"method": "POST", "route": expected, "plane": "control", "status_code": "200", "outcome": "ok"}
    assert metrics.counter_value(CLIENT_REQUESTS, tags) == 2
    assert len(metrics.observations(CLIENT_REQUEST_DURATION_SECONDS, tags)) == 2
    assert len(metrics.counters) == len(metrics.histograms) == 1
    assert "synthetic-" not in repr(metrics.counters)


@pytest.mark.parametrize("kind", ["workflow", "activity", "query", "update-validation"])
async def test_static_poll_route_is_distinct_from_a_task(
    kind: str, instrumented_client: tuple[Client, InMemoryMetrics],
) -> None:
    client, metrics = instrumented_client
    await client._request("POST", f"/worker/{kind}-tasks/poll", worker=True, json={})
    tags = {"method": "POST", "route": f"/worker/{kind}-tasks/poll", "plane": "worker",
            "status_code": "200", "outcome": "ok"}
    assert metrics.counter_value(CLIENT_REQUESTS, tags) == 1


@pytest.mark.parametrize("failure", [False, True], ids=["success", "http-failure"])
async def test_public_worker_apis_do_not_emit_task_or_session_ids(
    failure: bool, instrumented_client: tuple[Client, InMemoryMetrics],
) -> None:
    client, metrics = instrumented_client
    if failure:
        await client._http.aclose()
        client._http = httpx.AsyncClient(base_url=client.base_url, transport=httpx.MockTransport(
            lambda _: httpx.Response(503, json={"reason": "unavailable"}),
        ))
    for identifier in ("synthetic-a", "synthetic-b"):
        calls = [
            client.approve_update_validation_task(
                update_validation_task_id=identifier, lease_owner="synthetic-worker", update_validation_attempt=1,
            ),
            client.reject_update_validation_task(
                update_validation_task_id=identifier, lease_owner="synthetic-worker", update_validation_attempt=1,
                message="synthetic-payload-secret", reason="invalid",
            ),
            client.renew_worker_session("synthetic-worker", identifier, 120),
            client.close_worker_session("synthetic-worker", identifier),
        ]
        for call in calls:
            if failure:
                with pytest.raises(ServerError):
                    await call
            else:
                await call
    routes = {dict(tags)["route"] for _, tags in metrics.counters}
    assert routes == {
        "/worker/update-validation-tasks/{task_id}/approve", "/worker/update-validation-tasks/{task_id}/reject",
        "/worker/sessions/{session_id}/heartbeat", "/worker/sessions/{session_id}",
    }
    assert all(count == 2 for count in metrics.counters.values())
    assert "synthetic-" not in repr(metrics.counters)


async def test_transport_failure_uses_the_same_bounded_route(
    instrumented_client: tuple[Client, InMemoryMetrics],
) -> None:
    client, metrics = instrumented_client

    def unavailable(request: httpx.Request) -> Any:
        raise httpx.ConnectError("synthetic-transport-secret", request=request)

    await client._http.aclose()
    client._http = httpx.AsyncClient(base_url=client.base_url, transport=httpx.MockTransport(unavailable))
    for identifier in ("synthetic-a", "synthetic-b"):
        polling = client.renew_worker_session("worker", identifier, 120)
        with pytest.raises(httpx.ConnectError):
            await polling
    assert len(metrics.counters) == 1
    assert "synthetic-" not in repr(metrics.counters)
