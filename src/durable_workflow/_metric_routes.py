"""Bound request labels to reviewed SDK operations, never arbitrary URL values.

Every ``route`` label is one of these literal templates or ``unknown``. A
template names each variable path segment with a placeholder, so workflow,
run, task, worker, session, update and other identifiers never become label
values. The query string and fragment are dropped before matching, and an
empty segment never fills a placeholder.
"""

from __future__ import annotations

UNKNOWN_ROUTE = "unknown"

ROUTES: tuple[str, ...] = (
    "/health",
    "/cluster/info",
    "/activities",
    "/activities/{activity_id}",
    "/namespaces",
    "/namespaces/{name}",
    "/namespaces/{name}/external-storage",
    "/search-attributes",
    "/search-attributes/{name}",
    "/storage/test",
    "/task-queues",
    "/task-queues/{task_queue}",
    "/task-queues/{task_queue}/build-ids",
    "/task-queues/{task_queue}/build-ids/drain",
    "/task-queues/{task_queue}/build-ids/promote",
    "/task-queues/{task_queue}/build-ids/resume",
    "/system/activity-timeouts",
    "/system/activity-timeouts/pass",
    "/system/repair",
    "/system/repair/pass",
    "/system/retention",
    "/system/retention/pass",
    "/workers",
    "/workers/{worker_id}",
    "/worker/register",
    "/worker/heartbeat",
    "/worker/registrations/{worker_id}",
    "/worker/registrations/{worker_id}/deregister",
    "/worker/sessions",
    "/worker/sessions/{session_id}",
    "/worker/sessions/{session_id}/heartbeat",
    "/worker/workflow-tasks/poll",
    "/worker/activity-tasks/poll",
    "/worker/query-tasks/poll",
    "/worker/update-validation-tasks/poll",
    "/worker/workflow-tasks/{task_id}/complete",
    "/worker/workflow-tasks/{task_id}/fail",
    "/worker/workflow-tasks/{task_id}/heartbeat",
    "/worker/workflow-tasks/{task_id}/history",
    "/worker/workflow-tasks/{task_id}/deliver-cancellation",
    "/worker/activity-tasks/{task_id}/complete",
    "/worker/activity-tasks/{task_id}/fail",
    "/worker/activity-tasks/{task_id}/heartbeat",
    "/worker/activity-tasks/{task_id}/status",
    "/worker/activity-tasks/{task_id}/renew-lease",
    "/worker/activity-tasks/{task_id}/acknowledge-cancellation",
    "/worker/query-tasks/{task_id}/complete",
    "/worker/query-tasks/{task_id}/fail",
    "/worker/query-tasks/{task_id}/history",
    "/worker/query-tasks/{task_id}/status",
    "/worker/update-validation-tasks/{task_id}/approve",
    "/worker/update-validation-tasks/{task_id}/history",
    "/worker/update-validation-tasks/{task_id}/reject",
    "/worker/workflow-tasks/{task_id}/cancellation-scopes/open",
    "/worker/workflow-tasks/{task_id}/cancellation-scopes/checkpoint",
    "/worker/workflow-tasks/{task_id}/cancellation-scopes/prepare",
    "/worker/workflow-tasks/{task_id}/cancellation-scopes/deliver",
    "/worker/workflow-tasks/{task_id}/local-activities/checkpoint",
    "/worker/workflow-tasks/{task_id}/local-activities/checkpoint-group",
    "/worker/workflow-tasks/{task_id}/local-activities/prepare",
    "/worker/workflow-tasks/{task_id}/local-activities/recover",
    "/worker/workflow-tasks/{task_id}/local-activities/{activity_attempt_id}/control",
    "/worker/workflow-tasks/{task_id}/local-activities/{activity_attempt_id}/heartbeat",
    "/worker/workflow-tasks/{task_id}/local-activities/{activity_attempt_id}/outcome",
    "/worker/workflow-tasks/{task_id}/local-activities/{activity_attempt_id}/acknowledge-cancellation",
    "/workflows",
    "/workflows/{workflow_id}",
    "/workflows/{workflow_id}/archive",
    "/workflows/{workflow_id}/cancel",
    "/workflows/{workflow_id}/repair",
    "/workflows/{workflow_id}/terminate",
    "/workflows/{workflow_id}/runs",
    "/workflows/{workflow_id}/signal/{name}",
    "/workflows/{workflow_id}/signal-with-start/{name}",
    "/workflows/{workflow_id}/query/{name}",
    "/workflows/{workflow_id}/update/{name}",
    "/workflows/{workflow_id}/updates/{update_id}",
    "/workflows/{workflow_id}/message-streams/{name}/messages",
    "/workflows/{workflow_id}/runs/{run_id}",
    "/workflows/{workflow_id}/runs/{run_id}/history",
    "/workflows/{workflow_id}/runs/{run_id}/history/export",
    "/workflows/{workflow_id}/runs/{run_id}/activities",
    "/workflows/{workflow_id}/runs/{run_id}/signal/{name}",
    "/workflows/{workflow_id}/runs/{run_id}/redrive",
    "/workflows/{workflow_id}/runs/{run_id}/cancel",
    "/workflows/{workflow_id}/runs/{run_id}/streams",
    "/workflows/{workflow_id}/runs/{run_id}/streams/{name}",
    "/workflows/{workflow_id}/runs/{run_id}/streams/{name}/items",
    "/workflows/{workflow_id}/runs/{run_id}/streams/{name}/close",
    "/schedules",
    "/schedules/{schedule_id}",
    "/schedules/{schedule_id}/backfill",
    "/schedules/{schedule_id}/pause",
    "/schedules/{schedule_id}/resume",
    "/schedules/{schedule_id}/trigger",
    "/schedules/{schedule_id}/history",
    "/bridge-adapters/webhook/{adapter}",
    "/service-endpoints/{endpoint_name}/services/{service_name}/operations/{operation_name}/execute",
)
_TEMPLATES = tuple((route, tuple(route[1:].split("/"))) for route in ROUTES)


def route_for_metrics(path: str) -> str:
    """Return the operation template for an SDK request path, or ``unknown``."""
    clean_path = path.split("?", 1)[0].split("#", 1)[0]
    if not clean_path.startswith("/"):
        return UNKNOWN_ROUTE
    parts = tuple(clean_path[1:].split("/"))
    for route, template in _TEMPLATES:
        if len(parts) == len(template) and all(
            expected == actual or expected.startswith("{") and bool(actual)
            for actual, expected in zip(parts, template, strict=True)
        ):
            return route
    return UNKNOWN_ROUTE
