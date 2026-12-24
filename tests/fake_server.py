"""What the Server answers to a worker that registers, for tests with a mocked client."""
from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import AsyncMock
from urllib.parse import unquote

import httpx

SERVER_VERSION = "3.77.0"
REGISTRATION_TOKEN = "a" * 32


def accepts_registration(client: Any, answer: Mapping[str, Any] | None = None) -> AsyncMock:
    """Let ``client.register_worker`` answer as the Server does, with no query waiting.

    What a test puts into ``return_value`` replaces the same fields.
    """
    register = AsyncMock(return_value=dict(answer or {}))

    def acknowledge(**registration: Any) -> dict[str, Any]:
        return {
            "worker_id": registration.get("worker_id"), "registered": True,
            "registration_token": REGISTRATION_TOKEN, "server_capabilities": {},
            **register.return_value,
        }

    register.side_effect = acknowledge
    client.register_worker = register
    client.poll_query_task.return_value = None
    return register


def lease_renewal(
    task: Mapping[str, Any], *, server_time: str, lease_expires_at: str | None = None,
) -> dict[str, Any]:
    """The answer of ``POST /api/worker/activity-tasks/{id}/renew-lease`` for a live claim."""
    return {
        "task_id": task["task_id"], "workflow_task_id": task["task_id"],
        "workflow_instance_id": task["workflow_id"], "workflow_run_id": task["run_id"],
        **{key: task[key] for key in ("activity_execution_id", "activity_attempt_id", "attempt_number",
                                      "lease_owner")},
        "lease_renewed": True, "can_continue": True, "cancel_requested": False, "heartbeat_recorded": False,
        "server_time": server_time, "lease_expires_at": lease_expires_at or task["lease_expires_at"], "reason": None,
    }


def server_time(seconds: float = 0) -> str:
    moment = datetime.now(timezone.utc) + timedelta(seconds=seconds)
    return moment.isoformat(timespec="microseconds").replace("+00:00", "Z")


def deregistration(worker_id: str, token: str = REGISTRATION_TOKEN) -> dict[str, Any]:
    return {"worker_id": worker_id, "registration_token": token, "outcome": "deregistered",
            "recovered_workflow_task_count": 0}


def activity_claim(**fields: Any) -> dict[str, Any]:
    """An activity task with everything a claim's lease is checked against."""
    return {
        "task_id": "task", "activity_attempt_id": "attempt", "attempt_number": 1,
        "activity_execution_id": "execution", "workflow_id": "workflow", "run_id": "run",
        "lease_owner": "worker", "task_queue": "queue", "lease_expires_at": server_time(300),
        "payload_codec": "avro", **fields,
    }


def query_status(task: Mapping[str, Any]) -> dict[str, Any]:
    """The answer of ``GET /api/worker/query-tasks/{id}/status`` while the worker holds the claim."""
    return {
        **{key: task[key] for key in ("query_task_id", "query_task_attempt", "lease_owner", "lease_expires_at",
                                      "query_admitted_at", "query_deadline_at")},
        "can_continue": True, "query_task_status": "leased", "reason": None, "server_time": server_time(),
    }


def lifecycle_answer(request: httpx.Request, task: Mapping[str, Any] | None = None) -> httpx.Response | None:
    """The Server's answer to a registration, a deregistration, a lease renewal of the activity
    ``task`` or a status request for the query ``task``; None for other requests."""
    path = request.url.path
    if path.endswith("/worker/register"):
        return httpx.Response(201, json={
            "worker_id": json.loads(request.content)["worker_id"], "registered": True,
            "registration_token": REGISTRATION_TOKEN, "server_capabilities": {},
        })
    if path.endswith("/deregister"):
        return httpx.Response(200, json=deregistration(unquote(path.split("/")[-2])))
    if path.endswith("/renew-lease") and task is not None:
        return httpx.Response(200, json=lease_renewal(
            task, server_time=server_time(), lease_expires_at=server_time(300),
        ))
    if "/query-tasks/" in path and path.endswith("/status") and task is not None:
        return httpx.Response(200, json=query_status(task))
    return None
