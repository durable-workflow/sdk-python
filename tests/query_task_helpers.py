"""Query deliveries as the Server sends them."""

from typing import Any
from unittest.mock import AsyncMock, NonCallableMock

from durable_workflow import Worker
from tests.fake_server import query_status, server_time


def query_task_delivery(task: dict[str, Any], *, worker_id: str, task_queue: str) -> dict[str, Any]:
    deadline = server_time(60)
    return {"query_task_id": "query-1", "query_task_attempt": 1, "lease_owner": worker_id, "task_queue": task_queue,
            "lease_expires_at": deadline, "query_admitted_at": server_time(), "query_deadline_at": deadline,
            "server_time": server_time(), **task}


def leased_query_task(worker: Worker, task: dict[str, Any]) -> dict[str, Any]:
    delivery = query_task_delivery(task, worker_id=worker.worker_id, task_queue=worker.task_queue)
    if isinstance(worker.client, NonCallableMock):
        worker.client.query_task_status = AsyncMock(side_effect=lambda **_: query_status(delivery))
    return delivery
