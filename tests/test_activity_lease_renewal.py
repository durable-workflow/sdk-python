from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import httpx
import pytest

from durable_workflow.client import Client


def renewal_client(supported: object = True) -> Client:
    client = Client("http://unused.invalid", worker_token="worker-secret", namespace="17")
    client._cluster_info = {
        "worker_protocol": {"server_capabilities": {"activity_lease_renewal": supported}},
    }
    return client


@pytest.mark.asyncio
async def test_renewal_uses_worker_credentials_and_exact_original_identity() -> None:
    client = renewal_client()
    reply = {"lease_renewed": True, "heartbeat_recorded": False, "server_time": "original-clock"}
    client._request = AsyncMock(return_value=reply)
    try:
        assert await client.renew_activity_task_lease(
            task_id="task/17", activity_attempt_id="attempt0", lease_owner="worker017",
        ) is reply
        client._request.assert_awaited_once_with(
            "POST", "/worker/activity-tasks/task%2F17/renew-lease", worker=True,
            json={"activity_attempt_id": "attempt0", "lease_owner": "worker017"}, timeout=5.0,
        )
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_real_client_transport_preserves_worker_plane_and_namespace() -> None:
    client = renewal_client()
    client._http.request = AsyncMock(return_value=httpx.Response(
        200, json={"lease_renewed": True, "heartbeat_recorded": False},
        request=httpx.Request("POST", "http://unused.invalid/api/worker/activity-tasks/task/renew-lease"),
    ))
    try:
        reply = await client.renew_activity_task_lease(
            task_id="task", activity_attempt_id="attempt", lease_owner="worker",
        )
        assert reply == {"lease_renewed": True, "heartbeat_recorded": False}
        sent = client._http.request.await_args
        assert sent.args == ("POST", "/api/worker/activity-tasks/task/renew-lease")
        assert sent.kwargs["headers"]["Authorization"] == "Bearer worker-secret"
        assert sent.kwargs["headers"]["X-Namespace"] == "17"
        assert sent.kwargs["json"] == {"activity_attempt_id": "attempt", "lease_owner": "worker"}
    finally:
        await client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["task_id", "activity_attempt_id", "lease_owner"])
async def test_empty_claim_identity_is_refused_before_discovery(field: str) -> None:
    client = renewal_client()
    client._runtime_discovery = AsyncMock()
    identity = {"task_id": "task", "activity_attempt_id": "attempt", "lease_owner": "worker", field: ""}
    try:
        with pytest.raises(ValueError, match=field):
            await client.renew_activity_task_lease(**identity)
        client._runtime_discovery.assert_not_awaited()
    finally:
        await client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout", [0, -1, 6, True, float("inf"), float("nan")])
async def test_invalid_window_cannot_disable_or_expand_the_bound(timeout: float) -> None:
    client = renewal_client()
    client._runtime_discovery = AsyncMock()
    try:
        with pytest.raises(ValueError, match="timeout"):
            await client.renew_activity_task_lease(
                task_id="task", activity_attempt_id="attempt", lease_owner="worker", timeout=timeout,
            )
        client._runtime_discovery.assert_not_awaited()
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_a_renewal_ends_with_its_window() -> None:
    client = renewal_client()
    cancelled = asyncio.Event()

    async def held(*args: object, **kwargs: object) -> None:
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    client._request = AsyncMock(side_effect=held)
    try:
        renewal = client.renew_activity_task_lease(
            task_id="task", activity_attempt_id="attempt", lease_owner="worker", timeout=0.02,
        )
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(renewal, timeout=0.5)
        assert cancelled.is_set()
    finally:
        await client.aclose()
