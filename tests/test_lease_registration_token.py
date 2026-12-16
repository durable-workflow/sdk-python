"""A lease owner and attempt are visible to other workers, so lease requests carry
the owner's registration token once its registration acknowledged server support."""

from __future__ import annotations

import pytest

from durable_workflow.client import Client
from durable_workflow.worker import _server_supports_lease_registration_token

TOKEN = "0123456789abcdef0123456789abcdef"

LEASE_PATHS = [
    "/worker/workflow-tasks/t-1/complete", "/worker/workflow-tasks/t-1/fail",
    "/worker/workflow-tasks/t-1/heartbeat", "/worker/workflow-tasks/t-1/history",
    "/worker/workflow-tasks/t-1/deliver-cancellation",
    "/worker/workflow-tasks/t-1/cancellation-scopes/open", "/worker/workflow-tasks/t-1/cancellation-scopes/prepare",
    "/worker/workflow-tasks/t-1/cancellation-scopes/deliver",
    "/worker/workflow-tasks/t-1/cancellation-scopes/checkpoint",
    "/worker/activity-tasks/t-1/complete", "/worker/activity-tasks/t-1/fail",
    "/worker/activity-tasks/t-1/heartbeat", "/worker/activity-tasks/t-1/renew-lease",
    "/worker/activity-tasks/t-1/acknowledge-cancellation",
    "/worker/activity-tasks/t-1/continuation/history", "/worker/activity-tasks/t-1/continuation/complete",
    "/worker/query-tasks/q-1/complete", "/worker/query-tasks/q-1/fail",
    "/worker/update-validation-tasks/t-1/approve", "/worker/update-validation-tasks/t-1/reject",
    "/worker/workflow-tasks/t-1/local-activities/prepare", "/worker/workflow-tasks/t-1/local-activities/recover",
    "/worker/workflow-tasks/t-1/local-activities/checkpoint",
    "/worker/workflow-tasks/t-1/local-activities/checkpoint-group",
    "/worker/workflow-tasks/t-1/local-activities/a-1/control",
    "/worker/workflow-tasks/t-1/local-activities/a-1/heartbeat",
    "/worker/workflow-tasks/t-1/local-activities/a-1/outcome",
    "/worker/workflow-tasks/t-1/local-activities/a-1/acknowledge-cancellation",
]


def _client() -> Client:
    client = Client("http://127.0.0.1:9", token="test-token")
    client._set_lease_registration_token("worker-a", TOKEN)
    return client


@pytest.mark.parametrize("path", LEASE_PATHS)
def test_each_lease_request_carries_the_owners_token(path: str) -> None:
    body = {"lease_owner": "worker-a"}
    assert _client()._with_lease_credential("POST", path, body) == {**body, "registration_token": TOKEN}


def test_the_token_follows_the_owner_and_only_lease_paths() -> None:
    client = _client()
    other = {"lease_owner": "worker-b"}
    assert client._with_lease_credential("POST", LEASE_PATHS[0], other) == other
    for path in ["/worker/workflow-tasks/poll", "/worker/activity-tasks/poll", "/worker/activity-tasks/t-1/status"]:
        assert "registration_token" not in client._with_lease_credential("POST", path, {"lease_owner": "worker-a"})
    explicit = {"lease_owner": "worker-a", "registration_token": "f" * 32}
    assert client._with_lease_credential("POST", LEASE_PATHS[0], explicit) == explicit
    client._set_lease_registration_token("worker-a", None)
    owned = {"lease_owner": "worker-a"}
    assert client._with_lease_credential("POST", LEASE_PATHS[0], owned) == owned


def test_fleet_heartbeat_and_worker_sessions_carry_the_workers_token() -> None:
    client = _client()
    for method, path in [("POST", "/worker/heartbeat"), ("POST", "/worker/sessions"),
                         ("POST", "/worker/sessions/s-1/heartbeat"), ("DELETE", "/worker/sessions/s-1")]:
        assert client._with_lease_credential(method, path, {"worker_id": "worker-a"}) == {
            "worker_id": "worker-a", "registration_token": TOKEN}, (method, path)
    assert "registration_token" not in client._with_lease_credential(
        "DELETE", "/worker/sessions/s-1/heartbeat", {"worker_id": "worker-a"})
    assert "registration_token" not in client._with_lease_credential(
        "POST", "/worker/sessions", {"worker_id": "worker-b"})


def test_the_worker_sends_tokens_only_to_a_server_that_advertises_them() -> None:
    descriptor = {"supported": True, "field": "registration_token"}
    advertised = {"server_capabilities": {"lease_registration_token": descriptor}}
    assert _server_supports_lease_registration_token(advertised)
    assert not _server_supports_lease_registration_token({"server_capabilities": {}})
    assert not _server_supports_lease_registration_token(
        {"server_capabilities": {"lease_registration_token": {"supported": True, "field": "other"}}})
    assert not _server_supports_lease_registration_token(None)


async def test_the_query_thread_client_proves_query_completions_with_the_workers_token() -> None:
    from durable_workflow import Worker

    async with Client("http://test", token="test-token") as client:
        worker = Worker(client, task_queue="q", worker_id="worker-a")
        async with worker._clone_client_for_query_tasks() as cloned:
            # A token the worker learns after the clone exists still reaches it.
            client._set_lease_registration_token("worker-a", TOKEN)
            body = {"lease_owner": "worker-a"}
            assert cloned._with_lease_credential("POST", "/worker/query-tasks/q-1/complete", body) == {
                **body, "registration_token": TOKEN}
