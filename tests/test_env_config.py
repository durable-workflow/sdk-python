"""Environment variable resolution (durable-workflow/.github#621)."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from durable_workflow import Client, EnvironmentConfig
from durable_workflow import sync as sync_client
from durable_workflow.env_config import resolve_env

SERVER_URL = "DURABLE_WORKFLOW_SERVER_URL"
RUNTIME_URL = "DURABLE_WORKFLOW_RUNTIME_URL"
NAMESPACE = "DURABLE_WORKFLOW_NAMESPACE"
RUNTIME_NAMESPACE = "DURABLE_WORKFLOW_RUNTIME_NAMESPACE"
AUTH_TOKEN = "DURABLE_WORKFLOW_AUTH_TOKEN"
TOKEN = "DURABLE_WORKFLOW_TOKEN"
CLIENT_TOKEN = "DURABLE_WORKFLOW_CLIENT_TOKEN"
WORKER_TOKEN = "DURABLE_WORKFLOW_WORKER_TOKEN"
TASK_QUEUE = "DURABLE_WORKFLOW_TASK_QUEUE"


def _client(environ: dict[str, str], **kwargs: Any) -> Client:
    client = Client.from_env(environ=environ, **kwargs)
    asyncio.run(client.aclose())
    return client


@pytest.mark.parametrize(
    ("canonical", "alias", "attribute"),
    [
        (SERVER_URL, RUNTIME_URL, "server_url"),
        (NAMESPACE, RUNTIME_NAMESPACE, "namespace"),
        (AUTH_TOKEN, TOKEN, "token"),
    ],
)
def test_canonical_name_wins_over_alias(canonical: str, alias: str, attribute: str) -> None:
    both = EnvironmentConfig.from_env({canonical: "canonical", alias: "alias"})
    assert getattr(both, attribute) == "canonical"
    assert both.sources[attribute] == canonical

    alias_only = EnvironmentConfig.from_env({alias: "alias"})
    assert getattr(alias_only, attribute) == "alias"
    assert alias_only.sources[attribute] == alias


@pytest.mark.parametrize(
    ("canonical", "alias", "attribute"),
    [
        (SERVER_URL, RUNTIME_URL, "server_url"),
        (NAMESPACE, RUNTIME_NAMESPACE, "namespace"),
        (AUTH_TOKEN, TOKEN, "token"),
    ],
)
def test_empty_canonical_falls_through_to_alias(canonical: str, alias: str, attribute: str) -> None:
    config = EnvironmentConfig.from_env({canonical: "", alias: "alias"})
    assert getattr(config, attribute) == "alias"
    assert config.sources[attribute] == alias


def test_empty_values_count_as_unset() -> None:
    config = EnvironmentConfig.from_env({
        SERVER_URL: "", RUNTIME_URL: "", NAMESPACE: "", RUNTIME_NAMESPACE: "",
        AUTH_TOKEN: "", TOKEN: "", CLIENT_TOKEN: "", WORKER_TOKEN: "", TASK_QUEUE: "",
    })
    assert config == EnvironmentConfig()
    assert config.namespace == "default"
    assert config.sources == {}
    assert resolve_env((SERVER_URL, RUNTIME_URL), {SERVER_URL: ""}) is None


def test_defaults_when_nothing_is_set() -> None:
    config = EnvironmentConfig.from_env({})
    assert config.server_url is None
    assert config.namespace == "default"
    assert config.token is None
    assert config.effective_client_token is None
    assert config.effective_worker_token is None
    assert config.task_queue is None


def test_task_queue_reads_canonical_name() -> None:
    assert EnvironmentConfig.from_env({TASK_QUEUE: "orders"}).task_queue == "orders"


def test_resolve_env_reads_os_environ_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(SERVER_URL, raising=False)
    monkeypatch.setenv(RUNTIME_URL, "http://runtime:8080")
    assert resolve_env((SERVER_URL, RUNTIME_URL)) == (RUNTIME_URL, "http://runtime:8080")


@pytest.mark.parametrize("shared", [AUTH_TOKEN, TOKEN])
def test_role_tokens_override_shared_token(shared: str) -> None:
    config = EnvironmentConfig.from_env({shared: "shared", CLIENT_TOKEN: "client", WORKER_TOKEN: "worker"})
    assert config.effective_client_token == "client"
    assert config.effective_worker_token == "worker"

    shared_only = EnvironmentConfig.from_env({shared: "shared"})
    assert shared_only.effective_client_token == "shared"
    assert shared_only.effective_worker_token == "shared"


def test_shared_token_order_is_auth_token_then_token() -> None:
    config = EnvironmentConfig.from_env({AUTH_TOKEN: "auth", TOKEN: "token"})
    assert config.effective_client_token == "auth"
    assert config.effective_worker_token == "auth"


def test_empty_role_token_falls_back_to_shared_token() -> None:
    config = EnvironmentConfig.from_env({CLIENT_TOKEN: "", WORKER_TOKEN: "", AUTH_TOKEN: "shared"})
    assert config.effective_client_token == "shared"
    assert config.effective_worker_token == "shared"


def test_repr_hides_tokens() -> None:
    config = EnvironmentConfig.from_env({AUTH_TOKEN: "s3cret-a", CLIENT_TOKEN: "s3cret-c", WORKER_TOKEN: "s3cret-w"})
    assert "s3cret" not in repr(config)


def test_client_from_env_reads_canonical_names() -> None:
    client = _client({
        SERVER_URL: "http://server:8080", NAMESPACE: "orders",
        AUTH_TOKEN: "shared", CLIENT_TOKEN: "client", WORKER_TOKEN: "worker",
    })
    assert client.base_url == "http://server:8080"
    assert client.namespace == "orders"
    assert client.token == "shared"
    assert client.control_token == "client"
    assert client.worker_token == "worker"


def test_client_from_env_matches_explicit_construction_for_canonical_names() -> None:
    environ = {SERVER_URL: "http://server:8080", NAMESPACE: "orders", AUTH_TOKEN: "shared"}
    from_env = _client(environ)
    explicit = Client("http://server:8080", token="shared", namespace="orders")
    asyncio.run(explicit.aclose())
    for attribute in ("base_url", "namespace", "token", "control_token", "worker_token"):
        assert getattr(from_env, attribute) == getattr(explicit, attribute)
    assert from_env._headers() == explicit._headers()
    assert from_env._headers(worker=True) == explicit._headers(worker=True)


def test_client_from_env_reads_aliases() -> None:
    client = _client({RUNTIME_URL: "http://runtime:8080", RUNTIME_NAMESPACE: "tenant", TOKEN: "shared"})
    assert client.base_url == "http://runtime:8080"
    assert client.namespace == "tenant"
    assert client.token == "shared"
    assert client._headers()["Authorization"] == "Bearer shared"
    assert client._headers(worker=True)["Authorization"] == "Bearer shared"


def test_client_from_env_role_tokens_reach_their_planes() -> None:
    client = _client({SERVER_URL: "http://server:8080", AUTH_TOKEN: "shared", WORKER_TOKEN: "worker"})
    assert client._headers()["Authorization"] == "Bearer shared"
    assert client._headers(worker=True)["Authorization"] == "Bearer worker"


def test_client_from_env_defaults_namespace() -> None:
    assert _client({SERVER_URL: "http://server:8080"}).namespace == "default"


def test_client_from_env_requires_a_server_url() -> None:
    with pytest.raises(ValueError, match=SERVER_URL):
        Client.from_env(environ={RUNTIME_URL: "", AUTH_TOKEN: "shared"})


def test_explicit_arguments_win_over_environment() -> None:
    environ = {
        SERVER_URL: "http://env:8080", NAMESPACE: "env-namespace",
        AUTH_TOKEN: "env-shared", CLIENT_TOKEN: "env-client", WORKER_TOKEN: "env-worker",
    }
    client = _client(
        environ,
        base_url="http://explicit:8080",
        namespace="explicit-namespace",
        token="explicit-shared",
        control_token="explicit-client",
        worker_token="explicit-worker",
    )
    assert client.base_url == "http://explicit:8080"
    assert client.namespace == "explicit-namespace"
    assert client.token == "explicit-shared"
    assert client.control_token == "explicit-client"
    assert client.worker_token == "explicit-worker"


def test_explicit_shared_token_wins_over_environment_role_tokens() -> None:
    client = _client(
        {SERVER_URL: "http://env:8080", CLIENT_TOKEN: "env-client", WORKER_TOKEN: "env-worker"},
        token="explicit-shared",
    )
    assert client.control_token is None
    assert client.worker_token is None
    assert client._headers()["Authorization"] == "Bearer explicit-shared"
    assert client._headers(worker=True)["Authorization"] == "Bearer explicit-shared"


def test_explicit_role_token_keeps_other_role_from_environment() -> None:
    client = _client(
        {SERVER_URL: "http://env:8080", AUTH_TOKEN: "env-shared", WORKER_TOKEN: "env-worker"},
        control_token="explicit-client",
    )
    assert client.token == "env-shared"
    assert client.control_token == "explicit-client"
    assert client.worker_token == "env-worker"


def test_from_env_passes_other_options_through() -> None:
    client = _client({SERVER_URL: "http://server:8080"}, timeout=5.0)
    assert client.timeout == 5.0


def test_malformed_environment_token_names_the_variable_not_the_value() -> None:
    with pytest.raises(ValueError, match=WORKER_TOKEN) as raised:
        Client.from_env(environ={SERVER_URL: "http://server:8080", WORKER_TOKEN: " padded-secret"})
    assert "padded-secret" not in str(raised.value)


def test_constructor_does_not_read_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(AUTH_TOKEN, "env-shared")
    monkeypatch.setenv(NAMESPACE, "env-namespace")
    client = Client("http://server:8080")
    asyncio.run(client.aclose())
    assert client.token is None
    assert client.namespace == "default"


def test_sync_client_from_env_uses_the_same_rules() -> None:
    environ = {RUNTIME_URL: "http://runtime:8080", NAMESPACE: "orders", TOKEN: "shared", CLIENT_TOKEN: "client"}
    with sync_client.Client.from_env(environ=environ, worker_token="explicit-worker") as client:
        inner = client._async
        assert inner.base_url == "http://runtime:8080"
        assert inner.namespace == "orders"
        assert inner.token == "shared"
        assert inner.control_token == "client"
        assert inner.worker_token == "explicit-worker"


def test_client_from_env_reads_os_environ(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (SERVER_URL, RUNTIME_URL, NAMESPACE, RUNTIME_NAMESPACE, AUTH_TOKEN, TOKEN, CLIENT_TOKEN, WORKER_TOKEN):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv(SERVER_URL, "http://server:8080")
    monkeypatch.setenv(TOKEN, "shared")
    client = Client.from_env()
    asyncio.run(client.aclose())
    assert client.base_url == "http://server:8080"
    assert client.token == "shared"
