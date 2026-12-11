"""Connection settings read from ``DURABLE_WORKFLOW_*`` environment variables.

Every first-party Durable Workflow SDK resolves these settings with the same
rule (durable-workflow/.github#621):

* Configuration passed in code wins over the environment.
* The canonical name wins over its aliases, and aliases are tried in order.
* An empty value counts as unset.

| Setting | Canonical name | Aliases, in order |
| --- | --- | --- |
| Server URL | `DURABLE_WORKFLOW_SERVER_URL` | `DURABLE_WORKFLOW_RUNTIME_URL` |
| Client (control) token | `DURABLE_WORKFLOW_CLIENT_TOKEN` | `DURABLE_WORKFLOW_AUTH_TOKEN`, `DURABLE_WORKFLOW_TOKEN` |
| Worker token | `DURABLE_WORKFLOW_WORKER_TOKEN` | `DURABLE_WORKFLOW_AUTH_TOKEN`, `DURABLE_WORKFLOW_TOKEN` |
| Namespace | `DURABLE_WORKFLOW_NAMESPACE` | `DURABLE_WORKFLOW_RUNTIME_NAMESPACE` |
| Task queue | `DURABLE_WORKFLOW_TASK_QUEUE` | none |

``DURABLE_WORKFLOW_AUTH_TOKEN`` (or its alias ``DURABLE_WORKFLOW_TOKEN``) is the
shared token for both roles; the role-specific names override it.

The SDK reads the environment only through `Client.from_env()`,
`durable_workflow.sync.Client.from_env()` and `EnvironmentConfig.from_env()`.
Constructing `Client` directly never reads these variables.
"""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

SERVER_URL_ENV: tuple[str, ...] = ("DURABLE_WORKFLOW_SERVER_URL", "DURABLE_WORKFLOW_RUNTIME_URL")
"""Server URL: the canonical name, then its alias."""

NAMESPACE_ENV: tuple[str, ...] = ("DURABLE_WORKFLOW_NAMESPACE", "DURABLE_WORKFLOW_RUNTIME_NAMESPACE")
"""Namespace: the canonical name, then its alias."""

SHARED_TOKEN_ENV: tuple[str, ...] = ("DURABLE_WORKFLOW_AUTH_TOKEN", "DURABLE_WORKFLOW_TOKEN")
"""Token shared by the client and worker roles: the canonical name, then its alias."""

CLIENT_TOKEN_ENV: tuple[str, ...] = ("DURABLE_WORKFLOW_CLIENT_TOKEN", *SHARED_TOKEN_ENV)
"""Client (control-plane) token: the role-specific name, then the shared token."""

WORKER_TOKEN_ENV: tuple[str, ...] = ("DURABLE_WORKFLOW_WORKER_TOKEN", *SHARED_TOKEN_ENV)
"""Worker-plane token: the role-specific name, then the shared token."""

TASK_QUEUE_ENV: tuple[str, ...] = ("DURABLE_WORKFLOW_TASK_QUEUE",)
"""Task queue: the canonical name only."""

DEFAULT_NAMESPACE = "default"


def resolve_env(names: Sequence[str], environ: Mapping[str, str] | None = None) -> tuple[str, str] | None:
    """Return ``(name, value)`` for the first of ``names`` set to a non-empty value.

    ``environ`` defaults to `os.environ`. Returns ``None`` when every name is
    unset or empty.
    """
    source = os.environ if environ is None else environ
    for name in names:
        value = source.get(name)
        if value:
            return name, value
    return None


@dataclass(frozen=True)
class EnvironmentConfig:
    """Connection settings resolved from the environment.

    ``token`` is the shared token. ``client_token`` and ``worker_token`` hold
    only the role-specific variables; `Client` falls back to ``token`` for a
    role whose own token is ``None``. ``sources`` maps each resolved field to
    the variable it came from. Tokens are left out of ``repr()``.
    """

    server_url: str | None = None
    namespace: str = DEFAULT_NAMESPACE
    token: str | None = field(default=None, repr=False)
    client_token: str | None = field(default=None, repr=False)
    worker_token: str | None = field(default=None, repr=False)
    task_queue: str | None = None
    sources: Mapping[str, str] = field(default_factory=dict)

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> EnvironmentConfig:
        """Resolve every setting from ``environ`` (default `os.environ`)."""
        values: dict[str, str] = {}
        sources: dict[str, str] = {}
        for attribute, names in (
            ("server_url", SERVER_URL_ENV),
            ("namespace", NAMESPACE_ENV),
            ("token", SHARED_TOKEN_ENV),
            ("client_token", CLIENT_TOKEN_ENV[:1]),
            ("worker_token", WORKER_TOKEN_ENV[:1]),
            ("task_queue", TASK_QUEUE_ENV),
        ):
            resolved = resolve_env(names, environ)
            if resolved is not None:
                sources[attribute], values[attribute] = resolved
        return cls(
            server_url=values.get("server_url"),
            namespace=values.get("namespace", DEFAULT_NAMESPACE),
            token=values.get("token"),
            client_token=values.get("client_token"),
            worker_token=values.get("worker_token"),
            task_queue=values.get("task_queue"),
            sources=sources,
        )

    @property
    def effective_client_token(self) -> str | None:
        """The token the client role sends: ``client_token``, else ``token``."""
        return self.client_token or self.token

    @property
    def effective_worker_token(self) -> str | None:
        """The token the worker role sends: ``worker_token``, else ``token``."""
        return self.worker_token or self.token


def client_options_from_env(
    base_url: str | None = None,
    *,
    token: str | None = None,
    control_token: str | None = None,
    worker_token: str | None = None,
    namespace: str | None = None,
    environ: Mapping[str, str] | None = None,
) -> tuple[dict[str, Any], Mapping[str, str]]:
    """Merge explicit `Client` arguments with the environment.

    An argument that is not ``None`` wins over the environment. An explicit
    shared ``token`` also wins over the role-specific variables, so the
    environment fills ``control_token`` and ``worker_token`` only when no
    ``token`` is passed. Returns the constructor keyword arguments and, for
    each one taken from the environment, the variable it came from.
    """
    config = EnvironmentConfig.from_env(environ)
    options: dict[str, Any] = {}
    sources: dict[str, str] = {}

    def choose(option: str, explicit: str | None, attribute: str, value: str | None) -> None:
        if explicit is not None:
            options[option] = explicit
        elif value is not None:
            options[option] = value
            sources[option] = config.sources[attribute]
        else:
            options[option] = None

    choose("base_url", base_url, "server_url", config.server_url)
    if options["base_url"] is None:
        raise ValueError(
            "Client.from_env() needs a server URL: pass base_url or set "
            f"{SERVER_URL_ENV[0]} (alias {SERVER_URL_ENV[1]})."
        )
    choose("namespace", namespace, "namespace", config.namespace if "namespace" in config.sources else None)
    if options["namespace"] is None:
        options["namespace"] = DEFAULT_NAMESPACE
    choose("token", token, "token", config.token)
    shared_explicit = token is not None
    choose("control_token", control_token, "client_token", None if shared_explicit else config.client_token)
    choose("worker_token", worker_token, "worker_token", None if shared_explicit else config.worker_token)
    return options, sources


__all__ = [
    "CLIENT_TOKEN_ENV",
    "DEFAULT_NAMESPACE",
    "NAMESPACE_ENV",
    "SERVER_URL_ENV",
    "SHARED_TOKEN_ENV",
    "TASK_QUEUE_ENV",
    "WORKER_TOKEN_ENV",
    "EnvironmentConfig",
    "client_options_from_env",
    "resolve_env",
]
