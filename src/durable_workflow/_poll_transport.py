"""Negotiated long-poll responses and early transport failure diagnostics."""

from __future__ import annotations

import logging
import time
from collections.abc import Mapping
from typing import Any

import httpx

MEDIA_TYPE = "application/vnd.durable-workflow.poll.v1+json"
ACCEPT = f"{MEDIA_TYPE}, application/json;q=0.9"
_SCHEMA = "durable-workflow.poll-transport.v1"
POLL_PATHS = frozenset(
    f"/worker/{kind}-tasks/poll" for kind in ("workflow", "activity", "query", "update-validation")
)
_HEADERS = frozenset(("retry-after", "x-durable-workflow-protocol-version"))
log = logging.getLogger(__name__)
_WARN_AGAIN_SECONDS = 60.0
_warned: dict[tuple[str, str], float] = {}
# A proxy with a short time limit cuts one poll after another. A Server that
# restarts cuts the open ones once, which the worker logs as a lost Server.
_CUT_AGAIN_SECONDS = 300.0
#: No proxy has a time limit this short. Something still takes connections for a Server that is gone.
_GONE_SECONDS = 1.0
_cut: dict[tuple[str, str], float] = {}


class LostPolls:
    """The request ID of each kind of poll whose answer didn't arrive.

    The Server may have leased a task to such a poll, and gives the task to the poll that repeats
    its ID. After a poll with another ID, the task would wait until its lease ends. A new
    registration of the worker starts over.
    """

    def __init__(self) -> None:
        self._ids: dict[tuple[str, str, str], tuple[str, str | None]] = {}

    def take(self, path: str, worker_id: str, task_queue: str, registration: str | None) -> str | None:
        # Taken out, so that two polls at the same time never share an ID.
        lost, registered = self._ids.pop((path, worker_id, task_queue), (None, None))
        return lost if registered == registration else None

    def keep(self, path: str, body: Mapping[str, Any], registration: str | None) -> None:
        self._ids[path, body["worker_id"], body["task_queue"]] = (body["poll_request_id"], registration)

    def forget(self, path: str, body: Mapping[str, Any]) -> None:
        poll = path, body["worker_id"], body["task_queue"]
        if self._ids.get(poll, (None,))[0] == body["poll_request_id"]:  # and not one that another poll lost meanwhile
            del self._ids[poll]


def unwrap_response(response: httpx.Response) -> httpx.Response:
    if response.headers.get("content-type", "").split(";", 1)[0].strip().lower() != MEDIA_TYPE:
        return response

    try:
        envelope = response.json()
        if not isinstance(envelope, dict) or envelope.get("schema") != _SCHEMA:
            raise ValueError("unrecognized poll transport")
        status, headers, body = envelope.get("status"), envelope.get("headers"), envelope.get("body")
        if (type(status) is not int or not 200 <= status < 600
                or response.status_code not in (200, status)
                or not isinstance(body, dict) or not isinstance(headers, dict)
                or any(key not in _HEADERS or not isinstance(value, str)
                       or "\r" in value or "\n" in value for key, value in headers.items())):
            raise ValueError("invalid poll transport result")
        # Apply the original status and retry headers before the normal client
        # error handling. Outer HTTP 200 may have been committed by progress.
        return httpx.Response(status, headers=headers, json=body, request=response.request)
    except (ValueError, TypeError) as error:
        raise httpx.RemoteProtocolError("Invalid worker poll transport response.", request=response.request) from error


def warn_early_cutoff(path: str, body: Any, started: float, error: Exception) -> None:
    wait = body.get("timeout_seconds") if isinstance(body, Mapping) else None
    observed = time.monotonic() - started
    if isinstance(wait, bool) or not isinstance(wait, int | float) or wait <= 0 or observed >= wait:
        return
    if isinstance(error, httpx.HTTPStatusError) and error.response.status_code not in (502, 504):
        return
    if isinstance(error, httpx.ConnectError | httpx.ConnectTimeout) or observed < _GONE_SECONDS:
        _cut.clear()  # The Server is gone. That ended the polls before, too, and not a time limit.
        return
    now = time.monotonic()
    kind = (path, type(error).__name__)
    before, _cut[kind] = _cut.get(kind, float("-inf")), now
    if before > started or now - before > _CUT_AGAIN_SECONDS:  # one restart also cuts two polls at the same time
        return
    if now - _warned.get(kind, float("-inf")) < _WARN_AGAIN_SECONDS:
        return
    _warned[kind] = now
    log.warning(
        "Worker long poll %s ended after %.3fs before its configured wait of %.3fs (%s). "
        "Check proxy and HTTP timeout budgets.",
        path, observed, wait, type(error).__name__,
    )
