"""``Client.workflow_version_usage`` reads Native's open-run version usage (sdk-python#599)."""

from __future__ import annotations

from copy import deepcopy
from typing import Any
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from durable_workflow import (
    Client,
    InvalidVersionUsageResponse,
    WorkflowVersionUsageCounts,
    WorkflowVersionUsageRun,
)
from durable_workflow.errors import InvalidArgument, RuntimeCapabilityUnsupported
from durable_workflow.sync import Client as SyncClient
from durable_workflow.version_usage import read_page

QUERY: dict[str, Any] = {
    "namespace": "default", "workflow_type": "orders.checkout", "change_id": "pricing-v2", "min_version": 2,
    "state": None, "limit": 2, "cursor": None,
}


def run(run_id: str, state: str, version: int | None = None, reason: str | None = None) -> dict[str, Any]:
    return {"instance_id": f"order-{run_id}", "run_id": run_id, "status": "waiting", "state": state,
            "recorded_version": version, "unknown_reason": reason}


def answer(**fields: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "schema_version": 1, "namespace": "default", "workflow_type": "orders.checkout",
        "change_id": "pricing-v2", "min_version": 2, "state": None, "consistency": "live",
        "through_run_id": "r5", "counts": {"total": 5, "legacy": 2, "current": 2, "unknown": 1},
        "runs": [run("r1", "legacy", 1), run("r2", "unknown", reason="marker_absent")],
        "limit": 2, "returned_count": 2, "has_more": True, "next_cursor": "opaque+/=",
    }
    body.update(fields)
    return body


def test_a_consistent_page_is_read() -> None:
    page = read_page(answer(), **QUERY)
    assert page.counts == WorkflowVersionUsageCounts(total=5, legacy=2, current=2, unknown=1)
    assert page.runs == [
        WorkflowVersionUsageRun("order-r1", "r1", "waiting", "legacy", 1, None),
        WorkflowVersionUsageRun("order-r2", "r2", "waiting", "unknown", None, "marker_absent"),
    ]
    assert (page.has_more, page.next_cursor, page.through_run_id) == (True, "opaque+/=", "r5")
    assert page.raw["consistency"] == "live"
    empty = read_page(answer(through_run_id=None, counts={"total": 0, "legacy": 0, "current": 0, "unknown": 0},
                             runs=[], returned_count=0, has_more=False, next_cursor=None), **QUERY)
    assert empty.runs == [] and empty.counts.total == 0
    current = read_page(answer(
        state="current", runs=[run("r3", "current", 2), run("r4", "current", 7)], next_cursor=None,
        has_more=False,
    ), **{**QUERY, "state": "current"})
    assert [item.recorded_version for item in current.runs] == [2, 7]


def _without(field: str) -> dict[str, Any]:
    body = answer()
    del body[field]
    return body


REFUSALS = [
    pytest.param(answer(schema_version=2), id="schema"),
    pytest.param(answer(consistency="snapshot"), id="consistency"),
    pytest.param(_without("through_run_id"), id="missing-field"),
    pytest.param({**answer(), "extra": 1}, id="extra-field"),
    pytest.param(answer(namespace="other"), id="namespace"),
    pytest.param(answer(workflow_type="other"), id="workflow-type"),
    pytest.param(answer(change_id="other"), id="change"),
    pytest.param(answer(min_version=3), id="minimum"),
    pytest.param(answer(min_version=True), id="bool-minimum"),
    pytest.param(answer(state="legacy"), id="state"),
    pytest.param(answer(limit=3), id="limit"),
    pytest.param(answer(counts={"total": 6, "legacy": 2, "current": 2, "unknown": 1}), id="sum"),
    pytest.param(answer(counts={"total": 5, "legacy": 2, "current": 2, "unknown": 1, "x": 0}), id="counts-fields"),
    pytest.param(answer(counts={"total": 5, "legacy": -1, "current": 5, "unknown": 1}), id="negative"),
    pytest.param(answer(returned_count=1), id="returned"),
    pytest.param(answer(has_more=False), id="has-more-without-end"),
    pytest.param(answer(next_cursor=""), id="empty-cursor"),
    pytest.param(answer(runs=[run("r1", "legacy", 1)], returned_count=1), id="short-continuation"),
    pytest.param(answer(has_more=False, next_cursor=None), id="incomplete-first-page"),
    pytest.param(answer(through_run_id=None), id="no-through"),
    pytest.param(answer(runs=[run("r2", "legacy", 1), run("r1", "unknown", reason="marker_absent")]), id="order"),
    pytest.param(answer(runs=[run("r1", "legacy", 1), run("r9", "unknown", reason="marker_absent")]),
                 id="beyond-through"),
    pytest.param(answer(runs=[run("r1", "legacy", 2), run("r2", "unknown", reason="marker_absent")]),
                 id="legacy-at-minimum"),
    pytest.param(answer(runs=[run("r1", "current", 1), run("r2", "unknown", reason="marker_absent")]),
                 id="current-below-minimum"),
    pytest.param(answer(runs=[run("r1", "legacy", 1), run("r2", "unknown", 1, "marker_absent")]),
                 id="unknown-with-version"),
    pytest.param(answer(runs=[run("r1", "legacy", 1), run("r2", "unknown", reason="guess")]), id="reason"),
    pytest.param(answer(runs=[run("r1", "legacy", 1), {**run("r2", "unknown", reason="marker_absent"),
                                                       "status": "completed"}]), id="closed-run"),
    pytest.param(answer(counts={"total": 5, "legacy": 1, "current": 2, "unknown": 2},
                        runs=[run("r1", "legacy", 1), run("r2", "legacy", 0)]), id="over-count"),
    pytest.param(answer(runs=[run("r1", "legacy", 1), run("r2", "legacy", 2**31)]), id="wide-version"),
    pytest.param([], id="not-an-object"),
]


@pytest.mark.parametrize("body", REFUSALS)
def test_an_answer_that_does_not_hold_together_is_refused(body: Any) -> None:
    with pytest.raises(InvalidVersionUsageResponse):
        read_page(body, **QUERY)


def test_a_continuation_must_advance() -> None:
    with pytest.raises(InvalidVersionUsageResponse, match="advance"):
        read_page(answer(), **{**QUERY, "cursor": "opaque+/="})
    assert read_page(answer(), **{**QUERY, "cursor": "earlier"}).next_cursor == "opaque+/="


class Server:
    def __init__(self, *answers: Any, capability: object = True) -> None:
        self.answers = list(answers)
        self.capability = capability
        self.paths: list[str] = []

    async def __call__(self, _http: httpx.AsyncClient, method: str, path: str, **kwargs: Any) -> httpx.Response:
        sent = httpx.Request(method, _http.base_url.copy_with(raw_path=path.encode()))
        self.paths.append(path)
        if path == "/api/cluster/info":
            return httpx.Response(200, request=sent, json={
                "version": "3.71.0", "capabilities": {"workflow_version_usage": self.capability},
            })
        status, body = self.answers.pop(0)
        return httpx.Response(status, request=sent, json=body)


def serve(monkeypatch: pytest.MonkeyPatch, server: Server) -> None:
    async def request(http: httpx.AsyncClient, method: str, path: str, **kwargs: Any) -> httpx.Response:
        return await server(http, method, path, **kwargs)

    monkeypatch.setattr(httpx.AsyncClient, "request", request)


def queries(server: Server) -> list[dict[str, list[str]]]:
    return [parse_qs(urlsplit(path).query) for path in server.paths if path.startswith("/api/workflow-version")]


async def test_the_client_sends_the_query_and_follows_the_cursor(monkeypatch: pytest.MonkeyPatch) -> None:
    last = answer(runs=[run("r3", "current", 2), run("r4", "current", 3)], has_more=True, next_cursor="next page")
    final = answer(runs=[run("r5", "unknown", reason="history_unavailable")], returned_count=1, has_more=False,
                   next_cursor=None, counts={"total": 5, "legacy": 2, "current": 2, "unknown": 1})
    server = Server((200, answer()), (200, last), (200, final))
    serve(monkeypatch, server)
    async with Client("https://server.test", namespace="default") as client:
        pages = [await client.workflow_version_usage("orders.checkout", "pricing-v2", 2, limit=2)]
        while pages[-1].has_more:
            pages.append(await client.workflow_version_usage(
                "orders.checkout", "pricing-v2", 2, limit=2, cursor=pages[-1].next_cursor,
            ))
    assert [run.run_id for page in pages for run in page.runs] == ["r1", "r2", "r3", "r4", "r5"]
    sent = queries(server)
    assert sent[0] == {"workflow_type": ["orders.checkout"], "change_id": ["pricing-v2"], "min_version": ["2"],
                       "limit": ["2"]}
    assert sent[1]["cursor"] == ["opaque+/="]
    assert sent[2]["cursor"] == ["next page"]
    assert "%2B%2F%3D" in [path for path in server.paths if "cursor" in path][0]


async def test_the_state_filter_is_sent(monkeypatch: pytest.MonkeyPatch) -> None:
    body = answer(state="legacy", runs=[run("r1", "legacy", 1), run("r3", "legacy", -1)], has_more=False,
                  next_cursor=None)
    server = Server((200, body))
    serve(monkeypatch, server)
    async with Client("https://server.test", namespace="default") as client:
        page = await client.workflow_version_usage("orders.checkout", "pricing-v2", 2, state="legacy", limit=2)
    assert queries(server)[0]["state"] == ["legacy"]
    assert [item.recorded_version for item in page.runs] == [1, -1]


LOCAL = [
    pytest.param(("", "pricing-v2", 2), {}, id="blank-type"),
    pytest.param((" \t", "pricing-v2", 2), {}, id="whitespace-type"),
    pytest.param(("t" * 256, "pricing-v2", 2), {}, id="long-type"),
    pytest.param(("orders", "c" * 1025, 2), {}, id="long-change"),
    pytest.param(("orders", "pricing-v2", 2**31), {}, id="wide-minimum"),
    pytest.param(("orders", "pricing-v2", True), {}, id="bool-minimum"),
    pytest.param(("orders", "pricing-v2", 2), {"state": "retired"}, id="state"),
    pytest.param(("orders", "pricing-v2", 2), {"limit": 0}, id="zero-limit"),
    pytest.param(("orders", "pricing-v2", 2), {"limit": 201}, id="large-limit"),
    pytest.param(("orders", "pricing-v2", 2), {"cursor": ""}, id="empty-cursor"),
]


@pytest.mark.parametrize(("arguments", "options"), LOCAL)
async def test_options_are_checked_before_any_request(
    monkeypatch: pytest.MonkeyPatch, arguments: tuple[Any, ...], options: dict[str, Any],
) -> None:
    server = Server()
    serve(monkeypatch, server)
    async with Client("https://server.test") as client:
        with pytest.raises(ValueError):
            await client.workflow_version_usage(*arguments, **options)
    assert server.paths == []


@pytest.mark.parametrize("capability", [None, False, "true", {"supported": True}])
async def test_an_unadvertised_capability_is_refused_before_the_read(
    monkeypatch: pytest.MonkeyPatch, capability: object,
) -> None:
    server = Server(capability=capability)
    serve(monkeypatch, server)
    async with Client("https://server.test") as client:
        with pytest.raises(RuntimeCapabilityUnsupported, match="workflow_version_usage"):
            await client.workflow_version_usage("orders.checkout", "pricing-v2", 2)
    assert server.paths == ["/api/cluster/info"]


async def test_a_refused_cursor_is_the_servers_answer(monkeypatch: pytest.MonkeyPatch) -> None:
    message = "The cursor does not match this version-usage query."
    server = Server((422, {"reason": "validation_failed", "message": message, "errors": {"cursor": [message]},
                           "validation_errors": {"cursor": [message]}}))
    serve(monkeypatch, server)
    async with Client("https://server.test", namespace="default") as client:
        with pytest.raises(InvalidArgument) as raised:
            await client.workflow_version_usage("orders.checkout", "pricing-v2", 2, cursor="stale")
    assert raised.value.errors == {"cursor": [message]}


def test_the_sync_client_reads_a_page(monkeypatch: pytest.MonkeyPatch) -> None:
    server = Server((200, deepcopy(answer())))
    serve(monkeypatch, server)
    with SyncClient("https://server.test", namespace="default") as client:
        page = client.workflow_version_usage("orders.checkout", "pricing-v2", 2, limit=2)
    assert page.counts.total == 5
