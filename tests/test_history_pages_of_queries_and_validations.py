"""Queries and update validations read their history by pages, and never answer from a part of it."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import Client, Worker, serializer, workflow
from tests.query_task_helpers import leased_query_task

KEY = ("workflow", "run", "build")
seen: list[int] = []


@workflow.defn(name="counts-side-effects")
class CountsSideEffects:
    def __init__(self) -> None:
        self.count = 0

    def run(self, ctx: Any) -> Any:
        while True:
            yield ctx.side_effect(lambda: 1)
            self.count += 1

    @workflow.query("count")
    def current(self) -> int:
        seen.append(self.count)
        return self.count

    @workflow.update("change")
    def change(self) -> None:
        return None

    @change.validator
    def validate_change(self) -> None:
        seen.append(self.count)


def history(first: int = 1, last: int = 7) -> list[dict[str, Any]]:
    """A run that started with event 1 and recorded a side effect with each event after it."""
    return [
        {"sequence": 1, "event_type": "WorkflowStarted", "payload": {}} if number == 1 else
        {"sequence": number, "event_type": "SideEffectRecorded",
         "payload": {"sequence": number - 1, "result": serializer.envelope(1, codec="avro"), "payload_codec": "avro"}}
        for number in range(first, last + 1)
    ]


def page(events: list[dict[str, Any]], token: str | None = None) -> dict[str, Any]:
    return {"history_events": events, "next_history_page_token": token}


def reader(kind: str, first: dict[str, Any], pages: dict[str, dict[str, Any]], *, after: int = 0,
           kept: int = 0) -> tuple[AsyncMock, Any]:
    client = AsyncMock(spec=Client)
    client.namespace = "default"
    client.approve_update_validation_task.return_value = {"outcome": "approved"}
    client.reject_update_validation_task.return_value = {"outcome": "failed"}
    client.observed_task_history.side_effect = lambda kind, task, token: pages[token]
    worker = Worker(client, task_queue="q", worker_id="holder", build_id="build", workflows=[CountsSideEffects],
                    sticky_cache_capacity=2)
    if kept:
        assert worker._sticky_cache.remember(KEY, history(last=kept))
    task = {
        "workflow_id": "workflow", "run_id": "run", "workflow_type": "counts-side-effects", "payload_codec": "avro",
        "namespace": "default", "lease_owner": "holder", "workflow_arguments": serializer.envelope([], codec="avro"),
        f"{kind}_arguments": serializer.envelope([], codec="avro"), f"{kind}_name": "count",
        "query_task_id": "task", "query_task_attempt": 1, "last_history_sequence": 7, **first,
    }
    if kind == "update":
        task |= {"update_validation_task_id": "task", "update_validation_attempt": 1, "update_name": "change"}
    if after:
        task |= {"history_after_sequence": after, "history_last_sequence": 7,
                 "sticky_replay_mode": "sticky_hit_expected"}
    if kind == "query":
        task = leased_query_task(worker, task)
    return client, lambda: (worker._run_query_task if kind == "query" else worker._run_update_validation_task)(task)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["query", "update"])
@pytest.mark.parametrize(("first", "pages", "options", "reads"), [
    pytest.param(page(history()), {}, {}, [], id="one page"),
    pytest.param(page(history(1, 3), "p2"), {"p2": page(history(4, 5), "p3"), "p3": page(history(6))}, {}, ["p2", "p3"],
                 id="three pages"),
    pytest.param(page(history(1, 3), "p2"), {"p2": page(history(4, 9))}, {}, ["p2"], id="the run goes on meanwhile"),
    pytest.param(page(history(5, 6), "p2"), {"p2": page(history(7))}, {"after": 4, "kept": 4}, ["p2"],
                 id="the worker has the first events"),
    pytest.param(page([]), {}, {"after": 7, "kept": 7}, [], id="the worker has every event"),
    pytest.param(page(history(5)), {"MA==": page(history(1, 4), "p2"), "p2": page(history(5))}, {"after": 4, "kept": 2},
                 ["MA==", "p2"], id="the worker has fewer events"),
    pytest.param(page(history(5)), {"MA==": page(history(last=9))}, {"after": 4}, ["MA=="],
                 id="the worker has nothing, and the run went on"),
])
async def test_reads_every_event(kind: str, first: Any, pages: Any, options: Any, reads: list[str]) -> None:
    seen.clear()
    client, run = reader(kind, first, pages, **options)
    assert await run() == ("completed" if kind == "query" else "approved")
    assert seen == [6]
    assert [call.args[2] for call in client.observed_task_history.await_args_list] == reads


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["query", "update"])
@pytest.mark.parametrize(("first", "pages"), [
    pytest.param(page(history(1, 3), "p2"), {"p2": page(history(4, 5))}, id="the last page is missing"),
    pytest.param(page(history(1, 3), "p3"), {"p3": page(history(6))}, id="a page in between is missing"),
    pytest.param(page(history(1, 3), "p2"), {"p2": page(history(4, 5), "p2")}, id="a token that does not go on"),
    pytest.param(page(history(1, 3), "p2"), {}, id="a page that can not be read"),
])
async def test_never_answers_from_a_part_of_the_history(kind: str, first: Any, pages: Any) -> None:
    seen.clear()
    client, run = reader(kind, first, pages)
    assert await run() == "failed"
    assert seen == []
    if kind == "query":
        client.complete_query_task.assert_not_awaited()
        assert client.fail_query_task.await_args.kwargs["reason"] == "query_workflow_state_unavailable"
    else:
        client.approve_update_validation_task.assert_not_awaited()
        assert client.reject_update_validation_task.await_args.kwargs["reason"] == "update_validation_worker_failed"


@pytest.mark.parametrize(("second", "error"), [
    (page(history(4, 9)) | {"total_history_events": 9}, None),  # Two events came after the first page.
    (page(history(4, 7)) | {"total_history_events": 7}, None),
    (page(history(5, 8)) | {"total_history_events": 8}, "gap"),
    (page(history(4, 6)) | {"total_history_events": 7}, "doesn't reach its end"),
])
async def test_a_reading_in_the_middle_of_a_task_ends_where_its_first_page_says(
    second: dict[str, Any], error: str | None,
) -> None:
    pages = {"MA==": page(history(1, 3), "3") | {"total_history_events": 7}, "3": second}
    client = AsyncMock(spec=Client)
    client.workflow_task_history.side_effect = lambda **request: pages[request["next_history_page_token"]]
    worker = Worker(client, task_queue="q", worker_id="holder", workflows=[CountsSideEffects])
    task = {"task_id": "task", "workflow_task_attempt": 1}
    loading = worker._load_workflow_claim_history(task, first_page_token="MA==")
    if error is None:
        assert await loading == history(1, 7)
        return
    with pytest.raises(workflow.LocalActivityExecutionAborted, match=error):
        await loading
