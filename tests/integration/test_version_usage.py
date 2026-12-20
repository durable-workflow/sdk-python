"""``Client.workflow_version_usage`` through native Server (sdk-python#599).

Open runs of one workflow type record version 1 (legacy against minimum 2),
version 2 (current) or nothing yet (unknown), on separate queues so each
worker records its own decision. Skips unless the Server advertises
``workflow_version_usage``.
"""

from __future__ import annotations

import asyncio
import uuid

import pytest

from durable_workflow import Client, Worker, workflow
from durable_workflow.errors import InvalidArgument
from durable_workflow.workflow import WorkflowContext
from tests.worker_observation import stop_and_drain

CHANGE = "add-fraud-check"
TYPE = "tests.version-usage.checkout"


class _Checkout:
    max_version = 0

    def __init__(self) -> None:
        self.finished = False

    @workflow.signal("finish")
    def finish(self) -> None:
        self.finished = True

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        version = yield ctx.get_version(CHANGE, -1, self.max_version)
        yield ctx.wait_condition(lambda: self.finished)
        return version


@workflow.defn(name=TYPE)
class LegacyCheckout(_Checkout):
    max_version = 1


@workflow.defn(name=TYPE)
class CurrentCheckout(_Checkout):
    max_version = 2


async def test_version_usage_counts_and_pages_open_runs(server_url: str, server_token: str) -> None:
    suffix = uuid.uuid4().hex[:10]
    queues = {"legacy": f"vu-legacy-{suffix}", "current": f"vu-current-{suffix}", "unknown": f"vu-idle-{suffix}"}
    async with Client(server_url, token=server_token, namespace="default") as client:
        info = await client.get_cluster_info()
        if (info.get("capabilities") or {}).get("workflow_version_usage") is not True:
            pytest.skip("Server does not advertise workflow_version_usage")
        workflow_type = TYPE
        # Close runs an interrupted earlier attempt left open, so the cohort is this test's.
        leftover = await client.workflow_version_usage(workflow_type, CHANGE, 2, limit=200)
        for run in leftover.runs:
            await client.terminate_workflow(run.workflow_id, reason="test cleanup")
        expected: dict[str, tuple[str, str]] = {}
        for state, count in (("legacy", 2), ("current", 2), ("unknown", 1)):
            for index in range(count):
                workflow_id = f"{queues[state]}-{index}"
                handle = await client.start_workflow(
                    workflow_type=workflow_type, task_queue=queues[state], workflow_id=workflow_id,
                )
                assert handle.run_id is not None
                expected[handle.run_id] = (workflow_id, state)

        workers = [
            Worker(client, task_queue=queues["legacy"], workflows=[LegacyCheckout], poll_timeout=1.0,
                   shutdown_timeout=5.0, worker_id=f"{queues['legacy']}-worker"),
            Worker(client, task_queue=queues["current"], workflows=[CurrentCheckout], poll_timeout=1.0,
                   shutdown_timeout=5.0, worker_id=f"{queues['current']}-worker"),
        ]
        runners = [asyncio.create_task(worker.run()) for worker in workers]
        try:
            for _ in range(120):
                page = await client.workflow_version_usage(workflow_type, CHANGE, 2)
                if page.counts.unknown == 1:
                    break
                await asyncio.sleep(0.25)
        finally:
            await stop_and_drain(workers, runners)

        # Page through every state, two runs at a time.
        pages = [await client.workflow_version_usage(workflow_type, CHANGE, 2, limit=2)]
        while pages[-1].has_more:
            pages.append(await client.workflow_version_usage(
                workflow_type, CHANGE, 2, limit=2, cursor=pages[-1].next_cursor,
            ))
        assert len(pages) == 3
        for page in pages:
            assert page.namespace == "default"
            assert (page.counts.total, page.counts.legacy, page.counts.current, page.counts.unknown) == (5, 2, 2, 1)
            assert page.through_run_id == pages[0].through_run_id
        runs = [run for page in pages for run in page.runs]
        assert [run.run_id for run in runs] == sorted(expected)
        for run in runs:
            workflow_id, state = expected[run.run_id]
            assert (run.workflow_id, run.state) == (workflow_id, state), run
            if state == "legacy":
                assert run.recorded_version == 1 and run.unknown_reason is None
            elif state == "current":
                assert run.recorded_version == 2 and run.unknown_reason is None
            else:
                assert run.recorded_version is None and run.unknown_reason == "marker_absent"
                assert run.status == "pending"

        legacy = await client.workflow_version_usage(workflow_type, CHANGE, 2, state="legacy")
        assert legacy.counts.total == 5 and [run.state for run in legacy.runs] == ["legacy", "legacy"]
        assert not legacy.has_more

        lower = await client.workflow_version_usage(workflow_type, CHANGE, 1)
        assert (lower.counts.legacy, lower.counts.current, lower.counts.unknown) == (0, 4, 1)

        other = await client.workflow_version_usage(workflow_type, "other-change", 2)
        assert other.counts.unknown == 5 and all(run.unknown_reason for run in other.runs)

        empty = await client.workflow_version_usage(f"{workflow_type}.none", CHANGE, 2)
        assert empty.counts.total == 0 and empty.runs == [] and empty.through_run_id is None

        first = await client.workflow_version_usage(workflow_type, CHANGE, 2, limit=1)
        assert first.next_cursor is not None
        # Native refuses a cursor from another query with a 422 naming the cursor.
        with pytest.raises(InvalidArgument) as refused:
            await client.workflow_version_usage(workflow_type, CHANGE, 3, limit=1, cursor=first.next_cursor)
        assert refused.value.errors is not None and "cursor" in refused.value.errors

        for workflow_id, _ in expected.values():
            await client.terminate_workflow(workflow_id, reason="test cleanup")
        closed = await client.workflow_version_usage(workflow_type, CHANGE, 2)
        assert closed.counts.total == 0
