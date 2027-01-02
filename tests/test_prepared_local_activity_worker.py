from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import time
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

from durable_workflow import _prepared_local_activity, activity, serializer, workflow
from durable_workflow._prepared_local_activity import PreparedAttempt, PreparedCancellationObserved
from durable_workflow.client import Client
from durable_workflow.errors import ServerError, WorkflowCancelled
from durable_workflow.worker import Worker
from durable_workflow.workflow import LocalActivityExecutionAborted, replay
from tests.fake_server import accepts_registration
from tests.test_activity_process import wait_for_file
from tests.test_activity_retry_info import inspect_activity_context
from tests.test_cancellation_context import delivery, request, snapshot
from tests.test_replay_regression_corpus import PreparedLocalColdResultsWorkflow
from tests.test_worker import compatible_cluster_info


@workflow.defn(name="prepared.sequential")
class SequentialWorkflow:
    def run(self, ctx: workflow.WorkflowContext, marker: str, prefix: bool = False,
            policy: str | None = "try_cancel"):  # type: ignore[no-untyped-def]
        if prefix:
            yield ctx.upsert_memo({"before": "local"})
        return (yield ctx.local_activity("prepared.callback", [marker], cancellation_policy=policy))


@workflow.defn(name="prepared.cleanup")
class CleanupWorkflow:
    def run(self, ctx: workflow.WorkflowContext, shield: bool = True):  # type: ignore[no-untyped-def]
        try:
            yield ctx.start_timer(60)
        except WorkflowCancelled:
            if shield:
                with ctx.cancellation_shield():
                    yield ctx.local_activity("prepared.callback", [], cancellation_policy="try_cancel")
            else:
                yield ctx.local_activity("prepared.callback", [], cancellation_policy="try_cancel")
            return "cleaned"


@workflow.defn(name="prepared.group")
class GroupWorkflow:
    def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
        return (yield [ctx.local_activity("prepared.callback", []), ctx.start_timer(1)])


@activity.defn(name="prepared.callback")
def typed_callback(marker: str) -> dict[str, Any]:
    Path(marker).touch()
    return {"value": b"\x00\xff", "attempt": activity.context().info.activity_attempt_id}


@activity.defn(name="prepared.progress")
async def progress_callback(marker: str) -> dict[str, Any]:
    Path(marker).touch()
    await activity.context().heartbeat({"phase": "processing", "count": 2})
    return {"value": b"\x00\xff", "attempt": activity.context().info.activity_attempt_id}


async def endless_coroutine(marker: str) -> None:
    Path(marker).touch()
    try:
        await asyncio.Event().wait()
    finally:
        Path(marker + ".ended").touch()


def endless_function(marker: str) -> None:
    Path(marker).touch()
    try:
        while True:
            time.sleep(0.02)
            activity.context().heartbeat_sync()
    finally:
        Path(marker + ".ended").touch()


def deaf_function(marker: str) -> None:
    """It never sends a heartbeat, so it can't learn that its attempt has ended."""
    Path(marker).touch()
    while not Path(marker + ".release").exists():
        time.sleep(0.02)


async def deaf_coroutine(marker: str) -> None:
    """It goes on when it's cancelled."""
    Path(marker).touch()
    while not Path(marker + ".release").exists():
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.sleep(0.02)


def timestamp(seconds: float = 0) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat(timespec="microseconds").replace(
        "+00:00", "Z",
    )


def admission(**changes: Any) -> dict[str, Any]:
    return {
        "prepared": True, "duplicate": False, "reason": None,
        "workflow_task_id": "task", "workflow_task_attempt": 3, "lease_owner": "owner",
        "worker_attempt_id": "nonce", "activity_execution_id": "execution", "activity_attempt_id": "attempt",
        "attempt_number": 1, "server_time": timestamp(), "lease_expires_at": timestamp(30),
        "start_to_close_deadline_at": None, "schedule_to_close_deadline_at": None, "heartbeat_deadline_at": None,
        "cancellation_cleanup": None, **changes,
    }


def admitted(receipt: dict[str, Any], **changes: Any) -> PreparedAttempt:
    return PreparedAttempt.admitted(
        receipt, task_id="task", run_id="run-1", owner="owner", epoch=3, nonce="nonce",
        heartbeat_timeout=None, cleanup=None, request_started=time.monotonic(), **changes,
    )


def control(receipt: dict[str, Any], **changes: Any) -> dict[str, Any]:
    return {
        **receipt, "active": True, "renewed": True, "stop_required": False,
        "workflow_lease_expires_at": receipt["lease_expires_at"],
        "heartbeat_recorded": False, "heartbeat_history_event_id": None, **changes,
    }


@pytest.mark.parametrize("changes", [
    {"prepared": False}, {"duplicate": 1}, {"reason": "refused"}, {"workflow_task_id": "other"},
    {"workflow_task_attempt": True}, {"workflow_task_attempt": 4}, {"lease_owner": "other"},
    {"worker_attempt_id": "other"}, {"attempt_number": True}, {"attempt_number": 0},
    {"activity_attempt_id": ""}, {"activity_execution_id": " "}, {"server_time": "2026-02-30T00:00:00Z"},
    {"lease_expires_at": "2026-01-01T00:00:00Z"}, {"heartbeat_deadline_at": "2027-01-01T00:00:00Z"},
    {"cancellation_cleanup": {"request_id": "invented"}},
])
def test_admission_refuses_changed_identity_and_invented_authority(changes: dict[str, Any]) -> None:
    with pytest.raises(LocalActivityExecutionAborted):
        admitted(admission(**changes))


@pytest.mark.parametrize("field", ["reason", "start_to_close_deadline_at", "schedule_to_close_deadline_at",
                                        "heartbeat_deadline_at"])
def test_admission_requires_explicit_receipt_fields(field: str) -> None:
    receipt = admission()
    del receipt[field]
    with pytest.raises(LocalActivityExecutionAborted):
        admitted(receipt)


@pytest.mark.parametrize("changes", [
    {"active": 1}, {"renewed": False}, {"stop_required": True}, {"workflow_task_attempt": True},
    {"activity_attempt_id": "other"}, {"lease_owner": "other"}, {"reason": "refused"},
    {"heartbeat_recorded": True, "heartbeat_history_event_id": "invented-progress"},
    {"heartbeat_deadline_at": "2027-01-01T00:00:00Z"},
    {"start_to_close_deadline_at": "2027-01-01T00:00:00Z"},
    {"workflow_lease_expires_at": "2026-01-01T00:00:00Z"},
    {"cancellation_cleanup": {"request_id": "invented"}},
])
def test_supervisor_control_cannot_change_authority_or_report_application_progress(changes: dict[str, Any]) -> None:
    receipt = admission()
    attempt = admitted(receipt)
    with pytest.raises(LocalActivityExecutionAborted):
        attempt.validate_control(control(receipt, **changes))


@pytest.mark.parametrize("ahead", [-3600, -2, 0, 2, 3600])
def test_a_heartbeat_deadline_counts_by_the_clock_of_the_server_that_answers(ahead: float) -> None:
    started = time.monotonic()
    receipt = admission(heartbeat_deadline_at=timestamp(9))
    attempt = PreparedAttempt.admitted(
        receipt, task_id="task", run_id="run-1", owner="owner", epoch=3, nonce="nonce",
        heartbeat_timeout=10, cleanup=None, request_started=started,
    )
    refreshed = control(receipt, renewed=False, heartbeat_recorded=True, heartbeat_history_event_id="heartbeat",
                        server_time=timestamp(ahead + 1), heartbeat_deadline_at=timestamp(ahead + 11),
                        lease_expires_at=timestamp(ahead + 301), workflow_lease_expires_at=timestamp(ahead + 301))
    attempt.validate_control(refreshed, heartbeat=True)
    attempt.accept_budget(refreshed, started + 1)
    assert attempt.limit == pytest.approx(started + 11, abs=0.01)


@pytest.mark.parametrize("heartbeat", [False, True])
def test_a_request_may_arrive_before_a_time_limit_and_be_answered_after_it(heartbeat: bool) -> None:
    receipt = admission(start_to_close_deadline_at=timestamp(5),
                        heartbeat_deadline_at=timestamp(5) if heartbeat else None)
    attempt = PreparedAttempt.admitted(
        receipt, task_id="task", run_id="run-1", owner="owner", epoch=3, nonce="nonce",
        heartbeat_timeout=5 if heartbeat else None, cleanup=None, request_started=time.monotonic(),
    )
    late = {"server_time": timestamp(5.1)}
    if heartbeat:
        late |= {"renewed": False, "heartbeat_recorded": True, "heartbeat_history_event_id": "heartbeat"}
    attempt.validate_control(control(receipt, **late), heartbeat=heartbeat)


def test_transport_elapsed_time_cannot_restart_an_authority_budget() -> None:
    receipt = admission(lease_expires_at=timestamp(2))
    with pytest.raises(LocalActivityExecutionAborted, match="budget expired"):
        PreparedAttempt.admitted(
            receipt, task_id="task", run_id="run-1", owner="owner", epoch=3, nonce="nonce",
            heartbeat_timeout=None, cleanup=None, request_started=time.monotonic() - 3,
        )


@pytest.mark.parametrize("field", ["request_id", "root_request_id", "delivery_history_event_id", "cleanup_deadline_at"])
def test_cleanup_admission_and_control_cannot_replace_original_cascade_authority(field: str) -> None:
    cleanup = {"request_id": "request-1", "root_request_id": "root-1", "delivery_history_event_id": "delivery-1",
               "cleanup_deadline_at": timestamp(20)}
    receipt = admission(cancellation_cleanup=cleanup, heartbeat_deadline_at=cleanup["cleanup_deadline_at"],
                        start_to_close_deadline_at=cleanup["cleanup_deadline_at"],
                        schedule_to_close_deadline_at=cleanup["cleanup_deadline_at"])
    attempt = PreparedAttempt.admitted(
        receipt, task_id="task", run_id="run-1", owner="owner", epoch=3, nonce="nonce",
        heartbeat_timeout=None, cleanup=cleanup, request_started=time.monotonic(),
    )
    changed = {**cleanup, field: timestamp(30) if field == "cleanup_deadline_at" else "replacement"}
    with pytest.raises(LocalActivityExecutionAborted, match="cleanup authority"):
        attempt.validate_control(control(receipt, cancellation_cleanup=changed))
    with pytest.raises(LocalActivityExecutionAborted, match="cleanup authority"):
        PreparedAttempt.admitted(
            {**receipt, "cancellation_cleanup": changed}, task_id="task", run_id="run-1", owner="owner",
            epoch=3, nonce="nonce", heartbeat_timeout=None, cleanup=cleanup, request_started=time.monotonic(),
        )


def test_replay_captures_a_fresh_local_call_before_invoking_its_executor() -> None:
    outcome = replay(SequentialWorkflow, [], ["unused", True],
                     local_activity_executor=lambda _: pytest.fail("callback ran before admission"))
    # The step before it is recorded first, and the replay then goes on.
    assert [type(command).__name__ for command in outcome.commands] == ["UpsertMemo"]
    assert outcome.record_before == 2 and outcome.prepared_local_activity is None
    outcome = replay(SequentialWorkflow, [], ["unused"],
                     local_activity_executor=lambda _: pytest.fail("callback ran before admission"))
    call = outcome.prepared_local_activity
    assert call is not None and call.sequence == 1 and call.recover is False and call.cleanup is None
    descriptor = call.descriptor("avro")
    assert "outcome" not in descriptor and "result" not in descriptor
    assert serializer.decode_envelope(descriptor["arguments"]) == ["unused"]


@pytest.mark.parametrize("last_event,recover", [("ActivityStarted", True), ("ActivityRetryScheduled", False)])
def test_cold_replay_distinguishes_unknown_started_callback_from_durable_retry(last_event: str, recover: bool) -> None:
    history = [{"event_type": "ActivityScheduled", "payload": {
        "sequence": 1, "activity_type": "prepared.callback", "execution_mode": "local",
    }}, {"event_type": last_event, "payload": {
        "sequence": 1, "activity_type": "prepared.callback", "execution_mode": "local",
    }}]
    outcome = replay(SequentialWorkflow, history, ["unused"])
    assert outcome.commands == []
    assert outcome.prepared_local_activity is not None
    assert outcome.prepared_local_activity.sequence == 1 and outcome.prepared_local_activity.recover is recover


def test_immutable_cold_results_skip_completed_callback_and_recover_unfinished_original_attempt() -> None:
    fixture = json.loads((
        Path(__file__).parent / "fixtures/replay_regressions/prepared-local-cold-results.json"
    ).read_text())
    history = fixture["history"]
    outcome = replay(PreparedLocalColdResultsWorkflow, history[:-1], [],
                     local_activity_executor=lambda _: pytest.fail("unfinished Started callback was reexecuted"))
    call = outcome.prepared_local_activity
    assert call is not None and call.sequence == 2 and call.recover is True
    assert call.command.activity_type == "prepared.second" and outcome.commands == []
    completed = replay(PreparedLocalColdResultsWorkflow, history, [],
                       local_activity_executor=lambda _: pytest.fail("completed callback was reexecuted"))
    assert completed.prepared_local_activity is None
    assert completed.commands[0].result == ["fast-value", "fast-value"]  # type: ignore[union-attr]


def test_cleanup_capture_preserves_the_original_delivery_root_and_deadline() -> None:
    marker = {**delivery(), "id": "canonical-delivery"}
    original = [request(), marker]
    outcome = replay(CleanupWorkflow, original, [], run_id="run-1")
    call = outcome.prepared_local_activity
    assert call is not None and call.sequence == 2
    assert call.cleanup == {
        "request_id": "request-1", "root_request_id": "root-1", "delivery_history_event_id": "canonical-delivery",
        "cleanup_deadline_at": snapshot()["cleanup_deadline_at"],
    }
    assert call.descriptor("avro")["cancellation_cleanup"] == {
        "request_id": "request-1", "delivery_history_event_id": "canonical-delivery",
    }
    # Without a shield the cleanup's step is the same.
    unshielded = replay(CleanupWorkflow, original, [False], run_id="run-1")
    assert unshielded.prepared_local_activity is not None
    assert unshielded.prepared_local_activity.cleanup == call.cleanup
    original[1]["id"] = ""
    with pytest.raises(LocalActivityExecutionAborted, match="canonical cancellation delivery"):
        replay(CleanupWorkflow, original, [], run_id="run-1")


def test_a_list_with_other_steps_needs_no_worker_option() -> None:
    group = replay(GroupWorkflow, [], [], local_activity_executor=lambda _: pytest.fail(
        "group callback ran before complete admission")).prepared_local_activity_group
    assert group is not None and group.size == 2 and [call.sequence for call in group.calls] == [1]


class PreparedServer:
    def __init__(self) -> None:
        self.client = AsyncMock(spec=Client)
        self.history: list[dict[str, Any]] = []
        self.trace: list[str] = []
        self.reports: list[dict[str, Any]] = []
        self.receipt: dict[str, Any] = {}
        self.stop = False
        self.context: dict[str, Any] | None = None
        self.bad_admission = False
        self.omit_outcome_history = False
        self.outage: dict[str, list[str]] = {}
        self.answers: dict[str, dict[str, Any]] = {}
        self.marker: Path | None = None
        self.client.get_cluster_info.return_value = compatible_cluster_info(worker_protocol={
            "version": "1.20", "server_capabilities": {
                "prepared_local_activities": True, "cooperative_cancellation": True,
                "workflow_memo_updates": {"supported": True},
                "supported_workflow_task_commands": ["upsert_memo"],
            },
        })
        accepts_registration(self.client)
        self.client.prepared_local_activity_operation.side_effect = self.operation
        self.client.workflow_task_history.side_effect = self.page
        self.client.complete_workflow_task.return_value = {"outcome": "completed"}

    def stop_context(self) -> dict[str, Any]:
        """Each request of the claim gets the same one."""
        if self.context is None:
            self.context = {**snapshot(), "requested_at": timestamp(), "cleanup_deadline_at": timestamp(30)}
        return self.context

    async def page(self, **kwargs: Any) -> dict[str, Any]:
        assert kwargs == {"task_id": "task", "lease_owner": "owner", "workflow_task_attempt": 3,
                          "next_history_page_token": "canonical-page"}
        self.trace.append("history")
        return {"history_events": deepcopy(self.history), "next_history_page_token": None}

    async def operation(self, **kwargs: Any) -> dict[str, Any]:
        """Answer, unless the outage says for this request that it was ``refused`` or its answer ``lost``."""
        name = kwargs["operation"]
        step = self.outage[name].pop(0) if self.outage.get(name) else "answered"
        if step == "refused":
            self.trace.append(f"{name} refused")
            raise httpx.ConnectError("connection refused")
        identity = json.dumps([name, kwargs["body"]], sort_keys=True, default=repr)
        if name in ("prepare", "outcome") and identity in self.answers:
            self.trace.append(f"{name} again")
            answer = {**self.answers[identity], "duplicate": True}
        else:
            answer = self.answers[identity] = await self.handle(**kwargs)
        if step == "lost":
            raise TimeoutError("the answer was lost")
        return answer

    async def handle(self, **kwargs: Any) -> dict[str, Any]:
        assert kwargs["task_id"] == "task" and kwargs["lease_owner"] == "owner"
        assert kwargs["workflow_task_attempt"] == 3
        name = kwargs["operation"]
        self.trace.append(name)
        body = kwargs["body"]
        if name == "prepare":
            assert "outcome" not in body["descriptor"]
            self.receipt = admission(worker_attempt_id=body["worker_attempt_id"])
            if self.bad_admission:
                self.receipt["activity_attempt_id"] = ""
            payload = {"sequence": body["sequence"], "activity_type": "prepared.callback", "execution_mode": "local",
                       "activity_execution_id": "execution", "activity_attempt_id": "attempt"}
            if "cancellation_policy" in body["descriptor"]:
                payload["activity"] = {"cancellation_policy": body["descriptor"]["cancellation_policy"]}
            self.history.extend([{"id": "scheduled", "event_type": "ActivityScheduled", "payload": payload},
                                 {"id": "started", "event_type": "ActivityStarted", "payload": payload}])
            return self.receipt
        assert kwargs["activity_attempt_id"] == "attempt"
        if name == "control":
            assert body == {"renew_lease": True}
            if not self.stop:
                return control(self.receipt)
            return control(self.receipt, active=False, stop_required=True, renewed=False,
                           reason="cancellation_requested", fenced=True, cancellation_request=self.stop_context(),
                           cancellation_history_event_id="cancelled", history_refresh_page_token="canonical-page")
        if name == "acknowledge-cancellation":
            assert body == {"request_id": "request-1"}
            assert self.marker is not None
            assert Path(str(self.marker) + ".ended").exists()
            return {"acknowledged": True, "duplicate": False, "reason": None, "history_event_id": "joined"}
        if name == "heartbeat":
            if self.stop:
                return control(self.receipt, active=False, stop_required=True, renewed=False,
                               reason="cancellation_requested", fenced=True, cancellation_request=self.stop_context(),
                               cancellation_history_event_id="cancelled", history_refresh_page_token="canonical-page")
            if not body["progress"]:
                return control(self.receipt, renewed=False, heartbeat_recorded=True,
                               heartbeat_history_event_id="progress")
            assert body == {"progress": {"details": {"phase": "processing", "count": 2}}}
            payload = {**self.history[-1]["payload"], "progress": body["progress"]}
            self.history.append({"id": "progress", "event_type": "ActivityHeartbeatRecorded", "payload": payload})
            return control(self.receipt, renewed=False, heartbeat_recorded=True,
                           heartbeat_history_event_id="progress")
        assert name == "outcome"
        self.reports.append(body["report"])
        if not self.omit_outcome_history:
            payload = {**self.history[-1]["payload"], "result": body["report"]["result"]}
            self.history.append({"id": "completed", "event_type": "ActivityCompleted", "payload": payload})
        return {**self.receipt, "recorded": True, "event_id": "completed", "event_type": "ActivityCompleted",
                "workflow_run_id": "run-1", "recorded_at": timestamp(), "claim_released": False,
                "created_task_ids": [], "history_refresh_page_token": "canonical-page"}

    async def worker(self, *, handler: Any = typed_callback) -> Worker:
        worker = Worker(self.client, task_queue="queue", worker_id="owner", workflows=[SequentialWorkflow])
        await worker._register()
        worker.activities["prepared.callback"] = handler
        return worker

    def task(self, marker: Path) -> dict[str, Any]:
        self.marker = marker
        return {"task_id": "task", "workflow_type": "prepared.sequential", "workflow_id": "workflow-1",
                "run_id": "run-1", "workflow_task_attempt": 3, "payload_codec": "avro",
                "arguments": serializer.envelope([str(marker)]), "history_events": deepcopy(self.history)}


@pytest.mark.parametrize("policy", ["try_cancel", "wait_cancellation_completed"])
async def test_worker_runs_only_an_admitted_callback_then_replays_canonical_result(
    tmp_path: Path, policy: str | None,
) -> None:
    server = PreparedServer()
    server.client.get_cluster_info.return_value["worker_protocol"]["server_capabilities"].update(
        prepared_local_activity_cancellation_policies=["try_cancel", "wait_cancellation_completed"],
    )
    worker = await server.worker()
    task = server.task(tmp_path / "callback")
    task["arguments"] = serializer.envelope([str(tmp_path / "callback"), False, policy])
    commands = await worker._run_workflow_task(task)
    assert commands is not None and [command["type"] for command in commands] == ["complete_workflow"]
    assert serializer.decode_envelope(commands[0]["result"]) == {"value": b"\x00\xff", "attempt": "attempt"}
    assert server.trace == ["prepare", "outcome", "history"]
    assert server.history[0]["payload"].get("activity", {}).get("cancellation_policy") == policy
    assert not worker._prepared_local_callbacks
    server.client.fail_workflow_task.assert_not_awaited()


async def test_a_task_before_the_retry_is_due_ends_as_a_wait(tmp_path: Path) -> None:
    server = PreparedServer()
    worker = await server.worker()
    server.client.prepared_local_activity_operation.side_effect = ServerError(
        409, {"reason": "local_activity_retry_not_due"},
    )
    assert await worker._run_workflow_task(server.task(tmp_path / "callback")) == []
    assert server.client.complete_workflow_task.await_args.kwargs["commands"] == []
    server.client.fail_workflow_task.assert_not_awaited()
    assert not (tmp_path / "callback").exists()


@pytest.mark.parametrize("left, renewals", [(20, 0), (14, 1)])
async def test_a_task_whose_lease_is_half_over_renews_it_before_the_next_activity(
    tmp_path: Path, left: int, renewals: int,
) -> None:
    """Short activities end before they renew it, so many in a row would lose the task."""
    server = PreparedServer()
    server.client.heartbeat_workflow_task.side_effect = lambda **claim: {**claim, "renewed": True}
    worker = await server.worker()
    task = {**server.task(tmp_path / "callback"), "_lease_until": time.monotonic() + left, "_lease_seconds": 30.0}
    assert await worker._run_workflow_task(task) is not None
    assert server.trace == ["prepare", "outcome", "history"]
    assert server.client.heartbeat_workflow_task.await_count == renewals
    assert (task["_lease_until"] > time.monotonic() + 25) is bool(renewals)


@pytest.mark.parametrize("renewed", [True, False])
async def test_the_next_activity_waits_for_the_renewal(tmp_path: Path, renewed: bool) -> None:
    """One without an answer is repeated. If the Server refuses it, no other activity starts."""
    server = PreparedServer()
    claim = {"task_id": "task", "lease_owner": "owner", "workflow_task_attempt": 3, "renewed": renewed}
    server.client.heartbeat_workflow_task.side_effect = [httpx.ConnectError("connection refused"), claim]
    worker = await server.worker()
    task = {**server.task(tmp_path / "callback"), "_lease_until": time.monotonic() + 14, "_lease_seconds": 30.0}
    assert (await worker._run_workflow_task(task) is not None) is renewed
    assert server.client.heartbeat_workflow_task.await_count == 2
    assert server.trace == (["prepare", "outcome", "history"] if renewed else [])


async def test_a_heartbeat_does_not_count_as_a_renewal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def beats(marker: str) -> str:
        await activity.context().heartbeat()
        return "done"

    monkeypatch.setattr("tests.test_prepared_local_activity_worker.admission", functools.partial(
        admission, lease_expires_at=timestamp(10)))
    server = PreparedServer()
    worker = await server.worker(handler=beats)
    held = time.monotonic() + 20
    task = {**server.task(tmp_path / "callback"), "_lease_until": held, "_lease_seconds": 30.0}
    assert await worker._run_workflow_task(task) is not None
    assert "heartbeat" in server.trace and "control" not in server.trace
    assert (task["_lease_until"], task["_lease_seconds"]) == (held, 30.0)


async def test_a_running_activity_renews_the_lease_of_its_task(tmp_path: Path) -> None:
    """The worker once took the task for lost after a minute, although the Server had renewed the lease all the time."""
    async def longer(marker: str) -> str:
        while "control" not in server.trace:
            await asyncio.sleep(0.05)
        await asyncio.sleep(0.05)
        return "done"

    server = PreparedServer()
    worker = await server.worker(handler=longer)
    task = {**server.task(tmp_path / "callback"), "_lease_until": time.monotonic() + 20, "_lease_seconds": 30.0}
    assert await worker._run_workflow_task(task) is not None
    assert task["_lease_until"] > time.monotonic() + 25
    server.client.heartbeat_workflow_task.assert_not_awaited()


async def test_without_a_policy_it_runs_with_the_task_and_costs_no_request(tmp_path: Path) -> None:
    server = PreparedServer()
    worker = await server.worker()
    task = server.task(tmp_path / "callback")
    task["arguments"] = serializer.envelope([str(tmp_path / "callback"), False, None])
    server.client.heartbeat_workflow_task.side_effect = lambda **claim: {**claim, "renewed": True}
    commands = await worker._run_workflow_task(task)
    assert commands is not None
    assert [command["type"] for command in commands] == ["record_local_activity", "complete_workflow"]
    assert server.trace == []


async def test_an_activity_that_raises_a_cancellation_itself_has_failed(tmp_path: Path) -> None:
    async def gives_up(_marker: str) -> None:
        raise asyncio.CancelledError("of its own accord")

    server = PreparedServer()
    worker = await server.worker(handler=gives_up)
    server.omit_outcome_history = True
    assert await worker._run_workflow_task(server.task(tmp_path / "callback")) is None
    report = server.reports[0]
    assert (report["outcome"], report["message"]) == ("failed", "of its own accord")



async def test_prepared_local_activity_preserves_admitted_execution_and_parent_context(
    tmp_path: Path,
) -> None:
    server = PreparedServer()
    worker = await server.worker(handler=inspect_activity_context)
    task = server.task(tmp_path / "unused")
    task["retry_policy"] = {"max_attempts": 9}
    task["activity_execution_id"] = "unrelated-parent-metadata"
    try:
        commands = await worker._run_workflow_task(task)
        assert commands is not None and [command["type"] for command in commands] == ["complete_workflow"]
        assert serializer.decode_envelope(commands[0]["result"]) == {
            "workflow_id": "workflow-1", "run_id": "run-1", "activity_execution_id": "execution",
            "attempt": 1, "policy_provided": False,
            "policy": None, "maximum": None, "unlimited": False, "last": None,
        }
        server.client.fail_workflow_task.assert_not_awaited()
        assert not worker._prepared_local_callbacks
    finally:
        await worker.stop()


async def test_bad_admission_never_spawns_and_never_completes_a_claim(
    tmp_path: Path,
) -> None:
    server = PreparedServer()
    server.bad_admission = True
    worker = await server.worker()
    assert await worker._run_workflow_task(server.task(tmp_path / "callback")) is None
    assert not (tmp_path / "callback").exists()
    assert server.trace == ["prepare"]
    server.client.complete_workflow_task.assert_not_awaited()
    assert server.client.fail_workflow_task.await_args.kwargs["failure_reason"] == "workflow_task_aborted"


async def test_application_heartbeat_preserves_progress_in_canonical_history(
    tmp_path: Path,
) -> None:
    server = PreparedServer()
    worker = await server.worker(handler=progress_callback)
    marker = tmp_path / "callback"
    commands = await worker._run_workflow_task(server.task(marker))
    assert commands is not None and commands[0]["type"] == "complete_workflow"
    progress = [event for event in server.history if event["event_type"] == "ActivityHeartbeatRecorded"]
    assert len(progress) == 1 and progress[0]["payload"]["progress"]["details"] == {"phase": "processing", "count": 2}
    assert server.trace.count("heartbeat") == 1 and server.trace.count("outcome") == 1
    server.client.fail_workflow_task.assert_not_awaited()


async def test_an_outcome_that_history_lacks_abandons_without_reexecuting_callback(tmp_path: Path) -> None:
    server = PreparedServer()
    server.omit_outcome_history = True
    worker = await server.worker()
    assert await worker._run_workflow_task(server.task(tmp_path / "callback")) is None
    assert server.trace.count("prepare") == 1 and server.trace.count("outcome") == 1
    server.client.complete_workflow_task.assert_not_awaited()
    assert server.client.fail_workflow_task.await_args.kwargs["failure_reason"] == "workflow_task_aborted"
    assert not worker._prepared_local_callbacks


@pytest.mark.parametrize("step", ["refused", "lost"])
@pytest.mark.parametrize("operation", ["prepare", "control", "heartbeat", "outcome"])
async def test_a_request_without_an_answer_is_repeated_and_the_function_runs_once(
    tmp_path: Path, operation: str, step: str,
) -> None:
    ran: list[str] = []

    async def beats(marker: str) -> str:
        ran.append(marker)
        await activity.context().heartbeat()
        return "done"

    server = PreparedServer()
    server.outage = {operation: [step, step]}
    worker = await server.worker(handler=beats)
    commands = await worker._run_workflow_task(server.task(tmp_path / "callback"))
    assert commands is not None and serializer.decode_envelope(commands[0]["result"]) == "done"
    assert len(ran) == 1 and len(server.reports) == 1
    assert server.trace.count("prepare") == 1, "a repeated admission is the same attempt"
    server.client.fail_workflow_task.assert_not_awaited()


async def test_an_outage_that_outlasts_the_lease_ends_the_workflow_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    server = PreparedServer()
    server.outage = {"outcome": ["refused"] * 1000}
    monkeypatch.setattr("tests.test_prepared_local_activity_worker.admission", functools.partial(
        admission, lease_expires_at=timestamp(2)))
    worker = await server.worker()
    assert await worker._run_workflow_task(server.task(tmp_path / "callback")) is None
    assert server.trace.count("outcome refused") > 1 and not server.reports
    server.client.complete_workflow_task.assert_not_awaited()
    assert not worker._prepared_local_callbacks


@pytest.mark.parametrize("policy", ["try_cancel", "wait_cancellation_completed"])
@pytest.mark.parametrize("handler", [endless_coroutine, endless_function])
async def test_control_stops_and_joins_a_running_local_callback(
    tmp_path: Path, policy: str, handler: Any,
) -> None:
    server = PreparedServer()
    server.client.get_cluster_info.return_value["worker_protocol"]["server_capabilities"].update(
        prepared_local_activity_cancellation_policies=["try_cancel", "wait_cancellation_completed"],
    )
    worker = await server.worker(handler=handler)
    marker = tmp_path / "callback"
    task = server.task(marker)
    outcome = replay(SequentialWorkflow, [], [str(marker), False, policy])
    pending = asyncio.create_task(worker._execute_prepared_local_activity(task, [], outcome))
    try:
        await wait_for_file(marker)
        started = time.monotonic()
        server.stop = True
        with pytest.raises(PreparedCancellationObserved):
            await asyncio.wait_for(pending, timeout=7.0)
        assert time.monotonic() - started < 4.0
        assert Path(str(marker) + ".ended").exists()
        assert server.trace.count("acknowledge-cancellation") == 1 and "outcome" not in server.trace
        assert task["_prepared_cancellation_context"]["request_id"] == "request-1"
        assert not worker._prepared_local_callbacks
        server.client.complete_workflow_task.assert_not_awaited()
        server.client.fail_workflow_task.assert_not_awaited()
    finally:
        if not pending.done():
            pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)


async def test_a_worker_with_workflows_announces_everything_about_local_activities() -> None:
    server = PreparedServer()
    await server.worker()
    manifest = server.client.register_worker.await_args.kwargs["capability_manifest"]
    assert manifest["prepared_local_activities"]["implementation"] == "durable_sequential_admission"
    assert manifest["prepared_local_activity_groups"]["implementation"] == "durable_atomic_all_admission"
    assert manifest["prepared_local_activity_cancellation_policies"]["supported"] is True
    assert set(server.client.register_worker.await_args.kwargs["capabilities"]) >= {
        "prepared_local_activities", "prepared_local_activity_groups", "prepared_local_activity_cancellation_policies",
    }


async def test_descendant_stop_keeps_local_observation_time_and_canonical_root_time_distinct(
    tmp_path: Path,
) -> None:
    server = PreparedServer()
    worker = await server.worker()
    task = server.task(tmp_path / "unused")
    root = snapshot()
    observed = {"request_id": root["request_id"], "requested_at": "2026-10-01T00:00:05Z",
                "cleanup_deadline_at": root["cleanup_deadline_at"], "history_refresh_page_token": "canonical-page"}
    server.client.heartbeat_workflow_task.return_value = {
        "task_id": "task", "lease_owner": "owner", "workflow_task_attempt": 3, "renewed": True,
        "cancellation_request": observed,
    }

    async def stopped(*_: Any) -> list[dict[str, Any]]:
        task["_prepared_cancellation_context"] = root
        server.history = [request()]
        raise PreparedCancellationObserved("original callback joined")

    async def delivered(**kwargs: Any) -> dict[str, Any]:
        assert kwargs["call_kind"] == "local_activity"
        server.history.append({**delivery(), "payload": {**delivery()["payload"], "call_kind": "local_activity"}})
        return {"delivered": True}

    worker._execute_prepared_local_activity = stopped  # type: ignore[method-assign]
    server.client.deliver_workflow_cancellation.side_effect = delivered
    outcome, _ = await worker._replay_workflow_claim(
        SequentialWorkflow, task, [], ["unused"], payload_codec="avro",
        execute_local=lambda _: pytest.fail("callback reexecuted after joined stop"),
    )
    assert outcome.prepared_local_activity is None and len(outcome.commands) == 1
    assert task["cancellation_request"] == observed
    assert task["cancellation_request"]["requested_at"] != root["requested_at"]
    assert server.client.deliver_workflow_cancellation.await_count == 1


@pytest.mark.parametrize(("handler", "runs_on"), [
    (deaf_function, "activity thread"), (deaf_coroutine, "prepared local callback"),
])
async def test_a_function_that_cant_be_stopped_keeps_the_capacity_until_it_ends(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, handler: Any, runs_on: str,
) -> None:
    monkeypatch.setattr(_prepared_local_activity, "_STOP_TIMEOUT", 0.1)
    server = PreparedServer()
    worker = await server.worker(handler=handler)
    worker._shutdown_timeout = 0.1
    worker.max_concurrent_workflow_tasks = 1
    worker._wf_semaphore = asyncio.Semaphore(1)
    marker = tmp_path / "callback"
    await worker._reserve_workflow_capacity()
    pending = worker._admit_workflow_work(server.task(marker), "workflow")
    await wait_for_file(marker)
    callback = next(iter(worker._prepared_local_callbacks))
    try:
        server.stop = True
        assert await asyncio.wait_for(pending, timeout=4.0) is None
        assert callback.stopped is False
        assert worker._current_task_slots()["workflow_available"] == 0 and worker._workflow_reserved == 1
        assert "acknowledge-cancellation" not in server.trace and "outcome" not in server.trace
        server.client.complete_workflow_task.assert_not_awaited()
        server.client.fail_workflow_task.assert_not_awaited()
        with pytest.raises(RuntimeError, match=f"unconfirmed {runs_on} stop.*registration remains active"):
            await worker._shutdown()
        server.client.deregister_worker_registration.assert_not_awaited()
    finally:
        Path(str(marker) + ".ended").touch()
        Path(str(marker) + ".release").touch()
    assert await asyncio.wait_for(callback.wait_until_stopped(), timeout=4.0)
    for _ in range(400):
        if "acknowledge-cancellation" in server.trace:
            break
        await asyncio.sleep(0.01)
    assert "acknowledge-cancellation" in server.trace
    assert not worker._prepared_local_callbacks and "outcome" not in server.trace
