from __future__ import annotations

from typing import Any

import pytest

from durable_workflow import serializer, workflow
from durable_workflow.cancellation import CancellationPolicy, ParentClosePolicy
from durable_workflow.workflow import (
    CompleteUpdate,
    LocalActivityExecutionAborted,
    RecordLocalActivity,
    query_state,
    replay,
    validate_update,
)
from tests.applied_messages import answer_update
from tests.test_cancellation_context import request
from tests.test_prepared_local_activity_groups import local_event
from tests.test_updates import _update_accepted_event

POLICIES = ("try_cancel", "wait_cancellation_completed")


@workflow.defn(name="prepared.policy-group")
class PolicyGroupWorkflow:
    def run(self, ctx: Any, policy: str = "wait_cancellation_completed") -> Any:
        return (yield [ctx.local_activity("prepared.group", []),
                      ctx.local_activity("prepared.group", [], cancellation_policy=policy)])


@workflow.defn(name="prepared.policy")
class PolicyWorkflow:
    def run(self, ctx: Any, policy: Any = None, group: bool = False) -> Any:
        call = ctx.local_activity("prepared.callback", [], cancellation_policy=policy)
        self.result = None
        self.result = yield [ctx.local_activity("prepared.callback", []), [call]] if group else call
        return self.result

    @workflow.query(name="result")
    def result_query(self) -> Any:
        return self.result

    @workflow.update("inspect")
    def inspect(self) -> Any:
        return self.result

    @workflow.update_validator("inspect")
    def validate_inspect(self) -> Any:
        return self.result


def history(policy: str | None, *, complete: bool = False) -> list[dict[str, Any]]:
    payload: dict[str, Any] = {"sequence": 1, "activity_type": "prepared.callback", "execution_mode": "local"}
    if policy is not None:
        payload["activity"] = {"cancellation_policy": policy}
    events = [{"event_type": kind, "payload": dict(payload)} for kind in ("ActivityScheduled", "ActivityStarted")]
    if complete:
        events.append({"event_type": "ActivityCompleted", "payload": {
            **payload, "result": serializer.envelope(b"completed"),
        }})
    return events


@pytest.mark.parametrize("policy", [*POLICIES, CancellationPolicy.TRY_CANCEL,
                                    CancellationPolicy.WAIT_CANCELLATION_COMPLETED])
def test_explicit_policy_is_preserved_before_admission(policy: Any) -> None:
    outcome = replay(PolicyWorkflow, [], [policy],
                     local_activity_executor=lambda _: pytest.fail("callback ran before admission"))
    call = outcome.prepared_local_activity
    assert call is not None and not call.recover
    assert call.descriptor("avro")["cancellation_policy"] == policy
    assert "outcome" not in call.descriptor("avro")


@pytest.mark.parametrize("policy", [None, *POLICIES])
def test_cold_replay_retains_policy_and_skips_completed_callback(policy: str | None) -> None:
    pending = replay(PolicyWorkflow, history(policy), [policy])
    call = pending.prepared_local_activity
    assert call is not None and call.recover
    assert call.descriptor("avro").get("cancellation_policy") == policy
    completed = replay(PolicyWorkflow, history(policy, complete=True), [policy])
    assert completed.prepared_local_activity is None
    assert completed.commands[0].result == b"completed"  # type: ignore[union-attr]
    assert query_state(PolicyWorkflow, history(policy, complete=True), [policy], "result") == b"completed"


@pytest.mark.parametrize("recorded,authored", [
    (None, "wait_cancellation_completed"), ("wait_cancellation_completed", None),
    ("wait_cancellation_completed", "try_cancel"), ("try_cancel", "wait_cancellation_completed"),
])
@pytest.mark.parametrize("cancelled", [False, True])
def test_a_later_attempt_keeps_the_options_of_the_first(
    recorded: str | None, authored: str | None, cancelled: bool,
) -> None:
    assert replay(PolicyWorkflow, history(recorded, complete=True), [authored]).commands == [
        workflow.CompleteWorkflow(b"completed"),
    ]
    events = history(recorded)
    events[0]["payload"]["activity"] = {
        **({"cancellation_policy": recorded} if recorded else {}),
        "retry_policy": {
            "snapshot_version": 1, "max_attempts": 3, "backoff_seconds": [5], "non_retryable_error_types": [],
            "start_to_close_timeout": None, "schedule_to_start_timeout": None, "schedule_to_close_timeout": 300,
            "heartbeat_timeout": 20,
        },
    }
    if cancelled:
        events.append(request())
    outcome = replay(PolicyWorkflow, events, [authored], run_id="run-1")
    if cancelled:
        assert outcome.cancellation_delivery is not None
        return
    assert outcome.prepared_local_activity is not None
    descriptor = outcome.prepared_local_activity.descriptor("avro")
    assert descriptor.get("cancellation_policy") == recorded
    assert descriptor["retry_policy"] == {"max_attempts": 3, "backoff_seconds": [5], "non_retryable_error_types": []}
    assert descriptor["schedule_to_close_timeout"] == 300 and descriptor["heartbeat_timeout"] == 20
    assert "start_to_close_timeout" not in descriptor


def test_atomic_group_recovery_preserves_policy_from_canonical_nested_snapshot() -> None:
    events = []
    for sequence in (1, 2):
        events.append(local_event("ActivityScheduled", sequence, activity={
            "cancellation_policy": "try_cancel" if sequence == 1 else "wait_cancellation_completed",
        }))
        events.append(local_event("ActivityStarted", sequence))
    outcome = replay(PolicyGroupWorkflow, events, [])
    group = outcome.prepared_local_activity_group
    assert group is not None and group.committed and all(call.recover for call in group.calls)
    assert group.calls[1].descriptor("avro")["cancellation_policy"] == "wait_cancellation_completed"
    changed = replay(PolicyGroupWorkflow, events, ["try_cancel"]).prepared_local_activity_group
    assert changed is not None
    assert changed.calls[1].descriptor("avro")["cancellation_policy"] == "wait_cancellation_completed"


@pytest.mark.parametrize("policy", ["abandon", CancellationPolicy.ABANDON, "unknown", 1, False,
                                    ParentClosePolicy.ABANDON])
def test_local_abandon_and_malformed_authoring_are_refused(policy: Any) -> None:
    with pytest.raises(ValueError, match="local activity"):
        RecordLocalActivity("prepared.callback", [], cancellation_policy=policy)


@pytest.mark.parametrize("group", [False, True])
def test_a_policy_needs_no_worker_option(group: bool) -> None:
    outcome = replay(PolicyWorkflow, [], ["wait_cancellation_completed", group],
                     local_activity_executor=lambda _: pytest.fail("it ran before its admission"))
    assert outcome.commands == []
    assert (outcome.prepared_local_activity_group if group else outcome.prepared_local_activity) is not None
    with pytest.raises(LocalActivityExecutionAborted, match="explicit policies require prepared admission"):
        RecordLocalActivity("prepared.callback", [], cancellation_policy="try_cancel").to_server_command("queue")


@pytest.mark.parametrize("complete", [False, True])
def test_queries_updates_and_validators_replay_explicit_local_policy_without_running_callback(complete: bool) -> None:
    policy = "wait_cancellation_completed"
    events = history(policy, complete=complete)
    expected = b"completed" if complete else None
    assert query_state(PolicyWorkflow, events, [policy], "result") == expected
    assert validate_update(PolicyWorkflow, events, [policy], "inspect", []) == expected
    updated = answer_update(PolicyWorkflow, [*events, _update_accepted_event("inspect-1", "inspect", [])],
                           [policy], "inspect-1")
    assert updated == CompleteUpdate("inspect-1", None)  # It runs before the workflow goes on.
