"""A replay test reports a step whose arguments changed (.github#879)."""

import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import Worker, serializer, workflow
from durable_workflow._argument_comparison import differences
from durable_workflow.errors import ChangedArgumentsError
from durable_workflow.replay_verify import STATUS_DRIFTED, STATUS_REPLAYED, verify_replay
from durable_workflow.workflow import Replayer
from tests.test_worker import mock_client  # noqa: F401

# A copy of conformance/argument-comparison/cases-v1.json in durable-workflow/.github.
CASES = json.loads((Path(__file__).parent / "fixtures/shared/argument-comparison-cases.json").read_text())["cases"]


@pytest.mark.parametrize("case", CASES, ids=lambda case: case["name"])
def test_arguments_count_as_changed_like_in_every_other_sdk(case: dict[str, Any]) -> None:
    recorded, current = (
        serializer.decode(case[f"{side}_blob"], codec=serializer.AVRO_CODEC) for side in ("recorded", "current")
    )
    assert [path for path, _, _ in differences(recorded, current)] == case["differences"]
    assert [path for path, _, _ in differences(current, recorded)] == case["differences"]


def history(arguments: Any, *, local: bool = False, resolved: bool = True) -> list[dict[str, Any]]:
    activity = {"id": "activity-1", "type": "charge", "arguments": arguments}
    mode = {"execution_mode": "local", "local_activity": True} if local else {}
    events = [
        ("WorkflowStarted", {}),
        ("ActivityScheduled", {"sequence": 1, "activity_type": "charge", "activity": activity, **mode}),
        ("ActivityCompleted", {"sequence": 1, "activity_type": "charge", "activity": activity, **mode,
                               "result": serializer.envelope("paid")}),
    ]
    return [
        {"event_type": kind, "sequence": sequence, "payload": payload}
        for sequence, (kind, payload) in enumerate(events if resolved else events[:2], 1)
    ]


def charge(amount: Any, *, local: bool = False) -> type:
    @workflow.defn(name="order")
    class Order:
        def run(self, ctx: workflow.WorkflowContext) -> Any:
            step = ctx.local_activity if local else ctx.schedule_activity
            return (yield step("charge", [{"order": "o-1", "amount": amount}]))

    return Order


RECORDED = serializer.envelope([{"order": "o-1", "amount": 4200}])


@pytest.mark.parametrize("local", [False, True], ids=["activity", "local activity"])
@pytest.mark.parametrize("resolved", [True, False], ids=["completed", "open"])
def test_a_changed_argument_ends_the_replay(local: bool, resolved: bool) -> None:
    if local and not resolved:
        pytest.skip("history has a local activity only once it is complete")
    recorded = history(RECORDED, local=local, resolved=resolved)
    Replayer(workflows=[charge(4200, local=local)]).replay(recorded, [])
    Replayer(workflows=[charge(4200.0, local=local)]).replay(recorded, [])
    with pytest.raises(ChangedArgumentsError) as changed:
        Replayer(workflows=[charge(0, local=local)]).replay(recorded, [])
    assert changed.value.workflow_sequence == 1
    kind = "local activity" if local else "activity"
    assert str(changed.value).startswith(
        f'The arguments of {kind} "charge" (step 1) differ from the recorded ones (recorded -> now):\n'
        "  [0].amount: 4200 -> 0\n"
    )
    assert "accept_changed_arguments=['charge']" in str(changed.value)


def test_an_accepted_change_replays() -> None:
    accepting = Replayer(workflows=[charge(0)], accept_changed_arguments=["charge"])
    assert accepting.replay(history(RECORDED), []).arguments_not_compared == ()
    with pytest.raises(ChangedArgumentsError):
        Replayer(workflows=[charge(0)], accept_changed_arguments=["ship"]).replay(history(RECORDED), [])
    with pytest.raises(TypeError, match="must be a list"):
        Replayer(workflows=[charge(0)], accept_changed_arguments="charge")


def test_unreadable_arguments_are_named_and_not_compared() -> None:
    outcome = Replayer(workflows=[charge(0)]).replay(history({"codec": "avro", "blob": "AAAA"}), [])
    assert len(outcome.arguments_not_compared) == 1
    assert outcome.arguments_not_compared[0].startswith('activity "charge" (step 1): ')


def test_a_history_without_arguments_replays() -> None:
    assert Replayer(workflows=[charge(0)]).replay(history(None), []).arguments_not_compared == ()


def test_a_changed_child_workflow_argument_ends_the_replay_unless_accepted() -> None:
    def parent(amount: Any) -> type:
        @workflow.defn(name="billing")
        class Billing:
            def run(self, ctx: workflow.WorkflowContext) -> Any:
                return (yield ctx.start_child_workflow("invoice", [{"order": "o-1", "amount": amount}]))

        return Billing

    def child_history(arguments: Any) -> list[dict[str, Any]]:
        scheduled: dict[str, Any] = {
            "sequence": 1,
            "child_workflow_type": "invoice",
            "child_workflow_instance_id": "child-1",
            "child_workflow_run_id": "run-child-1",
            "parent_close_policy": "abandon",
            "cancellation_policy": "abandon",
        }
        if arguments is not None:
            scheduled["arguments"] = arguments
            scheduled["payload_codec"] = "avro"
        return [
            {"event_type": "WorkflowStarted", "sequence": 1, "payload": {}},
            {"event_type": "ChildWorkflowScheduled", "sequence": 2, "payload": scheduled},
            {"event_type": "ChildRunStarted", "sequence": 3, "payload": {
                "sequence": 1, "child_workflow_type": "invoice",
                "child_workflow_instance_id": "child-1", "child_workflow_run_id": "run-child-1",
            }},
            {"event_type": "ChildRunCompleted", "sequence": 4, "payload": {
                "sequence": 1, "result": serializer.envelope("inv-1"),
            }},
        ]

    Replayer(workflows=[parent(4200)]).replay(child_history(RECORDED), [])
    Replayer(workflows=[parent(4200.0)]).replay(child_history(RECORDED), [])
    with pytest.raises(ChangedArgumentsError) as changed:
        Replayer(workflows=[parent(0)]).replay(child_history(RECORDED), [])
    assert changed.value.workflow_sequence == 1
    assert str(changed.value).startswith(
        'The arguments of child workflow "invoice" (step 1) differ from the recorded ones (recorded -> now):\n'
        "  [0].amount: 4200 -> 0\n"
    )
    assert "accept_changed_arguments=['invoice']" in str(changed.value)
    assert Replayer(
        workflows=[parent(0)], accept_changed_arguments=["invoice"],
    ).replay(child_history(RECORDED), []).arguments_not_compared == ()

    # Older Server histories without ChildWorkflowScheduled.arguments stay valid
    # and report the child step as not compared (server#2042).
    legacy = Replayer(workflows=[parent(0)]).replay(child_history(None), [])
    assert len(legacy.arguments_not_compared) == 1
    assert legacy.arguments_not_compared[0].startswith('child workflow "invoice" (step 1): ')


def test_a_changed_signal_ends_the_replay_unless_it_is_accepted() -> None:
    def signal(amount: int) -> type:
        @workflow.defn(name="order")
        class Order:
            def run(self, ctx: workflow.WorkflowContext) -> Any:
                yield ctx.signal_external_workflow("billing-1", "charge", [amount])
                return "sent"

        return Order

    recorded = [
        {"event_type": "WorkflowStarted", "sequence": 1, "payload": {}},
        {"event_type": "ExternalSignalRequested", "sequence": 2, "payload": {
            "sequence": 1, "signal_name": "charge", "arguments": serializer.envelope([4200]),
            "target_workflow_instance_id": "billing-1", "target_workflow_run_id": None, "payload_codec": "avro",
            "request_id": "workflow-signal:run-1:1"}},
    ]
    Replayer(workflows=[signal(4200)]).replay(recorded, [], run_id="run-1")
    with pytest.raises(ChangedArgumentsError, match=r"\[0\]: 4200 -> 0"):
        Replayer(workflows=[signal(0)]).replay(recorded, [], run_id="run-1")
    Replayer(workflows=[signal(0)], accept_changed_arguments=["charge"]).replay(recorded, [], run_id="run-1")


def test_every_step_of_a_group_is_compared() -> None:
    @workflow.defn(name="order")
    class Order:
        def run(self, ctx: workflow.WorkflowContext) -> Any:
            return (yield [ctx.schedule_activity("charge", [1]), ctx.schedule_activity("ship", ["now"])])

    group = {"parallel_group_id": "parallel-activities:1:2", "parallel_group_kind": "activity",
             "parallel_group_base_sequence": 1, "parallel_group_size": 2}
    recorded = [
        {"event_type": "ActivityScheduled", "sequence": index, "payload": {
            "sequence": index, "activity_type": name, "parallel_group_path": [
                {**group, "parallel_group_index": index - 1}],
            "activity": {"id": name, "type": name, "arguments": serializer.envelope(arguments)}}}
        for index, (name, arguments) in enumerate([("charge", [1]), ("ship", ["later"])], 1)
    ]
    with pytest.raises(ChangedArgumentsError, match=r'"ship" \(step 2\)') as changed:
        Replayer(workflows=[Order]).replay(recorded, [])
    assert changed.value.workflow_sequence == 2
    Replayer(workflows=[Order], accept_changed_arguments=["ship"]).replay(recorded, [])


def test_verify_replay_reports_the_change_as_drift() -> None:
    report = verify_replay(charge(0), history(RECORDED))
    assert report.status == STATUS_DRIFTED
    assert report.error is not None and "[0].amount: 4200 -> 0" in report.error["message"]
    assert verify_replay(charge(0), history(RECORDED), accept_changed_arguments=["charge"]).status == STATUS_REPLAYED


def task(run_id: str = "run-1") -> dict[str, Any]:
    return {
        "task_id": "task-1", "workflow_id": "order-1", "run_id": run_id, "workflow_type": "order",
        "workflow_task_attempt": 1, "history_events": history(RECORDED),
        "arguments": serializer.encode([], codec="avro"), "payload_codec": "avro",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("setting", ["off", "warn"])
async def test_a_worker_goes_on_with_the_recorded_result(
    setting: str, mock_client: AsyncMock, caplog: pytest.LogCaptureFixture,  # noqa: F811
) -> None:
    worker = Worker(mock_client, task_queue="q", workflows=[charge(0)], changed_arguments=setting)
    for run_id in ("run-1", "run-1", "run-2"):
        commands = await worker._run_workflow_task(task(run_id))
        assert commands is not None and commands[0]["type"] == "complete_workflow"
    warnings = [record.getMessage() for record in caplog.records if "arguments of" in record.getMessage()]
    # A run is replayed many times and warns once for each step.
    assert warnings == ([] if setting == "off" else [
        f'workflow order-1, run {run}: the arguments of activity "charge" (step 1) differ from the recorded ones '
        "at [0].amount. The run goes on with the recorded result"
        for run in ("run-1", "run-2")
    ])


@pytest.mark.asyncio
async def test_a_worker_can_hold_the_run(mock_client: AsyncMock) -> None:  # noqa: F811
    worker = Worker(mock_client, task_queue="q", workflows=[charge(0)], changed_arguments="block")
    assert await worker._run_workflow_task(task()) is None
    mock_client.complete_workflow_task.assert_not_awaited()
    failure = mock_client.fail_workflow_task.await_args.kwargs
    assert failure["failure_reason"] == "activity_identity_mismatch"
    assert failure["failure_type"] == "ChangedArgumentsError"
    assert "[0].amount" in failure["message"]
    assert "4200" not in str(failure)


def test_the_setting_is_checked(mock_client: AsyncMock) -> None:  # noqa: F811
    with pytest.raises(ValueError, match='"off", "warn" or "block"'):
        Worker(mock_client, task_queue="q", workflows=[charge(0)], changed_arguments="fail")
