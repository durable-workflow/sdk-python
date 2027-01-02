"""Groups of local activities, also in the cleanup of a cancelled run or scope.

The two recorded runs are from a worker with prepared local activities.
"""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import ActivityFailure, CancellationScopeCancelled, Client, Worker, activity, workflow
from durable_workflow.errors import ActivityFailed, CancellationScopeNotSupported
from durable_workflow.workflow import RecordLocalActivity, replay
from tests.local_groups_workflow import RefundTwo

FIXTURES = Path(__file__).parent / "fixtures"
REFUNDS = ["refunded first", "refunded second"]


def recorded(case: str) -> dict[str, Any]:
    return json.loads((FIXTURES / f"local-groups-{case}.json").read_text())  # type: ignore[no-any-return]


def step(run: dict[str, Any], events: int, in_scope: bool, **options: Any) -> workflow.ReplayOutcome:
    return replay(RefundTwo, run["history"][:events], [in_scope], workflow_id=run["workflow_id"],
                  run_id=run["run_id"], payload_codec="avro", **options)


def position(run: dict[str, Any], event_type: str, sequence: int | None = None) -> int:
    """How many events there are up to and with this one."""
    return next(i for i, event in enumerate(run["history"], 1) if event["type"] == event_type
                and sequence in (None, event["payload"].get("sequence")))


def completes(command: RecordLocalActivity) -> str:
    command.arguments_envelope = command.result_envelope = {"codec": "avro", "blob": ""}
    command.outcome = {"outcome": "completed", "attempts": [{"attempt": 1, "outcome": "completed"}]}
    return f"refunded {command.arguments[0]}"


def executor(ran: list[Any]) -> Any:
    def run(work: Any) -> Any:
        members = work if isinstance(work, list) else [work]
        ran.append([command.arguments[0] for command in members])
        results = [completes(command) for command in members]
        return results if isinstance(work, list) else results[0]
    return run


def test_the_members_of_a_prepared_group_may_end_in_any_order() -> None:
    run = recorded("run")
    ended = [event["payload"]["sequence"] for event in run["history"] if event["type"] == "ActivityCompleted"]
    assert ended == [3, 2]
    outcome = step(run, position(run, "ActivityCompleted", 2), False)
    (effect, _timer) = outcome.commands
    assert isinstance(effect, workflow.RecordSideEffect) and effect.result == REFUNDS


def test_a_cleanup_in_a_cancelled_scope_runs_its_group_with_the_task() -> None:
    # Until the run's own delivery, the Server refuses a prepared one (sdk-python#655).
    run = recorded("scope")
    ran: list[Any] = []
    outcome = step(run, position(run, "CancellationScopeDelivered"), True,
                   local_activity_executor=executor(ran))
    assert ran == [["first", "second"]]
    assert outcome.prepared_local_activity_group is None
    first, second, effect = outcome.commands[:3]
    assert isinstance(effect, workflow.RecordSideEffect) and effect.result == REFUNDS
    for command in (first, second):
        sent = command.to_server_command("q")
        assert sent["type"] == "record_local_activity"
        assert not [name for name in sent if name.startswith("parallel_group")]


def test_a_group_that_ran_with_its_task_replays() -> None:
    run = recorded("scope")
    for events in (position(run, "ActivityCompleted", 4), len(run["history"]) - 1):
        outcome = step(run, events, True, local_activity_executor=lambda _: pytest.fail("it ran again"))
        assert not [command for command in outcome.commands if isinstance(command, RecordLocalActivity)]


@workflow.defn(name="tests.local-group")
class Group:
    def run(self, ctx, shape):  # type: ignore[no-untyped-def]
        def local(name: str) -> Any:
            return ctx.local_activity("refund", [name, 0])

        steps = {
            "flat": lambda: [local("a"), local("b")],
            "nested": lambda: [[local("a"), local("b")], local("c")],
            "mixed": lambda: [local("a"), ctx.start_timer(5)],
        }[shape]()
        try:
            return (yield steps)
        except ActivityFailed as error:
            return f"failed: {error}"


@pytest.mark.parametrize(("shape", "result"), [
    ("flat", ["refunded a", "refunded b"]), ("nested", [["refunded a", "refunded b"], "refunded c"])])
def test_a_group_needs_no_setting(shape: str, result: Any) -> None:
    ran: list[Any] = []
    commands = replay(Group, [], [shape], local_activity_executor=executor(ran)).commands
    assert len(ran) == 1
    assert commands[-1] == workflow.CompleteWorkflow(result)
    assert [type(command) for command in commands[:-1]] == [RecordLocalActivity] * len(ran[0])


def test_the_first_failed_member_in_the_list_is_raised() -> None:
    def run(members: list[RecordLocalActivity]) -> list[Any]:
        for command in members:
            completes(command)
        return [ActivityFailed("a broke"), ActivityFailed("b broke")]

    commands = replay(Group, [], ["flat"], local_activity_executor=run).commands
    assert commands[-1] == workflow.CompleteWorkflow("failed: a broke")
    assert len(commands) == 3


def test_a_group_with_other_steps_needs_no_setting() -> None:
    outcome = replay(Group, [], ["mixed"], local_activity_executor=lambda _: pytest.fail("it ran before its admission"))
    group = outcome.prepared_local_activity_group
    assert outcome.commands == [] and group is not None and group.size == 2


def test_a_mixed_group_in_a_shield_is_refused() -> None:
    @workflow.defn(name="refund-two")
    class Mixed(RefundTwo):
        def run(self, ctx, in_scope):  # type: ignore[no-untyped-def]
            def wait(_scope: Any) -> Any:
                try:
                    yield ctx.start_timer(600)
                except CancellationScopeCancelled:
                    with ctx.cancellation_shield():
                        try:
                            yield [ctx.local_activity("refund", ["first", 1]), ctx.start_timer(1)]
                        except Exception:
                            yield ctx.side_effect(lambda: "the workflow's code got the error")

            yield from ctx.cancellation_scope(wait)

    run = recorded("scope")
    with pytest.raises(CancellationScopeNotSupported, match="a list of their own"):
        replay(
            Mixed, run["history"][:position(run, "CancellationScopeDelivered")], [True],
            workflow_id=run["workflow_id"], run_id=run["run_id"], payload_codec="avro",
            local_activity_executor=lambda _: pytest.fail("it ran"),
        )


async def in_worker(names: list[str], fn: Any, cancelled: list[bool] | None = None, **options: Any) -> Any:
    async with Client("http://test", worker_token="worker") as client:
        worker = Worker(client, task_queue="queue", activities=[fn], **options)
        answers = iter(cancelled or [])
        worker._renew_local_workflow_lease = AsyncMock(  # type: ignore[method-assign]
            side_effect=lambda _task: next(answers, bool(cancelled)))
        commands = [RecordLocalActivity("tests.member", [name]) for name in names]
        results = await worker._execute_local_group(
            {"task_id": "task", "workflow_task_attempt": 1}, commands, payload_codec="avro")
        return results, commands, worker._renew_local_workflow_lease


async def test_the_members_run_at_the_same_time_and_keep_their_order() -> None:
    together = threading.Barrier(3, timeout=5)

    @activity.defn(name="tests.member")
    def member(name: str) -> str:
        together.wait()
        return name

    results, commands, _ = await in_worker(["a", "b", "c"], member)
    assert results == ["a", "b", "c"]
    assert all(command.outcome["outcome"] == "completed" for command in commands)


@pytest.mark.parametrize("in_a_thread", [False, True])
async def test_a_member_that_returns_in_time_completes_although_another_one_blocks_the_loop(
    in_a_thread: bool,
) -> None:
    began = threading.Event()

    def quick(name: str) -> str:
        began.wait(5)
        return name

    async def quick_coroutine(name: str) -> str:
        return name

    async def slow() -> None:
        began.set()
        time.sleep(1.2)

    async with Client("http://test", worker_token="worker") as client:
        worker = Worker(client, task_queue="queue", activities=[
            activity.defn(name="tests.quick")(quick if in_a_thread else quick_coroutine),
            activity.defn(name="tests.slow")(slow),
        ])
        worker._renew_local_workflow_lease = AsyncMock(return_value=False)  # type: ignore[method-assign]
        commands = [RecordLocalActivity("tests.quick", ["in time"], start_to_close_timeout=1),
                    RecordLocalActivity("tests.slow", [], start_to_close_timeout=1)]
        results = await worker._execute_local_group(
            {"task_id": "task", "workflow_task_attempt": 1}, commands, payload_codec="avro")
    assert results[0] == "in time"
    assert [command.outcome["outcome"] for command in commands] == ["completed", "timed_out"]


async def test_more_members_than_slots_all_run() -> None:
    @activity.defn(name="tests.member")
    def member(name: str) -> str:
        return name

    names = [str(number) for number in range(7)]
    assert (await in_worker(names, member, max_concurrent_workflow_tasks=2))[0] == names


async def test_a_cancellation_waits_for_a_group_that_has_begun() -> None:
    ran: list[str] = []

    @activity.defn(name="tests.member")
    async def member(name: str) -> str:
        ran.append(name)
        return name

    # The first renewal comes before the group, and the run is cancelled right after it.
    assert (await in_worker(["a", "b"], member, [False, True]))[0] == ["a", "b"]
    assert sorted(ran) == ["a", "b"]
    with pytest.raises(workflow.LocalActivityCancelled):
        await in_worker(["c"], member, [True])
    assert "c" not in ran


@pytest.mark.parametrize(("error", "message"), [
    (ValueError(), "ValueError was raised without a message."),
    (ValueError(" \n"), "ValueError was raised without a message."),
    (ActivityFailure("stock.empty", ""), "stock.empty was raised without a message."),
    (ValueError("  x  "), "  x  "),
])
async def test_the_message_of_a_local_failure_is_the_one_of_any_other_activity(error: Exception, message: str) -> None:
    @activity.defn(name="tests.member")
    async def member(name: str) -> str:
        raise error

    results, commands, _ = await in_worker(["a", "b"], member)
    assert [str(result) for result in results] == [message, message]
    assert commands[0].outcome["message"] == message


async def test_one_failed_member_leaves_the_others_their_result() -> None:
    @activity.defn(name="tests.member")
    async def member(name: str) -> str:
        if name == "a":
            raise RuntimeError("a broke")
        return name

    results, commands, _ = await in_worker(["a", "b"], member)
    assert isinstance(results[0], ActivityFailed) and results[1] == "b"
    assert [command.outcome["outcome"] for command in commands] == ["failed", "completed"]
