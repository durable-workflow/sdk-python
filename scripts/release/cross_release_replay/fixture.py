"""Leaves runs open and ends them, once with the previous release of the SDK and once with the next one.

``replay.py`` starts this file with the interpreter of each release:

  fixture.py leave DIRECTORY         start every case, and stop the worker at its checkpoint
  fixture.py finish DIRECTORY        end the runs that another worker has left
  fixture.py replay CASE HISTORY…    replay finished histories without a Server
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any, NamedTuple

from durable_workflow import Client, Worker, activity, workflow
from durable_workflow import worker as worker_module
from durable_workflow.errors import ChildWorkflowFailed, NonDeterministicReplayError

QUEUE = "cross-release-replay"
SWAPPED = "reorder-after-restart"
CHILD_WORKFLOW_TYPE = "release-replay.charge-customer"
AFTER_CHECKPOINT = "release-replay.after-checkpoint"


# Activities


@activity.defn(name="golden.greet")
def greet(name: str) -> str:
    return f"hello {name}"


@activity.defn(name="golden.notify")
def notify(approved_by: str) -> str:
    return f"notified {approved_by}"


@activity.defn(name="golden.version-new-path")
def version_new_path() -> str:
    return "new-path"


@activity.defn(name="golden.version-old-path")
def version_old_path() -> str:
    return "old-path"


@activity.defn(name="golden.reserve-inventory")
def reserve_inventory(order_id: str) -> str:
    return f"reservation-{order_id}"


@activity.defn(name="golden.release-inventory")
def release_inventory(order_id: str, reservation_id: str, reason: str) -> str:
    return f"released {reservation_id} for {order_id}: {reason}"


@activity.defn(name="release-replay.echo")
def echo(value: str) -> str:
    return value


@activity.defn(name=AFTER_CHECKPOINT)
def after_checkpoint(value: Any) -> dict[str, Any]:
    return {"after-checkpoint": value}


ACTIVITIES = [
    greet, notify, version_new_path, version_old_path, reserve_inventory, release_inventory, echo,
    after_checkpoint,
]


# The first seven workflows belong to the sets in durable-workflow/.github. Raise
# FIXTURE_VERSION in replay.py when you change one, its name or its input.


@workflow.defn(name="release-replay.single-activity")
class SingleActivity:
    def __init__(self) -> None:
        self.resumed = False

    @workflow.signal("resume")
    def resume(self) -> None:
        self.resumed = True

    def run(self, ctx, name):  # type: ignore[no-untyped-def]
        greeting = yield ctx.schedule_activity("golden.greet", [name])
        yield ctx.wait_condition(lambda: self.resumed, key="resume")
        after = yield ctx.schedule_activity(AFTER_CHECKPOINT, [greeting])
        return {"outcome": greeting, "after": after}


@workflow.defn(name="release-replay.signal-wait")
class SignalWait:
    def __init__(self) -> None:
        self.approved_by: str | None = None
        self.resumed = False

    @workflow.signal("approve")
    def approve(self, approved_by: str) -> None:
        self.approved_by = approved_by

    @workflow.signal("resume")
    def resume(self) -> None:
        self.resumed = True

    def run(self, ctx):  # type: ignore[no-untyped-def]
        satisfied = yield ctx.wait_condition(lambda: self.approved_by is not None, key="approval", timeout=300)
        if not satisfied:
            return "timed-out"
        notified = yield ctx.schedule_activity("golden.notify", [self.approved_by])
        yield ctx.wait_condition(lambda: self.resumed, key="resume")
        after = yield ctx.schedule_activity(AFTER_CHECKPOINT, [notified])
        return {"outcome": notified, "after": after}


@workflow.defn(name="release-replay.condition-timeout")
class ConditionTimeout:
    def __init__(self) -> None:
        self.resumed = False

    @workflow.signal("resume")
    def resume(self) -> None:
        self.resumed = True

    def run(self, ctx):  # type: ignore[no-untyped-def]
        satisfied = yield ctx.wait_condition(lambda: False, key="approval", timeout=1)
        outcome = "satisfied" if satisfied else "timed-out"
        yield ctx.wait_condition(lambda: self.resumed, key="resume")
        after = yield ctx.schedule_activity(AFTER_CHECKPOINT, [outcome])
        return {"outcome": outcome, "after": after}


@workflow.defn(name="release-replay.update-wait")
class UpdateWaitV2:
    def __init__(self) -> None:
        self.recorded: str | None = None
        self.resumed = False

    @workflow.update("record")
    def record(self, value: str) -> dict[str, str]:
        self.recorded = value
        return {"recorded": value}

    @workflow.signal("resume")
    def resume(self) -> None:
        self.resumed = True

    def run(self, ctx):  # type: ignore[no-untyped-def]
        yield ctx.wait_condition(lambda: self.recorded is not None, key="until-update")
        yield ctx.wait_condition(lambda: self.resumed, key="resume")
        after = yield ctx.schedule_activity(AFTER_CHECKPOINT, [self.recorded])
        return {"outcome": self.recorded, "after": after}


@workflow.defn(name="release-replay.version-marker")
class VersionMarker:
    def __init__(self) -> None:
        self.resumed = False

    @workflow.signal("resume")
    def resume(self) -> None:
        self.resumed = True

    def run(self, ctx):  # type: ignore[no-untyped-def]
        version = yield ctx.get_version("golden-version", 1, 2)
        path = "golden.version-new-path" if version >= 2 else "golden.version-old-path"
        chosen = yield ctx.schedule_activity(path, [])
        yield ctx.wait_condition(lambda: self.resumed, key="resume")
        after = yield ctx.schedule_activity(AFTER_CHECKPOINT, [chosen])
        return {"outcome": chosen, "after": after}


@workflow.defn(name=CHILD_WORKFLOW_TYPE)
class ChargeCustomer:
    def run(self, ctx, order_id, reservation_id):  # type: ignore[no-untyped-def]
        """Decline every charge so the parent compensates."""
        yield from ()
        raise RuntimeError("card declined")


@workflow.defn(name="release-replay.saga-compensation")
class SagaCompensation:
    def __init__(self) -> None:
        self.resumed = False

    @workflow.signal("resume")
    def resume(self) -> None:
        self.resumed = True

    def run(self, ctx, order_id):  # type: ignore[no-untyped-def]
        reservation_id = yield ctx.schedule_activity("golden.reserve-inventory", [order_id])
        try:
            outcome = yield ctx.start_child_workflow(CHILD_WORKFLOW_TYPE, [order_id, reservation_id])
        except ChildWorkflowFailed:
            outcome = yield ctx.schedule_activity(
                "golden.release-inventory", [order_id, reservation_id, "charge failed"],
            )
        yield ctx.wait_condition(lambda: self.resumed, key="resume")
        after = yield ctx.schedule_activity(AFTER_CHECKPOINT, [outcome])
        return {"outcome": outcome, "after": after}


@workflow.defn(name=f"release-replay.{SWAPPED}")
class ReorderAfterRestart:
    """The first result selects an activity on one branch and a timer on the other."""

    def __init__(self) -> None:
        self.resumed = False

    @workflow.signal("resume")
    def resume(self) -> None:
        self.resumed = True

    def run(self, ctx):  # type: ignore[no-untyped-def]
        first = yield ctx.schedule_activity("release-replay.echo", ["first"])
        if first == "first":
            second = yield ctx.schedule_activity("release-replay.echo", ["second"])
        else:
            yield ctx.start_timer(1)
            second = "timer"
        yield ctx.wait_condition(lambda: self.resumed, key="resume")
        after = yield ctx.schedule_activity(AFTER_CHECKPOINT, [[first, second]])
        return {"outcome": [first, second], "after": after}


@workflow.defn(name="release-replay.group")
class Group:
    def run(self, ctx):  # type: ignore[no-untyped-def]
        return (yield [ctx.schedule_activity("release-replay.echo", ["done"]), ctx.start_timer(3)])


@workflow.defn(name="release-replay.race")
class Race:
    def __init__(self) -> None:
        self.answered = self.resumed = False

    @workflow.signal("answer")
    def answer(self) -> None:
        self.answered = True

    @workflow.signal("resume")
    def resume(self) -> None:
        self.resumed = True

    def run(self, ctx):  # type: ignore[no-untyped-def]
        first = yield ctx.select({
            "answered": ctx.wait_condition(lambda: self.answered, key="answered"), "late": ctx.start_timer(3600),
        })
        yield first.handles["late"].cancel()
        yield ctx.wait_condition(lambda: self.resumed, key="resume")
        return first.key


@workflow.defn(name="release-replay.continue-as-new")
class ContinueAsNew:
    def __init__(self) -> None:
        self.resumed = False

    @workflow.signal("resume")
    def resume(self) -> None:
        self.resumed = True

    def run(self, ctx, count):  # type: ignore[no-untyped-def]
        if count == 0:
            return ctx.continue_as_new(1)
        value = yield ctx.side_effect(lambda: count)
        yield ctx.wait_condition(lambda: self.resumed, key="resume")
        return value


class Case(NamedTuple):
    """One run: what it gets, and where the worker stops."""

    workflow: type
    input: list[Any] = []
    # The event before the worker stops. A condition is named by its key.
    checkpoint: str = "resume"
    # A condition's key, and the message that the run gets when that condition is open.
    first: tuple[str, str, list[Any]] | None = None
    # What the run gets while no worker runs.
    between: tuple[str, list[Any]] | None = None
    # The signals that it gets from the next worker's side.
    then: tuple[str, ...] = ("resume",)


CASES = {
    "single-activity": Case(SingleActivity, ["Ada"]),
    "signal-wait": Case(SignalWait, first=("approval", "approve", ["Grace"])),
    "condition-timeout": Case(ConditionTimeout),
    "update-wait": Case(UpdateWaitV2, first=("until-update", "record", ["update-result"])),
    "version-marker": Case(VersionMarker),
    "saga-compensation": Case(SagaCompensation, ["order-7"]),
    # replay.py swaps the two recorded results of this run while no worker runs.
    SWAPPED: Case(ReorderAfterRestart),
    "ordered": Case(ReorderAfterRestart),
    "early-signal": Case(SignalWait, checkpoint="approval", between=("approve", ["Grace"])),
    "early-update": Case(UpdateWaitV2, checkpoint="until-update", between=("record", ["update-result"])),
    "open-group": Case(Group, checkpoint="ActivityCompleted", then=()),
    "open-race": Case(Race, checkpoint="answered", then=("answer", "resume")),
    "decided-race": Case(Race, first=("answered", "answer", [])),
    "continue-as-new": Case(ContinueAsNew, [0]),
}
UPDATE = "record"


# Runs


async def events_of(client: Client, run: dict[str, Any]) -> list[dict[str, Any]]:
    export = await client.export_history(run["workflow_id"], run["run_id"])
    return list(export["history_events"])


async def wait_for(client: Client, run: dict[str, Any], what: str) -> int:
    """The sequence of an event, or of the condition with this key."""
    while True:
        for event in await events_of(client, run):
            if event["type"] == "WorkflowFailed":
                raise RuntimeError(f"{run['workflow_id']} failed: {event['payload']}")
            if what in (event["type"], event["payload"].get("condition_key")):
                return int(event["sequence"])
        await asyncio.sleep(0.2)


async def send(client: Client, run: dict[str, Any], name: str, args: list[Any], wait: str = "completed") -> None:
    if name == UPDATE:
        await client.update_workflow(run["workflow_id"], name, args=args, wait_for=wait)
    else:
        await client.signal_workflow(run["workflow_id"], name, args=args)


async def leave(client: Client, directory: Path, name: str) -> None:
    case = CASES[name]
    run: dict[str, Any] = {"workflow_id": f"{directory.name}-{name}"}
    handle = await client.start_workflow(
        workflow_type=case.workflow.__workflow_name__,  # type: ignore[attr-defined]
        task_queue=QUEUE, workflow_id=run["workflow_id"], input=case.input,
    )
    run["run_id"] = handle.run_id
    if name == "continue-as-new":
        await wait_for(client, run, "WorkflowContinuedAsNew")
        run["run_id"] = (await client.describe_workflow(run["workflow_id"])).run_id
    if case.first is not None:
        key, message, args = case.first
        await wait_for(client, run, key)
        await send(client, run, message, args)
    run["checkpoint_history_sequence"] = await wait_for(client, run, case.checkpoint)
    (directory / f"{name}.run.json").write_text(json.dumps(run))


async def between(client: Client, directory: Path) -> None:
    for name, case in CASES.items():
        if case.between is not None:
            run = json.loads((directory / f"{name}.run.json").read_text())
            await send(client, run, *case.between, wait="accepted")


async def finish(client: Client, directory: Path, name: str, report: asyncio.Future[dict[str, Any]]) -> None:
    run = json.loads((directory / f"{name}.run.json").read_text())
    for message in CASES[name].then:
        if message == "resume":
            await wait_for(client, run, message)
        await send(client, run, message, [])
    if name == SWAPPED:
        print(json.dumps(await report), flush=True)
        return
    await wait_for(client, run, "WorkflowCompleted")
    export = await client.export_history(run["workflow_id"], run["run_id"])
    (directory / f"{name}.history.json").write_text(json.dumps(export, ensure_ascii=False))
    for event in export["history_events"]:
        if event["type"] == "ChildWorkflowScheduled":
            child = event["payload"]
            export = await client.export_history(child["child_workflow_instance_id"], child["child_workflow_run_id"])
            (directory / f"{name}.child.json").write_text(json.dumps(export, ensure_ascii=False))


def shape_mismatch(error: NonDeterministicReplayError, events: list[dict[str, Any]]) -> dict[str, Any]:
    """The report that the shared contract asks for."""
    (sequence,) = (
        event["sequence"] for event in events
        if (event.get("event_type") or event["type"]) == "ActivityScheduled"
        and event["payload"].get("sequence") == error.workflow_sequence
    )
    if "ActivityScheduled" not in error.recorded_event_types or error.expected_shape != "timer":
        raise RuntimeError(f"another mismatch than expected: {error}")
    return {
        "type": "workflow_history_shape_mismatch", "history_sequence": sequence,
        "recorded": "schedule_activity", "replayed": "start_timer",
    }


def observe_mismatch(report: asyncio.Future[dict[str, Any]]) -> None:
    """Note what the worker's own replay says about the run with the swapped results."""
    original: Callable[..., Any] = worker_module.replay
    loop = asyncio.get_running_loop()

    def observed(workflow_cls: type, events: Any, *args: Any, **kwargs: Any) -> Any:
        events = list(events)
        try:
            return original(workflow_cls, events, *args, **kwargs)
        except NonDeterministicReplayError as error:
            found = shape_mismatch(error, events)
            loop.call_soon_threadsafe(lambda: report.done() or report.set_result(found))
            raise

    worker_module.replay = observed  # type: ignore[assignment]


async def drive(action: str, directory: Path) -> None:
    report: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
    observe_mismatch(report)
    async with Client(os.environ["DW_ENDPOINT"], token=os.environ["DW_AUTH_TOKEN"]) as client:
        worker = Worker(
            client, task_queue=QUEUE, activities=ACTIVITIES, poll_timeout=2.0, shutdown_timeout=5.0,
            workflows=[*{case.workflow for case in CASES.values()}, ChargeCustomer],
        )
        running = asyncio.create_task(worker.run())
        runs = asyncio.gather(*(
            leave(client, directory, name) if action == "leave" else finish(client, directory, name, report)
            for name in CASES
        ))
        await asyncio.wait({running, runs}, timeout=120, return_when=asyncio.FIRST_COMPLETED)
        if running.done():
            await running
        if not runs.done():
            raise SystemExit(f"{action} {directory.name} took longer than two minutes")
        await runs
        await worker.stop()
        await running
        if action == "leave":
            await between(client, directory)


def replay(name: str, file: str) -> None:
    """Replay a finished run. The last command has to give the recorded result."""
    case = CASES[name]
    events = json.loads(Path(file).read_text())["history_events"]
    arguments = [1] if name == "continue-as-new" else case.input
    try:
        outcome = workflow.replay(case.workflow, events, arguments, payload_codec="avro")
    except NonDeterministicReplayError as error:
        if name != SWAPPED:
            raise
        print(json.dumps(shape_mismatch(error, events)))
        return
    if name == SWAPPED:
        raise SystemExit("the replay didn't notice the swapped results")
    (command,) = workflow.commands_to_server_commands(outcome.commands, QUEUE, payload_codec="avro")
    if command["type"] != "complete_workflow" or command["result"] != events[-1]["payload"]["output"]:
        raise SystemExit(f"the replay of {file} ends with {command}")


if __name__ == "__main__":
    if sys.argv[1] == "replay":
        for history in sys.argv[3:]:
            replay(sys.argv[2], history)
    else:
        asyncio.run(drive(sys.argv[1], Path(sys.argv[2])))
