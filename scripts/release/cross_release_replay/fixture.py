"""Cross-release replay fixture for one exact installed Python SDK.

Run this file with the interpreter of a virtual environment that holds
exactly one installed ``durable-workflow`` wheel. The orchestrator in
``run.py`` drives it as separate processes, so a restarted worker is a fresh
process with a fresh SDK import.

The workflow definitions and input are fixed synthetic values. A change to
any of them is a new fixture version: the retained sets in
durable-workflow/.github would no longer describe the same application.
The scenarios follow the Python golden-history workflows in
``tests/test_golden_history_replay.py`` and add one shared checkpoint: each
case waits for the ``resume`` signal after its family behaviour, so a
producer can stop at a quiescent persisted point and a replacement worker
from the other release can author the remaining decisions.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import copy
import json
import signal
import sys
from importlib import metadata
from pathlib import Path
from typing import Any

from durable_workflow import Client, Worker, activity, workflow
from durable_workflow import worker as worker_module
from durable_workflow.errors import ChildWorkflowFailed, NonDeterministicReplayError
from durable_workflow.workflow import commands_to_server_commands

QUEUE = "cross-release-replay"
REORDER = "reorder-after-restart"
START_INPUT: dict[str, list[Any]] = {
    "single-activity": ["Ada"],
    "signal-wait": [],
    "condition-timeout": [],
    "update-wait": [],
    "version-marker": [],
    "saga-compensation": ["order-7"],
    REORDER: [],
}
WORKFLOW_TYPE = {case: f"release-replay.{case}" for case in START_INPUT}
CHILD_WORKFLOW_TYPE = "release-replay.charge-customer"
AFTER_CHECKPOINT = "release-replay.after-checkpoint"


# Activities ------------------------------------------------------------------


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


# Workflows -------------------------------------------------------------------
# Each workflow ends with the same tail: wait for ``resume`` (the restart
# checkpoint), schedule one activity from the pre-checkpoint value and
# complete with both values.


@workflow.defn(name=WORKFLOW_TYPE["single-activity"])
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


@workflow.defn(name=WORKFLOW_TYPE["signal-wait"])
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


@workflow.defn(name=WORKFLOW_TYPE["condition-timeout"])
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


@workflow.defn(name=WORKFLOW_TYPE["update-wait"])
class UpdateWait:
    def __init__(self) -> None:
        self.recorded: str | None = None
        self.resumed = False

    @workflow.update("record")
    def record(self, value: str) -> dict[str, str]:
        self.recorded = value
        return {"recorded": value}

    @workflow.signal("drive")
    def drive(self) -> None:
        """Wake the run so its condition reads the committed update.

        Native settles the update on its own task. The next workflow task
        evaluates the condition against the committed update.
        """

    @workflow.signal("resume")
    def resume(self) -> None:
        self.resumed = True

    def run(self, ctx):  # type: ignore[no-untyped-def]
        yield ctx.wait_condition(lambda: self.recorded is not None, key="until-update")
        yield ctx.wait_condition(lambda: self.resumed, key="resume")
        after = yield ctx.schedule_activity(AFTER_CHECKPOINT, [self.recorded])
        return {"outcome": self.recorded, "after": after}


@workflow.defn(name=WORKFLOW_TYPE["update-wait"])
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


@workflow.defn(name=WORKFLOW_TYPE["version-marker"])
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


@workflow.defn(name=WORKFLOW_TYPE["saga-compensation"])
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


@workflow.defn(name=WORKFLOW_TYPE[REORDER])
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


WORKFLOWS = [
    SingleActivity, SignalWait, ConditionTimeout, UpdateWait, VersionMarker, ChargeCustomer, SagaCompensation,
    ReorderAfterRestart,
]
CLASS_BY_TYPE = {cls.__workflow_name__: cls for cls in WORKFLOWS}  # type: ignore[attr-defined]


def fixture_workflow(workflow_type: str, fixture_version: int) -> type:
    if fixture_version == 2 and workflow_type == WORKFLOW_TYPE["update-wait"]:
        return UpdateWaitV2
    return CLASS_BY_TYPE[workflow_type]


# Shape mismatch classification ------------------------------------------------
# NonDeterministicReplayError names the recorded event types and the replayed
# command shape. The contract reports worker-protocol command types and the
# history sequence of the recorded command, so offline replay and the live
# worker use this one mapping.

RECORDED_COMMAND = {
    "ActivityScheduled": "schedule_activity",
    "TimerScheduled": "start_timer",
    "ChildWorkflowScheduled": "start_child_workflow",
    "VersionMarkerRecorded": "record_version_marker",
    "SideEffectRecorded": "record_side_effect",
    "ConditionWaitOpened": "open_condition_wait",
}
REPLAYED_COMMAND = {
    "activity": "schedule_activity",
    "timer": "start_timer",
    "child workflow": "start_child_workflow",
    "version marker": "record_version_marker",
    "side effect": "record_side_effect",
    "condition wait": "open_condition_wait",
}


def classify_mismatch(error: NonDeterministicReplayError, events: list[dict[str, Any]]) -> dict[str, Any]:
    recorded_types = [name for name in error.recorded_event_types if name in RECORDED_COMMAND]
    shape = str(error.expected_shape).split(":", 1)[0]
    if len(recorded_types) != 1 or shape not in REPLAYED_COMMAND:
        raise RuntimeError(f"unclassified replay mismatch: {error}")
    recorded_event = recorded_types[0]
    matches = [
        event["sequence"] for event in events
        if event_type(event) == recorded_event
        and (event.get("payload") or {}).get("sequence") == error.workflow_sequence
    ]
    if len(matches) != 1:
        raise RuntimeError(f"replay mismatch names no single recorded command: {error}")
    return {
        "type": "workflow_history_shape_mismatch",
        "history_sequence": matches[0],
        "recorded": RECORDED_COMMAND[recorded_event],
        "replayed": REPLAYED_COMMAND[shape],
    }


def event_type(event: dict[str, Any]) -> str:
    return str(event.get("event_type") or event.get("type"))


def history_events(export: Any) -> list[dict[str, Any]]:
    events = export.get("history_events", export.get("events")) if isinstance(export, dict) else export
    if not isinstance(events, list):
        raise RuntimeError("history export has no event list")
    return events


# Offline replay ---------------------------------------------------------------


def replayed_commands(case: str, events: list[dict[str, Any]], through: int,
                      fixture_version: int) -> list[dict[str, Any]]:
    """Replay the history prefix ending at ``through`` and encode the next commands."""
    prefix = [event for event in events if int(event["sequence"]) <= through]
    outcome = workflow.replay(
        fixture_workflow(WORKFLOW_TYPE[case], fixture_version), prefix, list(START_INPUT[case]), payload_codec="avro",
    )
    try:
        return commands_to_server_commands(outcome.commands, QUEUE, payload_codec="avro")
    finally:
        with contextlib.suppress(Exception):
            outcome.close()


def offline(args: argparse.Namespace) -> dict[str, Any]:
    export = json.loads(Path(args.history).read_text())
    events = history_events(export)
    boundaries = json.loads(args.boundaries)
    try:
        decisions = {
            str(boundary): replayed_commands(args.case, events, int(boundary), args.fixture_version)
            for boundary in boundaries
        }
    except NonDeterministicReplayError as error:
        return {"failure": classify_mismatch(error, events)}
    return {"decisions": decisions}


# Live worker ------------------------------------------------------------------


def altered_delivery(events: list[dict[str, Any]], replacement: Any) -> list[dict[str, Any]]:
    """Deliver ``replacement`` as the result of the first completed activity."""
    altered = copy.deepcopy(events)
    for event in altered:
        if event_type(event) == "ActivityCompleted":
            event["payload"]["result"] = replacement
            return altered
    raise RuntimeError("control history has no completed activity")


def install_control(control: dict[str, Any], reports: list[dict[str, Any]]) -> None:
    """Alter the first delivery of the checkpointed control run and observe the worker's refusal.

    The persisted run is never changed: only the history this worker receives
    for its first workflow task of that run differs. The worker's own replay
    path then reports the failure to the Server as it would for any task.
    """
    load = Worker._load_workflow_claim_history
    replay = worker_module.replay
    pending = {"delivered": False}

    async def altered(self: Worker, task: dict[str, Any], **kwargs: Any) -> list[dict[str, Any]]:
        history = await load(self, task, **kwargs)
        if task.get("run_id") == control["run_id"] and not pending["delivered"]:
            pending["delivered"] = True
            history = altered_delivery(history, control["result"])
            task["_release_replay_control"] = history
        return history

    def observed(workflow_cls: type, events: Any, *args: Any, **kwargs: Any) -> Any:
        events = list(events)
        try:
            return replay(workflow_cls, events, *args, **kwargs)
        except NonDeterministicReplayError as error:
            reports.append(classify_mismatch(error, events))
            raise

    Worker._load_workflow_claim_history = altered  # type: ignore[method-assign]
    worker_module.replay = observed  # type: ignore[assignment]


async def run_worker(args: argparse.Namespace) -> None:
    reports: list[dict[str, Any]] = []
    if args.control:
        install_control(json.loads(Path(args.control).read_text()), reports)
    token = Path(args.token_file).read_text().strip()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for number in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(number, stop.set)
    async with Client(args.endpoint, token=token, namespace="default") as client:
        worker = Worker(
            client, task_queue=QUEUE, worker_id=args.worker_id, activities=ACTIVITIES,
            workflows=[fixture_workflow(name, args.fixture_version) for name in CLASS_BY_TYPE],
            poll_timeout=2.0, shutdown_timeout=5.0,
        )
        running = asyncio.create_task(worker.run())
        deadline = loop.time() + 30
        while True:
            if running.done():
                running.result()
                raise RuntimeError("worker stopped before registration")
            with contextlib.suppress(Exception):
                await client.describe_worker(args.worker_id)
                break
            if loop.time() > deadline:
                raise RuntimeError("worker did not register")
            await asyncio.sleep(0.2)
        emit("registered", {"worker_id": args.worker_id, "sdk_version": metadata.version("durable-workflow")})
        reported = 0
        while not stop.is_set():
            while reported < len(reports):
                emit("control", reports[reported])
                reported += 1
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(stop.wait(), 0.1)
        await worker.stop()
        with contextlib.suppress(asyncio.CancelledError):
            await running


def emit(kind: str, value: Any) -> None:
    sys.stdout.write(f"{kind} {json.dumps(value, sort_keys=True)}\n")
    sys.stdout.flush()


# Client commands --------------------------------------------------------------


async def client_command(args: argparse.Namespace) -> Any:
    token = Path(args.token_file).read_text().strip()
    async with Client(args.endpoint, token=token, namespace="default") as client:
        if args.command == "start":
            handle = await client.start_workflow(
                workflow_type=WORKFLOW_TYPE[args.case], task_queue=QUEUE, workflow_id=args.workflow_id,
                input=list(START_INPUT[args.case]),
            )
            return {"workflow_id": handle.workflow_id, "run_id": handle.run_id}
        handle = client.get_workflow_handle(args.workflow_id, run_id=args.run_id)
        if args.command == "signal":
            await handle.signal(args.name, json.loads(args.arguments))
            return {"signalled": args.name}
        if args.command == "update":
            receipt = await handle.update(args.name, json.loads(args.arguments), wait_for="completed")
            return {"updated": args.name, "receipt": receipt if isinstance(receipt, dict | list | str) else None}
        if args.command == "export":
            return await client.export_history(args.workflow_id, args.run_id)
        raise ValueError(args.command)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture-version", type=int, choices=(1, 2), default=1)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("worker", "start", "signal", "update", "export"):
        sub = commands.add_parser(name)
        sub.add_argument("--endpoint", required=True)
        sub.add_argument("--token-file", required=True)
        if name == "worker":
            sub.add_argument("--worker-id", required=True)
            sub.add_argument("--control")
        elif name == "start":
            sub.add_argument("case", choices=sorted(START_INPUT))
            sub.add_argument("workflow_id")
        else:
            sub.add_argument("workflow_id")
            sub.add_argument("run_id")
        if name in ("signal", "update"):
            sub.add_argument("name")
            sub.add_argument("arguments", nargs="?", default="[]")
    sub = commands.add_parser("replay")
    sub.add_argument("case", choices=sorted(START_INPUT))
    sub.add_argument("history")
    sub.add_argument("boundaries", help="JSON list of history sequences that end a decision")
    commands.add_parser("version")
    args = parser.parse_args()
    if args.command == "worker":
        asyncio.run(run_worker(args))
        return
    if args.command == "replay":
        result = offline(args)
    elif args.command == "version":
        result = {"sdk_version": metadata.version("durable-workflow"), "python": sys.version.split()[0]}
    else:
        result = asyncio.run(client_command(args))
    sys.stdout.write(json.dumps(result, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
