"""Worker processes for the worker lifecycle qualification.

Run under the interpreter of the installed SDK. ``harness.py`` starts one
process per role and observes it through JSON lines on stdout. The process
never reads the checkout's SDK sources: it imports the installed wheel.

``driver`` runs the workflow side only. ``activity`` runs one activity worker
in the given mode and handles SIGTERM by calling ``Worker.stop()``, the same
way an application process supervisor would.
"""

from __future__ import annotations

import argparse
import asyncio
import inspect
import json
import os
import signal
import sys
from pathlib import Path
from typing import Any

from durable_workflow import Client, Worker, activity, workflow
from durable_workflow.errors import ActivityFailure, WorkflowCancelled

WORKFLOW = "lifecycle.workflow"
CANCEL_WORKFLOW = "lifecycle.cancel-workflow"
SINGLE_ATTEMPT_WORKFLOW = "lifecycle.single-attempt-workflow"
ACTIVITY = "lifecycle.activity"
# Two attempts, an immediate retry and no configured non-retryable types, so
# the worker's own flag decides whether a failure is retried.
RETRY_POLICY = {"max_attempts": 2, "backoff_seconds": [0], "non_retryable_error_types": []}
# The provisional delivery cells allow one application attempt: a released or
# expired reservation must come back as attempt one, never as a retry.
SINGLE_ATTEMPT_POLICY = {"max_attempts": 1, "backoff_seconds": [0], "non_retryable_error_types": []}
MODES = ("drain", "complete", "release", "stale", "hold", "failure", "cancel")
# The shared failure fixture's wrapped_non_retryable_failure case.
FAILURE_TYPE = "ledger.period_closed"
FAILURE_MESSAGE = "The ledger period is closed"
# The published SDK that the matrix compares with has a capability where 2.64.0 has an option.
PROCESSES_OPTION = "activity_processes" in inspect.signature(Worker).parameters
EARLIER_CANCELLATION: dict[str, Any] = {"capabilities": ["cooperative_cancellation"]}
FAILURE_WRAPPERS = ("Failed to commit posting", "Failed to post invoice")


def emit(stage: str, **fields: Any) -> None:
    print(json.dumps({"stage": stage, **fields}, sort_keys=True), flush=True)


@workflow.defn(name=WORKFLOW)
class LifecycleWorkflow:
    def run(self, ctx: Any) -> Any:
        return (yield ctx.schedule_activity(ACTIVITY, [], retry_policy=RETRY_POLICY))


@workflow.defn(name=SINGLE_ATTEMPT_WORKFLOW)
class SingleAttemptWorkflow:
    def run(self, ctx: Any) -> Any:
        return (yield ctx.schedule_activity(ACTIVITY, [], retry_policy=SINGLE_ATTEMPT_POLICY))


@workflow.defn(name=CANCEL_WORKFLOW)
class CancelWorkflow:
    def run(self, ctx: Any) -> Any:
        try:
            yield ctx.schedule_activity(ACTIVITY, [], retry_policy=RETRY_POLICY)
        except WorkflowCancelled as error:
            return {"cancelled": error.request_id}
        return "not cancelled"


def _control(name: str) -> Path:
    return Path(os.environ["LIFECYCLE_CONTROL"], name)


async def _wait_for(name: str) -> None:
    while not _control(name).exists():
        await asyncio.sleep(0.01)


def _started() -> None:
    info = activity.context().info
    emit("callback_started", task_id=info.task_id, attempt_id=info.activity_attempt_id,
         number=info.attempt_number, owner=info.worker_id, pid=os.getpid())


def _wrapped_failure() -> BaseException:
    # Ordinary language-native wrappers around the classified failure,
    # innermost first, through explicit cause chaining.
    try:
        try:
            try:
                raise ActivityFailure(FAILURE_TYPE, FAILURE_MESSAGE, non_retryable=True)
            except ActivityFailure as error:
                raise RuntimeError(FAILURE_WRAPPERS[0]) from error
        except RuntimeError as error:
            raise RuntimeError(FAILURE_WRAPPERS[1]) from error
    except RuntimeError as error:
        return error
    raise AssertionError("unreachable")


@activity.defn(name=ACTIVITY)
async def lifecycle_activity() -> str:
    mode = os.environ["LIFECYCLE_MODE"]
    _started()
    if mode == "drain":
        await _wait_for("finish")
    elif mode in ("release", "cancel"):
        # Runs until the worker stops it: a lost lease or a cancellation.
        await asyncio.Event().wait()
    elif mode == "hold":
        await _wait_for("finish")
    elif mode == "failure":
        failure = _wrapped_failure()
        emit("outcome_selected")
        raise failure
    return "lifecycle-result"


async def run_worker(args: argparse.Namespace, client: Client) -> int:
    loop = asyncio.get_running_loop()
    if args.role == "driver":
        worker = Worker(client, task_queue=args.queue, worker_id=args.worker_id,
                        workflows=[LifecycleWorkflow, CancelWorkflow, SingleAttemptWorkflow],
                        **({} if PROCESSES_OPTION else EARLIER_CANCELLATION))
    else:
        os.environ["LIFECYCLE_MODE"] = args.mode
        worker = Worker(client, task_queue=args.queue, worker_id=args.worker_id,
                        activities=[lifecycle_activity],
                        **({} if args.mode != "cancel" else
                           {"activity_processes": True} if PROCESSES_OPTION else EARLIER_CANCELLATION),
                        max_concurrent_activity_tasks=1 if args.mode in ("release", "stale", "hold") else 10)

    def drain() -> None:
        emit("drain_started")
        loop.create_task(worker.stop())

    loop.add_signal_handler(signal.SIGTERM, drain)
    running = asyncio.create_task(worker.run())
    while not worker._registered and not running.done():
        await asyncio.sleep(0.01)
    if running.done():
        await running
    emit("ready", worker_id=args.worker_id)
    await running
    emit("stopped")
    return 0


async def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("role", choices=("driver", "activity"))
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--token-file", required=True)
    parser.add_argument("--queue", required=True)
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--mode", choices=MODES, default="complete")
    args = parser.parse_args()
    token = Path(args.token_file).read_text()
    async with Client(args.endpoint, token=token, namespace="default") as client:
        return await run_worker(args, client)


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
