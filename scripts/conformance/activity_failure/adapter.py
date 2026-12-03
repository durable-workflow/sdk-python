"""Python roles for the cross-SDK activity failure matrix in durable-workflow/.github#535.

Run this file with the interpreter of the published SDK installation:
`python -I adapter.py worker {activity,workflow} QUEUE` or
`python -I adapter.py run WORKFLOW_QUEUE ACTIVITY_QUEUE WORKFLOW_ID`.
Set DW_REPLAY_ENDPOINT and DW_REPLAY_TOKEN_FILE for the isolated Native server.
The activity call carries one empty map. The run command writes a single JSON
receipt. Workers shut down on SIGTERM.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
from collections.abc import Generator
from pathlib import Path
from typing import Any

from durable_workflow import (
    ActivityFailed,
    ActivityFailure,
    ActivityRetryPolicy,
    Client,
    Worker,
    activity,
    serializer,
    workflow,
)
from durable_workflow.workflow import WorkflowContext

ACTIVITY = "conformance.failure.activity"
WORKFLOW = "conformance.failure.workflow"


@activity.defn(name=ACTIVITY)
async def fail_with_wrapped_classification(_request: dict[str, Any]) -> None:
    # Shared fixture case retryable_outer_classification_keeps_inner_stop.
    try:
        try:
            raise ActivityFailure("ledger.period_closed", "The ledger period is closed", non_retryable=True, details=7)
        except ActivityFailure as inner:
            raise RuntimeError("Failed to check ledger") from inner
    except RuntimeError as wrapped:
        raise ActivityFailure("billing.invoice_error", "The invoice could not be posted") from wrapped


@workflow.defn(name=WORKFLOW)
class ObserveFailure:
    def run(self, ctx: WorkflowContext, request: dict[str, str]) -> Generator[Any, Any, dict[str, Any]]:
        try:
            yield ctx.schedule_activity(
                ACTIVITY, [{}], queue=request["activity_queue"],
                retry_policy=ActivityRetryPolicy(max_attempts=2, backoff_seconds=[0]),
                start_to_close_timeout=10,
            )
        except ActivityFailed as failure:
            payload = failure.exception_payload or {}
            details = serializer.decode_envelope(payload.get("details"), codec=payload.get("details_payload_codec"))
            return {
                "exception_type": failure.exception_type,
                "message": str(failure),
                "non_retryable": failure.non_retryable,
                "details_value": details,
            }
        raise AssertionError("The conformance activity unexpectedly succeeded")


async def run_worker(client: Client, role: str, queue: str) -> None:
    worker = Worker(
        client, task_queue=queue, poll_timeout=1.0,
        activities=[fail_with_wrapped_classification] if role == "activity" else [],
        workflows=[ObserveFailure] if role == "workflow" else [],
    )
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, stop.set)
    running = asyncio.create_task(worker.run())
    stopping = asyncio.create_task(stop.wait())
    try:
        await asyncio.wait((running, stopping), return_when=asyncio.FIRST_COMPLETED)
        await worker.stop()
        await running
    finally:
        stopping.cancel()
        await asyncio.gather(stopping, return_exceptions=True)
        loop.remove_signal_handler(signal.SIGTERM)


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    worker = commands.add_parser("worker")
    worker.add_argument("role", choices=("activity", "workflow"))
    worker.add_argument("queue")
    run = commands.add_parser("run")
    run.add_argument("workflow_queue")
    run.add_argument("activity_queue")
    run.add_argument("workflow_id")
    args = parser.parse_args()

    token = Path(os.environ["DW_REPLAY_TOKEN_FILE"]).read_text(encoding="utf-8").strip()
    async with Client(os.environ["DW_REPLAY_ENDPOINT"], token=token) as client:
        if args.command == "worker":
            await run_worker(client, args.role, args.queue)
            return

        handle = await client.start_workflow(
            workflow_type=WORKFLOW, workflow_id=args.workflow_id, task_queue=args.workflow_queue,
            input=[{"activity_queue": args.activity_queue}],
        )
        observed = await handle.result(timeout=30, poll_interval=0.2)
        receipt = {"workflow_id": handle.workflow_id, "run_id": handle.run_id, "observed": observed}
        print(json.dumps(receipt), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
