"""Python roles for the cross-SDK portable activity cause matrix (server#1477).

Run this file with the interpreter of the SDK installation under test:

    python -I adapter.py worker {activity,workflow} QUEUE
    python -I adapter.py run WORKFLOW_QUEUE ACTIVITY_QUEUE WORKFLOW_ID
    python -I adapter.py export WORKFLOW_ID RUN_ID OUT_FILE
    python -I adapter.py replay ENVELOPE_FILE

Set DW_REPLAY_ENDPOINT and DW_REPLAY_TOKEN_FILE for the isolated Native
server. The activity reports the shared vector
(durable-workflow/.github conformance/failures/activity-failure-causes-v1.json):
`ledger.limit_exceeded` with Avro details 7 over two portable causes. The
first attempt is retryable and later attempts are not. The workflow schedules
it with three attempts and `ledger.storage_busy` as a non-retryable type, which
must not matter because causes never decide retries. The run, export and
replay commands each print one JSON line. Workers stop on SIGTERM.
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
    FailureCause,
    Replayer,
    Worker,
    activity,
    serializer,
    workflow,
)
from durable_workflow.workflow import CompleteWorkflow, WorkflowContext

ACTIVITY = "conformance.failure.causes.activity"
WORKFLOW = "conformance.failure.causes.workflow"
CAUSES = (
    ("ledger.storage_busy", 'Storage busy at "café/账本".'),
    ("ledger.connection_reset", "Connection reset at worker\\pool.\nRetry later."),
)


@activity.defn(name=ACTIVITY)
async def fail_with_portable_causes(_request: dict[str, Any]) -> None:
    attempt = activity.context().info.attempt_number
    inner = FailureCause(*CAUSES[1])
    immediate = FailureCause(*CAUSES[0], cause=inner)
    raise ActivityFailure(
        "ledger.limit_exceeded", "The ledger limit was exceeded", non_retryable=attempt >= 2, details=7,
    ) from immediate


@workflow.defn(name=WORKFLOW)
class ObserveFailureCauses:
    def run(self, ctx: WorkflowContext, request: dict[str, str]) -> Generator[Any, Any, dict[str, Any]]:
        try:
            yield ctx.schedule_activity(
                ACTIVITY, [{}], queue=request["activity_queue"],
                retry_policy=ActivityRetryPolicy(
                    max_attempts=3, backoff_seconds=[0], non_retryable_error_types=["ledger.storage_busy"],
                ),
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
                "causes": [{"type": cause.failure_type, "message": cause.message} for cause in failure.causes],
            }
        raise AssertionError("The conformance activity unexpectedly succeeded")


async def run_worker(client: Client, role: str, queue: str) -> None:
    worker = Worker(
        client, task_queue=queue, poll_timeout=1.0,
        activities=[fail_with_portable_causes] if role == "activity" else [],
        workflows=[ObserveFailureCauses] if role == "workflow" else [],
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


def replay(path: str) -> dict[str, Any]:
    envelope = json.loads(Path(path).read_text(encoding="utf-8"))
    outcome = Replayer(workflows=[ObserveFailureCauses]).replay(envelope)
    completed = [command for command in outcome.commands if isinstance(command, CompleteWorkflow)]
    if len(completed) != 1:
        raise SystemExit("cold replay did not complete the workflow")
    return {"observed": completed[0].result}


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
    export = commands.add_parser("export")
    export.add_argument("workflow_id")
    export.add_argument("run_id")
    export.add_argument("out_file")
    replay_command = commands.add_parser("replay")
    replay_command.add_argument("envelope_file")
    args = parser.parse_args()

    if args.command == "replay":
        print(json.dumps(replay(args.envelope_file)), flush=True)
        return

    token = Path(os.environ["DW_REPLAY_TOKEN_FILE"]).read_text(encoding="utf-8").strip()
    async with Client(os.environ["DW_REPLAY_ENDPOINT"], token=token) as client:
        if args.command == "worker":
            await run_worker(client, args.role, args.queue)
            return
        if args.command == "export":
            envelope = await client.export_portable_history(args.workflow_id, args.run_id)
            Path(args.out_file).write_text(json.dumps(envelope, ensure_ascii=False), encoding="utf-8")
            print(json.dumps({"ok": True}), flush=True)
            return

        handle = await client.start_workflow(
            workflow_type=WORKFLOW, workflow_id=args.workflow_id, task_queue=args.workflow_queue,
            input=[{"activity_queue": args.activity_queue}],
        )
        observed = await handle.result(timeout=60, poll_interval=0.2)
        receipt = {"workflow_id": handle.workflow_id, "run_id": handle.run_id, "observed": observed}
        print(json.dumps(receipt, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
