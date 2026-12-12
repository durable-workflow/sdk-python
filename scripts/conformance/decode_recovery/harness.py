"""Live payload decode-recovery cases for the installed Python SDK (sdk-python#446).

Runs inside the harness container that ``run.py`` starts. Each case drives an
incompatible worker (or a tampered external object) through two recoverable
workflow-task faults, checks the run stays open with its committed history
unchanged, then repairs the same run with a compatible worker (or by restoring
the object) and checks that no settled activity, child or update work repeats.
The completed run's history then replays offline with the compatible workflow.

The cases follow the shared fixture
``conformance/payloads/payload-decode-recovery-v1.json`` from
durable-workflow/.github (#534, #561). They are recorded live, so sequences are
the live history positions rather than the fixture's synthetic ones.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import dataclasses
import hashlib
import json
import logging
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx

import durable_workflow
from durable_workflow import Client, Replayer, Worker, activity, workflow
from durable_workflow.workflow import WorkflowContext

CASES = ("activity_result", "signal_input", "update_input", "child_result", "external_payload")
#: ``map_keys_0_1`` from the shared Avro golden vectors, and its value.
GOLDEN_MAP = "wwHioz3/VYAiNw4EAjAKCHplcm8CMQoGb25lAA=="
MAP = {"0": "zero", "1": "one"}
LONG_MAX = 9223372036854775807
WORKFLOW_TYPES = {"child_result": "dr.child.parent", "signal_input": "dr.signal", "update_input": "dr.update"}
TERMINAL = {"completed", "failed", "cancelled", "terminated", "timed_out"}
EXPECTED_CODEC = {
    "activity_result": "value_kind_mismatch",
    "signal_input": "value_kind_mismatch",
    "update_input": "value_kind_mismatch",
    "child_result": "value_kind_mismatch",
    "external_payload": "external_payload_integrity_mismatch",
}
EXPECTED_EVENT = {
    "activity_result": "ActivityCompleted",
    "signal_input": "SignalReceived",
    "update_input": "UpdateAccepted",
    "child_result": "ChildRunCompleted",
    "external_payload": "ActivityCompleted",
}

logging.basicConfig(level=logging.ERROR, format="%(levelname)s %(name)s %(message)s")
# Expected decode faults are logged by the worker with tracebacks; the receipt records them.
logging.getLogger("durable_workflow.worker").setLevel(logging.CRITICAL)

ENDPOINT = ""
TOKEN = ""
STORE = Path("/external")
EXECUTIONS: dict[str, int] = {}


# --- workflows and activities ------------------------------------------------

@activity.defn(name="dr.produce")
async def produce_map(case: str) -> dict[str, str]:
    EXECUTIONS[case] = EXECUTIONS.get(case, 0) + 1
    return dict(MAP)


@workflow.defn(name="dr.child.leaf")
class Leaf:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        return dict(MAP)
        yield  # pragma: no cover - makes run a generator


def result_workflow(name: str, binding: Any, child: bool) -> type:
    """A workflow that reads an activity (or child) result into *binding*, then sleeps."""

    class ResultRecovery:
        def run(self, ctx: WorkflowContext, case: str):  # type: ignore[no-untyped-def]
            if child:
                value = yield ctx.start_child_workflow("dr.child.leaf", [], result_type=binding)
            else:
                value = yield ctx.schedule_activity(
                    "dr.produce", [case], result_type=binding, start_to_close_timeout=30)
            yield ctx.sleep(1)
            return value

    return workflow.defn(name=name)(ResultRecovery)


def signal_workflow(binding: Any) -> type:
    class SignalRecovery:
        def __init__(self) -> None:
            self.value: Any = None

        def run(self, ctx: WorkflowContext, case: str):  # type: ignore[no-untyped-def]
            yield ctx.wait_condition(lambda: self.value is not None, key="dr.signal.received")
            yield ctx.sleep(1)
            return self.value

    def record(self: Any, value: Any) -> None:
        self.value = value

    record.__annotations__ = {"value": binding, "return": None}
    SignalRecovery.record = workflow.signal("dr.signal.value")(record)  # type: ignore[attr-defined]
    return workflow.defn(name="dr.signal", typed=True)(SignalRecovery)


def update_workflow(binding: Any) -> type:
    record_input = dataclasses.make_dataclass("RecordInput", [("Value", binding)])

    class UpdateRecovery:
        def __init__(self) -> None:
            self.value: Any = None

        def run(self, ctx: WorkflowContext, case: str):  # type: ignore[no-untyped-def]
            yield ctx.sleep(6)
            return 1

    def record_update(self: Any, request: Any) -> Any:
        self.value = request.Value
        return request.Value

    record_update.__annotations__ = {"request": record_input, "return": Any}
    UpdateRecovery.record = workflow.update("dr.update.value")(record_update)  # type: ignore[attr-defined]
    return workflow.defn(name="dr.update", typed=True)(UpdateRecovery)


def workflows_for(case: str, compatible: bool) -> list[type]:
    if case in ("activity_result", "external_payload"):
        binding = dict[str, str] if compatible or case == "external_payload" else int
        return [result_workflow(f"dr.{case}", binding, child=False)]
    if case == "child_result":
        return [result_workflow("dr.child.parent", dict[str, str] if compatible else int, child=True), Leaf]
    if case == "signal_input":
        return [signal_workflow(dict[str, str] if compatible else int)]
    return [update_workflow(int if compatible else dict[str, str])]


# --- control plane -------------------------------------------------------------

def headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {TOKEN}", "X-Namespace": "default",
            "X-Durable-Workflow-Control-Plane-Version": "2", "Accept": "application/json"}


async def api(path: str) -> Any:
    async with httpx.AsyncClient(base_url=ENDPOINT, timeout=30) as http:
        response = await http.get("/api" + path, headers=headers())
        response.raise_for_status()
        return response.json()


def run_path(wid: str, rid: str) -> str:
    return f"/workflows/{wid}/runs/{rid}"


async def raw_history(wid: str, rid: str) -> list[dict[str, Any]]:
    """The recorded history as Native stores it, without client-side reference resolution."""
    return list((await api(run_path(wid, rid) + "/history")).get("events") or [])


def keys(events: list[dict[str, Any]]) -> list[str]:
    return [f"{e.get('sequence')}:{e.get('event_type')}:{json.dumps(e.get('payload'), sort_keys=True)}"
            for e in events]


def through(events: list[dict[str, Any]], sequence: int) -> list[dict[str, Any]]:
    return [e for e in events if int(e.get("sequence") or 0) <= sequence]


def count(events: list[dict[str, Any]], kind: str) -> int:
    return sum(1 for e in events if e.get("event_type") == kind)


def sequence_of(events: list[dict[str, Any]], kind: str) -> int:
    return next((int(e["sequence"]) for e in events if e.get("event_type") == kind), 0)


def native_failures(node: Any, found: list[dict[str, Any]]) -> None:
    """Collect every recorded workflow-task failure (reason payload_type_mismatch) in a debug view."""
    if isinstance(node, dict):
        if node.get("reason") == "payload_type_mismatch":
            found.append({key: node.get(key) for key in ("type", "reason", "sequence", "codec_error", "message")
                          if node.get(key) is not None})
        for child in node.values():
            native_failures(child, found)
    elif isinstance(node, list):
        for child in node:
            native_failures(child, found)


def parse_time(value: str | None) -> float | None:
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


# --- workers -------------------------------------------------------------------

class FaultRecorder:
    """Wraps a client's ``fail_workflow_task`` to capture each fenced fault and Native's view of it."""

    def __init__(self, client: Client, wid: str, rid: str) -> None:
        self.client, self.wid, self.rid = client, wid, rid
        self.faults: list[dict[str, Any]] = []
        self.histories: list[list[str]] = []
        self.original = client.fail_workflow_task
        client.fail_workflow_task = self.recording  # type: ignore[method-assign]

    async def recording(self, **report: Any) -> Any:
        self.histories.append(keys(await raw_history(self.wid, self.rid)))
        sent = time.time()
        response = await self.original(**report)
        returned = time.time()
        run = await self.client.describe_workflow_run(self.wid, self.rid)
        retry = run.workflow_task_retry
        self.histories.append(keys(await raw_history(self.wid, self.rid)))
        self.faults.append({
            "task_id": report["task_id"], "lease_owner": report["lease_owner"],
            "workflow_task_attempt": report["workflow_task_attempt"],
            "report": {key: report.get(key) for key in (
                "failure_type", "failure_reason", "failure_sequence", "failure_codec_error")},
            "response": {key: response.get(key) for key in ("outcome", "recorded", "reason")}
            if isinstance(response, dict) else None,
            "sent_at": sent, "returned_at": returned,
            "run_status": run.status,
            "workflow_task_retry": None if retry is None else {
                "task_id": retry.task_id, "available_at": retry.available_at,
                "consecutive_fault_count": retry.consecutive_fault_count},
        })
        return response

    async def stale_attempt(self) -> dict[str, Any]:
        """Resubmit the first fault on its obsolete fence; Native must refuse it without recording."""
        first = self.faults[0]
        try:
            response = await self.original(
                task_id=first["task_id"], lease_owner=first["lease_owner"],
                workflow_task_attempt=first["workflow_task_attempt"],
                message="stale attempt control", failure_type="StaleAttemptControl",
                failure_reason="payload_type_mismatch",
                failure_sequence=first["report"]["failure_sequence"])
        except Exception as error:  # noqa: BLE001 - the refusal is the expected outcome
            body = getattr(error, "body", None)
            return {"status": getattr(error, "status", None), "error": type(error).__name__,
                    "reason": body.get("reason") if isinstance(body, dict) else None,
                    "recorded": body.get("recorded") if isinstance(body, dict) else None}
        return {"status": 200, "accepted": True, "response": response}


async def run_worker(worker: Worker, until: Any, timeout: float) -> None:
    task = asyncio.create_task(worker.run())
    deadline = time.monotonic() + timeout
    try:
        while not await until():
            if time.monotonic() > deadline:
                raise TimeoutError("live phase did not reach its condition")
            if task.done():
                task.result()
                raise RuntimeError("worker stopped early")
            await asyncio.sleep(0.2)
    finally:
        await worker.stop()
        await asyncio.wait_for(task, timeout=60)


def new_worker(client: Client, queue: str, worker_id: str, case: str, compatible: bool,
               activities: bool = True) -> Worker:
    return Worker(client, task_queue=queue, worker_id=worker_id, workflows=workflows_for(case, compatible),
                  activities=[produce_map] if activities else [], poll_timeout=2.0, shutdown_timeout=10.0)


def client() -> Client:
    return Client(ENDPOINT, token=TOKEN, namespace="default")


# --- cases -----------------------------------------------------------------------

def store_path(sha256: str) -> Path:
    return STORE / "avro" / sha256[:2] / sha256


async def run_case(case: str) -> dict[str, Any]:
    suffix = uuid.uuid4().hex[:8]
    queue = f"dr-{case.replace('_', '-')}-{suffix}"
    wid = queue
    report: dict[str, Any] = {"case": case, "workflow_id": wid, "notes": []}
    workflow_type = WORKFLOW_TYPES.get(case, f"dr.{case}")
    control = client()
    async with control:
        handle = await control.start_workflow(workflow_type=workflow_type, task_queue=queue,
                                              workflow_id=wid, input=[case])
        rid = handle.run_id
        assert rid is not None
        report["run_id"] = rid

        async def events() -> list[dict[str, Any]]:
            return await raw_history(wid, rid)

        async def closed() -> bool:
            return (await control.describe_workflow_run(wid, rid)).status in TERMINAL

        reference: dict[str, Any] | None = None
        faulting_client = client()
        recorder = FaultRecorder(faulting_client, wid, rid)

        async def two_faults() -> bool:
            return len(recorder.faults) >= 2

        async with faulting_client:
            if case in ("activity_result", "child_result"):
                await run_worker(new_worker(faulting_client, queue, f"{queue}-a", case, False), two_faults, 120)
            elif case == "signal_input":
                setup = client()
                async with setup:
                    async def waiting() -> bool:
                        return count(await events(), "WorkflowTaskCompleted") >= 1 or \
                            count(await events(), "ConditionWaitOpened") >= 1
                    await run_worker(new_worker(setup, queue, f"{queue}-setup", case, True), waiting, 60)
                await control.signal_workflow(wid, "dr.signal.value", args=[dict(MAP)], run_id=rid)
                await run_worker(new_worker(faulting_client, queue, f"{queue}-a", case, False), two_faults, 120)
            elif case == "update_input":
                first = client()
                async with first:
                    worker = new_worker(first, queue, f"{queue}-b1", case, True)
                    task = asyncio.create_task(worker.run())
                    try:
                        for _ in range(100):
                            if count(await events(), "TimerScheduled") >= 1:
                                break
                            await asyncio.sleep(0.1)
                        outcome = await control.update_workflow(
                            wid, "dr.update.value", args=[{"Value": LONG_MAX}], wait_for="completed",
                            wait_timeout_seconds=20)
                        report["notes"].append(f"compatible update outcome {json.dumps(outcome, default=str)[:200]}")
                    finally:
                        await worker.stop()
                        await asyncio.wait_for(task, timeout=60)
                for _ in range(200):
                    if count(await events(), "TimerFired") >= 1:
                        break
                    await asyncio.sleep(0.1)
                report["notes"].append(f"history committed through {max(int(e['sequence']) for e in await events())}"
                                       " before the incompatible worker")
                await run_worker(new_worker(faulting_client, queue, f"{queue}-a", case, False), two_faults, 120)
            else:  # external_payload
                await control.set_namespace_external_storage(
                    "default", driver="local", enabled=True, threshold_bytes=16,
                    config={"uri": "file:///external"})
                scheduler = client()
                async with scheduler:
                    async def scheduled() -> bool:
                        return count(await events(), "ActivityScheduled") >= 1
                    await run_worker(new_worker(scheduler, queue, f"{queue}-scheduler", case, True, activities=False),
                                     scheduled, 60)
                producer = client()
                async with producer:
                    async def completed() -> bool:
                        return count(await events(), "ActivityCompleted") >= 1
                    await run_worker(Worker(producer, task_queue=queue, worker_id=f"{queue}-producer",
                                            activities=[produce_map], poll_timeout=2.0, shutdown_timeout=10.0),
                                     completed, 60)
                event = next(e for e in await events() if e.get("event_type") == "ActivityCompleted")
                reference = (event.get("payload") or {}).get("result", {}).get("external_payload")
                if not isinstance(reference, dict):
                    raise RuntimeError("the activity result was not stored externally")
                path = store_path(reference["sha256"])
                original = path.read_bytes()
                if hashlib.sha256(original).hexdigest() != reference["sha256"] or original != GOLDEN_MAP.encode():
                    raise RuntimeError("the stored object is not the golden frame")
                raw = bytearray(base64.b64decode(GOLDEN_MAP))
                index = raw.index(b"zero")
                raw[index:index + 4] = b"zerr"
                corrupt = base64.b64encode(bytes(raw))
                if len(corrupt) != reference["size_bytes"]:
                    raise RuntimeError("the substitution changed the object size")
                path.write_bytes(corrupt)
                report["external_object"] = {
                    "reference": {key: reference.get(key) for key in ("codec", "size_bytes", "sha256")},
                    "substituted_sha256": hashlib.sha256(corrupt).hexdigest(),
                    "substituted_size_bytes": len(corrupt),
                }
                await run_worker(new_worker(faulting_client, queue, f"{queue}-a", case, True, activities=False),
                                 two_faults, 120)
            report["stale_attempt"] = await recorder.stale_attempt()

        mid = await control.describe_workflow_run(wid, rid)
        prefix_events = await events()
        expected_event = EXPECTED_EVENT[case]
        fault_sequence = sequence_of(prefix_events, expected_event)
        prefix = keys(prefix_events)
        report["fault_event"], report["fault_sequence"] = expected_event, fault_sequence
        report["run_status_after_faults"] = mid.status
        report["history_after_faults"] = [f"{e['sequence']}:{e['event_type']}" for e in prefix_events]
        debug: list[dict[str, Any]] = []
        try:
            native_failures(await api(run_path(wid, rid) + "/debug"), debug)
        except httpx.HTTPError as error:
            report["notes"].append(f"debug view unavailable: {error}")
        report["native_recorded_failures"] = debug[:4]

        # Repair: restore the object, or run a compatible worker, on the same run.
        if case == "external_payload":
            assert reference is not None
            store_path(reference["sha256"]).write_bytes(GOLDEN_MAP.encode())
            report["notes"].append("restored the original 40 bytes behind the same reference")
        repair_client = client()
        async with repair_client:
            await run_worker(new_worker(repair_client, queue, f"{queue}-b", case, True,
                                        activities=case != "external_payload"), closed, 120)
        final_run = await control.describe_workflow_run(wid, rid)
        final = await events()
        report["final_status"] = final_run.status
        report["same_run"] = final_run.run_id == rid
        report["history_final"] = [f"{e['sequence']}:{e['event_type']}" for e in final]
        result = await control.get_result(handle, timeout=20)
        report["result"] = result
        report["settled_work"] = settled(case, final)
        report["offline_replay"] = await offline_replay(control, case, wid, rid, final)

    faults = recorder.faults
    report["faults"] = [{
        **fault, "sent_at": round(fault["sent_at"] - faults[0]["sent_at"], 3),
        "returned_at": round(fault["returned_at"] - faults[0]["sent_at"], 3),
        "retry_available_after_report_s": None if not fault["workflow_task_retry"] else round(
            (parse_time(fault["workflow_task_retry"]["available_at"]) or 0) - fault["sent_at"], 3),
    } for fault in faults]
    checks = evaluate(case, report, faults, recorder.histories, prefix, final, fault_sequence, result)
    report["checks"] = checks
    report["pass"] = all(checks.values())
    return report


def settled(case: str, final: list[dict[str, Any]]) -> dict[str, int]:
    if case in ("activity_result", "external_payload"):
        return {"activity_executions": EXECUTIONS.get(case, 0),
                "activity_scheduled_events": count(final, "ActivityScheduled"),
                "activity_completed_events": count(final, "ActivityCompleted")}
    if case == "child_result":
        return {"child_scheduled_events": count(final, "ChildWorkflowScheduled"),
                "child_started_events": count(final, "ChildRunStarted"),
                "child_completed_events": count(final, "ChildRunCompleted")}
    if case == "signal_input":
        return {"signal_received_events": count(final, "SignalReceived")}
    return {"update_accepted_events": count(final, "UpdateAccepted"),
            "update_completed_events": count(final, "UpdateCompleted")}


def inline_external(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Resolve runtime external references from the local store, verifying each digest."""

    def walk(node: Any) -> Any:
        if isinstance(node, dict):
            reference = node.get("external_payload")
            if isinstance(reference, dict) and "sha256" in reference:
                data = store_path(reference["sha256"]).read_bytes()
                if hashlib.sha256(data).hexdigest() != reference["sha256"]:
                    raise ValueError("stored object does not match its reference")
                return {"codec": node.get("codec", reference.get("codec")), "blob": data.decode()}
            return {key: walk(value) for key, value in node.items()}
        if isinstance(node, list):
            return [walk(value) for value in node]
        return node

    return walk(events)


async def offline_replay(control: Client, case: str, wid: str, rid: str,
                         final: list[dict[str, Any]]) -> dict[str, Any]:
    """Replay the completed run's recorded history offline, with the compatible and incompatible code."""
    outcome: dict[str, Any] = {}
    events = inline_external(final) if case == "external_payload" else final
    outcome["source"] = "recorded run history" + (
        ", external object read from the restored store" if case == "external_payload" else "")
    for label, compatible in (("compatible", True), ("incompatible", False)):
        if case == "external_payload" and not compatible:
            continue
        replayer = Replayer(workflows=workflows_for(case, compatible))
        try:
            # Python 2.44.0 cannot infer the start input from Native's WorkflowStarted event
            # (sdk-python#446), so the recorded input is passed as the documented fallback.
            result = replayer.replay({"events": events}, [case], workflow_type=WORKFLOW_TYPES.get(case, f"dr.{case}"),
                                     run_id=rid)
            commands = [type(command).__name__ for command in result.commands]
            outcome[label] = {"outcome": "replayed", "commands": commands}
        except Exception as error:  # noqa: BLE001 - recorded as evidence
            outcome[label] = {"outcome": "refused", "error": type(error).__name__,
                              "history_sequence": getattr(error, "history_sequence", None)}
    return outcome


def evaluate(case: str, report: dict[str, Any], faults: list[dict[str, Any]], histories: list[list[str]],
             prefix: list[str], final: list[dict[str, Any]], sequence: int, result: Any) -> dict[str, bool]:
    two = faults[:2]
    retries = [fault["workflow_task_retry"] or {} for fault in two]
    first_available = parse_time(retries[0].get("available_at")) if retries else None
    checks = {
        "two_faults": len(faults) >= 2,
        "reason_payload_type_mismatch": all(f["report"]["failure_reason"] == "payload_type_mismatch" for f in two),
        "failure_sequence_is_event": sequence > 0 and all(f["report"]["failure_sequence"] == sequence for f in two),
        "codec_error": all(f["report"]["failure_codec_error"] == EXPECTED_CODEC[case] for f in two),
        "faults_recorded": all((f["response"] or {}).get("recorded") is not False for f in two),
        "distinct_tasks": len({f["task_id"] for f in two}) == 2,
        "fault_counts_1_then_2": [r.get("consecutive_fault_count") for r in retries] == [1, 2],
        "backoff_at_least_1s": first_available is not None and len(two) == 2
        and first_available - two[0]["sent_at"] >= 0.9 and two[1]["sent_at"] >= first_available - 0.05,
        "run_open_during_faults": all(f["run_status"] not in TERMINAL for f in faults)
        and report["run_status_after_faults"] not in TERMINAL,
        "history_unchanged_by_faults": all(history == prefix for history in histories),
        "stale_attempt_refused": report["stale_attempt"].get("status") == 409,
        "same_run_completed": report["same_run"] and report["final_status"] == "completed",
        "prefix_preserved_after_repair": keys(final)[:len(prefix)] == prefix,
        "offline_replay": report["offline_replay"].get("compatible", {}).get("outcome") == "replayed",
    }
    work = report["settled_work"]
    if case in ("activity_result", "external_payload"):
        checks["settled_work_once"] = work["activity_executions"] == 1 and work["activity_scheduled_events"] == 1
        checks["result"] = result == MAP
    elif case == "child_result":
        checks["settled_work_once"] = work["child_scheduled_events"] == 1 and work["child_completed_events"] == 1
        checks["result"] = result == MAP
    elif case == "signal_input":
        checks["settled_work_once"] = work["signal_received_events"] == 1
        checks["result"] = result == MAP
    else:
        checks["settled_work_once"] = work["update_accepted_events"] == 1 and work["update_completed_events"] == 1
        checks["result"] = result == 1
    if case != "external_payload":
        refused = report["offline_replay"].get("incompatible", {})
        checks["offline_incompatible_refused"] = refused.get("error") == "PayloadTypeMismatch" and \
            refused.get("history_sequence") in (None, sequence)
    return checks


async def main() -> int:
    global ENDPOINT, TOKEN, STORE
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--token-file", required=True)
    parser.add_argument("--store", default="/external")
    parser.add_argument("--out", required=True)
    parser.add_argument("--case", action="append", choices=CASES)
    args = parser.parse_args()
    ENDPOINT, TOKEN, STORE = args.endpoint, Path(args.token_file).read_text().strip(), Path(args.store)
    out = Path(args.out)
    receipt: dict[str, Any] = {
        "sdk": {"name": "durable-workflow", "version": durable_workflow.__version__},
        "cases": [],
    }
    for case in args.case or CASES:
        try:
            report = await run_case(case)
        except Exception as error:  # noqa: BLE001 - a failed case is reported, not raised
            report = {"case": case, "pass": False, "error": f"{type(error).__name__}: {error}"}
        receipt["cases"].append(report)
        print(f"{case}: {'pass' if report['pass'] else 'FAIL'}", flush=True)
    receipt["pass"] = all(report["pass"] for report in receipt["cases"])
    (out / "decode-recovery-receipt.json").write_text(json.dumps(receipt, indent=2, sort_keys=True, default=str) + "\n")
    return 0 if receipt["pass"] else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
