"""Activity-result decode recovery against the shared fixture (sdk-python#421).

The fixture is ``conformance/payloads/activity-result-decode-recovery-v1.json``
from durable-workflow/.github#546 (merged at e17c25b9), vendored byte for byte
and pinned by SHA-256. A worker whose result binding cannot accept a valid
recorded Avro map must fault the workflow task with a fenced failure carrying
``failure.reason`` and the result event's history ``failure.sequence``, even
when workflow code catches the binding error. A compatible replacement then
completes the original run with the original bytes.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from durable_workflow import Client, TypedValueError, Worker, serializer, workflow
from durable_workflow.workflow import WorkflowContext

FIXTURES = Path(__file__).parent / "fixtures"
FIXTURE = FIXTURES / "payload_decode" / "activity-result-decode-recovery-v1.json"
FIXTURE_SHA256 = "da0ca463a98c57d6192680b9b16d4f481c70b0c1369da0e22095f0ff6c802e03"
WORKFLOW_TYPE = "tests.decode-recovery"


def fixture() -> dict[str, Any]:
    raw = FIXTURE.read_bytes()
    assert hashlib.sha256(raw).hexdigest() == FIXTURE_SHA256
    document: dict[str, Any] = json.loads(raw)
    assert document["fixture_schema"] == "durable-workflow.activity-result-decode-recovery/v1"
    return document


def golden_frame(name: str) -> dict[str, str]:
    cases = json.loads((Path(__file__).parent.parent / "schema" / "avro-value-v1-golden.json").read_text())["cases"]
    (case,) = [case for case in cases if case["name"] == name]
    return {"codec": "avro", "blob": case["wire_base64"]}


def make_workflow(result_type: Any) -> type:
    class DecodeRecovery:
        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            try:
                value = yield ctx.schedule_activity("decode.recovery.map", [], result_type=result_type)
            except TypedValueError:
                # The fixture allows the callback to catch; the task must fault anyway.
                return {"caught": True}
            yield ctx.sleep(1)
            return value

    return workflow.defn(name=WORKFLOW_TYPE)(DecodeRecovery)


def history(document: dict[str, Any], *, through: str) -> list[dict[str, Any]]:
    frame = golden_frame(document["input"]["activity_result_golden_case"])
    activity = {"sequence": 1, "activity_execution_id": "decode-activity", "activity_type": "decode.recovery.map"}
    timer = {"sequence": 2, "timer_id": "decode-timer", "timer_kind": "durable_timer", "delay_seconds": 1}
    events = [
        ("StartAccepted", {}),
        ("WorkflowStarted", {"workflow_type": WORKFLOW_TYPE}),
        ("ActivityScheduled", activity),
        ("ActivityStarted", activity),
        ("ActivityCompleted", {**activity, "result": frame}),
        ("TimerScheduled", timer),
        ("TimerFired", timer),
    ]
    rows = [{"sequence": index, "event_type": event_type, "payload": payload}
            for index, (event_type, payload) in enumerate(events, start=1)]
    end = next(index for index, row in enumerate(rows) if row["event_type"] == through)
    return rows[: end + 1]


async def run_task(workflow_cls: type, events: list[dict[str, Any]], *, task_id: str, attempt: int,
                   worker_id: str) -> list[httpx.Request]:
    requests: list[httpx.Request] = []
    async with Client("http://test", worker_token="worker") as client:
        client._cluster_info = {}
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json={"recorded": True}),
        )
        worker = Worker(client, task_queue="decode", worker_id=worker_id, workflows=[workflow_cls])
        await worker._run_workflow_task({
            "task_id": task_id, "workflow_task_attempt": attempt, "workflow_id": "decode-recovery",
            "run_id": "decode-run", "workflow_type": WORKFLOW_TYPE, "history_events": events,
            "arguments": serializer.envelope([]), "payload_codec": "avro",
        })
    return [request for request in requests if "/worker/workflow-tasks/" in request.url.path]


async def test_incompatible_binding_faults_the_task_and_a_compatible_worker_completes_the_run() -> None:
    document = fixture()
    expected_fault = document["expected"]["fault"]
    recovery = document["expected"]["recovery"]
    assert document["input"]["incompatible_result_kind"] == "long"
    assert document["input"]["compatible_result_kind"] == "map"
    fault_history = history(document, through=expected_fault["event"])

    # 1. The incompatible worker binds the map to an int. Its callback catches, but the task faults.
    (fault,) = await run_task(make_workflow(int), fault_history, task_id="task-1", attempt=1, worker_id="original")
    assert fault.url.path.endswith("/worker/workflow-tasks/task-1/fail")
    body = json.loads(fault.content)
    assert body["lease_owner"] == "original"
    assert body["workflow_task_attempt"] == 1
    failure = body["failure"]
    assert expected_fault["scope"] == "workflow_task"
    assert failure["reason"] == expected_fault["failure"]["reason"]
    assert type(failure["sequence"]) is int
    assert failure["sequence"] == expected_fault["failure"]["sequence"]
    named = [row for row in fault_history if row["sequence"] == failure["sequence"]]
    assert [row["event_type"] for row in named] == [expected_fault["event"]]
    # No completion was sent, so the run has no terminal outcome and keeps waiting.
    assert expected_fault["run_status"] == "waiting"

    # 2. A compatible replacement processes the re-delivered task: it binds the map and starts the timer.
    (first,) = await run_task(
        make_workflow(dict[str, str]), fault_history, task_id="task-1", attempt=2, worker_id="replacement",
    )
    assert first.url.path.endswith("/worker/workflow-tasks/task-1/complete")
    commands = json.loads(first.content)["commands"]
    assert [command["type"] for command in commands] == ["start_timer"]

    # 3. After the timer fires it completes the same run with the original Avro bytes.
    full_history = history(document, through="TimerFired")
    (final,) = await run_task(
        make_workflow(dict[str, str]), full_history, task_id="task-2", attempt=1, worker_id="replacement",
    )
    (complete,) = json.loads(final.content)["commands"]
    assert complete["type"] == "complete_workflow"
    assert recovery["same_run"] is True and recovery["run_status"] == "completed"
    assert complete["result"] == golden_frame(recovery["result_golden_case"])
    canonical = [row["event_type"] for row in full_history] + ["WorkflowCompleted"]
    assert canonical == recovery["history"]
    assert canonical.count("ActivityScheduled") == recovery["activity_invocations"]


@pytest.mark.parametrize("attempt", [1, 3])
async def test_the_fault_is_fenced_to_the_claimed_attempt(attempt: int) -> None:
    document = fixture()
    events = history(document, through="ActivityCompleted")
    (fault,) = await run_task(make_workflow(int), events, task_id="task-x", attempt=attempt, worker_id="owner-x")
    body = json.loads(fault.content)
    assert (body["lease_owner"], body["workflow_task_attempt"]) == ("owner-x", attempt)
    assert body["failure"]["reason"] == "payload_type_mismatch"


# Native 3.33.2 treats a workflow-task failure whose type or message contains one
# of these markers as a replay block that waits for operator repair
# (server rust/src/runtime/task_failures.rs at ba3a28c2, blocks_replay). The
# payload_type_mismatch fault must stay an ordinary retry so a compatible worker
# can resume the original run, as the shared fixture requires.
NATIVE_REPLAY_BLOCK_MARKERS = (
    "nondetermin", "non-determin", "determinism", "replay error", "replay failed", "history shape",
    "history mismatch", "invalidargument", "servererror", "unexpected history", "validationexception",
    "cannot decode workflow start input", "cannot replay workflow history", "unsupported payload codec",
    "unsupported_payload_codec", "workflow task completion failed after commands were produced",
    "no workflow registered",
)


async def test_the_fault_is_not_worded_as_a_replay_block() -> None:
    document = fixture()
    events = history(document, through="ActivityCompleted")
    (fault,) = await run_task(make_workflow(int), events, task_id="task-w", attempt=1, worker_id="owner-w")
    failure = json.loads(fault.content)["failure"]
    text = (failure.get("type") or "")[:512].lower() + " " + failure["message"][:4096].lower()
    assert not [marker for marker in NATIVE_REPLAY_BLOCK_MARKERS if marker in text]
    assert failure["type"] == "PayloadTypeMismatch"


@pytest.mark.parametrize(("workflow_name", "expected_sequence"), [
    ("winner", 3),  # the selection winner "fast" completed in history event 3
    ("handle", 5),  # the losing member "slow", read later through its handle, completed in event 5
])
async def test_selection_mismatch_reports_the_terminal_row_sequence(workflow_name: str, expected_sequence: int) -> None:
    from tests.test_typed_values import (
        MismatchedHandleWorkflow,
        MismatchedSelectionWorkflow,
        _sequenced_selection_history,
    )

    workflow_cls = MismatchedSelectionWorkflow if workflow_name == "winner" else MismatchedHandleWorkflow
    requests: list[httpx.Request] = []
    async with Client("http://test", worker_token="worker") as client:
        client._cluster_info = {}
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json={"recorded": True}),
        )
        worker = Worker(client, task_queue="decode", worker_id="selector", workflows=[workflow_cls])
        await worker._run_workflow_task({
            "task_id": "task-s", "workflow_task_attempt": 1, "workflow_id": "selection", "run_id": "selection-run",
            "workflow_type": workflow_cls.__workflow_name__, "history_events": _sequenced_selection_history(),
            "arguments": serializer.envelope([]), "payload_codec": "avro",
        })
    (fault,) = [request for request in requests if request.url.path.endswith("/workflow-tasks/task-s/fail")]
    failure = json.loads(fault.content)["failure"]
    assert failure["reason"] == "payload_type_mismatch"
    assert failure["sequence"] == expected_sequence


@pytest.mark.parametrize("sequence", [0, -1, 2**63, True, 1.0])
async def test_client_refuses_an_out_of_range_failure_sequence(sequence: Any) -> None:
    async with Client("http://test", worker_token="worker") as client:
        with pytest.raises(ValueError, match="failure_sequence"):
            await client.fail_workflow_task(
                task_id="t", lease_owner="o", workflow_task_attempt=1, message="m", failure_sequence=sequence,
            )


async def test_client_sends_the_largest_signed_64_bit_failure_sequence() -> None:
    requests: list[httpx.Request] = []
    async with Client("http://test", worker_token="worker") as client:
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json={"recorded": True}),
        )
        await client.fail_workflow_task(
            task_id="t", lease_owner="o", workflow_task_attempt=1, message="m", failure_sequence=2**63 - 1,
        )
    assert json.loads(requests[-1].content)["failure"]["sequence"] == 2**63 - 1
