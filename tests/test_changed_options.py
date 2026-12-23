"""An open run goes on with the options that its history recorded, whatever the code says now."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import workflow
from durable_workflow.errors import NonDeterministicReplayError
from durable_workflow.workflow import CompleteWorkflow, ReplayOutcome, WorkflowContext, replay
from tests.test_cancellation_context import request

# A copy of conformance/continued-runs/changed-options.json in durable-workflow/.github.
SHARED = Path(__file__).parent / "fixtures" / "shared" / "changed-options.json"


@workflow.defn(name="shared.changed-options")
class ChangedOptions:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        self.ctx = ctx
        yield ctx.schedule_activity(
            "shared.changed-options-activity", [{"n": 1}], queue="another-queue", start_to_close_timeout=31,
            schedule_to_close_timeout=120, retry_policy=workflow.ActivityRetryPolicy(max_attempts=5),
            cancellation_policy="abandon",
        )
        yield ctx.start_child_workflow(
            "shared.changed-options-child", [{"n": 2}], task_queue="another-queue", run_timeout_seconds=300,
            parent_close_policy="abandon", cancellation_policy="abandon",
        )
        yield ctx.start_timer(3600)
        yield from ctx.cancellation_scope(self.wait)
        return "done"

    def wait(self) -> Any:
        yield self.ctx.start_timer(3600)


@pytest.mark.parametrize("events", [3, 6, 9, 12, 14])
def test_the_shared_run_goes_on(events: int) -> None:
    export: dict[str, Any] = json.loads(SHARED.read_text(encoding="utf-8"))
    history = [
        {**event, "event_type": event["type"], "timestamp": event["recorded_at"]}
        for event in export["history_events"][:events]
    ]
    outcome = replay(
        ChangedOptions, history, [], workflow_id=export["workflow"]["instance_id"],
        run_id=export["workflow"]["run_id"], allow_cancellation_scopes=True,
    )
    assert outcome.commands == ([CompleteWorkflow("done")] if events == 14 else [])


class Group:
    def run(self, ctx: WorkflowContext, policy: Any):  # type: ignore[no-untyped-def]
        steps = [ctx.schedule_activity("one", []), ctx.schedule_activity("two", [])]
        try:
            yield steps if policy is None else ctx.parallel(steps, on_failure=policy)
        except workflow.ActivityFailed:
            return "failed"
        return "settled"


def group(
    recorded: str | None, code: str | None, *, failed: bool = False, cancelled: bool = False,
) -> ReplayOutcome:
    options: dict[str, Any] = {
        "record_parallel_failure_order": True, "parallel_group_policies": ("propagate", "cancel_remaining", "settle"),
    }
    events: list[dict[str, Any]] = []
    for sequence, command in enumerate(replay(Group, [], [recorded], **options).commands, start=1):
        wire = workflow.commands_to_server_commands([command], "queue", size_warning=None)[0]
        kind = "VersionMarkerRecorded" if wire["type"] == "record_version_marker" else "ActivityScheduled"
        events.append({"event_type": kind, "payload": {**wire, "sequence": sequence}})
    if failed:
        first = events[-2]["payload"]
        events.append({"event_type": "ActivityFailed", "payload": {
            **first, "failure_category": "activity", "message": "no", "exception_type": "ValueError",
        }})
    if cancelled:
        events.append(request())
    return replay(Group, events, [code], run_id="run-1", **options)


@pytest.mark.parametrize("recorded", [None, "propagate", "cancel_remaining"])
@pytest.mark.parametrize("code", [None, "propagate", "cancel_remaining"])
def test_what_a_failure_does_to_the_others_can_change(recorded: str | None, code: str | None) -> None:
    assert group(recorded, code).commands == []
    assert group(recorded, code, failed=True).commands == [CompleteWorkflow("failed")]


@pytest.mark.parametrize(("recorded", "code"), [
    (None, "settle"), ("cancel_remaining", "settle"), ("settle", None), ("settle", "propagate"),
])
def test_waiting_for_all_members_cannot_change(recorded: str | None, code: str | None) -> None:
    with pytest.raises(NonDeterministicReplayError):
        group(recorded, code)


@pytest.mark.parametrize("policy", [None, "propagate", "cancel_remaining", "settle"])
def test_a_cancelled_run_delivers_at_its_open_group(policy: str | None) -> None:
    outcome = group(policy, policy, cancelled=True)
    delivery = outcome.cancellation_delivery
    assert delivery is not None
    expected = (2 if policy is None else 1, 2, "parallel")
    assert (delivery.sequence, delivery.sequence_span, delivery.call_kind) == expected
