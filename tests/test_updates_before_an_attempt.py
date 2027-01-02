"""Updates are answered before an attempt of a local activity starts, not after it."""

from __future__ import annotations

from copy import deepcopy
from typing import Any

import pytest

from durable_workflow import serializer, workflow
from durable_workflow.errors import ServerError, WorkflowCancelled
from durable_workflow.worker import Worker
from tests.test_cancellation_context import delivery, request
from tests.test_prepared_local_activity_groups import GroupServer, local_event

ENTRIES = serializer.envelope({"before": "them"}, codec="avro")
MEMO = {"id": "memo", "event_type": "MemoUpserted", "payload": {"sequence": 1, "entries": ENTRIES, "merged": ENTRIES}}


@workflow.defn(name="prepared.asked")
class Asked:
    def __init__(self) -> None:
        self.asked: list[str] = []

    def run(self, ctx: workflow.WorkflowContext, members: int, step_before: bool):  # type: ignore[no-untyped-def]
        if step_before:
            yield ctx.upsert_memo({"before": "them"})
        steps = [ctx.local_activity("prepared.group", [], cancellation_policy="try_cancel") for _ in range(members)]
        yield steps if members > 1 else steps[0]
        return self.asked

    @workflow.update("ask")
    def ask(self, text: str) -> str:
        if text == "fail":
            raise RuntimeError("no")
        self.asked.append(text)
        return f"{text}?"


@workflow.defn(name="prepared.cleans")
class Cleans(Asked):
    def run(self, ctx: workflow.WorkflowContext, members: int, step_before: bool):  # type: ignore[no-untyped-def]
        try:
            yield [ctx.schedule_activity("work", []) for _ in range(members)]
        except WorkflowCancelled:
            yield ctx.local_activity("prepared.group", [], cancellation_policy="try_cancel")


class AskedServer(GroupServer):
    """It has two updates for the first task, and records how everything arrives."""

    workflow = Asked

    def __init__(self, members: int, *, step_before: bool, retry: bool) -> None:
        super().__init__(())  # type: ignore[arg-type]
        self.members, self.step_before = members, step_before
        self.first = 2 if step_before else 1
        self.said: list[str] = []
        self.forgets = False
        if step_before and retry:
            self.history.append(MEMO)
        if retry:
            for kind in ("ActivityScheduled", "ActivityStarted", "ActivityRetryScheduled"):
                self.history += [self.event(kind, number) for number in range(members)]
        for text in ("one", "fail"):
            update = {"update_id": text, "update_name": "ask", "arguments": serializer.envelope([text])}
            self.history += [{"id": kind + text, "event_type": kind, "payload": update}
                             for kind in ("UpdateAccepted", "UpdateApplied")]
        self.client.checkpoint_cancellation_scope_prefix_on_claim.side_effect = self.checkpoint

    def event(self, kind: str, number: int, **said: Any) -> dict[str, Any]:
        event = local_event(kind, self.first + number, base=self.first, **said)
        if self.members == 1:
            event["payload"] = {name: value for name, value in event["payload"].items() if "group" not in name}
        return event

    async def checkpoint(self, **kwargs: Any) -> dict[str, Any]:
        steps = [event["payload"]["sequence"] + event["payload"].get("sequence_span", 1) - 1
                 for event in self.history if "sequence" in event["payload"]]
        if kwargs["start_sequence"] != max(steps, default=0) + 1:
            raise ServerError(409, {"reason": "cancellation_scope_checkpoint_sequence_mismatch"})
        for command in kwargs["commands"]:
            self.said.append(" ".join(filter(None, [command["type"], command.get("update_id")])))
            if command["type"] == "upsert_memo":
                self.history.append(MEMO)
            elif not self.forgets:
                answer = {"update_id": command["update_id"], "result": command.get("result")}
                if command["type"] == "fail_update":
                    answer["failure_id"] = "failure"
                self.history.append({"id": "answer", "event_type": "UpdateCompleted", "payload": answer})
        return {"history_refresh_page_token": "canonical-page"}

    async def operation(self, **kwargs: Any) -> dict[str, Any]:
        self.said.append(kwargs["operation"])
        raise ServerError(409, {"reason": "local_activity_retry_not_due"})

    async def run(self) -> Any:
        worker = Worker(self.client, task_queue="queue", worker_id="owner", workflows=[self.workflow])
        await worker._register()
        worker.activities["prepared.group"] = lambda: None
        return await worker._run_workflow_task({
            "task_id": "task", "workflow_type": self.workflow.__workflow_name__, "workflow_id": "workflow-1",
            "run_id": "run-1", "workflow_task_attempt": 3, "payload_codec": "avro",
            "history_events": deepcopy(self.history),
            "arguments": serializer.envelope([self.members, self.step_before]),
        })


@pytest.mark.parametrize("retry", [False, True])
@pytest.mark.parametrize("step_before", [False, True])
@pytest.mark.parametrize("members", [1, 2])
async def test_updates_are_answered_before_an_attempt_starts(members: int, step_before: bool, retry: bool) -> None:
    server = AskedServer(members, step_before=step_before, retry=retry)
    await server.run()
    asks = server.said.index("checkpoint-group" if members > 1 and not retry else "prepare")
    assert sorted(server.said[:asks]) == sorted([
        "complete_update one", "fail_update fail", *["upsert_memo"] * (step_before and not retry)])
    assert not [said for said in server.said[asks:] if "update" in said]


@pytest.mark.parametrize("members", [1, 2, 3])
async def test_updates_are_answered_after_a_cancelled_list(members: int) -> None:
    """The list takes as many numbers as it has members, although none of them has begun."""
    server = AskedServer(1, step_before=False, retry=False)
    server.workflow, server.members = Cleans, members
    delivered = delivery() | {"id": "delivery"}
    delivered["payload"] |= {"call_kind": "parallel", "sequence_span": members}
    server.history[:0] = [request(), delivered]
    await server.run()
    assert sorted(server.said[:2]) == ["complete_update one", "fail_update fail"]
    assert server.said[2:] == ["prepare"]


async def test_an_answer_that_the_history_omits_is_not_sent_again_and_again() -> None:
    server = AskedServer(1, step_before=False, retry=False)
    server.forgets = True
    assert await server.run() is None
    assert server.said == ["complete_update one", "fail_update fail"]
    server.client.fail_workflow_task.assert_awaited_once()
