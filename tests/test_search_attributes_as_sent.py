"""The SDK sends a search attribute as written. The Server says which one doesn't fit its type."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, patch

import pytest

from durable_workflow import Client, ScheduleAction, ScheduleSpec, workflow
from durable_workflow.nexus import nexus_request_payload

DATE = "2026-12-24T10:00:00Z"

SENT = [
    "  x  ", "", "\n x\t", "\u00a0x\u00a0", "y" * 255 + "  ", "y" * 2048 + " ", f" {DATE}\n", f" on {DATE} ",
    ["  a ", "", "b"], ["y" * 255 + " "], [], {}, 2.0, False, None,
]


@pytest.mark.parametrize("written", SENT)
def test_a_workflow_sends_it(written: Any) -> None:
    @workflow.defn(name="tests.search-attributes-as-sent")
    class Upserts:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            yield ctx.upsert_search_attributes({"k": written})

    command = workflow.replay(Upserts, [], []).commands[0]
    assert repr(command.to_server_command("queue")["attributes"]) == repr({"k": written})


@pytest.mark.parametrize("written", SENT)
async def test_a_client_sends_it(written: Any) -> None:
    client = Client("http://server")
    given = {"k": written}
    with patch.object(client, "_request", new_callable=AsyncMock) as request:
        request.return_value = {"workflow_id": "w", "run_id": "r", "workflow_type": "t", "schedule_id": "s"}
        await client.start_workflow(workflow_type="t", task_queue="q", workflow_id="w", search_attributes=given)
        await client.create_schedule(
            schedule_id="s", spec=ScheduleSpec(), action=ScheduleAction("t"), search_attributes=given,
        )
        await client.update_schedule("s", search_attributes=given)
    bodies = [call.kwargs["json"] for call in request.await_args_list if "search_attributes" in call.kwargs["json"]]
    assert [repr(body["search_attributes"]) for body in bodies] == [repr({"k": written})] * 3
    assert nexus_request_payload(arguments=[], search_attributes=given)["search_attributes"] == {"k": written}
