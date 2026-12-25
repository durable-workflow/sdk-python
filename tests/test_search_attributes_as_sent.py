"""What the SDK sends for a search attribute: the text as written, except where its spaces would be refused."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, patch

import pytest

from durable_workflow import Client, ScheduleAction, ScheduleSpec, workflow
from durable_workflow.nexus import nexus_request_payload

DATE = "2026-12-24T10:00:00Z"

SENT = [
    ("  x  ", "  x  "), ("", ""), ("   ", "   "), ("\n x\t", "\n x\t"), ("\u00a0x\u00a0", "\u00a0x\u00a0"),
    (["  a ", "", "b"], ["  a ", "", "b"]), (("a ", 1), ["a ", 1]), ([], []), ({}, {}),
    (2.0, 2.0), (False, False), (None, None),
    # A date.
    (f" {DATE}\n", DATE), ("2026-12-24t10:00:00.25+02:00 ", "2026-12-24t10:00:00.25+02:00"),
    (f" on {DATE} ", f" on {DATE} "), (" 2026-12-24 ", " 2026-12-24 "),
    # A text that is over a limit only with the space around it. The limits count bytes.
    ("y" * 2048 + "  ", "y" * 2048), (" " + "ü" * 1024, "ü" * 1024), ("y" * 2048, "y" * 2048),
    ("y" * 255 + "  ", "y" * 255), (" " + "ü" * 127 + "y ", "ü" * 127 + "y"),
    ("y" * 300 + "  ", "y" * 300 + "  "),
    (["y" * 255 + " \0", " a "], ["y" * 255, " a "]),
    # It doesn't fit without it either, so the Server refuses what was written.
    ("ü" * 2048 + " ", "ü" * 2048 + " "), (["ü" * 255 + " "], ["ü" * 255 + " "]),
]


@pytest.mark.parametrize(("written", "sent"), SENT)
def test_a_workflow_sends_it(written: Any, sent: Any) -> None:
    @workflow.defn(name="tests.search-attributes-as-sent")
    class Upserts:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            yield ctx.upsert_search_attributes({"k": written})

    command = workflow.replay(Upserts, [], []).commands[0]
    assert repr(command.to_server_command("queue")["attributes"]) == repr({"k": sent})


@pytest.mark.parametrize(("written", "sent"), SENT)
async def test_a_client_sends_it(written: Any, sent: Any) -> None:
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
    assert [repr(body["search_attributes"]) for body in bodies] == [repr({"k": sent})] * 3
    assert repr(nexus_request_payload(arguments=[], search_attributes=given)["search_attributes"]) == repr({"k": sent})
