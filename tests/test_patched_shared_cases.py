"""The cases of `patched` that every SDK runs.

The fixture is a copy of conformance/versioning/patched-cases.json in
durable-workflow/.github.
"""

import json
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import workflow
from durable_workflow.workflow import commands_to_server_commands, replay

CASES = json.loads((Path(__file__).parent / "fixtures/shared/patched-cases.json").read_text())["cases"]
FIELDS = ("type", "change_id", "version", "min_supported", "max_supported", "delay_seconds")


@pytest.mark.parametrize("case", CASES, ids=lambda case: case["name"])
def test_patched_decides_as_in_every_other_sdk(case: dict[str, Any]) -> None:
    decisions: list[bool] = []

    @workflow.defn(name="tests.patched.shared")
    class Patched:
        def run(self, ctx: workflow.WorkflowContext) -> Any:
            # The shared decisions belong to one execution of the workflow code.
            decisions.clear()
            skip = False
            for step in case["workflow"]:
                if "patched" in step:
                    active = yield ctx.patched(step["patched"])
                    decisions.append(active)
                    skip = not active
                    continue
                if "deprecate_patch" in step:
                    yield ctx.deprecate_patch(step["deprecate_patch"])
                elif not skip:
                    yield ctx.start_timer(step["timer"])
                skip = False
            return "done"

    history = [
        {"event_type": event["type"], "sequence": sequence, "recorded_at": event["recorded_at"],
         "payload": event["payload"]}
        for sequence, event in enumerate(case["history"], 1)
    ]
    commands = commands_to_server_commands(replay(Patched, history, []).commands, "queue")
    assert decisions == case["decisions"]
    assert [{name: command[name] for name in FIELDS if name in command} for command in commands] == case["commands"]
