"""An export of a Server, as `GET /api/workflows/{id}/runs/{run}/history/export` returns it, replays."""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import Replayer, workflow
from durable_workflow.history_bundle_verify import verify_bundle, verify_bundle_json

FIXTURES = Path(__file__).parent / "fixtures" / "history_bundles" / "server_exports"
EXPORTS = ["3.77.0", "3.77.1/completed"]


def _text(name: str) -> str:
    return (FIXTURES / f"{name}.json").read_text(encoding="utf-8")


@pytest.mark.parametrize("name", EXPORTS)
def test_an_export_verifies(name: str) -> None:
    report = verify_bundle_json(_text(name))
    assert report["findings"] == []
    assert report["status"] == "ok"
    assert report["integrity"]["checksum_matches"] is True


@pytest.mark.parametrize("name", EXPORTS)
def test_a_changed_export_does_not_verify(name: str) -> None:
    bundle: dict[str, Any] = json.loads(_text(name))
    bundle["workflow"]["workflow_type"] = "other"
    report = verify_bundle(bundle)
    assert "integrity.checksum_mismatch" in report["summary"]["findings_by_rule"]


@pytest.mark.parametrize("instead", ["null", "[]"])
def test_an_empty_map_that_became_something_else_does_not_verify(instead: str) -> None:
    report = verify_bundle_json(_text("3.77.1/completed").replace("{}", instead, 1))
    assert "integrity.checksum_mismatch" in report["summary"]["findings_by_rule"]
    [mismatch] = [item for item in report["findings"] if item["rule"] == "integrity.checksum_mismatch"]
    assert "Check a file that a Server before 3.77.1 exported with SDK 2.64.0." in mismatch["message"]


@workflow.defn(name="tests.export")
class Export:
    def __init__(self) -> None:
        self.go = False

    @workflow.signal("go")
    def on_go(self) -> None:
        self.go = True

    def run(self, ctx: workflow.WorkflowContext, name: str) -> Any:
        text = yield ctx.schedule_activity("tests.greet", [name])
        wait = ctx.wait_condition(lambda: self.go, key="go")
        # The predicate stood in another file when the run was recorded.
        yield replace(wait, condition_definition_fingerprint=None)
        return {"text": text, "empty": {}, "list": [], "numbered": {"0": "a", "1": "b"}}


@pytest.mark.parametrize(("name", "text"), [
    ("completed", "Hello, Ada!"), ("unicode_completed", "Hello, Zo\u00eb \U0001f331/\u03bb!"),
])
def test_an_export_with_empty_and_numbered_maps_replays(name: str, text: str) -> None:
    result = Replayer(workflows=[Export]).replay(json.loads(_text(f"3.77.1/{name}"))).commands[-1].result
    assert result == {"text": text, "empty": {}, "list": [], "numbered": {"0": "a", "1": "b"}}
