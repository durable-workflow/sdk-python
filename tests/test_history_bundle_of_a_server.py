"""Exports of a Server, as `GET /api/workflows/{id}/runs/{run}/history/export` returns them.

Server 3.76.0 and older hash an empty map as `[]`, although the file says `{}`,
and write an empty memo as `[]`. From 3.77.0 on, the hash covers what the file
says.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import Replayer, workflow
from durable_workflow.history_bundle_verify import verify_bundle, verify_bundle_json

FIXTURES = Path(__file__).parent / "fixtures" / "history_bundles" / "server_exports"
SERVERS = ["3.76.0", "3.77.0"]


def _text(server: str) -> str:
    return (FIXTURES / f"{server}.json").read_text(encoding="utf-8")


@pytest.mark.parametrize("server", SERVERS)
def test_an_export_verifies(server: str) -> None:
    report = verify_bundle_json(_text(server))
    assert report["findings"] == []
    assert report["status"] == "ok"
    assert report["integrity"]["checksum_matches"] is True


@pytest.mark.parametrize("server", SERVERS)
def test_a_changed_export_does_not_verify(server: str) -> None:
    bundle: dict[str, Any] = json.loads(_text(server))
    bundle["workflow"]["workflow_type"] = "other"
    report = verify_bundle(bundle)
    assert "integrity.checksum_mismatch" in report["summary"]["findings_by_rule"]


def test_an_empty_map_that_became_null_does_not_verify() -> None:
    changed = _text("3.76.0").replace("{}", "null", 1)
    assert "integrity.checksum_mismatch" in verify_bundle_json(changed)["summary"]["findings_by_rule"]


@workflow.defn(name="shared.echo")
class Echo:
    def run(self, ctx: workflow.WorkflowContext, value: Any) -> Any:
        return value
        yield


def test_an_export_with_empty_and_numbered_maps_replays() -> None:
    export = json.loads(_text("3.76.0-portable"))
    result = Replayer(workflows=[Echo]).replay(export).commands[-1].result
    assert result == {
        "empty_map": {},
        "empty_list": [],
        "numbered": {"0": "a", "1": "b"},
        "text": "λ/é",
        "number": 1.0,
    }
