"""Read the workflow task turns in an export with schema version 3."""

from __future__ import annotations

import hashlib
import hmac
import json
from pathlib import Path
from typing import Any

import pytest

from durable_workflow.history_bundle_verify import _canonicalize, verify_bundle, verify_bundle_json

FIXTURES = Path(__file__).parent / "fixtures" / "history_bundles" / "server_exports" / "3.77.1"


def _load(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / f"{name}.json").read_bytes())


def _verify_structural_mutation(bundle: dict[str, Any]) -> dict[str, Any]:
    bundle["integrity"]["checksum"] = hashlib.sha256(_canonicalize(bundle).encode("utf-8")).hexdigest()
    report = verify_bundle(bundle)
    assert report["integrity"]["checksum_matches"] is True
    return report


@pytest.mark.parametrize(("name", "turns", "inputs", "patch_states"), [
    ("turns_closed", 3, 2, None), ("turn_open", 1, 0, {}),
])
def test_an_export_with_turns_verifies_as_it_is(
    name: str, turns: int, inputs: int, patch_states: dict[str, str] | None,
) -> None:
    wire = (FIXTURES / f"{name}.json").read_bytes()
    provenance = _load("provenance")["exports"][name]
    assert hashlib.sha256(wire).hexdigest() == provenance["file_sha256"]
    report = verify_bundle_json(wire.decode("utf-8"))
    assert report["status"] == "ok", report["findings"]
    assert report["bundle"]["schema_version"] == 3
    assert report["bundle"]["history_event_count"] == provenance["history_event_count"]
    assert report["integrity"]["checksum_matches"] is True
    bundle = json.loads(wire)
    assert len(bundle["workflow_task_turns"]) == turns
    assert len(bundle["workflow_task_turn_inputs"]) == inputs
    open_turn = bundle.get("workflow_task_open_turn")
    assert (open_turn["staged_patch_states"] if open_turn is not None else None) == patch_states


@pytest.mark.parametrize(("mutation", "rule", "path"), [
    ("missing_turns", "bundle.turn_projection_invalid", "workflow_task_turns"),
    ("missing_end", "bundle.turn_projection_invalid", "workflow_task_turns.0"),
    ("boolean_ordinal", "bundle.turn_projection_invalid", "workflow_task_turns.0"),
    ("duplicate_input", "bundle.turn_application_invalid", "workflow_task_turn_inputs.1"),
    ("late_input", "bundle.turn_application_invalid", "workflow_task_turn_inputs.0"),
    ("absent_event", "bundle.turn_application_invalid", "workflow_task_turn_inputs.0"),
])
def test_schema3_rejects_invalid_turn_or_input_authority(mutation: str, rule: str, path: str) -> None:
    bundle = _load("turns_closed")
    turns = bundle["workflow_task_turns"]
    inputs = bundle["workflow_task_turn_inputs"]
    if mutation == "missing_turns":
        del bundle["workflow_task_turns"]
    elif mutation == "missing_end":
        del turns[0]["history_end_sequence"]
    elif mutation == "boolean_ordinal":
        turns[0]["turn_sequence"] = True
    elif mutation == "duplicate_input":
        inputs[1] = inputs[0]
    elif mutation == "late_input":
        inputs[0]["turn_sequence"] = 1
    else:
        bundle["history_events"] = [
            event for event in bundle["history_events"] if event["sequence"] != inputs[0]["history_sequence"]
        ]

    report = _verify_structural_mutation(bundle)
    assert report["status"] == "failed"
    assert {"rule": rule, "path": path} in [
        {"rule": item["rule"], "path": item["path"]} for item in report["findings"]
    ]


def test_open_turn_requires_a_decision_map() -> None:
    bundle = _load("turn_open")
    bundle["workflow_task_open_turn"]["staged_patch_states"] = []
    report = _verify_structural_mutation(bundle)
    assert report["status"] == "failed"
    assert "bundle.open_turn_invalid" in report["summary"]["findings_by_rule"]


def test_dedupe_key_binds_the_open_turn_decisions() -> None:
    bundle = _load("turn_open")
    bundle["workflow_task_open_turn"]["staged_patch_states"]["rate"] = "active"
    report = _verify_structural_mutation(bundle)
    assert report["status"] == "failed"
    assert "bundle.turn_dedupe_key_mismatch" in report["summary"]["findings_by_rule"]


def _hashed_as_written(states: dict[str, str]) -> dict[str, Any]:
    """A bundle whose open turn holds these states, hashed as the file says, like Server 3.77.0 does it."""
    bundle = _load("turn_open")
    bundle["workflow_task_open_turn"]["staged_patch_states"] = states
    projection = [bundle[f"workflow_task_{part}"] for part in ("turns", "turn_inputs", "open_turn")]
    prefix = bundle["dedupe_key"].rpartition(":turns:")[0]

    def compact(value: Any) -> bytes:
        return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()

    bundle["dedupe_key"] = f"{prefix}:turns:{hashlib.sha256(compact(projection)).hexdigest()}"
    covered = compact({key: value for key, value in bundle.items() if key != "integrity"})
    bundle["integrity"] |= {
        "checksum": hashlib.sha256(covered).hexdigest(),
        "signature_algorithm": "hmac-sha256",
        "signature": hmac.new(b"key", covered, hashlib.sha256).hexdigest(),
    }
    return bundle


@pytest.mark.parametrize("states", [{}, {"0": "active", "1": "inactive"}, {"rate": "active"}])
def test_the_open_turn_is_verified_as_the_file_says_it(states: dict[str, str]) -> None:
    report = verify_bundle(_hashed_as_written(states), signing_key="key")
    assert report["status"] == "ok", report["findings"]
    assert report["integrity"]["checksum_matches"] is True
    assert report["integrity"]["signature_verified"] is True


def test_a_changed_open_turn_is_refused() -> None:
    bundle = _hashed_as_written({})
    bundle["workflow_task_open_turn"]["staged_patch_states"] = {"0": "active"}
    report = verify_bundle(bundle, signing_key="key")
    assert {"integrity.checksum_mismatch", "integrity.signature_mismatch", "bundle.turn_dedupe_key_mismatch"} <= set(
        report["summary"]["findings_by_rule"])
