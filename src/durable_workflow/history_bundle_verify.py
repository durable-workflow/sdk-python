"""Offline integrity verifier for ``durable-workflow.v2.history-export`` bundles.

This module is the Python counterpart of the workflow-php
``HistoryBundleVerifier`` class. It produces a
``durable-workflow.v2.history-bundle-verification`` report whose shape,
statuses, severities, and rule names match the
``replay_verification_contract`` published by the control plane.

Two surfaces are exposed:

- :func:`verify_bundle` — verify a parsed bundle dict.
- :func:`verify_bundle_json` — verify a JSON-encoded bundle string.

The verifier is pure: it only reads the bundle and (when supplied) an
HMAC signing key. No I/O, no network, no SDK runtime needed. CI runners
and operator shells can call it in a sandbox.

The pair (bundle verifier + replay verifier) is the cross-runtime
replay verification contract: a Python verdict is shaped the same as
a workflow-php verdict, so promotion gates can compare them directly.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import math
import re
import sys
from collections.abc import Mapping, Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any

from . import _avro
from ._history_export import (
    BUNDLE_SCHEMA,
    PORTABLE_BUNDLE_SCHEMA,
    SUPPORTED_BUNDLE_SCHEMA_VERSIONS,
    TRACKED_BUNDLE_SCHEMA_VERSION,
)

REPORT_SCHEMA = "durable-workflow.v2.history-bundle-verification"
REPORT_SCHEMA_VERSION = 1

# Retained for callers that construct the supported legacy format.
BUNDLE_SCHEMA_VERSION = 1

STATUS_OK = "ok"
STATUS_WARNING = "warning"
STATUS_FAILED = "failed"

SEVERITY_INFO = "info"
SEVERITY_WARNING = "warning"
SEVERITY_ERROR = "error"

SUPPORTED_CHECKSUM_ALGORITHMS = frozenset({"sha256"})
SUPPORTED_SIGNATURE_ALGORITHMS = frozenset({"hmac-sha256"})
SUPPORTED_CANONICALIZATIONS = frozenset({"json-recursive-ksort-v1"})


def verify_bundle_json(payload: str, signing_key: str | None = None) -> dict[str, Any]:
    """Decode a JSON-encoded bundle and verify it."""

    try:
        bundle = json.loads(payload)
    except json.JSONDecodeError as exc:
        return _finalize(
            findings=[
                _finding(
                    "bundle.unparseable",
                    SEVERITY_ERROR,
                    f"Bundle JSON could not be decoded: {exc}",
                )
            ],
            bundle_summary=_empty_bundle_summary(),
            integrity_report=_integrity_report_for(None, None, None, None, None),
        )

    return verify_bundle(bundle, signing_key)


def _verified_portable_replay_body(bundle: Mapping[str, Any], signing_key: str | None) -> dict[str, Any]:
    body = verified_portable_envelope_body(bundle, signing_key)
    workflow = body.get("workflow")
    if not isinstance(workflow, dict) or any(
        not _string_or_none(workflow.get(field)) for field in ("workflow_type", "instance_id", "run_id")
    ):
        raise ValueError("Portable history export is missing its workflow identity")
    redaction = body.get("redaction")
    redacted = redaction is not None and (
        not isinstance(redaction, dict) or redaction.get("applied") or redaction.get("paths")
    )
    if body.get("history_complete") is not True or workflow.get("details_state") == "pruned" or redacted:
        raise ValueError("Portable history replay requires complete, unredacted history")
    payloads = body.get("payloads")
    arguments = payloads.get("arguments") if isinstance(payloads, dict) else None
    if not isinstance(arguments, dict) or arguments.get("available") is not True or arguments.get("data") is None:
        raise ValueError("Portable history replay requires recorded workflow arguments")
    return body


def verified_portable_envelope_body(bundle: Any, signing_key: str | None = None) -> dict[str, Any]:
    """Verify a revision-1 portable history envelope and return its ``replay_body``.

    The envelope must have exactly ``schema``, ``schema_version``,
    ``replay_body`` and ``integrity``. The outer checksum (and signature, when
    present or when ``signing_key`` is given) must verify. Raises
    :class:`ValueError` otherwise.
    """
    if not isinstance(bundle, Mapping) or set(bundle) != {"schema", "schema_version", "replay_body", "integrity"}:
        raise ValueError("Portable history export requires exactly schema, schema_version, replay_body and integrity")
    if (
        bundle["schema"] != PORTABLE_BUNDLE_SCHEMA
        or type(bundle["schema_version"]) is not int or bundle["schema_version"] != 1
    ):
        raise ValueError("Unsupported portable history export version")

    integrity = bundle["integrity"]
    if not isinstance(integrity, dict):
        raise ValueError("Portable history export requires integrity metadata")
    checksum = integrity.get("checksum")
    if not isinstance(checksum, str) or re.fullmatch(r"[a-f0-9]{64}", checksum) is None:
        raise ValueError("Portable history export requires a lowercase SHA-256 checksum")
    signature = integrity.get("signature")
    if signature is not None and (not isinstance(signature, str) or re.fullmatch(r"[a-f0-9]{64}", signature) is None):
        raise ValueError("Portable history export has invalid signature metadata")
    if any(integrity.get(key) is not None and not _string_or_none(integrity[key])
           for key in ("signature_algorithm", "key_id")):
        raise ValueError("Portable history export has invalid signature metadata")
    findings: list[dict[str, Any]] = []
    report = _check_integrity(bundle, signing_key, findings)
    if report["checksum_matches"] is not True or (
        report["signature_present"] and report["signature_verified"] is not True
    ) or any(finding["severity"] == SEVERITY_ERROR for finding in findings):
        raise ValueError("Portable history export integrity verification failed")

    body = bundle["replay_body"]
    if not isinstance(body, dict) or not body or {"schema", "schema_version", "integrity"}.intersection(body):
        raise ValueError("Portable history export has an invalid replay body")
    return body


def verify_bundle(bundle: Any, signing_key: str | None = None) -> dict[str, Any]:
    """Verify a parsed bundle and emit a report."""

    findings: list[dict[str, Any]] = []

    if not isinstance(bundle, dict):
        findings.append(
            _finding(
                "bundle.unparseable",
                SEVERITY_ERROR,
                "History export bundle must be a JSON object.",
            )
        )
        return _finalize(
            findings=findings,
            bundle_summary=_empty_bundle_summary(),
            integrity_report=_integrity_report_for(None, None, None, None, None),
        )

    _check_envelope(bundle, findings)
    _check_workflow(bundle, findings)
    _check_retained_details(bundle, findings)
    _check_history_events(bundle, findings)
    if _int_or_none(bundle.get("schema_version")) == TRACKED_BUNDLE_SCHEMA_VERSION:
        _check_turn_projection(bundle, findings)
    _check_commands(bundle, findings)
    _check_payload_manifest(bundle, findings)
    _check_redaction(bundle, findings)
    integrity_report = _check_integrity(bundle, signing_key, findings)

    workflow = bundle.get("workflow") if isinstance(bundle.get("workflow"), Mapping) else {}
    history_events = bundle.get("history_events")
    instance_id = _string_or_none(workflow.get("instance_id")) if isinstance(workflow, Mapping) else None
    run_id = _string_or_none(workflow.get("run_id")) if isinstance(workflow, Mapping) else None
    bundle_summary = {
        "schema": _string_or_none(bundle.get("schema")),
        "schema_version": _int_or_none(bundle.get("schema_version")),
        "instance_id": instance_id,
        "run_id": run_id,
        "workflow_instance_id": instance_id,
        "workflow_run_id": run_id,
        "history_event_count": len(history_events) if isinstance(history_events, list) else 0,
    }

    return _finalize(findings, bundle_summary, integrity_report)


def _check_envelope(bundle: Mapping[str, Any], findings: list[dict[str, Any]]) -> None:
    if "schema" not in bundle:
        findings.append(_finding("bundle.schema_missing", SEVERITY_ERROR, "Bundle is missing the [schema] field."))
    elif bundle["schema"] != BUNDLE_SCHEMA:
        findings.append(
            _finding(
                "bundle.schema_unexpected",
                SEVERITY_ERROR,
                f"Bundle schema [{bundle['schema']!s}] does not match expected [{BUNDLE_SCHEMA}].",
                {"observed": bundle["schema"]},
            )
        )

    if "schema_version" not in bundle:
        findings.append(
            _finding(
                "bundle.schema_version_missing",
                SEVERITY_ERROR,
                "Bundle is missing the [schema_version] field.",
            )
        )
    elif (type(bundle["schema_version"]) is not int
          or bundle["schema_version"] not in SUPPORTED_BUNDLE_SCHEMA_VERSIONS):
        findings.append(
            _finding(
                "bundle.schema_version_unsupported",
                SEVERITY_ERROR,
                f"Bundle schema_version [{bundle['schema_version']!s}] is unsupported; "
                "expected integer 1, 2, or 3.",
                {"observed": bundle["schema_version"]},
            )
        )

    if not _string_or_none(bundle.get("exported_at")):
        findings.append(
            _finding(
                "bundle.exported_at_missing",
                SEVERITY_WARNING,
                "Bundle is missing a non-empty [exported_at] timestamp.",
            )
        )

    required_sections = {
        "workflow": dict,
        "payloads": dict,
        "history_events": list,
        "commands": list,
        "signals": list,
        "updates": list,
        "tasks": list,
        "activities": list,
        "timers": list,
        "failures": list,
        "links": dict,
        "redaction": dict,
        "codec_schemas": dict,
        "payload_manifest": dict,
    }

    for section, expected_type in required_sections.items():
        if section not in bundle:
            findings.append(
                _finding(
                    "bundle.section_missing",
                    SEVERITY_ERROR,
                    f"Bundle is missing required section [{section}].",
                    {"section": section},
                )
            )
            continue
        value = bundle[section]
        if not isinstance(value, expected_type):
            findings.append(
                _finding(
                    "bundle.section_invalid",
                    SEVERITY_ERROR,
                    f"Bundle section [{section}] must be a {expected_type.__name__}.",
                    {"section": section},
                )
            )


def _check_workflow(bundle: Mapping[str, Any], findings: list[dict[str, Any]]) -> None:
    workflow = bundle.get("workflow")
    if not isinstance(workflow, Mapping):
        return

    if not _string_or_none(workflow.get("run_id")):
        findings.append(
            _finding(
                "workflow.run_id_missing",
                SEVERITY_ERROR,
                "Bundle workflow.run_id must be a non-empty string.",
            )
        )

    if not _string_or_none(workflow.get("instance_id")):
        findings.append(
            _finding(
                "workflow.instance_id_missing",
                SEVERITY_ERROR,
                "Bundle workflow.instance_id must be a non-empty string.",
            )
        )

    if not _string_or_none(workflow.get("workflow_type")):
        findings.append(
            _finding(
                "workflow.workflow_type_missing",
                SEVERITY_ERROR,
                "Bundle workflow.workflow_type must be a non-empty string.",
            )
        )

    if _int_or_none(bundle.get("schema_version")) in (2, TRACKED_BUNDLE_SCHEMA_VERSION):
        _check_v2_memo(bundle, workflow, findings)

    declared = _int_or_none(workflow.get("last_history_sequence"))
    events = bundle.get("history_events")
    if declared is not None and isinstance(events, list) and events:
        highest = 0
        for event in events:
            if isinstance(event, Mapping):
                seq = _int_or_none(event.get("sequence"))
                if seq is not None and seq > highest:
                    highest = seq
        if declared < highest:
            findings.append(
                _finding(
                    "workflow.last_history_sequence_stale",
                    SEVERITY_WARNING,
                    (
                        f"workflow.last_history_sequence={declared} is below the highest "
                        f"stored history event sequence {highest}."
                    ),
                    {"declared": declared, "observed": highest},
                )
            )


def _check_v2_memo(
    bundle: Mapping[str, Any], workflow: Mapping[str, Any], findings: list[dict[str, Any]],
) -> None:
    redaction = bundle.get("redaction")
    paths = redaction.get("paths") if isinstance(redaction, Mapping) else None
    paths = paths if isinstance(paths, list) else []
    if "workflow.memo_payload" in paths:
        return

    payload = workflow.get("memo_payload")
    if not isinstance(payload, dict):
        findings.append(_finding(
            "workflow.memo_payload_missing", SEVERITY_ERROR,
            "Schema-2 workflow.memo_payload must contain the lossless portable Avro memo authority.",
        ))
        return
    try:
        entries = _decode_memo_entries(payload)
    except (TypeError, ValueError) as exc:
        findings.append(_finding(
            "workflow.memo_payload_invalid", SEVERITY_ERROR,
            f"workflow.memo_payload is not a valid portable Avro memo map: {exc}",
        ))
        return
    if "workflow.memo" in paths:
        return

    # MemoPayload::decodeEntries normalizes the top-level map to a PHP array;
    # its empty display projection is [], while nested empty maps retain an
    # explicit map adapter. Compare JSON kinds as well as values (True != 1).
    projection = {key: _memo_value_projection(value) for key, value in entries.items()} if entries else []
    try:
        projection_matches = json.dumps(workflow.get("memo"), sort_keys=True) == json.dumps(projection, sort_keys=True)
    except (TypeError, ValueError):
        projection_matches = False
    if not projection_matches:
        findings.append(_finding(
            "workflow.memo_projection_mismatch", SEVERITY_ERROR,
            "workflow.memo does not match the JSON-safe projection of workflow.memo_payload.",
        ))


def _decode_memo_entries(payload: dict[str, Any]) -> dict[str, Any]:
    if set(payload) != {"codec", "blob"} or payload["codec"] != "avro":
        raise ValueError("expected exactly the codec=avro and blob fields")
    if not isinstance(payload["blob"], str) or not payload["blob"]:
        raise ValueError("blob must be a non-empty base64 string")
    entries = _avro.decode(payload["blob"])
    if not isinstance(entries, dict):
        raise ValueError("memo authority must decode to a string-keyed map")
    for key in entries:
        if not re.fullmatch(r"[A-Za-z0-9_.:-]{1,64}", key) or re.fullmatch(r"-?\d+", key, flags=re.ASCII):
            raise ValueError(f"invalid portable memo key: {key!r}")
    return entries


def _memo_value_projection(value: Any) -> Any:
    if isinstance(value, bytes):
        return {"$type": "bytes", "base64": base64.b64encode(value).decode("ascii")}
    if isinstance(value, list):
        return [_memo_value_projection(item) for item in value]
    if isinstance(value, dict):
        # PHP uses AvroMapValue for empty maps and maps containing keys that
        # its native arrays would coerce to signed 64-bit integers.
        if not value or any(_php_integer_key(key) for key in value):
            return {"$type": "map", "entries": [
                {"key": key, "value": _memo_value_projection(item)} for key, item in value.items()
            ]}
        return {key: _memo_value_projection(item) for key, item in value.items()}
    return value


def _php_integer_key(key: str) -> bool:
    # PHP numeric array keys use ASCII digits; Unicode decimal digits remain strings.
    if len(key) > 20 or not re.fullmatch(r"0|-?[1-9]\d*", key, flags=re.ASCII):
        return False
    return -(2**63) <= int(key) <= 2**63 - 1


def _check_retained_details(bundle: Mapping[str, Any], findings: list[dict[str, Any]]) -> None:
    """Fail a run whose details retention cleanup pruned.

    Such a bundle has no history to replay or import, whatever its other
    fields say. Bundles without ``workflow.details_state`` (older exports) and
    bundles marked ``retained`` are unaffected.
    """

    workflow = bundle.get("workflow")
    if not isinstance(workflow, Mapping) or workflow.get("details_state") != "pruned":
        return

    pruned_at = _string_or_none(workflow.get("details_pruned_at"))
    findings.append(
        _finding(
            "history.details_pruned",
            SEVERITY_ERROR,
            (
                "Retention cleanup pruned this run's details"
                f"{'' if pruned_at is None else ' at ' + pruned_at}"
                "; the bundle has no history to replay or import."
            ),
            {
                "details_pruned_at": pruned_at,
                "history_complete": bundle.get("history_complete"),
            },
            path="workflow.details_state",
        )
    )


def _check_history_events(bundle: Mapping[str, Any], findings: list[dict[str, Any]]) -> None:
    events = bundle.get("history_events")
    if not isinstance(events, list):
        return

    previous: int | None = None
    seen_ids: set[str] = set()

    for index, event in enumerate(events):
        if not isinstance(event, Mapping):
            findings.append(
                _finding(
                    "history_events.entry_invalid",
                    SEVERITY_ERROR,
                    f"history_events[{index}] is not an object.",
                    {"index": index},
                )
            )
            continue

        sequence = _int_or_none(event.get("sequence"))
        if sequence is None:
            findings.append(
                _finding(
                    "history_events.sequence_missing",
                    SEVERITY_ERROR,
                    f"history_events[{index}].sequence must be an integer.",
                    {"index": index},
                )
            )
        elif previous is not None and sequence <= previous:
            findings.append(
                _finding(
                    "history_events.sequence_not_monotonic",
                    SEVERITY_ERROR,
                    (
                        f"history_events[{index}].sequence={sequence} does not strictly "
                        f"follow previous sequence {previous}."
                    ),
                    {"index": index, "sequence": sequence, "previous_sequence": previous},
                )
            )

        if sequence is not None:
            previous = sequence

        if not _string_or_none(event.get("type")):
            findings.append(
                _finding(
                    "history_events.type_missing",
                    SEVERITY_ERROR,
                    f"history_events[{index}].type must be a non-empty string.",
                    {"index": index},
                )
            )

        event_id = _string_or_none(event.get("id"))
        if event_id is not None:
            if event_id in seen_ids:
                findings.append(
                    _finding(
                        "history_events.id_duplicate",
                        SEVERITY_ERROR,
                        f"history_events[{index}].id=[{event_id}] duplicates an earlier event.",
                        {"index": index, "event_id": event_id},
                    )
                )
            seen_ids.add(event_id)


def _check_turn_projection(bundle: Mapping[str, Any], findings: list[dict[str, Any]]) -> None:
    turns = bundle.get("workflow_task_turns")
    inputs = bundle.get("workflow_task_turn_inputs")
    if not isinstance(turns, list) or not isinstance(inputs, list):
        path = "workflow_task_turns" if not isinstance(turns, list) else "workflow_task_turn_inputs"
        findings.append(_finding(
            "bundle.turn_projection_invalid", SEVERITY_ERROR,
            "A tracked history export requires ordered turn and input lists.", path=path,
        ))
        return

    workflow = bundle.get("workflow")
    head = _int_or_none(workflow.get("last_history_sequence")) if isinstance(workflow, Mapping) else None
    if head is None or head < 0:
        findings.append(_finding(
            "bundle.turn_projection_invalid", SEVERITY_ERROR,
            "A tracked history export requires a nonnegative history head.", path="workflow.last_history_sequence",
        ))
        return

    ends: list[int | None] = []
    previous_end = 0
    for index, turn in enumerate(turns):
        end = _int_or_none(turn.get("history_end_sequence")) if isinstance(turn, Mapping) else None
        start = _int_or_none(turn.get("history_start_sequence")) if isinstance(turn, Mapping) else None
        if (
            not isinstance(turn, Mapping) or _int_or_none(turn.get("turn_sequence")) != index + 1
            or start is None or not previous_end <= start <= head
            or "history_end_sequence" not in turn
            or (end is None and (turn["history_end_sequence"] is not None or index != len(turns) - 1))
            or (end is not None and not start <= end <= head)
        ):
            findings.append(_finding(
                "bundle.turn_projection_invalid", SEVERITY_ERROR,
                "The turn does not follow the recorded history order.", path=f"workflow_task_turns.{index}",
            ))
            return
        ends.append(end)
        if end is not None:
            previous_end = end

    open_turn = bundle.get("workflow_task_open_turn")
    if ends and ends[-1] is None:
        valid_open_turn = _valid_open_turn(open_turn, len(ends))
    else:
        valid_open_turn = "workflow_task_open_turn" not in bundle
    if not valid_open_turn:
        findings.append(_finding(
            "bundle.open_turn_invalid", SEVERITY_ERROR,
            "The open turn record must match the final open turn.", path="workflow_task_open_turn",
        ))
        return

    events = bundle.get("history_events")
    complete = bundle.get("history_complete") is True
    sequences = {
        _int_or_none(event.get("sequence"))
        for event in events
        if isinstance(event, Mapping)
    } if complete and isinstance(events, list) else set()
    previous_input = 0
    for index, application in enumerate(inputs):
        history = _int_or_none(application.get("history_sequence")) if isinstance(application, Mapping) else None
        ordinal = _int_or_none(application.get("turn_sequence")) if isinstance(application, Mapping) else None
        if ordinal is None or not 1 <= ordinal <= len(ends):
            limit = 0
        else:
            end = ends[ordinal - 1]
            limit = head if end is None else end
        if history is None or not previous_input < history <= limit or (complete and history not in sequences):
            findings.append(_finding(
                "bundle.turn_application_invalid", SEVERITY_ERROR,
                "The input must reference its applying turn and an earlier or current history event.",
                path=f"workflow_task_turn_inputs.{index}",
            ))
            return
        previous_input = history

    forms = _open_turn_forms(open_turn) if isinstance(open_turn, dict) else [None]
    try:
        digests = [
            _sha256(_canonical_json_value(_canonicalize_value([turns, inputs, *([form] if form is not None else [])])))
            for form in forms
        ]
    except (TypeError, ValueError):
        return  # The integrity check reports invalid canonical JSON.
    dedupe_key = _string_or_none(bundle.get("dedupe_key"))
    if dedupe_key is None or not any(dedupe_key.endswith(f":turns:{digest}") for digest in digests):
        findings.append(_finding(
            "bundle.turn_dedupe_key_mismatch", SEVERITY_ERROR,
            "The dedupe key must bind the recorded turns and input applications.", path="dedupe_key",
        ))


def _valid_open_turn(open_turn: Any, ordinal: int) -> bool:
    if not isinstance(open_turn, Mapping) or _int_or_none(open_turn.get("turn_sequence")) != ordinal:
        return False
    states = open_turn.get("staged_patch_states")
    return bool(_string_or_none(open_turn.get("workflow_task_id"))) and isinstance(states, dict) and all(
        isinstance(change_id, str) and bool(change_id)
        and change_id == change_id.strip(" \t\n\r\v\0")
        and state in ("unready", "inactive", "active")
        for change_id, state in states.items()
    )


def _check_commands(bundle: Mapping[str, Any], findings: list[dict[str, Any]]) -> None:
    commands = bundle.get("commands")
    if not isinstance(commands, list):
        return

    raw_events = bundle.get("history_events")
    events: list[Any] = raw_events if isinstance(raw_events, list) else []
    event_command_ids: set[str] = set()
    for event in events:
        if isinstance(event, Mapping):
            event_command_id = _string_or_none(event.get("workflow_command_id"))
            if event_command_id is not None:
                event_command_ids.add(event_command_id)

    for index, command in enumerate(commands):
        if not isinstance(command, Mapping):
            continue

        command_id = _string_or_none(command.get("id"))
        if command_id is None:
            findings.append(
                _finding(
                    "commands.id_missing",
                    SEVERITY_ERROR,
                    f"commands[{index}].id must be a non-empty string.",
                    {"index": index},
                )
            )
            continue

        applied = _string_or_none(command.get("applied_at"))
        rejected = _string_or_none(command.get("rejected_at"))
        status = _string_or_none(command.get("status"))
        outcome = _string_or_none(command.get("outcome"))
        settled = (
            status in {"applied", "rejected"}
            or outcome in {"applied", "rejected"}
            or applied is not None
            or rejected is not None
        )

        if settled and command_id not in event_command_ids:
            findings.append(
                _finding(
                    "commands.history_event_missing",
                    SEVERITY_WARNING,
                    (
                        f"commands[{index}] (id={command_id}, status={status or 'unknown'}) was settled "
                        "but no history event references it."
                    ),
                    {
                        "index": index,
                        "command_id": command_id,
                        "command_status": status,
                        "command_outcome": outcome,
                    },
                )
            )


def _check_payload_manifest(bundle: Mapping[str, Any], findings: list[dict[str, Any]]) -> None:
    manifest = bundle.get("payload_manifest")
    if not isinstance(manifest, Mapping):
        return

    entries = manifest.get("entries")
    if not isinstance(entries, list):
        return

    for index, entry in enumerate(entries):
        if not isinstance(entry, Mapping):
            continue

        path = _string_or_none(entry.get("path")) or f"entries[{index}]"
        if not _string_or_none(entry.get("codec")):
            findings.append(
                _finding(
                    "payload_manifest.codec_missing",
                    SEVERITY_ERROR,
                    f"payload_manifest entry [{path}] does not declare a codec.",
                    {"path": path},
                )
            )

        available = bool(entry.get("available"))
        redacted = bool(entry.get("redacted"))
        diagnostic = _string_or_none(entry.get("diagnostic"))

        if available and not redacted and diagnostic == "payload_missing":
            findings.append(
                _finding(
                    "payload_manifest.payload_missing",
                    SEVERITY_ERROR,
                    (
                        f"payload_manifest entry [{path}] is marked available but flagged "
                        "as payload_missing — bundle decode will be lossy."
                    ),
                    {"path": path},
                )
            )

        # The same condition as the PHP and native verifiers: an available,
        # unredacted Avro entry needs inline framing unless its diagnostic
        # marks it as an external storage reference, which names an object
        # outside the bundle.
        if (
            entry.get("codec") == "avro"
            and available
            and not redacted
            and diagnostic != "external_storage_reference"
        ):
            if not _string_or_none(entry.get("avro_framing")):
                findings.append(
                    _finding(
                        "payload_manifest.avro_framing_missing",
                        SEVERITY_WARNING,
                        f"payload_manifest entry [{path}] is codec=avro but missing avro_framing metadata.",
                        {"path": path},
                    )
                )

            declared = _string_or_none(entry.get("writer_schema_fingerprint"))
            writer = _string_or_none(entry.get("writer_schema"))
            if declared is not None and writer is not None:
                expected = (
                    "crc64-avro:" + _avro.VALUE_SCHEMA_FINGERPRINT_HEX
                    if writer == _avro.VALUE_SCHEMA_JSON
                    else None
                )
                if declared != expected:
                    findings.append(
                        _finding(
                            "payload_manifest.writer_schema_fingerprint_mismatch",
                            SEVERITY_ERROR,
                            (
                                f"payload_manifest entry [{path}] writer_schema_fingerprint does "
                                "not match the embedded writer_schema."
                            ),
                            {"path": path, "declared": declared, "expected": expected},
                        )
                    )


def _check_redaction(bundle: Mapping[str, Any], findings: list[dict[str, Any]]) -> None:
    redaction = bundle.get("redaction")
    if not isinstance(redaction, Mapping):
        return

    if redaction.get("applied") is True and not redaction.get("paths"):
        findings.append(
            _finding(
                "redaction.empty_paths",
                SEVERITY_INFO,
                "redaction.applied=true but redaction.paths is empty — operators cannot tell what was redacted.",
            )
        )


def _check_integrity(
    bundle: Mapping[str, Any],
    signing_key: str | None,
    findings: list[dict[str, Any]],
) -> dict[str, Any]:
    integrity = bundle.get("integrity")
    if not isinstance(integrity, Mapping):
        findings.append(
            _finding("integrity.missing", SEVERITY_ERROR, "Bundle is missing the [integrity] block.")
        )
        return _integrity_report_for(None, None, None, None, None)

    canonicalization = _string_or_none(integrity.get("canonicalization"))
    checksum_algorithm = _string_or_none(integrity.get("checksum_algorithm"))
    checksum = _string_or_none(integrity.get("checksum"))
    signature_algorithm = _string_or_none(integrity.get("signature_algorithm"))
    signature = _string_or_none(integrity.get("signature"))
    key_id = _string_or_none(integrity.get("key_id"))

    if canonicalization not in SUPPORTED_CANONICALIZATIONS:
        findings.append(
            _finding(
                "integrity.canonicalization_unsupported",
                SEVERITY_ERROR,
                (
                    f"integrity.canonicalization=[{canonicalization}] is not supported by this verifier "
                    f"(supported: {sorted(SUPPORTED_CANONICALIZATIONS)})."
                ),
                {"canonicalization": canonicalization},
            )
        )
        return _integrity_report_for(
            canonicalization,
            checksum_algorithm,
            checksum,
            signature_algorithm,
            key_id,
            present=True,
            signature_present=signature is not None,
            signing_key_provided=bool(signing_key),
        )

    if checksum_algorithm not in SUPPORTED_CHECKSUM_ALGORITHMS:
        findings.append(
            _finding(
                "integrity.checksum_algorithm_unsupported",
                SEVERITY_ERROR,
                (
                    f"integrity.checksum_algorithm=[{checksum_algorithm}] is not supported "
                    f"(supported: {sorted(SUPPORTED_CHECKSUM_ALGORITHMS)})."
                ),
                {"checksum_algorithm": checksum_algorithm},
            )
        )
        return _integrity_report_for(
            canonicalization,
            checksum_algorithm,
            checksum,
            signature_algorithm,
            key_id,
            present=True,
            signature_present=signature is not None,
            signing_key_provided=bool(signing_key),
        )

    if checksum is None:
        findings.append(
            _finding("integrity.checksum_missing", SEVERITY_ERROR, "Bundle integrity.checksum is missing.")
        )

    try:
        forms = _canonical_forms(bundle)
    except (TypeError, ValueError) as exc:
        findings.append(
            _finding(
                "integrity.canonicalization_failed",
                SEVERITY_ERROR,
                f"Bundle could not be canonicalized: {exc}",
            )
        )
        return _integrity_report_for(
            canonicalization,
            checksum_algorithm,
            checksum,
            signature_algorithm,
            key_id,
            present=True,
            signature_present=signature is not None,
            signing_key_provided=bool(signing_key),
        )

    checksum_ok: bool | None = None
    recomputed_checksum: str | None = None
    canonical_json = forms[0]
    if checksum_algorithm == "sha256" and checksum is not None:
        canonical_json = next((form for form in forms if hmac.compare_digest(_sha256(form), checksum)), forms[0])
        recomputed_checksum = _sha256(canonical_json)
        checksum_ok = hmac.compare_digest(recomputed_checksum, checksum)
        if not checksum_ok:
            findings.append(
                _finding(
                    "integrity.checksum_mismatch",
                    SEVERITY_ERROR,
                    (
                        f"integrity.checksum=[{checksum}] does not match recomputed sha256=[{recomputed_checksum}]. "
                        "Bundle has been tampered with or canonicalization disagrees."
                    ),
                    {"expected": recomputed_checksum, "observed": checksum},
                )
            )

    signature_ok: bool | None = None
    if signature_algorithm is None and signature is None:
        return _integrity_report_for(
            canonicalization,
            checksum_algorithm,
            checksum,
            signature_algorithm,
            key_id,
            present=True,
            recomputed_checksum=recomputed_checksum,
            checksum_matches=checksum_ok,
            signature_present=False,
            signature_verified=None,
            signing_key_provided=bool(signing_key),
        )

    if signature_algorithm not in SUPPORTED_SIGNATURE_ALGORITHMS:
        findings.append(
            _finding(
                "integrity.signature_algorithm_unsupported",
                SEVERITY_ERROR,
                (
                    f"integrity.signature_algorithm=[{signature_algorithm}] is not supported "
                    f"(supported: {sorted(SUPPORTED_SIGNATURE_ALGORITHMS)})."
                ),
                {"signature_algorithm": signature_algorithm},
            )
        )
    elif signature is None:
        findings.append(
            _finding(
                "integrity.signature_missing",
                SEVERITY_ERROR,
                "Bundle declares a signature_algorithm but does not include a signature.",
            )
        )
    elif not signing_key:
        findings.append(
            _finding(
                "integrity.signature_key_unavailable",
                SEVERITY_WARNING,
                "Bundle is signed but the verifier was not given a signing key — signature was not validated.",
                {"key_id": key_id},
            )
        )
    else:
        expected = hmac.new(
            signing_key.encode("utf-8"),
            canonical_json.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        signature_ok = hmac.compare_digest(expected, signature)
        if not signature_ok:
            findings.append(
                _finding(
                    "integrity.signature_mismatch",
                    SEVERITY_ERROR,
                    (
                        "integrity.signature does not match HMAC-SHA256 of the canonical bundle "
                        f"under the provided key (key_id={key_id or 'unknown'})."
                    ),
                    {"key_id": key_id},
                )
            )

    return _integrity_report_for(
        canonicalization,
        checksum_algorithm,
        checksum,
        signature_algorithm,
        key_id,
        present=True,
        recomputed_checksum=recomputed_checksum,
        checksum_matches=checksum_ok,
        signature_present=signature is not None,
        signature_verified=signature_ok,
        signing_key_provided=bool(signing_key),
    )


def _canonicalize(bundle: Mapping[str, Any]) -> str:
    return _canonical_json_value(_canonicalize_value({k: v for k, v in bundle.items() if k != "integrity"}))


def _canonical_forms(bundle: Mapping[str, Any]) -> list[str]:
    """The canonical JSON that the bundle's hashes may cover, the one that the file says first."""
    open_turn = bundle.get("workflow_task_open_turn")
    if _int_or_none(bundle.get("schema_version")) != TRACKED_BUNDLE_SCHEMA_VERSION or not isinstance(open_turn, dict):
        return [_canonicalize(bundle)]
    return [_canonicalize({**bundle, "workflow_task_open_turn": form}) for form in _open_turn_forms(open_turn)]


def _open_turn_forms(open_turn: dict[str, Any]) -> list[dict[str, Any]]:
    """The open turn as the file says it, then as a Server up to 3.76 hashed it.

    That Server hashed the map of patch states as a PHP array, whose empty or
    consecutively numbered form is a JSON list.
    """
    states = open_turn.get("staged_patch_states")
    if isinstance(states, dict) and all(isinstance(key, str) for key in states):
        indexes = [str(index) for index in range(len(states))]
        if sorted(states) == sorted(indexes):
            return [open_turn, {**open_turn, "staged_patch_states": [states[key] for key in indexes]}]
    return [open_turn]


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _canonical_json_value(value: Any) -> str:
    """Encode the existing PHP json-recursive-ksort-v1 byte representation."""
    if isinstance(value, dict):
        if not all(isinstance(key, str) for key in value):
            raise TypeError("History bundle JSON object keys must be strings")
        return "{" + ",".join(_canonical_json_string(key) + ":" + _canonical_json_value(item)
                              for key, item in value.items()) + "}"
    if isinstance(value, list):
        return "[" + ",".join(_canonical_json_value(item) for item in value) + "]"
    if isinstance(value, str):
        return _canonical_json_string(value)
    if isinstance(value, float):
        return _canonical_json_float(value)
    return json.dumps(value, separators=(",", ":"), allow_nan=False)


def _canonical_json_string(value: str) -> str:
    # PHP escapes non-ASCII characters as UTF-16 code units while leaving
    # ASCII DEL unescaped. Start with standard JSON quoting, then escape only
    # its non-ASCII characters. Invalid surrogate strings fail encoding.
    encoded = json.dumps(value, ensure_ascii=False)
    if encoded.isascii():
        return encoded
    return "".join(character if ord(character) < 128 else _json_utf16_escape(character) for character in encoded)


def _json_utf16_escape(character: str) -> str:
    units = character.encode("utf-16-be").hex()
    return "".join("\\u" + units[offset:offset + 4] for offset in range(0, len(units), 4))


def _canonical_json_float(value: float) -> str:
    if not math.isfinite(value):
        raise ValueError("History bundle JSON numbers must be finite")
    text = float.__repr__(value)
    mantissa, separator, exponent_text = text.partition("e")
    if not separator:
        return text
    exponent = int(exponent_text)
    # PHP uses fixed notation through exponent 16 and preserves a decimal
    # fraction for floats. Both runtimes otherwise use shortest-roundtrip
    # digits, but PHP omits exponent leading zeros and writes 1.0e rather than 1e.
    if -4 <= exponent < 17:
        fixed = format(Decimal(text), "f")
        return fixed if "." in fixed else fixed + ".0"
    if "." not in mantissa:
        mantissa += ".0"
    return f"{mantissa}e{exponent:+d}"


def _canonicalize_value(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _canonicalize_value(value[key]) for key in sorted(value)}
    if isinstance(value, list):
        return [_canonicalize_value(item) for item in value]
    return value


def _finalize(
    findings: list[dict[str, Any]],
    bundle_summary: Mapping[str, Any],
    integrity_report: Mapping[str, Any],
) -> dict[str, Any]:
    summary: dict[str, Any] = {
        "findings": len(findings),
        "errors": 0,
        "warnings": 0,
        "info": 0,
        "findings_by_rule": {},
    }
    for finding in findings:
        rule = str(finding.get("rule", "unknown"))
        summary["findings_by_rule"][rule] = summary["findings_by_rule"].get(rule, 0) + 1

        severity = finding.get("severity", SEVERITY_INFO)
        if severity == SEVERITY_ERROR:
            summary["errors"] += 1
        elif severity == SEVERITY_WARNING:
            summary["warnings"] += 1
        else:
            summary["info"] += 1

    if summary["errors"] > 0:
        status = STATUS_FAILED
    elif summary["warnings"] > 0:
        status = STATUS_WARNING
    else:
        status = STATUS_OK

    return {
        "schema": REPORT_SCHEMA,
        "schema_version": REPORT_SCHEMA_VERSION,
        "status": status,
        "bundle": dict(bundle_summary),
        "integrity": dict(integrity_report),
        "findings": list(findings),
        "summary": summary,
    }


def _finding(
    rule: str,
    severity: str,
    message: str,
    context: Mapping[str, Any] | None = None,
    path: str | None = None,
) -> dict[str, Any]:
    if path is None and context is not None:
        context_path = context.get("path")
        if isinstance(context_path, str) and context_path:
            path = context_path

    finding: dict[str, Any] = {
        "rule": rule,
        "severity": severity,
        "message": message,
        "path": path,
    }
    if context:
        finding["context"] = dict(context)
    return finding


def _integrity_report_for(
    canonicalization: str | None,
    checksum_algorithm: str | None,
    checksum: str | None,
    signature_algorithm: str | None,
    key_id: str | None,
    *,
    present: bool = False,
    recomputed_checksum: str | None = None,
    checksum_matches: bool | None = None,
    signature_present: bool = False,
    signature_verified: bool | None = None,
    signing_key_provided: bool = False,
) -> dict[str, Any]:
    return {
        "present": present,
        "canonicalization": canonicalization,
        "checksum_algorithm": checksum_algorithm,
        "expected_checksum": checksum,
        "recomputed_checksum": recomputed_checksum,
        "checksum_matches": checksum_matches,
        "signature_algorithm": signature_algorithm,
        "signature_present": signature_present,
        "signature_verified": signature_verified,
        "key_id": key_id,
        "checksum": checksum,
        "checksum_ok": checksum_matches,
        "signature_ok": signature_verified,
        "signing_key_provided": signing_key_provided,
    }


def _empty_bundle_summary() -> dict[str, Any]:
    return {
        "schema": None,
        "schema_version": None,
        "instance_id": None,
        "run_id": None,
        "workflow_instance_id": None,
        "workflow_run_id": None,
        "history_event_count": 0,
    }


def _string_or_none(value: Any) -> str | None:
    if isinstance(value, str) and value:
        return value
    return None


def _int_or_none(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    return None


def _cli(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m durable_workflow.history_bundle_verify",
        description=(
            "Verify a durable-workflow.v2.history-export bundle and emit "
            "the durable-workflow.v2.history-bundle-verification report."
        ),
    )
    parser.add_argument("bundle", help="Path to a history-export JSON bundle.")
    parser.add_argument("--signing-key", help="HMAC signing key for signature verification.")
    parser.add_argument("--output", help="Write the report to a file instead of stdout.")
    parser.add_argument(
        "--strict-warnings",
        action="store_true",
        help="Treat warning verdicts as a failing exit.",
    )
    args = parser.parse_args(argv)

    payload = Path(args.bundle).read_text(encoding="utf-8")
    report = verify_bundle_json(payload, args.signing_key)
    text = json.dumps(report, indent=2, sort_keys=True)

    if args.output:
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        Path(args.output).write_text(text + "\n", encoding="utf-8")
    else:
        print(text)

    if report["status"] == STATUS_FAILED:
        return 1
    if report["status"] == STATUS_WARNING and args.strict_warnings:
        return 1
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    return _cli(argv)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())


__all__ = [
    "REPORT_SCHEMA",
    "REPORT_SCHEMA_VERSION",
    "BUNDLE_SCHEMA",
    "BUNDLE_SCHEMA_VERSION",
    "SUPPORTED_BUNDLE_SCHEMA_VERSIONS",
    "STATUS_OK",
    "STATUS_WARNING",
    "STATUS_FAILED",
    "SEVERITY_INFO",
    "SEVERITY_WARNING",
    "SEVERITY_ERROR",
    "verify_bundle",
    "verify_bundle_json",
    "main",
]
