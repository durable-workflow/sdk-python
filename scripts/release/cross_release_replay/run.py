#!/usr/bin/env python3
"""Record and compare a pair of exact Python SDK installs on disposable Native.

Each SDK lives in its own virtual environment. ``--first`` is the older
release and ``--second`` the newer one. For each direction the producer
records every case, the peer replays those exports offline, the producer
stops at the persisted checkpoint and a fresh peer worker process continues
the same runs. The reorder control then runs offline and on a replacement
worker. Any changed decision, missing history or wrong diagnostic fails.

This script uses only the standard library: SDK code runs in ``fixture.py``
under each environment's interpreter.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import secrets
import selectors
import subprocess
import tempfile
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from typing import Any
from urllib.request import urlopen
from uuid import uuid4

HERE = Path(__file__).resolve().parent
FIXTURE = HERE / "fixture.py"
NATIVE = "ghcr.io/durable-workflow/server@sha256:"
REORDER = "reorder-after-restart"
CONTROL_RESULT_PREFIX = "control "
# Pre-checkpoint inputs that a case waits for before its checkpoint.
FAMILY_TRIGGER: dict[str, tuple[str, str, str, list[Any]]] = {
    "signal-wait": ("approval", "signal", "approve", ["Grace"]),
    "update-wait": ("until-update", "update", "record", ["update-result"]),
}
ACTIVITY_OPTIONS = (
    "queue", "retry_policy", "start_to_close_timeout", "schedule_to_start_timeout",
    "schedule_to_close_timeout", "heartbeat_timeout", "cancellation_policy",
)
CHILD_OPTIONS = (
    "queue", "retry_policy", "parent_close_policy", "cancellation_policy", "execution_timeout_seconds",
    "run_timeout_seconds",
)
CONDITION_OPTIONS = ("timeout_seconds", "condition_wait_occurrence_id")
MARKER_OPTIONS = ("min_supported", "max_supported")
# Generated metadata is never copied into a record. The canonical record
# selects authored fields only, so none of the contract's normalized fields
# (identities and timestamps) can reach a comparison.
_WORKER_TIMEOUT = 30


class GateFailure(RuntimeError):
    """The release pair changed a decision or lost evidence."""


def write_json(path: Path, value: Any) -> None:
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")


def docker(*args: str, check: bool = True) -> str:
    return subprocess.run(
        ["docker", *args], text=True, capture_output=True, check=check, timeout=60,
    ).stdout.strip()


@contextmanager
def native(image: str, name: str) -> Iterator[dict[str, str]]:
    """Start one disposable Native server on loopback and remove it by exact name."""
    if not re.fullmatch(re.escape(NATIVE) + "[a-f0-9]{64}", image):
        raise ValueError("expected an immutable published Native image index")
    if not re.fullmatch(r"[a-z\d][a-z\d-]{2,62}", name):
        raise ValueError("unsafe container name")
    with tempfile.TemporaryDirectory(prefix=name + "-") as directory:
        token_file = Path(directory) / "token"
        token_file.write_text("fixture-" + secrets.token_hex(24))
        token_file.chmod(0o600)
        user = f"{os.getuid()}:{os.getgid()}"
        try:
            docker(
                "run", "-d", "--rm", "--init", "--name", name, "--user", user,
                "--cpus", "1.5", "--memory", "1g", "--pids-limit", "256",
                "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                "-p", "127.0.0.1::8080",
                "--tmpfs", f"/fixture:rw,size=100m,uid={os.getuid()},gid={os.getgid()},mode=0700",
                "--mount", f"type=bind,src={token_file},dst=/fixture-token,readonly",
                "-e", "DB_CONNECTION=sqlite", "-e", "DB_DATABASE=/fixture/server.sqlite",
                "--entrypoint", "/bin/sh", image, "-ec",
                'DW_AUTH_TOKEN=$(cat /fixture-token); export DW_AUTH_TOKEN; '
                'exec /usr/local/bin/durable-workflow-server',
            )
            address = docker("port", name, "8080/tcp").splitlines()[0]
            if not re.fullmatch(r"127\.0\.0\.1:[0-9]+", address):
                raise RuntimeError("Native must be published to an isolated loopback port")
            endpoint = f"http://{address}"
            deadline = time.monotonic() + 60
            while True:
                try:
                    with urlopen(endpoint + "/api/ready", timeout=2):
                        break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise RuntimeError("disposable Native failed to become ready") from None
                    time.sleep(0.25)
            yield {"endpoint": endpoint, "token_file": str(token_file)}
        finally:
            docker("rm", "-f", name, check=False)
            deadline = time.monotonic() + 20
            while docker("ps", "-aq", "--filter", f"name=^{name}$", check=False):
                if time.monotonic() >= deadline:
                    raise RuntimeError("disposable Native container was not removed")
                time.sleep(0.25)


class Sdk:
    """One exact SDK install, driven through its fixture process."""

    def __init__(self, python: Path, label: str, fixture_version: int) -> None:
        if type(fixture_version) is not int or fixture_version not in (1, 2):
            raise GateFailure("unsupported fixture version")
        self.python = python
        self.label = label
        self.fixture_version = fixture_version
        self.version = self.call(None, "version")["sdk_version"]

    def argv(self, *args: str) -> list[str]:
        version = "1" if self.fixture_version == 1 else "2"
        return [str(self.python), "-I", str(FIXTURE), "--fixture-version", version, *args]

    def call(self, server: dict[str, str] | None, command: str, *args: str) -> Any:
        connection = ["--endpoint", server["endpoint"], "--token-file", server["token_file"]] if server else []
        response = subprocess.run(
            self.argv(command, *connection, *args), text=True, capture_output=True, timeout=120,
        )
        if response.returncode:
            message = response.stderr.strip()[-4000:]
            if server:
                message = message.replace(Path(server["token_file"]).read_text(), "[redacted]")
            raise RuntimeError(f"{self.label} fixture {command} returned {response.returncode}: {message}")
        return json.loads(response.stdout)

    @contextmanager
    def worker(self, server: dict[str, str], control: Path | None = None) -> Iterator[tuple[str, Any]]:
        worker_id = f"{self.label}-{uuid4().hex[:12]}"
        args = self.argv("worker", "--endpoint", server["endpoint"], "--token-file", server["token_file"],
                         "--worker-id", worker_id)
        if control is not None:
            args += ["--control", str(control)]
        with tempfile.TemporaryFile() as errors, subprocess.Popen(
            args, stdout=subprocess.PIPE, stderr=errors,
        ) as process:
            try:
                line = read_line(process.stdout, _WORKER_TIMEOUT)
                if not line.startswith(b"registered "):
                    errors.seek(0)
                    raise RuntimeError(f"{worker_id} did not register: {errors.read()[-4000:]!r}")
                registered = json.loads(line.removeprefix(b"registered "))
                if registered["sdk_version"] != self.version:
                    raise RuntimeError(f"{worker_id} imported a different SDK version")
                yield worker_id, process.stdout
                if process.poll() is not None:
                    raise RuntimeError(f"{worker_id} exited before the handoff")
            finally:
                if process.poll() is None:
                    process.terminate()
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def read_line(stream: Any, timeout: float) -> bytes:
    with selectors.DefaultSelector() as ready:
        ready.register(stream, selectors.EVENT_READ)
        if not ready.select(timeout=timeout):
            raise RuntimeError("fixture worker did not return its expected observation")
        return bytes(stream.readline())


# History ----------------------------------------------------------------------


def event_type(event: dict[str, Any]) -> str:
    return str(event.get("event_type") or event.get("type"))


def events_of(export: dict[str, Any]) -> list[dict[str, Any]]:
    events = export.get("history_events")
    if not isinstance(events, list) or not events:
        raise GateFailure("history export has no events")
    if [event["sequence"] for event in events] != list(range(1, len(events) + 1)):
        raise GateFailure("history export is not a contiguous event sequence")
    return events


def is_wait(event: dict[str, Any], key: str) -> bool:
    return event_type(event) == "ConditionWaitOpened" and event["payload"].get("condition_key") == key


def export_run(sdk: Sdk, server: dict[str, str], run: dict[str, str]) -> dict[str, Any]:
    export = sdk.call(server, "export", run["workflow_id"], run["run_id"])
    selected = export.get("workflow") or {}
    if selected.get("run_id") not in (None, run["run_id"]):
        raise GateFailure("history export changed the run identity")
    return export


def wait_export(
    sdk: Sdk, server: dict[str, str], run: dict[str, str], ready: Callable[[list[dict[str, Any]]], bool],
    what: str,
) -> dict[str, Any]:
    deadline = time.monotonic() + 60
    kinds: list[str] = []
    while time.monotonic() < deadline:
        export = export_run(sdk, server, run)
        events = events_of(export)
        if ready(events):
            return export
        kinds = [event_type(event) for event in events]
        if "WorkflowFailed" in kinds:
            raise GateFailure(f"{run['workflow_id']} failed before {what}")
        time.sleep(0.25)
    raise GateFailure(f"{run['workflow_id']} timed out waiting for {what}: {kinds}")


def prepare(sdk: Sdk, server: dict[str, str], case: str) -> tuple[dict[str, str], dict[str, Any]]:
    """Start ``case`` and drive it to its persisted checkpoint."""
    run = sdk.call(server, "start", case, f"{case}-{uuid4().hex[:10]}")
    if case in FAMILY_TRIGGER:
        key, command, name, arguments = FAMILY_TRIGGER[case]
        wait_export(sdk, server, run, lambda events: any(is_wait(event, key) for event in events), key)
        sdk.call(server, command, run["workflow_id"], run["run_id"], name, json.dumps(arguments))
        if command == "update" and sdk.fixture_version == 1:
            # Reproduce the original workload on the original Native release.
            sdk.call(server, "signal", run["workflow_id"], run["run_id"], "drive")
    prefix = wait_export(
        sdk, server, run, lambda events: any(is_wait(event, "resume") for event in events), "the checkpoint",
    )
    if case == "update-wait" and sdk.fixture_version == 2:
        events = events_of(prefix)
        completed = [e["sequence"] for e in events if event_type(e) == "UpdateCompleted"]
        satisfied = [e["sequence"] for e in events if event_type(e) == "ConditionWaitSatisfied"]
        if (len(completed) != 1 or len(satisfied) != 1 or completed[0] >= satisfied[0]
                or any(event_type(e) == "SignalReceived" for e in events)):
            raise GateFailure("the committed update must satisfy the first condition before any signal")
    return run, prefix


def finish(sdk: Sdk, server: dict[str, str], run: dict[str, str]) -> dict[str, Any]:
    sdk.call(server, "signal", run["workflow_id"], run["run_id"], "resume")
    return wait_export(
        sdk, server, run, lambda events: any(event_type(event) == "WorkflowCompleted" for event in events),
        "completion",
    )


# Canonical decision records ---------------------------------------------------


def pick(source: dict[str, Any], names: tuple[str, ...]) -> dict[str, Any]:
    return {name: source[name] for name in names if source.get(name) is not None}


def payload(value: Any) -> dict[str, str]:
    if not isinstance(value, dict) or value.get("codec") != "avro" or not isinstance(value.get("blob"), str):
        raise GateFailure(f"expected a canonical Avro payload, got {value!r}")
    return {"codec": "avro", "blob": value["blob"]}


def history_command(event: dict[str, Any], children: dict[str, dict[str, Any]]) -> dict[str, Any] | None:
    """Map one persisted event to the worker command that authored it."""
    kind = event_type(event)
    body = event["payload"]
    sequence = body.get("sequence")
    if kind == "ActivityScheduled":
        activity = body["activity"]
        command, authored = "schedule_activity", {
            "activity_type": body["activity_type"], "arguments": payload(activity["arguments"]),
            "options": pick(activity, ACTIVITY_OPTIONS),
        }
    elif kind == "TimerScheduled" and body.get("timer_kind") in (None, "timer"):
        command, authored = "start_timer", {"delay_seconds": body["delay_seconds"]}
    elif kind == "ConditionWaitOpened":
        command, authored = "open_condition_wait", {
            "name": body["condition_key"], "predicate": body["condition_definition_fingerprint"],
            "options": pick(body, CONDITION_OPTIONS),
        }
    elif kind == "VersionMarkerRecorded":
        command, authored = "record_version_marker", {
            "marker_id": body["change_id"], "version": body["version"], "options": pick(body, MARKER_OPTIONS),
        }
    elif kind == "ChildWorkflowScheduled":
        child = children[body["child_workflow_run_id"]]
        command, authored = "start_child_workflow", {
            "workflow_type": body["child_workflow_type"], "arguments": child["arguments"],
            "options": child["options"],
        }
    elif kind == "SideEffectRecorded":
        command, authored = "record_side_effect", {"result": payload(body["result"])}
    elif kind == "UpdateCompleted" and body.get("result") is not None:
        command, authored = "complete_update", {"name": body["update_name"], "result": payload(body["result"])}
    elif kind == "WorkflowCompleted":
        command, authored, sequence = "complete_workflow", {"result": payload(body["output"])}, None
    elif kind == "WorkflowFailed":
        failure_type = body.get("exception_type") or body.get("exception_class")
        command, authored, sequence = "fail_workflow", {"failure_type": failure_type}, None
    else:
        return None
    return {"sequence": sequence, "command_type": command, "authored": authored}


def child_identity(sdk: Sdk, server: dict[str, str], body: dict[str, Any]) -> dict[str, Any]:
    """Read the authored child input and queue from the child run's own export."""
    child = sdk.call(server, "export", body["child_workflow_instance_id"], body["child_workflow_run_id"])
    payloads = child.get("payloads") or {}
    arguments = payloads.get("arguments") or {}
    if payloads.get("codec") != "avro" or arguments.get("available") is not True:
        raise GateFailure("child workflow export has no available Avro arguments")
    options = {"queue": (child.get("workflow") or {}).get("queue"), **pick(body, CHILD_OPTIONS)}
    return {
        "arguments": payload({"codec": "avro", "blob": arguments.get("data")}),
        "options": {name: value for name, value in options.items() if value is not None},
    }


def decision_boundary(event: dict[str, Any], boundaries: dict[str, int]) -> int:
    """The last history event a command's workflow task could have read."""
    body = event["payload"]
    task = body.get("task") if isinstance(body.get("task"), dict) else {}
    sequence = int(event["sequence"])
    if task.get("type") == "workflow" and task.get("id"):
        return boundaries.setdefault(str(task["id"]), sequence - 1)
    return sequence - 1


def remember_child(
    event: dict[str, Any], children: dict[str, dict[str, Any]], sdk: Sdk | None, server: dict[str, str] | None,
) -> None:
    body = event["payload"]
    if event_type(event) != "ChildWorkflowScheduled" or body["child_workflow_run_id"] in children:
        return
    if sdk is None or server is None:
        raise GateFailure("child workflow identity is unavailable offline")
    children[body["child_workflow_run_id"]] = child_identity(sdk, server, body)


def decision_record(export: dict[str, Any], sdk: Sdk | None = None, server: dict[str, str] | None = None,
                    children: dict[str, dict[str, Any]] | None = None) -> dict[str, Any]:
    """Build the contract's canonical record from one completed export.

    A decision is the set of commands one workflow task persisted. Its
    ``history_sequence`` is the last event before the task's first event,
    which is the last history event that decision could have read.
    """
    children = {} if children is None else children
    boundaries: dict[str, int] = {}
    decisions: dict[int, list[dict[str, Any]]] = {}
    events = events_of(export)
    for event in events:
        boundary = decision_boundary(event, boundaries)
        remember_child(event, children, sdk, server)
        command = history_command(event, children)
        if command is not None:
            decisions.setdefault(boundary, []).append(command)
    checkpoint = next((event["sequence"] for event in events if is_wait(event, "resume")), None)
    completed = [event for event in events if event_type(event) == "WorkflowCompleted"]
    if checkpoint is None or not completed or not any(boundary >= checkpoint for boundary in decisions):
        raise GateFailure("the recorded run needs a persisted checkpoint, later decisions and a terminal result")
    return {
        "checkpoint_history_sequence": checkpoint,
        "decisions": [
            {"index": index, "history_sequence": boundary, "commands": commands}
            for index, (boundary, commands) in enumerate(sorted(decisions.items()), start=1)
        ],
        "terminal": {"status": "completed", "result": payload(completed[-1]["payload"]["output"])},
    }


def wire_command(wire: dict[str, Any], sequence: int | None) -> dict[str, Any]:
    """Map one worker-protocol command from offline replay to the canonical record."""
    kind = wire["type"]
    if kind == "schedule_activity":
        authored = {
            "activity_type": wire["activity_type"], "arguments": payload(wire["arguments"]),
            "options": pick(wire, ACTIVITY_OPTIONS),
        }
    elif kind == "start_timer":
        authored = {"delay_seconds": wire["delay_seconds"]}
    elif kind == "open_condition_wait":
        options = pick(wire, ("condition_wait_occurrence_id",))
        if wire.get("timeout_seconds") is not None:
            options["timeout_seconds"] = wire["timeout_seconds"]
        authored = {
            "name": wire["condition_key"], "predicate": wire["condition_definition_fingerprint"],
            "options": options,
        }
    elif kind == "record_version_marker":
        authored = {"marker_id": wire["change_id"], "version": wire["version"], "options": pick(wire, MARKER_OPTIONS)}
    elif kind == "start_child_workflow":
        authored = {
            "workflow_type": wire["workflow_type"], "arguments": payload(wire["arguments"]),
            "options": pick(wire, CHILD_OPTIONS),
        }
    elif kind == "record_side_effect":
        authored = {"result": payload(wire["result"])}
    elif kind == "complete_workflow":
        return {"sequence": None, "command_type": kind, "authored": {"result": payload(wire["result"])}}
    elif kind == "fail_workflow":
        return {"sequence": None, "command_type": kind, "authored": {
            "failure_type": wire.get("exception_type") or wire.get("exception_class"),
        }}
    else:
        raise GateFailure(f"offline replay authored an unsupported command {kind}")
    return {"sequence": sequence, "command_type": kind, "authored": authored}


def offline_decisions(events: list[dict[str, Any]], boundary: int, wires: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Number replayed commands as the worker would: after the last recorded sequence."""
    recorded = [
        event["payload"]["sequence"] for event in events
        if event["sequence"] <= boundary and isinstance(event["payload"].get("sequence"), int)
    ]
    next_sequence = max(recorded, default=0) + 1
    commands = []
    for wire in wires:
        terminal = wire["type"] in ("complete_workflow", "fail_workflow", "continue_as_new")
        commands.append(wire_command(wire, None if terminal else next_sequence))
        if not terminal:
            next_sequence += 1
    return commands


def after_checkpoint(record: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        decision for decision in record["decisions"]
        if decision["history_sequence"] >= record["checkpoint_history_sequence"]
    ]


def assert_offline(sdk: Sdk, case: str, history: Path, record: dict[str, Any]) -> None:
    """Replay a complete export offline and compare every post-checkpoint decision."""
    events = events_of(json.loads(history.read_text()))
    expected = after_checkpoint(record)
    boundaries = [decision["history_sequence"] for decision in expected]
    report = sdk.call(None, "replay", case, str(history), json.dumps(boundaries))
    if "failure" in report:
        raise GateFailure(f"{sdk.label} offline replay of {history.name} refused: {report['failure']}")
    for decision in expected:
        wires = report["decisions"][str(decision["history_sequence"])]
        observed = offline_decisions(events, decision["history_sequence"], wires)
        if observed != decision["commands"]:
            raise GateFailure(
                f"{sdk.label} offline replay of {history.name} changed decision {decision['index']}: "
                f"expected {decision['commands']}, replayed {observed}"
            )
    last = expected[-1]["commands"][-1]
    if last["command_type"] != "complete_workflow" or last["authored"]["result"] != record["terminal"]["result"]:
        raise GateFailure(f"{sdk.label} offline replay of {history.name} changed the terminal result")


# Reorder-after-restart control ------------------------------------------------


def reorder_control(prefix: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any], Any]:
    """Deliver the second completion at the first recorded command position."""
    events = deepcopy(events_of(prefix))
    completed = [event for event in events if event_type(event) == "ActivityCompleted"][:2]
    if len(completed) != 2:
        raise GateFailure("reorder control requires the sequential activity pair")
    first, second = completed
    if first["payload"]["sequence"] != 1 or second["payload"]["sequence"] != 2:
        raise GateFailure("reorder control requires the fixed sequential activity pair")
    replacement = second["payload"]["result"]
    if replacement == first["payload"]["result"]:
        raise GateFailure("the reorder control needs distinguishable activity results")
    first["payload"]["result"] = deepcopy(replacement)
    scheduled = next(
        event for event in events
        if event_type(event) == "ActivityScheduled" and event["payload"]["sequence"] == 2
    )
    control = {"schema": "durable-workflow.cross-release-replay-control.v1", "history_events": events}
    expected = {
        "type": "workflow_history_shape_mismatch",
        "history_sequence": scheduled["sequence"],
        "recorded": "schedule_activity",
        "replayed": "start_timer",
    }
    return control, expected, replacement


def assert_control_offline(sdk: Sdk, path: Path, expected: dict[str, Any]) -> None:
    events = events_of(json.loads(path.read_text()))
    checkpoint = next(event["sequence"] for event in events if is_wait(event, "resume"))
    report = sdk.call(None, "replay", REORDER, str(path), json.dumps([checkpoint]))
    if report.get("failure") != expected:
        raise GateFailure(f"{sdk.label} offline reorder control reported {report}, expected {expected}")


def run_reorder(
    producer: Sdk, consumer: Sdk, server: dict[str, str], directory: Path, reference: dict[str, Any] | None,
) -> dict[str, Any]:
    """Run the control with ``producer``'s checkpoint and ``consumer``'s replacement worker.

    ``reference`` is the diagnostic the other recording expects: the retained
    set's, or the first producer's when no set is retained yet.
    """
    with producer.worker(server) as (first_worker, _):
        run, prefix = prepare(producer, server, REORDER)
    control, expected, replacement = reorder_control(prefix)
    if reference is not None and reference != expected:
        raise GateFailure(f"{producer.label} reordered delivery expects {expected}, not the reference {reference}")
    (directory / "controls").mkdir()
    path = directory / "controls" / f"{REORDER}.json"
    write_json(path, control)
    assert_control_offline(consumer, path, expected)
    with tempfile.TemporaryDirectory(prefix="sdkpy-reorder-") as temporary:
        delivery = Path(temporary) / "control.json"
        write_json(delivery, {"run_id": run["run_id"], "result": replacement})
        with consumer.worker(server, delivery) as (replacement_worker, stream):
            if first_worker == replacement_worker:
                raise GateFailure("reorder control did not replace the original worker")
            consumer.call(server, "signal", run["workflow_id"], run["run_id"], "resume")
            line = read_line(stream, 60).decode()
            if not line.startswith(CONTROL_RESULT_PREFIX):
                raise GateFailure("restarted worker produced no reorder refusal")
            report = json.loads(line.removeprefix(CONTROL_RESULT_PREFIX))
        if report != expected:
            raise GateFailure(f"restarted worker reported {report}, expected {expected}")
    observed = events_of(export_run(consumer, server, run))
    recorded = events_of(prefix)
    if observed[:len(recorded)] != recorded:
        raise GateFailure("reorder control changed the recorded history prefix")
    if any(event_type(event) == "TimerScheduled" for event in observed):
        raise GateFailure("reorder control persisted a command from the altered delivery")
    write_json(directory / f"{REORDER}.expected.json", expected)
    print(f"{directory.name} {REORDER}: offline and restarted {consumer.label} worker refused", flush=True)
    return expected


# Retained predecessor ---------------------------------------------------------


def checked_history(directory: Path, name: str, digest: str) -> Path:
    path = directory / name
    if not path.is_file() or sha256(path.read_bytes()).hexdigest() != digest:
        raise GateFailure(f"retained replay history {name} is missing or differs from its checksum")
    return path


def assert_retained_replay(sdk: Sdk, directory: Path, retained: dict[str, Any], families: list[str]) -> None:
    """Replay the predecessor's retained exports offline on ``sdk``."""
    for family in families:
        case = retained["cases"][family]
        history = checked_history(directory, f"{family}.json", case["sha256"])
        if decision_record(json.loads(history.read_text()), children=retained_children(history, case)) != {
            field: case[field] for field in ("checkpoint_history_sequence", "decisions", "terminal")
        }:
            raise GateFailure(f"retained {family} export differs from its recorded decisions")
        assert_offline(sdk, family, history, case)
        print(f"retained {family}: offline replay on {sdk.label} passed", flush=True)
    control = retained["controls"][REORDER]
    path = checked_history(directory, f"controls/{REORDER}.json", control["sha256"])
    assert_control_offline(sdk, path, control["expected"])
    print(f"retained {REORDER}: offline replay on {sdk.label} refused", flush=True)


def retained_children(history: Path, case: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Child identities come from the retained record, which the set checksum covers."""
    events = events_of(json.loads(history.read_text()))
    children = {}
    commands = [
        command for decision in case["decisions"] for command in decision["commands"]
        if command["command_type"] == "start_child_workflow"
    ]
    scheduled = [event for event in events if event_type(event) == "ChildWorkflowScheduled"]
    for event, command in zip(scheduled, commands, strict=True):
        children[event["payload"]["child_workflow_run_id"]] = {
            "arguments": command["authored"]["arguments"], "options": command["authored"]["options"],
        }
    return children


# Main -------------------------------------------------------------------------


def compare(record: dict[str, Any], expected: dict[str, Any], what: str) -> None:
    for field in ("checkpoint_history_sequence", "decisions", "terminal"):
        if record[field] != expected[field]:
            raise GateFailure(f"{what}: {field} changed\nexpected {expected[field]}\nobserved {record[field]}")


def record_direction(
    producer: Sdk, peer: Sdk, server: dict[str, str], directory: Path, families: list[str],
    reference: dict[str, dict[str, Any]] | None, source: str,
) -> dict[str, dict[str, Any]]:
    """Record every case on ``producer`` and replay each export offline on ``peer``.

    The fixture application is fixed, so every release must author the same
    complete record, including decisions before the checkpoint. ``reference``
    holds the records from ``source``: the retained predecessor set, or the
    first producer's fresh recording when no set is retained yet.
    """
    baseline: dict[str, dict[str, Any]] = {}
    for family in families:
        run, _ = prepare(producer, server, family)
        export = finish(producer, server, run)
        history = directory / f"{family}.json"
        write_json(history, export)
        baseline[family] = decision_record(export, producer, server)
        if reference is not None:
            message = f"{family} recorded by {producer.label} {producer.version} differs from {source}"
            compare(baseline[family], reference[family], message)
        write_json(directory / f"{family}.decisions.json", baseline[family])
        assert_offline(peer, family, history, baseline[family])
        print(f"{producer.label} {family}: offline replay on {peer.label} passed", flush=True)
    return baseline


def resume_direction(
    peer: Sdk, server: dict[str, str], directory: Path, pending: dict[str, tuple[dict[str, str], dict[str, Any]]],
    baseline: dict[str, dict[str, Any]],
) -> None:
    """Let ``peer`` finish every run its predecessor stopped at the checkpoint."""
    for family, (run, prefix) in pending.items():
        resumed = finish(peer, server, run)
        if events_of(resumed)[:len(events_of(prefix))] != events_of(prefix):
            raise GateFailure(f"{family} changed the persisted checkpoint prefix")
        record = decision_record(resumed, peer, server)
        write_json(directory / f"{family}.resumed-decisions.json", record)
        compare(record, baseline[family], f"{family} changed authored decisions under replacement")
        print(f"{directory.name} {family}: restarted {peer.label} worker continued the run", flush=True)


def run_pair(args: argparse.Namespace) -> None:
    policy = json.loads(args.contract.read_text())
    families: list[str] = policy["families"]
    sdks = [Sdk(args.first, "first", args.fixture_version), Sdk(args.second, "second", args.fixture_version)]
    retained = None
    if args.retained:
        retained = json.loads((args.retained / "manifest.json").read_text())
        if retained["artifact"]["version"] != sdks[0].version:
            raise GateFailure("retained set does not describe the installed predecessor")
        if retained.get("fixture_version", 1) != args.fixture_version:
            raise GateFailure("retained set requires its original fixture version")
        assert_retained_replay(sdks[1], args.retained, retained, families)
    args.out.mkdir(parents=True, exist_ok=False)
    # Both producers' complete records must equal the retained predecessor
    # set. Without one (bootstrap), the second must equal the first.
    reference = retained["cases"] if retained is not None else None
    control = retained["controls"][REORDER]["expected"] if retained is not None else None
    source = f"the retained {sdks[0].version} set" if retained is not None else None
    with native(args.image, args.container) as server:
        for index, producer in enumerate(sdks):
            peer = sdks[1 - index]
            directory = args.out / producer.label
            directory.mkdir()
            with producer.worker(server) as (producer_worker, _):
                baseline = record_direction(
                    producer, peer, server, directory, families, reference, source or "the first recording",
                )
                pending = {family: prepare(producer, server, family) for family in families}
            with peer.worker(server) as (replacement, _):
                if producer_worker == replacement:
                    raise GateFailure("worker identity did not change at restart")
                resume_direction(peer, server, directory, pending, baseline)
            expected = run_reorder(producer, peer, server, directory, control)
            if retained is None and index == 0:
                reference, control, source = baseline, expected, f"the {producer.version} recording"
    write_json(args.out / "versions.json", {sdk.label: sdk.version for sdk in sdks})


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    parser.add_argument("--contract", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--first", type=Path, required=True, help="older release interpreter")
    parser.add_argument("--second", type=Path, required=True, help="newer release interpreter")
    parser.add_argument("--fixture-version", type=int, choices=(1, 2), default=1)
    parser.add_argument("--retained", type=Path, help="retained set of the older release")
    parser.add_argument("--container", default=f"sdk-python-release-replay-{uuid4().hex[:12]}")
    run_pair(parser.parse_args())


if __name__ == "__main__":
    main()
