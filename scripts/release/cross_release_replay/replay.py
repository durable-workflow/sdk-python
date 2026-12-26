#!/usr/bin/env python3
"""Update the Server and the Python SDK while runs are open, and compare what they do.

  replay.py --revision COMMIT

The candidate is the wheel in dist/, built from COMMIT. The release before it
comes from PyPI. The new directory cross-release-replay gets evidence.json, the
histories in cases/ and, in sets/, the candidate's set for
durable-workflow/.github.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import venv
from hashlib import sha256
from pathlib import Path
from typing import Any
from urllib.request import urlopen

HERE = Path(__file__).resolve().parent
OUTPUT = Path("cross-release-replay").resolve()
SERVER_IMAGE = "ghcr.io/durable-workflow/server@"
# The Server that this SDK release needs, and the one that the release before
# ran with. After a release, set the previous one to the current one.
SERVER = ("3.80.0", "sha256:8155f760d486f924efc438c82548c57f69966dcf3ae0ce2cbcb2f8450e869a37")
PREVIOUS_SERVER = ("3.79.0", "sha256:42393ce6e002282a0b77a548f76b19d808958965d630a72533511bfd454f419f")
# The commit of durable-workflow/.github that holds the predecessor's set.
CORPUS_REVISION = "3e880c06192d85733829ffefa709284ae74734f6"
CORPUS = f"https://raw.githubusercontent.com/durable-workflow/.github/{CORPUS_REVISION}/conformance/cross-release-replay"
# Raise it when the workflow of a shared case changes.
FIXTURE_VERSION = 2
SWAPPED = "reorder-after-restart"
ACTIVITY_OPTIONS = (
    "queue", "retry_policy", "start_to_close_timeout", "schedule_to_start_timeout", "schedule_to_close_timeout",
    "heartbeat_timeout", "cancellation_policy",
)
CHILD_OPTIONS = (
    "retry_policy", "parent_close_policy", "cancellation_policy", "execution_timeout_seconds", "run_timeout_seconds",
)


def require(condition: object, message: str) -> None:
    if not condition:
        raise SystemExit(f"cross-release replay failed: {message}")


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, document: Any) -> None:
    path.write_text(json.dumps(document, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def digest(path: Path) -> str:
    return sha256(path.read_bytes()).hexdigest()


def fetch(url: str) -> bytes:
    with urlopen(url, timeout=30) as response:
        return bytes(response.read())


def fetch_set(directory: Path, version: str) -> dict[str, Any]:
    """The predecessor's recorded set, checked against its own manifest."""
    base = f"{CORPUS}/sets/python/durable-workflow/{version}/sqlite"
    (directory / "controls").mkdir(parents=True)
    manifest: dict[str, Any] = json.loads(fetch(f"{base}/manifest.json"))
    files = {f"{name}.json": case["sha256"] for name, case in manifest["cases"].items()}
    files |= {f"controls/{name}.json": control["sha256"] for name, control in manifest["controls"].items()}
    for name, expected in files.items():
        (directory / name).write_bytes(fetch(f"{base}/{name}"))
        require(digest(directory / name) == expected, f"the recorded {name} has another digest")
    return manifest


def pip(*arguments: str) -> None:
    subprocess.run([sys.executable, "-I", "-m", "pip", "--disable-pip-version-check", "--no-input", *arguments],
                   check=True, env={**os.environ, "PIP_CONFIG_FILE": os.devnull}, timeout=300)


def version_of(wheel: Path) -> str:
    name, version, *_ = wheel.name.split("-")
    require(name == "durable_workflow", f"{wheel.name} isn't a wheel of durable-workflow")
    return version


def artifact(wheel: Path) -> dict[str, str]:
    return {"registry": "pypi", "package": "durable-workflow", "version": version_of(wheel),
            "artifact_sha256": digest(wheel)}


def install(wheel: Path, directory: Path) -> Path:
    """An environment with this wheel, whose dependencies are locked by hash."""
    venv.EnvBuilder(with_pip=False).create(directory)
    python = directory / "bin" / "python"
    pip("--python", str(python), "install", "-q", "--no-deps", "--only-binary", ":all:", "--require-hashes",
        "-r", str(HERE / "requirements.txt"))
    pip("--python", str(python), "install", "-q", "--no-deps", "--no-index", str(wheel))
    pip("--python", str(python), "check")
    return python


def drive(python: Path, action: str, directory: Path, environment: dict[str, str]) -> str:
    """Let a worker leave the runs open, or finish them. Their files are in the directory."""
    print(python.parents[1].name, action, directory.name, flush=True)
    return subprocess.run([python, "-I", HERE / "fixture.py", action], check=True, cwd=directory, env=environment,
                          text=True, stdout=subprocess.PIPE, timeout=180).stdout


def replay_history(python: Path, name: str, file: Path) -> str:
    print(python.parents[1].name, "replay", name, file.parent.name, flush=True)
    return subprocess.run([python, "-I", HERE / "fixture.py", "replay", name], check=True, input=file.read_text(),
                          text=True, stdout=subprocess.PIPE, timeout=180).stdout


class Server:
    """A Server whose database outlives a change to another release."""

    def __init__(self, work: Path, name: str) -> None:
        self.name = name
        self.data = work / "data"
        self.data.mkdir()
        self.environment = {**os.environ, "DW_AUTH_TOKEN": secrets.token_hex(32)}

    def start(self, image: str) -> None:
        subprocess.run([
            "docker", "run", "-d", "--rm", "--init", "--name", self.name, "--memory", "1g",
            "--user", f"{os.getuid()}:{os.getgid()}", "-v", f"{self.data}:/data", "-p", "127.0.0.1::8080",
            "-e", "DW_AUTH_TOKEN", "-e", "DB_CONNECTION=sqlite", "-e", "DB_DATABASE=/data/server.sqlite", image,
        ], check=True, stdout=subprocess.DEVNULL, env=self.environment)
        address = subprocess.check_output(["docker", "port", self.name, "8080/tcp"], text=True).split()[0]
        endpoint = f"http://127.0.0.1:{address.rpartition(':')[2]}"
        self.environment["DW_ENDPOINT"] = endpoint
        for _ in range(150):
            try:
                fetch(f"{endpoint}/api/ready")
                return
            except OSError:
                time.sleep(0.2)
        raise SystemExit("the Server isn't ready after 30 seconds")

    def stop(self) -> None:
        subprocess.run(["docker", "stop", "-t", "5", self.name], check=False, capture_output=True)
        while subprocess.check_output(["docker", "ps", "-aq", "--filter", f"name=^{self.name}$"]):
            time.sleep(0.2)

    def swap_results(self, directory: Path) -> None:
        """Exchange the results of the two activities of an open run."""
        run = read_json(directory / f"{SWAPPED}.run.json")
        with sqlite3.connect(self.data / "server.sqlite") as database:
            rows = database.execute(
                "SELECT id, payload FROM workflow_history_events WHERE workflow_run_id = ? "
                "AND event_type = 'ActivityCompleted' ORDER BY sequence", (run["run_id"],)).fetchall()
            (one, left), (two, right) = ((row, json.loads(payload)) for row, payload in rows)
            left["result"], right["result"] = right["result"], left["result"]
            database.executemany("UPDATE workflow_history_events SET payload = ? WHERE id = ?",
                                 [(json.dumps(left), one), (json.dumps(right), two)])
        database.close()


def value(payload: dict[str, Any]) -> dict[str, Any]:
    return {"codec": payload["codec"], "blob": payload["blob"]}


def command(event: dict[str, Any], child: Any) -> tuple[str, dict[str, Any]] | None:
    """What the workflow's code asked for with this event."""
    kind, payload = event["type"], event["payload"]

    def options(source: dict[str, Any], *names: str) -> dict[str, Any]:
        return {name: source[name] for name in names if source.get(name) is not None}

    if kind == "ActivityScheduled":
        activity = payload["activity"]
        return "schedule_activity", {
            "activity_type": payload["activity_type"], "arguments": value(activity["arguments"]),
            "options": options(activity, *ACTIVITY_OPTIONS)}
    if kind == "TimerScheduled" and payload.get("timer_kind") in (None, "timer"):
        return "start_timer", {"delay_seconds": payload["delay_seconds"]}
    if kind == "ConditionWaitOpened":
        return "open_condition_wait", {
            "name": payload["condition_key"], "predicate": payload["condition_definition_fingerprint"],
            "options": options(payload, "timeout_seconds", "condition_wait_occurrence_id")}
    if kind == "VersionMarkerRecorded":
        return "record_version_marker", {"marker_id": payload["change_id"], "version": payload["version"],
                                         "options": options(payload, "min_supported", "max_supported")}
    if kind == "ChildWorkflowScheduled":
        return "start_child_workflow", {
            "workflow_type": payload["child_workflow_type"],
            "arguments": {"codec": child["payloads"]["codec"], "blob": child["payloads"]["arguments"]["data"]},
            "options": {"queue": child["workflow"]["queue"], **options(payload, *CHILD_OPTIONS)}}
    if kind == "SideEffectRecorded":
        return "record_side_effect", {"result": value(payload["result"])}
    if kind == "UpdateCompleted":
        return "complete_update", {"name": payload["update_name"], "result": value(payload["result"])}
    if kind == "WorkflowCompleted":
        return "complete_workflow", {"result": value(payload["output"])}
    return None


def decisions(directory: Path, name: str) -> dict[str, Any]:
    """The commands of a finished run, by the workflow task that sent them."""
    child = directory / f"{name}.child.json"
    started = read_json(child) if child.exists() else None
    boundaries: dict[str, int] = {}
    commands: dict[int, list[dict[str, Any]]] = {}
    for event in read_json(directory / f"{name}.history.json")["history_events"]:
        before = event["sequence"] - 1
        task = event["payload"].get("task") or {}
        boundary = boundaries.setdefault(task["id"], before) if task.get("type") == "workflow" else before
        if found := command(event, started):
            commands.setdefault(boundary, []).append(
                {"sequence": event["payload"].get("sequence"), "command_type": found[0], "authored": found[1]})
    last = commands[max(commands)][-1]
    require(last["command_type"] == "complete_workflow", f"{name} doesn't end the run")
    return {
        "checkpoint_history_sequence": read_json(directory / f"{name}.run.json")["checkpoint_history_sequence"],
        "decisions": [{"index": index, "history_sequence": boundary, "commands": commands[boundary]}
                      for index, boundary in enumerate(sorted(commands), start=1)],
        "terminal": {"status": "completed", "result": last["authored"]["result"]},
    }


def authored(record: dict[str, Any]) -> list[Any]:
    """The commands without their options, for which replay uses the recorded ones."""
    return [
        (entry["command_type"], entry["sequence"],
         {name: part for name, part in entry["authored"].items() if name != "options"})
        for decision in record["decisions"] for entry in decision["commands"]
    ]


def write_swapped(directory: Path) -> Path:
    events = read_json(directory / "ordered.history.json")["history_events"]
    one, two = (event["payload"] for event in events if event["type"] == "ActivityCompleted" and
                event["payload"]["sequence"] <= 2)
    one["result"], two["result"] = two["result"], one["result"]
    write_json(directory / f"{SWAPPED}.json", {
        "schema": "durable-workflow.cross-release-replay-control.v1", "history_events": events,
    })
    return directory / f"{SWAPPED}.json"


def write_set(output: Path, runs: Path, recorded: dict[str, Any], candidate: dict[str, str], revision: str) -> str:
    policy = json.loads(fetch(f"{CORPUS}/manifest.json"))
    (output / "controls").mkdir(parents=True)
    cases = {}
    for name in policy["families"]:
        shutil.copyfile(runs / f"{name}.history.json", output / f"{name}.json")
        cases[name] = {"golden_family": policy["golden_family"][name], "variant": "default",
                       "sha256": digest(output / f"{name}.json"), **decisions(runs, name)}
    control = output / "controls" / f"{SWAPPED}.json"
    shutil.copyfile(runs / f"{SWAPPED}.json", control)
    write_json(output / "manifest.json", {
        **{name: recorded[name] for name in ("schema", "sdk", "package_key")},
        "artifact": candidate, "source_revision": revision, "predecessor": recorded["artifact"],
        "fixture_version": FIXTURE_VERSION,
        "runtime": {"kind": "native", "backend": "sqlite", "version": SERVER[0], "image_index": SERVER[1]},
        "cases": cases,
        "controls": {SWAPPED: {"sha256": digest(control), "expected": recorded["controls"][SWAPPED]["expected"]}},
    })
    return digest(output / "manifest.json")


def replay(work: Path, args: argparse.Namespace) -> dict[str, Any]:
    (candidate_wheel,) = Path("dist").resolve().glob("*.whl")
    candidate = artifact(candidate_wheel)
    pip("download", "-q", "--no-deps", "--only-binary", ":all:", "-d", str(work / "wheel"),
        f"durable-workflow<{candidate['version']}")
    (wheel,) = (work / "wheel").iterdir()
    recorded = fetch_set(work / "set", version_of(wheel))
    require(artifact(wheel) == recorded["artifact"], "the recorded set belongs to another wheel")
    old, new = (install(file, work / version_of(file)) for file in (wheel, candidate_wheel))

    previous, upgraded, current = (OUTPUT / "cases" / name for name in ("previous", "upgraded", "current"))
    for directory in (previous, upgraded, current):
        directory.mkdir(parents=True)
    # The second image is for a trial with a Server that isn't published.
    images = SERVER_IMAGE + PREVIOUS_SERVER[1], os.environ.get("DW_REPLAY_SERVER_IMAGE", SERVER_IMAGE + SERVER[1])
    server, reports = Server(work, args.container), []
    try:
        for image, leaving, finishing, directory in (
            (images[0], old, old, previous), (images[0], old, new, upgraded), (images[1], new, new, current),
        ):
            server.start(image)
            drive(leaving, "leave", directory, server.environment)
            server.stop()
            server.swap_results(directory)
            server.start(image if finishing is leaving else images[1])
            reports.append(drive(finishing, "finish", directory, server.environment))
            server.stop()
    finally:
        server.stop()

    names = sorted(file.name.removesuffix(".history.json") for file in previous.glob("*.history.json"))
    for name in names:
        histories = [directory / f"{name}.history.json" for directory in (previous, upgraded, current)]
        # A set of an earlier version was recorded with other workflows.
        if name in recorded["cases"] and recorded.get("fixture_version", 1) == FIXTURE_VERSION:
            histories.append(work / "set" / f"{name}.json")
        for history in histories:
            replay_history(new, name, history)
        want = authored(decisions(previous, name))
        for directory in (upgraded, current):
            require(authored(decisions(directory, name)) == want, f"{directory.name} {name} sent other commands")
    for file in (*map(write_swapped, (previous, upgraded, current)), work / "set" / "controls" / f"{SWAPPED}.json"):
        reports.append(replay_history(new, SWAPPED, file))
    expected = recorded["controls"][SWAPPED]["expected"]
    require(all(json.loads(report) == expected for report in reports), f"swapped results: {reports}")

    folder = f"sets/python/durable-workflow/{candidate['version']}/sqlite"
    return {
        "result": "passed", "predecessor": recorded["artifact"], "candidate": candidate, "revision": args.revision,
        "servers": [PREVIOUS_SERVER[0], SERVER[0]], "images": images, "corpus_revision": CORPUS_REVISION,
        "cases": names, "sets": {folder: write_set(OUTPUT / folder, current, recorded, candidate, args.revision)},
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--revision", required=True, metavar="COMMIT")
    parser.add_argument("--container", default=f"dw-python-release-replay-{os.getpid()}")
    args = parser.parse_args()
    OUTPUT.mkdir()
    with tempfile.TemporaryDirectory() as work:
        evidence = replay(Path(work), args)
    write_json(OUTPUT / "evidence.json", evidence)
    print("Every run went on after the update, and every history replays.")


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        raise SystemExit(f"cross-release replay failed: {' '.join(map(str, error.cmd[:4]))}") from None
