"""Qualify the Python SDK against the shared worker lifecycle cells.

Starts one disposable Native server and one harness container that shares
only the server's network namespace, so the runtime is reached on loopback
and no port is published. The harness container installs a wheel built from
this checkout (``--sdk-wheel``) or the exact published one (``--sdk-version``)
over the hash-locked dependencies and runs ``harness.py``. A worker that
negotiates provisional activity delivery runs the provisional matrix. The
receipt is then checked with the lifecycle validator from the pinned
``durable-workflow/.github`` commit. Both containers are removed by exact name.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
CONTRACT_REPOSITORY = "durable-workflow/.github"
# 6a0e1b21: .github#668, the shutdown_provisional_expiry cell and --provisional-matrix.
CONTRACT_COMMIT = "6a0e1b21c558ef14ea3f81d8cd3ac66f1867955e"
VALIDATOR = "conformance/lifecycle/check_receipts.py"
RELEASES = ROOT / ".github" / "release-candidates"
DEPENDENCIES = ROOT / "scripts" / "release" / "cross_release_replay" / "requirements.txt"
SERVER_VERSION, SERVER_INDEX = "3.83.0", "3b73033f94a0ee55791f378e422cad6b39cd0df593cd9e757e00ffa241693cfe"
SERVER_IMAGE = f"ghcr.io/durable-workflow/server@sha256:{SERVER_INDEX}"
# The Python 3.12.16 image already pinned in tests/fixtures/published-activity-acceptance.json.
PYTHON_IMAGE = ("docker.io/library/python@sha256:"
                "935c3c5b12357a7e10caa9c1e6ca5692344d97cf229832ef584be2cec9fc03df")
# A short activity lease keeps the lease-expiry cells under a minute. Native
# defaults to 300 s. The SDK keeps its own defaults; it renews within the lease.
RUNTIME_CONFIGURATION = {"DB_CONNECTION": "sqlite", "DW_ACTIVITY_TASK_TIMEOUT": "10"}
COMMAND = "python scripts/conformance/worker_lifecycle/run.py --contract-checkout <.github checkout> --out <dir>"
WHEEL = re.compile(r"durable_workflow-([0-9][0-9A-Za-z.+]*)-py3-none-any\.whl")
PIP = "/tmp/sdk/bin/python -m pip install --quiet --no-cache-dir --disable-pip-version-check"
LIMITS = ["--init", "--cpus", "2", "--memory", "2g", "--memory-swap", "2g", "--pids-limit", "512",
          "--cap-drop", "ALL", "--security-opt", "no-new-privileges"]


def docker(*args: str, check: bool = True, timeout: float = 120) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["docker", *args], text=True, capture_output=True, check=check, timeout=timeout)


def git(checkout: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(checkout), *args], text=True, capture_output=True,
                          check=True).stdout.strip()


def verify_contract(checkout: Path) -> None:
    head = git(checkout, "rev-parse", "HEAD")
    if head != CONTRACT_COMMIT:
        raise SystemExit(f"{CONTRACT_REPOSITORY} checkout is at {head}, not the pinned {CONTRACT_COMMIT}")
    if git(checkout, "status", "--porcelain", "--", "conformance"):
        raise SystemExit("the pinned lifecycle contract has local changes")


def remove(name: str) -> None:
    docker("rm", "-f", name, check=False)
    deadline = time.monotonic() + 30
    while docker("ps", "-aq", "--filter", f"name=^{name}$", check=False).stdout.strip():
        if time.monotonic() >= deadline:
            raise RuntimeError(f"container {name} was not removed")
        time.sleep(0.25)


def run(args: argparse.Namespace) -> int:
    contract = Path(args.contract_checkout).resolve()
    verify_contract(contract)
    out = Path(args.out).resolve()
    if out.exists() and any(out.iterdir()):
        raise SystemExit(f"{out} must be a new or empty directory")
    out.mkdir(parents=True, exist_ok=True)
    if not re.fullmatch(r"[a-z\d][a-z\d-]{2,40}", args.name_prefix):
        raise SystemExit("unsafe container name prefix")
    native, harness = f"{args.name_prefix}-native", f"{args.name_prefix}-harness"
    case_arguments = []
    for case in args.case or ():
        case_arguments.extend(("--case", case))
    source = subprocess.run(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True, capture_output=True,
                            check=False).stdout.strip()
    if args.sdk_wheel:
        wheel = Path(args.sdk_wheel).resolve()
        match = WHEEL.fullmatch(wheel.name)
        if match is None or not wheel.is_file():
            raise SystemExit("--sdk-wheel must name a durable_workflow-<version>-py3-none-any.whl file")
        if not source:
            raise SystemExit("a source wheel needs the checkout's source revision")
        # No release can have this version: PyPI refuses a local version label.
        sdk = {"name": "durable-workflow", "version": f"{match.group(1)}+source.{source[:12]}",
               "sha256": hashlib.sha256(wheel.read_bytes()).hexdigest()}
        artifact = {"test_build": f"built from commit {source}, not the published {match.group(1)}"}
        option, sdk_source = "--sdk-wheel <wheel built from the source revision>", source
    else:
        wheel, (sdk, sdk_source) = None, published(args.sdk_version)
        artifact, option = {}, f"--sdk-version {sdk['version']}"
    image, runtime = server()
    identity = {
        "sdk": sdk, "runtime": runtime,
        "run": {
            "source": {"repository": "durable-workflow/sdk-python", "revision": source or None},
            "contract": {"repository": CONTRACT_REPOSITORY, "revision": CONTRACT_COMMIT, "validator": VALIDATOR},
            "runtime_image": image, "runtime_configuration": RUNTIME_CONFIGURATION,
            "harness_image": PYTHON_IMAGE, "command": f"{COMMAND} {option}", "sdk_source": sdk_source, **artifact,
        },
    }
    (out / "identity.json").write_text(json.dumps(identity, indent=2) + "\n")
    user = f"{os.getuid()}:{os.getgid()}"
    with tempfile.TemporaryDirectory(prefix="lifecycle-secret-") as secret:
        token = Path(secret, "token")
        token.write_text("fixture-" + secrets.token_hex(24))
        token.chmod(0o600)
        environment = [item for key, value in RUNTIME_CONFIGURATION.items() for item in ("-e", f"{key}={value}")]
        try:
            docker("run", "-d", "--name", native, "--user", user, *LIMITS,
                   "--tmpfs", f"/fixture:rw,size=100m,uid={os.getuid()},gid={os.getgid()},mode=0700",
                   "--mount", f"type=bind,src={token},dst=/fixture-token,readonly",
                   *environment, "-e", "DB_DATABASE=/fixture/server.sqlite",
                   "--entrypoint", "/bin/sh", image, "-ec",
                   "DW_AUTH_TOKEN=$(cat /fixture-token); export DW_AUTH_TOKEN; "
                   "exec /usr/local/bin/durable-workflow-server")
            if docker("port", native, check=False).stdout.strip():
                raise RuntimeError("Native must not publish a port")
            requirements = DEPENDENCIES.read_text()
            mounts, install_wheel = [], ""
            if wheel is None:
                # The package index can be 10 minutes behind a release. The release's own page isn't.
                page = f"https://pypi.org/pypi/durable-workflow/{sdk['version']}/json"
                name = f"durable_workflow-{sdk['version']}-py3-none-any.whl"
                with urllib.request.urlopen(page, timeout=60) as answer:
                    address = next(file["url"] for file in json.load(answer)["urls"] if file["filename"] == name)
                requirements += f"durable-workflow @ {address} --hash=sha256:{sdk['sha256']}\n"
            else:
                mounts = ["--mount", f"type=bind,src={wheel},dst=/app/wheel/{wheel.name},readonly"]
                install_wheel = f"{PIP} --no-deps /app/wheel/{wheel.name}; "
            Path(secret, "requirements.txt").write_text(requirements)
            script = (
                f"set -eu; python -m venv /tmp/sdk; {PIP} --require-hashes --only-binary :all: --no-deps "
                f"-r /app/secret/requirements.txt; {install_wheel}"
                "/tmp/sdk/bin/python -m pip check --disable-pip-version-check; "
                "exec /tmp/sdk/bin/python -I /app/harness/harness.py --endpoint http://127.0.0.1:8080 "
                '--token-file /app/secret/token --out /app/out --identity /app/out/identity.json "$@"'
            )
            result = subprocess.run(
                ["docker", "run", "--name", harness, "--network", f"container:{native}", "--user", user, *LIMITS,
                 "-e", "HOME=/tmp", "--tmpfs", "/tmp:rw,exec,size=512m",
                 "--mount", f"type=bind,src={HERE},dst=/app/harness,readonly",
                 "--mount", f"type=bind,src={secret},dst=/app/secret,readonly",
                 "--mount", f"type=bind,src={out},dst=/app/out", *mounts,
                 PYTHON_IMAGE, "/bin/sh", "-c", script, "lifecycle-harness", *case_arguments],
                text=True, capture_output=True, timeout=900, check=False,
            )
            (out / "harness.log").write_text(result.stdout + result.stderr)
            if result.returncode:
                sys.stderr.write(result.stdout[-4000:] + result.stderr[-8000:])
                return result.returncode
        finally:
            for name in (harness, native):
                remove(name)
            shutil.rmtree(out / "control", ignore_errors=True)
    receipt = out / "worker-lifecycle-receipt.json"
    text = receipt.read_text()
    if any(path in text for path in (str(ROOT), str(out), str(contract), str(Path.home()))):
        raise SystemExit("the receipt contains a host path")
    provisional = json.loads(text)["run"].get("activity_delivery_admission") is True
    if args.provisional_matrix and not provisional:
        raise SystemExit("--provisional-matrix: the worker did not negotiate provisional activity delivery")
    selection = case_arguments or (["--provisional-matrix"] if provisional else [])
    command = [sys.executable, "-I", str(contract / VALIDATOR), str(receipt), *selection]
    validation = subprocess.run(command, text=True, capture_output=True, check=False)
    (out / "validation.txt").write_text(validation.stdout + validation.stderr)
    sys.stdout.write(validation.stdout + validation.stderr)
    return validation.returncode


def published(version: str) -> tuple[dict[str, str], str]:
    """The approved wheel of a release and the commit it was built from."""
    approval = RELEASES / f"{version}.json"
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version) or not approval.is_file():
        raise SystemExit(f"this checkout has no approved release {version}")
    release = json.loads(approval.read_text())
    return {"name": "durable-workflow", "version": version,
            "sha256": release["files"][f"durable_workflow-{version}-py3-none-any.whl"]}, release["source_commit"]


def server() -> tuple[str, dict[str, str]]:
    """The Server image and its entry in the receipt."""
    # The second image is for a trial with a Server that isn't published.
    trial = os.environ.get("DW_LIFECYCLE_SERVER_IMAGE")
    if trial is None:
        docker("pull", "--quiet", SERVER_IMAGE, timeout=600)
        image, digest = SERVER_IMAGE, SERVER_INDEX
    else:
        image, digest = trial, docker("image", "inspect", "--format", "{{.Id}}", trial).stdout.strip()[7:]
    docker("pull", "--quiet", PYTHON_IMAGE, timeout=600)
    return image, {"name": image.partition("@")[0], "version": SERVER_VERSION, "sha256": digest}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--contract-checkout", required=True,
                        help=f"a {CONTRACT_REPOSITORY} checkout at {CONTRACT_COMMIT}")
    parser.add_argument("--out", required=True, help="a new directory for the receipt, logs and validation")
    parser.add_argument("--name-prefix", default=f"sdk-python-lifecycle-{secrets.token_hex(4)}")
    parser.add_argument("--case", action="append", help="run and validate a focused subset")
    parser.add_argument("--provisional-matrix", action="store_true",
                        help="refuse unless the worker negotiates provisional delivery and runs that matrix")
    sdk = parser.add_mutually_exclusive_group(required=True)
    sdk.add_argument("--sdk-wheel", help="qualify this wheel, built from the checkout")
    sdk.add_argument("--sdk-version", help="qualify this published release")
    return run(parser.parse_args())


if __name__ == "__main__":
    sys.exit(main())
