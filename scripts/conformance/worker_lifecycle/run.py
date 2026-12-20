"""Qualify the Python SDK against the shared worker lifecycle cells.

Starts one disposable Native server and one harness container that shares
only the server's network namespace, so the runtime is reached on loopback
and no port is published. The harness container installs the exact published
wheel from the hash-locked ``requirements.txt`` (or, with ``--sdk-wheel``, a
candidate wheel built from this checkout over the same hash-locked
dependencies) and runs ``harness.py``. A worker that negotiates provisional
activity delivery runs the provisional matrix. The receipt is then checked
with the lifecycle validator from the pinned ``durable-workflow/.github``
commit. Both containers are removed by exact name.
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
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
CONTRACT_REPOSITORY = "durable-workflow/.github"
# 6a0e1b21: .github#668, the shutdown_provisional_expiry cell and --provisional-matrix.
CONTRACT_COMMIT = "6a0e1b21c558ef14ea3f81d8cd3ac66f1867955e"
VALIDATOR = "conformance/lifecycle/check_receipts.py"
# The newest published release. Move it with the replay corpus pin after each
# release (scripts/release/cross_release_replay/README.md, "After publication");
# tests/test_worker_lifecycle_qualification.py refuses a release prep that
# leaves it behind.
SDK = {"name": "durable-workflow", "version": "2.55.0",
       "sha256": "7c9108f8646d2dc4988f3097e8080c63c828e1c942af069c881264d4cf6d2b54"}
NATIVE_INDEX = "fed9099ad2d2afb8c91ba89d6915397df998f946259d12d254dcc7e2c92ee39f"
RUNTIME = {"name": "ghcr.io/durable-workflow/server", "version": "3.58.0", "sha256": NATIVE_INDEX}
NATIVE_IMAGE = f"ghcr.io/durable-workflow/server@sha256:{NATIVE_INDEX}"
# The Python 3.12.16 image already pinned in tests/fixtures/published-activity-acceptance.json.
PYTHON_IMAGE = ("docker.io/library/python@sha256:"
                "935c3c5b12357a7e10caa9c1e6ca5692344d97cf229832ef584be2cec9fc03df")
# A short activity lease keeps the lease-expiry cells under a minute. Native
# defaults to 300 s. The SDK keeps its own defaults; it renews within the lease.
RUNTIME_CONFIGURATION = {"DB_CONNECTION": "sqlite", "DW_ACTIVITY_TASK_TIMEOUT": "10"}
COMMAND = "python scripts/conformance/worker_lifecycle/run.py --contract-checkout <.github checkout> --out <dir>"
CANDIDATE_COMMAND = COMMAND + " --sdk-wheel <wheel built from the source revision>"
WHEEL = re.compile(r"durable_workflow-([0-9][0-9A-Za-z.+]*)-py3-none-any\.whl")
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
    sdk, wheel = SDK, None
    if args.sdk_wheel:
        wheel = Path(args.sdk_wheel).resolve()
        match = WHEEL.fullmatch(wheel.name)
        if match is None or not wheel.is_file():
            raise SystemExit("--sdk-wheel must name a durable_workflow-<version>-py3-none-any.whl file")
        if not source:
            raise SystemExit("a candidate wheel needs the checkout's source revision")
        sdk = {"name": "durable-workflow", "version": match.group(1),
               "sha256": hashlib.sha256(wheel.read_bytes()).hexdigest()}
    identity = {
        "sdk": sdk, "runtime": RUNTIME,
        "run": {
            "source": {"repository": "durable-workflow/sdk-python", "revision": source or None},
            "contract": {"repository": CONTRACT_REPOSITORY, "revision": CONTRACT_COMMIT, "validator": VALIDATOR},
            "runtime_image": NATIVE_IMAGE, "runtime_configuration": RUNTIME_CONFIGURATION,
            "harness_image": PYTHON_IMAGE, "command": CANDIDATE_COMMAND if wheel else COMMAND,
            **({"candidate": True} if wheel else {}),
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
                   "--entrypoint", "/bin/sh", NATIVE_IMAGE, "-ec",
                   "DW_AUTH_TOKEN=$(cat /fixture-token); export DW_AUTH_TOKEN; "
                   "exec /usr/local/bin/durable-workflow-server")
            if docker("port", native, check=False).stdout.strip():
                raise RuntimeError("Native must not publish a port")
            mounts = []
            if wheel is None:
                install = ("/tmp/sdk/bin/python -m pip install --quiet --no-cache-dir --disable-pip-version-check "
                           "--require-hashes --only-binary :all: --no-deps -r /app/harness/requirements.txt; ")
            else:
                # The same hash-locked dependencies, without the published SDK
                # line, then the candidate wheel itself.
                dependencies = Path(secret, "dependencies.txt")
                dependencies.write_text(candidate_dependencies((HERE / "requirements.txt").read_text()))
                mounts = ["--mount", f"type=bind,src={wheel},dst=/app/wheel/{wheel.name},readonly"]
                install = ("/tmp/sdk/bin/python -m pip install --quiet --no-cache-dir --disable-pip-version-check "
                           "--require-hashes --only-binary :all: --no-deps -r /app/secret/dependencies.txt; "
                           "/tmp/sdk/bin/python -m pip install --quiet --no-cache-dir --disable-pip-version-check "
                           f"--no-deps /app/wheel/{wheel.name}; ")
            script = (
                "set -eu; python -m venv /tmp/sdk; " + install +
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


def candidate_dependencies(requirements: str) -> str:
    """``requirements.txt`` without its ``durable-workflow`` requirement and hashes."""
    kept, skipping = [], False
    for line in requirements.splitlines():
        if line.startswith("durable-workflow=="):
            skipping = True
            continue
        if skipping and line.startswith("    --hash="):
            continue
        skipping = False
        kept.append(line)
    text = "\n".join(kept) + "\n"
    if "durable-workflow" in text.replace("durable-workflow-", ""):
        raise SystemExit("the dependency lock still names the published SDK")
    return text


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--contract-checkout", required=True,
                        help=f"a {CONTRACT_REPOSITORY} checkout at {CONTRACT_COMMIT}")
    parser.add_argument("--out", required=True, help="a new directory for the receipt, logs and validation")
    parser.add_argument("--name-prefix", default=f"sdk-python-lifecycle-{secrets.token_hex(4)}")
    parser.add_argument("--case", action="append", help="run and validate a focused subset")
    parser.add_argument("--provisional-matrix", action="store_true",
                        help="refuse unless the worker negotiates provisional delivery and runs that matrix")
    parser.add_argument("--sdk-wheel", help="qualify this candidate wheel, built from the checkout, "
                                            "instead of the published one")
    return run(parser.parse_args())


if __name__ == "__main__":
    sys.exit(main())
