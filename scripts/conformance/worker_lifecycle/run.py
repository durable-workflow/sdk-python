"""Qualify the published Python SDK against the shared worker lifecycle cells.

Starts one disposable Native server and one harness container that shares
only the server's network namespace, so the runtime is reached on loopback
and no port is published. The harness container installs the exact published
wheel from the hash-locked ``requirements.txt`` and runs ``harness.py``. The
receipt is then checked with the lifecycle validator from the pinned
``durable-workflow/.github`` commit. Both containers are removed by exact name.
"""

from __future__ import annotations

import argparse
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
CONTRACT_COMMIT = "fe82fd46f1c8b10652d28a1e067d2f2a67995631"
VALIDATOR = "conformance/lifecycle/check_receipts.py"
SDK = {"name": "durable-workflow", "version": "2.44.0",
       "sha256": "d9a12a5ad6d5db0d62a1d4ad8da8d1cd42f2a244c6f0df52ce81c7200a6df1a4"}
NATIVE_INDEX = "99ade010fea78b0d7110270597c0546fd6b257d8e315f0aa684114c27c1925c8"
RUNTIME = {"name": "durableworkflow/server", "version": "3.53.0", "sha256": NATIVE_INDEX}
NATIVE_IMAGE = f"durableworkflow/server@sha256:{NATIVE_INDEX}"
# The Python 3.12.16 image already pinned in tests/fixtures/published-activity-acceptance.json.
PYTHON_IMAGE = ("docker.io/library/python@sha256:"
                "935c3c5b12357a7e10caa9c1e6ca5692344d97cf229832ef584be2cec9fc03df")
# A short activity lease keeps the lease-expiry cells under a minute. Native
# defaults to 300 s. The SDK keeps its own defaults; it renews within the lease.
RUNTIME_CONFIGURATION = {"DB_CONNECTION": "sqlite", "DW_ACTIVITY_TASK_TIMEOUT": "10"}
COMMAND = "python scripts/conformance/worker_lifecycle/run.py --contract-checkout <.github checkout> --out <dir>"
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
    identity = {
        "sdk": SDK, "runtime": RUNTIME,
        "run": {
            "source": {"repository": "durable-workflow/sdk-python", "revision": source or None},
            "contract": {"repository": CONTRACT_REPOSITORY, "revision": CONTRACT_COMMIT, "validator": VALIDATOR},
            "runtime_image": NATIVE_IMAGE, "runtime_configuration": RUNTIME_CONFIGURATION,
            "harness_image": PYTHON_IMAGE, "command": COMMAND,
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
            script = (
                "set -eu; python -m venv /tmp/sdk; "
                "/tmp/sdk/bin/python -m pip install --quiet --no-cache-dir --disable-pip-version-check "
                "--require-hashes --only-binary :all: --no-deps -r /app/harness/requirements.txt; "
                "/tmp/sdk/bin/python -m pip check --disable-pip-version-check; "
                "exec /tmp/sdk/bin/python -I /app/harness/harness.py --endpoint http://127.0.0.1:8080 "
                '--token-file /app/secret/token --out /app/out --identity /app/out/identity.json "$@"'
            )
            result = subprocess.run(
                ["docker", "run", "--name", harness, "--network", f"container:{native}", "--user", user, *LIMITS,
                 "-e", "HOME=/tmp", "--tmpfs", "/tmp:rw,exec,size=512m",
                 "--mount", f"type=bind,src={HERE},dst=/app/harness,readonly",
                 "--mount", f"type=bind,src={secret},dst=/app/secret,readonly",
                 "--mount", f"type=bind,src={out},dst=/app/out",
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
    command = [sys.executable, "-I", str(contract / VALIDATOR), str(receipt), *case_arguments]
    validation = subprocess.run(command, text=True, capture_output=True, check=False)
    (out / "validation.txt").write_text(validation.stdout + validation.stderr)
    sys.stdout.write(validation.stdout + validation.stderr)
    return validation.returncode


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--contract-checkout", required=True,
                        help=f"a {CONTRACT_REPOSITORY} checkout at {CONTRACT_COMMIT}")
    parser.add_argument("--out", required=True, help="a new directory for the receipt, logs and validation")
    parser.add_argument("--name-prefix", default=f"sdk-python-lifecycle-{secrets.token_hex(4)}")
    parser.add_argument("--case", action="append", help="run and validate a focused subset")
    return run(parser.parse_args())


if __name__ == "__main__":
    sys.exit(main())
