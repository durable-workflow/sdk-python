"""Qualify the published Python SDK against the shared payload decode-recovery cases.

Starts one disposable Native server and one harness container that shares
only the server's network namespace, so the runtime is reached on loopback
and no port is published. Both containers mount one disposable directory as
Native's local external payload store, so the ``external_payload`` case can
substitute and restore the stored object. The harness container installs the
exact published wheel from the hash-locked ``requirements.txt`` and runs
``harness.py``. Both containers are removed by exact name.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import secrets
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
SDK = {"name": "durable-workflow", "version": "2.44.0",
       "sha256": "d9a12a5ad6d5db0d62a1d4ad8da8d1cd42f2a244c6f0df52ce81c7200a6df1a4"}
NATIVE_INDEX = "99ade010fea78b0d7110270597c0546fd6b257d8e315f0aa684114c27c1925c8"
RUNTIME = {"name": "ghcr.io/durable-workflow/server", "version": "3.53.0", "sha256": NATIVE_INDEX}
NATIVE_IMAGE = f"ghcr.io/durable-workflow/server@sha256:{NATIVE_INDEX}"
# The Python 3.12.16 image already pinned in tests/fixtures/published-activity-acceptance.json.
PYTHON_IMAGE = ("docker.io/library/python@sha256:"
                "935c3c5b12357a7e10caa9c1e6ca5692344d97cf229832ef584be2cec9fc03df")
RUNTIME_CONFIGURATION = {"DB_CONNECTION": "sqlite"}
COMMAND = "python scripts/conformance/decode_recovery/run.py --out <dir>"
LIMITS = ["--init", "--cpus", "2", "--memory", "2g", "--memory-swap", "2g", "--pids-limit", "512",
          "--cap-drop", "ALL", "--security-opt", "no-new-privileges"]
CASES = ("activity_result", "signal_input", "update_input", "child_result", "external_payload")


def docker(*args: str, check: bool = True, timeout: float = 120) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["docker", *args], text=True, capture_output=True, check=check, timeout=timeout)


def remove(name: str) -> None:
    docker("rm", "-f", name, check=False)
    deadline = time.monotonic() + 30
    while docker("ps", "-aq", "--filter", f"name=^{name}$", check=False).stdout.strip():
        if time.monotonic() >= deadline:
            raise RuntimeError(f"container {name} was not removed")
        time.sleep(0.25)


def wait_ready(native: str) -> None:
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        logs = docker("logs", native, check=False)
        if "listening" in (logs.stdout + logs.stderr).lower():
            return
        time.sleep(0.5)
    raise RuntimeError("Native did not start")


def run(args: argparse.Namespace) -> int:
    out = Path(args.out).resolve()
    if out.exists() and any(out.iterdir()):
        raise SystemExit(f"{out} must be a new or empty directory")
    out.mkdir(parents=True, exist_ok=True)
    if not re.fullmatch(r"[a-z\d][a-z\d-]{2,40}", args.name_prefix):
        raise SystemExit("unsafe container name prefix")
    native, harness = f"{args.name_prefix}-native", f"{args.name_prefix}-harness"
    case_arguments = [item for case in args.case or () for item in ("--case", case)]
    source = subprocess.run(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True, capture_output=True,
                            check=False).stdout.strip()
    identity = {
        "sdk": SDK, "runtime": RUNTIME,
        "run": {
            "source": {"repository": "durable-workflow/sdk-python", "revision": source or None},
            "runtime_image": NATIVE_IMAGE, "runtime_configuration": RUNTIME_CONFIGURATION,
            "harness_image": PYTHON_IMAGE, "command": COMMAND, "cases": list(args.case or CASES),
        },
    }
    (out / "identity.json").write_text(json.dumps(identity, indent=2) + "\n")
    user = f"{os.getuid()}:{os.getgid()}"
    with tempfile.TemporaryDirectory(prefix="decode-recovery-") as work:
        secret, store = Path(work, "secret"), Path(work, "external")
        secret.mkdir(mode=0o700)
        store.mkdir(mode=0o700)
        token = secret / "token"
        token.write_text("fixture-" + secrets.token_hex(24))
        token.chmod(0o600)
        environment = [item for key, value in RUNTIME_CONFIGURATION.items() for item in ("-e", f"{key}={value}")]
        try:
            docker("run", "-d", "--name", native, "--user", user, *LIMITS,
                   "--tmpfs", f"/fixture:rw,size=100m,uid={os.getuid()},gid={os.getgid()},mode=0700",
                   "--mount", f"type=bind,src={token},dst=/fixture-token,readonly",
                   "--mount", f"type=bind,src={store},dst=/external",
                   *environment, "-e", "DB_DATABASE=/fixture/server.sqlite",
                   "--entrypoint", "/bin/sh", NATIVE_IMAGE, "-ec",
                   "DW_AUTH_TOKEN=$(cat /fixture-token); export DW_AUTH_TOKEN; "
                   "exec /usr/local/bin/durable-workflow-server")
            if docker("port", native, check=False).stdout.strip():
                raise RuntimeError("Native must not publish a port")
            wait_ready(native)
            script = (
                "set -eu; python -m venv /tmp/sdk; "
                "/tmp/sdk/bin/python -m pip install --quiet --no-cache-dir --disable-pip-version-check "
                "--require-hashes --only-binary :all: --no-deps -r /app/harness/requirements.txt; "
                "/tmp/sdk/bin/python -m pip check --disable-pip-version-check; "
                "exec /tmp/sdk/bin/python -I /app/harness/harness.py --endpoint http://127.0.0.1:8080 "
                '--token-file /app/secret/token --store /external --out /app/out "$@"'
            )
            result = subprocess.run(
                ["docker", "run", "--name", harness, "--network", f"container:{native}", "--user", user, *LIMITS,
                 "-e", "HOME=/tmp", "--tmpfs", "/tmp:rw,exec,size=512m",
                 "--mount", f"type=bind,src={HERE},dst=/app/harness,readonly",
                 "--mount", f"type=bind,src={secret},dst=/app/secret,readonly",
                 "--mount", f"type=bind,src={store},dst=/external",
                 "--mount", f"type=bind,src={out},dst=/app/out",
                 PYTHON_IMAGE, "/bin/sh", "-c", script, "decode-recovery", *case_arguments],
                text=True, capture_output=True, timeout=1800, check=False,
            )
            (out / "harness.log").write_text(result.stdout + result.stderr)
            logs = docker("logs", native, check=False)
            (out / "native.log").write_text(logs.stdout + logs.stderr)
            sys.stdout.write(result.stdout)
            if result.returncode:
                sys.stderr.write(result.stderr[-8000:])
            return result.returncode
        finally:
            for name in (harness, native):
                remove(name)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, help="a new directory for the receipt and logs")
    parser.add_argument("--name-prefix", default=f"sdk-python-decode-recovery-{secrets.token_hex(4)}")
    parser.add_argument("--case", action="append", choices=CASES, help="run a focused subset")
    return run(parser.parse_args())


if __name__ == "__main__":
    sys.exit(main())
