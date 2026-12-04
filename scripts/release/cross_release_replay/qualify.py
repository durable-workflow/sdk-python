#!/usr/bin/env python3
"""Run the credential-free cross-release replay gate for one Python SDK wheel.

The candidate is the approved wheel archive, or an exact PyPI release when
the owner records a published release's set or bootstraps the first sets.
The predecessor is the closest lower stable PyPI release of ``durable-workflow`` by PEP 440 order, excluding yanked
releases. Its wheel is installed by exact registry identity and checked
against the retained set in the durable-workflow/.github corpus
(``conformance/cross-release-replay``). Both wheels are installed into
separate virtual environments and ``run.py`` replays each release's
histories on the other, offline and through a restarted worker on the
pinned Native image.

The output directory holds the candidate's new set at
``sets/python/durable-workflow/<version>/sqlite/`` and ``evidence.json``.
After publication the SDK owner commits that set to the corpus, unchanged,
once PyPI serves the qualified wheel checksum (see
``scripts/release/cross_release_replay/README.md``).
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import venv
import zipfile
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Any
from urllib.request import urlopen

from packaging.utils import canonicalize_name
from packaging.version import InvalidVersion, Version

HERE = Path(__file__).resolve().parent
PACKAGE = "durable-workflow"
PACKAGE_KEY = "durable-workflow"
SDK = "python"
REGISTRY = "pypi"
BACKEND = "sqlite"
PYPI_JSON = "https://pypi.org/pypi/durable-workflow/json"
REORDER = "reorder-after-restart"
SHA256 = re.compile(r"[a-f0-9]{64}")
REVISION = re.compile(r"[a-f0-9]{40}")
WHEEL = re.compile(r"durable_workflow-(?P<version>[^-]+)-py3-none-any\.whl")
# A stable release string that is also safe as one path segment.
SAFE_VERSION = re.compile(r"\d+(?:\.\d+)*(?:\.post\d+)?")
MANIFEST = "manifest.json"
CORPUS_REPOSITORY = "durable-workflow/.github"
CORPUS_PATH = "conformance/cross-release-replay"
# Retained exports are synthetic. Host paths (for example from a traceback)
# would publish runner or workstation layout, so a set that holds one fails.
HOST_PATH = re.compile(
    r"(?:/home/|/tmp/|/root/|/Users/|/private/var/|/var/folders/|/opt/hostedtoolcache/|site-packages"
    r"|[A-Za-z]:\\\\(?:Users|Windows))"
)


@dataclass(frozen=True)
class Fixture:
    version: int
    native_version: str
    image_index: str

    def native(self) -> dict[str, str]:
        return {"version": self.native_version, "image_index": self.image_index}


FIXTURES = {
    1: Fixture(1, "3.35.0", "sha256:c23dd7b7e288fab2c69d04e6e837998d3f4684e4140a02247d8db16aa5097ec0"),
    2: Fixture(2, "3.35.1", "sha256:3803f4807b3028b7d935a9155c0b1b516ada210affc09a416b2bb7f82df036b4"),
}
CURRENT_FIXTURE = FIXTURES[2]


def digest(path: Path) -> str:
    return sha256(path.read_bytes()).hexdigest()


def write_json(path: Path, value: Any) -> None:
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def artifact(version: str, checksum: str) -> dict[str, str]:
    return {"registry": REGISTRY, "package": PACKAGE, "version": version, "artifact_sha256": checksum}


def stable(raw: str) -> Version | None:
    if not SAFE_VERSION.fullmatch(raw):
        return None
    try:
        version = Version(raw)
    except InvalidVersion:
        return None
    return None if version.is_prerelease or version.is_devrelease else version


def registry_wheel(files: list[dict[str, Any]], version: str) -> dict[str, Any] | None:
    name = f"durable_workflow-{version}-py3-none-any.whl"
    wheels = [entry for entry in files if entry.get("packagetype") == "bdist_wheel" and entry.get("filename") == name]
    return wheels[0] if len(wheels) == 1 else None


def registry_predecessor(candidate: str, releases: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    """The closest lower stable, non-yanked release with exactly one universal wheel."""
    target = Version(candidate)
    eligible = []
    for raw, files in releases.items():
        version = stable(raw)
        if version is None or version >= target or not files or any(entry.get("yanked") for entry in files):
            continue
        eligible.append((version, raw, files))
    if not eligible:
        raise RuntimeError(f"no eligible published predecessor below {candidate}")
    _, raw, files = max(eligible, key=lambda entry: entry[0])
    wheel = registry_wheel(files, raw)
    if wheel is None or not SHA256.fullmatch(str((wheel.get("digests") or {}).get("sha256", ""))):
        raise RuntimeError(f"predecessor {raw} has no single wheel with a SHA-256 digest")
    return {"artifact": artifact(raw, wheel["digests"]["sha256"]), "url": wheel["url"]}


def pypi_releases() -> dict[str, list[dict[str, Any]]]:
    with urlopen(PYPI_JSON, timeout=30) as response:
        document = json.load(response)
    if canonicalize_name(document["info"]["name"]) != PACKAGE:
        raise RuntimeError("PyPI returned a different project")
    releases: dict[str, list[dict[str, Any]]] = document["releases"]
    return releases


def download(url: str, directory: Path, version: str, checksum: str) -> Path:
    """Download one registry wheel under its canonical name and check its digest."""
    if not SAFE_VERSION.fullmatch(version):
        raise RuntimeError(f"unexpected registry version {version!r}")
    destination = directory / f"durable_workflow-{version}-py3-none-any.whl"
    if not url.startswith("https://files.pythonhosted.org/"):
        raise RuntimeError("registry wheel must come from the PyPI file host")
    with urlopen(url, timeout=60) as response, destination.open("wb") as output:
        shutil.copyfileobj(response, output)
    if digest(destination) != checksum:
        raise RuntimeError(f"downloaded {destination.name} differs from its registry checksum")
    return destination


def wheel_version(path: Path) -> str:
    match = WHEEL.fullmatch(path.name)
    if match is None:
        raise RuntimeError(f"{path.name} is not a durable-workflow universal wheel")
    with zipfile.ZipFile(path) as archive:
        metadata = archive.read(f"durable_workflow-{match['version']}.dist-info/METADATA").decode()
    fields = {
        key: value for key, _, value in (
            line.partition(": ") for line in metadata.splitlines() if ": " in line and not line.startswith(" ")
        )
    }
    if canonicalize_name(fields.get("Name", "")) != PACKAGE or fields.get("Version") != match["version"]:
        raise RuntimeError(f"{path.name} metadata does not name {PACKAGE} {match['version']}")
    return match["version"]


def install(wheel: Path, directory: Path) -> Path:
    """Install one exact wheel and its hash-locked dependencies into a fresh environment.

    The environment has no pip of its own: this interpreter's pip installs
    into it, so the release job's pinned installer is the only one used.
    """
    venv.EnvBuilder(with_pip=False, clear=True).create(directory)
    python = directory / "bin" / "python"
    pip = [sys.executable, "-I", "-m", "pip", "--disable-pip-version-check", "--no-input", "--python", str(python)]
    environment = {**os.environ, "PIP_NO_CACHE_DIR": "1", "PIP_CONFIG_FILE": os.devnull}
    subprocess.run([*pip, "install", "--quiet", "--require-hashes", "--no-deps", "--only-binary", ":all:",
                    "-r", str(HERE / "requirements.txt")], check=True, env=environment, timeout=300)
    subprocess.run([*pip, "install", "--quiet", "--no-deps", "--no-index", str(wheel)],
                   check=True, env=environment, timeout=300)
    subprocess.run([*pip, "check"], check=True, env=environment, timeout=120)
    origin = subprocess.check_output(
        [str(python), "-I", "-c", "import durable_workflow, importlib.metadata as m; "
         "print(m.version('durable-workflow')); print(durable_workflow.__file__)"], text=True, timeout=60,
    ).split()
    if origin[0] != wheel_version(wheel) or not Path(origin[1]).resolve().is_relative_to(directory.resolve()):
        raise RuntimeError(f"{directory.name} does not import the installed {wheel.name}")
    return python


def read_pin(pin_file: Path = HERE / "corpus.json") -> str:
    """The full durable-workflow/.github commit that holds the corpus for this gate."""
    pin = json.loads(pin_file.read_text())
    commit = pin.get("commit")
    if pin.get("repository") != CORPUS_REPOSITORY or not isinstance(commit, str) or not REVISION.fullmatch(commit):
        raise RuntimeError("the corpus pin must name a full durable-workflow/.github commit")
    if pin.get("path") != CORPUS_PATH:
        raise RuntimeError("the corpus pin names an unexpected corpus path")
    return commit


def fetch_corpus(destination: Path, commit: str) -> Path:
    """Fetch exactly the pinned commit, without credentials, into a new repository."""
    environment = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
    git = ["git", "-c", "credential.helper=", "-C", str(destination)]
    destination.mkdir()
    subprocess.run([*git, "init", "--quiet"], check=True, env=environment, timeout=60)
    subprocess.run([*git, "fetch", "--quiet", "--depth=1", "--no-tags", f"https://github.com/{CORPUS_REPOSITORY}.git",
                    commit], check=True, env=environment, timeout=300)
    subprocess.run([*git, "checkout", "--quiet", "--detach", "FETCH_HEAD"], check=True, env=environment, timeout=120)
    return destination


def pinned_corpus(checkout: Path, pin_file: Path = HERE / "corpus.json") -> Path:
    """Return the corpus directory only when the checkout is exactly the pinned commit.

    The shared corpus is never read from a mutable branch: ``corpus.json``
    names one full commit of durable-workflow/.github, and the checkout's
    HEAD must be that commit with no local changes under the corpus.
    """
    commit = read_pin(pin_file)
    git = ["git", "-c", "safe.directory=*", "-C", str(checkout)]
    head = subprocess.run([*git, "rev-parse", "--verify", "HEAD^{commit}"], text=True, capture_output=True)
    if head.returncode or head.stdout.strip() != commit:
        raise RuntimeError(f"corpus checkout HEAD {head.stdout.strip() or 'unknown'} is not the pinned {commit}")
    changes = subprocess.run(
        [*git, "status", "--porcelain", "--untracked-files=all", "--", CORPUS_PATH],
        text=True, capture_output=True, check=True,
    ).stdout
    if changes.strip():
        raise RuntimeError("corpus checkout differs from the pinned commit")
    return checkout / CORPUS_PATH


def retained_set(corpus: Path, version: str) -> Path:
    return corpus / "sets" / SDK / PACKAGE_KEY / version / BACKEND


def check_retained(corpus: Path, predecessor: dict[str, str]) -> tuple[Path, dict[str, Any], Fixture]:
    directory = retained_set(corpus, predecessor["version"])
    path = directory / MANIFEST
    if not path.is_file():
        raise RuntimeError(f"missing retained set for predecessor {predecessor['version']} at {directory}")
    manifest = json.loads(path.read_text())
    if manifest.get("sdk") != SDK or manifest.get("package_key") != PACKAGE_KEY:
        raise RuntimeError("retained predecessor set names a different SDK package")
    if manifest.get("artifact") != predecessor:
        raise RuntimeError("retained predecessor identity differs from the PyPI registry release")
    version = manifest.get("fixture_version", 1)
    if type(version) is not int or version not in FIXTURES:
        raise RuntimeError("retained predecessor set used an unsupported fixture version")
    fixture = FIXTURES[version]
    if manifest.get("runtime") != {"kind": "native", "backend": BACKEND, **fixture.native()}:
        raise RuntimeError("retained predecessor set used a different Native runtime pin")
    return directory, manifest, fixture


def payload_texts(value: Any) -> Any:
    """Yield the decoded bytes of every base64 payload blob, as text."""
    if isinstance(value, dict):
        blob = value.get("blob")
        if isinstance(blob, str):
            with contextlib.suppress(ValueError):
                yield base64.b64decode(blob, validate=True).decode("utf-8", "replace")
        for item in value.values():
            yield from payload_texts(item)
    elif isinstance(value, list):
        for item in value:
            yield from payload_texts(item)


def assert_no_host_paths(path: Path) -> None:
    """Refuse an export whose text or decoded payloads hold a host path."""
    text = path.read_text(encoding="utf-8")
    for candidate in (text, *payload_texts(json.loads(text))):
        match = HOST_PATH.search(candidate)
        if match:
            raise RuntimeError(f"{path.name} contains a host path fragment {match.group(0)!r}; refusing to retain it")


def retain_capture(
    capture: Path, output: Path, contract: dict[str, Any], package: dict[str, str], revision: str,
    predecessor: dict[str, str] | None, fixture: Fixture,
) -> Path:
    """Write one immutable set in the contract layout."""
    directory = output / "sets" / SDK / PACKAGE_KEY / package["version"] / BACKEND
    (directory / "controls").mkdir(parents=True)
    cases = {}
    for family in contract["families"]:
        name = f"{family}.json"
        assert_no_host_paths(capture / name)
        shutil.copyfile(capture / name, directory / name)
        record = json.loads((capture / f"{family}.decisions.json").read_text())
        cases[family] = {
            "golden_family": contract["golden_family"][family], "variant": "default",
            "sha256": digest(directory / name), **record,
        }
    control = f"controls/{REORDER}.json"
    assert_no_host_paths(capture / control)
    shutil.copyfile(capture / control, directory / control)
    write_json(directory / MANIFEST, {
        "schema": "durable-workflow.cross-release-replay-set.v1",
        "sdk": SDK,
        "package_key": PACKAGE_KEY,
        "artifact": package,
        "source_revision": revision,
        "predecessor": predecessor,
        **({"fixture_version": fixture.version} if fixture.version != 1 else {}),
        "runtime": {"kind": "native", "backend": BACKEND, **fixture.native()},
        "cases": cases,
        "controls": {REORDER: {
            "sha256": digest(directory / control),
            "expected": json.loads((capture / f"{REORDER}.expected.json").read_text()),
        }},
    })
    return directory


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--corpus-checkout", type=Path,
                        help="durable-workflow/.github at the corpus.json commit (default: fetch that commit)")
    parser.add_argument("--revision", required=True, help="exact source commit of the candidate wheel")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--wheel", type=Path, help="approved candidate wheel archive")
    source.add_argument("--registry-version", help="qualify this exact published PyPI release")
    parser.add_argument("--checksum", help="approved SHA-256 of --wheel")
    parser.add_argument("--predecessor-revision",
                        help="bootstrap only: exact source commit of a predecessor without a retained set")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--container", default="")
    args = parser.parse_args()
    if not REVISION.fullmatch(args.revision):
        parser.error("--revision must be an exact 40-character commit")
    if args.predecessor_revision is not None and (
        args.registry_version is None or not REVISION.fullmatch(args.predecessor_revision)
    ):
        parser.error("--predecessor-revision must be an exact commit and needs --registry-version")
    if args.wheel is not None and not SHA256.fullmatch(args.checksum or ""):
        parser.error("--wheel needs --checksum, an exact SHA-256")
    if args.out.exists():
        parser.error("--out must not exist")
    return args


def resolve_candidate(
    args: argparse.Namespace, releases: dict[str, list[dict[str, Any]]], stage: Path,
) -> tuple[dict[str, str], Path]:
    """The candidate identity and its local wheel."""
    if args.registry_version is None:
        candidate_wheel = args.wheel.resolve()
        if digest(candidate_wheel) != args.checksum:
            raise RuntimeError("candidate wheel differs from the approved archive")
        return artifact(wheel_version(candidate_wheel), args.checksum), candidate_wheel
    version = args.registry_version
    wheel = registry_wheel(releases.get(version, []), version)
    if stable(version) is None or wheel is None or any(entry.get("yanked") for entry in releases[version]):
        raise RuntimeError(f"{version} is not an eligible stable PyPI release")
    checksum = wheel["digests"]["sha256"]
    return artifact(version, checksum), download(wheel["url"], stage, version, checksum)


def resolve_predecessor(
    args: argparse.Namespace, corpus: Path, prior: dict[str, Any],
) -> tuple[Path | None, str, Fixture]:
    """The retained predecessor set, its source revision and the fixture that produced it."""
    predecessor = prior["artifact"]
    if args.predecessor_revision is None:
        retained, manifest, fixture = check_retained(corpus, predecessor)
        return retained, str(manifest["source_revision"]), fixture
    if retained_set(corpus, predecessor["version"]).exists():
        raise RuntimeError("bootstrap is only for a package without a retained predecessor set")
    return None, str(args.predecessor_revision), CURRENT_FIXTURE


def replay_pair(older: Path, newer: Path, corpus: Path, retained: Path | None, capture: Path, container: str,
                fixture: Fixture) -> None:
    image = "ghcr.io/durable-workflow/server@" + fixture.image_index
    subprocess.run(["docker", "pull", image], check=True, timeout=300)
    command = [
        sys.executable, "-I", str(HERE / "run.py"), "--image", image, "--fixture-version", str(fixture.version),
        "--first", str(older), "--second", str(newer), "--contract", str(corpus / MANIFEST),
        "--out", str(capture),
    ]
    if retained is not None:
        command += ["--retained", str(retained)]
    if container:
        command += ["--container", container]
    subprocess.run(command, check=True, timeout=2400)


def replay_fixtures(older: Path, newer: Path, corpus: Path, retained: Path | None, stage: Path, container: str,
                    previous: Fixture, candidate: Fixture) -> list[dict[str, Any]]:
    """Check the original fixture as well when a release advances the fixture version."""
    if previous.version > candidate.version:
        raise RuntimeError("cannot qualify a candidate with an older fixture version than its predecessor")
    if previous.version == candidate.version:
        comparisons = [(candidate, retained, stage / "capture")]
    else:
        if retained is None:
            raise RuntimeError("a fixture transition requires the original retained predecessor set")
        comparisons = [(previous, retained, stage / "original-capture"), (candidate, None, stage / "capture")]

    evidence = []
    for fixture, reference, capture in comparisons:
        replay_pair(older, newer, corpus, reference, capture, container, fixture)
        evidence.append({"fixture_version": fixture.version, "native": fixture.native(),
                         "used_retained_predecessor": reference is not None})
    return evidence


def main() -> None:
    args = parse_args()
    output = args.out.resolve()
    releases = pypi_releases()
    with tempfile.TemporaryDirectory(prefix="sdkpy-release-pair-") as temporary:
        stage = Path(temporary)
        commit = read_pin()
        checkout = args.corpus_checkout.resolve() if args.corpus_checkout else fetch_corpus(stage / "corpus", commit)
        corpus = pinned_corpus(checkout)
        contract = json.loads((corpus / MANIFEST).read_text())
        candidate, candidate_wheel = resolve_candidate(args, releases, stage)
        prior = registry_predecessor(candidate["version"], releases)
        predecessor = prior["artifact"]
        retained, predecessor_revision, previous_fixture = resolve_predecessor(args, corpus, prior)
        predecessor_wheel = download(prior["url"], stage, predecessor["version"], predecessor["artifact_sha256"])
        older = install(predecessor_wheel, stage / "predecessor")
        newer = install(candidate_wheel, stage / "candidate")
        comparisons = replay_fixtures(older, newer, corpus, retained, stage, args.container,
                                      previous_fixture, CURRENT_FIXTURE)
        output.mkdir(parents=True)
        sets = []
        if retained is None:
            sets.append(retain_capture(
                stage / "capture" / "first", output, contract, predecessor, predecessor_revision, None, CURRENT_FIXTURE,
            ))
        sets.append(retain_capture(
            stage / "capture" / "second", output, contract, candidate, args.revision, predecessor, CURRENT_FIXTURE,
        ))
        evidence = {
            "schema": "sdk-python.cross-release-replay-evidence/v1",
            "candidate": candidate,
            "candidate_revision": args.revision,
            "predecessor": predecessor,
            "predecessor_revision": predecessor_revision,
            "corpus_commit": commit,
            "retained_predecessor_manifest_sha256": digest(retained / MANIFEST) if retained else None,
            "native": CURRENT_FIXTURE.native(),
            "comparisons": comparisons,
            "python": ".".join(map(str, sys.version_info[:3])),
            "directions": ["predecessor histories on candidate", "candidate histories on predecessor"],
            "paths": ["offline replay", "restarted worker at the persisted checkpoint"],
            "sets": {path.relative_to(output).as_posix(): digest(path / MANIFEST) for path in sets},
        }
        write_json(output / "evidence.json", evidence)
        print(json.dumps(evidence, indent=2))


if __name__ == "__main__":
    main()
