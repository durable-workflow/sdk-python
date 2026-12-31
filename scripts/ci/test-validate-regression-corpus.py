#!/usr/bin/env python3
"""Adversarial checks for regression-corpus implementation guards."""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
POLICY = ROOT / "regression-corpus-policy.json"


def _load_validator() -> ModuleType:
    path = Path(__file__).with_name("validate-regression-corpus.py")
    spec = importlib.util.spec_from_file_location("validate_regression_corpus", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"could not load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


VALIDATOR = _load_validator()
CODEC_RUNNER = Path(__file__).with_name("run-codec-regression-fixture.py")


def _codec_worker_guard() -> dict[str, Any]:
    policy = json.loads(POLICY.read_text(encoding="utf-8"))
    guards = policy["categories"]["codec"]["guards"]
    matches = [guard for guard in guards if guard["glob"] == "src/durable_workflow/worker.py"]
    if len(matches) != 1:
        raise AssertionError("codec policy must declare exactly one worker.py guard")
    return matches[0]


def _codec_fixture(identity: str) -> dict[str, Any]:
    return {
        "$schema": "https://durable-workflow.github.io/schemas/codec-regression-v1.json",
        "fixture_schema": "durable-workflow.codec-regression/v1",
        "id": identity,
        "protocol": {
            "codec": "avro",
            "schema": "Value",
            "version": "1",
            "fingerprint": None,
        },
        "bindings": ["python"],
        "value": {"type": "long", "value": 0},
        "framing": {
            "encoding": "base64",
            "wire_base64": "AA==" if identity == "base" else "Ag==",
        },
        "failure_policy": {"operation": "round_trip", "error": None},
    }


def _encode_reject_fixture(
    identity: str,
    *,
    value: dict[str, Any] | None = None,
    wire_base64: str = "AA==",
    error: str = "non_finite_float",
) -> dict[str, Any]:
    fixture = _codec_fixture(identity)
    fixture["value"] = (
        value if value is not None else {"type": "double", "value": "nan"}
    )
    fixture["framing"]["wire_base64"] = wire_base64
    fixture["failure_policy"] = {
        "operation": "encode_reject",
        "error": error,
    }
    return fixture


def _avro_golden_fixture() -> dict[str, Any]:
    return {
        "schema": "durable_workflow.protocol.Value",
        "fingerprint": "e2a33dff55802237",
        "cases": [
            {
                "name": "long_7",
                "kind": "long",
                "value": "7",
                "wire_base64": "wwHioz3/VYAiNwQO",
            }
        ],
        "malformed_frames": [
            {
                "name": "short_frame",
                "error": "invalid_payload_framing",
                "wire_base64": "wwE=",
            }
        ],
        "alternate_map_orders": [
            {
                "name": "map_order",
                "wire_base64": ["Ag==", "Aw=="],
            }
        ],
    }


def _replay_fixture(identity: str, workflow_type: str = "golden.single-activity") -> dict[str, Any]:
    return {
        "$schema": "https://example.invalid/evidence-schema.json",
        "fixture_schema": "durable-workflow.replay-regression/v1",
        "id": identity,
        "protocol_version": "1.0",
        "bindings": ["python"],
        "workflow": {"type": workflow_type, "input": ["Ada"]},
        "history": [
            {
                "event_type": "ActivityCompleted",
                "payload": {"result": '"hello Ada"'},
            }
        ],
        "expected": {
            "command_type": "CompleteWorkflow",
            "result": "hello Ada",
        },
    }


def _golden_history_fixture() -> dict[str, Any]:
    replay = _replay_fixture("golden-source")
    return {
        "fixture_schema": "durable-workflow.golden-history.v1",
        "source": {
            "runtime": "sdk-python",
            "version": "1.0.0",
            "worker_protocol_version": "1.0",
        },
        "cases": [
            {
                "name": "single_activity",
                "workflow_type": replay["workflow"]["type"],
                "start_input": replay["workflow"]["input"],
                "history": replay["history"],
                "expected": replay["expected"],
            }
        ],
    }


class CanonicalIdentityTest(unittest.TestCase):
    def codec_inventory(self, *fixtures: dict[str, Any]) -> list[Any]:
        policy = {
            "binding": "python",
            "categories": {
                "codec": {
                    "fixtures": [
                        {
                            "glob": "codec/*.json",
                            "format": "codec-regression-v1",
                        }
                    ],
                    "guards": [{"glob": "src/codec.py"}],
                }
            },
        }
        files = {
            f"codec/{index}.json": json.dumps(fixture).encode()
            for index, fixture in enumerate(fixtures)
        }
        return VALIDATOR._inventory(policy, files)

    def replay_inventory(self, replay: dict[str, Any]) -> list[Any]:
        policy = {
            "binding": "python",
            "categories": {
                "replay": {
                    "fixtures": [
                        {
                            "glob": "golden/*.json",
                            "format": "golden-history-v1",
                        },
                        {
                            "glob": "replay/*.json",
                            "format": "replay-regression-v1",
                        },
                    ],
                    "guards": [{"glob": "src/replay.py"}],
                }
            },
        }
        files = {
            "golden/base.json": json.dumps(_golden_history_fixture()).encode(),
            "replay/candidate.json": json.dumps(replay).encode(),
        }
        return VALIDATOR._inventory(policy, files)

    def test_golden_history_rewrap_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            self.replay_inventory(_replay_fixture("rewrapped"))

    def test_golden_history_rewrap_with_nested_command_expected_is_rejected(self) -> None:
        replay = _replay_fixture("nested-command-rewrap")
        replay["expected"] = {
            "command_sequence": [
                {
                    "type": "complete_workflow",
                    "result": "hello Ada",
                }
            ]
        }

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            self.replay_inventory(replay)

    def test_golden_history_rewrap_with_redundant_command_assertions_is_rejected(
        self,
    ) -> None:
        replay = _replay_fixture("redundant-command-rewrap")
        commands = [
            {
                "type": "complete_workflow",
                "result": "hello Ada",
            }
        ]
        replay["command_sequence"] = commands
        replay["expected"] = {"command_sequence": commands}

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            self.replay_inventory(replay)

    def test_genuinely_new_replay_behavior_grows_inventory(self) -> None:
        evidence = self.replay_inventory(
            _replay_fixture("new-behavior", workflow_type="golden.other")
        )

        self.assertEqual(2, len(evidence))

    def test_noncanonical_base64_spelling_is_rejected(self) -> None:
        with self.assertRaisesRegex(VALIDATOR.CorpusError, "is not canonical base64"):
            VALIDATOR._canonical_base64("AB==", "wire")

    def test_encode_reject_wire_only_variant_is_duplicate_semantic_evidence(self) -> None:
        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            self.codec_inventory(
                _encode_reject_fixture("base", wire_base64="AA=="),
                _encode_reject_fixture("wire-only-variant", wire_base64="Ag=="),
            )

    def test_encode_reject_value_and_error_policy_remain_distinct(self) -> None:
        evidence = self.codec_inventory(
            _encode_reject_fixture("base"),
            _encode_reject_fixture(
                "different-value",
                value={"type": "double", "value": "infinity"},
            ),
            _encode_reject_fixture(
                "different-error",
                error="Avro Value doubles must be finite",
            ),
        )

        self.assertEqual(3, len(evidence))
        self.assertEqual(3, len({item.semantic_digest for item in evidence}))

    def test_encode_reject_fixture_still_validates_wire_syntax(self) -> None:
        fixture = _encode_reject_fixture("noncanonical-wire", wire_base64="AB==")

        with self.assertRaisesRegex(VALIDATOR.CorpusError, "is not canonical base64"):
            VALIDATOR._codec_fixture(fixture, "noncanonical-wire.json", "python")

    def test_codec_fixture_accepts_empty_canonical_wire_when_required(self) -> None:
        for operation, error in (
            ("round_trip", None),
            ("decode_reject", "invalid_payload_framing"),
        ):
            with self.subTest(operation=operation):
                fixture = _codec_fixture(f"empty-{operation}")
                fixture["framing"]["wire_base64"] = ""
                fixture["failure_policy"] = {
                    "operation": operation,
                    "error": error,
                }

                evidence = VALIDATOR._codec_fixture(fixture, "empty-wire.json", "python")

                self.assertEqual(1, len(evidence))

    def test_codec_fixture_required_wire_rejects_null(self) -> None:
        for operation, error in (
            ("round_trip", None),
            ("decode_reject", "invalid_payload_framing"),
        ):
            with self.subTest(operation=operation):
                fixture = _codec_fixture(f"null-{operation}")
                fixture["framing"]["wire_base64"] = None
                fixture["failure_policy"] = {
                    "operation": operation,
                    "error": error,
                }

                with self.assertRaisesRegex(
                    VALIDATOR.CorpusError,
                    f"must include wire_base64 for {operation}",
                ):
                    VALIDATOR._codec_fixture(fixture, "null-wire.json", "python")

    def test_codec_fixture_rejects_missing_required_nullable_members(self) -> None:
        fixtures = []

        missing_fingerprint = _codec_fixture("missing-fingerprint")
        del missing_fingerprint["protocol"]["fingerprint"]
        fixtures.append((missing_fingerprint, "protocol.fingerprint"))

        missing_wire = _encode_reject_fixture("missing-wire")
        del missing_wire["framing"]["wire_base64"]
        fixtures.append((missing_wire, "framing.wire_base64"))

        missing_error = _codec_fixture("missing-error")
        del missing_error["failure_policy"]["error"]
        fixtures.append((missing_error, "failure_policy.error"))

        for fixture, member in fixtures:
            with self.subTest(member=member), self.assertRaisesRegex(
                VALIDATOR.CorpusError,
                rf"{member} is required",
            ):
                VALIDATOR._codec_fixture(fixture, "missing-member.json", "python")

    def test_codec_fixture_accepts_explicit_null_for_nullable_members(self) -> None:
        round_trip = _codec_fixture("nullable-metadata")
        encode_reject = _encode_reject_fixture("nullable-wire")
        encode_reject["framing"]["wire_base64"] = None

        self.assertEqual(
            1,
            len(VALIDATOR._codec_fixture(round_trip, "round-trip.json", "python")),
        )
        self.assertEqual(
            1,
            len(VALIDATOR._codec_fixture(encode_reject, "encode-reject.json", "python")),
        )

    def test_codec_fixture_rejects_non_string_wire(self) -> None:
        fixture = _codec_fixture("non-string-wire")
        fixture["framing"]["wire_base64"] = []

        with self.assertRaisesRegex(VALIDATOR.CorpusError, "must be a non-empty string"):
            VALIDATOR._codec_fixture(fixture, "non-string-wire.json", "python")

    def test_codec_fixture_rejects_noncanonical_wire(self) -> None:
        fixture = _codec_fixture("noncanonical-wire")
        fixture["framing"]["wire_base64"] = "AB=="

        with self.assertRaisesRegex(VALIDATOR.CorpusError, "is not canonical base64"):
            VALIDATOR._codec_fixture(fixture, "noncanonical-wire.json", "python")

    def test_malformed_golden_wire_must_be_canonical_base64(self) -> None:
        fixture = _avro_golden_fixture()
        fixture["malformed_frames"][0]["wire_base64"] = "%%%"

        with self.assertRaisesRegex(VALIDATOR.CorpusError, "is not canonical base64"):
            VALIDATOR._avro_golden_fixture(fixture, "golden.json")


class PythonSemanticNeutralityTest(unittest.TestCase):
    def test_module_class_and_function_docstrings_are_source_trivia(self) -> None:
        base = '''\
"""Base module documentation."""

class Replayer:
    """Base class documentation."""

    async def replay(self, history):
        """Base function documentation."""
        return tuple(history)
'''
        current = '''\
"""Current module documentation."""

class Replayer:
    """Current class documentation."""

    async def replay(self, history):
        """Current function documentation."""
        return tuple(history)
'''

        self.assertTrue(VALIDATOR._python_change_is_semantically_neutral(base, current))


class WorkerCodecGuardTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="regression-corpus-worker-guard-")
        self.root = Path(self.temporary.name)
        source = self.root / "src/durable_workflow/worker.py"
        source.parent.mkdir(parents=True)
        source.write_text(
            """\
def _validate_payload_codec(codec):
    if codec == "unsupported":
        raise ValueError("unsupported")
    return codec


def _command_payload_codec(codec):
    return codec or "avro"


def replay_history(history):
    '''Replay durable history into a stable sequence.'''
    mode = "replay-history"
    return mode, tuple(history)


class Worker:
    async def validate_update(self, history, codec, approved):
        codec = _validate_payload_codec(codec)
        self.approved = approved
        return history, codec

    async def stop(self):
        self.stopped = True
""",
            encoding="utf-8",
        )
        self._git("init", "--quiet")
        self._git("add", "src/durable_workflow/worker.py")
        self._git(
            "-c",
            "user.name=Regression Corpus Test",
            "-c",
            "user.email=regression-corpus@example.invalid",
            "commit",
            "--quiet",
            "--message=baseline",
        )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def _git(self, *arguments: str) -> None:
        subprocess.run(
            ["git", *arguments],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        )

    def _guard_matches(self) -> bool:
        return VALIDATOR._guard_matches(
            self.root,
            "HEAD",
            {"src/durable_workflow/worker.py"},
            _codec_worker_guard(),
        )

    def _replay_guard_matches(self) -> bool:
        return VALIDATOR._guard_matches(
            self.root,
            "HEAD",
            {"src/durable_workflow/worker.py"},
            {
                "glob": "src/durable_workflow/worker.py",
                "ignored_python_symbols": ["validate_update"],
                "content_patterns": ["history"],
            },
        )

    def test_neutral_edit_inside_payload_codec_validator_is_related(self) -> None:
        source = self.root / "src/durable_workflow/worker.py"
        source.write_text(
            source.read_text(encoding="utf-8").replace(
                'raise ValueError("unsupported")',
                'raise ValueError("invalid")',
            ),
            encoding="utf-8",
        )

        self.assertTrue(self._guard_matches())

    def test_edit_inside_unrelated_worker_function_is_not_related(self) -> None:
        source = self.root / "src/durable_workflow/worker.py"
        source.write_text(
            source.read_text(encoding="utf-8").replace(
                "async def stop(self):\n        self.stopped = True",
                "async def stop(self):\n        self.stopped = False",
            ),
            encoding="utf-8",
        )

        self.assertFalse(self._guard_matches())

    def test_edit_inside_worker_function_using_codec_helper_is_not_related(self) -> None:
        source = self.root / "src/durable_workflow/worker.py"
        source.write_text(
            source.read_text(encoding="utf-8").replace(
                "self.approved = approved",
                "self.approved = bool(approved)",
            ),
            encoding="utf-8",
        )

        self.assertFalse(self._guard_matches())

    def test_ignored_update_symbol_does_not_count_as_replay_change(self) -> None:
        source = self.root / "src/durable_workflow/worker.py"
        source.write_text(
            source.read_text(encoding="utf-8").replace(
                "self.approved = approved",
                "self.approved = bool(approved)",
            ),
            encoding="utf-8",
        )

        self.assertFalse(self._replay_guard_matches())

    def test_only_the_text_of_the_codec_error_is_exempt_in_the_serializer(self) -> None:
        name = "src/durable_workflow/serializer.py"
        policy = json.loads((Path(__file__).parents[2] / "regression-corpus-policy.json").read_text())
        (guard,) = (guard for guard in policy["categories"]["codec"]["guards"] if guard["glob"] == name)
        before = (
            'CODECS = ("avro",)\n\n\n'
            "def _validate_payload_codec(codec):\n    if codec not in CODECS:\n"
            "        raise _unsupported_payload_codec(codec)\n\n\n"
            'def _unsupported_payload_codec(codec):\n    return ValueError("old text")\n'
        )
        (self.root / name).write_text(before, encoding="utf-8")
        self._git("add", name)
        self._git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-qm", "serializer")
        text = before.replace("old text", "new text")
        for source, related in (
            (text, False),
            (text.replace('("avro",)', '("avro", "json")'), True),
            (text.replace("not in", "in"), True),
            (text.replace("raise _unsupported_payload_codec(codec)", "return"), True),
        ):
            (self.root / name).write_text(source, encoding="utf-8")
            self.assertEqual(VALIDATOR._guard_matches(self.root, "HEAD", {name}, guard), related, source)

    def test_only_apply_update_is_exempt_beside_the_replay_of_a_workflow(self) -> None:
        name = "src/durable_workflow/workflow.py"
        policy = json.loads((Path(__file__).parents[2] / "regression-corpus-policy.json").read_text())
        (guard,) = (guard for guard in policy["categories"]["replay"]["guards"] if guard["glob"] == name)
        before = (
            "def apply_update(history):\n    return history[0]\n\n\n"
            "def next_step(history):\n    return history[1]\n"
        )
        (self.root / name).write_text(before, encoding="utf-8")
        self._git("add", name)
        self._git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-qm", "workflow")
        update = before.replace("history[0]", "history[2]")
        for source, related in (
            (update, False),
            (before.replace("history[1]", "history[3]"), True),
            (update.replace("history[1]", "history[3]"), True),
        ):
            (self.root / name).write_text(source, encoding="utf-8")
            self.assertEqual(VALIDATOR._guard_matches(self.root, "HEAD", {name}, guard), related, source)

    def test_docstring_only_edit_inside_replay_symbol_is_neutral(self) -> None:
        source = self.root / "src/durable_workflow/worker.py"
        source.write_text(
            source.read_text(encoding="utf-8").replace(
                "Replay durable history into a stable sequence.",
                "Reconstruct durable history for a query.",
            ),
            encoding="utf-8",
        )

        self.assertFalse(self._replay_guard_matches())

    def test_logic_edit_inside_replay_symbol_remains_related(self) -> None:
        source = self.root / "src/durable_workflow/worker.py"
        source.write_text(
            source.read_text(encoding="utf-8").replace(
                "return mode, tuple(history)",
                "return mode, list(history)",
            ),
            encoding="utf-8",
        )

        self.assertTrue(self._replay_guard_matches())

    def test_non_docstring_literal_edit_inside_replay_symbol_remains_related(self) -> None:
        source = self.root / "src/durable_workflow/worker.py"
        source.write_text(
            source.read_text(encoding="utf-8").replace(
                'mode = "replay-history"',
                'mode = "strict-replay-history"',
            ),
            encoding="utf-8",
        )

        self.assertTrue(self._replay_guard_matches())

    def test_unparseable_python_change_remains_related(self) -> None:
        source = self.root / "src/durable_workflow/worker.py"
        source.write_text(
            source.read_text(encoding="utf-8").replace(
                'mode = "replay-history"',
                'mode = "replay-history',
            ),
            encoding="utf-8",
        )

        self.assertTrue(self._replay_guard_matches())

    def test_edit_inside_command_payload_codec_is_related(self) -> None:
        source = self.root / "src/durable_workflow/worker.py"
        source.write_text(
            source.read_text(encoding="utf-8").replace(
                'return codec or "avro"',
                'return codec or "json"',
            ),
            encoding="utf-8",
        )

        self.assertTrue(self._guard_matches())


class OfficialCodecRunnerTest(unittest.TestCase):
    def test_source_root_selects_candidate_or_base_binding(self) -> None:
        with tempfile.TemporaryDirectory(prefix="regression-corpus-codec-runner-") as temporary:
            root = Path(temporary)
            fixture = root / "fixture.json"
            fixture.write_text(
                f"{json.dumps(_codec_fixture('base'), indent=2)}\n",
                encoding="utf-8",
            )
            results: dict[str, subprocess.CompletedProcess[str]] = {}
            for revision, encoded in (("candidate", "AA=="), ("base", "Ag==")):
                source = root / revision / "src/durable_workflow"
                source.mkdir(parents=True)
                (source / "__init__.py").write_text("", encoding="utf-8")
                (source / "_avro.py").write_text(
                    "VALUE_SCHEMA_FINGERPRINT_HEX = None\n"
                    f"def encode(value):\n    return {encoded!r}\n"
                    "def decode(wire):\n    return 0\n",
                    encoding="utf-8",
                )
                results[revision] = subprocess.run(
                    [
                        sys.executable,
                        str(CODEC_RUNNER),
                        "--source-root",
                        str(root / revision),
                        "--fixture",
                        str(fixture),
                    ],
                    check=False,
                    capture_output=True,
                    text=True,
                )

            self.assertEqual(results["candidate"].returncode, 0, results["candidate"].stderr)
            self.assertNotEqual(results["base"].returncode, 0, results["base"].stderr)

    def test_rejects_noncanonical_and_unsupported_protocol_versions(self) -> None:
        with tempfile.TemporaryDirectory(prefix="regression-corpus-codec-version-") as temporary:
            root = Path(temporary)
            source = root / "src/durable_workflow"
            source.mkdir(parents=True)
            (source / "__init__.py").write_text("", encoding="utf-8")
            (source / "_avro.py").write_text(
                "VALUE_SCHEMA_FINGERPRINT_HEX = None\n"
                "def encode(value):\n    return 'AA=='\n"
                "def decode(wire):\n    return 0\n",
                encoding="utf-8",
            )
            fixture_path = root / "fixture.json"
            for version in ("01", "v1", "avro-value-v1", "2"):
                with self.subTest(version=version):
                    fixture = _codec_fixture("version-alias")
                    fixture["protocol"]["version"] = version
                    fixture_path.write_text(
                        f"{json.dumps(fixture, indent=2)}\n",
                        encoding="utf-8",
                    )
                    result = subprocess.run(
                        [
                            sys.executable,
                            str(CODEC_RUNNER),
                            "--source-root",
                            str(root),
                            "--fixture",
                            str(fixture_path),
                        ],
                        check=False,
                        capture_output=True,
                        text=True,
                    )

                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(
                        "canonical version supported by the Python Avro binding",
                        result.stderr,
                    )


class PolicyEvolutionTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="regression-corpus-policy-")
        self.root = Path(self.temporary.name)
        self.policy = {
            "$schema": "https://durable-workflow.github.io/schemas/regression-corpus-policy-v1.json",
            "schema": "durable-workflow.regression-corpus-policy/v1",
            "repository": "sdk-python",
            "binding": "python",
            "categories": {
                "codec": {
                    "fixtures": [
                        {
                            "glob": "tests/fixtures/codec_regressions/*.json",
                            "format": "codec-regression-v1",
                        }
                    ],
                    "guards": [
                        {
                            "glob": "src/durable_workflow/serializer.py",
                            "content_patterns": [r"def encode\("],
                        }
                    ],
                }
            },
        }
        self._write_json("regression-corpus-policy.json", self.policy)
        base_fixture = _codec_fixture("base")
        base_fixture["bindings"] = ["php", "python"]
        self._write_json(
            "tests/fixtures/codec_regressions/base.json",
            base_fixture,
        )
        self._write_json(
            "tests/fixtures/codec_archive/preexisting.json",
            _codec_fixture("preexisting"),
        )
        candidate_failure = _codec_fixture("candidate-failure")
        candidate_failure["value"] = {"type": "long", "value": 2}
        candidate_failure["framing"]["wire_base64"] = "BA=="
        self._write_json(
            "tests/fixtures/codec_archive/candidate-failure.json",
            candidate_failure,
        )
        self._write_text(
            "src/durable_workflow/serializer.py",
            "def encode(value):\n    return value\n",
        )
        self.codec_runner = self.root / "codec-runner.py"
        self._write_text(
            "codec-runner.py",
            """\
import argparse
import json
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--source-root", type=Path, required=True)
parser.add_argument("--fixture", type=Path, required=True)
args = parser.parse_args()
identity = json.loads(args.fixture.read_text())["id"]
source = (args.source_root / "src/durable_workflow/serializer.py").read_text()
if identity == "candidate-failure":
    raise SystemExit(1)
if identity in {"preexisting", "unrelated"}:
    raise SystemExit(0)
raise SystemExit(0 if "return str(value)" in source else 1)
""",
        )
        self._git("init", "--quiet")
        self._git("add", ".")
        self._git(
            "-c",
            "user.name=Regression Corpus Test",
            "-c",
            "user.email=regression-corpus@example.invalid",
            "commit",
            "--quiet",
            "--message=baseline",
        )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def _git(self, *arguments: str) -> None:
        subprocess.run(
            ["git", *arguments],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        )

    def _write_json(self, relative_path: str, value: Any) -> None:
        path = self.root / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"{json.dumps(value, indent=2)}\n", encoding="utf-8")

    def _write_text(self, relative_path: str, value: str) -> None:
        path = self.root / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(value, encoding="utf-8")

    def _validate(self) -> dict[str, Any]:
        return VALIDATOR.validate(
            self.root,
            Path("regression-corpus-policy.json"),
            "HEAD",
            codec_runner_path=self.codec_runner,
        )

    def test_binary_base_asset_does_not_prevent_corpus_validation(self) -> None:
        asset = self.root / "assets/font.woff2"
        asset.parent.mkdir()
        data = b"wOF2\x00\xbc\xff\x80\r\n"
        asset.write_bytes(data)
        self._git("add", "assets/font.woff2")
        self._git(
            "-c", "user.name=Regression Corpus Test",
            "-c", "user.email=regression-corpus@example.invalid",
            "commit", "--quiet", "--message=binary-baseline",
        )

        result = self._validate()

        self.assertFalse(result["counts"]["codec"]["related_change"])
        self.assertEqual(VALIDATOR._ref_files(self.root, "HEAD")["assets/font.woff2"], data)

    def test_unchanged_crlf_fixture_keeps_exact_base_bytes(self) -> None:
        relative = "tests/fixtures/codec_regressions/base.json"
        fixture = self.root / relative
        data = fixture.read_bytes().replace(b"\n", b"\r\n")
        fixture.write_bytes(data)
        self._git("-c", "core.autocrlf=false", "add", relative)
        self._git(
            "-c", "user.name=Regression Corpus Test",
            "-c", "user.email=regression-corpus@example.invalid",
            "commit", "--quiet", "--message=crlf-baseline",
        )

        result = self._validate()

        self.assertFalse(result["counts"]["codec"]["related_change"])
        self.assertEqual(VALIDATOR._ref_files(self.root, "HEAD")[relative], data)

    def test_symbolic_base_ref_is_bound_to_its_complete_commit_identity(self) -> None:
        expected = VALIDATOR._run(["git", "rev-parse", "HEAD"], self.root).strip()

        result = self._validate()

        self.assertEqual(result["base_ref"], expected)

    def _add_avro_golden_to_base(
        self,
        malformed_wire: str | None = None,
        *,
        malformed_name: str | None = None,
    ) -> None:
        self.policy["categories"]["codec"]["fixtures"].append(
            {
                "glob": "schema/avro-value-v1-golden.json",
                "format": "avro-value-golden-v1",
            }
        )
        self._write_json("regression-corpus-policy.json", self.policy)
        golden = _avro_golden_fixture()
        if malformed_wire is not None:
            golden["malformed_frames"][0]["wire_base64"] = malformed_wire
        if malformed_name is not None:
            golden["malformed_frames"][0]["name"] = malformed_name
        self._write_json("schema/avro-value-v1-golden.json", golden)
        self._git("add", ".")
        self._git(
            "-c",
            "user.name=Regression Corpus Test",
            "-c",
            "user.email=regression-corpus@example.invalid",
            "commit",
            "--quiet",
            "--message=add-avro-golden-baseline",
        )

    def _write_malformed_golden_wire(self, wire: str) -> None:
        golden = _avro_golden_fixture()
        golden["malformed_frames"][0]["wire_base64"] = wire
        self._write_json("schema/avro-value-v1-golden.json", golden)

    def _write_malformed_golden_name(self, name: str) -> None:
        golden = _avro_golden_fixture()
        golden["malformed_frames"][0]["wire_base64"] = "JSUl"
        golden["malformed_frames"][0]["name"] = name
        self._write_json("schema/avro-value-v1-golden.json", golden)

    def _write_cross_format_codec_fixture(
        self,
        *,
        identity: str,
        value: dict[str, Any],
        wire_base64: str,
        operation: str,
        error: str | None,
    ) -> None:
        fixture = _codec_fixture(identity)
        fixture["protocol"] = {
            "codec": "avro",
            "schema": "durable_workflow.protocol.Value",
            "version": "1",
            "fingerprint": "e2a33dff55802237",
        }
        fixture["value"] = value
        fixture["framing"] = {
            "encoding": "avro-single-object",
            "wire_base64": wire_base64,
        }
        fixture["failure_policy"] = {"operation": operation, "error": error}
        self._write_json(
            f"tests/fixtures/codec_regressions/{identity}.json",
            fixture,
        )

    def test_fixture_selector_cannot_narrow_and_hide_deleted_evidence(self) -> None:
        self.policy["categories"]["codec"]["fixtures"][0]["glob"] = "tests/fixtures/codec_regressions/kept-*.json"
        self._write_json("regression-corpus-policy.json", self.policy)
        (self.root / "tests/fixtures/codec_regressions/base.json").unlink()

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "fixture selector was removed or narrowed",
        ):
            self._validate()

    def test_malformed_wire_migration_rejects_different_decoded_bytes(self) -> None:
        self._add_avro_golden_to_base("AR==")
        self._write_malformed_golden_wire("Ag==")

        with self.assertRaisesRegex(VALIDATOR.CorpusError, "immutable fixture file"):
            self._validate()

    def test_malformed_wire_migration_accepts_same_decoded_bytes(self) -> None:
        self._add_avro_golden_to_base("AR==")
        self._write_malformed_golden_wire("AQ==")

        result = self._validate()

        self.assertEqual(result["counts"]["codec"]["base"], result["counts"]["codec"]["current"])

    def test_malformed_wire_migration_rejects_invalid_base64_repair(self) -> None:
        self._add_avro_golden_to_base("%%%")
        self._write_malformed_golden_wire("JSUl")

        with self.assertRaisesRegex(VALIDATOR.CorpusError, "immutable fixture file"):
            self._validate()

    def test_malformed_name_migration_accepts_decoded_behavior_reclassification(self) -> None:
        self._add_avro_golden_to_base("JSUl", malformed_name="invalid_base64")
        self._write_malformed_golden_name("decoded_non_magic_bytes")

        result = self._validate()

        self.assertEqual(result["counts"]["codec"]["base"], result["counts"]["codec"]["current"])

    def test_malformed_name_migration_rejects_unrelated_reclassification(self) -> None:
        self._add_avro_golden_to_base("JSUl", malformed_name="invalid_base64")
        self._write_malformed_golden_name("unrelated_name")

        with self.assertRaisesRegex(VALIDATOR.CorpusError, "immutable fixture file"):
            self._validate()

    def test_guard_selector_cannot_narrow_and_hide_implementation_change(self) -> None:
        self.policy["categories"]["codec"]["guards"][0]["glob"] = "src/durable_workflow/serializer_safe.py"
        self._write_json("regression-corpus-policy.json", self.policy)
        self._write_text(
            "src/durable_workflow/serializer.py",
            "def encode(value):\n    return str(value)\n",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "guard selector was removed or narrowed",
        ):
            self._validate()

    def test_guard_content_patterns_cannot_narrow_implementation_coverage(self) -> None:
        self.policy["categories"]["codec"]["guards"][0]["content_patterns"] = [r"def decode\("]
        self._write_json("regression-corpus-policy.json", self.policy)
        self._write_text(
            "src/durable_workflow/serializer.py",
            "def encode(value):\n    return str(value)\n",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "guard selector was removed or narrowed",
        ):
            self._validate()

    def test_selector_expansion_does_not_turn_existing_file_into_growth(self) -> None:
        self.policy["categories"]["codec"]["fixtures"].append(
            {
                "glob": "tests/fixtures/codec_archive/*.json",
                "format": "codec-regression-v1",
            }
        )
        self._write_json("regression-corpus-policy.json", self.policy)
        self._write_text(
            "src/durable_workflow/serializer.py",
            "def encode(value):\n    return str(value)\n",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "newly added fixture",
        ):
            self._validate()

    def test_policy_only_selector_expansion_runs_candidate_binding(self) -> None:
        self.policy["categories"]["codec"]["fixtures"].append(
            {
                "glob": "tests/fixtures/codec_archive/preexisting.json",
                "format": "codec-regression-v1",
            }
        )
        self._write_json("regression-corpus-policy.json", self.policy)

        result = self._validate()

        self.assertEqual(result["counts"]["codec"]["added"], 0)
        self.assertFalse(result["counts"]["codec"]["related_change"])
        self.assertEqual(result["counts"]["codec"]["revision_verified"], 1)

    def test_policy_only_selector_expansion_rejects_candidate_failure(self) -> None:
        self.policy["categories"]["codec"]["fixtures"].append(
            {
                "glob": "tests/fixtures/codec_archive/candidate-failure.json",
                "format": "codec-regression-v1",
            }
        )
        self._write_json("regression-corpus-policy.json", self.policy)

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "does not pass on the candidate through the official Python binding",
        ):
            self._validate()

    def test_rename_into_selected_path_rejects_candidate_failure(self) -> None:
        source = "tests/fixtures/codec_archive/candidate-failure.json"
        destination = "tests/fixtures/codec_regressions/candidate-failure.json"
        self._git("mv", source, destination)

        changed, added = VALIDATOR._changed_paths(self.root, "HEAD")
        self.assertEqual(changed, {source, destination})
        self.assertEqual(added, set())
        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "does not pass on the candidate through the official Python binding",
        ):
            self._validate()

    def test_guarded_change_accepts_counterfactual_evidence(self) -> None:
        self._write_text(
            "src/durable_workflow/serializer.py",
            "def encode(value):\n    return str(value)\n",
        )
        self._write_json(
            "tests/fixtures/codec_regressions/new.json",
            _codec_fixture("new"),
        )

        result = self._validate()

        self.assertEqual(result["counts"]["codec"]["added"], 1)
        self.assertTrue(result["counts"]["codec"]["related_change"])
        self.assertEqual(result["counts"]["codec"]["revision_verified"], 1)

    def test_fixture_only_growth_runs_candidate_binding(self) -> None:
        self._write_json(
            "tests/fixtures/codec_regressions/unrelated.json",
            _codec_fixture("unrelated"),
        )

        result = self._validate()

        self.assertEqual(result["counts"]["codec"]["added"], 1)
        self.assertFalse(result["counts"]["codec"]["related_change"])
        self.assertEqual(result["counts"]["codec"]["revision_verified"], 1)

    def test_fixture_only_growth_rejects_candidate_failure(self) -> None:
        self._write_json(
            "tests/fixtures/codec_regressions/candidate-failure.json",
            _codec_fixture("candidate-failure"),
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "does not pass on the candidate through the official Python binding",
        ):
            self._validate()

    def test_guarded_growth_rejects_encode_reject_wire_only_variant(self) -> None:
        self._write_json(
            "tests/fixtures/codec_regressions/base.json",
            _encode_reject_fixture("base"),
        )
        self._git("add", ".")
        self._git(
            "-c",
            "user.name=Regression Corpus Test",
            "-c",
            "user.email=regression-corpus@example.invalid",
            "commit",
            "--quiet",
            "--message=encode-reject-baseline",
        )
        self._write_text(
            "src/durable_workflow/serializer.py",
            "def encode(value):\n    return str(value)\n",
        )
        self._write_json(
            "tests/fixtures/codec_regressions/wire-only-variant.json",
            _encode_reject_fixture(
                "wire-only-variant",
                wire_base64="Ag==",
            ),
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            self._validate()

    def test_unrelated_fixture_beside_counterfactual_evidence_is_rejected(self) -> None:
        self._write_text(
            "src/durable_workflow/serializer.py",
            "def encode(value):\n    return str(value)\n",
        )
        counterfactual = _codec_fixture("counterfactual")
        counterfactual["value"] = {"type": "long", "value": 2}
        counterfactual["framing"]["wire_base64"] = "BA=="
        self._write_json(
            "tests/fixtures/codec_regressions/counterfactual.json",
            counterfactual,
        )
        self._write_json(
            "tests/fixtures/codec_regressions/unrelated.json",
            _codec_fixture("unrelated"),
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "also passes on the defective base",
        ):
            self._validate()

    def test_guarded_change_rejects_fixture_that_fails_on_candidate(self) -> None:
        self._write_text(
            "src/durable_workflow/serializer.py",
            "def encode(value):\n    return str(value)\n",
        )
        self._write_json(
            "tests/fixtures/codec_regressions/candidate-failure.json",
            _codec_fixture("candidate-failure"),
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "does not pass on the candidate through the official Python binding",
        ):
            self._validate()

    def test_fixture_content_remains_immutable(self) -> None:
        fixture = _codec_fixture("base")
        fixture["framing"]["wire_base64"] = "BA=="
        self._write_json(
            "tests/fixtures/codec_regressions/base.json",
            fixture,
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "immutable fixture file",
        ):
            self._validate()

    def test_newer_protocol_can_explicitly_supersede_existing_evidence(self) -> None:
        self._write_text(
            "src/durable_workflow/serializer.py",
            "def encode(value):\n    return str(value)\n",
        )
        fixture = _codec_fixture("successor")
        fixture["protocol"]["version"] = "2"
        fixture["supersedes"] = ["base"]
        self._write_json(
            "tests/fixtures/codec_regressions/successor.json",
            fixture,
        )

        result = self._validate()

        self.assertEqual(result["counts"]["codec"]["added"], 1)
        self.assertTrue(result["counts"]["codec"]["related_change"])

    def _same_protocol_successor(self, revision: Any) -> None:
        self._write_text(
            "src/durable_workflow/serializer.py",
            "def encode(value):\n    return str(value)\n",
        )
        fixture = _codec_fixture("successor")
        fixture["framing"]["wire_base64"] = "Ag=="
        fixture["supersedes"] = ["base"]
        if revision is not None:
            fixture["fixture_revision"] = revision
        self._write_json("tests/fixtures/codec_regressions/successor.json", fixture)

    def test_same_protocol_supersession_requires_a_higher_fixture_revision(self) -> None:
        self._same_protocol_successor(None)
        with self.assertRaisesRegex(VALIDATOR.CorpusError, "lower fixture_revision of the same protocol"):
            self._validate()
        for invalid in (0, True, "2"):
            self._same_protocol_successor(invalid)
            with self.assertRaisesRegex(VALIDATOR.CorpusError, "fixture_revision must be a positive integer"):
                self._validate()

        self._same_protocol_successor(2)
        result = self._validate()

        self.assertEqual(result["counts"]["codec"]["added"], 1)

    def test_protocol_label_correction_needs_a_revision_bump_and_nothing_else(self) -> None:
        base = json.loads((self.root / "tests/fixtures/codec_regressions/base.json").read_text(encoding="utf-8"))
        self.assertTrue(VALIDATOR._protocol_label_correction(
            json.dumps(dict(base, protocol_version="1.21")).encode(),
            json.dumps(dict(base, protocol_version="1.20", fixture_revision=2)).encode(),
        ))
        for current in (
            dict(base, protocol_version="1.21", fixture_revision=2),
            dict(base, protocol_version="1.20"),
            dict(base, protocol_version="1.20", fixture_revision=2, id="other"),
        ):
            self.assertFalse(VALIDATOR._protocol_label_correction(
                json.dumps(dict(base, protocol_version="1.21")).encode(), json.dumps(current).encode(),
            ))

    def test_cross_format_round_trip_rewrap_cannot_satisfy_guarded_growth(self) -> None:
        self._add_avro_golden_to_base()
        self._write_text(
            "src/durable_workflow/serializer.py",
            "def encode(value):\n    return str(value)\n",
        )
        self._write_cross_format_codec_fixture(
            identity="rewrapped-long-seven",
            value={"type": "long", "value": "7"},
            wire_base64="wwHioz3/VYAiNwQO",
            operation="round_trip",
            error=None,
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            self._validate()

    def test_fixture_only_leading_zero_rewrap_cannot_increase_corpus(self) -> None:
        self._add_avro_golden_to_base()
        baseline = self._validate()
        self._write_cross_format_codec_fixture(
            identity="leading-zero-long-seven",
            value={"type": "long", "value": "7"},
            wire_base64="wwHioz3/VYAiNwQO",
            operation="round_trip",
            error=None,
        )
        fixture_path = self.root / "tests/fixtures/codec_regressions/leading-zero-long-seven.json"
        fixture = json.loads(fixture_path.read_text(encoding="utf-8"))
        fixture["protocol"]["version"] = "01"
        self._write_json(
            "tests/fixtures/codec_regressions/leading-zero-long-seven.json",
            fixture,
        )

        self.assertEqual(
            baseline["counts"]["codec"]["base"],
            baseline["counts"]["codec"]["current"],
        )
        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "protocol.version must be a canonical positive integer",
        ):
            self._validate()

    def test_cross_format_rejection_rewrap_cannot_satisfy_guarded_growth(self) -> None:
        self._add_avro_golden_to_base()
        self._write_text(
            "src/durable_workflow/serializer.py",
            "def encode(value):\n    return str(value)\n",
        )
        self._write_cross_format_codec_fixture(
            identity="rewrapped-short-frame",
            value={"type": "null"},
            wire_base64="wwE=",
            operation="decode_reject",
            error="invalid_payload_framing",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            self._validate()

    def test_empty_wire_rejection_rewrap_is_duplicate_semantic_evidence(self) -> None:
        self._add_avro_golden_to_base("", malformed_name="empty_blob")
        self._write_text(
            "src/durable_workflow/serializer.py",
            "def encode(value):\n    return str(value)\n",
        )
        self._write_cross_format_codec_fixture(
            identity="rewrapped-empty-blob",
            value={"type": "null"},
            wire_base64="",
            operation="decode_reject",
            error="invalid_payload_framing",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            self._validate()

    def test_equivalent_base64_wire_bytes_share_cross_format_identity(self) -> None:
        self._add_avro_golden_to_base()
        self._write_text(
            "src/durable_workflow/serializer.py",
            "def encode(value):\n    return str(value)\n",
        )
        self._write_cross_format_codec_fixture(
            identity="equivalent-base64-short-frame",
            value={"type": "null"},
            wire_base64="wwF=",
            operation="decode_reject",
            error="invalid_payload_framing",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "is not canonical base64",
        ):
            self._validate()

    def test_metadata_only_rewrap_keeps_the_same_semantic_identity(self) -> None:
        self._write_text(
            "src/durable_workflow/serializer.py",
            "def encode(value):\n    return str(value)\n",
        )
        duplicate = _codec_fixture("base")
        duplicate["id"] = "metadata-only-rewrap"
        duplicate["bindings"] = ["rust", "python", "php"]
        duplicate["protocol"]["codec"] = "renamed-codec"
        duplicate["protocol"]["schema"] = "renamed-schema"
        duplicate["protocol"]["version"] = "999"
        duplicate["protocol"]["fingerprint"] = "metadata-only"
        duplicate["framing"]["encoding"] = "renamed-encoding"
        self._write_json(
            "tests/fixtures/codec_regressions/metadata-only-rewrap.json",
            duplicate,
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            self._validate()

    def test_genuinely_new_cross_format_evidence_satisfies_guarded_growth(self) -> None:
        self._add_avro_golden_to_base()
        self._write_text(
            "src/durable_workflow/serializer.py",
            "def encode(value):\n    return str(value)\n",
        )
        self._write_cross_format_codec_fixture(
            identity="new-long-eight",
            value={"type": "long", "value": "8"},
            wire_base64="wwHioz3/VYAiNwQQ",
            operation="round_trip",
            error=None,
        )

        result = self._validate()

        self.assertEqual(result["counts"]["codec"]["added"], 1)
        self.assertTrue(result["counts"]["codec"]["related_change"])
        self.assertEqual(result["counts"]["codec"]["revision_verified"], 1)

    def _add_replay_cases_to_base(self) -> Path:
        old = "tests/fixtures/replay_regressions/old.json"
        self.policy["categories"]["replay"] = {
            "fixtures": [{"glob": "tests/fixtures/replay_regressions/*.json", "format": "replay-regression-v1"}],
            "guards": [{"glob": "src/durable_workflow/replay.py"}],
        }
        self._write_json("regression-corpus-policy.json", self.policy)
        self._write_json(old, _replay_fixture("old"))
        self._write_json("tests/fixtures/replay_regressions/kept.json", _replay_fixture("kept", "golden.other"))
        self._write_text("src/durable_workflow/replay.py", "def replay():\n    return 'old and new'\n")
        self._git("add", ".")
        self._git(
            "-c", "user.name=Regression Corpus Test", "-c", "user.email=regression-corpus@example.invalid",
            "commit", "--quiet", "--message=replay-baseline",
        )
        return self.root / old

    def test_a_case_can_be_retired(self) -> None:
        self._add_replay_cases_to_base().unlink()

        self.assertEqual(self._validate()["status"], "pass")

    def test_a_changed_replay_needs_a_new_case_also_when_one_is_retired(self) -> None:
        self._add_replay_cases_to_base().unlink()
        self._write_text("src/durable_workflow/replay.py", "def replay():\n    return 'new'\n")

        with self.assertRaisesRegex(VALIDATOR.CorpusError, "replay implementation changed"):
            self._validate()

        self._write_json("tests/fixtures/replay_regressions/new.json", _replay_fixture("new", "golden.new"))
        self.assertEqual(self._validate()["status"], "pass")

    def test_a_changed_replay_needs_no_new_case_when_none_goes(self) -> None:
        self._add_replay_cases_to_base()
        self._write_text("src/durable_workflow/replay.py", "def replay():\n    return 'new'\n")

        self.assertEqual(self._validate()["status"], "pass")

    def test_a_case_cannot_be_changed(self) -> None:
        old = self._add_replay_cases_to_base()
        changed = _replay_fixture("old")
        changed["expected"]["result"] = "hello Grace"
        old.write_text(json.dumps(changed), encoding="utf-8")

        with self.assertRaisesRegex(VALIDATOR.CorpusError, "was changed"):
            self._validate()

    def test_a_case_cannot_be_changed_under_another_file_name(self) -> None:
        self._add_replay_cases_to_base().unlink()
        changed = _replay_fixture("old")
        changed["expected"]["result"] = "hello Grace"
        self._write_json("tests/fixtures/replay_regressions/renamed.json", changed)

        with self.assertRaisesRegex(VALIDATOR.CorpusError, "old was moved or changed"):
            self._validate()

    def test_a_codec_case_stays(self) -> None:
        (self.root / "tests/fixtures/codec_regressions/base.json").unlink()

        with self.assertRaisesRegex(VALIDATOR.CorpusError, "was changed or removed"):
            self._validate()

    def test_module_level_change_alongside_ignored_symbol_still_requires_replay_case(self) -> None:
        real_policy = json.loads(POLICY.read_text(encoding="utf-8"))
        workflow_guard = next(
            guard
            for guard in real_policy["categories"]["replay"]["guards"]
            if guard["glob"] == "src/durable_workflow/workflow.py"
        )
        self.policy["categories"]["replay"] = {
            "fixtures": [{"glob": "tests/fixtures/replay_regressions/*.json", "format": "replay-regression-v1"}],
            "guards": [workflow_guard],
        }
        self._write_json("regression-corpus-policy.json", self.policy)
        self._write_json("tests/fixtures/replay_regressions/replay-base.json", _replay_fixture("replay-base"))
        self._write_text(
            "src/durable_workflow/workflow.py",
            "replay_limit = 10\n\n"
            "def apply_update(value):\n"
            "    return value\n",
        )
        self._git("add", ".")
        self._git(
            "-c", "user.name=Regression Corpus Test", "-c", "user.email=regression-corpus@example.invalid",
            "commit", "--quiet", "--message=workflow-guard-baseline",
        )

        # With a retired case, a changed replay requires a new one. Changing only the exempt symbol does not.
        (self.root / "tests/fixtures/replay_regressions/replay-base.json").unlink()
        self._write_text(
            "src/durable_workflow/workflow.py",
            "replay_limit = 10\n\n"
            "def apply_update(value):\n"
            "    return value + 1\n",
        )
        self.assertEqual(self._validate()["status"], "pass")

        # Changing the exempt symbol together with a module-level constant matching
        # the guard pattern must still require a new replay case (sdk-python#728).
        self._write_text(
            "src/durable_workflow/workflow.py",
            "replay_limit = 20\n\n"
            "def apply_update(value):\n"
            "    return value + 1\n",
        )
        with self.assertRaisesRegex(VALIDATOR.CorpusError, "replay implementation changed"):
            self._validate()

    def _recorded_run_fixture(self, workflow_id: str, run_id: str) -> dict[str, Any]:
        return {
            "recorded_by": {"sdk": "2.64.0", "server": "3.77.0"},
            "workflow": "recorded.sample",
            "arguments": [1],
            "workflow_id": workflow_id,
            "run_id": run_id,
            "status": "completed",
            "tasks": [{"events": 1, "started_at": "2026-12-23T17:42:52.416000Z", "commands": []}],
            "history": [{"sequence": 1, "event_type": "WorkflowStarted", "payload": {}}],
        }

    def _add_recorded_run_to_base(self) -> Path:
        recorded_path = "tests/fixtures/recorded_runs/sample.json"
        self.policy["categories"]["replay"] = {
            "fixtures": [
                {"glob": "tests/fixtures/replay_regressions/*.json", "format": "replay-regression-v1"},
                {"glob": "tests/fixtures/recorded_runs/*.json", "format": "recorded-run-v1"},
            ],
            "guards": [{"glob": "src/durable_workflow/replay.py"}],
        }
        self._write_json("regression-corpus-policy.json", self.policy)
        self._write_json("tests/fixtures/replay_regressions/kept.json", _replay_fixture("kept", "golden.other"))
        self._write_json(recorded_path, self._recorded_run_fixture("sample", "run-1"))
        self._write_text("src/durable_workflow/replay.py", "def replay():\n    return 'base'\n")
        self._git("add", ".")
        self._git(
            "-c", "user.name=Regression Corpus Test", "-c", "user.email=regression-corpus@example.invalid",
            "commit", "--quiet", "--message=recorded-run-baseline",
        )
        return self.root / recorded_path

    def test_recorded_run_can_be_retired_whole_but_cannot_be_changed(self) -> None:
        recorded_file = self._add_recorded_run_to_base()
        mutated = self._recorded_run_fixture("sample", "run-1")
        mutated["status"] = "cancelled"
        recorded_file.write_text(json.dumps(mutated), encoding="utf-8")

        with self.assertRaisesRegex(VALIDATOR.CorpusError, "was changed"):
            self._validate()

        # Retiring the whole file is allowed.
        recorded_file.unlink()
        self.assertEqual(self._validate()["status"], "pass")

        # Renaming + mutating the retired file is still refused.
        self._write_json("tests/fixtures/recorded_runs/renamed.json", mutated)
        with self.assertRaisesRegex(VALIDATOR.CorpusError, "was moved or changed"):
            self._validate()


if __name__ == "__main__":
    unittest.main()
