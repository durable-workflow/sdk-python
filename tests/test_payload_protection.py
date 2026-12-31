from __future__ import annotations

import base64
import hashlib
import io
import json
import pickle
from pathlib import Path

import pytest
from fastavro import parse_schema, schemaless_reader, schemaless_writer

from durable_workflow import _avro, _payload_protection, serializer
from durable_workflow._payload_protection import BoundPayloadProtection, PayloadProtection, ProtectionContext
from durable_workflow.errors import PayloadProtectionError
from durable_workflow.external_storage import ExternalPayloadIntegrityError, LocalFilesystemExternalStorage

nacl_bindings = pytest.importorskip("nacl.bindings")

# Exact reference vector from durable-workflow/.github at 8318ccb999029b8e538a4a5d3e02b24ddcfb7db5.
VECTOR = json.loads((Path(__file__).parent / "fixtures/payload-protection-v1.json").read_text())["vectors"][0]
KEY_ID = VECTOR["key_id"]
KEY = bytes.fromhex(VECTOR["key_hex"])
NONCE = bytes.fromhex(VECTOR["nonce_hex"])
CONTEXT = ProtectionContext(VECTOR["namespace"], VECTOR["boundary_kind"])
EXPECTED = VECTOR["outer_single_object_base64"]
SCHEMA = parse_schema({
    "type": "record", "name": "ProtectedValue", "namespace": "durable_workflow.protocol",
    "fields": [
        {"name": "dw_protected", "type": "int"}, {"name": "alg", "type": "string"},
        {"name": "key_id", "type": "string"}, {"name": "nonce", "type": "bytes"},
        {"name": "ciphertext", "type": "bytes"},
    ],
})
FRAME_HEADER = _avro.SINGLE_OBJECT_MAGIC + _avro.PROTECTED_VALUE_SCHEMA_FINGERPRINT


def _field_values(blob=EXPECTED):
    frame = io.BytesIO(base64.b64decode(blob)[len(FRAME_HEADER):])
    fields = schemaless_reader(frame, SCHEMA)
    assert frame.read() == b""
    return fields


def _encode_fields(**changes):
    raw = io.BytesIO()
    raw.write(FRAME_HEADER)
    schemaless_writer(raw, SCHEMA, _field_values() | changes)
    return base64.b64encode(raw.getvalue()).decode("ascii")


def test_matches_the_shared_avro_xchacha20_vector(monkeypatch):
    writer = PayloadProtection({KEY_ID: KEY}, active_key_id=KEY_ID)
    monkeypatch.setattr(_payload_protection.secrets, "token_bytes", lambda size: NONCE[:size])
    assert CONTEXT._aad(KEY_ID).hex() == VECTOR["aad_hex"]
    assert base64.b64decode(_avro.encode(VECTOR["value_json"])).hex() == VECTOR["inner_plain_value_hex"]
    blob = writer.protect(VECTOR["value_json"], CONTEXT)
    assert blob == EXPECTED
    assert _field_values(blob)["ciphertext"].hex() == VECTOR["ciphertext_and_tag_hex"]
    assert len(base64.b64decode(blob)) == VECTOR["decoded_outer_single_object_bytes"]
    assert len(blob.encode("ascii")) == VECTOR["external_object_ascii_bytes"]
    assert hashlib.sha256(blob.encode("ascii")).hexdigest() == VECTOR["external_object_sha256"]
    assert writer.open(blob, CONTEXT) == VECTOR["value_json"]


@pytest.mark.parametrize("changes", [
    {"dw_protected": 2},
    {"alg": "XCHACHA20POLY1305-IETF"},
    {"key_id": " leading space"},
    {"nonce": b"short"},
    {"ciphertext": b"no tag"},
])
def test_malformed_envelopes_are_refused_before_key_lookup(changes):
    reader = PayloadProtection({}, allow_plaintext=True)
    with pytest.raises(PayloadProtectionError, match="^payload_envelope_unsupported$"):
        reader.open(_encode_fields(**changes), CONTEXT)


def test_refuses_missing_keys_and_authentication_failures_in_migration_mode():
    with pytest.raises(PayloadProtectionError, match="^payload_key_unavailable$"):
        PayloadProtection({}, allow_plaintext=True).open(EXPECTED, CONTEXT)

    reader = PayloadProtection({KEY_ID: KEY}, allow_plaintext=True)
    with pytest.raises(PayloadProtectionError, match="^payload_authentication_failed$"):
        PayloadProtection({KEY_ID: bytes(32)}).open(EXPECTED, CONTEXT)
    for wrong_context in (
        ProtectionContext(CONTEXT.namespace + " ", CONTEXT.kind),
        ProtectionContext(CONTEXT.namespace, "activity_result"),
    ):
        with pytest.raises(PayloadProtectionError, match="^payload_authentication_failed$"):
            reader.open(EXPECTED, wrong_context)

    ciphertext = _field_values()["ciphertext"]
    changed = bytes([ciphertext[0] ^ 1]) + ciphertext[1:]
    with pytest.raises(PayloadProtectionError, match="^payload_authentication_failed$"):
        reader.open(_encode_fields(ciphertext=changed), CONTEXT)


@pytest.mark.parametrize("frame", [
    FRAME_HEADER + b"wrong fingerprint",
    bytes.fromhex(VECTOR["inner_plain_value_hex"]) + b"trailing",
    bytes.fromhex(VECTOR["inner_plain_value_hex"])[:-1],
])
def test_authentication_does_not_admit_a_malformed_inner_value(frame):
    reader = PayloadProtection({KEY_ID: KEY}, allow_plaintext=True)
    ciphertext = nacl_bindings.crypto_aead_xchacha20poly1305_ietf_encrypt(frame, CONTEXT._aad(KEY_ID), NONCE, KEY)
    with pytest.raises(PayloadProtectionError, match="^payload_plaintext_invalid$"):
        reader.open(_encode_fields(ciphertext=ciphertext), CONTEXT)


def test_plain_reader_uses_the_fingerprint_instead_of_marker_like_map_keys():
    value = {"dw_protected": 1, "alg": "xchacha20poly1305-ietf", "key_id": KEY_ID}
    plain = _avro.encode(value)
    assert _avro.decode(plain) == value
    assert PayloadProtection({}, allow_plaintext=True).open(plain, CONTEXT) == value
    with pytest.raises(PayloadProtectionError, match="^payload_protection_required$"):
        PayloadProtection({}).open(plain, CONTEXT)
    with pytest.raises(PayloadProtectionError, match="^payload_envelope_unsupported$"):
        _avro.decode(EXPECTED)


def test_key_rotation_reads_original_bytes_and_retains_immutable_local_configuration():
    writer_keys = {KEY_ID: KEY, "next": bytes(range(32, 64))}
    writer = PayloadProtection(writer_keys, active_key_id="next")
    writer_keys.clear()
    value = {"min": -(2**63), "max": 2**63 - 1, "none": None, "data": b"bytes", "name": "café"}
    first = writer.protect(value, CONTEXT)
    second = writer.protect(value, CONTEXT)
    assert _field_values(first)["key_id"] == "next"
    assert _field_values(first)["nonce"] != _field_values(second)["nonce"]
    assert writer.open(first, CONTEXT) == value
    assert writer.open(EXPECTED, CONTEXT) == VECTOR["value_json"]
    assert KEY.hex() not in repr(writer)
    with pytest.raises(TypeError, match="cannot be serialized"):
        pickle.dumps(writer)


def test_protected_base64_and_datum_have_no_trailing_bytes():
    reader = PayloadProtection({KEY_ID: KEY}, allow_plaintext=True)
    for malformed in (EXPECTED + "\n", base64.b64encode(base64.b64decode(EXPECTED) + b"\x00").decode("ascii")):
        with pytest.raises(PayloadProtectionError, match="^payload_envelope_unsupported$"):
            reader.open(malformed, CONTEXT)


def test_size_and_integrity_cover_canonical_base64_before_external_decrypt(tmp_path, monkeypatch):
    monkeypatch.setattr(_payload_protection.secrets, "token_bytes", lambda size: NONCE[:size])
    writer = BoundPayloadProtection(PayloadProtection({KEY_ID: KEY}, active_key_id=KEY_ID), CONTEXT)
    storage = LocalFilesystemExternalStorage(tmp_path)
    value = VECTOR["value_json"]
    inline = serializer.external_storage_envelope(
        value, external_storage=storage, threshold_bytes=len(EXPECTED), protection=writer,
    )
    assert inline == {"codec": "avro", "blob": EXPECTED}
    external = serializer.external_storage_envelope(
        value, external_storage=storage, threshold_bytes=len(EXPECTED) - 1, protection=writer,
    )
    reference = external["external_storage"]
    assert reference["size_bytes"] == VECTOR["external_object_ascii_bytes"]
    assert reference["sha256"] == VECTOR["external_object_sha256"]
    assert storage.get(reference["uri"]) == EXPECTED.encode("ascii")
    assert serializer.decode_envelope(external, external_storage=storage, protection=writer) == value

    without_key = BoundPayloadProtection(PayloadProtection({}), CONTEXT)
    wrong_hash = external | {"external_storage": reference | {"sha256": "0" * 64}}
    with pytest.raises(ExternalPayloadIntegrityError, match="hash does not match"):
        serializer.decode_envelope(wrong_hash, external_storage=storage, protection=without_key)
    ambiguous = external | {"blob": EXPECTED}
    with pytest.raises(PayloadProtectionError, match="^payload_envelope_unsupported$"):
        serializer.decode_envelope(ambiguous, external_storage=storage, protection=writer)


def test_envelope_batch_preserves_order_and_rejects_unencoded_cleartext_null():
    protection = BoundPayloadProtection(PayloadProtection({KEY_ID: KEY}, active_key_id=KEY_ID), CONTEXT)
    values = [None, -7, "café", {"k": [False, b"bytes"]}]
    envelopes = serializer.envelope_many(values, protection=protection)
    assert serializer.decode_envelopes(envelopes, protection=protection) == values
    with pytest.raises(PayloadProtectionError, match="^payload_protection_required$"):
        serializer.decode_envelopes([{"codec": "avro", "blob": None}], protection=protection)


def test_a_frame_cut_anywhere_is_refused():
    reader = PayloadProtection({KEY_ID: KEY}, allow_plaintext=True)
    frame = base64.b64decode(EXPECTED)
    for size in range(len(frame)):
        with pytest.raises(PayloadProtectionError, match="^payload_envelope_unsupported$"):
            reader.open(base64.b64encode(frame[:size]).decode("ascii"), CONTEXT)


@pytest.mark.parametrize("length", [b"\x01", b"\xff" * 9 + b"\x01", b"\xff" * 10 + b"\x01"])
def test_an_impossible_length_is_refused(length):
    reader = PayloadProtection({KEY_ID: KEY}, allow_plaintext=True)
    start = _payload_protection._PROTECTED_FRAME
    blob = base64.b64encode(start + length + base64.b64decode(EXPECTED)[len(start) + 1:]).decode("ascii")
    with pytest.raises(PayloadProtectionError, match="^payload_envelope_unsupported$"):
        reader.open(blob, CONTEXT)


RECORDED = json.loads((Path(__file__).parent / "fixtures/payload-protection-fastavro-frames.json").read_text())


@pytest.mark.parametrize("frame", RECORDED["frames"], ids=lambda frame: frame["boundary_kind"])
def test_frames_that_fastavro_wrote_are_read_and_written_alike(frame, monkeypatch):
    key_id, context = frame["key_id"], ProtectionContext(RECORDED["namespace"], frame["boundary_kind"])
    protection = PayloadProtection({key_id: bytes.fromhex(RECORDED["key_hex"])}, active_key_id=key_id)
    assert protection.open(frame["blob"], context) == RECORDED["value"]
    monkeypatch.setattr(_payload_protection.secrets, "token_bytes", lambda size: bytes.fromhex(RECORDED["nonce_hex"]))
    assert protection.protect(RECORDED["value"], context) == frame["blob"]
