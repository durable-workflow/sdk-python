"""Optional Avro JSON payloads (server#1598, the cross-SDK design on server#1598).

The codec vectors are ``tests/Fixtures/Codec/avro-json-value-v1.json`` and
``avro-json-value-v2.json`` from durable-workflow/server, vendored byte for
byte to ``tests/fixtures/avro_json/`` and pinned by SHA-256:

- v1, last changed in dadc8e016634b5acc52d6dfe80f44b8ab234a5e8: 26 valid
  datums with their exact wire bytes and 40 refusals with the server's error
  names. Its map entries are in UTF-8 key order.
- v2, from server main at e40083a24c2a14d204fa54ec99d879b805beec06
  (server#1795, server#1794): the same cases with map entries in member
  order, plus ``map-member-order-kept`` and ``map-sorted-members``; 28 valid
  and 40 invalid. The codec matches v2 byte for byte in both directions.

The transport tests drive the public client and worker methods against a fake
Server and read the request bodies on the wire: each covered route sends Avro
JSON only with the opt-in and its advertised discovery member, everything else
stays binary, a ``422 unsupported_payload_codec`` is resent once as binary, and
every Avro JSON payload in an answer reaches the SDK as canonical binary.
"""
from __future__ import annotations

import base64
import hashlib
import json
from collections.abc import Callable
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

from durable_workflow import (
    Client,
    PayloadProtection,
    Worker,
    _avro,
    _avro_json,
    _avro_json_transport,
    serializer,
    workflow,
)
from durable_workflow.errors import DurableWorkflowError, ServerError
from durable_workflow.sync import Client as SyncClient
from durable_workflow.workflow import WorkflowContext
from tests.fake_server import lease_renewal
from tests.test_worker import compatible_cluster_info

FIXTURE = Path(__file__).parent / "fixtures" / "avro_json" / "avro-json-value-v1.json"
SOURCE_COMMIT = "dadc8e016634b5acc52d6dfe80f44b8ab234a5e8"
SOURCE_SHA256 = "4e92cd40b63e946b6761ea5ca8fc85257ebe92df7af665e1e52f803b1e7e606f"
V2_FIXTURE = Path(__file__).parent / "fixtures" / "avro_json" / "avro-json-value-v2.json"
V2_SOURCE_COMMIT = "e40083a24c2a14d204fa54ec99d879b805beec06"
V2_SOURCE_SHA256 = "974c20d169f5c5927df2ef8f7da0d8cb62e35c403a589b6d3329d467e5361626"
# v1 cases whose wire bytes are in UTF-8 key order while their JSON members are
# not. A member-order reader decodes them to equal values, with other bytes.
V1_SORTED_WIRE = frozenset({"nested-map-reversed"})
TOKEN = "0123456789abcdef0123456789abcdef"
ADVERTISED = {"supported": True, "version": 1}
ADVERTISED_V2 = {"supported": True, "version": 2}
RESPONSES_V1 = "avro_json_workflow_task_responses_v1"
INGRESS_MEMBERS = (
    _avro_json_transport.SIGNAL_INPUT,
    _avro_json_transport.SELECTED_RUN_SIGNAL_INPUT,
    _avro_json_transport.SIGNAL_WITH_START_INPUT,
    _avro_json_transport.UPDATE_INPUT,
    _avro_json_transport.MESSAGE_STREAM_INPUT,
    _avro_json_transport.ACTIVITY_WORKER_INPUT,
    _avro_json_transport.WORKFLOW_WORKER_INPUT,
)


def vectors() -> dict[str, Any]:
    return json.loads(FIXTURE.read_bytes())


def v2_vectors() -> dict[str, Any]:
    return json.loads(V2_FIXTURE.read_bytes())


# Codec ----------------------------------------------------------------------


def test_the_vendored_vectors_are_the_pinned_server_file() -> None:
    assert len(SOURCE_COMMIT) == 40
    assert hashlib.sha256(FIXTURE.read_bytes()).hexdigest() == SOURCE_SHA256
    document = vectors()
    assert document["protocol"] == {"codec": "avro", "fingerprint": _avro.VALUE_SCHEMA_FINGERPRINT_HEX}
    assert (len(document["valid"]), len(document["invalid"])) == (26, 40)


def test_the_vendored_v2_vectors_are_the_pinned_server_file() -> None:
    assert len(V2_SOURCE_COMMIT) == 40
    assert hashlib.sha256(V2_FIXTURE.read_bytes()).hexdigest() == V2_SOURCE_SHA256
    document = v2_vectors()
    assert document["fixture_schema"] == "durable-workflow.server-parity-avro-json-value/v2"
    assert document["protocol"] == {"codec": "avro", "fingerprint": _avro.VALUE_SCHEMA_FINGERPRINT_HEX}
    assert (len(document["valid"]), len(document["invalid"])) == (28, 40)
    v1 = vectors()
    assert [case["id"] for case in document["invalid"]] == [case["id"] for case in v1["invalid"]]
    v1_valid = {case["id"]: case for case in v1["valid"]}
    changed = {case["id"] for case in document["valid"]
               if case["id"] in v1_valid and case != v1_valid[case["id"]]}
    assert changed == V1_SORTED_WIRE
    assert {case["id"] for case in document["valid"]} - set(v1_valid) == {
        "map-member-order-kept", "map-sorted-members"}


@pytest.mark.parametrize("case", vectors()["valid"], ids=lambda case: case["id"])
def test_valid_vectors_convert_both_ways(case: dict[str, Any]) -> None:
    wire = case["wire_base64"]
    if case["id"] in V1_SORTED_WIRE:
        # v1 pins UTF-8 key order bytes for JSON whose members are not sorted.
        # Since server#1794 a reader keeps member order (v2 pins those bytes),
        # so this case decodes to an equal value with the entries reordered.
        for blob in (_avro_json.transcode(case["avro_json"]),
                     _avro_json.datum_to_blob(json.loads(case["avro_json"]))):
            assert blob != wire and _avro.decode(blob) == _avro.decode(wire)
    else:
        # Avro JSON text -> exact wire bytes, as the server reads it.
        assert _avro_json.transcode(case["avro_json"]) == wire
        assert _avro_json.transcode(case["avro_json"].encode("utf-8")) == wire
        # The response path reads a datum `json` already parsed.
        assert _avro_json.datum_to_blob(json.loads(case["avro_json"])) == wire
    # Wire bytes -> an Avro JSON datum with the same structure, which reads back
    # to the same wire bytes.
    datum = _avro_json.blob_to_datum(wire)
    assert _same(datum, json.loads(case["avro_json"]))
    assert _avro_json.transcode(json.dumps(datum)) == wire
    assert _avro_json.transcode(json.dumps(datum, ensure_ascii=False)) == wire


def _same(left: Any, right: Any) -> bool:
    """JSON structure equality that keeps the numeric kind of each branch."""
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(_same(left[key], right[key]) for key in left)
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(map(_same, left, right))
    if isinstance(left, float) or isinstance(right, float):
        # A double may be spelled as an integer ("7"); -0.0 keeps its sign.
        return float(left) == float(right) and str(float(left))[0] == str(float(right))[0]
    return type(left) is type(right) and left == right


@pytest.mark.parametrize("case", vectors()["invalid"], ids=lambda case: case["id"])
def test_invalid_vectors_are_refused_with_the_servers_error(case: dict[str, Any]) -> None:
    with pytest.raises(_avro_json.AvroJsonError) as refusal:
        _avro_json.transcode(case["avro_json"])
    assert refusal.value.code == case["error"]


def _same_in_order(left: Any, right: Any) -> bool:
    """`_same`, and every JSON object's members in the same order."""
    if isinstance(left, dict) and isinstance(right, dict):
        return list(left) == list(right) and all(_same_in_order(left[key], right[key]) for key in left)
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(map(_same_in_order, left, right))
    return _same(left, right)


@pytest.mark.parametrize("case", v2_vectors()["valid"], ids=lambda case: case["id"])
def test_v2_vectors_convert_both_ways_in_member_order(case: dict[str, Any]) -> None:
    wire = case["wire_base64"]
    # Avro JSON -> the exact stored bytes, map entries in member order.
    assert _avro_json.transcode(case["avro_json"]) == wire
    assert _avro_json.transcode(case["avro_json"].encode("utf-8")) == wire
    # The response normalizer's path: a datum `json` already parsed.
    assert _avro_json.datum_to_blob(json.loads(case["avro_json"])) == wire
    assert _avro_json_transport.normalize({"codec": "avro-json", "value": json.loads(case["avro_json"])}) == {
        "codec": "avro", "blob": wire}
    # Wire bytes -> Avro JSON members in entry order, which read back to the
    # same bytes.
    datum = _avro_json.blob_to_datum(wire)
    assert _same_in_order(datum, json.loads(case["avro_json"]))
    assert _avro_json.transcode(json.dumps(datum)) == wire
    # A Python dict written by the SDK's binary codec gives the same bytes.
    assert _avro.encode(_avro.decode(wire)) == wire


@pytest.mark.parametrize("case", v2_vectors()["invalid"], ids=lambda case: case["id"])
def test_invalid_v2_vectors_are_refused_with_the_servers_error(case: dict[str, Any]) -> None:
    with pytest.raises(_avro_json.AvroJsonError) as refusal:
        _avro_json.transcode(case["avro_json"])
    assert refusal.value.code == case["error"]


def test_the_codec_keeps_the_servers_bounds() -> None:
    nested: Any = None
    for _ in range(65):
        nested = [nested]
    with pytest.raises(_avro_json.AvroJsonError, match="depth_limit"):
        _avro_json.blob_to_datum(_avro.encode(nested))
    with pytest.raises(_avro_json.AvroJsonError, match="value_limit"):
        _avro_json.blob_to_datum(_avro.encode([None] * _avro_json.MAX_VALUES))
    assert _avro_json.blob_to_datum(_avro.encode([None] * (_avro_json.MAX_VALUES - 1)))
    text = json.dumps(_avro_json.blob_to_datum(_avro.encode(nested[0])))
    assert _avro_json.transcode(text) == _avro.encode(nested[0])
    with pytest.raises(_avro_json.AvroJsonError, match="depth_limit"):
        _avro_json.transcode(json.dumps({"value": {"durable_workflow.protocol.ArrayValue": {"items": [
            json.loads(text)]}}}))
    with pytest.raises(_avro_json.AvroJsonError, match="input_size"):
        _avro_json.transcode('{"value":null}', max_payload_bytes=8)


def test_frames_that_are_not_one_plain_value_stay_binary() -> None:
    nan = base64.b64decode(_avro.encode(1.5))[:-8] + b"\x00\x00\x00\x00\x00\x00\xf8\x7f"
    protected = base64.b64encode(b"\xc3\x01" + bytes.fromhex("0ba70c3fd6c311ca") + b"\x00").decode()
    for blob in (base64.b64encode(nan).decode(), protected, "not base64", _avro.encode("x")[:-4]):
        with pytest.raises(ValueError):
            _avro_json.blob_to_datum(blob)


def test_maps_keep_their_order_both_ways() -> None:
    value = {"é": 1, "b": [None, {"z": 0, "y": 1}], "01": 2.5, "a": b"\x00\xff"}
    datum = _avro_json.blob_to_datum(_avro.encode(value))
    entries = datum["value"]["durable_workflow.protocol.MapValue"]["entries"]
    assert list(entries) == ["é", "b", "01", "a"]
    inner = entries["b"]["value"]["durable_workflow.protocol.ArrayValue"]["items"][1]
    assert list(inner["value"]["durable_workflow.protocol.MapValue"]["entries"]) == ["z", "y"]
    blob = _avro_json.datum_to_blob(datum)
    assert blob == _avro.encode(value) == _avro_json.transcode(json.dumps(datum))
    assert blob != _avro.encode(dict(sorted(value.items())))
    assert list(_avro.decode(blob)) == ["é", "b", "01", "a"]


def test_a_repeated_stored_key_reads_as_binary_readers_read_it() -> None:
    # Two entries "k" (1, then 2) and then "a": the key keeps its first
    # position with its last value, as the response contract says.
    entries = b"\x02k\x04\x02" + b"\x02k\x04\x04" + b"\x02a\x04\x06"
    frame = b"\xc3\x01" + _avro.VALUE_SCHEMA_FINGERPRINT + b"\x0e\x06" + entries + b"\x00"
    blob = base64.b64encode(frame).decode()
    assert list(_avro.decode(blob).items()) == [("k", 2), ("a", 3)]
    datum = _avro_json.blob_to_datum(blob)
    assert list(datum["value"]["durable_workflow.protocol.MapValue"]["entries"]) == ["k", "a"]
    assert _avro_json.datum_to_blob(datum) == _avro.encode({"k": 2, "a": 3})


@pytest.mark.parametrize("datum", [
    {"value": {"durable_workflow.protocol.LongValue": {"long": True}}},
    {"value": {"durable_workflow.protocol.LongValue": {"long": 2**63}}},
    {"value": {"durable_workflow.protocol.DoubleValue": {"double": float("inf")}}},
    {"value": {"durable_workflow.protocol.DoubleValue": {"double": 10**400}}},
    {"value": {"durable_workflow.protocol.BooleanValue": {"boolean": 1}}},
    {"value": {"durable_workflow.protocol.BytesValue": {"bytes": "Ā"}}},
    {"value": {"durable_workflow.protocol.StringValue": {"string": "\udc00"}}},
    {"value": {"durable_workflow.protocol.MapValue": {"entries": {"\ud800": {"value": None}}}}},
    {"value": {"durable_workflow.protocol.MapValue": {"entries": []}}},
    {"value": {"LongValue": {"long": 7}}},
    {"value": None, "other": None},
    {"value": {"durable_workflow.protocol.LongValue": {"long": 7, "other": 1}}},
    [],
])
def test_a_parsed_datum_is_checked_before_it_is_encoded(datum: Any) -> None:
    with pytest.raises(_avro_json.AvroJsonError):
        _avro_json.datum_to_blob(datum)


# Fake Server ----------------------------------------------------------------


class FakeServer:
    """Records each request body and answers the routes these tests use."""

    def __init__(
        self, members: tuple[str, ...] = INGRESS_MEMBERS, *, responses: tuple[int, ...] = (1, 2),
    ) -> None:
        self.members = set(members)
        # Versions of the W2 descriptor advertised: (1, 2) is Native 3.57.0
        # and later, (1,) is 3.55.0 and 3.56.0.
        self.responses = responses
        self.registration: dict[str, Any] = {}
        self.requests: list[tuple[str, str, Any]] = []
        self.refuse: Callable[[str, Any], httpx.Response | None] = lambda path, body: None
        self.answers: dict[str, Any] = {}

    def cluster_info(self) -> dict[str, Any]:
        info = compatible_cluster_info()
        capabilities: dict[str, Any] = {"signal_with_start": True}
        capabilities.update({member: dict(ADVERTISED) for member in self.members})
        info["capabilities"] = capabilities
        info["control_plane"]["request_contract"]["operations"] = {  # type: ignore[index]
            "update": {"fields": {"wait_for": {"canonical_values": ["accepted", "completed"]}}},
        }
        server_capabilities = info["worker_protocol"]["server_capabilities"]  # type: ignore[index]
        if 1 in self.responses:
            server_capabilities[RESPONSES_V1] = dict(ADVERTISED)
        if 2 in self.responses:
            server_capabilities[_avro_json_transport.WORKFLOW_TASK_RESPONSES] = dict(ADVERTISED_V2)
        return info

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/api")
        body = json.loads(request.content) if request.content else None
        self.requests.append((request.method, path, body))
        if path == "/cluster/info":
            return httpx.Response(200, json=self.cluster_info())
        refusal = self.refuse(path, body)
        if refusal is not None:
            return refusal
        if path == "/worker/register":
            return httpx.Response(201, json={
                "registered": True, "worker_id": body["worker_id"], "namespace": "default",
                "task_queue": body["task_queue"], "runtime": "python",
                "capabilities": body.get("capabilities", []), "registration_token": TOKEN,
                "server_capabilities": self.cluster_info()["worker_protocol"]["server_capabilities"],
                **self.registration,
            })
        if path in self.answers:
            return httpx.Response(200, json=self.answers[path])
        if path.endswith("/renew-lease"):
            claim = self.answers["/worker/activity-tasks/poll"]
            admission = self.answers.get(path.replace("/renew-lease", "/admit"), {})
            polled = datetime.fromisoformat(claim["server_time"].replace("Z", "+00:00"))
            return httpx.Response(200, json=lease_renewal(
                claim["task"], server_time=(polled + timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                lease_expires_at=admission.get("lease_expires_at"),
            ))
        if path.startswith("/workflows") and path.endswith("/query/status"):
            return httpx.Response(200, json={"result": None})
        if path == "/workflows":
            return httpx.Response(201, json={"workflow_id": body["workflow_id"], "run_id": "run-1",
                                             "workflow_type": body["workflow_type"]})
        return httpx.Response(200, json={"recorded": True, "workflow_id": "wf", "run_id": "run-1"})

    def bodies(self, suffix: str) -> list[Any]:
        return [body for _, path, body in self.requests if path.endswith(suffix)]


def client_for(server: FakeServer, **options: Any) -> Client:
    client = Client("http://fake.invalid", token="t", **options)
    client._http = httpx.AsyncClient(base_url="http://fake.invalid", transport=httpx.MockTransport(server.handle))
    return client


def is_json(envelope: Any) -> bool:
    return isinstance(envelope, dict) and envelope.get("codec") == "avro-json" and set(envelope) == {"codec", "value"}


def is_binary(envelope: Any) -> bool:
    return _avro_json.is_binary_envelope(envelope)


def decoded(envelope: Any) -> Any:
    if is_json(envelope):
        return _avro.decode(_avro_json.datum_to_blob(envelope["value"]))
    return _avro.decode(envelope["blob"])


# Route table ----------------------------------------------------------------

ARGS = [{"z": 1, "a": [True, 2.5, b"\x00", "é"]}]


async def _client_routes(client: Client) -> dict[str, Any]:
    """Call every covered client route once, returning each request's body."""
    await client.signal_workflow("wf", "go", args=ARGS)
    await client.signal_workflow("wf", "go", args=ARGS, run_id="run-1")
    await client.signal_with_start("wf", "go", workflow_type="t", task_queue="q", input=ARGS, signal_args=ARGS)
    await client.update_workflow("wf", "approve", args=ARGS)
    await client.append_message_stream("wf", "inbox", "m-1", args=ARGS)
    return {}


async def _worker_routes(client: Client) -> None:
    owner = {"activity_attempt_id": "a-1", "lease_owner": "w"}
    await client.complete_activity_task(task_id="t-1", result=ARGS, **owner)
    await client.fail_activity_task(task_id="t-1", message="boom", details=ARGS, **owner)
    await client.heartbeat_activity_task(task_id="t-1", details=serializer.envelope(ARGS), **owner)
    commands = [
        {"type": "schedule_activity", "activity_type": "a", "arguments": serializer.envelope(ARGS)},
        {"type": "record_side_effect", "result": serializer.encode(ARGS)},
        {"type": "start_timer", "delay_seconds": 1, "result": serializer.envelope(ARGS)},
        {"type": "complete_workflow", "result": serializer.envelope(ARGS)},
    ]
    await client.complete_workflow_task(task_id="wt-1", lease_owner="w", workflow_task_attempt=1, commands=commands)
    await client.complete_query_task(query_task_id="q-1", lease_owner="w", query_task_attempt=1, result=ARGS)


ROUTES = [
    ("/wf/signal/go", ("input",), _avro_json_transport.SIGNAL_INPUT),
    ("/runs/run-1/signal/go", ("input",), _avro_json_transport.SELECTED_RUN_SIGNAL_INPUT),
    ("/signal-with-start/go", ("signal_input",), _avro_json_transport.SIGNAL_WITH_START_INPUT),
    ("/update/approve", ("input",), _avro_json_transport.UPDATE_INPUT),
    ("/message-streams/inbox/messages", ("input",), _avro_json_transport.MESSAGE_STREAM_INPUT),
    ("/activity-tasks/t-1/complete", ("result",), _avro_json_transport.ACTIVITY_WORKER_INPUT),
    ("/activity-tasks/t-1/fail", ("failure", "details"), _avro_json_transport.ACTIVITY_WORKER_INPUT),
    ("/activity-tasks/t-1/heartbeat", ("details",), _avro_json_transport.ACTIVITY_WORKER_INPUT),
    ("/workflow-tasks/wt-1/complete", ("commands", 0, "arguments"), _avro_json_transport.WORKFLOW_WORKER_INPUT),
    ("/workflow-tasks/wt-1/complete", ("commands", 3, "result"), _avro_json_transport.WORKFLOW_WORKER_INPUT),
    ("/query-tasks/q-1/complete", ("result_envelope",), _avro_json_transport.WORKFLOW_WORKER_INPUT),
]


def _at(body: Any, slot: tuple[str | int, ...]) -> Any:
    for step in slot:
        body = body[step]
    return body


async def _drive(server: FakeServer, **options: Any) -> None:
    async with client_for(server, **options) as client:
        await client.get_cluster_info()
        await _client_routes(client)
        await _worker_routes(client)


@pytest.mark.parametrize(("suffix", "slot", "member"), ROUTES, ids=[f"{r[0]}:{r[1][-1]}" for r in ROUTES])
async def test_each_covered_route_sends_avro_json_only_when_its_member_is_advertised(
    suffix: str, slot: tuple[str | int, ...], member: str,
) -> None:
    on = FakeServer()
    await _drive(on, avro_json=True)
    (sent,) = on.bodies(suffix)
    assert is_json(_at(sent, slot)) and decoded(_at(sent, slot)) == ARGS

    off = FakeServer(tuple(name for name in INGRESS_MEMBERS if name != member))
    await _drive(off, avro_json=True)
    (sent,) = off.bodies(suffix)
    assert is_binary(_at(sent, slot)) and decoded(_at(sent, slot)) == ARGS

    not_opted_in = FakeServer()
    await _drive(not_opted_in)
    (sent,) = not_opted_in.bodies(suffix)
    assert is_binary(_at(sent, slot))


async def test_payloads_without_a_reviewed_gate_stay_binary() -> None:
    server = FakeServer()
    async with client_for(server, avro_json=True) as client:
        await client.start_workflow(workflow_type="t", task_queue="q", workflow_id="wf", input=ARGS)
        await client.signal_with_start("wf", "go", workflow_type="t", task_queue="q", input=ARGS, signal_args=ARGS)
        await client.query_workflow("wf", "status", args=ARGS)
        await _worker_routes(client)
    (start,) = server.bodies("/workflows")
    (atomic,) = server.bodies("/signal-with-start/go")
    (query,) = server.bodies("/query/status")
    assert is_binary(start["input"]) and is_binary(atomic["input"]) and is_json(atomic["signal_input"])
    assert is_binary(query["input"])
    (completion,) = server.bodies("/workflow-tasks/wt-1/complete")
    commands = completion["commands"]
    # A bare blob string and a member the command type does not admit keep their form.
    assert isinstance(commands[1]["result"], str) and is_binary(commands[2]["result"])
    # The query completion's plain JSON ``result`` is never a payload envelope.
    (query_completion,) = server.bodies("/query-tasks/q-1/complete")
    assert is_json(query_completion["result_envelope"]) and "result" not in query_completion


async def test_unkeyed_commands_and_external_or_protected_payloads_stay_binary() -> None:
    server = FakeServer()
    async with client_for(server, avro_json=True) as client:
        await client.get_cluster_info()
        external = {"codec": "avro", "external_storage": {"uri": "s3://bucket/key"}}
        for path in ("/workflows/wf/signal/go", "/workflows/wf/update/go"):
            await client._request("POST", path, json={"input": serializer.envelope(ARGS)})
        await client._request("POST", "/workflows/wf/message-streams/s/messages",
                              json={"input": serializer.envelope(ARGS)})
        await client._request("POST", "/workflows/wf/signal/go", json={"request_id": "r", "input": external})
        protected = base64.b64encode(b"\xc3\x01" + bytes.fromhex("0ba70c3fd6c311ca") + b"\x00").decode()
        await client._request("POST", "/workflows/wf/signal/go",
                              json={"request_id": "r", "input": {"codec": "avro", "blob": protected}})
    sent = [body["input"] for method, path, body in server.requests if method == "POST"]
    assert [is_json(envelope) for envelope in sent] == [False] * 5

    protected_server = FakeServer()
    protection = PayloadProtection(keys={"k": b"\x01" * 32}, active_key_id="k")
    async with client_for(protected_server, avro_json=True, payload_protection=protection) as client:
        await client.get_cluster_info()
        await client.signal_workflow("wf", "go", args=ARGS)
    assert not any(is_json(body.get("input")) for _, _, body in protected_server.requests if isinstance(body, dict))


async def test_a_payload_whose_avro_json_is_too_large_stays_binary() -> None:
    server = FakeServer()
    info = server.cluster_info()
    info["limits"] = {"max_payload_bytes": 2048}
    async with client_for(server, avro_json=True) as client:
        client._cluster_info = info
        await client.signal_workflow("wf", "small", args=[1])
        # About 300 bytes of binary, but more than 2 KiB as Avro JSON.
        await client.signal_workflow("wf", "large", args=[list(range(40))])
        await client.signal_workflow("wf", "many", args=[[None] * _avro_json.MAX_VALUES])
    assert is_json(server.bodies("/signal/small")[0]["input"])
    assert is_binary(server.bodies("/signal/large")[0]["input"])
    assert is_binary(server.bodies("/signal/many")[0]["input"])


def test_a_converted_request_may_not_outgrow_its_budget() -> None:
    binary = {"input": serializer.envelope(list(range(40)))}
    selected = _avro_json_transport.route("POST", "/workflows/wf/signal/go", {**binary, "request_id": "r"})
    assert selected is not None
    converted, count = _avro_json_transport.convert(binary, selected, 1 << 20)
    assert count == 1 and binary["input"]["codec"] == "avro"
    assert _avro_json_transport.fits(binary, converted, 1 << 20)
    assert not _avro_json_transport.fits(binary, converted, 1024)
    assert _avro_json_transport.fits(converted, binary, 16)
    # Each payload's Avro JSON must fit the server's payload limit on its own.
    assert _avro_json_transport.convert(binary, selected, 256) == (binary, 0)


async def test_discovery_is_read_once_for_every_route() -> None:
    server = FakeServer()
    async with client_for(server, avro_json=True) as client:
        await client.signal_workflow("wf", "a", args=ARGS)
        await client.signal_workflow("wf", "b", args=ARGS)
    assert [path for _, path, _ in server.requests].count("/cluster/info") == 1
    assert all(is_json(body["input"]) for body in server.bodies("/signal/a") + server.bodies("/signal/b"))



@pytest.mark.parametrize("descriptor", [
    None, True, {"supported": "true", "version": 1}, {"supported": True, "version": 2},
    {"supported": True, "version": True}, {"supported": True}, [],
])
def test_only_an_exact_version_1_descriptor_counts(descriptor: Any) -> None:
    info = {"capabilities": {_avro_json_transport.SIGNAL_INPUT: descriptor}}
    assert not _avro_json_transport.ingress_advertised(info, _avro_json_transport.SIGNAL_INPUT)
    assert _avro_json_transport.ingress_advertised(
        {"capabilities": {_avro_json_transport.SIGNAL_INPUT: dict(ADVERTISED)}}, _avro_json_transport.SIGNAL_INPUT)


@pytest.mark.parametrize("capabilities", [
    None, [], {},
    {RESPONSES_V1: {"supported": True, "version": 1}},
    {RESPONSES_V1: {"supported": True, "version": 2}},
    {_avro_json_transport.WORKFLOW_TASK_RESPONSES: {"supported": True, "version": 1}},
    {_avro_json_transport.WORKFLOW_TASK_RESPONSES: {"supported": True, "version": 2.0}},
    {_avro_json_transport.WORKFLOW_TASK_RESPONSES: {"supported": True, "version": True}},
    {_avro_json_transport.WORKFLOW_TASK_RESPONSES: {"supported": "true", "version": 2}},
    {_avro_json_transport.WORKFLOW_TASK_RESPONSES: {"version": 2}},
    {_avro_json_transport.WORKFLOW_TASK_RESPONSES: True},
])
def test_responses_need_the_exact_version_2_descriptor(capabilities: Any) -> None:
    assert _avro_json_transport.WORKFLOW_TASK_RESPONSES == "avro_json_workflow_task_responses_v2"
    assert not _avro_json_transport.responses_advertised(capabilities)
    assert not _avro_json_transport.discovery_responses_advertised(
        {"worker_protocol": {"server_capabilities": capabilities}})
    exact = {RESPONSES_V1: dict(ADVERTISED), _avro_json_transport.WORKFLOW_TASK_RESPONSES: dict(ADVERTISED_V2)}
    assert _avro_json_transport.responses_advertised(exact)
    assert _avro_json_transport.discovery_responses_advertised({"worker_protocol": {"server_capabilities": exact}})


def test_the_option_is_a_bool_and_reaches_the_blocking_client() -> None:
    with pytest.raises(TypeError, match="avro_json must be a bool"):
        Client("http://fake.invalid", avro_json=1)  # type: ignore[arg-type]
    assert Client("http://fake.invalid").avro_json is False
    blocking = SyncClient("http://fake.invalid", avro_json=True)
    try:
        assert blocking._async.avro_json is True
    finally:
        blocking.close()
    assert Client.from_env("http://fake.invalid", environ={}, avro_json=True).avro_json is True


# Fallback -------------------------------------------------------------------


def codec_refusal(kind: str) -> httpx.Response:
    if kind == "reason":
        return httpx.Response(422, json={"reason": "unsupported_payload_codec", "message": "unsupported"})
    message = 'unsupported_payload_codec: workflow payload codec "avro-json" is not supported'
    errors = {"commands.0.result.codec": [message]}
    return httpx.Response(422, json={"reason": "validation_failed", "message": message, "errors": errors})


@pytest.mark.parametrize("kind", ["reason", "validation_failed"])
async def test_a_codec_refusal_is_resent_once_as_binary_and_the_route_waits_for_discovery(kind: str) -> None:
    server = FakeServer()
    server.refuse = lambda path, body: (
        codec_refusal(kind) if path.endswith("/signal/go") and is_json(body.get("input")) else None
    )
    async with client_for(server, avro_json=True) as client:
        await client.get_cluster_info()
        receipt = await client.signal_workflow("wf", "go", args=ARGS, request_id="order-1")
        assert receipt["request_id"] == "order-1"
        first, resent = server.bodies("/signal/go")
        assert is_json(first["input"]) and is_binary(resent["input"])
        assert first["request_id"] == resent["request_id"] == "order-1"
        assert decoded(resent["input"]) == ARGS
        # The route stays binary until discovery refreshes; other routes keep Avro JSON.
        await client.signal_workflow("wf", "go", args=ARGS)
        assert is_binary(server.bodies("/signal/go")[2]["input"])
        await client.update_workflow("wf", "approve", args=ARGS)
        assert is_json(server.bodies("/update/approve")[0]["input"])
        server.refuse = lambda path, body: None
        await client.get_cluster_info()
        await client.signal_workflow("wf", "go", args=ARGS)
        assert is_json(server.bodies("/signal/go")[3]["input"])


async def test_a_worker_outcome_refusal_is_resent_under_the_same_lease() -> None:
    server = FakeServer()
    server.refuse = lambda path, body: (
        codec_refusal("validation_failed")
        if path.endswith("/complete") and is_json(body["commands"][0]["result"]) else None
    )
    async with client_for(server, avro_json=True) as client:
        await client.get_cluster_info()
        command = {"type": "complete_workflow", "result": serializer.envelope("done")}
        await client.complete_workflow_task(task_id="wt", lease_owner="w", workflow_task_attempt=3,
                                            commands=[command])
    first, resent = server.bodies("/workflow-tasks/wt/complete")
    assert is_json(first["commands"][0]["result"]) and resent["commands"] == [command]
    assert (resent["lease_owner"], resent["workflow_task_attempt"]) == ("w", 3)


@pytest.mark.parametrize("refusal", [
    httpx.Response(422, json={"reason": "validation_failed", "message": "input is invalid"}),
    httpx.Response(413, json={"reason": "avro_json_payload_too_large"}),
    httpx.Response(409, json={"reason": "request_id_conflict"}),
])
async def test_other_refusals_are_reported_without_a_resend(refusal: httpx.Response) -> None:
    server = FakeServer()
    server.refuse = lambda path, body: refusal if path.endswith("/signal/go") else None
    async with client_for(server, avro_json=True) as client:
        await client.get_cluster_info()
        with pytest.raises(DurableWorkflowError):
            await client.signal_workflow("wf", "go", args=ARGS)
    assert len(server.bodies("/signal/go")) == 1


async def test_a_binary_request_refused_for_its_codec_is_not_resent() -> None:
    server = FakeServer()
    server.refuse = lambda path, body: codec_refusal("reason") if path.endswith("/signal/go") else None
    async with client_for(server) as client:
        with pytest.raises(DurableWorkflowError):
            await client.signal_workflow("wf", "go", args=ARGS)
    assert len(server.bodies("/signal/go")) == 1


# Responses ------------------------------------------------------------------


def avro_json(value: Any) -> dict[str, Any]:
    return {"codec": "avro-json", "value": _avro_json.blob_to_datum(_avro.encode(value))}


def test_the_normalizer_replaces_every_avro_json_envelope_with_the_stored_binary() -> None:
    value = {"b": 1, "a": [2.5, b"\x00"]}
    answer = {
        "task": {
            "arguments": avro_json(["x"]),
            "history_events": [
                {"event_type": "ActivityCompleted", "payload": {"result": avro_json(value)}},
                {"event_type": "SignalReceived", "payload": {"arguments": serializer.envelope([value])}},
                {"event_type": "MemoUpserted", "payload": {"entries": avro_json({"k": "v"})}},
            ],
        },
        "server_capabilities": {"query_tasks": True},
    }
    normalized = _avro_json_transport.normalize(answer)
    task = normalized["task"]
    result = task["history_events"][0]["payload"]["result"]
    # Map entries in the order the members arrived: the stored bytes.
    assert result == {"codec": "avro", "blob": _avro.encode(value)}
    assert list(_avro.decode(result["blob"])) == ["b", "a"]
    assert task["arguments"] == serializer.envelope(["x"])
    # Binary payloads and other members are untouched and shared, not copied.
    assert task["history_events"][1] is answer["task"]["history_events"][1]
    assert normalized["server_capabilities"] is answer["server_capabilities"]
    plain = {"task": {"arguments": serializer.envelope(["x"])}}
    assert _avro_json_transport.normalize(plain) is plain


async def test_an_invalid_avro_json_answer_is_refused_before_the_sdk_reads_it() -> None:
    server = FakeServer()
    server.answers["/workflows/wf/query/status"] = {"result_envelope": {"codec": "avro-json", "value": {"value": 7}}}
    async with client_for(server, avro_json=True) as client:
        with pytest.raises(ServerError, match="invalid_avro_json_payload"):
            await client._request("POST", "/workflows/wf/query/status", json={})
    server.answers["/workflows/wf/query/status"] = {"result_envelope": {"codec": "avro-json", "value": None,
                                                                         "blob": "x"}}
    async with client_for(server, avro_json=True) as client:
        with pytest.raises(ServerError, match="invalid_avro_json_payload"):
            await client._request("POST", "/workflows/wf/query/status", json={})


# Worker registration and reads ------------------------------------------------


@workflow.defn(name="avro-json-greeter")
class Greeter:
    def run(self, ctx: WorkflowContext, person: dict[str, Any]) -> dict[str, Any]:
        return {"greeting": f"hello {person['name']}", "tags": person["tags"]}


def _poll_answer(person: dict[str, Any]) -> dict[str, Any]:
    task = {
        "task_id": "wt-1", "workflow_id": "wf", "run_id": "run-1", "workflow_type": "avro-json-greeter",
        "workflow_task_attempt": 1, "lease_owner": "worker", "payload_codec": "avro",
        "arguments": avro_json([person]),
        "history_events": [
            {"event_type": "WorkflowStarted", "sequence": 1, "payload": {"arguments": avro_json([person])}},
        ],
    }
    return {"task": task, "poll_status": "leased"}


async def _registered_worker(server: FakeServer, **options: Any) -> tuple[Client, Worker]:
    client = client_for(server, **options)
    worker = Worker(client, task_queue="queue", worker_id="worker", workflows=[Greeter])
    await worker._register()
    return client, worker


async def test_a_worker_asks_for_v2_responses_and_reads_the_stored_order() -> None:
    server = FakeServer()
    person = {"tags": ["b", "a"], "name": "Ada"}
    server.answers["/worker/workflow-tasks/poll"] = _poll_answer(person)
    client, worker = await _registered_worker(server, avro_json=True)
    async with client:
        (registration,) = server.bodies("/worker/register")
        assert _avro_json_transport.WORKFLOW_TASK_RESPONSES in registration["capabilities"]
        assert RESPONSES_V1 not in registration["capabilities"]
        assert client._avro_json_response_tokens == {"worker": TOKEN}
        answer = await client.poll_workflow_task_response(worker_id="worker", task_queue="queue", timeout=1)
        task = answer["task"]
        # The worker reads binary in the order the members arrived ("tags"
        # before "name"): the bytes a binary worker reads for the same history.
        assert task["arguments"] == serializer.envelope([person])
        assert list(_avro.decode(task["arguments"]["blob"])[0]) == ["tags", "name"]
        assert task["history_events"][0]["payload"]["arguments"] == task["arguments"]
        await worker._run_workflow_task(task)
        await client.workflow_task_history(task_id="wt-1", next_history_page_token="p2", lease_owner="worker",
                                           workflow_task_attempt=1)
        await client.poll_query_task(worker_id="worker", task_queue="queue", timeout=1)
    (poll,) = server.bodies("/worker/workflow-tasks/poll")
    assert poll["registration_token"] == TOKEN
    # The SDK never asks for compressed history, so no history_events_compressed
    # page can carry Avro JSON events past the normalizer.
    assert "accept_history_encoding" not in poll
    assert server.bodies("/worker/workflow-tasks/wt-1/history")[0]["registration_token"] == TOKEN
    assert server.bodies("/worker/query-tasks/poll")[0]["registration_token"] == TOKEN
    (completion,) = server.bodies("/worker/workflow-tasks/wt-1/complete")
    assert completion["registration_token"] == TOKEN
    (command,) = completion["commands"]
    assert command["type"] == "complete_workflow" and is_json(command["result"])
    assert decoded(command["result"]) == {"greeting": "hello Ada", "tags": ["b", "a"]}
    assert list(command["result"]["value"]["value"]["durable_workflow.protocol.MapValue"]["entries"]) == [
        "greeting", "tags"]


@pytest.mark.parametrize("case", [
    "not_opted_in", "v1_only", "not_advertised", "not_confirmed", "flag_not_echoed", "no_workflows", "protected",
])
async def test_v2_responses_need_the_opt_in_the_v2_descriptor_and_the_acknowledgement(case: str) -> None:
    # A server that advertises only v1 is Native 3.56.0 or older, whose Avro
    # JSON input is stored in UTF-8 key order: the worker stays binary there.
    responses = {"v1_only": (1,), "not_advertised": ()}.get(case, (1, 2))
    server = FakeServer(responses=responses)
    if case == "not_confirmed":
        server.registration = {"server_capabilities": {"query_tasks": True}}
    if case == "flag_not_echoed":
        server.registration = {"capabilities": []}
    options: dict[str, Any] = {} if case == "not_opted_in" else {"avro_json": True}
    if case == "protected":
        options["payload_protection"] = PayloadProtection(keys={"k": b"\x01" * 32}, active_key_id="k")
    client = client_for(server, **options)
    async with client:
        workflows = [] if case == "no_workflows" else [Greeter]
        activities = [lambda: None] if case == "no_workflows" else []
        worker = Worker(client, task_queue="queue", worker_id="worker", workflows=workflows,
                        activities=activities)
        await worker._register()
        await client.poll_workflow_task_response(worker_id="worker", task_queue="queue", timeout=1)
    (registration,) = server.bodies("/worker/register")
    flags = registration.get("capabilities", [])
    assert RESPONSES_V1 not in flags
    assert (_avro_json_transport.WORKFLOW_TASK_RESPONSES in flags) is (case in {"not_confirmed", "flag_not_echoed"})
    assert client._avro_json_response_tokens == {}
    assert "registration_token" not in server.bodies("/worker/workflow-tasks/poll")[0]


async def test_a_worker_never_registers_the_v1_response_flag() -> None:
    for responses in ((1,), (1, 2)):
        for opted_in in (True, False):
            server = FakeServer(responses=responses)
            client, worker = await _registered_worker(server, avro_json=opted_in)
            async with client:
                pass
            (registration,) = server.bodies("/worker/register")
            assert RESPONSES_V1 not in registration.get("capabilities", [])


async def test_deregistration_forgets_the_token_and_the_query_thread_shares_it() -> None:
    server = FakeServer()
    server.answers["/worker/registrations/worker/deregister"] = {
        "worker_id": "worker", "outcome": "deregistered", "recovered_workflow_task_count": 0,
        "registration_token": TOKEN,
    }
    client, worker = await _registered_worker(server, avro_json=True)
    async with client:
        async with worker._clone_client_for_query_tasks() as cloned:
            assert cloned.avro_json is True
            assert cloned._avro_json_response_tokens is client._avro_json_response_tokens
        await client.deregister_worker_registration("worker", registration_token=TOKEN)
        assert client._avro_json_response_tokens == {}


def test_tokens_go_only_to_the_requests_the_contract_lists() -> None:
    tokens = {"worker": TOKEN}
    listed = [
        ("/worker/workflow-tasks/poll", {"worker_id": "worker"}),
        ("/worker/query-tasks/poll", {"worker_id": "worker"}),
        ("/worker/update-validation-tasks/poll", {"worker_id": "worker"}),
        ("/worker/workflow-tasks/t/history", {"lease_owner": "worker"}),
        ("/worker/workflow-tasks/t/complete", {"lease_owner": "worker"}),
        ("/worker/activity-tasks/t/complete", {"lease_owner": "worker"}),
        ("/worker/activity-tasks/t/continuation/complete", {"lease_owner": "worker"}),
        ("/worker/activity-tasks/t/continuation/history", {"lease_owner": "worker"}),
    ]
    for path, body in listed:
        assert _avro_json_transport.with_registration_token("POST", path, body, tokens) == {
            **body, "registration_token": TOKEN}, path
    for path, body in [
        ("/worker/activity-tasks/poll", {"worker_id": "worker"}),
        ("/worker/workflow-tasks/t/fail", {"lease_owner": "worker"}),
        ("/worker/query-tasks/q/complete", {"lease_owner": "worker"}),
        ("/worker/workflow-tasks/poll", {"worker_id": "other"}),
    ]:
        assert _avro_json_transport.with_registration_token("POST", path, body, tokens) == body, path
    explicit = {"worker_id": "worker", "registration_token": "f" * 32}
    assert _avro_json_transport.with_registration_token(
        "POST", "/worker/workflow-tasks/poll", explicit, tokens) == explicit
    assert _avro_json_transport.with_registration_token("GET", "/worker/workflow-tasks/poll",
                                                        {"worker_id": "worker"}, tokens) == {"worker_id": "worker"}


# Values workflow code reads in process ----------------------------------------

UNSORTED = {"b": 1, "a": 2}


def test_in_process_results_stay_out_of_the_route_table() -> None:
    envelope = serializer.envelope(UNSORTED)
    commands = [
        {"type": "record_side_effect", "result": envelope},
        {"type": "record_local_activity", "activity_type": "a", "arguments": envelope, "result": envelope},
        {"type": "schedule_activity", "activity_type": "a", "arguments": envelope},
    ]
    completion = _avro_json_transport.route("POST", "/worker/workflow-tasks/t/complete", {"commands": commands})
    assert completion is not None
    assert completion.slots == (("commands", 1, "arguments"), ("commands", 2, "arguments"))
    continuation = _avro_json_transport.route(
        "POST", "/worker/activity-tasks/t/continuation/complete",
        {"result": envelope, "continuation": {"commands": commands}},
    )
    assert continuation is not None
    assert ("result",) not in continuation.slots
    assert continuation.slots == (("continuation", "commands", 1, "arguments"),
                                  ("continuation", "commands", 2, "arguments"))
    converted, count = _avro_json_transport.convert({"commands": commands}, completion, 1 << 20)
    assert count == 2
    assert converted["commands"][0]["result"] == envelope
    assert converted["commands"][1]["result"] == envelope


def _unsorted() -> dict[str, int]:
    return dict(UNSORTED)


@workflow.defn(name="avro-json-in-process")
class InProcess:
    def run(self, ctx: WorkflowContext) -> Any:
        effect = yield ctx.side_effect(_unsorted)
        local = yield ctx.local_activity("avro-json-local", [])
        return {"effect": list(effect), "local": list(local)}


async def test_side_effect_and_local_activity_results_are_sent_as_the_sdks_own_binary() -> None:
    from durable_workflow import activity

    @activity.defn(name="avro-json-local")
    def local() -> dict[str, int]:
        return dict(UNSORTED)

    server = FakeServer()
    server.answers["/worker/workflow-tasks/wt-1/heartbeat"] = {
        "task_id": "wt-1", "lease_owner": "worker", "workflow_task_attempt": 1, "renewed": True,
    }
    task = {
        "task_id": "wt-1", "workflow_id": "wf", "run_id": "run-1", "workflow_type": "avro-json-in-process",
        "workflow_task_attempt": 1, "lease_owner": "worker", "payload_codec": "avro",
        "arguments": serializer.envelope([]),
        "history_events": [
            {"event_type": "WorkflowStarted", "sequence": 1, "payload": {"arguments": serializer.envelope([])}},
        ],
    }
    client = client_for(server, avro_json=True)
    async with client:
        worker = Worker(client, task_queue="queue", worker_id="worker", workflows=[InProcess], activities=[local])
        await worker._register()
        await worker._run_workflow_task(task)
    (completion,) = server.bodies("/worker/workflow-tasks/wt-1/complete")
    commands = {command["type"]: command for command in completion["commands"]}
    # The workflow saw {"b": 1, "a": 2} in insertion order; history keeps those bytes.
    effect = commands["record_side_effect"]["result"]
    assert _avro.decode(effect if isinstance(effect, str) else effect["blob"]) == UNSORTED
    assert (effect if isinstance(effect, str) else effect["blob"]) == serializer.encode(UNSORTED)
    assert list(_avro.decode(effect if isinstance(effect, str) else effect["blob"])) == ["b", "a"]
    assert commands["record_local_activity"]["result"] == serializer.envelope(UNSORTED)
    assert list(decoded(commands["record_local_activity"]["result"])) == ["b", "a"]
    # Values no workflow code read in process are still converted.
    assert is_json(commands["record_local_activity"]["arguments"])
    assert is_json(commands["complete_workflow"]["result"])
    assert decoded(commands["complete_workflow"]["result"]) == {"effect": ["b", "a"], "local": ["b", "a"]}
