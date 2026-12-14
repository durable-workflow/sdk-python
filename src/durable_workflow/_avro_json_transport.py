"""Avro JSON payloads at the client's HTTP boundary (server#1598).

A client constructed with ``avro_json=True`` sends an inline binary payload as
Avro JSON only on a route whose server switch is advertised, and only in the
members that route admits. Every other payload stays binary. A worker asks
for Avro JSON workflow-task responses only under the version 2 descriptor
(``avro_json_workflow_task_responses_v2``), whose maps arrive in stored order.
Every Avro JSON payload in an answer is normalized back to binary, with each
map's entries in the order its members arrived, before other SDK code reads
it. That reproduces the stored bytes, so replay, history and the payload
decoders see binary only, and the same bytes a binary worker reads.

The route table follows the server contract ``avro-json-ingress.md``. Each
route converts only its listed members, under its own discovery member:

- keyed current-run signal: ``input`` (``avro_json_signal_input_v1``);
- keyed selected-run signal: ``input``
  (``avro_json_selected_run_signal_input_v1``);
- signal-with-start: ``signal_input`` only
  (``avro_json_signal_with_start_input_v1``);
- keyed update, either route: ``input`` (``avro_json_update_input_v1``);
- message-stream append: ``input`` (``avro_json_message_stream_input_v1``);
- activity complete, fail and heartbeat: ``result``, ``failure.details`` and
  ``details`` (``avro_json_activity_worker_input_v1``);
- workflow-task complete and checkpoint, activity continuation and query
  completion: the command payload members in ``COMMAND_PAYLOAD_MEMBERS`` and
  ``result_envelope`` (``avro_json_workflow_worker_input_v1``).

Start input, query arguments, run-scoped stream items and schedules have no
server gate and always stay binary. So do the values workflow code has
already read in process: side-effect results, local activity results and an
activity continuation's own ``result`` (see ``COMMAND_PAYLOAD_MEMBERS``).
"""
from __future__ import annotations

import json
import re
from collections.abc import Mapping, MutableMapping
from dataclasses import dataclass
from typing import Any

import httpx

from . import _avro_json

SIGNAL_INPUT = "avro_json_signal_input_v1"
SELECTED_RUN_SIGNAL_INPUT = "avro_json_selected_run_signal_input_v1"
SIGNAL_WITH_START_INPUT = "avro_json_signal_with_start_input_v1"
UPDATE_INPUT = "avro_json_update_input_v1"
MESSAGE_STREAM_INPUT = "avro_json_message_stream_input_v1"
ACTIVITY_WORKER_INPUT = "avro_json_activity_worker_input_v1"
WORKFLOW_WORKER_INPUT = "avro_json_workflow_worker_input_v1"
# The W2 response profile, version 2 only (server#1794). Version 2 promises
# maps in stored order, and a server that advertises it keeps the writer's
# map order on Avro JSON input too. A server that advertises only
# ``avro_json_workflow_task_responses_v1`` is Native 3.56.0 or older, whose
# Avro JSON input is stored in UTF-8 key order, so this SDK never lists v1.
WORKFLOW_TASK_RESPONSES = "avro_json_workflow_task_responses_v2"
WORKFLOW_TASK_RESPONSES_VERSION = 2
# Avro JSON arguments on provisional activity polls, version 2 only, for the
# same reason: maps arrive in stored order. It is granted only together with
# provisional activity delivery (``activity_delivery_release_v1``).
ACTIVITY_ARGUMENTS = "avro_json_activity_arguments_v2"
ACTIVITY_ARGUMENTS_VERSION = 2

# The server's default DW_MAX_PAYLOAD_BYTES, used until discovery names one.
DEFAULT_PAYLOAD_LIMIT = 2 * 1024 * 1024

# Payload members of each workflow command type (workflow-worker admission v1).
# Workflow command members sent as Avro JSON. A value the workflow code has
# already read in process stays binary: a side-effect result, a local
# activity's result and an activity continuation's own result. Native up to
# 3.56.0 stored Avro JSON input with maps in UTF-8 key order, and the ingress
# descriptors do not say whether the answering server sorts, so a cold replay
# could read such a value in a different key order than the first execution
# did. Binary keeps the SDK's own bytes on every server.
COMMAND_PAYLOAD_MEMBERS: Mapping[str, tuple[str, ...]] = {
    "complete_workflow": ("result",),
    "schedule_activity": ("arguments",),
    "start_child_workflow": ("arguments",),
    "continue_as_new": ("arguments",),
    "complete_update": ("result",),
    "record_local_activity": ("arguments",),
    "start_service_operation": ("request_payload",),
    "upsert_memo": ("entries",),
    "signal_external_workflow": ("arguments",),
}

Slot = tuple[str | int, ...]

_SEGMENT = r"[^/]+"
_SIGNAL = re.compile(rf"^/workflows/{_SEGMENT}/signal/{_SEGMENT}$")
_SELECTED_RUN_SIGNAL = re.compile(rf"^/workflows/{_SEGMENT}/runs/{_SEGMENT}/signal/{_SEGMENT}$")
_SIGNAL_WITH_START = re.compile(rf"^/workflows/{_SEGMENT}/signal-with-start/{_SEGMENT}$")
_UPDATE = re.compile(rf"^/workflows/{_SEGMENT}(?:/runs/{_SEGMENT})?/update/{_SEGMENT}$")
_MESSAGE_STREAM = re.compile(rf"^/workflows/{_SEGMENT}/message-streams/{_SEGMENT}/messages$")
_ACTIVITY_COMPLETE = re.compile(rf"^/worker/activity-tasks/{_SEGMENT}/complete$")
_ACTIVITY_FAIL = re.compile(rf"^/worker/activity-tasks/{_SEGMENT}/fail$")
_ACTIVITY_HEARTBEAT = re.compile(rf"^/worker/activity-tasks/{_SEGMENT}/heartbeat$")
_WORKFLOW_COMMANDS = re.compile(
    rf"^/worker/workflow-tasks/{_SEGMENT}/(?:complete|cancellation-scopes/checkpoint)$"
)
_CONTINUATION = re.compile(rf"^/worker/activity-tasks/{_SEGMENT}/continuation/complete$")
_QUERY_COMPLETE = re.compile(rf"^/worker/query-tasks/{_SEGMENT}/complete$")

# Requests that carry the Avro JSON registration's token (W2 contract): the
# polls, and the requests whose answer can carry a workflow task or history.
_RESPONSE_POLLS = frozenset(
    f"/worker/{kind}-tasks/poll" for kind in ("workflow", "query", "update-validation")
)
_RESPONSE_LEASE_REQUESTS = re.compile(
    rf"^/worker/(?:workflow-tasks/{_SEGMENT}/(?:history|complete)"
    rf"|activity-tasks/{_SEGMENT}/(?:complete|continuation/(?:complete|history)))$"
)
_TOKEN = re.compile(r"[a-f0-9]{32}")


@dataclass(frozen=True)
class Route:
    """The discovery member that gates a request and the members it converts."""

    member: str
    slots: tuple[Slot, ...]


def _keyed(body: Mapping[str, Any], key: str) -> bool:
    value = body.get(key)
    return isinstance(value, str) and bool(value)


def route(method: str, path: str, body: Any) -> Route | None:
    """The Avro JSON route for a request, or ``None`` when it stays binary."""
    if method.upper() != "POST" or not isinstance(body, dict):
        return None
    if _SIGNAL.match(path):
        return Route(SIGNAL_INPUT, (("input",),)) if _keyed(body, "request_id") else None
    if _SELECTED_RUN_SIGNAL.match(path):
        return Route(SELECTED_RUN_SIGNAL_INPUT, (("input",),)) if _keyed(body, "request_id") else None
    if _SIGNAL_WITH_START.match(path):
        return Route(SIGNAL_WITH_START_INPUT, (("signal_input",),)) if _keyed(body, "request_id") else None
    if _UPDATE.match(path):
        return Route(UPDATE_INPUT, (("input",),)) if _keyed(body, "request_id") else None
    if _MESSAGE_STREAM.match(path):
        return Route(MESSAGE_STREAM_INPUT, (("input",),)) if _keyed(body, "message_id") else None
    if _ACTIVITY_COMPLETE.match(path):
        return Route(ACTIVITY_WORKER_INPUT, (("result",),))
    if _ACTIVITY_FAIL.match(path):
        return Route(ACTIVITY_WORKER_INPUT, (("failure", "details"),))
    if _ACTIVITY_HEARTBEAT.match(path):
        return Route(ACTIVITY_WORKER_INPUT, (("details",),))
    if _WORKFLOW_COMMANDS.match(path):
        return Route(WORKFLOW_WORKER_INPUT, _command_slots(body.get("commands"), ("commands",)))
    if _CONTINUATION.match(path):
        continuation = body.get("continuation")
        commands = continuation.get("commands") if isinstance(continuation, dict) else None
        return Route(WORKFLOW_WORKER_INPUT, _command_slots(commands, ("continuation", "commands")))
    if _QUERY_COMPLETE.match(path):
        return Route(WORKFLOW_WORKER_INPUT, (("result_envelope",),))
    return None


def _command_slots(commands: Any, prefix: Slot) -> tuple[Slot, ...]:
    if not isinstance(commands, list):
        return ()
    slots: list[Slot] = []
    for index, command in enumerate(commands):
        if not isinstance(command, dict):
            continue
        command_type = command.get("type")
        members = COMMAND_PAYLOAD_MEMBERS.get(command_type) if isinstance(command_type, str) else None
        for member in members or ():
            slots.append((*prefix, index, member))
    return tuple(slots)


def advertised(descriptor: Any, version: int = 1) -> bool:
    """Whether a discovery member is ``{"supported": true, "version": <version>}``."""
    return (
        isinstance(descriptor, Mapping)
        and descriptor.get("supported") is True
        and type(descriptor.get("version")) is int
        and descriptor["version"] == version
    )


def ingress_advertised(info: Any, member: str) -> bool:
    """Whether ``GET /api/cluster/info`` advertises an ingress member."""
    capabilities = info.get("capabilities") if isinstance(info, Mapping) else None
    return isinstance(capabilities, Mapping) and advertised(capabilities.get(member))


def responses_advertised(server_capabilities: Any) -> bool:
    """Whether worker ``server_capabilities`` advertise version 2 Avro JSON responses."""
    return isinstance(server_capabilities, Mapping) and advertised(
        server_capabilities.get(WORKFLOW_TASK_RESPONSES), WORKFLOW_TASK_RESPONSES_VERSION,
    )


def activity_arguments_advertised(server_capabilities: Any) -> bool:
    """Whether worker ``server_capabilities`` advertise version 2 Avro JSON activity arguments."""
    return isinstance(server_capabilities, Mapping) and advertised(
        server_capabilities.get(ACTIVITY_ARGUMENTS), ACTIVITY_ARGUMENTS_VERSION,
    )


def discovery_activity_arguments_advertised(info: Any) -> bool:
    protocol = info.get("worker_protocol") if isinstance(info, Mapping) else None
    return activity_arguments_advertised(
        protocol.get("server_capabilities") if isinstance(protocol, Mapping) else None,
    )


def discovery_responses_advertised(info: Any) -> bool:
    protocol = info.get("worker_protocol") if isinstance(info, Mapping) else None
    return responses_advertised(protocol.get("server_capabilities") if isinstance(protocol, Mapping) else None)


def payload_limit(info: Any) -> int:
    """The advertised ``limits.max_payload_bytes``, else the server default."""
    limits = info.get("limits") if isinstance(info, Mapping) else None
    advertised_limit = limits.get("max_payload_bytes") if isinstance(limits, Mapping) else None
    if type(advertised_limit) is int and advertised_limit > 0:
        return advertised_limit
    return DEFAULT_PAYLOAD_LIMIT


def _encoded_size(value: Any) -> int:
    # ASCII escapes are never shorter than UTF-8, so this bounds every encoder.
    return len(json.dumps(value, separators=(",", ":"), ensure_ascii=True))


def _datum(envelope: Any, limit: int) -> dict[str, Any] | None:
    """The Avro JSON datum for an inline binary envelope, or ``None`` to keep binary."""
    if not _avro_json.is_binary_envelope(envelope):
        return None
    try:
        datum = _avro_json.blob_to_datum(envelope["blob"])
    except Exception:
        # Protected, non-Value, non-finite or over the server's bounds.
        return None
    if _encoded_size(datum) > limit:
        return None
    return datum


def _get(body: Any, slot: Slot) -> Any:
    value = body
    for step in slot:
        if isinstance(step, int):
            if not isinstance(value, list) or not 0 <= step < len(value):
                return None
            value = value[step]
        else:
            if not isinstance(value, dict) or step not in value:
                return None
            value = value[step]
    return value


def _replace(body: Any, slot: Slot, value: Any) -> Any:
    head, rest = slot[0], slot[1:]
    if isinstance(body, list):
        assert isinstance(head, int)
        copied_list = list(body)
        copied_list[head] = value if not rest else _replace(body[head], rest, value)
        return copied_list
    copied: MutableMapping[str, Any] = dict(body)
    assert isinstance(head, str)
    copied[head] = value if not rest else _replace(body[head], rest, value)
    return copied


def convert(body: Any, selected: Route, limit: int) -> tuple[Any, int]:
    """Return a copy of ``body`` with each convertible payload as Avro JSON.

    Only exact inline ``{"codec": "avro", "blob": …}`` envelopes that decode
    to one plain Value within the server's bounds are converted; protected
    frames, external references and bare strings keep their form. The
    original ``body`` is left unchanged for a binary resend.
    """
    converted = 0
    for slot in selected.slots:
        datum = _datum(_get(body, slot), limit)
        if datum is None:
            continue
        body = _replace(body, slot, {"codec": _avro_json.CODEC, "value": datum})
        converted += 1
    return body, converted


def fits(binary: Any, converted: Any, limit: int) -> bool:
    """Whether a converted request stays sendable where its binary form is.

    Avro JSON is larger than base64 for most values. A converted request may
    grow past ``limit`` only if its binary form was already that large.
    """
    size = _encoded_size(converted)
    return size <= limit or size <= _encoded_size(binary)


def unsupported_payload_codec(response: httpx.Response) -> bool:
    """Whether a refusal means the answering instance has the switch off.

    The server answers ``422`` with ``reason: unsupported_payload_codec``, or
    on some routes a ``validation_failed`` whose message starts with it. The
    refusal writes nothing, so a binary resend is the first write.
    """
    if response.status_code != 422:
        return False
    try:
        body = response.json()
    except ValueError:
        return False
    if not isinstance(body, dict):
        return False
    reason = body.get("reason")
    if reason == "unsupported_payload_codec":
        return True
    if reason != "validation_failed":
        return False
    messages: list[Any] = [body.get("message")]
    for key in ("errors", "validation_errors"):
        errors = body.get(key)
        if isinstance(errors, dict):
            for value in errors.values():
                messages.extend(value if isinstance(value, list) else [value])
    return any(isinstance(message, str) and message.startswith("unsupported_payload_codec") for message in messages)


class AvroJsonResponseError(ValueError):
    """A server answer carried an Avro JSON payload that is not one valid Value."""


def normalize(value: Any) -> Any:
    """Replace each Avro JSON envelope in an answer with binary.

    Each map's entries are written in the order its JSON members arrived
    (``json`` keeps member order). The server projects maps in stored order,
    so the result is the frame the server stores, byte for byte. Binary
    envelopes and every other member are returned unchanged.
    """
    if isinstance(value, dict):
        if value.get("codec") == _avro_json.CODEC:
            if set(value) != {"codec", "value"}:
                raise AvroJsonResponseError("Avro JSON payload must have exactly codec and value")
            try:
                blob = _avro_json.datum_to_blob(value["value"])
            except ValueError as error:
                raise AvroJsonResponseError(f"Avro JSON payload is not a valid Value: {error}") from error
            return {"codec": _avro_json.BINARY_CODEC, "blob": blob}
        changed: dict[str, Any] | None = None
        for key, item in value.items():
            normalized = normalize(item)
            if normalized is not item:
                if changed is None:
                    changed = dict(value)
                changed[key] = normalized
        return value if changed is None else changed
    if isinstance(value, list):
        changed_list: list[Any] | None = None
        for index, item in enumerate(value):
            normalized = normalize(item)
            if normalized is not item:
                if changed_list is None:
                    changed_list = list(value)
                changed_list[index] = normalized
        return value if changed_list is None else changed_list
    return value


def with_registration_token(method: str, path: str, body: Any, tokens: Mapping[str, str]) -> Any:
    """Attach the Avro JSON registration's token where the W2 contract lists it.

    The registration is named by the request's ``worker_id``, else its
    ``lease_owner``. A request that already carries a token keeps it.
    """
    if not tokens or method.upper() != "POST" or not isinstance(body, dict) or "registration_token" in body:
        return body
    if path not in _RESPONSE_POLLS and not _RESPONSE_LEASE_REQUESTS.match(path):
        return body
    owner = body.get("worker_id")
    if not isinstance(owner, str):
        owner = body.get("lease_owner")
    token = tokens.get(owner) if isinstance(owner, str) else None
    return body if token is None else {**body, "registration_token": token}


def registration_token(ack: Any, worker_id: str) -> str | None:
    """The token of a registration the server confirmed for v2 Avro JSON responses.

    The acknowledgement must advertise the version 2 descriptor and, when it
    echoes the flags, list ``avro_json_workflow_task_responses_v2``.
    """
    if not isinstance(ack, Mapping) or ack.get("worker_id") != worker_id or ack.get("registered") is not True:
        return None
    if not responses_advertised(ack.get("server_capabilities")):
        return None
    flags = ack.get("capabilities")
    if isinstance(flags, list) and WORKFLOW_TASK_RESPONSES not in flags:
        return None
    token = ack.get("registration_token")
    return token if isinstance(token, str) and _TOKEN.fullmatch(token) else None
