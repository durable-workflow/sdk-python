"""Histories in which the Server has applied signals and updates."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from durable_workflow import workflow
from durable_workflow.workflow import CompleteUpdate, FailUpdate, ReplayOutcome


def applied(events: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The history with every message applied directly after the Server received it.

    A message that the history applies itself, or that it names by no id, stays as it is.
    """
    history = [{"event_type": event.get("type"), **event} for event in events]
    done = {
        event["payload"].get(field)
        for event in history if isinstance(event.get("payload"), Mapping)
        for kind, field in (("SignalApplied", "signal_id"), ("UpdateApplied", "update_id"))
        if event["event_type"] == kind
    }
    result: list[dict[str, Any]] = []
    for position, event in enumerate(history):
        payload = event.get("payload")
        if event["event_type"] == "SignalReceived" and isinstance(payload, Mapping):
            identity = payload.get("signal_id")
            if identity is None:
                identity = f"signal-{position}"
                event["payload"] = {**payload, "signal_id": identity}
            follow = {"event_type": "SignalApplied",
                      "payload": {"signal_name": payload.get("signal_name"), "signal_id": identity}}
        elif event["event_type"] == "UpdateAccepted" and isinstance(payload, Mapping):
            identity = payload.get("update_id")
            follow = {"event_type": "UpdateApplied", "payload": dict(payload)}
        else:
            result.append(event)
            continue
        result.append(event)
        if identity not in done:
            follow.update((name, event[name]) for name in ("timestamp", "recorded_at", "namespace") if name in event)
            if isinstance(event.get("id"), str):
                follow["id"] = f"{event['id']}-applied"
            result.append(follow)
    if len(result) > len(history) and all(type(event.get("sequence")) is int for event in history):
        result = [{**event, "sequence": number} for number, event in enumerate(result, start=1)]
    return result


def replay(
    workflow_class: type, events: Iterable[Mapping[str, Any]], start_input: list[Any], **options: Any,
) -> ReplayOutcome:
    return workflow.replay(workflow_class, applied(events), start_input, **options)


def query_state(
    workflow_class: type, events: Iterable[Mapping[str, Any]], start_input: list[Any], *query: Any, **options: Any,
) -> Any:
    return workflow.query_state(workflow_class, applied(events), start_input, *query, **options)


def answer_update(
    workflow_class: type, events: Iterable[Mapping[str, Any]], start_input: list[Any], update_id: str, **options: Any,
) -> CompleteUpdate | FailUpdate:
    """How a worker answers one update of the history."""
    outcome = replay(workflow_class, events, start_input, **options)
    try:
        return next(answer for answer in outcome.update_answers if answer.update_id == update_id)
    finally:
        outcome.close()
