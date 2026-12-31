"""Compare how a replayed run ends with how its history says it ended.

The rule is shared by all SDKs, and its cases are in
``conformance/recorded-ends`` of the ``.github`` repository. The event that
closed the run decides: a completed run completes with an equal result, a
failed one fails with the same type, and one that continued as new does so
again. A cancelled, terminated or timed-out run didn't decide its end alone.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from . import serializer
from ._argument_comparison import as_recorded, differences, values
from .errors import NonDeterministicReplayError

if TYPE_CHECKING:
    from ._payload_protection import NamespacePayloadProtection
    from .workflow import Command

_ENDS = {
    "WorkflowCompleted": "completed", "WorkflowFailed": "failed", "WorkflowContinuedAsNew": "continued as new",
}


def compare(
    events: Sequence[Mapping[str, Any]], commands: Sequence[Command], *, waits: bool,
    protection: NamespacePayloadProtection | None,
) -> str | None:
    """Raise if the workflow ends differently now. Returns why its result couldn't be compared, if so.

    ``commands`` are what the replay adds to the history. A workflow that doesn't wait and adds nothing repeated
    its continue-as-new.
    """
    from .workflow import CompleteWorkflow, ContinueAsNew, FailWorkflow, _command_history_shape, _step_name

    end = commands[-1] if commands else None

    event = next((event for event in reversed(events) if _type(event) in _ENDS), None)
    if event is None:
        return None
    recorded_type = _type(event)
    payload = event.get("payload")
    payload = payload if isinstance(payload, Mapping) else {}
    failure_type = payload.get("exception_type")

    if waits:
        now = "still waits"
    elif len(commands) > 1:
        now = f"takes another step ({_command_history_shape(commands[0]) or _step_name(commands[0])})"
    elif isinstance(end, CompleteWorkflow):
        now = "completes"
        if recorded_type == "WorkflowCompleted":
            try:
                old = serializer.decode_envelope(
                    payload["output"], codec=serializer.AVRO_CODEC,
                    protection=protection.bind("workflow_result") if protection else None,
                )
                new = as_recorded(end.result)
            except Exception as error:
                return f"the workflow's result: {type(error).__name__}"
            if not (found := [*differences(old, new, "result")]):
                return None
            raise _error(event, f"completes with another result (recorded -> now):\n{values(found)}")
    elif isinstance(end, FailWorkflow):
        now = f"fails with {end.exception_type}: {end.message}"
        if recorded_type == "WorkflowFailed" and failure_type in (None, end.exception_type):
            return None
    elif end is None or isinstance(end, ContinueAsNew):
        now = "continues as new"
        if recorded_type == "WorkflowContinuedAsNew":
            return None
    else:
        return None
    recorded = _ENDS[recorded_type] + (f" with {failure_type}" if recorded_type == "WorkflowFailed" else "")
    raise _error(event, f"{now}, but this run {recorded}")


def _type(event: Mapping[str, Any]) -> str:
    return str(event.get("event_type") or event.get("type"))


def _error(event: Mapping[str, Any], difference: str) -> NonDeterministicReplayError:
    sequence = event.get("sequence")
    error = NonDeterministicReplayError(
        0, "another end of the run", [_type(event)], history_sequence=sequence if type(sequence) is int else None,
    )
    error.args = (
        f"The workflow now {difference}\nIf you changed the end on purpose, put the change behind "
        "`yield ctx.patched(...)`, or test with the history of a newer run.",
    )
    return error
