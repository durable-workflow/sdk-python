"""Compare a step's arguments with the recorded ones during replay (.github#879).

The rules are shared by all SDKs, and their cases are in
``conformance/argument-comparison`` of the ``.github`` repository: the order of
map keys doesn't matter, a null field equals a missing one, and numbers are
equal when their exact values are.
"""

from __future__ import annotations

import json
import logging
import re
import threading
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

from . import serializer
from .errors import ChangedArgumentsError

if TYPE_CHECKING:
    from ._payload_protection import NamespacePayloadProtection
    from .external_storage import ExternalPayloadCache, ExternalStorageDriver

_log = logging.getLogger("durable_workflow.worker")

#: The reason of a workflow task that a changed argument blocks. The Server
#: holds such a run until it is repaired.
BLOCK_REASON = "activity_identity_mismatch"
_PLAIN_KEY = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_SHOWN_VALUE = 120
_SHOWN_DIFFERENCES = 5
_REMEMBERED_WARNINGS = 10_000


@dataclass(frozen=True)
class Missing:
    """An element that one of two lists doesn't have."""

    def __repr__(self) -> str:
        return "nothing"


MISSING = Missing()


def differences(recorded: Any, current: Any, path: str = "") -> Iterator[tuple[str, Any, Any]]:
    """The paths at which two decoded values differ, with both values."""
    if _is_number(recorded) and _is_number(current):
        if recorded != current:
            yield path, recorded, current
    elif isinstance(recorded, Mapping) and isinstance(current, Mapping):
        for key in sorted(recorded.keys() | current.keys(), key=lambda key: str(key).encode()):
            yield from differences(recorded.get(key), current.get(key), path + _step(str(key)))
    elif isinstance(recorded, list) and isinstance(current, list):
        for index in range(max(len(recorded), len(current))):
            here = f"{path}[{index}]"
            if index < len(recorded) and index < len(current):
                yield from differences(recorded[index], current[index], here)
            elif index < len(recorded):
                yield here, recorded[index], MISSING
            else:
                yield here, MISSING, current[index]
    elif type(recorded) is not type(current) or recorded != current:
        yield path, recorded, current


def _is_number(value: Any) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


def _step(key: str) -> str:
    return f".{key}" if _PLAIN_KEY.fullmatch(key) else f"[{json.dumps(key, ensure_ascii=False)}]"


def as_recorded(arguments: Any) -> Any:
    """The arguments as history would give them back."""
    return serializer.decode(
        serializer.encode(arguments, codec=serializer.AVRO_CODEC, size_warning=None), codec=serializer.AVRO_CODEC,
    )


def paths(found: Sequence[tuple[str, Any, Any]]) -> str:
    """The places that differ, without any value."""
    shown = [path for path, _, _ in found[:_SHOWN_DIFFERENCES]]
    more = len(found) - len(shown)
    return ", ".join(shown) + (f" and {more} more" if more else "")


def _shown(value: Any) -> str:
    text = repr(value)
    return text if len(text) <= _SHOWN_VALUE else text[:_SHOWN_VALUE] + "…"


@dataclass(frozen=True)
class ChangedArguments:
    """One step whose arguments differ from the recorded ones."""

    #: ``"activity"``, ``"local activity"``, ``"child workflow"`` or ``"signal"``.
    kind: str
    #: The activity type, child workflow type, or signal name.
    name: str
    workflow_sequence: int
    #: Each path that differs, with the recorded and the current value.
    differences: tuple[tuple[str, Any, Any], ...]

    @property
    def step(self) -> str:
        return f'{self.kind} "{self.name}" (step {self.workflow_sequence})'

    @property
    def recorded_event(self) -> str:
        if self.kind == "signal":
            return "ExternalSignalRequested"
        if self.kind == "child workflow":
            return "ChildWorkflowScheduled"
        return "ActivityScheduled"

    def paths(self) -> str:
        """The places that differ, without any value."""
        return paths(self.differences)

    def values(self) -> str:
        lines = [
            f"  {path}: {_shown(old)} -> {_shown(new)}"
            for path, old, new in self.differences[:_SHOWN_DIFFERENCES]
        ]
        more = len(self.differences) - len(lines)
        return "\n".join([*lines, f"  and {more} more"] if more else lines)


@dataclass
class ArgumentCheck:
    """What one replay does about changed arguments."""

    #: Called for a change that isn't accepted. It raises to end the replay.
    on_change: Callable[[ChangedArguments], None]
    #: Whether this also decides about signals to other workflows. If not, a
    #: change there always ends the replay.
    signals: bool = False
    #: Activity types and signal names whose arguments may change.
    accepted: frozenset[str] = frozenset()
    external_storage: ExternalStorageDriver | None = None
    external_storage_cache: ExternalPayloadCache | None = None
    payload_protection: NamespacePayloadProtection | None = None
    #: The changes that this replay met and nobody accepted, by step.
    changed: dict[int, ChangedArguments] = field(default_factory=dict)
    #: The steps whose recorded arguments can't be read, by step, with the reason.
    not_compared: dict[int, str] = field(default_factory=dict)
    _recorded: dict[int, Any] | None = None
    _recorded_children: dict[int, Any] | None = None

    def start(self) -> None:
        """Forget an earlier attempt to replay the same history."""
        self.changed.clear()
        self.not_compared.clear()
        self._recorded = None
        self._recorded_children = None

    def activity(
        self, kind: str, name: str, sequence: int, arguments: Any, recorded: Callable[[], Iterable[tuple[int, Any]]],
    ) -> None:
        """Compare an activity's arguments with its recorded ones."""
        if sequence in self.changed or name in self.accepted:
            return
        if self._recorded is None:
            self._recorded = dict(recorded())
        if sequence not in self._recorded:
            return
        self._compare_envelope(kind, name, sequence, arguments, self._recorded[sequence], "activity_input")

    def child(
        self, name: str, sequence: int, arguments: Any, recorded: Callable[[], Iterable[tuple[int, Any]]],
    ) -> None:
        """Compare a child workflow's arguments with its recorded ones (server#2042)."""
        if sequence in self.changed or name in self.accepted:
            return
        if self._recorded_children is None:
            self._recorded_children = dict(recorded())
        envelope = self._recorded_children.get(sequence)
        if envelope is None:
            self.not_compared[sequence] = f'child workflow "{name}" (step {sequence}): not recorded in history'
            return
        self._compare_envelope("child workflow", name, sequence, arguments, envelope, "workflow_input")

    def _compare_envelope(
        self,
        kind: str,
        name: str,
        sequence: int,
        arguments: Any,
        envelope: Any,
        protection_boundary: Literal["activity_input", "workflow_input"],
    ) -> None:
        try:
            old = serializer.decode_envelope(
                envelope, codec=serializer.AVRO_CODEC, external_storage=self.external_storage,
                external_storage_cache=self.external_storage_cache,
                protection=self.payload_protection.bind(protection_boundary) if self.payload_protection else None,
            )
            new = as_recorded(arguments)
        except Exception as error:
            self.not_compared[sequence] = f'{kind} "{name}" (step {sequence}): {type(error).__name__}'
            return
        self.compared(kind, name, sequence, tuple(differences(old, new)))

    def compared(self, kind: str, name: str, sequence: int, found: tuple[tuple[str, Any, Any], ...]) -> None:
        """Take the differences of one step."""
        if found and name not in self.accepted:
            change = self.changed[sequence] = ChangedArguments(kind, name, sequence, found)
            self.on_change(change)


def fail_test(change: ChangedArguments) -> None:
    """End a replay test, and show what changed and how to accept it."""
    raise ChangedArgumentsError(
        change.workflow_sequence, change.kind, [change.recorded_event],
        text=f"The arguments of {change.step} differ from the recorded ones (recorded -> now):\n{change.values()}\n"
             "A renamed input field that is read as empty looks like this. If you changed the arguments on purpose, "
             f"accept it: Replayer(..., accept_changed_arguments=[{change.name!r}]).",
    )


def block_run(change: ChangedArguments) -> None:
    """Fail the workflow task so that the Server holds the run. Names no values."""
    raise ChangedArgumentsError(
        change.workflow_sequence, change.kind, [change.recorded_event], reason=BLOCK_REASON,
        text=f"The arguments of {change.step} differ from the recorded ones at {change.paths()}. "
             "Deploy workflow code that passes the recorded arguments, and then repair the run.",
    )


class ChangedArgumentsSetting:
    """What a running worker does about changed arguments."""

    def __init__(self, value: str) -> None:
        if value not in ("off", "warn", "block"):
            raise ValueError('changed_arguments must be "off", "warn" or "block"')
        self.value = value
        self._warned: dict[tuple[str, int], None] = {}
        self._lock = threading.Lock()

    def check(
        self, workflow_id: str, run_id: str, *, external_storage: ExternalStorageDriver | None,
        external_storage_cache: ExternalPayloadCache | None, payload_protection: NamespacePayloadProtection | None,
    ) -> ArgumentCheck | None:
        """The check for one replay, or ``None`` if the worker doesn't compare."""
        if self.value == "off":
            return None

        def warn(change: ChangedArguments) -> None:
            if self._first(run_id, change.workflow_sequence):
                _log.warning(
                    "workflow %s, run %s: the arguments of %s differ from the recorded ones at %s. "
                    "The run goes on with the recorded result",
                    workflow_id, run_id, change.step, change.paths(),
                )

        return ArgumentCheck(
            block_run if self.value == "block" else warn, external_storage=external_storage,
            external_storage_cache=external_storage_cache, payload_protection=payload_protection,
        )

    def _first(self, run_id: str, sequence: int) -> bool:
        """Whether this step wasn't named yet: a run is replayed many times."""
        with self._lock:
            if (run_id, sequence) in self._warned:
                return False
            self._warned[run_id, sequence] = None
            if len(self._warned) > _REMEMBERED_WARNINGS:
                del self._warned[next(iter(self._warned))]
            return True
