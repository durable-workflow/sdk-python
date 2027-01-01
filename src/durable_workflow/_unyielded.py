"""Workflow steps that were created but never yielded.

``ctx.schedule_activity(...)`` only describes a step. Without ``yield`` nothing
runs and Python says nothing, so the worker fails the task with the call and its
line. It does so only where the run has no recorded step yet: a run that already
passed such a call goes on as it did.

A ``run`` without any ``yield`` isn't a generator. It finishes in one go, so each
step that it created is a mistake (sdk-python 2.62.0).
"""
from __future__ import annotations

import dataclasses
import dis
import functools
import re
import sys
import weakref
from collections.abc import Callable
from types import CodeType, FrameType
from typing import Any, ParamSpec, TypeVar

from ._avro import get_decode_limits
from ._failure_reporting import exception_message
from ._typed_values import diagnostics_protected

P = ParamSpec("P")
R = TypeVar("R")

_POP_TOP = dis.opmap["POP_TOP"]
_ORIGIN = "_dw_origin"


class UnencodableValue(ValueError):
    """No payload can hold a value that the workflow gave to a step. The task fails."""

    _names_no_value = True


class StepNeverYielded(RuntimeError):
    """The workflow created a step and didn't yield it. The task fails."""

    _names_no_value = True


@dataclasses.dataclass(frozen=True)
class StepOrigin:
    """Where the workflow's code created a step."""

    method: str
    name: str | None
    filename: str
    line: int
    context: weakref.ref[Any] = dataclasses.field(compare=False, repr=False)

    def error(self, problem: str = "was never yielded", raised: Exception | None = None) -> StepNeverYielded:
        """The error that names this step. The missing result is often why the code *raised* something, too."""
        name = "..." if self.name is None else repr(self.name)
        call = "..." if self.name is None else f"{self.name!r}, ..."
        also = "" if raised is None else (
            f". The workflow also raised: {type(raised).__name__}: {exception_message(raised)}"
        )
        return StepNeverYielded(
            f"ctx.{self.method}({name}) {problem}, at {self.filename}:{self.line}. "
            f"Write `yield ctx.{self.method}({call})`: without `yield` the step doesn't run{also}"
        )

    def unencodable(self, error: Exception) -> UnencodableValue:
        """The error that names the step whose value can't be encoded."""
        name = "..." if self.name is None else repr(self.name)
        reason = "it's nested too deeply" if isinstance(error, RecursionError) else exception_message(error)
        return UnencodableValue(
            f"ctx.{self.method}({name}) has a value that can't be encoded, at {self.filename}:{self.line}: {reason}"
        )


@functools.lru_cache(maxsize=512)
def _unread_stores(code: CodeType) -> frozenset[int]:
    """The offsets of instructions that put a value into a local variable that nothing reads."""
    stores, read = {}, set(code.co_cellvars)
    for instruction in dis.get_instructions(code):
        # Python 3.13 and newer join two of these into one instruction.
        parts = re.findall("(STORE|LOAD)_(?:FAST|CLOSURE|DEREF)", instruction.opname)
        names = instruction.argval if isinstance(instruction.argval, tuple) else (instruction.argval,)
        if parts and parts[0] == "STORE":
            stores[instruction.offset] = names[0]
        read.update(name for part, name in zip(parts, names, strict=False) if part == "LOAD")
    return frozenset(offset for offset, name in stores.items() if name not in read)


def _result_is_discarded(frame: FrameType) -> bool:
    """Whether the statement that *frame* executes drops the value of its call.

    ``total = ctx.schedule_activity(...)`` does too, if nothing reads ``total``.
    """
    code = frame.f_code.co_code
    following = frame.f_lasti + 2
    while following < len(code) and code[following] == 0:  # inline caches of the call
        following += 2
    return following < len(code) and (
        code[following] == _POP_TOP or following in _unread_stores(frame.f_code)
    )


def step(method: Callable[P, R]) -> Callable[P, R]:
    """Note where a ``WorkflowContext`` method was called, and whether its step was dropped."""

    @functools.wraps(method)
    def call(*args: P.args, **kwargs: P.kwargs) -> R:
        context: Any = args[0]
        frame = sys._getframe(1)
        # The first argument of continue_as_new() is a value of the workflow.
        first = args[1] if len(args) > 1 and not diagnostics_protected() else None
        origin = StepOrigin(
            method.__name__, first if isinstance(first, str) else None, frame.f_code.co_filename, frame.f_lineno,
            weakref.ref(context),
        )
        try:
            command = method(*args, **kwargs)
            # Only groups are made of steps. An argument is a plain value.
            plain = () if method.__name__ in ("parallel", "select") else (*args[1:], *kwargs.values())
            inner = next(filter(None, map(step_origin, plain)), None) if context._beyond_history else None
        except (UnencodableValue, RecursionError) as error:
            # The task fails even if the workflow handles this.
            context._unencodable = context._unencodable or origin.unencodable(error)
            raise context._unencodable from error
        object.__setattr__(command, _ORIGIN, origin)
        context._latest_steps[type(command).__name__] = origin
        if context._entry_steps is not None:
            context._entry_steps.append((command, origin))
        if context._beyond_history:
            if _result_is_discarded(frame):
                context._unyielded_steps.append(origin)
            if inner is not None:
                context._unyielded_steps.append(inner)
        return command

    return call


def used_as_truth_value(command: Any, context: Any) -> bool:
    """``if ctx.patched("x"):`` without ``yield`` would always be true.

    *context* is the run that is being replayed. The step can be another run's: the garbage collector can end a
    dropped generator at any time, and then its ``finally`` runs.
    """
    origin = getattr(command, _ORIGIN, None)
    if origin is None or context is None or origin.context() is not context or not context._beyond_history:
        return True
    error = origin.error("was used as a condition but never yielded")
    context._unyielded_steps.append(origin)
    raise error


def used_as_result(raised: Exception, latest: dict[str, StepOrigin]) -> StepOrigin | None:
    """The step that the code used as if it were its result, as in ``receipt["id"]``.

    Python's own error then names the step's class. The step is usually still in
    a variable of the function that raised it. Otherwise it's the latest of its kind.
    """
    kind = next((kind for kind in latest if f"'{kind}'" in str(raised)), None)
    if kind is None or not isinstance(raised, TypeError | AttributeError):
        return None
    trace = raised.__traceback__
    while trace is not None and trace.tb_next is not None:
        trace = trace.tb_next
    for value in trace.tb_frame.f_locals.values() if trace is not None else ():
        if type(value).__name__ == kind and isinstance(origin := getattr(value, _ORIGIN, None), StepOrigin):
            return origin
    return latest[kind]


def step_origin(value: Any) -> StepOrigin | None:
    """The origin of a step inside a result or an argument, where only plain values belong.

    A value that is nested deeper than a payload can be raises :class:`RecursionError`.
    """
    max_depth = get_decode_limits().max_depth
    waiting = [(value, 1)]
    while waiting:
        value, depth = waiting.pop()
        origin = getattr(value, _ORIGIN, None)
        if isinstance(origin, StepOrigin):
            return origin
        if isinstance(value, list | tuple):
            items = [*value]
        elif isinstance(value, dict):
            items = [*value.values()]
        elif dataclasses.is_dataclass(value) and not isinstance(value, type):
            items = [getattr(value, item.name) for item in dataclasses.fields(value)]
        else:
            continue
        if depth > max_depth:
            raise RecursionError(f"more than {max_depth} nested lists and maps")
        waiting.extend((item, depth + 1) for item in reversed(items))
    return None


def refuse_hash(_command: Any) -> int:
    """``asyncio.gather()`` and sets hash their members before anything else."""
    raise TypeError(
        "a workflow step can't be hashed. To run steps in parallel, yield them as a list, "
        "`yield [a, b]`, not with asyncio.gather()"
    )
