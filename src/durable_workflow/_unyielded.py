"""Workflow steps that were created but never yielded.

``ctx.schedule_activity(...)`` only describes a step. Without ``yield`` nothing
runs and Python says nothing, so the worker fails the task with the call and its
line. It does so only where the run has no recorded step yet: a run that already
passed such a call goes on as it did.
"""
from __future__ import annotations

import dataclasses
import dis
import functools
import sys
from collections.abc import Callable
from types import FrameType
from typing import Any, ParamSpec, TypeVar

P = ParamSpec("P")
R = TypeVar("R")

_POP_TOP = dis.opmap["POP_TOP"]
_ORIGIN = "_dw_origin"


class StepNeverYielded(RuntimeError):
    """The workflow created a step and didn't yield it. The task fails."""


@dataclasses.dataclass(frozen=True)
class StepOrigin:
    """Where the workflow's code created a step."""

    method: str
    name: str | None
    filename: str
    line: int

    def error(self, problem: str = "was never yielded") -> StepNeverYielded:
        name = "..." if self.name is None else repr(self.name)
        return StepNeverYielded(
            f"ctx.{self.method}({name}) {problem}, at {self.filename}:{self.line}. "
            f"Write `yield ctx.{self.method}(...)`: without `yield` the step doesn't run"
        )


def _result_is_discarded(frame: FrameType) -> bool:
    """Whether the statement that *frame* executes drops the value of its call."""
    code = frame.f_code.co_code
    following = frame.f_lasti + 2
    while following < len(code) and code[following] == 0:  # inline caches of the call
        following += 2
    return following < len(code) and code[following] == _POP_TOP


def step(method: Callable[P, R]) -> Callable[P, R]:
    """Note where a ``WorkflowContext`` method was called, and whether its step was dropped."""

    @functools.wraps(method)
    def call(*args: P.args, **kwargs: P.kwargs) -> R:
        command = method(*args, **kwargs)
        frame = sys._getframe(1)
        first = args[1] if len(args) > 1 else None
        origin = StepOrigin(
            method.__name__, first if isinstance(first, str) else None, frame.f_code.co_filename, frame.f_lineno,
        )
        object.__setattr__(command, _ORIGIN, origin)
        context: Any = args[0]
        if context._beyond_history:
            if _result_is_discarded(frame):
                context._unyielded_steps.append(origin)
            # Only groups are made of steps. An argument is a plain value.
            inner = None if method.__name__ in ("parallel", "select") else step_origin([*args[1:], *kwargs.values()])
            if inner is not None:
                context._unyielded_steps.append(inner)
        return command

    return call


def used_as_truth_value(command: Any, context: Any) -> bool:
    """``if ctx.patched("x"):`` without ``yield`` would always be true."""
    origin = getattr(command, _ORIGIN, None)
    if origin is None or context is None or not context._beyond_history:
        return True
    error = origin.error("was used as a condition but never yielded")
    context._unyielded_steps.append(origin)
    raise error


def step_origin(value: Any) -> StepOrigin | None:
    """The origin of a step inside a result or an argument, where only plain values belong."""
    origin = getattr(value, _ORIGIN, None)
    if isinstance(origin, StepOrigin):
        return origin
    if isinstance(value, list | tuple):
        items: Any = value
    elif isinstance(value, dict):
        items = value.values()
    elif dataclasses.is_dataclass(value) and not isinstance(value, type):
        items = [getattr(value, item.name) for item in dataclasses.fields(value)]
    else:
        return None
    return next((found for item in items if (found := step_origin(item)) is not None), None)



def refuse_hash(_command: Any) -> int:
    """``asyncio.gather()`` and sets hash their members before anything else."""
    raise TypeError(
        "a workflow step can't be hashed. To run steps in parallel, yield them as a list, "
        "`yield [a, b]`, not with asyncio.gather()"
    )
