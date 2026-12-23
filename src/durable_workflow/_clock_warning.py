"""Warn about workflow code that reads the clock or makes a random value (sdk-python#684).

Such a value is another one on every replay. A call of ``ctx.now()`` gets a warning
too, because it returns the start of the run. The check reads the source code of a
workflow when a worker or a test registers it, and runs nothing. It follows calls
to the workflow's own methods and to other functions of the program, not to
installed packages. It says
nothing about activities, query handlers and functions given to ``ctx.side_effect``.
"""
from __future__ import annotations

import ast
import datetime
import inspect
import os
import random
import secrets
import sys
import sysconfig
import textwrap
import time
import types
import uuid
import warnings
import weakref
from collections.abc import Iterator
from typing import Any

from .errors import NonDeterministicCallWarning

_UNKNOWN = object()
_CLOCK = "ctx.replay_now()"
_RANDOM = "ctx.random()"
_NOW = "ctx.now()"
_INSTEAD: dict[Any, tuple[str, str]] = {
    time.time: ("time.time()", "ctx.replay_now().timestamp()"),
    time.time_ns: ("time.time_ns()", "ctx.replay_now().timestamp()"),
    uuid.uuid1: ("uuid.uuid1()", "ctx.uuid4()"),
    uuid.uuid4: ("uuid.uuid4()", "ctx.uuid4()"),
    os.urandom: ("os.urandom()", _RANDOM),
    **{
        getattr(random, name): (f"random.{name}()", f"ctx.random().{name}()")
        for name in random.__all__
        if inspect.ismethod(getattr(random, name)) and name not in ("seed", "getstate", "setstate")
    },
    **{
        getattr(secrets, name): (f"secrets.{name}()", _RANDOM)
        for name in ("choice", "randbelow", "randbits", "token_bytes", "token_hex", "token_urlsafe")
    },
}
if hasattr(uuid, "uuid7"):
    _INSTEAD[uuid.uuid7] = ("uuid.uuid7()", "ctx.uuid7()")
_CLOCK_CLASSES: dict[Any, tuple[str, tuple[str, ...], str]] = {
    datetime.datetime: ("datetime", ("now", "utcnow", "today"), _CLOCK),
    datetime.date: ("date", ("today",), "ctx.replay_now().date()"),
}

_SDK = __name__.partition(".")[0]
_INSTALLED = tuple({
    os.path.join(sysconfig.get_path(kind), "") for kind in ("stdlib", "platstdlib", "purelib", "platlib")
})

_checked: weakref.WeakSet[type] = weakref.WeakSet()


def check(workflow_cls: type) -> None:
    """Warn once per workflow type and call, and once per type about ``ctx.now()``."""
    if workflow_cls in _checked:
        return
    _checked.add(workflow_cls)
    name = getattr(workflow_cls, "__workflow_name__", workflow_cls.__name__)
    try:
        found = sorted(set(_calls(workflow_cls)), key=lambda call: (call[0] == _NOW, *call[2:]))
    except Exception:  # code that this check can't read must not stop a worker
        return
    for call, instead, filename, line in found:
        if call == _NOW:
            warnings.warn_explicit(
                f"workflow {name!r} calls ctx.now(), which returns the time the run started, not the current time. "
                "Use ctx.start_time for the start, or ctx.replay_now() for the current time.",
                FutureWarning, filename, line,
            )
            return
        warnings.warn_explicit(
            f"workflow {name!r} calls {call}, which returns another value on every replay. Use {instead} instead, "
            "or call it in an activity.",
            NonDeterministicCallWarning, filename, line,
        )


def _calls(workflow_cls: type) -> Iterator[tuple[str, str, str, int]]:
    handlers = [
        *getattr(workflow_cls, "__workflow_signals__", {}).values(),
        *getattr(workflow_cls, "__workflow_updates__", {}).values(),
        *getattr(workflow_cls, "__workflow_update_validators__", {}).values(),
    ]
    # Each function with the names of its parameters that hold the workflow context.
    todo: list[tuple[Any, frozenset[str]]] = [
        (getattr(workflow_cls, method, None), frozenset()) for method in ("__init__", *handlers)
    ]
    run = getattr(workflow_cls, "run", None)
    todo.append((run, frozenset(_parameters(run)[1:2])))
    package = workflow_cls.__module__.partition(".")[0]
    seen: set[tuple[types.CodeType, frozenset[str]]] = set()
    while todo:
        target, contexts = todo.pop()
        function = _own_function(target, package)
        if function is None or (function.__code__, contexts) in seen:
            continue
        seen.add((function.__code__, contexts))
        for target, call in _Function(function, workflow_cls, contexts).calls():
            found: tuple[str, str] | None = (_NOW, "") if target is _NOW else _instead(target)
            if found is not None:
                yield *found, function.__code__.co_filename, function.__code__.co_firstlineno + call.lineno - 1
            else:
                todo.append((target, _passed_on(target, call, contexts)))


def _parameters(function: Any) -> tuple[str, ...]:
    code = getattr(inspect.unwrap(function), "__code__", None) if callable(function) else None
    return code.co_varnames[:code.co_argcount + code.co_kwonlyargcount] if code else ()


def _passed_on(target: Any, call: ast.Call, contexts: frozenset[str]) -> frozenset[str]:
    """The parameters of ``target`` that get the workflow context from this call."""
    def is_context(value: ast.expr) -> bool:
        return isinstance(value, ast.Name) and value.id in contexts

    if not contexts or any(isinstance(argument, ast.Starred) for argument in call.args):
        return frozenset()
    names = _parameters(target)
    if names[:1] == ("self",) and isinstance(call.func, ast.Attribute):
        names = names[1:]
    found = {name for name, value in zip(names, call.args, strict=False) if is_context(value)}
    return frozenset(found | {keyword.arg for keyword in call.keywords if keyword.arg and is_context(keyword.value)})


def _own_function(target: Any, package: str) -> types.FunctionType | None:
    """The function behind a call, if it is workflow code."""
    target = inspect.unwrap(target) if callable(target) else target
    if isinstance(target, types.MethodType):
        target = target.__func__
    if not isinstance(target, types.FunctionType) or hasattr(target, "__activity_name__"):
        return None
    owner = (target.__module__ or "").partition(".")[0]
    if owner == _SDK or (owner != package and target.__code__.co_filename.startswith(_INSTALLED)):
        return None
    return target


def _instead(target: Any) -> tuple[str, str] | None:
    try:
        found = _INSTEAD.get(target)
    except TypeError:  # not hashable
        return None
    if found is None and isinstance(target, types.BuiltinMethodType) and isinstance(target.__self__, type):
        name, methods, instead = _CLOCK_CLASSES.get(target.__self__, ("", (), ""))
        if target.__name__ in methods:
            return f"{name}.{target.__name__}()", instead
    return found


class _Function(ast.NodeVisitor):
    """The calls that a function makes itself, with the objects they name."""

    def __init__(self, function: types.FunctionType, workflow_cls: type, contexts: frozenset[str]) -> None:
        self._function = function
        self._workflow_cls = workflow_cls
        self._found: list[tuple[Any, ast.Call]] = []
        code = function.__code__
        self._names: dict[str, Any] = dict.fromkeys((*code.co_varnames, *code.co_cellvars), _UNKNOWN)
        for name, cell in zip(code.co_freevars, function.__closure__ or (), strict=False):
            try:
                self._names[name] = cell.cell_contents
            except ValueError:  # not set yet
                self._names[name] = _UNKNOWN
        self._self = code.co_varnames[0] if code.co_argcount else None
        self._contexts = contexts

    def calls(self) -> list[tuple[Any, ast.Call]]:
        try:
            tree = ast.parse(textwrap.dedent(inspect.getsource(self._function)))
        except (OSError, SyntaxError, TypeError):
            return []  # no source, as in a frozen program
        # A name that gets another value may no longer be the context.
        self._contexts -= {
            node.id for node in ast.walk(tree) if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store)
        }
        for statement in getattr(tree.body[0], "body", []) if tree.body else []:
            self.visit(statement)
        return self._found

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            module = alias.name if alias.asname else alias.name.partition(".")[0]
            self._names[alias.asname or module] = sys.modules.get(module, _UNKNOWN)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        module = sys.modules.get(node.module or "") if node.level == 0 else None
        for alias in node.names:
            self._names[alias.asname or alias.name] = getattr(module, alias.name, _UNKNOWN)

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        """A nested function can be an effect, or never run."""

    visit_AsyncFunctionDef = visit_ClassDef = visit_FunctionDef  # type: ignore[assignment]

    def visit_Lambda(self, node: ast.Lambda) -> None:
        """As a nested function. The predicate of a wait is visited with its call."""

    def visit_Call(self, node: ast.Call) -> None:
        called = node.func
        if (isinstance(called, ast.Attribute) and called.attr == "now"
                and isinstance(called.value, ast.Name) and called.value.id in self._contexts):
            self._found.append((_NOW, node))
        else:
            self._found.append((self._resolve(called), node))
        self.visit(node.func)
        waits = isinstance(node.func, ast.Attribute) and node.func.attr == "wait_condition"
        for argument in (*node.args, *(keyword.value for keyword in node.keywords)):
            self.visit(argument.body if waits and isinstance(argument, ast.Lambda) else argument)

    def _resolve(self, node: ast.expr) -> Any:
        if isinstance(node, ast.Name):
            if node.id == self._self:
                return self._workflow_cls
            return self._names.get(node.id, self._function.__globals__.get(node.id, _UNKNOWN))
        if isinstance(node, ast.Attribute):
            owner = self._resolve(node.value)
            if isinstance(owner, types.ModuleType | type):
                return getattr(owner, node.attr, _UNKNOWN)
        return _UNKNOWN
