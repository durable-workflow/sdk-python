"""Options that the Server takes only as an integer (durable-workflow/.github#879)."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


class WrongCall(ValueError, TypeError):
    """A call has a wrong argument. ``rule`` says what's allowed. The message also names the value that it *got*."""

    def __init__(self, rule: str, *got: Any) -> None:
        super().__init__(f"{rule}, not {got[0]!r}" if got else rule)
        self.rule = rule


def whole(name: str, value: Any, minimum: int = 1) -> Any:
    """``value`` as an integer, or an error that names the option.

    ``60.0`` and ``"60"``, as from an environment variable, become ``60``.
    """
    if value is None:
        return None
    number = value
    if isinstance(value, float) and value.is_integer() or (
        isinstance(value, str) and value.strip().removeprefix("+").isdecimal()
    ):
        number = int(value)
    if not isinstance(number, int) or isinstance(number, bool):
        raise WrongCall(f"{name} must be a whole number", value)
    if number < minimum:
        unit = "" if name == "max_attempts" else f" second{'' if minimum == 1 else 's'}"
        raise WrongCall(f"{name} must be >= {minimum}{unit}")
    return number


def whole_policy(policy: Any) -> Any:
    """A retry policy that was written as a map, with its numbers as integers."""
    if not isinstance(policy, Mapping):
        return policy
    numbers = dict(policy)
    if "max_attempts" in numbers:
        numbers["max_attempts"] = whole("max_attempts", numbers["max_attempts"])
    if isinstance(numbers.get("backoff_seconds"), list | tuple):
        numbers["backoff_seconds"] = [whole("backoff_seconds", wait, 0) for wait in numbers["backoff_seconds"]]
    return numbers
