"""A selection that is decided when it begins (durable-workflow/.github#942).

If a condition member already holds, it wins at once, the first one in the list,
and the selection starts nothing else.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any


@dataclass
class UnstartedMember:
    """A member that was not started, because another one had already won."""

    #: Return the operation, ready to be yielded.
    start: Callable[[], Any]
    cancelled: bool = False
    ended: bool = False
    value: Any = None
    failure: BaseException | None = None

    def cancel(self) -> None:
        self.cancelled = self.cancelled or not self.ended

    def settle(self, value: Any, *, failed: bool) -> None:
        self.ended = True
        if failed:
            self.failure = value
        else:
            self.value = value


def leaf_count(operation: Any) -> int:
    """How many durable operations a member has, nested groups included."""
    return sum(map(leaf_count, operation)) if isinstance(operation, list) else 1
