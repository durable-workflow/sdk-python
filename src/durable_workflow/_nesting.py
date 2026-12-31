"""Go through whole values, however deeply they're nested.

A payload holds up to 1,024 lists and maps inside each other, and Python ends a
function that calls itself after 1,000 calls. So nothing here does.
"""
from __future__ import annotations

from collections.abc import Callable, Iterator
from copy import deepcopy
from typing import Any


def convert(value: Any, unfold: Callable[[Any], Any], max_depth: int) -> Any:
    """Rebuild *value* from what *unfold* returns for it and for everything in it.

    *unfold* returns a plain value, or a new list or dict of values that are
    still to be converted.
    """
    root = [value]
    waiting: list[tuple[Any, int]] = [(root, 0)]
    while waiting:
        container, depth = waiting.pop()
        for place, item in enumerate(container) if isinstance(container, list) else container.items():
            item = container[place] = unfold(item)
            if isinstance(item, list | dict):
                if depth == max_depth:
                    raise RecursionError(f"more than {max_depth} nested lists and maps")
                waiting.append((item, depth + 1))
    return root[0]


def maps_in(value: Any) -> Iterator[dict[Any, Any]]:
    """Every dict in a JSON value."""
    return (item for _, _, item in placed_maps([value]))


def placed_maps(root: list[Any]) -> Iterator[tuple[Any, Any, dict[Any, Any]]]:
    """Every dict in a JSON value, with the list or dict that holds it and its place there.

    The caller can put something else into that place, which isn't searched then.
    """
    waiting: list[Any] = [root]
    while waiting:
        container = waiting.pop()
        for place, item in enumerate(container) if isinstance(container, list) else container.items():
            if isinstance(item, dict):
                yield container, place, item
                if container[place] is not item:
                    continue
            if isinstance(item, list | dict):
                waiting.append(item)


def detached(value: Any) -> Any:
    """A deep copy of *value*."""
    try:
        return deepcopy(value)
    except RecursionError:
        pass
    # Copied from the inside out, each part finds the copies of what it contains.
    parts, seen = [value], {id(value)}
    for part in parts:
        if isinstance(part, dict):
            inner = [*part.keys(), *part.values()]
        elif isinstance(part, list | tuple | set | frozenset):
            inner = [*part]
        else:
            inner = [*getattr(part, "__dict__", {}).values()]
        for item in inner:
            if id(item) not in seen and not isinstance(item, str | bytes | int | float | type | None):
                seen.add(id(item))
                parts.append(item)
    copies: dict[int, Any] = {}
    for part in reversed(parts):
        deepcopy(part, copies)
    return deepcopy(value, copies)
