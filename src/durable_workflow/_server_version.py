"""The oldest Server this SDK works with.

A worker checks it once, when it starts, and then uses everything that this
Server has.
"""

from __future__ import annotations

import re

MINIMUM = "3.77.0"

_RELEASE = re.compile(r"([0-9]+)\.([0-9]+)\.([0-9]+)(?:[-+].*)?")


def _numbers(version: object) -> tuple[int, ...] | None:
    match = _RELEASE.fullmatch(version) if isinstance(version, str) else None
    return tuple(int(number) for number in match.groups()) if match is not None else None


def problem(version: object, base_url: object) -> str | None:
    """What to tell the user if the Server is too old. One built from source is 0.0.0 and passes."""
    needs = f"This SDK needs Durable Workflow Server {MINIMUM} or later. The Server"
    if isinstance(base_url, str):
        needs += f" at {base_url}"
    found = _numbers(version)
    if found is None:
        return f"{needs} didn't say which version it is."
    if found == (0, 0, 0) or found >= (_numbers(MINIMUM) or ()):
        return None
    return f"{needs} is {version}."
