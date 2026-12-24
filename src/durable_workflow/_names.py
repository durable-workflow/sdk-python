"""Names that a workflow writes and that no Server can record as they are (durable-workflow/.github#989).

The Server removes a fixed set of characters from both ends of every text in a worker's answer. The next
replay would then find another name in history than in the code, and an empty name is refused each time.
So the workflow gets an error at its own line instead, before the SDK looks at the history.
"""

from __future__ import annotations

import re
from typing import Any

#: What the Server removes: spaces, line ends, and characters that nobody sees.
REMOVED = "".join(map(chr, (
    0x00, *range(0x09, 0x0E), 0x20, 0x85, 0xA0, 0xAD, 0x34F, 0x61C, 0x115F, 0x1160, 0x1680, 0x17B4, 0x17B5, 0x180E,
    *range(0x2000, 0x2010), 0x2028, 0x2029, 0x202F, 0x205F, *range(0x2060, 0x2066), *range(0x206A, 0x2070),
    0x2800, 0x3000, 0x3164, 0xFEFF, 0xFFA0, 0x1D159, *range(0x1D173, 0x1D17B), 0xE0020,
)))


def not_empty(option: str, value: Any) -> None:
    if not isinstance(value, str):
        raise ValueError(f"{option} must be a text, not {type(value).__name__}")
    if not value.strip(REMOVED):
        raise ValueError(f"{option} must not be empty")


def without_spaces_around(option: str, value: Any) -> None:
    """Refuse a name that is empty or has spaces at its ends."""
    not_empty(option, value)
    if value != value.strip(REMOVED):
        raise ValueError(f"{option} must not begin or end with a space: {value!r}")


_STREAM = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,190}")


def stream(option: str, value: Any) -> None:
    """Refuse a name that the Server doesn't take for an output stream. Spaces around it have never mattered."""
    not_empty(option, value)
    if _STREAM.fullmatch(value.strip(REMOVED)) is None:
        raise ValueError(
            f"{option} must be 1 to 191 ASCII letters, digits or ._:- and begin with a letter or digit: {value!r}"
        )
