"""Search attribute values as they are sent (durable-workflow/.github#879).

The Server records them as written. Up to 3.76 it removed the space around a
text first, so code that counted on that goes on working in two cases where
the Server would now refuse the value.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

#: The characters that the Server removed up to 3.76.
TRIMMED = " \t\n\r\0\x0b"
_MAX_TEXT_BYTES = 2048
_MAX_KEYWORD_BYTES = 255
_DATE = re.compile(r"\d{4}-\d{2}-\d{2}[Tt]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:[Zz]|[+-]\d{2}:\d{2})")


def _size(text: str) -> int:
    return len(text.encode("utf-8", "surrogatepass"))


def _fitting(text: str, *limits: int) -> str:
    """The text, without the space around it only if that brings it below a limit."""
    trimmed = text.strip(TRIMMED)
    return trimmed if any(_size(trimmed) <= limit < _size(text) for limit in limits) else text


def as_sent(attributes: Mapping[str, Any]) -> dict[str, Any]:
    """What goes to the Server: a date without space around it, a text that fits, the rest as written.

    The SDK doesn't know an attribute's registered type. A text that is a date
    is taken as one, and a text that only fits a keyword without the space
    around it is sent without it.
    """
    sent: dict[str, Any] = {}
    for key, value in attributes.items():
        if isinstance(value, str):
            date = value.strip(TRIMMED)
            value = date if _DATE.fullmatch(date) else _fitting(value, _MAX_KEYWORD_BYTES, _MAX_TEXT_BYTES)
        elif isinstance(value, list | tuple):
            value = [_fitting(item, _MAX_KEYWORD_BYTES) if isinstance(item, str) else item for item in value]
        sent[key] = value
    return sent
