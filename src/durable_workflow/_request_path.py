"""Place caller-supplied identifiers into SDK request paths as one segment."""

from __future__ import annotations

from urllib.parse import quote

# Letters, digits and these characters stay literal: they cover every
# identifier the server stores ([A-Za-z0-9._:-]) plus "~", which ``quote``
# never escapes. Everything else, including "/", "?", "#", "%", spaces and
# non-ASCII text (as UTF-8), is percent-encoded.
_SAFE = "._:-~"


def path_segment(value: str) -> str:
    """Return ``value`` percent-encoded as exactly one request-path segment.

    The result can never add a path segment or start a query string or
    fragment, so the request reaches the endpoint the SDK method names.
    Identifiers that no encoding keeps in place are refused before anything
    is sent: an empty one leaves an empty segment that servers may collapse,
    and "." or ".." is removed by dot-segment normalization (percent-encoded
    dots are normalized the same way by RFC 3986 compliant intermediaries).
    """
    text = str(value)
    if text in ("", ".", ".."):
        raise ValueError(f"request path identifiers must be non-empty and not '.' or '..', not {text!r}")
    return quote(text, safe=_SAFE)
