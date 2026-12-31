"""Read the pages of a run's history."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from ._sticky_workflow_cache import gapless

# The token of the page that starts at the first event.
HISTORY_START = "MA=="
LOGICAL_TURNS_REFUSED = (
    "This run was recorded with logical workflow turns, for staged patches, and this SDK version doesn't read them. "
    "Use durable-workflow 2.70.0 for it."
)


async def read_history_pages(
    events: list[dict[str, Any]], token: Any, fetch_page: Callable[[str], Awaitable[Any]], *, last: Any = None,
) -> list[dict[str, Any]]:
    """Add the pages from ``token`` on to ``events``, until there is no token.

    With ``last``, the claim's last event, it stops there: the run may have gone on since. A fresh reading, after a
    checkpoint or a cancellation's delivery, has no ``last`` yet. Its first page says where the history ends.
    """
    seen: set[str] = set()
    fresh = last is None
    while token is not None and (last is None or len(events) < last):
        if not isinstance(token, str) or not token.strip() or token in seen:
            raise ValueError("workflow history paging did not advance its opaque token")
        seen.add(token)
        page = await fetch_page(token)
        if not isinstance(page, Mapping) or not isinstance(page.get("history_events"), list):
            raise ValueError("workflow history page was not acknowledged")
        if any(not isinstance(event, dict) for event in page["history_events"]):
            raise ValueError("workflow history page contains a malformed event")
        events.extend(page["history_events"])
        token = page.get("next_history_page_token")
        if last is None:
            last = page.get("total_history_events")
    events = events[:last]
    if fresh and last is not None and (len(events) != last or not gapless(events)):
        raise ValueError(f"the workflow history has a gap or doesn't reach its end at event {last}")
    return events
