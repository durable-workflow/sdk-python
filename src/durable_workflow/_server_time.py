"""The Server's times on this process's own clock."""

from __future__ import annotations

from datetime import datetime


def ends_at(deadline: datetime, server_time: datetime, asked: float) -> float:
    """When ``deadline`` comes on the monotonic clock. The request began at ``asked``.

    Both times have to be from the same answer. Several Servers can answer, and their clocks differ, as this machine's
    can. So a time is never compared with one from another answer, nor with the time of day here. Of two answers, the
    one whose request began later counts.
    """
    return asked + (deadline - server_time).total_seconds()
