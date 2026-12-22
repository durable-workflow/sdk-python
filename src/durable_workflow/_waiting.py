"""Why an open run waits, when no worker can take its next task.

A mistyped workflow type, activity type or task queue otherwise looks like a
slow run (durable-workflow/.github#921 holds the rule and the texts that all
SDKs share).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterator, Mapping
from typing import Any
from urllib.parse import quote

log = logging.getLogger("durable_workflow.client")

#: Seconds after which a waiting client asks, and logs what it finds.
WARN_AFTER_SECONDS = (5.0, 30.0)
_REQUEST_TIMEOUT_SECONDS = 5.0
_MOST_TYPES = 10


def result_poll_delays(most: float) -> Iterator[float]:
    """Delays between reads of a run: short at first, so that a fast run ends fast."""
    delay = min(0.05, most)
    while True:
        yield delay
        delay = min(delay * 1.5, most)


def describe_missing_worker(run: Mapping[str, Any], queue: Mapping[str, Any]) -> str | None:
    """Find the run's next task among the types that no worker of its queue takes."""
    name = queue["name"]
    for entry in queue["stats"]["type_coverage"]["by_type"]:
        kind, wanted = entry["task_kind"], entry["type"]
        if kind == "workflow":
            waits = run["wait_kind"] == "workflow-task" and wanted == run["workflow_type"]
        else:
            waits = kind == "activity" and wanted in str(run["wait_reason"]).split()
        if not waits:
            continue
        if entry["reason"] == "no_active_pollers":
            return f'no worker polls the task queue "{name}" yet'
        if entry["reason"] == "unsupported_type":
            known = sorted({
                known for poller in queue["pollers"] if poller["status"] == "active"
                for known in poller[f"supported_{kind}_types"]
            })
            types = ", ".join(f'"{known}"' for known in known[:_MOST_TYPES])
            if len(known) > _MOST_TYPES:
                types += f" and {len(known) - _MOST_TYPES} more"
            plural = "workflows" if kind == "workflow" else "activities"
            return (f'no worker on the task queue "{name}" runs the {kind} type "{wanted}" yet; '
                    f"its workers run {types or 'no ' + plural}")
    return None


class WaitingRun:
    """Asks the Server at set times whether a worker can take the run's next task."""

    def __init__(self, client: Any, workflow_id: str, timeout: float) -> None:
        self._client = client
        self._workflow_id = workflow_id
        self._started = asyncio.get_running_loop().time()
        # The last time is shortly before the caller's timeout, whose error carries the answer.
        last = timeout - min(1.0, timeout / 5)
        self._times = [(at, True) for at in WARN_AFTER_SECONDS if at < last] + [(last, False)]
        self.missing: str | None = None

    def next_check(self) -> float:
        """Seconds until the next question."""
        if not self._times:
            return float("inf")
        return max(0.0, self._started + self._times[0][0] - asyncio.get_running_loop().time())

    async def check(self, run_id: str | None = None) -> None:
        """Ask if it's time to, and keep the answer in ``missing``."""
        if self.next_check() > 0:
            return
        _, warn = self._times.pop(0)
        self.missing = await self._ask(run_id)
        if warn and self.missing is not None:
            log.warning('workflow "%s" waits: %s', self._workflow_id, self.missing)

    def explained(self, message: str) -> str:
        return message if self.missing is None else f"{message}: {self.missing}"

    async def _ask(self, run_id: str | None) -> str | None:
        path = f"/workflows/{quote(self._workflow_id, safe='')}"
        if run_id is not None:
            path += f"/runs/{quote(run_id, safe='')}"
        try:
            run = await self._read(path, self._workflow_id)
            queue = await self._read(f"/task-queues/{quote(run['task_queue'], safe='')}", run["task_queue"])
            return describe_missing_worker(run, queue)
        except Exception as error:
            # Only a hint: the wait itself goes on.
            log.debug("can't read why a workflow waits: %s", type(error).__name__)
            return None

    async def _read(self, path: str, context: str) -> Any:
        return await self._client._request("GET", path, context=context, timeout=_REQUEST_TIMEOUT_SECONDS, retry=False)
