"""Open-run version usage for one change point (sdk-python#599).

Native Server's ``GET /api/workflow-version-usage`` (capability
``workflow_version_usage``) reports, for one workflow type and change ID, how
many open runs recorded a version below a proposed minimum (``legacy``), at or
above it (``current``), or no usable decision (``unknown``), plus one page of
those runs in run-ID order. Read it with
:meth:`durable_workflow.Client.workflow_version_usage`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal

from .errors import InvalidVersionUsageResponse

VersionUsageState = Literal["legacy", "current", "unknown"]
"""A run's state against the proposed minimum version."""

VersionUsageUnknownReason = Literal["marker_absent", "history_unavailable", "history_invalid"]
"""Why an ``unknown`` run has no usable decision."""

CAPABILITY = "workflow_version_usage"
MAX_LIMIT = 200
DEFAULT_LIMIT = 50
_STATES = ("legacy", "current", "unknown")
_UNKNOWN_REASONS = ("marker_absent", "history_unavailable", "history_invalid")
_OPEN_STATUSES = ("pending", "running", "waiting")
_MIN_I32 = -(2**31)
_MAX_I32 = 2**31 - 1
_PAGE_FIELDS = frozenset({
    "schema_version", "namespace", "workflow_type", "change_id", "min_version", "state", "consistency",
    "through_run_id", "counts", "runs", "limit", "returned_count", "has_more", "next_cursor",
})
_RUN_FIELDS = frozenset({"instance_id", "run_id", "status", "state", "recorded_version", "unknown_reason"})
_COUNT_FIELDS = frozenset({"total", "legacy", "current", "unknown"})


@dataclass(frozen=True)
class WorkflowVersionUsageCounts:
    """Open runs in each state, counted before the page's state filter."""

    total: int
    legacy: int
    current: int
    unknown: int


@dataclass(frozen=True)
class WorkflowVersionUsageRun:
    """One open run's recorded decision, or an explicit unknown.

    ``recorded_version`` is ``None`` exactly when ``state`` is ``"unknown"``,
    and then ``unknown_reason`` says why.
    """

    workflow_id: str
    run_id: str
    status: str
    state: VersionUsageState
    recorded_version: int | None
    unknown_reason: VersionUsageUnknownReason | None


@dataclass(frozen=True)
class WorkflowVersionUsagePage:
    """One live page of version usage; not a snapshot or a deployment fence.

    Runs that start, close or record a decision between pages change the
    counts. ``through_run_id`` is the highest run ID the cohort holds when the
    page was read. Pass ``next_cursor`` back unchanged, with the same filters,
    while ``has_more`` is true. ``raw`` keeps the Server's answer.
    """

    namespace: str | None
    workflow_type: str
    change_id: str
    min_version: int
    state: VersionUsageState | None
    through_run_id: str | None
    counts: WorkflowVersionUsageCounts
    runs: list[WorkflowVersionUsageRun]
    limit: int
    has_more: bool
    next_cursor: str | None
    raw: dict[str, Any] = field(repr=False, compare=False)


def _identity(value: object, name: str, maximum: int) -> str:
    if not isinstance(value, str) or not value.strip() or len(value.encode("utf-8")) > maximum:
        raise ValueError(f"version usage needs a nonblank {name} of at most {maximum} UTF-8 bytes")
    return value


def validate_query(
    workflow_type: object, change_id: object, min_version: object, state: object, limit: object, cursor: object,
) -> None:
    """Refuse a query native Server would refuse, before any request."""
    _identity(workflow_type, "workflow_type", 255)
    _identity(change_id, "change_id", 1024)
    if isinstance(min_version, bool) or not isinstance(min_version, int) or not _MIN_I32 <= min_version <= _MAX_I32:
        raise ValueError("version usage min_version must be a 32-bit integer")
    if state is not None and state not in _STATES:
        raise ValueError("version usage state must be 'legacy', 'current', 'unknown' or None")
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= MAX_LIMIT:
        raise ValueError(f"version usage limit must be from 1 to {MAX_LIMIT}")
    if cursor is not None and (not isinstance(cursor, str) or cursor == ""):
        raise ValueError("version usage cursor must be the nonempty opaque next_cursor of an earlier page")


def _invalid(message: str) -> InvalidVersionUsageResponse:
    return InvalidVersionUsageResponse(message)


def _count(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise _invalid("counts must be non-negative integers")
    return value


def _text(value: object, name: str, *, nullable: bool) -> str | None:
    if value is None and nullable:
        return None
    if not isinstance(value, str) or value == "":
        raise _invalid(f"{name} must be a nonempty string")
    return value


def _version(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or not _MIN_I32 <= value <= _MAX_I32:
        return None
    return value


def _run(row: object, minimum: int) -> WorkflowVersionUsageRun:
    if not isinstance(row, dict) or set(row) != _RUN_FIELDS:
        raise _invalid("a run must carry exactly the v1 run fields")
    workflow_id = _text(row["instance_id"], "a run's instance_id", nullable=False)
    run_id = _text(row["run_id"], "a run's run_id", nullable=False)
    status, state = row["status"], row["state"]
    if status not in _OPEN_STATUSES or state not in _STATES:
        raise _invalid("a run's status must be pending, running or waiting and its state legacy, current or unknown")
    version, reason = row["recorded_version"], row["unknown_reason"]
    if state == "unknown":
        if version is not None or reason not in _UNKNOWN_REASONS:
            raise _invalid("an unknown run needs no recorded_version and a known unknown_reason")
    elif _version(version) is None or reason is not None or (version < minimum) != (state == "legacy"):
        raise _invalid("a recorded version doesn't match its state against min_version")
    assert workflow_id is not None and run_id is not None
    return WorkflowVersionUsageRun(workflow_id, run_id, status, state, version, reason)


def read_page(
    answer: object,
    *,
    namespace: str,
    workflow_type: str,
    change_id: str,
    min_version: int,
    state: str | None,
    limit: int,
    cursor: str | None,
) -> WorkflowVersionUsagePage:
    """Check a v1 answer against the exact query and return the page.

    Like the PHP and Go clients, it refuses an answer for another namespace
    or query, counts that don't add up, runs out of order, outside the state
    filter or beyond ``through_run_id``, and a continuation that doesn't
    advance.
    """
    if not isinstance(answer, dict) or set(answer) != _PAGE_FIELDS:
        raise _invalid("not a workflow version-usage v1 answer")
    if answer["schema_version"] != 1 or answer["consistency"] != "live":
        raise _invalid("not a schema_version 1 live report")
    if (
        answer["namespace"] != namespace or answer["workflow_type"] != workflow_type
        or answer["change_id"] != change_id or _version(answer["min_version"]) != min_version
        or answer["state"] != state or isinstance(answer["limit"], bool) or answer["limit"] != limit
    ):
        raise _invalid("the answer doesn't match the client's namespace and the exact query")
    counts_row = answer["counts"]
    if not isinstance(counts_row, dict) or set(counts_row) != _COUNT_FIELDS:
        raise _invalid("counts must carry total, legacy, current and unknown")
    counts = WorkflowVersionUsageCounts(*(_count(counts_row[key]) for key in ("total", "legacy", "current", "unknown")))
    if counts.legacy + counts.current + counts.unknown != counts.total:
        raise _invalid("counts.total is not legacy + current + unknown")
    runs_rows, returned, has_more = answer["runs"], answer["returned_count"], answer["has_more"]
    if not isinstance(runs_rows, list) or not isinstance(has_more, bool):
        raise _invalid("runs must be a list and has_more a boolean")
    if isinstance(returned, bool) or returned != len(runs_rows) or returned > limit or returned > counts.total:
        raise _invalid("returned_count doesn't match the page's runs")
    next_cursor = _text(answer["next_cursor"], "next_cursor", nullable=True)
    through_run_id = _text(answer["through_run_id"], "through_run_id", nullable=True)
    if has_more != (next_cursor is not None) or (has_more and returned == 0):
        raise _invalid("has_more and next_cursor don't describe one continuation")
    if through_run_id is None and counts.total != 0:
        raise _invalid("through_run_id is missing for a non-empty cohort")
    remaining = {"legacy": counts.legacy, "current": counts.current, "unknown": counts.unknown}
    selected = counts.total if state is None else remaining[state]
    if has_more and (selected <= returned or returned != limit):
        raise _invalid("a continuation must fill its limit and leave matching runs")
    if cursor is None and not has_more and returned != selected:
        raise _invalid("a first page without a continuation must hold every selected run")
    if cursor is not None and next_cursor == cursor:
        raise _invalid("the continuation cursor doesn't advance")
    runs: list[WorkflowVersionUsageRun] = []
    previous: str | None = None
    for row in runs_rows:
        run = _run(row, min_version)
        remaining[run.state] -= 1
        if remaining[run.state] < 0:
            raise _invalid("a page holds more runs in a state than its count")
        if (
            (previous is not None and run.run_id <= previous)
            or through_run_id is None or run.run_id > through_run_id
            or (state is not None and run.state != state)
        ):
            raise _invalid("runs are out of run-ID order, beyond through_run_id or outside the state filter")
        runs.append(run)
        previous = run.run_id
    return WorkflowVersionUsagePage(
        namespace=namespace, workflow_type=workflow_type, change_id=change_id, min_version=min_version,
        state=state,  # type: ignore[arg-type]
        through_run_id=through_run_id, counts=counts, runs=runs, limit=limit, has_more=has_more,
        next_cursor=next_cursor, raw=answer,
    )
