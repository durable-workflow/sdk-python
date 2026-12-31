"""The Server's list of history event types, against the types that replay knows.

Replay passes over an event of a type it doesn't know. That is right for news about a run, and wrong for an event that
changes what the workflow does. So each type in the Server's list has a decision here, and CI also compares with the
list on the Server's main branch: a new type fails until someone has decided.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

ROOT = Path(__file__).parent.parent

# Replay passes over these.
PASSED_OVER = {
    # News about an open run, which authors nothing.
    "StartRejected": "a duplicate start that the Server refused",
    "RepairRequested": "a repair replaces a task and leaves the steps as they are",
    "WorkflowTimeoutCleanupStarted": "the cancellation request that comes with it starts the cleanup",
    "SelectionCandidateReady": "SelectionResolved says which member won",
    # Recorded with a run's outcome or after it, where replay has ended.
    "CancelRequested": "the outcome follows",
    "TerminateRequested": "the outcome follows",
    "ParentClosePolicyApplied": "recorded after the outcome",
    "ParentClosePolicyFailed": "recorded after the outcome",
    "ParentCloseCancellationRequested": "recorded after the outcome",
    "ArchiveRequested": "recorded after the outcome",
    "WorkflowArchived": "recorded after the outcome",
    # Recorded only for something that this SDK doesn't author.
    "ChildWorkflowAwaited": "no step of this SDK awaits a child through a selection handle",
    "FailureHandled": "only in runs imported from the PHP package",
    "ActivityOutcomeRejected": "only in runs imported from the PHP package",
    "SdkBehaviorFlagsActivated": "no SDK ever set a flag",
    # Only in a schedule's own history.
    "ScheduleCreated": "a schedule's history",
    "SchedulePaused": "a schedule's history",
    "ScheduleResumed": "a schedule's history",
    "ScheduleUpdated": "a schedule's history",
    "ScheduleDeleted": "a schedule's history",
    "ScheduleTriggerSkipped": "a schedule's history",
}


def server_types() -> set[str]:
    path = os.environ.get("SERVER_HISTORY_EVENTS") or ROOT / "tests/fixtures/server-history-event-types.json"
    listed = json.loads(Path(path).read_text())
    return set(listed["types"] if "types" in listed else listed["$defs"]["historyEventType"]["enum"])


def test_every_type_that_the_server_records_is_handled_or_passed_over_on_purpose() -> None:
    types = server_types()
    assert len(types) >= 80
    source = "".join(path.read_text() for path in (ROOT / "src/durable_workflow").rglob("*.py"))
    handled = {kind for kind in types if f'"{kind}"' in source}
    assert types - handled - set(PASSED_OVER) == set(), "decide what replay does with these types"
    assert handled & set(PASSED_OVER) == set(), "the source names these types now"
    assert set(PASSED_OVER) - types == set(), "the Server doesn't record these types"
