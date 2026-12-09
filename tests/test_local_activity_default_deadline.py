"""A local activity without timeouts gets a finite default start-to-close (durable-workflow/.github#528)."""

import pytest

from durable_workflow import DEFAULT_LOCAL_ACTIVITY_START_TO_CLOSE_TIMEOUT
from durable_workflow.workflow import RecordLocalActivity


def test_a_local_activity_without_timeouts_gets_the_default_start_to_close() -> None:
    command = RecordLocalActivity("work", [])

    assert DEFAULT_LOCAL_ACTIVITY_START_TO_CLOSE_TIMEOUT == 3600
    assert command.start_to_close_timeout == 3600
    assert command.schedule_to_close_timeout is None
    assert command.heartbeat_timeout is None


@pytest.mark.parametrize(
    ("options", "expected"),
    [
        ({"start_to_close_timeout": 5}, (5, None, None)),
        ({"schedule_to_close_timeout": 7}, (None, 7, None)),
        ({"heartbeat_timeout": 2}, (None, None, 2)),
    ],
)
def test_any_explicit_local_timeout_replaces_the_default(options: dict[str, int], expected: tuple) -> None:
    command = RecordLocalActivity("work", [], **options)

    assert (command.start_to_close_timeout, command.schedule_to_close_timeout, command.heartbeat_timeout) == expected
