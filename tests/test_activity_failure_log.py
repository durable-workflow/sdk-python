"""What the worker's log says after an activity failed: whether and when the next attempt follows."""

from __future__ import annotations

from typing import Any

import pytest

from durable_workflow.worker import _what_follows

LIMITED = {"max_attempts": 3, "backoff_seconds": [1, 5]}


@pytest.mark.parametrize("attempt,policy,expected", [
    (1, LIMITED, "the next attempt follows in 1 s"),
    (2, LIMITED, "the next attempt follows in 5 s"),
    (3, LIMITED, "this was the last attempt"),
    (250, {**LIMITED, "max_attempts": None}, "the next attempt follows in 5 s"),
    (1, {**LIMITED, "non_retryable_error_types": ["ValueError"]}, "non-retryable, so this was the last attempt"),
    (1, None, "it runs again if its retry policy allows it"),
])
def test_the_log_says_what_follows_a_failure(attempt: int, policy: dict[str, Any] | None, expected: str) -> None:
    claim = {"attempt_number": attempt, "retry_policy": policy}
    assert _what_follows(claim, False, {"ValueError", None}) == expected
