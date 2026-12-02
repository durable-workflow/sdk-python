"""Nested failure classification in the invocable-activity carrier (#419).

Consumes the same shared failure-envelope fixture as the worker paths
(durable-workflow/.github#543, vendored and pinned in
``tests/test_nested_failure_classification.py``). The innermost classified
error supplies ``failure.type``, ``failure.message`` and ``failure.details``;
``outcome.retryable`` is false if any classified layer is non-retryable.
"""
from __future__ import annotations

import asyncio
from typing import Any

import pytest

from durable_workflow import ActivityFailure, NonRetryableError
from durable_workflow.external_task_result import parse_external_task_result
from durable_workflow.invocable import InvocableActivityHandler
from tests.test_invocable import activity_input
from tests.test_nested_failure_classification import CASES, build_error

HANDLER = "billing.charge-card"


async def carrier_result(raise_error: BaseException) -> dict[str, Any]:
    async def handler(*_args: Any) -> None:
        raise raise_error

    output = await InvocableActivityHandler({HANDLER: handler}).handle(activity_input())
    parse_external_task_result(output)  # the result stays a valid external-task result
    return output


@pytest.mark.parametrize("case_id", list(CASES))
async def test_carrier_reports_fixture_classification(case_id: str) -> None:
    expected = CASES[case_id]["expected"]
    output = await carrier_result(build_error(case_id))
    failure = output["failure"]
    assert output["outcome"] == {"status": "failed", "retryable": not expected["non_retryable"], "recorded": True}
    assert failure["kind"] == "application"
    assert failure["classification"] == "application_error"
    assert failure["type"] == expected["exception_type"]
    assert failure["message"] == expected["message"]
    assert failure["details"] == expected["details"]
    assert failure["cancelled"] is False
    for wrapper in CASES[case_id]["input"]["wrappers"]:
        assert wrapper in failure["stack_trace"]


@pytest.mark.parametrize(
    "wrapper", [TypeError, ValueError, TimeoutError, asyncio.TimeoutError],
    ids=["TypeError", "ValueError", "TimeoutError", "asyncio.TimeoutError"],
)
async def test_classified_failure_keeps_classification_inside_special_wrappers(wrapper: type[Exception]) -> None:
    inner = ActivityFailure("ledger.period_closed", "The ledger period is closed", non_retryable=True)
    try:
        raise wrapper("wrapped") from inner
    except Exception as error:
        wrapped = error
    output = await carrier_result(wrapped)
    assert output["outcome"]["retryable"] is False
    assert (output["failure"]["kind"], output["failure"]["type"], output["failure"]["message"]) == (
        "application", "ledger.period_closed", "The ledger period is closed",
    )
    assert output["failure"]["timeout_type"] is None


async def test_top_level_non_retryable_error_is_unchanged() -> None:
    output = await carrier_result(NonRetryableError("card declined"))
    assert output["outcome"]["retryable"] is False
    assert (output["failure"]["type"], output["failure"]["message"], output["failure"]["details"]) == (
        "NonRetryableError", "card declined", None,
    )


@pytest.mark.parametrize(("error", "kind", "retryable"), [
    (TimeoutError("slow"), "timeout", True),
    (ValueError("bad input"), "decode_failure", False),
    (RuntimeError("crash"), "application", True),
])
async def test_unclassified_failures_keep_their_carrier_outcomes(
    error: Exception, kind: str, retryable: bool,
) -> None:
    output = await carrier_result(error)
    assert output["failure"]["kind"] == kind
    assert output["outcome"]["retryable"] is retryable
    assert output["failure"]["type"] == type(error).__name__


class _Unencodable:
    pass


def _cyclic() -> dict[str, Any]:
    details: dict[str, Any] = {}
    details["cycle"] = details
    return details


@pytest.mark.parametrize(
    "details", [_cyclic(), _Unencodable(), "x" * (65 * 1024)], ids=["cyclic", "unencodable", "oversized"],
)
async def test_unusable_details_are_omitted_without_losing_the_failure(details: Any) -> None:
    inner = ActivityFailure("ledger.period_closed", "The ledger period is closed", non_retryable=True, details=details)
    try:
        raise RuntimeError("Failed to post invoice") from inner
    except RuntimeError as error:
        output = await carrier_result(error)
    assert output["outcome"]["retryable"] is False
    assert (output["failure"]["type"], output["failure"]["message"]) == (
        "ledger.period_closed", "The ledger period is closed",
    )
    assert output["failure"]["details"] is None
