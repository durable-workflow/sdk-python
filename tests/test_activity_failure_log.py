from __future__ import annotations

import logging
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import serializer
from durable_workflow.client import Client
from durable_workflow.worker import Worker


def reserve(order: str) -> None:
    raise ValueError(f"no stock for {order}")


async def test_the_log_of_a_failed_activity_starts_at_the_activity(caplog: pytest.LogCaptureFixture) -> None:
    worker = Worker(AsyncMock(spec=Client), task_queue="queue", worker_id="owner")
    worker.activities["reserve"] = reserve
    work: dict[str, Any] = {
        "task_id": "task", "activity_attempt_id": "attempt", "activity_type": "reserve", "payload_codec": "avro",
        "arguments": serializer.envelope(["A-17"], codec="avro"),
    }
    with caplog.at_level(logging.ERROR, logger="durable_workflow.worker"):
        assert await worker._run_activity_task_body(work) == "failed"
    record = next(record for record in caplog.records if record.exc_info)
    text = logging.Formatter().format(record)
    assert "ValueError: no stock for A-17" in text
    assert 'raise ValueError(f"no stock for {order}")' in text
    assert "durable_workflow/worker.py" not in text
