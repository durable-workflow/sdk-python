"""examples/order.py is the workflow on the portal's start page."""
from __future__ import annotations

import re
import sys
from html import unescape
from pathlib import Path

from examples.order import Order, charge, ship

from durable_workflow.testing import WorkflowEnvironment

sys.path.insert(0, str(Path(__file__).parents[1] / "scripts"))
import portal_example  # noqa: E402


def test_an_order_is_charged_and_shipped_after_the_wait() -> None:
    env = WorkflowEnvironment()
    env.register_activity("charge", charge)
    env.register_activity("ship", ship)
    assert env.execute_workflow(Order, "1001") == "TRACK-1001"
    assert [call.name for call in env.mock_calls] == ["charge", "ship"]


def test_the_start_page_shows_the_marked_lines() -> None:
    code = portal_example.excerpt(portal_example.EXAMPLE.read_text())
    lines = code.splitlines()
    assert 12 <= len(lines) <= 18
    assert max(map(len, lines)) <= 68
    assert unescape(re.sub(r"<[^>]+>", "", portal_example.render(code))) == code + "\n"
