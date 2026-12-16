"""Holds ``Saga`` to the formal compensation model (durable-workflow/server#1840).

The Lean model in the server's ``formal/DurableWorkflow/Compensation`` proves
the order a saga unwinds in: reverse registration order with none skipped, a
stop at the first failure, failures named by registration order, and a single
unwind. ``tests/fixtures/formal/compensation-v1.json`` is the model's
``lake exe vectors compensation`` output, copied from the server's
``formal/vectors``; copy it again when it changes.

The model returns the first result from a repeated compensation, as Go does.
This helper refuses one with ``RuntimeError`` instead. Both run nothing a
second time, which is what this test holds it to.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from durable_workflow.errors import SagaCompensationFailed
from durable_workflow.workflow import Saga, WorkflowContext

VECTORS = json.loads((Path(__file__).parent / "fixtures" / "formal" / "compensation-v1.json").read_text())
SCENARIOS = [scenario for scenario in VECTORS["scenarios"] if not scenario["continue_on_error"]]


class _InitiatingFailure(Exception):
    pass


def _compensate(saga: Saga, orders: dict[int, int], fails: list[int], ran: list[int]) -> list[int]:
    """Drives one compensation: each yielded command completes, or fails when
    its registration order is listed. Returns the reported failures."""
    unwind = saga.compensate(_InitiatingFailure("forward step failed"))
    try:
        command = next(unwind)
        while True:
            order = orders[id(command)]
            ran.append(order)
            if order in fails:
                command = unwind.throw(RuntimeError(f"compensation {order} failed"))
            else:
                command = unwind.send(None)
    except StopIteration:
        return []
    except SagaCompensationFailed as failure:
        assert isinstance(failure.initiating_failure, _InitiatingFailure)
        return [failure.compensation_registration_order]


def test_the_vectors_are_the_models() -> None:
    assert VECTORS["fixture_schema"] == "durable-workflow.formal-compensation/v1"
    assert SCENARIOS, "no scenario without continue_on_error"


@pytest.mark.parametrize("scenario", SCENARIOS, ids=[scenario["id"] for scenario in SCENARIOS])
def test_saga_follows_the_formal_compensation_model(scenario: dict[str, Any]) -> None:
    saga = Saga(WorkflowContext(run_id="formal-compensation"))
    orders: dict[int, int] = {}
    ran: list[int] = []
    compensated = False
    for index, step in enumerate(scenario["steps"]):
        at = f"{scenario['id']} step {index}"
        if step["op"] == "add":
            try:
                saga.add_compensation(step["name"])
                outcome = "registered"
            except RuntimeError:
                outcome = "refused"
            assert outcome == step["expect"], at
            if outcome == "registered":
                # The command the saga keeps for this registration is the last
                # one it stored.
                orders[id(saga._compensations[-1].command)] = len(saga._compensations)
        elif step["op"] == "compensate":
            if compensated:
                with pytest.raises(RuntimeError, match="only compensate once"):
                    _compensate(saga, orders, step["fails"], ran)
            else:
                failed = _compensate(saga, orders, step["fails"], ran)
                assert failed == step["expect_failed"], at
                compensated = True
            assert ran == step["expect_ran"], at
        else:
            raise AssertionError(f"{at}: unknown op {step['op']}")
