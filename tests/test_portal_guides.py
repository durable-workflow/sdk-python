"""The examples in the portal's guides define what they claim, and run."""

from __future__ import annotations

import ast
import re
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import Client, Worker, activity, sync, workflow
from durable_workflow.activity import ActivityContext
from durable_workflow.client import WorkflowHandle
from durable_workflow.metrics import InMemoryMetrics
from durable_workflow.testing import WorkflowEnvironment

GUIDES = Path(__file__).parents[1] / "docs/guides"
PAGES = [
    "activities", "cancellation", "client", "errors", "messages", "observing", "testing", "values", "workers",
    "workflows",
]
# What a name in an example stands for.
TYPES: dict[str, Any] = {
    "ctx": workflow.WorkflowContext, "client": Client, "handle": WorkflowHandle, "context": ActivityContext,
    "env": WorkflowEnvironment, "worker": Worker, "activity": activity, "workflow": workflow,
}


@pytest.fixture(autouse=True)
def _no_extra_needed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("durable_workflow.PrometheusMetrics", InMemoryMetrics)


def has(owner: str, name: str) -> bool:
    # The logger is set on each context, not on its class.
    return hasattr(TYPES[owner], name) or (owner, name) == ("ctx", "logger")


def source(page: str) -> str:
    return (GUIDES / f"{page}.md").read_text()


def examples(page: str) -> dict[str, Any]:
    """Runs the page's examples one after the other, as a reader would paste them."""
    names: dict[str, Any] = {
        "__name__": page, "FulfilOrder": None, "charge": None, "Client": Client, "Worker": Worker,
    }
    for number, block in enumerate(re.findall(r"^```python\n(.*?)^```", source(page), re.M | re.S)):
        code = compile(block, f"{page}.md example {number}", "exec", dont_inherit=True)
        exec(code, names)
        if "WorkerInterceptor" in block:
            continue  # `context` is another type there.
        for node in ast.walk(ast.parse(block)):
            if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id in TYPES:
                assert has(node.value.id, node.attr), f"{page}: {node.value.id}.{node.attr}"
    return names


@pytest.mark.parametrize("page", PAGES)
def test_the_examples_load(page: str) -> None:
    examples(page)


@pytest.mark.parametrize("page", PAGES)
def test_the_methods_in_the_text_exist(page: str) -> None:
    text = re.sub(r"^```.*?^```", "", source(page), flags=re.M | re.S)
    for owner, name in re.findall(r"`(?:await |yield )?(ctx|client|handle|worker)\.(\w+)", text):
        assert has(owner, name), f"{owner}.{name}"
    if page == "client":
        for name in re.findall(r"`(\w+_(?:namespaces?|queues?|workers?|schedules?|id|ids|status|pass))`", text):
            if name not in {"workflow_id", "activity_id"}:
                assert hasattr(Client, name), name
                on_both = not re.search("worker|repair|retention|activity_timeout", name)
                assert hasattr(sync.Client, name) == on_both, name


def test_the_workflows_run() -> None:
    env = WorkflowEnvironment()
    for name, result in {
        "charge": "paid", "ship": None, "load-profile": "Ada", "check-stock": 1, "check-payment": 2,
        "reserve-flight": "f1", "reserve-hotel": "h1", "review": None, "process": "done", "normalize": "A",
        "download": None, "inspect": "fine", "ship-order": None, "notify": None, "reserve": None,
    }.items():
        env.register_activity_result(name, result)
    env.register_child_workflow_result("quote-shipping", 5)
    env.register_child_workflow_result("shipment", "sent")
    page = examples("workflows")
    assert env.execute_workflow(page["FulfilOrder"], "42") == {"payment": "paid"}
    assert env.execute_workflow(page["Order"], "42") == "sent"
    assert env.execute_workflow(page["BookTrip"]) == "booked"
    assert env.execute_workflow(page["Quote"], "42") == {"profile": "Ada", "shipping": 5}
    assert env.execute_workflow(page["Check"], "42") == []
    assert env.execute_workflow(page["ShipInTime"], "42") == "shipped"
    page = examples("activities")
    assert env.execute_workflow(page["Pay"], "42") == "paid"
    assert env.execute_workflow(page["Prepare"], "a") == "A"
    assert env.execute_workflow(page["InspectFile"], "job", "http://example.com") == "fine"
    assert env.execute_workflow(examples("cancellation")["ReserveStock"], "42") is None
    assert env.execute_workflow(examples("cancellation")["OrderWithApproval"], "42") == "too late"
    assert env.execute_workflow(examples("observing")["ProcessOrder"], "42") == "done"
    page = examples("testing")
    page["test_paid"]()
    page["test_too_late"]()
    page = examples("errors")
    env.register_activity("post-invoice", page["post_invoice"])
    assert env.execute_workflow(page["Bill"], {}) == "next month"
    page = examples("values")
    env.register_activity("ship", page["ship"])
    assert env.execute_workflow(page["Fulfil"], "42") == "on its way"
