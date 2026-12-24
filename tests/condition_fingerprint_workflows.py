"""The workflow of the recorded condition fingerprint (#258). The fingerprint depends on its source."""

from __future__ import annotations

from durable_workflow import workflow


@workflow.defn(name="tests.replay.fingerprint-approval")
class FingerprintApproval:
    """A keyless wait whose fingerprint alone identifies it."""

    def __init__(self) -> None:
        self.approved = False

    @workflow.signal("approve")
    def approve(self) -> None:
        self.approved = True

    def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.wait_condition(lambda: self.approved)
        return "approved"
