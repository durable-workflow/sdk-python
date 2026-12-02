"""One corpus consumer that records the old API's absence as an observation."""

from __future__ import annotations

import gc
from datetime import datetime
from typing import Any

from durable_workflow import workflow
from durable_workflow.errors import ActivityFailed, ChildWorkflowFailed, DurableWorkflowError
from durable_workflow.workflow import WorkflowContext


def clock_text(ctx: WorkflowContext) -> str | None:
    accessor = getattr(ctx, "replay_now", None)
    if accessor is None:
        # Allows the identical corpus consumer to measure the pre-accessor base.
        return None
    try:
        return str(accessor().isoformat(timespec="microseconds"))
    except DurableWorkflowError as error:
        if type(error).__name__ != "ReplayClockUnavailable":
            raise
        return None


@workflow.defn(name="tests.replay.business-clock")
class ScalarBusinessClockWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        self.ctx = ctx
        observations = [clock_text(ctx)]
        legacy = [ctx.now().isoformat(timespec="microseconds")]
        yield ctx.schedule_activity("clock.first", [])
        observations.append(clock_text(ctx))
        legacy.append(ctx.now().isoformat(timespec="microseconds"))
        yield ctx.start_timer(2)
        observations.append(clock_text(ctx))
        legacy.append(ctx.now().isoformat(timespec="microseconds"))
        elapsed = None
        if observations[1] is not None and observations[2] is not None:
            before = datetime.fromisoformat(observations[1])
            elapsed = (datetime.fromisoformat(observations[2]) - before).total_seconds()
        return {"clock": observations, "legacy": legacy, "elapsed_seconds": elapsed}

    @workflow.query("clock")
    def clock(self) -> str | None:
        return clock_text(self.ctx)

    @workflow.query("async_clock")
    async def async_clock(self) -> Any:
        import asyncio

        before = clock_text(self.ctx)

        async def child_read() -> str | None:
            return clock_text(self.ctx)

        child = await asyncio.create_task(child_read())
        thread = await asyncio.to_thread(clock_text, self.ctx)
        await asyncio.sleep(0)
        return before, child, thread, clock_text(self.ctx)


@workflow.defn(name="tests.replay.business-clock-cyclic-finalizer")
class CyclicFinalizerBusinessClockWorkflow:
    """Code run by cyclic collection is disposal and cannot borrow time (#343)."""

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.schedule_activity("clock.first", [])
        collected: list[str | None] = []

        class Finalized:
            def __init__(self) -> None:
                self.cycle = self

            def __del__(self) -> None:
                collected.append(clock_text(ctx))

        Finalized()
        gc.collect()
        return {"clock": clock_text(ctx), "collected": collected}


@workflow.defn(name="tests.replay.business-clock-native-redrive")
class NativeRedriveBusinessClockWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        before = clock_text(ctx)
        yield ctx.schedule_activity("clock.first", [])
        return {"clock": [before, clock_text(ctx)], "legacy": ctx.now().isoformat(timespec="microseconds")}


@workflow.defn(name="tests.replay.business-clock-core-prefix-timer")
class PrefixedCoreTimerBusinessClockWorkflow:
    def run(self, ctx: WorkflowContext, name: str, seconds: int):  # type: ignore[no-untyped-def]
        observations = [clock_text(ctx)]
        yield ctx.schedule_activity("tests.redrive.first", [name])
        observations.append(clock_text(ctx))
        yield ctx.start_timer(seconds)
        observations.append(clock_text(ctx))
        return {"clock": observations, "legacy": ctx.now().isoformat(timespec="microseconds")}


@workflow.defn(name="tests.replay.business-clock-child")
class ChildBusinessClockWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        self.ctx = ctx
        observations = [clock_text(ctx)]
        legacy = [ctx.now().isoformat(timespec="microseconds")]
        value = yield ctx.start_child_workflow("clock.child", [])
        observations.append(clock_text(ctx))
        repeated = clock_text(ctx) == observations[-1]
        legacy.append(ctx.now().isoformat(timespec="microseconds"))
        failure = None
        try:
            yield ctx.start_child_workflow("clock.child", [])
        except ChildWorkflowFailed as error:
            failure = {"kind": error.failure_kind, "run": error.child_workflow_run_id, "message": str(error)}
        observations.append(clock_text(ctx))
        legacy.append(ctx.now().isoformat(timespec="microseconds"))
        return {"clock": observations, "legacy": legacy, "repeated": repeated, "result": value, "failure": failure}

    @workflow.query("clock")
    def clock(self) -> str | None:
        return clock_text(self.ctx)

    @workflow.query("explode")
    def explode(self) -> None:
        raise ValueError("child-clock-query-error")


@workflow.defn(name="tests.replay.business-clock-parallel-activity")
class ParallelActivityBusinessClockWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        self.ctx = ctx
        observed = [clock_text(ctx)]
        legacy = [ctx.now().isoformat(timespec="microseconds")]
        values = yield [ctx.schedule_activity("group.0", []), ctx.schedule_activity("group.1", [])]
        observed.append(clock_text(ctx))
        legacy.append(ctx.now().isoformat(timespec="microseconds"))
        failure = None
        try:
            yield [ctx.schedule_activity("group.0", []), ctx.schedule_activity("group.1", [])]
        except ActivityFailed as error:
            failure = {"activity_type": error.activity_type, "message": str(error)}
        observed.append(clock_text(ctx))
        legacy.append(ctx.now().isoformat(timespec="microseconds"))
        return {"values": values, "clock": observed, "legacy": legacy, "failure": failure}

    @workflow.query("clock")
    def clock(self) -> str | None:
        return clock_text(self.ctx)


@workflow.defn(name="tests.replay.business-clock-parallel-failure-gap")
class ParallelFailureBusinessClockWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        try:
            yield [ctx.schedule_activity("group.0", []), ctx.schedule_activity("group.1", [])]
        except ActivityFailed as error:
            return {"activity_type": error.activity_type, "message": str(error), "clock": clock_text(ctx),
                    "legacy": ctx.now().isoformat(timespec="microseconds")}
        raise AssertionError("expected the recorded group failure")


@workflow.defn(name="tests.replay.business-clock-parallel-timer")
class ParallelTimerBusinessClockWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        values = yield [ctx.sleep(1), ctx.sleep(2)]
        self.time = clock_text(ctx)
        return [values, self.time, clock_text(ctx)]

    @workflow.query("body-clock")
    def body_clock(self) -> str | None:
        return self.time


@workflow.defn(name="tests.replay.business-clock-parallel-child")
class ParallelChildBusinessClockWorkflow:
    size = 2
    nested = False

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        self.ctx = ctx
        children = [ctx.start_child_workflow("clock.child", [index]) for index in range(self.size)]
        if self.nested:
            children = [children[0], children[1:]]
        value = failure = None
        try:
            value = yield children
        except ChildWorkflowFailed as error:
            failure = [error.failure_kind, error.child_workflow_run_id, str(error)]
        self.time = clock_text(ctx)
        return {"values": value, "failure": failure, "clock": self.time, "repeated": clock_text(ctx)}

    @workflow.query("body-clock")
    def body_clock(self) -> str | None:
        return self.time

    @workflow.query("clock")
    def clock(self) -> str | None:
        return clock_text(self.ctx)


@workflow.defn(name="tests.replay.business-clock-parallel-mixed")
class ParallelMixedBusinessClockWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        self.ctx = ctx
        values = failure = None
        try:
            values = yield [ctx.schedule_activity("group.0", []), ctx.start_timer(1),
                            ctx.start_child_workflow("clock.child", [])]
        except ActivityFailed as error:
            failure = [error.activity_type, str(error)]
        except ChildWorkflowFailed as error:
            failure = [error.child_workflow_run_id, str(error)]
        self.time = clock_text(ctx)
        return {"values": values, "failure": failure, "clock": self.time, "repeated": clock_text(ctx),
                "legacy": ctx.now().isoformat(timespec="microseconds")}

    @workflow.query("clock")
    def clock(self) -> str | None:
        return clock_text(self.ctx)

    @workflow.query("body-clock")
    def body_clock(self) -> str | None:
        return self.time


@workflow.defn(name="tests.replay.tolerant-entry-clock")
class TolerantEntryWorkflow:
    """Catches unavailability at entry, so a carrier-less rebuild would build other state."""

    def __init__(self) -> None:
        self.entry: str | None = None

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        self.entry = clock_text(ctx)
        yield ctx.schedule_activity("clock.first", [])
        yield ctx.start_timer(2)
        return self.entry

    @workflow.query("entry")
    def entry_query(self) -> str | None:
        return self.entry

    @workflow.update("touch")
    def touch(self) -> str | None:
        return self.entry

    @workflow.update_validator("touch")
    def validate_touch(self) -> None:
        return None


@workflow.defn(name="tests.replay.empty-group-entry-clock")
class EmptyGroupEntryWorkflow:
    """An empty group carries the entry value into the next resume."""

    def __init__(self) -> None:
        self.entry: str | None = None

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield []
        self.entry = clock_text(ctx)
        yield ctx.schedule_activity("clock.first", [])
        yield ctx.start_timer(2)
        return self.entry

    @workflow.query("entry")
    def entry_query(self) -> str | None:
        return self.entry



@workflow.defn(name="tests.replay.business-clock-selection")
class SelectionBusinessClockWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        self.ctx = ctx
        selected = yield ctx.select({
            "first": ctx.schedule_activity("golden.activity-one", []),
            "second": ctx.schedule_activity("golden.activity-two", []),
        })
        observed = clock_text(ctx)
        self.selection = {
            "winner": selected.key,
            "portable": observed,
            "unchanged_prefix": observed == clock_text(ctx),
        }
        return self.selection

    @workflow.query("selection")
    def query_selection(self) -> dict[str, Any]:
        return {**self.selection, "callback": clock_text(self.ctx)}


@workflow.defn(name="tests.replay.business-clock-condition")
class ConditionBusinessClockWorkflow:
    """Satisfied waits keep the prior clock; a condition timeout reads its fire."""

    def __init__(self) -> None:
        self.ready = False

    @workflow.signal("approve")
    def approve(self) -> None:
        self.ready = True

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        entry = clock_text(ctx)
        yield ctx.schedule_activity("clock.first", [])
        before = clock_text(ctx)
        satisfied = yield ctx.wait_condition(lambda: self.ready, key="approval")
        after_satisfied = clock_text(ctx)
        repeated = clock_text(ctx) == after_satisfied
        timed_out = yield ctx.wait_condition(lambda: False, key="deadline", timeout=5)
        after_timeout = clock_text(ctx)
        immediate = yield ctx.wait_condition(lambda: True, key="immediate")
        after_immediate = clock_text(ctx)
        return {
            "entry": entry, "before": before, "satisfied": satisfied, "after_satisfied": after_satisfied,
            "repeated_reads_equal": repeated and clock_text(ctx) == after_immediate,
            "timed_out": not timed_out, "after_timeout": after_timeout,
            "immediate": immediate, "after_immediate": after_immediate,
        }


@workflow.defn(name="tests.condition-resolution-clock")
class ResolutionClockProbe:
    """Persists the first execution's read after a marked wait in the next command (server#1424)."""

    def __init__(self) -> None:
        self.ready = False

    @workflow.signal("approve")
    def approve(self, outcome: str = "ok") -> None:
        if outcome == "raise":
            raise RuntimeError("approval handler failed")
        self.ready = True

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.schedule_activity("clock.first", [])
        before = clock_text(ctx)
        yield ctx.wait_condition(lambda: self.ready, key="approval")
        after = clock_text(ctx)
        repeated = clock_text(ctx) == after
        yield ctx.schedule_activity("clock.echo", [before, after])
        return {"before": before, "after": after, "repeated": repeated}


@workflow.defn(name="tests.condition-resolution-clock-selection")
class SelectionThenWait:
    """After a marked wait, only awaits a selection loser authored before it (server#1424)."""

    def __init__(self) -> None:
        self.ready = False

    @workflow.signal("approve")
    def approve(self, outcome: str = "ok") -> None:
        self.ready = True

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        selected = yield ctx.select({
            "slow": ctx.schedule_activity("slow-activity", []),
            "fast": ctx.schedule_activity("fast-activity", []),
        })
        yield ctx.wait_condition(lambda: self.ready, key="approval")
        after = clock_text(ctx)
        slow = yield selected.handles["slow"].await_result()
        return {"after": after, "slow": slow}
