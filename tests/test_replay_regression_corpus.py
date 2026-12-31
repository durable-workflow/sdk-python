from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Mapping, Sequence
from copy import deepcopy
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from durable_workflow import (
    ActivityFailed,
    ActivityRetryPolicy,
    CancellationContext,
    Replayer,
    Worker,
    activity,
    serializer,
    workflow,
)
from durable_workflow._history_export import PORTABLE_BUNDLE_SCHEMA
from durable_workflow._workflow_turn_replay import UndeclaredStagedWorkflowPatch
from durable_workflow.client import PROTOCOL_VERSION, Client, WorkflowExecution, WorkflowStreamAppendItem
from durable_workflow.errors import (
    DurableWorkflowError,
    NonDeterministicReplayError,
    PayloadTypeMismatch,
    ServerError,
    UnsupportedSdkBehaviorFlag,
    WorkflowCancelled,
    WorkflowPayloadDecodeError,
)
from durable_workflow.retry_policy import TransportRetryPolicy
from durable_workflow.worker import RECORD_PARALLEL_FAILURE_ORDER_ENV
from durable_workflow.workflow import (
    ContinueAsNew,
    LocalActivityExecutionAborted,
    WorkflowContext,
    commands_to_server_commands,
    query_state,
    replay,
)
from tests.already_true_wait_workflow import AlreadyTrueWaitWorkflow
from tests.awaited_loser_workflow import AwaitedLoserWorkflow
from tests.business_clock_workflows import (
    ResolutionClockProbe,
    SelectionBusinessClockWorkflow,
)
from tests.cancelled_group_workflow import CancelledGroupWorkflow
from tests.cancelled_local_activity_workflow import CancelledLocalActivityWorkflow
from tests.cancelled_loser_workflow import CancelledLoserWorkflow
from tests.cancelled_race_workflow import CancelledRaceWorkflow
from tests.cancelled_wait_workflow import CancelledWaitWorkflow
from tests.condition_fingerprint_workflows import FingerprintApproval
from tests.deregistration_recovery import RecoveredWorkflow as FencedRecoveryWorkflow
from tests.ended_workflow import EndedWorkflow
from tests.failed_task_workflow import FailedTask
from tests.fake_server import accepts_registration
from tests.history_budget_workflows import NativeHistoryBudgetLoop
from tests.integration.test_an_unfit_signal import Typed as UnfitSignal
from tests.integration.test_cancellation_scope_update import UPDATE as SCOPE_UPDATE
from tests.integration.test_cancellation_scope_update import ScopeUpdateWorkflow
from tests.integration.test_cancellation_scope_waits import WAITS as SCOPE_WAITS
from tests.integration.test_cancellation_scope_waits import ScopeWaitsWorkflow
from tests.integration.test_cancellation_scopes import PARENT as SCOPE_PARENT
from tests.integration.test_cancellation_scopes import ScopeParentWorkflow
from tests.integration.test_selection_pairs import PAIRS as SELECTION_PAIRS
from tests.integration.test_selection_pairs import SelectionPairsWorkflow
from tests.integration.test_signal_external_workflow import IntegrationSenderWorkflow
from tests.late_scope_workflows import CleanupLongerThanItsTime, TimerForTheRestOfTheCleanup
from tests.left_open_workflows import LeavesAStepOpen
from tests.local_cleanup_workflows import LocalActivityAndTheCleanupTime, LocalActivityInACleanup
from tests.local_groups_workflow import LocalAndOtherSteps
from tests.mixed_cleanup_workflows import StepsInACleanup
from tests.names_workflows import NameOfSpaces, PatchWithASpace, SpaceAroundAName
from tests.now_workflows import StepsWorkflow
from tests.overlapping_scopes_workflows import OuterScopeAfterInner
from tests.own_scope_workflow import CancelsItsScope
from tests.query_task_helpers import leased_query_task
from tests.recorded_workflows import Approval
from tests.saga_workflows import SagaInAScope
from tests.scoped_children_workflows import ScopeWithTwoChildren
from tests.shielded_refund_workflows import RefundsInAShield
from tests.shielded_scope_workflow import ShieldedScopeWorkflow
from tests.step_after_scope_workflow import StepAfterScopeWorkflow
from tests.steps_before_workflow import StepsBeforeWorkflow
from tests.stopping_workflows import OrderWhileAWorkerStops
from tests.test_cancelled_timer_handle import ReawaitCancelledTimerHandle
from tests.test_condition_replay_drift import ConditionIdentityWorkflow
from tests.test_generator_lifecycle import CleanupSideEffect, PendingFinally
from tests.test_golden_history_replay import (
    GoldenSagaCompensationWorkflow,
    GoldenSignalWaitWorkflow,
    GoldenSingleActivityWorkflow,
    GoldenTimeoutWaitWorkflow,
    GoldenVersionMarkerWorkflow,
)
from tests.test_message_streams import MessageStreamWorkflow
from tests.test_native_export_replay import Continued as NativeExportContinued
from tests.test_native_export_replay import TwoArguments as NativeExportTwoArguments
from tests.test_parallel_failure_order import ReviewPlain, ReviewSelectCancel, ReviewZeroCommandCatch
from tests.test_parallel_group_boundaries import GroupAfterSelectionWithCancellation
from tests.test_parallel_group_policy import (
    CancelsParallelGroup,
    NestedParallelGroup,
    ParallelFailurePolicyWorkflow,
    SettlesParallelGroup,
)
from tests.test_parallel_member_failure_open_siblings import (
    NativeCaughtMemberFailure,
    NativeSettledGroupCaught,
    NativeUncaughtMemberFailure,
)
from tests.test_patch_history import (
    MixedPatchHelpersWorkflow,
    PatchCancellationWorkflow,
    PatchInsertionWorkflow,
    RepeatedPatchWorkflow,
)
from tests.test_pending_operation_replay import PendingOperation
from tests.test_poll_failure_backoff import RecoveredWorkflow
from tests.test_query_after_the_end import LongFailureWorkflow, ScopeBeforeFirstTaskWorkflow
from tests.test_redriven_runs import (
    RedriveSuccessorCancellationClockWorkflow,
    RedriveSuccessorMarkersWorkflow,
    RedriveSuccessorTimerWorkflow,
)
from tests.test_replay import PortableActivityCauses
from tests.test_replay_clock import (
    PersistedClockWorkflow,
    RedriveChangedStageWorkflow,
    RedriveVisibilityCleanupWorkflow,
    RedriveVisibilityWorkflow,
)
from tests.test_replay_verify import ReorderedWorkflow
from tests.test_run_closed_settlement_replay import AllFailureClosedWorkflow, SelectionLoserAtCloseWorkflow
from tests.test_signal_external_workflow import SenderWorkflow as ExternalSignalSenderWorkflow
from tests.test_staged_workflow_turn_replay import (
    DecisionWorkflow,
    PatchAfterGroupWorkflow,
    TurnTailWorkflow,
    claim_replay,
)
from tests.test_typed_values import CatchesMismatchWorkflow, TypedActivityResultsWorkflow
from tests.test_typed_workflow_values import TypedTerminalResult
from tests.test_worker import compatible_cluster_info
from tests.test_worker_status import RecoveryWorkflow as StatusRecoveryWorkflow
from tests.test_worker_transient_5xx_retry import FailoverCompletionWorkflow
from tests.test_workflow_identity import IdentityAcrossReplay, IdentityContinueAsNew
from tests.unencodable_workflow import (
    ArgumentNestedTooDeeply,
    HeartbeatsTooLarge,
    ResultTooLarge,
    StreamItemWithoutAPayload,
)
from tests.unnoticed_stop_workflow import UnnoticedStopWorkflow

FIXTURE_SCHEMA = "durable-workflow.replay-regression/v1"
FIXTURE_DIR = Path(__file__).parent / "fixtures" / "replay_regressions"


@workflow.defn(name="sdk.promoted-continue-replay")
class PromotedContinueReplay:
    def run(self, ctx: WorkflowContext, cursor: str) -> ContinueAsNew:
        return ctx.continue_as_new(cursor, target_build="promoted")


@workflow.defn(name="sdk.query-task-dispatch")
class QueryAuthorityWorkflow:
    calls = 0

    def run(self, ctx: WorkflowContext) -> int:
        return 7

    @workflow.query("current")
    def current(self) -> int:
        type(self).calls += 1
        return 7


@workflow.defn(name="tests.replay.parallel-metadata-producer")
class ParallelMetadataProducerWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        return (
            yield [
                ctx.schedule_activity("golden.activity-one", []),
                ctx.start_child_workflow("golden.child", []),
                ctx.start_timer(1),
            ]
        )


@workflow.defn(name="tests.replay.parallel-result-binding")
class ParallelResultBindingWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        results = yield [
            ctx.schedule_activity("position-first", []),
            ctx.schedule_activity("position-second", []),
        ]
        return {"results": results}


@workflow.defn(name="tests.replay.cold-replacement-satisfied-condition")
class ColdReplacementSatisfiedConditionWorkflow:
    def __init__(self) -> None:
        self.approved_by: str | None = None

    @workflow.signal("approve")
    def approve(self, approver: str) -> None:
        self.approved_by = approver

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        before_condition = yield ctx.schedule_activity("before-condition", [])
        yield ctx.wait_condition(
            lambda: self.approved_by is not None,
            key="approved",
        )
        after_condition = yield ctx.schedule_activity("after-condition", [])
        return {
            "status": "completed",
            "before_condition": before_condition,
            "approved_by": self.approved_by,
            "after_condition": after_condition,
        }


@workflow.defn(name="tests.replay.selection-await-marker")
class SelectionAwaitMarkerWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        selected = yield ctx.select(
            {
                "slow": ctx.schedule_activity("slow-activity", []),
                "fast": ctx.schedule_activity("fast-activity", []),
            }
        )
        return {"winner": selected.key, "winner_value": selected.result()}


@workflow.defn(name="tests.replay.selection-missing-nested-opening")
class SelectionMissingNestedOpeningWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        selected = yield ctx.select(
            {
                "nested": [
                    ctx.schedule_activity("nested-first", []),
                    ctx.schedule_activity("nested-second", []),
                ],
                "winner": ctx.schedule_activity("winner", []),
            }
        )
        yield ctx.schedule_activity("post-winner", [])
        return selected.result()


@workflow.defn(name="tests.replay.selection-cancellation-query")
class SelectionCancellationQueryWorkflow:
    def __init__(self) -> None:
        self.state = "before-cancel"

    @workflow.query("state")
    def current_state(self) -> str:
        return self.state

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        selected = yield ctx.select(
            {
                "slow": ctx.schedule_activity("slow-activity", []),
                "fast": ctx.schedule_activity("fast-activity", []),
            }
        )
        yield selected.handles["slow"].cancel()
        self.state = "after-cancel"
        return self.state


@workflow.defn(name="tests.replay.nested-parallel-path")
class NestedParallelPathWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        return (
            yield [
                ctx.schedule_activity("path-first", []),
                [
                    ctx.start_child_workflow("path-child", []),
                    ctx.start_timer(1),
                ],
            ]
        )


@workflow.defn(name="tests.replay.workflow-stream-author")
class WorkflowStreamAuthorWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.append_workflow_stream(
            "output",
            [WorkflowStreamAppendItem(payload={"message": "once"})],
        )
        yield ctx.close_workflow_stream("output")
        return "done"


@workflow.defn(name="tests.replay.recorded-side-effect")
class RecordedSideEffectWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        def unexpected_execution() -> int:
            raise AssertionError("recorded side effect callable ran during replay")

        return (yield ctx.side_effect(unexpected_execution))


@workflow.defn(name="tests.replay.paged-recorded-side-effects")
class PagedRecordedSideEffectsWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        def unexpected_execution() -> int:
            raise AssertionError("recorded side effect callable ran during replay")

        first = yield ctx.side_effect(unexpected_execution)
        second = yield ctx.side_effect(unexpected_execution)
        return first + second


@workflow.defn(name="tests.replay.workflow-memo-author")
class WorkflowMemoAuthorWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.upsert_memo(
            {
                "binary": b"same",
                "double": 7.0,
                "invalid_binary": b"\xff\x00",
                "long": 7,
                "nested": {"beta": 2, "alpha": 1},
                "text": "same",
            }
        )
        return "memo-replayed"


@workflow.defn(name="tests.replay.yielded-continue-after-metadata")
class YieldedContinueAfterMetadataWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.upsert_search_attributes({"stage": "continued"})
        yield ctx.upsert_memo({"added": "from-upsert", "overwritten": "after"})
        yield ctx.continue_as_new("successor")


@workflow.defn(name="tests.replay.local-activity-cold-result")
class LocalActivityColdResultWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        return (yield ctx.local_activity("golden.local", []))


@workflow.defn(name="tests.replay.prepared-local-cold-results")
class PreparedLocalColdResultsWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        first = yield ctx.local_activity("prepared.first", [])
        second = yield ctx.local_activity("prepared.second", [])
        return [first, second]


@workflow.defn(name="tests.replay.prepared-local-group-cold-results")
class PreparedLocalGroupColdResultsWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        return (yield [ctx.local_activity("prepared.first", []), ctx.local_activity("prepared.second", [])])


@workflow.defn(name="tests.replay.cooperative-timeout-cleanup-cause")
class CooperativeTimeoutCleanupCauseWorkflow:
    """Cancellation handling written before timeout cleanup also catches it."""

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        try:
            yield ctx.start_timer(120)
        except WorkflowCancelled as exc:
            context = exc.context
            assert isinstance(context, CancellationContext)
            return [type(exc).__name__, context.cause, exc.request_id]
        return "not cancelled"


@workflow.defn(name="tests.replay.cooperative-timeout-cleanup-interruption")
class CooperativeTimeoutCleanupInterruptionWorkflow:
    """Cleanup runs shielded, then the delivered timeout interruption escapes (server#1201)."""

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        try:
            yield ctx.start_timer(120)
        except WorkflowCancelled:
            with ctx.cancellation_shield():
                yield ctx.start_timer(1)
            raise
        return "not cancelled"


@workflow.defn(name="tests.replay.child-policy-author")
class ChildPolicyAuthorWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        return (yield ctx.start_child_workflow("child", []))


@workflow.defn(name="tests.replay.child-timeout-cleanup")
class ChildTimeoutCleanupWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        return (
            yield ctx.start_child_workflow(
                "cleaning-child", [], execution_timeout_seconds=60, timeout_cleanup_seconds=10,
            )
        )


class UnsupportedAsyncWorkflow:
    __workflow_name__ = "tests.replay.unsupported-async"

    async def run(self, ctx: WorkflowContext) -> str:
        return "body was never executed"


class UnsupportedAsyncSignalWorkflow:
    __workflow_name__ = "tests.replay.unsupported-async-signal"

    @workflow.signal("change")
    async def receive(self) -> None:
        raise AssertionError("unsupported signal body must never run")

    def run(self, ctx: WorkflowContext) -> str:
        return "done"


@workflow.defn(name="tests.replay.entry-arguments-required")
class RequiredEntryArgumentWorkflow:
    def run(self, ctx: WorkflowContext, amount: int, required: int) -> int:
        raise AssertionError("incompatible entry body must never run")


@workflow.defn(name="tests.replay.nexus-terminal-delivery")
class NexusTerminalDeliveryWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        result = yield ctx.call_nexus_service(
            "greeter", "shared", "greet", ["Ada"],
            target_namespace="shared", idempotency_key="original-call",
        )
        return result.result


@workflow.defn(name="tests.replay.nexus-cooperative-delivery")
class NexusCooperativeDeliveryWorkflow:
    def run(self, ctx: WorkflowContext, cleanup_seconds: int = 0):  # type: ignore[no-untyped-def]
        try:
            yield ctx.call_nexus_service(
                "greeter", "shared", "greet", ["Ada"],
                target_namespace="shared", idempotency_key="original-call",
            )
        except WorkflowCancelled as error:
            if cleanup_seconds:
                with ctx.cancellation_shield():
                    yield ctx.start_timer(cleanup_seconds)
            return error.request_id


@workflow.defn(name="tests.replay.schedule-origin-window")
class ScheduleOriginWindowWorkflow:
    """Picks its processing window from the schedule occurrence (.github#243)."""

    def run(self, ctx: WorkflowContext) -> Any:
        origin = ctx.schedule_origin
        if origin is None:
            return None
        return {
            "schedule_id": origin.schedule_id,
            "window_end": None if origin.occurrence_time is None else origin.occurrence_time.isoformat(),
            "trigger_number": origin.trigger_number,
        }


@workflow.defn(name="tests.replay.provisional-activity-arguments")
class ProvisionalActivityArgumentsWorkflow:
    """Recorded with provisional delivery and Avro JSON activity arguments (sdk-python#539)."""

    def run(self, ctx: Any, value: dict[str, Any]) -> Any:
        result = yield ctx.schedule_activity("tests.replay.provisional-echo", [value])
        return {"result": result, "result_keys": list(result)}


@workflow.defn(name="tests.replay.blank-failure")
class BlankFailureWorkflow:
    def run(self, ctx: WorkflowContext, message: str) -> None:
        raise AssertionError(message)


@workflow.defn(name="tests.search.attributes.as.written")
class SearchAttributesAsWrittenWorkflow:
    def run(self, ctx: WorkflowContext) -> Any:
        yield ctx.upsert_search_attributes({
            "Stage": "  open  ", "Note": "", "Blank": "   ", "Due": " 2026-12-24T10:00:00Z ",
            "Count": 2.0, "Gone": None,
        })
        yield ctx.start_timer(1)
        return "done"


@workflow.defn(name="tests.restarted.worker")
class RestartedWorkerWorkflow:
    """Its worker was killed during the activity and started again with the same ID."""

    def run(self, ctx: WorkflowContext, order: str) -> Any:
        charged = yield ctx.schedule_activity("repro.act", [])
        yield ctx.sleep(1)
        return {"order": order, "charged": charged}


@workflow.defn(name="tests.late.activity.worker")
class LateActivityWorkerWorkflow(RestartedWorkerWorkflow):
    """Its activity waited until a worker with the activity's type started."""


@workflow.defn(name="tests.activity.during.outage")
class ActivityDuringOutageWorkflow(RestartedWorkerWorkflow):
    """The Server didn't answer the checks of its running activity for a while."""


@workflow.defn(name="tests.completed.by.another.worker")
class CompletedByAnotherWorkerWorkflow(RestartedWorkerWorkflow):
    """run_until() of a second worker on the queue got none of its tasks."""


@workflow.defn(name="tests.forgotten.yield.passed")
class ForgottenYieldWorkflow(RestartedWorkerWorkflow):
    """An earlier release ran it past an activity that it created without yield."""

    def run(self, ctx: WorkflowContext, order: str) -> Any:
        ctx.schedule_activity("repro.mail", [order])
        return (yield from super().run(ctx, order))


WORKFLOWS = [
    ForgottenYieldWorkflow,
    CompletedByAnotherWorkerWorkflow,
    ActivityDuringOutageWorkflow,
    LateActivityWorkerWorkflow,
    RestartedWorkerWorkflow,
    ReorderedWorkflow,
    ChildTimeoutCleanupWorkflow,
    NativeExportTwoArguments,
    NativeExportContinued,
    ScheduleOriginWindowWorkflow,
    ExternalSignalSenderWorkflow,
    IntegrationSenderWorkflow,
    ResolutionClockProbe,
    SelectionBusinessClockWorkflow,
    PendingFinally,
    BlankFailureWorkflow,
    SearchAttributesAsWrittenWorkflow,
    NativeHistoryBudgetLoop,
    ProvisionalActivityArgumentsWorkflow,
    IdentityAcrossReplay,
    IdentityContinueAsNew,
    PromotedContinueReplay,
    PersistedClockWorkflow,
    RedriveChangedStageWorkflow,
    RedriveSuccessorCancellationClockWorkflow,
    RedriveSuccessorMarkersWorkflow,
    RedriveSuccessorTimerWorkflow,
    RedriveVisibilityCleanupWorkflow,
    RedriveVisibilityWorkflow,
    NexusCooperativeDeliveryWorkflow,
    NexusTerminalDeliveryWorkflow,
    UnsupportedAsyncWorkflow,
    UnsupportedAsyncSignalWorkflow,
    ChildPolicyAuthorWorkflow,
    ColdReplacementSatisfiedConditionWorkflow,
    CooperativeTimeoutCleanupCauseWorkflow,
    CooperativeTimeoutCleanupInterruptionWorkflow,
    GoldenSagaCompensationWorkflow,
    GoldenSignalWaitWorkflow,
    GoldenSingleActivityWorkflow,
    GoldenTimeoutWaitWorkflow,
    GoldenVersionMarkerWorkflow,
    LocalActivityColdResultWorkflow,
    PreparedLocalColdResultsWorkflow,
    PreparedLocalGroupColdResultsWorkflow,
    NestedParallelPathWorkflow,
    ParallelMetadataProducerWorkflow,
    ParallelResultBindingWorkflow,
    PatchCancellationWorkflow,
    PatchInsertionWorkflow,
    MixedPatchHelpersWorkflow,
    RepeatedPatchWorkflow,
    DecisionWorkflow,
    TurnTailWorkflow,
    PendingOperation,
    RecoveredWorkflow,
    FailoverCompletionWorkflow,
    FencedRecoveryWorkflow,
    PagedRecordedSideEffectsWorkflow,
    RecordedSideEffectWorkflow,
    SelectionAwaitMarkerWorkflow,
    SelectionCancellationQueryWorkflow,
    SelectionMissingNestedOpeningWorkflow,
    SelectionLoserAtCloseWorkflow,
    AllFailureClosedWorkflow,
    NativeCaughtMemberFailure,
    NativeSettledGroupCaught,
    NativeUncaughtMemberFailure,
    ReviewPlain,
    ReviewSelectCancel,
    GroupAfterSelectionWithCancellation,
    ReviewZeroCommandCatch,
    WorkflowStreamAuthorWorkflow,
    WorkflowMemoAuthorWorkflow,
    YieldedContinueAfterMetadataWorkflow,
    StatusRecoveryWorkflow,
    TypedActivityResultsWorkflow,
    CatchesMismatchWorkflow,
    TypedTerminalResult,
    FingerprintApproval,
    Approval,
]
WORKFLOW_TYPES = {str(getattr(workflow, "__workflow_name__", workflow.__name__)): workflow for workflow in WORKFLOWS}
WORKFLOW_TYPES["tests.replay.condition-identity"] = ConditionIdentityWorkflow
WORKFLOW_TYPES["tests.already-true-wait"] = AlreadyTrueWaitWorkflow
WORKFLOW_TYPES["tests.now.steps"] = StepsWorkflow
WORKFLOW_TYPES["tests.cancelled-group"] = CancelledGroupWorkflow
WORKFLOW_TYPES["tests.ended"] = EndedWorkflow
WORKFLOW_TYPES["tests.cancelled-local-activity"] = CancelledLocalActivityWorkflow
WORKFLOW_TYPES["tests.unnoticed-stop"] = UnnoticedStopWorkflow
WORKFLOW_TYPES["tests.cancelled-race"] = CancelledRaceWorkflow
WORKFLOW_TYPES["tests.cancelled-wait"] = CancelledWaitWorkflow
WORKFLOW_TYPES["tests.step-after-scope-delivery"] = StepAfterScopeWorkflow
WORKFLOW_TYPES["tests.shielded-scope"] = ShieldedScopeWorkflow
WORKFLOW_TYPES["tests.awaited-loser"] = AwaitedLoserWorkflow
WORKFLOW_TYPES["tests.steps-before"] = StepsBeforeWorkflow
WORKFLOW_TYPES["tests.cancelled-loser"] = CancelledLoserWorkflow
WORKFLOW_TYPES["tests.replay.entry-arguments-required"] = RequiredEntryArgumentWorkflow
WORKFLOW_TYPES["tests.replay.parallel-failure-policy"] = ParallelFailurePolicyWorkflow
WORKFLOW_TYPES["tests.parallel-cancel-remaining"] = CancelsParallelGroup
WORKFLOW_TYPES["tests.parallel-settle"] = SettlesParallelGroup
WORKFLOW_TYPES["tests.parallel-nested-list"] = NestedParallelGroup
WORKFLOW_TYPES["tests.local-and-other-steps"] = LocalAndOtherSteps
WORKFLOW_TYPES["unfit-typed"] = UnfitSignal
WORKFLOW_TYPES["leaves-a-step-open"] = LeavesAStepOpen
WORKFLOW_TYPES["cancels-its-scope"] = CancelsItsScope
WORKFLOW_TYPES["tests.failed-task"] = FailedTask
WORKFLOW_TYPES["portable-activity-causes"] = PortableActivityCauses


BEHAVIOR_FLAG_TIMER_RUNS: list[None] = []


@workflow.defn(name="tests.behavior-flags.timer")
class BehaviorFlagTimer:
    """The two-turn workflow the SDK behaviour flag fixtures were recorded with (sdk-python#516)."""

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        BEHAVIOR_FLAG_TIMER_RUNS.append(None)
        yield ctx.start_timer(1)
        return "done"


WORKFLOW_TYPES["tests.behavior-flags.timer"] = BehaviorFlagTimer


@workflow.defn(name="conformance.failure.causes.workflow")
class ObserveFailureCauses:
    """The cross-SDK cause adapter's workflow (scripts/conformance/activity_failure_causes)."""

    def run(self, ctx: WorkflowContext, request: dict[str, str]):  # type: ignore[no-untyped-def]
        try:
            yield ctx.schedule_activity(
                "conformance.failure.causes.activity", [{}], queue=request["activity_queue"],
                retry_policy=ActivityRetryPolicy(
                    max_attempts=3, backoff_seconds=[0], non_retryable_error_types=["ledger.storage_busy"],
                ),
                start_to_close_timeout=10,
            )
        except ActivityFailed as failure:
            payload = failure.exception_payload or {}
            details = serializer.decode_envelope(payload.get("details"), codec=payload.get("details_payload_codec"))
            return {
                "exception_type": failure.exception_type, "message": str(failure),
                "non_retryable": failure.non_retryable, "details_value": details,
                "causes": [{"type": cause.failure_type, "message": cause.message} for cause in failure.causes],
            }
        raise AssertionError("the conformance activity unexpectedly succeeded")


WORKFLOW_TYPES["conformance.failure.causes.workflow"] = ObserveFailureCauses


@workflow.defn(name="tests.replay.lost-worker-reason")
class LostWorkerReason:
    """Returns why the activity lost its worker (durable-workflow/server#2114)."""

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        try:
            yield ctx.schedule_activity("charge", [])
        except ActivityFailed as failure:
            return failure.lease_loss_reason()
        raise AssertionError("the recorded activity failed")


@workflow.defn(name="tests.replay.charge-again-after-a-lost-worker")
class ChargeAgainAfterALostWorker:
    """A worker stopped and lost the activity's result; the workflow runs it again (.github#933)."""

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        try:
            return (yield ctx.schedule_activity("charge", []))
        except ActivityFailed as failure:
            if failure.lease_loss_reason() != "worker_deregistered":
                raise
        return (yield ctx.schedule_activity("charge", []))


@workflow.defn(name="tests.replay.quiet-window")
class QuietWindow:
    """Waits for a change, then until no further one arrives (sdk-python#682)."""

    def __init__(self) -> None:
        self.latest = self.changes = 0

    @workflow.signal("changed")
    def changed(self, revision: int) -> None:
        self.latest = max(self.latest, revision)
        self.changes += 1

    def run(self, ctx: WorkflowContext, entity: str):  # type: ignore[no-untyped-def]
        yield ctx.wait_condition(lambda: self.latest > 0, key="first-change")
        seen = self.changes
        more = yield ctx.wait_condition(lambda: self.changes > seen, key="quiet-window", timeout=8)
        latest = yield ctx.schedule_activity("refresh", [entity, self.latest])
        return {"seen": seen, "more": more, "latest": latest}


@workflow.defn(name="tests.replay.approval-or-deadline")
class ApprovalOrDeadline:
    """Two races in a row. The first one is decided when it begins (.github#942)."""

    def __init__(self) -> None:
        self.approvals = 0

    @workflow.signal("approve")
    def approve(self) -> None:
        self.approvals += 1

    def run(self, ctx: WorkflowContext, order: str):  # type: ignore[no-untyped-def]
        yield ctx.schedule_activity("charge", [order])
        winners = []
        for needed in (1, 2):
            won = yield ctx.select({
                "deadline": ctx.start_timer(1),
                "approved": ctx.wait_condition(lambda needed=needed: self.approvals >= needed, key="approval"),
            })
            winners.append(won.key)
        shipped = yield ctx.schedule_activity("ship", [order])
        return {"winners": winners, "shipped": shipped}


@workflow.defn(name="tests.replay.race-then-step")
class RaceThenStep:
    """A race that is decided when it begins, then another step (.github#942)."""

    def __init__(self) -> None:
        self.count = 0

    @workflow.signal("go")
    def go(self, value: object) -> None:
        self.count += 1

    def run(self, ctx: WorkflowContext, work: dict[str, int]):  # type: ignore[no-untyped-def]
        yield ctx.schedule_activity("race.work", [work["ms"]])
        won = yield ctx.select([ctx.start_timer(60), ctx.wait_condition(lambda: self.count > 0, key="ready")])
        yield ctx.schedule_activity("race.work", [work["ms"]])
        yield ctx.start_timer(1)
        return str(won.index)


@workflow.defn(name="tests.replay.approval-race")
class ApprovalRace:
    """A race that a refusal must not decide, then a group (sdk-python#710)."""

    def __init__(self) -> None:
        self.answers: list[bool] = []

    @workflow.signal("approve")
    def approve(self, value: bool) -> None:
        self.answers.append(value)

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        first = yield ctx.select({
            "approved": ctx.wait_condition(lambda: any(self.answers), key="approved"),
            "late": ctx.start_timer(3600),
        })
        answers = list(self.answers)
        sent = yield [ctx.schedule_activity("race.work", [1]), ctx.schedule_activity("race.work", [2])]
        return [first.key, answers, sent]


@workflow.defn(name="tests.replay.changed-side-effect-value")
class ChangedSideEffectValue:
    """The workflow changes what a side effect gave it, in the same workflow task."""

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        cart = yield ctx.side_effect(lambda: {"items": ["book"]})
        cart["items"].append("pen")
        yield ctx.start_timer(1)
        return cart["items"]


@workflow.defn(name="tests.replay.no-yield")
class NoYield:
    """`yield` is missing, so the activity never ran."""

    def run(self, ctx: WorkflowContext, order: str):  # type: ignore[no-untyped-def]
        ctx.schedule_activity("charge", [order])
        return f"order {order} done"


@workflow.defn(name="tests.replay.step-used-as-result")
class StepUsedAsResult:
    """`yield` is missing, so `receipt` is the step and not its result."""

    def run(self, ctx: WorkflowContext, order: str):  # type: ignore[no-untyped-def]
        yield ctx.sleep(1)
        receipt = ctx.schedule_activity("charge", [order])
        return receipt["id"]


WORKFLOW_TYPES["tests.replay.step-used-as-result"] = StepUsedAsResult


@workflow.defn(name="tests.replay.step-corrected-after-its-error")
class StepCorrectedAfterItsError:
    """`yield` was missing before the activity when the run started."""

    def run(self, ctx: WorkflowContext, order: str) -> Any:
        yield ctx.sleep(1)
        receipt = yield ctx.schedule_activity("charge", [order])
        return receipt["id"]


WORKFLOW_TYPES["tests.replay.step-corrected-after-its-error"] = StepCorrectedAfterItsError
WORKFLOW_TYPES["tests.replay.changed-side-effect-value"] = ChangedSideEffectValue
WORKFLOW_TYPES["tests.replay.no-yield"] = NoYield
WORKFLOW_TYPES["tests.replay.approval-race"] = ApprovalRace
WORKFLOW_TYPES["tests.replay.quiet-window"] = QuietWindow
WORKFLOW_TYPES["tests.replay.race-then-step"] = RaceThenStep
WORKFLOW_TYPES["tests.replay.approval-or-deadline"] = ApprovalOrDeadline
WORKFLOW_TYPES["tests.replay.charge-again-after-a-lost-worker"] = ChargeAgainAfterALostWorker
WORKFLOW_TYPES["tests.replay.lost-worker-reason"] = LostWorkerReason
WORKFLOW_TYPES[SCOPE_PARENT] = ScopeParentWorkflow
WORKFLOW_TYPES[SCOPE_WAITS] = ScopeWaitsWorkflow
WORKFLOW_TYPES[SCOPE_UPDATE] = ScopeUpdateWorkflow
WORKFLOW_TYPES[SELECTION_PAIRS] = SelectionPairsWorkflow
WORKFLOW_TYPES.update({cls.__workflow_name__: cls for cls in (
    ArgumentNestedTooDeeply, NameOfSpaces, PatchWithASpace, SpaceAroundAName, CleanupLongerThanItsTime,
    HeartbeatsTooLarge, ResultTooLarge, StreamItemWithoutAPayload, TimerForTheRestOfTheCleanup,
    LocalActivityInACleanup, LocalActivityAndTheCleanupTime, StepsInACleanup, OuterScopeAfterInner,
    OrderWhileAWorkerStops, ScopeWithTwoChildren, RefundsInAShield, SagaInAScope,
    ReawaitCancelledTimerHandle, LongFailureWorkflow, ScopeBeforeFirstTaskWorkflow, PatchAfterGroupWorkflow,
    MessageStreamWorkflow,
)})


def _execute_live_worker_claim(fixture: dict[str, Any]) -> list[dict[str, Any]]:
    """Replay a captured worker history on a live claim and cold; both must decide the same."""
    workflow_doc = fixture["workflow"]
    workflow_cls = WORKFLOW_TYPES[workflow_doc["type"]]
    history = fixture["history"]

    async def claim() -> list[dict[str, Any]]:
        client = AsyncMock(spec=Client)
        worker = Worker(client, task_queue="regression-corpus", workflows=[workflow_cls])
        commands = await worker._run_workflow_task({
            "task_id": "workflow-task", "workflow_type": workflow_doc["type"], "workflow_task_attempt": 1,
            "workflow_id": workflow_doc["workflow_id"], "run_id": workflow_doc["run_id"],
            "history_events": deepcopy(history), "payload_codec": workflow_doc["payload_codec"],
            "arguments": serializer.envelope(workflow_doc["input"], codec=workflow_doc["payload_codec"]),
        })
        assert commands is not None
        decoded = _decode_envelopes(commands)
        assert isinstance(decoded, list)
        return decoded

    commands = asyncio.run(claim())
    cold = Replayer(workflows=[workflow_cls]).replay(
        deepcopy(history), workflow_doc["input"], workflow_type=workflow_doc["type"],
        workflow_id=workflow_doc["workflow_id"], run_id=workflow_doc["run_id"],
        payload_codec=workflow_doc["payload_codec"],
    )
    cold_documents = _command_documents(cold.commands)
    assert [command["result"] for command in cold_documents] == [command["result"] for command in commands]
    _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
    return commands


HISTORY_BUDGET_TASK_FIELDS = (
    "total_history_events", "last_history_sequence", "history_size_bytes", "history_fan_out",
    "continue_as_new_recommended", "history_budget_pressure", "history_budget_pressure_dimensions",
)


def _execute_history_budget_claim(fixture: dict[str, Any]) -> list[dict[str, Any]]:
    """Replay a Native history on a worker claim that carries the task's history budget figures.

    Recorded readings replay from history; a new one records the claim's
    figures (sdk-python#599).
    """
    workflow_doc = fixture["workflow"]
    workflow_cls = WORKFLOW_TYPES[workflow_doc["type"]]
    task_doc = workflow_doc["task"]
    figures = {field: task_doc[field] for field in HISTORY_BUDGET_TASK_FIELDS if field in task_doc}

    async def claim() -> list[dict[str, Any]]:
        worker = Worker(AsyncMock(spec=Client), task_queue="regression-corpus", workflows=[workflow_cls])
        commands = await worker._run_workflow_task({
            "task_id": "workflow-task", "workflow_type": workflow_doc["type"], "workflow_task_attempt": 1,
            "workflow_id": task_doc["workflow_id"], "run_id": task_doc["run_id"],
            "history_events": deepcopy(fixture["history"]), "payload_codec": workflow_doc["payload_codec"],
            "arguments": serializer.envelope(workflow_doc["input"], codec=workflow_doc["payload_codec"]),
            **figures,
        })
        assert commands is not None
        decoded = _decode_envelopes(commands)
        assert isinstance(decoded, list)
        for command in decoded:
            # A side effect's result travels as a bare blob in the command's codec.
            if command.get("type") == "record_side_effect" and isinstance(command.get("result"), str):
                command["result"] = serializer.decode(command["result"], codec=workflow_doc["payload_codec"])
        return decoded

    commands = asyncio.run(claim())
    _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
    return commands


def _fixture_paths() -> list[Path]:
    return sorted(FIXTURE_DIR.glob("*.json"))


def _decode_envelopes(value: Any) -> Any:
    if isinstance(value, Mapping):
        if "codec" in value and "blob" in value:
            return _decode_envelopes(serializer.decode_envelope(dict(value)))
        return {str(key): _decode_envelopes(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_decode_envelopes(item) for item in value]
    return value


def _command_documents(commands: Sequence[Any]) -> list[dict[str, Any]]:
    server_commands = commands_to_server_commands(
        commands,
        "regression-corpus",
        payload_codec=serializer.AVRO_CODEC,
        size_warning=None,
    )
    documents: list[dict[str, Any]] = []
    for command, server_command in zip(commands, server_commands, strict=True):
        normalized = _decode_envelopes(server_command)
        assert isinstance(normalized, dict)
        normalized["command_type"] = type(command).__name__
        documents.append(normalized)
    return documents


def _assert_matches(expected: Any, actual: Any, context: str) -> None:
    if isinstance(expected, Mapping):
        assert isinstance(actual, Mapping), f"{context} expected an object, observed {type(actual).__name__}"
        for key, value in expected.items():
            assert key in actual, f"{context} is missing {key!r}"
            _assert_matches(value, actual[key], f"{context}.{key}")
        return

    if isinstance(expected, Sequence) and not isinstance(expected, str | bytes):
        assert isinstance(actual, Sequence) and not isinstance(actual, str | bytes), (
            f"{context} expected an array, observed {type(actual).__name__}"
        )
        assert len(expected) == len(actual), f"{context} expected {len(expected)} entries, observed {len(actual)}"
        for index, (expected_item, actual_item) in enumerate(zip(expected, actual, strict=True)):
            _assert_matches(expected_item, actual_item, f"{context}[{index}]")
        return

    assert actual == expected, f"{context} expected {expected!r}, observed {actual!r}"



def _execute_local_activity_backoff(inputs: Any) -> dict[str, Any]:
    """Run the real local-activity executor with an always-failing callback and
    report the delays it waited between attempts (.github#219), plus the longest
    wait without a workflow-task lease renewal."""
    from durable_workflow import worker as worker_module
    from durable_workflow.workflow import RecordLocalActivity

    assert isinstance(inputs, list) and len(inputs) == 1 and isinstance(inputs[0], dict)
    policy = inputs[0]["retry_policy"]

    @activity.defn(name="tests.replay.local-always-fails")
    async def always_fails() -> None:
        raise RuntimeError("still failing")

    async def run() -> dict[str, Any]:
        slept: list[float] = []
        unrenewed = [0.0, 0.0]  # current, longest
        original_sleep, clock = worker_module.asyncio.sleep, worker_module.time.monotonic

        async def record_sleep(seconds: float) -> None:
            slept.append(seconds)
            unrenewed[0] += seconds
            unrenewed[1] = max(unrenewed)

        async def renew(_task: dict[str, Any]) -> None:
            unrenewed[0] = 0.0

        worker_module.asyncio.sleep = record_sleep  # type: ignore[assignment]
        worker_module.time.monotonic = lambda: clock() + sum(slept)
        try:
            async with Client("http://regression-corpus", worker_token="worker") as client:
                worker = Worker(client, task_queue="queue", activities=[always_fails])
                worker._renew_local_workflow_lease = AsyncMock(side_effect=renew)  # type: ignore[method-assign]
                command = RecordLocalActivity("tests.replay.local-always-fails", [], retry_policy=policy)
                await worker._execute_local_activity(
                    {"task_id": "task", "workflow_task_attempt": 1}, command, payload_codec="avro",
                )
        finally:
            worker_module.asyncio.sleep = original_sleep  # type: ignore[assignment]
            worker_module.time.monotonic = clock
        assert command.outcome is not None
        return {
            "type": "local_activity_backoff",
            "slept_seconds": slept,
            "attempt_backoff_seconds": [attempt.get("backoff_seconds") for attempt in command.outcome["attempts"]],
            "longest_unrenewed_wait_seconds": unrenewed[1],
        }

    return asyncio.run(run())

def _execute_sticky_suffix(inputs: Any) -> list[dict[str, Any]]:
    """Feed sticky_history_suffix v1 answers (server#1017) to the real worker over a warm
    cache and report what it replays and which authoritative pages it fetched. A scenario
    with ``next_from`` has a second page: the run went on to ``run_ends_at`` meanwhile."""
    assert isinstance(inputs, list) and inputs and all(isinstance(item, dict) for item in inputs)

    def events(sequences: list[int]) -> list[dict[str, Any]]:
        return [{"id": f"event-{sequence}", "sequence": sequence,
                 "event_type": "WorkflowStarted" if sequence == 1 else "SideEffectRecorded",
                 "payload": {"value": {"number": sequence}}} for sequence in sequences]

    async def run(scenario: dict[str, Any]) -> dict[str, Any]:
        last = scenario["last"]
        client = AsyncMock(spec=Client)
        page = range(scenario.get("next_from", 1), scenario.get("run_ends_at", last) + 1)
        client.workflow_task_history.return_value = {
            "history_events": events(list(page)), "next_history_page_token": None,
        }
        worker = Worker(client, task_queue="queue", worker_id="holder", build_id="build", sticky_cache_capacity=1)
        assert worker._sticky_cache.remember(
            ("workflow", "run", "build"), events(list(range(1, scenario["cached_through"] + 1))),
        )
        history = await worker._load_workflow_claim_history({
            "task_id": "task", "workflow_id": "workflow", "run_id": "run", "workflow_task_attempt": 1,
            "sticky_replay_mode": "sticky_hit_expected", "history_events": events(scenario["suffix"]),
            "history_after_sequence": scenario["after"], "history_last_sequence": last, "last_history_sequence": last,
            "next_history_page_token": "next" if "next_from" in scenario else None,
        })
        metrics = worker.sticky_cache_metrics()
        return {
            "type": "sticky_suffix_history",
            "history_sequences": [event["sequence"] for event in history],
            "authoritative_fetch_tokens": [
                call.kwargs["next_history_page_token"] for call in client.workflow_task_history.await_args_list
            ],
            "hit": metrics["hit"],
            "forced_cold_replay": metrics["forced_cold_replay"],
        }

    return [asyncio.run(run(scenario)) for scenario in inputs]

@workflow.defn(name="sdk.completion-size-limit.fan-out")
class CompletionSizeFanOutWorkflow:
    def run(self, ctx, activities, argument_bytes):  # type: ignore[no-untyped-def]
        yield [ctx.schedule_activity("act", ["x" * argument_bytes]) for _ in range(activities)]


def _execute_refused_workflow_task_request(inputs: Any) -> list[dict[str, Any]]:
    """Refuse to open the workflow's scope, and return what the worker reports."""
    from tests.test_scope_requests_of_a_workflow_task import ScopeAfterASideEffect, scope_worker, side_effect, task

    assert isinstance(inputs, list) and len(inputs) == 1 and isinstance(inputs[0], dict)
    worker, client = scope_worker(ScopeAfterASideEffect)
    client.open_cancellation_scope_on_claim.side_effect = ServerError(inputs[0]["status"], inputs[0]["refusal"])
    asyncio.run(worker._run_workflow_task(
        task([{"event_type": "WorkflowStarted", "payload": {}, "sequence": 1}, side_effect()]),
    ))
    client.open_cancellation_scope_on_claim.assert_awaited_once()
    client.complete_workflow_task.assert_not_awaited()
    return [
        {"type": "workflow_task_failure", "failure_type": call.kwargs["failure_type"],
         "failure_reason": call.kwargs.get("failure_reason")}
        for call in client.fail_workflow_task.await_args_list
    ]


def _execute_many_steps(inputs: Any) -> list[dict[str, Any]]:
    """Call many local activities in one task, and return what the worker records before the next one runs."""
    from tests import test_large_values

    assert isinstance(inputs, list) and len(inputs) == 1 and isinstance(inputs[0], dict)
    asyncio.run(test_large_values.run([[1] * inputs[0]["local_activities"]]))
    return [
        {"type": "workflow_task_request", "route": "checkpoint", "commands": len(kinds),
         "command_types": sorted(set(kinds)), "ran": len(test_large_values.ran)}
        for kinds in test_large_values.checkpoints.values()
    ]


def _execute_completion_size_limit(inputs: Any) -> list[dict[str, Any]]:
    """Answer a fan-out completion with Server 3.6.0's typed 413, or with the
    Server's history-transaction budget refusal (409), (.github#228) and report
    every workflow-task request the real worker sends afterwards."""
    assert isinstance(inputs, list) and len(inputs) == 1 and isinstance(inputs[0], dict)
    scenario = inputs[0]
    limit_kind = scenario.get("limit_kind", "workflow_task_completion_bytes")
    if scenario.get("refusal") == "history_transaction_limit_exceeded":
        # The Server's history-transaction budget refusal (409), as native
        # Server names its limit (.github#228).
        status = 409
        refusal = {"reason": "history_transaction_limit_exceeded", "recorded": False, "outcome": "completed",
                   "limit_kind": limit_kind, "current_value": scenario["limit"] + 1,
                   "configured_limit": scenario["limit"]}
    else:
        status = 413
        refusal = {"message": "Workflow task completion exceeds the maximum allowed size.",
                   "reason": "payload_too_large", "limit": scenario["limit"], "limit_kind": limit_kind}
    requests: list[httpx.Request] = []

    def reply(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/cluster/info":
            return httpx.Response(200, json={"worker_protocol": {"server_capabilities": {}}})
        requests.append(request)
        if len(requests) == 1:
            return httpx.Response(status, json=refusal)
        return httpx.Response(200, json={"outcome": "completed"})

    async def run() -> list[dict[str, Any]]:
        client = Client("https://corpus.example", worker_token="corpus", namespace="default",
                        retry_policy=TransportRetryPolicy(max_attempts=1))
        client._http = httpx.AsyncClient(base_url=client.base_url, transport=httpx.MockTransport(reply))
        async with client:
            # Keep the original completion-limit fixtures on the pre-marker wire contract.
            worker = Worker(
                client, task_queue="queue", worker_id="holder", workflows=[CompletionSizeFanOutWorkflow],
                record_parallel_failure_order=False,
            )
            await worker._run_workflow_task({
                "task_id": "task", "workflow_id": "workflow", "run_id": "run", "workflow_task_attempt": 1,
                "workflow_type": "sdk.completion-size-limit.fan-out", "payload_codec": "avro",
                "arguments": serializer.encode([scenario["activities"], scenario["argument_bytes"]], codec="avro"),
                "history_events": [{"event_type": "WorkflowStarted", "payload": {}}],
            })
        observed = []
        for request in requests:
            body = json.loads(request.content)
            commands = body.get("commands", [])
            observed.append({
                "type": "workflow_task_request",
                "route": request.url.path.rsplit("/", 1)[-1],
                "command_types": [command["type"] for command in commands],
                "non_retryable": [command.get("non_retryable", False) for command in commands],
                "structural_limit": [
                    command.get("message", "").startswith(f"Structural limit exceeded: {limit_kind}:")
                    for command in commands
                ],
            })
        return observed

    return asyncio.run(run())


def _execute_fixture(fixture: dict[str, Any]) -> list[dict[str, Any]]:
    assert fixture.get("fixture_schema") == FIXTURE_SCHEMA
    assert "python" in fixture.get("bindings", [])

    workflow = fixture.get("workflow")
    assert isinstance(workflow, dict)
    workflow_type = workflow.get("type")
    assert isinstance(workflow_type, str) and workflow_type
    if workflow_type == "protected-replay":
        from tests.test_protected_workflow_replay import READER, ProtectedReplay

        outcome = Replayer(
            workflows=[ProtectedReplay], payload_protection=READER, namespace=workflow["namespace"],
        ).replay(fixture["history"], payload_codec=workflow["payload_codec"])
        commands = _command_documents(outcome.commands)
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    if workflow_type == "sdk.observed-worker-replay":
        return _execute_observed_worker_replay(fixture)
    if workflow_type == "sdk.sticky-suffix":
        commands = _execute_sticky_suffix(workflow.get("input"))
        _assert_matches(fixture["command_sequence"], commands, f"{fixture['id']}.command_sequence")
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    if workflow_type == "sdk.completion-size-limit":
        commands = _execute_completion_size_limit(workflow.get("input"))
        _assert_matches(fixture["command_sequence"], commands, f"{fixture['id']}.command_sequence")
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    if workflow_type == "sdk.many-steps":
        commands = _execute_many_steps(workflow.get("input"))
        _assert_matches(fixture["command_sequence"], commands, f"{fixture['id']}.command_sequence")
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    if workflow_type == "sdk.refused-workflow-task-request":
        commands = _execute_refused_workflow_task_request(workflow.get("input"))
        _assert_matches(fixture["command_sequence"], commands, f"{fixture['id']}.command_sequence")
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    if workflow_type == "sdk.local-activity-backoff":
        commands = [_execute_local_activity_backoff(workflow.get("input"))]
        _assert_matches(fixture["command_sequence"], commands, f"{fixture['id']}.command_sequence")
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    if workflow_type in {
        "sdk.query-task-dispatch", "sdk.generator-query-task-dispatch", "sdk.generator-side-effect-query-task-dispatch",
    }:
        # The regression is a worker delivery, not an invented durable history.
        assert "history" not in fixture
        inputs = workflow.get("input")
        assert isinstance(inputs, list) and len(inputs) == 1 and isinstance(inputs[0], dict)
        client = AsyncMock(spec=Client)
        client.namespace = "regression-corpus"
        query_workflow = {
            "sdk.query-task-dispatch": QueryAuthorityWorkflow,
            "sdk.generator-query-task-dispatch": PendingFinally,
            "sdk.generator-side-effect-query-task-dispatch": CleanupSideEffect,
        }[workflow_type]
        worker = Worker(client, task_queue="query-authority", worker_id="query-worker",
                        workflows=[query_workflow])
        task = {**inputs[0], "workflow_type": query_workflow.__workflow_name__, "payload_codec": "avro",
                "workflow_arguments": serializer.envelope(inputs[0].get("workflow_arguments", []), codec="avro"),
                "query_arguments": serializer.envelope([], codec="avro"),
                "history_events": inputs[0].get("history_events", [])}
        if workflow_type != "sdk.query-task-dispatch":
            task = leased_query_task(worker, {
                key: value for key, value in task.items()
                if key not in ("lease_expires_at", "lease_owner", "task_queue")
            })
        QueryAuthorityWorkflow.calls = 0
        CleanupSideEffect.calls = 0
        outcome = asyncio.run(worker._run_query_task(task))
        commands = [{"type": "query_task_dispatch", "outcome": outcome,
                     "completion_calls": client.complete_query_task.await_count,
                     "failure_calls": client.fail_query_task.await_count}]
        if workflow_type == "sdk.query-task-dispatch":
            commands[0]["handler_calls"] = QueryAuthorityWorkflow.calls
        elif client.complete_query_task.await_args is not None:
            commands[0]["query_result"] = client.complete_query_task.await_args.kwargs["result"]
        if workflow_type == "sdk.generator-side-effect-query-task-dispatch":
            commands[0]["cleanup_calls"] = CleanupSideEffect.calls
        _assert_matches(fixture["command_sequence"], commands, f"{fixture['id']}.command_sequence")
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    if workflow_type == "sdk.local-failure-observation":
        # Exercise first execution and cold replay at the real JSON boundary.
        # The fixture holds a reproducer input, not an invented Server history.
        from tests.test_local_failure_reporting import observe_local_failure

        assert "history" not in fixture
        inputs = workflow.get("input")
        assert isinstance(inputs, list)
        assert len(inputs) == 1
        assert isinstance(inputs[0], dict)
        control = inputs[0]
        first = asyncio.run(observe_local_failure(control["non_retryable"], control["limit"]))
        commands = [{"type": "local_failure_observation", "first_and_cold": first}]
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    if workflow_type == "sdk.local-portable-activity-failure":
        from tests.test_local_failure_reporting import observe_portable_local_failure

        non_retryable, exclusion = workflow["input"]
        first = asyncio.run(observe_portable_local_failure(non_retryable, exclusion))
        commands = [{"type": "local_portable_failure", "first_and_cold": first}]
        _assert_matches(fixture["command_sequence"], commands, f"{fixture['id']}.command_sequence")
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    if workflow_type == "sdk.protected-decode-diagnostics":
        pytest.importorskip("nacl.bindings")
        from tests.test_protected_failure_diagnostics import observe_protected_result_fault

        observed = asyncio.run(observe_protected_result_fault())
        commands = [{"type": "protected_decode_diagnostics", "reported": observed}]
        _assert_matches(fixture["command_sequence"], commands, f"{fixture['id']}.command_sequence")
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    if workflow_type == "sdk.result-binding-constructor-error":
        from tests.test_activity_result_decode_recovery import observe_constructor_error_fault

        observed = asyncio.run(observe_constructor_error_fault())
        commands = [{"type": "result_binding_constructor_error", "reported": observed}]
        _assert_matches(fixture["command_sequence"], commands, f"{fixture['id']}.command_sequence")
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    if workflow_type == "sdk.workflow-task-fault-backoff":
        from tests.test_workflow_task_fault_backoff import observe_fault_backoff

        assert "history" not in fixture
        observed = asyncio.run(observe_fault_backoff())
        commands = [{"type": "workflow_task_fault_backoff", "observed": observed}]
        _assert_matches(fixture["command_sequence"], commands, f"{fixture['id']}.command_sequence")
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    if workflow_type == "sdk.update-decode-recovery":
        from tests.test_update_argument_decode_recovery import observe_update_case

        (scenario,) = workflow["input"]
        observed = asyncio.run(observe_update_case(scenario))
        commands = [{"type": "update_decode_recovery", "reported": observed}]
        _assert_matches(fixture["command_sequence"], commands, f"{fixture['id']}.command_sequence")
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    if workflow_type == "sdk.signal-delivery-recovery":
        from tests.test_signal_delivery_recovery import observe_signal_case

        (scenario,) = workflow["input"]
        observed = asyncio.run(observe_signal_case(scenario))
        commands = [{"type": "signal_delivery_recovery", "reported": observed}]
        _assert_matches(fixture["command_sequence"], commands, f"{fixture['id']}.command_sequence")
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    if workflow_type == "sdk.payload-decode-recovery":
        from tests.test_payload_decode_recovery_corpus import observe_corpus_case

        (case_id,) = workflow["input"]
        observed = asyncio.run(observe_corpus_case(case_id))
        commands = [{"type": "payload_decode_recovery", "reported": observed}]
        _assert_matches(fixture["command_sequence"], commands, f"{fixture['id']}.command_sequence")
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    if workflow_type == "sdk.payload-type-mismatch-fault-report":
        from tests.test_activity_result_decode_recovery import observe_marker_named_fault

        (class_name,) = workflow["input"]
        observed = asyncio.run(observe_marker_named_fault(class_name))
        commands = [{"type": "payload_type_mismatch_fault_report", "reported": observed}]
        _assert_matches(fixture["command_sequence"], commands, f"{fixture['id']}.command_sequence")
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    if workflow_type == "sdk.local-nested-activity-failure":
        from tests.test_nested_failure_classification import observe_nested_local_failure

        (case_id,) = workflow["input"]
        first = asyncio.run(observe_nested_local_failure(case_id))
        commands = [{"type": "local_nested_failure", "first_and_cold": first}]
        _assert_matches(fixture["command_sequence"], commands, f"{fixture['id']}.command_sequence")
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    assert workflow_type in WORKFLOW_TYPES, (
        f"replay fixture workflow {workflow_type!r} has no Python implementation; "
        "register its reproducer workflow in WORKFLOWS"
    )
    start_input = workflow.get("input")
    assert start_input is None or isinstance(start_input, list)
    payload_codec = workflow.get("payload_codec")

    history = fixture.get("history", [])
    assert isinstance(history, list)
    if "history" in fixture:
        assert history

    if fixture.get("live_worker_claim") is True:
        return _execute_live_worker_claim(fixture)
    if fixture.get("history_budget_claim") is True:
        return _execute_history_budget_claim(fixture)

    tracked = fixture.get("tracked_claim")
    if isinstance(tracked, dict):
        assert start_input is not None
        claim = {**tracked["claim"], "history_events": history}
        cursor = asyncio.run(claim_replay(claim, tuple(tracked["supported_patch_ids"])))
        outcome = replay(
            WORKFLOW_TYPES[workflow_type], history, start_input, tracked_turns=cursor,
        )
        commands = _command_documents(outcome.commands)
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands

    if workflow.get("worker_default_parallel_failure_order") is True:
        async def run_first_task() -> list[dict[str, Any]]:
            client = AsyncMock(spec=Client)
            with patch.dict(os.environ):
                os.environ.pop(RECORD_PARALLEL_FAILURE_ORDER_ENV, None)
                worker = Worker(client, task_queue="regression-corpus", workflows=[WORKFLOW_TYPES[workflow_type]])
            await worker._run_workflow_task({
                "task_id": "first-task", "workflow_type": workflow_type, "workflow_task_attempt": 1,
                "workflow_id": workflow["workflow_id"], "run_id": workflow["run_id"], "history_events": history,
                "arguments": serializer.envelope(start_input, codec=payload_codec), "payload_codec": payload_codec,
            })
            client.complete_workflow_task.assert_awaited_once()
            return client.complete_workflow_task.call_args.kwargs["commands"]

        commands = asyncio.run(run_first_task())
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands

    query = workflow.get("query")
    query_result: Any = None
    registered_workflows = [WORKFLOW_TYPES[workflow_type]]
    worker_registrations = workflow.get("worker_registrations")
    if worker_registrations is not None:
        assert isinstance(worker_registrations, list) and worker_registrations
        assert all(isinstance(name, str) and name in WORKFLOW_TYPES for name in worker_registrations)
        worker = Worker(
            AsyncMock(spec=Client), task_queue="regression-corpus",
            workflows=[WORKFLOW_TYPES[name] for name in worker_registrations],
        )
        registered_workflows = list(worker.workflows.values())
    if query is None:
        export = fixture.get("history_export")
        if isinstance(export, dict) and export.get("schema") == PORTABLE_BUNDLE_SCHEMA:
            replay_history = {**export, "replay_body": {**export["replay_body"], "history_events": history}}
            replay_input = None
        else:
            replay_history = {**export, "history_events": history} if isinstance(export, dict) else history
            replay_input = start_input
        outcome = Replayer(workflows=registered_workflows).replay(
            replay_history,
            replay_input,
            workflow_type=workflow_type,
            workflow_id=workflow.get("workflow_id"),
            run_id=workflow.get("run_id", ""),
            payload_codec=("json" if payload_codec is None else payload_codec),
            record_parallel_failure_order=workflow.get("record_parallel_failure_order") is True,
            staged_patch_ids=tuple(workflow.get("staged_patch_ids", [])),
        )
        commands = _command_documents(outcome.commands)
        message_stream_cursors = outcome.message_stream_cursors
        message_stream_waits = outcome.message_stream_waits
    else:
        assert isinstance(query, dict)
        query_name = query.get("name")
        query_args = query.get("arguments", [])
        assert isinstance(query_name, str) and query_name
        assert isinstance(query_args, list)
        query_result = query_state(
            WORKFLOW_TYPES[workflow_type],
            history,
            [] if start_input is None else start_input,
            query_name,
            query_args,
            payload_codec=("json" if payload_codec is None else payload_codec),
        )
        commands = []
        message_stream_cursors = []
        message_stream_waits = []

    declared_commands = fixture.get("command_sequence")
    if declared_commands is not None:
        _assert_matches(
            declared_commands,
            commands,
            f"{fixture.get('id', '<unnamed>')}.command_sequence",
        )

    expected = fixture.get("expected")
    assert isinstance(expected, dict) and expected
    observed: dict[str, Any] = {
        "command_sequence": commands,
        "message_stream_cursors": message_stream_cursors,
        "message_stream_waits": message_stream_waits,
    }
    if query is not None:
        observed["query_result"] = query_result
    if len(commands) == 1:
        observed.update(commands[0])
    _assert_matches(expected, observed, f"{fixture.get('id', '<unnamed>')}.expected")
    return commands


def _execute_observed_worker_replay(fixture: dict[str, Any]) -> list[dict[str, Any]]:
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    from durable_workflow.telemetry import ExecutionTelemetry, current_log_context
    from tests.test_telemetry import TracedWorkflow

    inputs = fixture["workflow"]["input"]
    assert isinstance(inputs, list)
    assert len(inputs) == 1
    assert isinstance(inputs[0], dict)
    delivery = inputs[0]
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))

    async def replay() -> list[dict[str, Any]]:
        decisions: list[str] = []
        result: Any = None
        for attempt, history in enumerate([[], delivery["history_events"]], start=1):
            client = AsyncMock(spec=Client)
            client.namespace = "regression-corpus"
            client._observability_capability = True
            # A fresh worker recovers only the next delivery and durable history.
            worker = Worker(client, task_queue="shipping", worker_id="corpus-worker",
                            workflows=[TracedWorkflow], interceptors=[ExecutionTelemetry(tracer_provider=provider)])
            task = {"task_id": f"workflow-task-{attempt}", "workflow_id": "workflow", "run_id": "run",
                    "workflow_type": "telemetry.workflow", "workflow_task_attempt": attempt,
                    "lease_owner": "corpus-worker", "task_queue": "shipping", "payload_codec": "avro",
                    "arguments": serializer.envelope([], codec="avro"), "history_events": history,
                    "observability_context": delivery["observability_context"]}
            commands = await worker._run_workflow_task(task)
            assert commands is not None
            assert len(commands) == 1
            decisions.append(commands[0]["type"])
            if commands[0]["type"] == "complete_workflow":
                result = serializer.decode_envelope(commands[0]["result"])
            assert current_log_context() == {}
        spans = exporter.get_finished_spans()
        traceparent = delivery["observability_context"]["carrier"]["traceparent"]
        return [{"type": "observed_cold_replay", "decisions": decisions, "result": result,
                 "span_names": [span.name for span in spans],
                 "recovered_parent": len(spans) == 2 and all(
                     span.context.trace_id == int(traceparent[3:35], 16)
                     and span.parent is not None and span.parent.span_id == int(traceparent[36:52], 16)
                     for span in spans), "scope_restored": current_log_context() == {}}]

    try:
        commands = asyncio.run(replay())
        _assert_matches(fixture["command_sequence"], commands, f"{fixture['id']}.command_sequence")
        _assert_matches(fixture["expected"], {"command_sequence": commands}, f"{fixture['id']}.expected")
        return commands
    finally:
        provider.shutdown()


@pytest.mark.parametrize(
    "path",
    _fixture_paths(),
    ids=lambda path: path.name,
)
def test_checked_in_replay_regression_corpus_uses_official_replayer(
    path: Path,
) -> None:
    fixture = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(fixture, dict)

    workflow = fixture.get("workflow")
    assert isinstance(workflow, dict)
    expected = fixture.get("expected")
    assert isinstance(expected, dict) and expected
    if workflow.get("type") in {
        "sdk.query-task-dispatch", "sdk.generator-query-task-dispatch",
        "sdk.generator-side-effect-query-task-dispatch", "sdk.observed-worker-replay", "sdk.local-activity-backoff",
        "sdk.sticky-suffix", "sdk.completion-size-limit", "sdk.many-steps", "sdk.refused-workflow-task-request",
    }:
        _execute_fixture(fixture)
        return
    expected_error = expected.get("error")
    expected_replay_error = fixture.get("expected_replay_error")
    if isinstance(expected_replay_error, dict):
        message = expected_replay_error.get("message_contains")
        assert isinstance(message, str) and message
        assert expected.get("command_sequence") == []
        if expected_replay_error.get("type") == "WorkflowEntryArgumentsMismatchError":
            with pytest.raises(DurableWorkflowError, match=message) as binding_error:
                _execute_fixture(fixture)
            assert type(binding_error.value).__name__ == "WorkflowEntryArgumentsMismatchError"
            return
        if expected_replay_error.get("type") == "LocalActivityExecutionAborted":
            with pytest.raises(LocalActivityExecutionAborted, match=message):
                _execute_fixture(fixture)
            return
        if expected_replay_error.get("type") == "UndeclaredStagedWorkflowPatch":
            with pytest.raises(UndeclaredStagedWorkflowPatch, match=message) as undeclared:
                _execute_fixture(fixture)
            assert undeclared.value.reason == expected_replay_error["reason"]
            assert list(undeclared.value.change_ids) == expected_replay_error["change_ids"]
            return
        if expected_replay_error.get("type") == "UnsupportedSdkBehaviorFlag":
            # Refused before any workflow code runs (sdk-python#516).
            runs = len(BEHAVIOR_FLAG_TIMER_RUNS)
            with pytest.raises(UnsupportedSdkBehaviorFlag, match=message) as unsupported:
                _execute_fixture(fixture)
            assert len(BEHAVIOR_FLAG_TIMER_RUNS) == runs
            assert unsupported.value.reason == "unsupported_sdk_behavior_flag"
            assert unsupported.value.flag_id == expected_replay_error["flag_id"]
            assert unsupported.value.turn_sequence == expected_replay_error["turn_sequence"]
            return
        if expected_replay_error.get("type") == "PayloadTypeMismatch":
            with pytest.raises(PayloadTypeMismatch, match=message) as mismatch:
                _execute_fixture(fixture)
            assert mismatch.value.reason == "payload_type_mismatch"
            assert mismatch.value.workflow_sequence == expected_replay_error["workflow_sequence"]
            history = fixture["history"]
            assert [event.get("sequence") for event in history if event["event_type"] == "ActivityCompleted"
                    and event["payload"].get("sequence") == mismatch.value.workflow_sequence] == [
                mismatch.value.history_sequence]
            return
        assert expected_replay_error.get("type") == "NonDeterministicReplayError"
        workflow_sequence = expected_replay_error.get("workflow_sequence")
        assert isinstance(workflow_sequence, int)
        with pytest.raises(NonDeterministicReplayError, match=message) as captured:
            _execute_fixture(fixture)
        assert captured.value.workflow_sequence == workflow_sequence
        return
    if isinstance(expected_error, str):
        with pytest.raises(
            (ValueError, WorkflowPayloadDecodeError),
            match=expected_error,
        ):
            _execute_fixture(fixture)

        return
    if workflow.get("payload_codec") != serializer.AVRO_CODEC:
        with pytest.raises(WorkflowPayloadDecodeError, match="unsupported_payload_codec"):
            _execute_fixture(fixture)

        return

    _execute_fixture(fixture)


@pytest.mark.asyncio
async def test_workflow_only_driver_resumes_external_activity_without_activity_polling() -> None:
    fixture = json.loads(
        (FIXTURE_DIR / "workflow-only-worker-resumes-external-activity.json").read_text(encoding="utf-8")
    )
    client = AsyncMock(spec=Client)
    client.get_cluster_info.return_value = compatible_cluster_info(worker_protocol={"version": PROTOCOL_VERSION})
    accepts_registration(client)
    client.deregister_worker_registration.return_value = {"outcome": "deregistered"}
    client.poll_activity_task.side_effect = AssertionError("workflow-only worker must not poll activities")
    client.poll_workflow_task.side_effect = [None, {
        "task_id": "external-activity-resume-task", "workflow_id": "external-activity-caller",
        "run_id": "original-run", "workflow_type": fixture["workflow"]["type"],
        "workflow_task_attempt": 1, "history_events": fixture["history"],
        "arguments": serializer.encode(fixture["workflow"]["input"], codec="avro"),
        "payload_codec": "avro",
    }]
    client.complete_workflow_task.return_value = {"outcome": "completed"}

    async def describe(workflow_id: str) -> WorkflowExecution:
        return WorkflowExecution(
            workflow_id=workflow_id, run_id="original-run", workflow_type=fixture["workflow"]["type"],
            status="completed" if client.complete_workflow_task.await_count else "running",
        )

    client.describe_workflow.side_effect = describe
    worker = Worker(client, task_queue="external-activity", workflows=[GoldenSingleActivityWorkflow], activities=[])

    result = await worker.run_until(workflow_id="external-activity-caller", timeout=1, poll_interval=0.01)

    assert result.status == "completed"
    assert result.run_id == "original-run"
    assert client.poll_workflow_task.await_count == 2
    client.poll_activity_task.assert_not_awaited()
    client.complete_workflow_task.assert_awaited_once()
    commands = client.complete_workflow_task.call_args.kwargs["commands"]
    assert [command["type"] for command in commands] == [fixture["expected"]["type"]]
    assert serializer.decode_envelope(commands[0]["result"]) == fixture["expected"]["result"]


@pytest.mark.asyncio
async def test_worker_replays_recorded_side_effects_across_history_pages() -> None:
    fixture = json.loads((FIXTURE_DIR / "paged-recorded-side-effects.json").read_text(encoding="utf-8"))
    history = fixture["history"]
    client = AsyncMock(spec=Client)
    client.workflow_task_history.return_value = {
        "history_events": history[1:],
        "next_history_page_token": None,
    }
    worker = Worker(client, task_queue="paged-history", workflows=[PagedRecordedSideEffectsWorkflow])

    commands = await worker._run_workflow_task_core({
        "task_id": "task-paged-side-effects",
        "workflow_id": "workflow-paged-side-effects",
        "run_id": "run-paged-side-effects",
        "workflow_type": fixture["workflow"]["type"],
        "workflow_task_attempt": 1,
        "history_events": history[:1],
        "next_history_page_token": "second-page",
        "arguments": serializer.encode([], codec="avro"),
        "payload_codec": "avro",
    })

    client.workflow_task_history.assert_awaited_once_with(
        task_id="task-paged-side-effects",
        next_history_page_token="second-page",
        lease_owner=worker.worker_id,
        workflow_task_attempt=1,
    )
    client.complete_workflow_task.assert_awaited_once()
    assert commands is not None
    assert [command["type"] for command in commands] == ["complete_workflow"]
    assert serializer.decode_envelope(commands[0]["result"]) == 198


@pytest.mark.asyncio
async def test_replacement_with_sticky_suffix_fetches_cold_history_before_replay() -> None:
    fixture = json.loads((FIXTURE_DIR / "sticky-cold-prefix-side-effects-avro.json").read_text(encoding="utf-8"))
    history = fixture["history"]
    client = AsyncMock(spec=Client)
    client.workflow_task_history.return_value = {"history_events": history, "next_history_page_token": None}
    worker = Worker(client, task_queue="cold-sticky", workflows=[PagedRecordedSideEffectsWorkflow])
    commands = await worker._run_workflow_task_core({
        "task_id": "replacement-task", "workflow_id": "cold-sticky", "run_id": "original-run",
        "workflow_type": fixture["workflow"]["type"], "workflow_task_attempt": 2,
        "history_events": history[-1:], "sticky_replay_mode": "sticky_hit_expected",
        "arguments": serializer.encode([], codec="avro"), "payload_codec": "avro",
    })
    client.workflow_task_history.assert_awaited_once_with(
        task_id="replacement-task", next_history_page_token="MA==", lease_owner=worker.worker_id,
        workflow_task_attempt=2,
    )
    assert commands is not None
    assert serializer.decode_envelope(commands[0]["result"]) == 198


@pytest.mark.parametrize(
    "fixture",
    [
        {
            "fixture_schema": FIXTURE_SCHEMA,
            "id": "history-format-contract",
            "protocol_version": "1.0",
            "bindings": ["python"],
            "workflow": {
                "type": "golden.single-activity",
                "input": ["Ada"],
                "payload_codec": serializer.AVRO_CODEC,
            },
            "history": [
                {
                    "event_type": "ActivityCompleted",
                    "payload": {"result": serializer.encode("hello Ada", codec=serializer.AVRO_CODEC)},
                }
            ],
            "expected": {"command_sequence": [{"type": "complete_workflow", "result": "hello Ada"}]},
        },
        {
            "fixture_schema": FIXTURE_SCHEMA,
            "id": "command-sequence-format-contract",
            "protocol_version": "1.0",
            "bindings": ["python"],
            "workflow": {
                "type": "golden.single-activity",
                "input": ["Ada"],
                "payload_codec": serializer.AVRO_CODEC,
            },
            "command_sequence": [
                {
                    "type": "schedule_activity",
                    "activity_type": "golden.greet",
                    "arguments": ["Ada"],
                }
            ],
            "expected": {"command_type": "ScheduleActivity"},
        },
    ],
    ids=lambda fixture: str(fixture["id"]),
)
def test_replay_regression_formats_execute_through_official_replayer(
    fixture: dict[str, Any],
) -> None:
    _execute_fixture(fixture)


def test_impossible_event_and_command_fixture_is_rejected() -> None:
    fixture = {
        "fixture_schema": FIXTURE_SCHEMA,
        "id": "impossible-event-command",
        "protocol_version": "1.0",
        "bindings": ["python"],
        "workflow": {
            "type": "golden.single-activity",
            "input": ["Ada"],
            "payload_codec": serializer.AVRO_CODEC,
        },
        "history": [
            {
                "event_type": "ImpossibleEvent",
                "payload": {},
            }
        ],
        "command_sequence": [{"type": "impossible_command"}],
        "expected": {
            "command_sequence": [{"type": "impossible_command"}],
        },
    }

    with pytest.raises(AssertionError, match=r"command_sequence\[0\]\.type"):
        _execute_fixture(fixture)
