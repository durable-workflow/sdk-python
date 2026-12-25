"""In-process test harness for workflow authoring.

:class:`WorkflowEnvironment` drives a workflow to completion in a single
Python process, without a running server or worker. It reuses the same
:func:`durable_workflow.workflow.replay` machinery the worker uses. Your mocks
answer the activities and child workflows. The run has a clock of its own that
jumps to the next timer, so a test never waits. :meth:`WorkflowEnvironment.signal`
and :meth:`WorkflowEnvironment.cancel` reach the run at a time that you choose.

What needs a Server: the cancellation of a cancellation scope, and of a run that
waits inside one (the environment raises :exc:`NotImplementedError`), updates and
queries, the timeouts of activities, and everything that workers do.

Typical use::

    def test_my_workflow():
        env = WorkflowEnvironment()
        env.register_activity_result("charge_card", {"id": "ch_1"})
        env.register_activity_result("send_receipt", None)
        result = env.execute_workflow(OrderWorkflow, "order-1", {"amount": 42})
        assert result == {"status": "complete", "charge_id": "ch_1"}

When a workflow yields :class:`~durable_workflow.workflow.ContinueAsNew`,
the harness records a ``WorkflowContinuedAsNew`` event on the completing
run, resets history, and starts a new run with the command's arguments.
:attr:`WorkflowEnvironment.runs` exposes the per-run record (input,
workflow type, history events, and terminal command) so tests can assert
on the whole chain. The chain length is bounded by
``continue_as_new_limit``; exceeding it raises :exc:`RuntimeError`.

For regression-testing workflow code against production histories, use
:func:`replay_history` — it hands the real durable history straight to
the worker's replayer and surfaces any non-determinism as a raised
exception.
"""

from __future__ import annotations

import inspect
import json
import math
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from . import _clock_warning, serializer
from ._failure_reporting import classify_activity_failure, require_matching_arguments
from ._parallel_group_policy import POLICIES
from ._test_run import Input, RunHistory
from ._typed_values import to_payload_value
from .errors import (
    DuplicateRegistrationError,
    NexusOperationFailed,
    WorkflowCancelled,
    WorkflowFailed,
    WorkflowTerminated,
)
from .workflow import (
    EXTERNAL_SIGNAL_OUTCOMES,
    MESSAGE_STREAM_SIGNAL,
    ActivityRetryPolicy,
    CompleteWorkflow,
    ContinueAsNew,
    FailWorkflow,
    NexusServiceCall,
    RecordLocalActivity,
    ReplayOutcome,
    ScheduleActivity,
    SignalExternalWorkflow,
    StartChildWorkflow,
    StartTimer,
    WaitCondition,
    _fail_workflow_from_exception,
    _replay_state,
    _step_name,
    _validate_workflow_entrypoint,
    _workflow_handler_registries,
    registry,
    replay,
)


class _NeverFinishes:
    def __repr__(self) -> str:
        return "NEVER_FINISHES"


#: As the result of an activity or child mock: the step is still running when
#: the workflow goes on, so that a timer or a deadline of a selection wins.
NEVER_FINISHES = _NeverFinishes()


@dataclass
class MockCallRecord:
    """One logical activity/child mock call in the latest execution chain.

    ``attempt_count`` includes each actual callback invocation. ``failure``
    retains the last observed failure even if a later attempt succeeds.
    These are harness observations, not durable runtime history events.
    """

    kind: str
    name: str
    run_number: int
    attempt_count: int = 0
    status: str = "running"
    failure: dict[str, Any] | None = None


@dataclass
class WorkflowRunRecord:
    """One run within an ``execute_workflow`` chain.

    A single-run workflow produces one record with :attr:`terminal` of
    type :class:`~durable_workflow.workflow.CompleteWorkflow` or
    :class:`~durable_workflow.workflow.FailWorkflow`. A workflow that
    yields :class:`~durable_workflow.workflow.ContinueAsNew` produces
    one record per link; the terminal of each non-final link is the
    ``ContinueAsNew`` command itself and the final link terminates as
    usual.
    """

    workflow_type: str
    input: list[Any]
    history: list[dict[str, Any]] = field(default_factory=list)
    terminal: Any = None


class WorkflowEnvironment:
    """Drives a workflow to completion against user-registered activity mocks.

    :param iteration_limit: upper bound on per-run replay iterations
        (guard against workflows that never yield a terminal command).
    :param continue_as_new_limit: upper bound on the number of
        continue-as-new links in one ``execute_workflow`` chain. The
        first run counts as link 1; a workflow that continues five
        times runs six links. Exceeding the limit raises
        :exc:`RuntimeError`.
    :param mock_attempt_limit: how often the mock of one call may fail in a
        row. An activity without a retry policy is tried again without a
        limit, as on the Server. If it still fails at this cap and nothing
        else ends the wait, the test fails with :exc:`RuntimeError`.
    :param start_time: when the run starts, with a time zone. The default is
        now. ``ctx.now()`` moves on from it when a timer fires, and when a
        signal with ``after`` ends a ``ctx.wait_condition()``.
    """

    def __init__(
        self,
        *,
        iteration_limit: int = 1000,
        continue_as_new_limit: int = 50,
        mock_attempt_limit: int = 100,
        start_time: datetime | None = None,
    ) -> None:
        if start_time is not None and start_time.tzinfo is None:
            raise ValueError("start_time must have a time zone")
        if type(mock_attempt_limit) is not int or mock_attempt_limit < 1:
            raise ValueError("mock_attempt_limit must be a positive integer")
        self._activity_results: dict[str, Any] = {}
        self._activity_fns: dict[str, Callable[..., Any]] = {}
        self._child_workflow_results: dict[str, Any] = {}
        self._child_workflow_fns: dict[str, Callable[..., Any]] = {}
        self._nexus_results: dict[tuple[str, str, str], Any] = {}
        self._nexus_fns: dict[tuple[str, str, str], Callable[..., Any]] = {}
        self._pending_inputs: list[tuple[Input, float]] = []
        self._inputs_by_run: dict[int, list[tuple[Input, float]]] = {}
        #: The workflow class of the current run.
        self._running: type | None = None
        self._iteration_limit = iteration_limit
        self._continue_as_new_limit = continue_as_new_limit
        self._mock_attempt_limit = mock_attempt_limit
        self._start_time = start_time and start_time.astimezone(timezone.utc)
        self._mock_calls: list[MockCallRecord] = []
        #: The errors of mocks that failed too often, for a test in which nothing else ends the wait.
        self._keeps_failing: dict[str, RuntimeError] = {}
        self._external_signal_outcomes: dict[str, str] = {}
        self._sent_signals: list[SignalExternalWorkflow] = []
        self._registered_workflows: dict[str, type] = {}
        self._runs: list[WorkflowRunRecord] = []

    def register_activity_result(self, name: str, result: Any) -> None:
        """Canned response: every call to ``name`` returns ``result``.

        With :data:`NEVER_FINISHES` as the result, the activity stays open, for
        example so that a timer or a signal wins the race against it.
        """
        self._activity_results[name] = result

    def register_activity(self, name: str, fn: Callable[..., Any]) -> None:
        """Callable mock: ``fn(*arguments)`` is invoked for each scheduled call.

        Use this when the test needs the mock to vary with arguments (e.g.
        look up by order id) or to capture invocations.
        """
        self._activity_fns[name] = fn

    def register_child_workflow_result(self, workflow_type: str, result: Any) -> None:
        """Canned response for child workflow completions."""
        self._child_workflow_results[workflow_type] = result
        self._child_workflow_fns.pop(workflow_type, None)

    def register_child_workflow(self, workflow_type: str, fn: Callable[..., Any]) -> None:
        """Synchronous child-body mock, called once per scheduled attempt.

        Exceptions become ``ChildWorkflowFailed`` through production replay.
        A later child result/callable registration replaces the previous mock.
        """
        self._child_workflow_fns[workflow_type] = fn
        self._child_workflow_results.pop(workflow_type, None)

    def register_external_signal_outcome(self, workflow_id: str, outcome: str) -> None:
        """Set what ``ctx.signal_external_workflow(workflow_id, ...)`` returns.

        ``outcome`` is ``"target_not_found"``, ``"target_closed"``,
        ``"rejected"`` or ``"delivered"``. Without this call, every signal is
        delivered. :attr:`sent_signals` lists what the workflow sent.
        """
        if outcome not in EXTERNAL_SIGNAL_OUTCOMES:
            raise ValueError(f"external signal outcome must be one of {sorted(EXTERNAL_SIGNAL_OUTCOMES)}")
        self._external_signal_outcomes[workflow_id] = outcome

    @property
    def sent_signals(self) -> list[SignalExternalWorkflow]:
        """The signals to other workflows of the latest execution, in order.

        Each has ``workflow_id``, ``run_id``, ``signal_name`` and ``arguments``.
        """
        return list(self._sent_signals)

    def register_nexus_operation_result(
        self, endpoint_name: str, service_name: str, operation_name: str, result: Any,
    ) -> None:
        """Mock a service response for the named operation.

        Completion waits receive ``result`` through ``NexusOperationResult.result``.
        Acceptance waits receive a started operation without a completed result.
        A later registration for the same three names replaces this mock.
        """
        key = (endpoint_name, service_name, operation_name)
        self._nexus_results[key] = result
        self._nexus_fns.pop(key, None)

    def register_nexus_operation(
        self, endpoint_name: str, service_name: str, operation_name: str, fn: Callable[..., Any],
    ) -> None:
        """Call synchronous ``fn(*arguments)`` once per mocked operation.

        Exceptions become service failures delivered as ``NexusOperationFailed``
        at the workflow yield. Raise that type explicitly to supply a service
        error type, reason or other failure metadata. A later registration for
        the same three names replaces this mock.
        """
        key = (endpoint_name, service_name, operation_name)
        self._nexus_fns[key] = fn
        self._nexus_results.pop(key, None)

    def register_workflow(self, workflow_cls: type) -> None:
        """Make ``workflow_cls`` resolvable by name for continue-as-new.

        ``continue_as_new(workflow_type="other-name")`` looks up the
        next workflow class by its ``@workflow.defn`` name. The class
        passed to :meth:`execute_workflow` is registered automatically;
        call this method for additional workflow classes the chain may
        continue into.
        """
        name = getattr(workflow_cls, "__workflow_name__", None)
        if not isinstance(name, str) or not name:
            raise TypeError(
                f"{workflow_cls!r} is not a workflow class; "
                "decorate it with @workflow.defn(name=...) first."
            )
        _validate_workflow_entrypoint(workflow_cls)
        _workflow_handler_registries(workflow_cls)
        if name in self._registered_workflows and self._registered_workflows[name] is not workflow_cls:
            raise DuplicateRegistrationError("workflow", name, self._registered_workflows[name], workflow_cls)
        self._registered_workflows[name] = workflow_cls
        _clock_warning.check(workflow_cls)

    def signal(
        self,
        name: str,
        args: list[Any] | None = None,
        *,
        run: int | None = None,
        after: float = 0,
    ) -> None:
        """Queue a signal to be delivered before the next iteration.

        Signals are drained in the order they were queued. Each is recorded
        as ``SignalReceived`` and, if the workflow has a ``@workflow.signal``
        handler for it, as ``SignalApplied``, where the handler runs.

        Pass ``run`` to target a specific link in a continue-as-new
        chain (``run=1`` is the first run, ``run=2`` the run that
        starts after the first ``ContinueAsNew``, and so on). Without
        ``run`` the signal is consumed at the current front of the
        chain — on the first run before the first iteration, and on
        later iterations in whatever link happens to be running.

        ``after`` delays the signal by so many seconds of the run's clock,
        counted from the start of the run, or from the present if the mock of
        an activity calls this method. A timer of an hour fires before a
        signal with ``after=7200``. A signal that has not arrived when the
        workflow continues as new reaches the next run.
        """
        arguments = serializer.envelope(list(args) if args is not None else [])

        def deliver(current: RunHistory) -> None:
            applied = name == MESSAGE_STREAM_SIGNAL or name in getattr(self._running, "__workflow_signals__", {})
            current.signal(name, arguments, applied=applied)

        self._queue(deliver, run, after)

    def cancel(
        self, reason: str | None = None, *, run: int | None = None, after: float = 0, cleanup_timeout: float = 600,
    ) -> None:
        """Request the run's cancellation, as ``Client.cancel_workflow`` does.

        The step that the workflow waits for raises
        :class:`~durable_workflow.errors.WorkflowCancelled`, the workflow can
        clean up, and ``execute_workflow`` raises the same class when the run
        has ended. ``run`` and ``after`` work as in :meth:`signal`.
        """
        self._queue(lambda current: current.request_cancellation(reason, cleanup_timeout), run, after)

    def _queue(self, deliver: Input, run: int | None, after: float) -> None:
        if not 0 <= after < math.inf:
            raise ValueError("after must be a number of seconds, 0 or more")
        if run is None:
            self._pending_inputs.append((deliver, after))
            return
        if run < 1:
            raise ValueError("run number must be 1 or greater")
        self._inputs_by_run.setdefault(run, []).append((deliver, after))

    @property
    def runs(self) -> list[WorkflowRunRecord]:
        """Per-run records produced by the most recent ``execute_workflow`` call.

        Empty before the first ``execute_workflow`` call. Reset at the
        start of each call.
        """
        return list(self._runs)

    @property
    def run_count(self) -> int:
        """Number of runs in the most recent ``execute_workflow`` chain."""
        return len(self._runs)

    @property
    def mock_calls(self) -> list[MockCallRecord]:
        """Logical mock calls, with actual attempt counts, in execution order.

        Reset by ``execute_workflow``. The returned list spans all runs in a
        continue-as-new chain; ``run_number`` identifies the owning run.
        """
        return list(self._mock_calls)

    def execute_workflow(
        self,
        workflow_cls: type,
        *args: Any,
        run_id: str = "test-run",
        workflow_id: str = "test-workflow",
    ) -> Any:
        """Drive ``workflow_cls`` to a terminal state and return its result.

        Raises :class:`~durable_workflow.errors.WorkflowFailed` if the
        workflow ended in the ``failed`` state. Activities that do not
        have a registered mock raise :class:`KeyError` so tests fail
        loudly on missing fixtures.

        If the workflow yields
        :class:`~durable_workflow.workflow.ContinueAsNew`, the harness
        starts a new run with the new input and, if the command named a
        ``workflow_type``, the matching registered workflow class. The
        chain is bounded by ``continue_as_new_limit`` and returns the
        terminal result of the final run.
        """
        self._runs = []
        self._mock_calls = []
        self._keeps_failing = {}
        self._sent_signals = []
        self.register_workflow(workflow_cls)
        current_cls = workflow_cls
        current_args: list[Any] = list(args)
        current_run_id = run_id
        time = self._start_time or datetime.now(timezone.utc)

        for link_index in range(self._continue_as_new_limit):
            history: list[dict[str, Any]] = []
            link_number = link_index + 1
            record = WorkflowRunRecord(
                workflow_type=_workflow_name(current_cls),
                input=list(current_args),
                history=history,
            )
            self._runs.append(record)

            self._running = current_cls
            run = RunHistory(history, workflow_id, current_run_id, time, self._sent_signals)
            if link_index == 0:
                self._drain_inputs_into(run)
            for deliver, after in self._inputs_by_run.pop(link_number, []):
                run.receive(deliver, after)

            continuation: ContinueAsNew | None = None
            terminal_outcome: Any = _SENTINEL
            for _ in range(self._iteration_limit):
                self._drain_inputs_into(run)
                state = _replay_state(
                    current_cls, run.replayed, list(current_args), workflow_id=workflow_id, run_id=current_run_id,
                    parallel_group_policies=POLICIES, record_parallel_failure_order=True,
                    task_started_at=run.timestamp,
                )
                terminal_outcome, continuation = self._apply_commands(state.outcome, run)
                if continuation is not None or terminal_outcome is not _SENTINEL:
                    break
            else:
                raise RuntimeError(
                    f"workflow {record.workflow_type!r} did not terminate within "
                    f"{self._iteration_limit} iterations; check for missing "
                    "activity mocks or signals that never satisfy a wait."
                )

            if continuation is not None:
                record.terminal = continuation
                history.append(_continued_as_new_event(continuation))
                current_cls = self._resolve_next_workflow(continuation, current_cls)
                current_args = list(continuation.arguments)
                current_run_id = f"{current_run_id}-continued"
                time = run.time
                self._pending_inputs += run.inputs_left()
                continue

            record.terminal = terminal_outcome
            if isinstance(terminal_outcome, WorkflowFailed | WorkflowCancelled):
                raise terminal_outcome
            if isinstance(terminal_outcome, CompleteWorkflow):
                return terminal_outcome.result
            return terminal_outcome

        raise RuntimeError(
            f"workflow chained continue-as-new past the {self._continue_as_new_limit}"
            " link limit; raise continue_as_new_limit or tighten the workflow's "
            "termination condition."
        )

    def _resolve_next_workflow(
        self, continuation: ContinueAsNew, current_cls: type
    ) -> type:
        target_name = continuation.workflow_type
        if not target_name:
            return current_cls
        current_name = getattr(current_cls, "__workflow_name__", None)
        if target_name == current_name:
            return current_cls
        if target_name in self._registered_workflows:
            return self._registered_workflows[target_name]
        global_registry = registry()
        if target_name in global_registry:
            return global_registry[target_name]
        raise KeyError(
            f"continue_as_new targeted workflow type {target_name!r} "
            "but no matching class is registered; call "
            "env.register_workflow(YourWorkflow) before execute_workflow()."
        )

    def _drain_inputs_into(self, run: RunHistory) -> None:
        inputs, self._pending_inputs = self._pending_inputs, []
        for deliver, after in inputs:
            run.receive(deliver, after)

    def _apply_commands(
        self, outcome: ReplayOutcome, run: RunHistory
    ) -> tuple[Any, ContinueAsNew | None]:
        if outcome.cancellation_scope_opening is not None:
            run.open_scope(outcome.cancellation_scope_opening)
            return _SENTINEL, None
        if outcome.cancellation_delivery is not None:
            run.deliver_cancellation(outcome.cancellation_delivery)
            return _SENTINEL, None
        waits = True
        for cmd in outcome.commands:
            if isinstance(cmd, CompleteWorkflow | FailWorkflow | ContinueAsNew):
                if run.cancelled and isinstance(cmd, FailWorkflow):
                    if cmd.interruption is not None:
                        return WorkflowCancelled(cmd.message), None
                    return WorkflowCancelled(cleanup_failure={"type": cmd.exception_type, "message": cmd.message}), None
                return _terminal_outcome(cmd)
            waits = isinstance(cmd, _MOCKED | StartTimer | WaitCondition)
            if waits:
                run.begin(cmd)
            elif isinstance(cmd, SignalExternalWorkflow):
                run.send_signal(cmd, self._external_signal_outcomes.get(cmd.workflow_id, "delivered"))
            elif isinstance(cmd, NexusServiceCall):
                called = self._resolve_nexus_operation(cmd, f"test-nexus-{len(run.events) + 1}")
                run.append(called["event_type"], {"sequence": run.next_sequence(), **called["payload"]})
            elif not run.record(cmd):
                raise TypeError(f"unsupported command in test harness: {_step_name(cmd)}")
        # A mock that never finishes can still queue the signal that ends the wait.
        if waits and not run.go_on(self._run_mocked_step) and not self._pending_inputs:
            for step, error in self._keeps_failing.items():
                if step in run.waiting_for():
                    raise error
            raise RuntimeError(
                f"the workflow waits for {run.waiting_for() or 'something'}, and nothing in this test ends the wait. "
                "Queue a signal with env.signal() before execute_workflow(), or in the mock of an earlier activity."
            )
        return _SENTINEL, None

    def _run_mocked_step(self, cmd: Any) -> dict[str, Any] | None:
        if isinstance(cmd, StartChildWorkflow):
            return self._resolve_child_workflow(cmd)
        return self._resolve_activity(cmd)

    def _resolve_nexus_operation(self, cmd: NexusServiceCall, call_id: str) -> dict[str, Any]:
        key = (cmd.endpoint_name, cmd.service_name, cmd.operation_name)
        if key not in self._nexus_fns and key not in self._nexus_results:
            raise KeyError(
                f"no mock registered for Nexus operation endpoint={cmd.endpoint_name!r}, "
                f"service={cmd.service_name!r}, operation={cmd.operation_name!r}; "
                "call env.register_nexus_operation_result() or env.register_nexus_operation()."
            )
        try:
            result = (
                self._nexus_fns[key](*cmd.arguments) if key in self._nexus_fns else self._nexus_results[key]
            )
        except Exception as error:
            return _nexus_operation_event(cmd, call_id, error=error)
        return _nexus_operation_event(cmd, call_id, result=result)

    def _resolve_activity(self, cmd: ScheduleActivity | RecordLocalActivity) -> dict[str, Any] | None:
        if cmd.activity_type in self._activity_fns:
            fn = self._activity_fns[cmd.activity_type]
        elif cmd.activity_type in self._activity_results:
            fn = _canned_mock(self._activity_results[cmd.activity_type])
        else:
            raise KeyError(
                f"no mock registered for activity {cmd.activity_type!r}; "
                "call env.register_activity_result() or env.register_activity()."
            )
        # As on the Server. A local activity runs inside the workflow's task, and a child workflow is a run of its own.
        result, failure = self._run_mock(
            "activity", cmd.activity_type, fn, cmd.arguments, cmd.retry_policy,
            without_limit=isinstance(cmd, ScheduleActivity),
        )
        if result is NEVER_FINISHES:
            return None
        ended = _mock_terminal_event("activity", cmd.activity_type, result, failure)
        ended["payload"]["attempt_number"] = self._mock_calls[-1].attempt_count
        return ended

    def _resolve_child_workflow(self, cmd: StartChildWorkflow) -> dict[str, Any] | None:
        if cmd.workflow_type in self._child_workflow_fns:
            fn = self._child_workflow_fns[cmd.workflow_type]
        elif cmd.workflow_type in self._child_workflow_results:
            fn = _canned_mock(self._child_workflow_results[cmd.workflow_type])
        else:
            raise KeyError(
                f"no mock registered for child workflow {cmd.workflow_type!r}; "
                "call env.register_child_workflow_result() or env.register_child_workflow()."
            )
        result, failure = self._run_mock("child_workflow", cmd.workflow_type, fn, cmd.arguments, cmd.retry_policy)
        if result is NEVER_FINISHES:
            return None
        return _mock_terminal_event("child_workflow", cmd.workflow_type, result, failure)

    def _run_mock(
        self, kind: str, name: str, fn: Callable[..., Any], arguments: list[Any],
        retry_policy: ActivityRetryPolicy | Mapping[str, Any] | None, *, without_limit: bool = False,
    ) -> tuple[Any, dict[str, Any] | None]:
        max_attempts, excluded_types = _mock_retry_policy(retry_policy, without_limit)
        record = MockCallRecord(kind=kind, name=name, run_number=self.run_count)
        self._mock_calls.append(record)
        last_error: Exception | None = None
        for attempt in range(1, int(min(max_attempts, self._mock_attempt_limit)) + 1):
            record.attempt_count = attempt
            try:
                result, error = _invoke_mock(kind, name, fn, arguments)
            except BaseException:
                record.status = "interrupted"
                raise
            if error is None:
                record.status = "running" if result is NEVER_FINISHES else "completed"
                return result, None
            failure = _mock_failure(kind, error)
            record.failure = failure
            if _mock_retry_stopped(failure, excluded_types, attempt, max_attempts):
                record.status = "failed"
                return None, failure
            last_error = error
        # The step stays open: a timer or a signal that it races with can still end the wait.
        record.status = "attempt_limit_exceeded"
        budget = "has no limit on attempts" if max_attempts == math.inf else f"allows {max_attempts}"
        error = self._keeps_failing[repr(name)] = RuntimeError(
            f"{kind} {name!r} failed {self._mock_attempt_limit} times in a row, and its retry policy {budget}. Let the "
            "mock succeed, raise NonRetryableError in it, or schedule the step with max_attempts. "
            "WorkflowEnvironment(mock_attempt_limit=...) sets how many failures end the test."
        )
        error.__cause__ = last_error
        return NEVER_FINISHES, None


def _canned_mock(result: Any) -> Callable[..., Any]:
    return lambda *args: result


def _invoke_mock(kind: str, name: str, fn: Callable[..., Any], arguments: list[Any]) -> tuple[Any, Exception | None]:
    try:
        if kind == "activity":
            require_matching_arguments(name, fn, arguments)
        result = fn(*arguments)
    except Exception as error:
        return None, error
    if inspect.isawaitable(result):
        if inspect.iscoroutine(result):
            result.close()
        raise TypeError("WorkflowEnvironment requires synchronous activity and child mock callables")
    return result, None


def _mock_retry_policy(
    policy: ActivityRetryPolicy | Mapping[str, Any] | None, without_limit: bool,
) -> tuple[float, set[str]]:
    """The attempts and the final error types. ``without_limit`` holds for a policy that names no number."""
    if policy is None:
        policy = {}
    if isinstance(policy, ActivityRetryPolicy):
        max_attempts = policy.max_attempts
        # Validate without materializing backoff for an arbitrarily large
        # declared budget. Mock retries never wait on these clock intervals.
        normalized = replace(policy, max_attempts=1).to_dict()
    elif isinstance(policy, Mapping):
        max_attempts = policy.get("max_attempts")
        normalized = dict(policy)
    else:
        raise TypeError("mock retry_policy must be a retry policy object or mapping")
    if max_attempts is not None and (type(max_attempts) is not int or max_attempts < 1):
        raise ValueError("mock retry_policy max_attempts must be a positive integer")
    error_types = normalized.get("non_retryable_error_types", [])
    if not isinstance(error_types, list | tuple):
        raise TypeError("mock retry_policy non_retryable_error_types must be a list")
    attempts = max_attempts or (math.inf if without_limit else 1)
    return attempts, {value.strip() for value in error_types if isinstance(value, str) and value.strip()}


def _mock_failure(kind: str, error: Exception) -> dict[str, Any]:
    if kind == "child_workflow":
        command = _fail_workflow_from_exception(error)
        return {
            "message": command.message, "exception_type": command.exception_type,
            "exception_class": command.exception_class, "exception": command.exception,
            "non_retryable": command.non_retryable,
        }
    reported = classify_activity_failure(error)
    failure = {
        "message": str(reported.source), "exception_type": reported.failure_type,
        "exception_class": f"{type(error).__module__}.{type(error).__qualname__}",
        "non_retryable": reported.non_retryable,
    }
    if reported.details is not None:
        failure["exception"] = {
            "type": reported.failure_type, "message": failure["message"],
            "details": serializer.envelope(to_payload_value(reported.details)),
        }
    return failure


def _mock_retry_stopped(failure: dict[str, Any], excluded: set[str], attempt: int, maximum: float) -> bool:
    return (failure["non_retryable"] is True or attempt >= maximum
            or failure["exception_type"] in excluded or failure["exception_class"] in excluded)


def _mock_terminal_event(
    kind: str, name: str, result: Any, failure: dict[str, Any] | None,
) -> dict[str, Any]:
    if failure is None:
        return {
            "event_type": "ActivityCompleted" if kind == "activity" else "ChildRunCompleted",
            "payload": {"result": serializer.envelope(result), "payload_codec": serializer.AVRO_CODEC},
        }
    payload = {key: failure[key] for key in ("message", "exception_type", "exception_class")}
    if failure.get("exception") is not None:
        payload["exception"] = failure["exception"]
    if kind == "activity":
        payload.update({"activity_type": name, "non_retryable": failure["non_retryable"]})
    else:
        payload["child_workflow_type"] = name
    return {"event_type": "ActivityFailed" if kind == "activity" else "ChildRunFailed", "payload": payload}


def _terminal_outcome(cmd: CompleteWorkflow | FailWorkflow | ContinueAsNew) -> tuple[Any, ContinueAsNew | None]:
    if isinstance(cmd, ContinueAsNew):
        return _SENTINEL, cmd
    if isinstance(cmd, FailWorkflow):
        return WorkflowFailed(cmd.message, cmd.exception_type), None
    return cmd, None


def _nexus_operation_event(
    cmd: NexusServiceCall, call_id: str, *, result: Any = None, error: Exception | None = None,
) -> dict[str, Any]:
    # Acceptance resumes before service completion, just as ServiceCallStarted
    # does on a real worker. Do not invent a completed result for an async start.
    accepted_only = cmd.wait_for == "accepted" or cmd.mode == "async"
    if error is not None:
        status, event_type = "failed", "ServiceCallFailed"
    elif accepted_only:
        status, event_type = "started", "ServiceCallStarted"
    else:
        status, event_type = "completed", "ServiceCallCompleted"
    surface: dict[str, Any] = {
        "service_call_id": call_id,
        "endpoint_name": cmd.endpoint_name,
        "service_name": cmd.service_name,
        "operation_name": cmd.operation_name,
        "target_namespace": cmd.target_namespace,
        "idempotency_key": cmd.idempotency_key,
        "status": status,
        "accepted": error is None,
    }
    if isinstance(error, NexusOperationFailed):
        for name in (
            "status", "outcome", "reason", "service_error_type", "caller_observed_error_type", "typed_error_message",
        ):
            value = getattr(error, name)
            if value is not None:
                surface[name] = value
    elif error is not None:
        surface["service_error_type"] = type(error).__name__
    if error is not None:
        surface["message"] = str(error)
    return {
        "event_type": event_type,
        "payload": {
            "service_call_id": call_id,
            "endpoint_name": cmd.endpoint_name,
            "service_name": cmd.service_name,
            "operation_name": cmd.operation_name,
            "operation_mode": cmd.mode,
            "wait_for": cmd.wait_for,
            "request_payload": serializer.envelope(cmd.arguments),
            "response_payload": serializer.envelope(result) if status == "completed" else None,
            "payload_codec": serializer.AVRO_CODEC,
            "service_call": surface,
        },
    }


def _workflow_name(cls: type) -> str:
    name = getattr(cls, "__workflow_name__", None)
    return name if isinstance(name, str) and name else cls.__name__


def _continued_as_new_event(cmd: ContinueAsNew) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "arguments": serializer.envelope(cmd.arguments),
        "payload_codec": serializer.AVRO_CODEC,
    }
    if cmd.workflow_type is not None:
        payload["workflow_type"] = cmd.workflow_type
    if cmd.task_queue is not None:
        payload["queue"] = cmd.task_queue
    return {"event_type": "WorkflowContinuedAsNew", "payload": payload}


_MOCKED = ScheduleActivity | RecordLocalActivity | StartChildWorkflow

# Sentinel marking "no terminal command seen this iteration".
_SENTINEL = object()


def replay_history(
    workflow_cls: type,
    history_events: Iterable[dict[str, Any]],
    start_input: list[Any] | None = None,
    *,
    run_id: str = "",
    payload_codec: str | None = None,
) -> ReplayOutcome:
    """Replay a production history against current workflow code.

    Hands the durable history directly to the worker's replayer. Raises any
    exception the workflow would raise during replay — for example a
    non-determinism failure when ``run`` yields a different command sequence
    from the one recorded in history.

    This is the supported way to regression-test a workflow change against
    real production traffic: dump the history from ``Client.get_history``,
    save the JSON, and replay it on every PR.
    """
    return replay(
        workflow_cls,
        history_events,
        list(start_input or []),
        run_id=run_id,
        payload_codec=payload_codec,
    )


def replay_history_file(
    workflow_cls: type,
    path: str | Path,
    start_input: list[Any] | None = None,
    *,
    run_id: str = "",
    payload_codec: str | None = None,
) -> ReplayOutcome:
    """Convenience wrapper: load a JSON history file and replay it.

    Accepts either a list of events at the top level or a dict with an
    ``events`` key (matching the shape of ``Client.get_history``).
    """
    data = json.loads(Path(path).read_text())
    events = data["events"] if isinstance(data, dict) else data
    return replay_history(
        workflow_cls,
        events,
        start_input,
        run_id=run_id,
        payload_codec=payload_codec,
    )


__all__ = [
    "WorkflowEnvironment",
    "NEVER_FINISHES",
    "WorkflowRunRecord",
    "MockCallRecord",
    "replay_history",
    "replay_history_file",
]


# Re-export terminal exceptions the harness may raise so tests can catch
# them without hunting for the right import path.
_TERMINAL_EXCEPTIONS = (WorkflowFailed, WorkflowCancelled, WorkflowTerminated)
