"""Synchronous facade over the async Client, for scripts and Jupyter."""

from __future__ import annotations

import asyncio
import ssl
from collections.abc import Coroutine, Mapping
from typing import Any, TypeVar

from ._payload_protection import PayloadProtection
from ._response_limit import DEFAULT_MAX_RESPONSE_BODY_BYTES
from .client import Client as AsyncClient
from .client import (
    NamespaceDescription,
    NamespaceList,
    ScheduleAction,
    ScheduleBackfillResult,
    ScheduleDescription,
    ScheduleHandle,
    ScheduleList,
    ScheduleSpec,
    ScheduleTriggerResult,
    StandaloneActivityExecution,
    StandaloneActivityHandle,
    StandaloneActivityList,
    StorageTestResult,
    TaskQueueBuildIdRollout,
    TaskQueueBuildIdRolloutState,
    TaskQueueDescription,
    TaskQueueList,
    WorkflowCommandResult,
    WorkflowExecution,
    WorkflowHandle,
    WorkflowList,
    WorkflowRun,
    WorkflowRunList,
    _client_options_from_env,
    _NamespaceActivityDeadline,
)
from .external_storage import ExternalPayloadCache, ExternalStorageDriver
from .metrics import MetricsRecorder
from .prepared_payload import PreparedPayloadCommand
from .retry_policy import TransportRetryPolicy
from .version_usage import VersionUsageState, WorkflowVersionUsagePage

_T = TypeVar("_T")


class _LoopRunner:
    """Run one sync client's async operations on a single owned event loop."""

    def __init__(self) -> None:
        self._loop = asyncio.new_event_loop()
        self._closed = False

    def check_ready(self) -> None:
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None

        if running_loop is not None:
            raise RuntimeError(
                "durable_workflow.sync.Client cannot be used inside an already-running "
                "event loop. Use the async durable_workflow.Client instead."
            )
        if self._closed:
            raise RuntimeError("durable_workflow.sync.Client is closed")

    def run(self, coro: Coroutine[Any, Any, _T]) -> _T:
        try:
            self.check_ready()
        except RuntimeError:
            coro.close()
            raise
        return self._loop.run_until_complete(coro)

    def close(self) -> None:
        if self._closed:
            return

        self._closed = True
        try:
            pending = asyncio.all_tasks(self._loop)
            for task in pending:
                task.cancel()
            if pending:
                self._loop.run_until_complete(
                    asyncio.gather(*pending, return_exceptions=True)
                )
            self._loop.run_until_complete(self._loop.shutdown_asyncgens())
            self._loop.run_until_complete(self._loop.shutdown_default_executor())
        finally:
            self._loop.close()


class SyncWorkflowHandle:
    """Blocking wrapper around an async workflow handle."""

    def __init__(self, async_handle: WorkflowHandle, runner: _LoopRunner) -> None:
        self._handle = async_handle
        self._runner = runner
        self.workflow_id = async_handle.workflow_id
        self.run_id = async_handle.run_id
        self.workflow_type = async_handle.workflow_type

    def result(self, *, poll_interval: float = 0.5, timeout: float = 30.0) -> Any:
        return self._runner.run(self._handle.result(poll_interval=poll_interval, timeout=timeout))

    def describe(self) -> WorkflowExecution:
        result: WorkflowExecution = self._runner.run(self._handle.describe())
        return result

    def get_history(self) -> Any:
        return self._runner.run(self._handle.get_history())

    def export_history(self, *, schema_version: int | None = None) -> Any:
        if schema_version is None:
            return self._runner.run(self._handle.export_history())
        return self._runner.run(self._handle.export_history(schema_version=schema_version))

    def export_portable_history(self, *, signing_key: str | None = None) -> dict[str, Any]:
        result: dict[str, Any] = self._runner.run(self._handle.export_portable_history(signing_key=signing_key))
        return result

    def list_runs(self) -> WorkflowRunList:
        result: WorkflowRunList = self._runner.run(self._handle.list_runs())
        return result

    def describe_run(self, run_id: str | None = None) -> WorkflowRun:
        result: WorkflowRun = self._runner.run(self._handle.describe_run(run_id))
        return result

    def signal(
        self,
        signal_name: str,
        args: list[Any] | None = None,
        *,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        result: dict[str, Any] = self._runner.run(
            self._handle.signal(signal_name, args=args, request_id=request_id)
        )
        return result

    def query(self, query_name: str, args: list[Any] | None = None) -> Any:
        return self._runner.run(self._handle.query(query_name, args=args))

    def cancel(
        self, *, reason: str | None = None, cleanup_timeout_seconds: int | None = None,
    ) -> dict[str, Any]:
        result: dict[str, Any] = self._runner.run(
            self._handle.cancel(reason=reason, cleanup_timeout_seconds=cleanup_timeout_seconds)
        )
        return result

    def terminate(self, *, reason: str | None = None) -> None:
        self._runner.run(self._handle.terminate(reason=reason))

    def repair(self) -> WorkflowCommandResult:
        result: WorkflowCommandResult = self._runner.run(self._handle.repair())
        return result

    def redrive(self, *, request_id: str | None = None) -> WorkflowCommandResult:
        result: WorkflowCommandResult = self._runner.run(self._handle.redrive(request_id=request_id))
        return result

    def archive(self, *, reason: str | None = None) -> WorkflowCommandResult:
        result: WorkflowCommandResult = self._runner.run(self._handle.archive(reason=reason))
        return result

    def update(
        self,
        update_name: str,
        args: list[Any] | None = None,
        *,
        wait_for: str | None = None,
        wait_timeout_seconds: int | None = None,
        request_id: str | None = None,
    ) -> Any:
        return self._runner.run(
            self._handle.update(
                update_name,
                args=args,
                wait_for=wait_for,
                wait_timeout_seconds=wait_timeout_seconds,
                request_id=request_id,
            )
        )

    def update_outcome(
        self,
        update_id: str,
        *,
        wait_for: str = "completed",
        wait_timeout_seconds: int | None = None,
        result_type: Any = None,
    ) -> Any:
        return self._runner.run(
            self._handle.update_outcome(
                update_id,
                wait_for=wait_for,
                wait_timeout_seconds=wait_timeout_seconds,
                result_type=result_type,
            )
        )

    def update_outcome_receipt(
        self,
        update_id: str,
        *,
        wait_for: str = "accepted",
        wait_timeout_seconds: int | None = None,
    ) -> dict[str, Any]:
        result: dict[str, Any] = self._runner.run(
            self._handle.update_outcome_receipt(
                update_id,
                wait_for=wait_for,
                wait_timeout_seconds=wait_timeout_seconds,
            )
        )
        return result


class SyncScheduleHandle:
    """Blocking wrapper around an async schedule handle."""

    def __init__(self, async_handle: ScheduleHandle, runner: _LoopRunner) -> None:
        self._handle = async_handle
        self._runner = runner
        self.schedule_id = async_handle.schedule_id

    def describe(self) -> ScheduleDescription:
        result: ScheduleDescription = self._runner.run(self._handle.describe())
        return result

    def update(
        self,
        *,
        spec: ScheduleSpec | None = None,
        action: ScheduleAction | None = None,
        overlap_policy: str | None = None,
        jitter_seconds: int | None = None,
        max_runs: int | None = None,
        memo: dict[str, Any] | None = None,
        search_attributes: dict[str, Any] | None = None,
        note: str | None = None,
    ) -> None:
        self._runner.run(
            self._handle.update(
                spec=spec,
                action=action,
                overlap_policy=overlap_policy,
                jitter_seconds=jitter_seconds,
                max_runs=max_runs,
                memo=memo,
                search_attributes=search_attributes,
                note=note,
            )
        )

    def pause(self, *, note: str | None = None) -> None:
        self._runner.run(self._handle.pause(note=note))

    def resume(self, *, note: str | None = None) -> None:
        self._runner.run(self._handle.resume(note=note))

    def trigger(self, *, overlap_policy: str | None = None) -> ScheduleTriggerResult:
        result: ScheduleTriggerResult = self._runner.run(self._handle.trigger(overlap_policy=overlap_policy))
        return result

    def delete(self) -> None:
        self._runner.run(self._handle.delete())

    def backfill(
        self,
        *,
        start_time: str,
        end_time: str,
        overlap_policy: str | None = None,
    ) -> ScheduleBackfillResult:
        result: ScheduleBackfillResult = self._runner.run(
            self._handle.backfill(
                start_time=start_time,
                end_time=end_time,
                overlap_policy=overlap_policy,
            )
        )
        return result


class SyncStandaloneActivityHandle:
    """Blocking wrapper around an async standalone activity handle."""

    def __init__(self, async_handle: StandaloneActivityHandle, runner: _LoopRunner) -> None:
        self._handle = async_handle
        self._runner = runner
        self.activity_id = async_handle.activity_id
        self.workflow_run_id = async_handle.workflow_run_id
        self.activity_execution_id = async_handle.activity_execution_id
        self.workflow_type = async_handle.workflow_type
        self.activity_type = async_handle.activity_type

    def describe(self) -> StandaloneActivityExecution:
        result: StandaloneActivityExecution = self._runner.run(self._handle.describe())
        return result

    def result(self, *, poll_interval: float = 0.5, timeout: float = 30.0) -> Any:
        return self._runner.run(self._handle.result(poll_interval=poll_interval, timeout=timeout))

    def cancel(self, *, reason: str | None = None) -> None:
        self._runner.run(self._handle.cancel(reason=reason))


class Client:
    """Blocking wrapper around the async client.

    The client keeps one event loop for its lifetime so its async HTTP connection
    pool and returned handles always run on the loop that owns them.

    ``tls_context`` forwards the same verified trust configuration accepted by
    the async client. Treat the supplied context as read-only during use.
    ``avro_json`` forwards the async client's Avro JSON opt-in.
    """

    def __init__(
        self,
        base_url: str,
        *,
        token: str | None = None,
        control_token: str | None = None,
        worker_token: str | None = None,
        namespace: str = "default",
        timeout: float = 60.0,
        tls_context: ssl.SSLContext | None = None,
        retry_policy: TransportRetryPolicy | None = None,
        metrics: MetricsRecorder | None = None,
        external_storage: ExternalStorageDriver | None = None,
        external_storage_threshold_bytes: int | None = None,
        external_storage_cache: ExternalPayloadCache | None = None,
        payload_protection: PayloadProtection | None = None,
        max_response_body_bytes: int = DEFAULT_MAX_RESPONSE_BODY_BYTES,
        avro_json: bool = False,
    ) -> None:
        self._async = AsyncClient(
            base_url,
            token=token,
            control_token=control_token,
            worker_token=worker_token,
            namespace=namespace,
            timeout=timeout,
            tls_context=tls_context,
            retry_policy=retry_policy,
            metrics=metrics,
            external_storage=external_storage,
            external_storage_threshold_bytes=external_storage_threshold_bytes,
            external_storage_cache=external_storage_cache,
            payload_protection=payload_protection,
            max_response_body_bytes=max_response_body_bytes,
            avro_json=avro_json,
        )
        self._runner = _LoopRunner()
        self._closed = False

    @classmethod
    def from_env(
        cls,
        base_url: str | None = None,
        *,
        token: str | None = None,
        control_token: str | None = None,
        worker_token: str | None = None,
        namespace: str | None = None,
        environ: Mapping[str, str] | None = None,
        **options: Any,
    ) -> Client:
        """Create a blocking client from ``DURABLE_WORKFLOW_*`` environment variables.

        Resolves the same names with the same precedence as the async
        `durable_workflow.Client.from_env()`; explicit arguments win.
        """
        resolved = _client_options_from_env(
            base_url,
            token=token,
            control_token=control_token,
            worker_token=worker_token,
            namespace=namespace,
            environ=environ,
        )
        return cls(resolved.pop("base_url"), **resolved, **options)

    def close(self) -> None:
        if self._closed:
            return

        self._runner.check_ready()
        self._closed = True
        try:
            self._runner.run(self._async.aclose())
        finally:
            self._runner.close()

    def __enter__(self) -> Client:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def health(self) -> dict[str, Any]:
        result: dict[str, Any] = self._runner.run(self._async.health())
        return result

    def start_workflow(
        self,
        *,
        workflow_type: str,
        task_queue: str,
        workflow_id: str,
        input: list[Any] | None = None,
        duplicate_policy: str | None = None,
        memo: dict[str, Any] | None = None,
        search_attributes: dict[str, Any] | None = None,
        priority: int | None = None,
        fairness_key: str | None = None,
        fairness_weight: int | None = None,
        build_id: str | None = None,
        compatibility: str | None = None,
        execution_timeout_seconds: int | None = None,
        run_timeout_seconds: int | None = None,
        timeout_cleanup_seconds: int | None = None,
    ) -> SyncWorkflowHandle:
        handle = self._runner.run(
            self._async.start_workflow(
                workflow_type=workflow_type,
                task_queue=task_queue,
                workflow_id=workflow_id,
                input=input,
                execution_timeout_seconds=execution_timeout_seconds,
                run_timeout_seconds=run_timeout_seconds,
                duplicate_policy=duplicate_policy,
                memo=memo,
                search_attributes=search_attributes,
                priority=priority,
                fairness_key=fairness_key,
                fairness_weight=fairness_weight,
                build_id=build_id,
                compatibility=compatibility,
                timeout_cleanup_seconds=timeout_cleanup_seconds,
            )
        )
        return SyncWorkflowHandle(handle, self._runner)

    def describe_workflow(self, workflow_id: str) -> WorkflowExecution:
        result: WorkflowExecution = self._runner.run(self._async.describe_workflow(workflow_id))
        return result

    def list_workflows(
        self,
        *,
        workflow_type: str | None = None,
        status: str | None = None,
        query: str | None = None,
        page_size: int | None = None,
        next_page_token: str | None = None,
    ) -> WorkflowList:
        result: WorkflowList = self._runner.run(
            self._async.list_workflows(
                workflow_type=workflow_type,
                status=status,
                query=query,
                page_size=page_size,
                next_page_token=next_page_token,
            )
        )
        return result

    def list_task_queues(self) -> TaskQueueList:
        result: TaskQueueList = self._runner.run(self._async.list_task_queues())
        return result

    def workflow_version_usage(
        self,
        workflow_type: str,
        change_id: str,
        min_version: int,
        *,
        state: VersionUsageState | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> WorkflowVersionUsagePage:
        """Read one page of open-run version usage.

        See the async :meth:`durable_workflow.client.Client.workflow_version_usage`.
        """
        result: WorkflowVersionUsagePage = self._runner.run(self._async.workflow_version_usage(
            workflow_type, change_id, min_version, state=state, limit=limit, cursor=cursor,
        ))
        return result

    def describe_task_queue(self, name: str) -> TaskQueueDescription:
        result: TaskQueueDescription = self._runner.run(self._async.describe_task_queue(name))
        return result

    def list_task_queue_build_ids(self, task_queue: str) -> TaskQueueBuildIdRollout:
        result: TaskQueueBuildIdRollout = self._runner.run(
            self._async.list_task_queue_build_ids(task_queue)
        )
        return result

    def drain_task_queue_build_id(
        self,
        task_queue: str,
        build_id: str | None,
    ) -> TaskQueueBuildIdRolloutState:
        result: TaskQueueBuildIdRolloutState = self._runner.run(
            self._async.drain_task_queue_build_id(task_queue, build_id)
        )
        return result

    def promote_task_queue_build_id(
        self,
        task_queue: str,
        build_id: str | None,
    ) -> TaskQueueBuildIdRolloutState:
        result: TaskQueueBuildIdRolloutState = self._runner.run(
            self._async.promote_task_queue_build_id(task_queue, build_id)
        )
        return result

    def resume_task_queue_build_id(
        self,
        task_queue: str,
        build_id: str | None,
    ) -> TaskQueueBuildIdRolloutState:
        result: TaskQueueBuildIdRolloutState = self._runner.run(
            self._async.resume_task_queue_build_id(task_queue, build_id)
        )
        return result

    def list_namespaces(self) -> NamespaceList:
        result: NamespaceList = self._runner.run(self._async.list_namespaces())
        return result

    def describe_namespace(self, name: str) -> NamespaceDescription:
        result: NamespaceDescription = self._runner.run(self._async.describe_namespace(name))
        return result

    def create_namespace(
        self,
        name: str,
        *,
        description: str | None = None,
        retention_days: int = 30,
        default_activity_start_to_close_timeout_seconds: int | None | _NamespaceActivityDeadline = (
            _NamespaceActivityDeadline.OMITTED
        ),
        max_workflow_execution_timeout_seconds: int | None | _NamespaceActivityDeadline = (
            _NamespaceActivityDeadline.OMITTED
        ),
        max_workflow_run_timeout_seconds: int | None | _NamespaceActivityDeadline = (
            _NamespaceActivityDeadline.OMITTED
        ),
    ) -> NamespaceDescription:
        result: NamespaceDescription = self._runner.run(
            self._async.create_namespace(
                name,
                description=description,
                retention_days=retention_days,
                default_activity_start_to_close_timeout_seconds=default_activity_start_to_close_timeout_seconds,
                max_workflow_execution_timeout_seconds=max_workflow_execution_timeout_seconds,
                max_workflow_run_timeout_seconds=max_workflow_run_timeout_seconds,
            )
        )
        return result

    def update_namespace(
        self,
        name: str,
        *,
        description: str | None = None,
        retention_days: int | None = None,
        default_activity_start_to_close_timeout_seconds: int | None | _NamespaceActivityDeadline = (
            _NamespaceActivityDeadline.OMITTED
        ),
        max_workflow_execution_timeout_seconds: int | None | _NamespaceActivityDeadline = (
            _NamespaceActivityDeadline.OMITTED
        ),
        max_workflow_run_timeout_seconds: int | None | _NamespaceActivityDeadline = (
            _NamespaceActivityDeadline.OMITTED
        ),
    ) -> NamespaceDescription:
        result: NamespaceDescription = self._runner.run(
            self._async.update_namespace(
                name,
                description=description,
                retention_days=retention_days,
                default_activity_start_to_close_timeout_seconds=default_activity_start_to_close_timeout_seconds,
                max_workflow_execution_timeout_seconds=max_workflow_execution_timeout_seconds,
                max_workflow_run_timeout_seconds=max_workflow_run_timeout_seconds,
            )
        )
        return result

    def delete_namespace(self, name: str) -> NamespaceDescription:
        result: NamespaceDescription = self._runner.run(self._async.delete_namespace(name))
        return result

    def set_namespace_external_storage(
        self,
        name: str | None = None,
        *,
        driver: str,
        enabled: bool = True,
        threshold_bytes: int | None = None,
        config: dict[str, Any] | None = None,
        namespace: str | None = None,
    ) -> NamespaceDescription:
        result: NamespaceDescription = self._runner.run(
            self._async.set_namespace_external_storage(
                name,
                driver=driver,
                enabled=enabled,
                threshold_bytes=threshold_bytes,
                config=config,
                namespace=namespace,
            )
        )
        return result

    def test_external_storage(
        self,
        *,
        driver: str | None = None,
        small_payload_bytes: int | None = None,
        large_payload_bytes: int | None = None,
    ) -> StorageTestResult:
        result: StorageTestResult = self._runner.run(
            self._async.test_external_storage(
                driver=driver,
                small_payload_bytes=small_payload_bytes,
                large_payload_bytes=large_payload_bytes,
            )
        )
        return result

    def get_history(self, workflow_id: str, run_id: str) -> Any:
        return self._runner.run(self._async.get_history(workflow_id, run_id))

    def export_history(self, workflow_id: str, run_id: str, *, schema_version: int | None = None) -> Any:
        if schema_version is None:
            return self._runner.run(self._async.export_history(workflow_id, run_id))
        return self._runner.run(self._async.export_history(workflow_id, run_id, schema_version=schema_version))

    def export_portable_history(
        self, workflow_id: str, run_id: str, *, signing_key: str | None = None,
    ) -> dict[str, Any]:
        result: dict[str, Any] = self._runner.run(
            self._async.export_portable_history(workflow_id, run_id, signing_key=signing_key),
        )
        return result

    def list_workflow_runs(self, workflow_id: str) -> WorkflowRunList:
        result: WorkflowRunList = self._runner.run(self._async.list_workflow_runs(workflow_id))
        return result

    def describe_workflow_run(self, workflow_id: str, run_id: str) -> WorkflowRun:
        result: WorkflowRun = self._runner.run(self._async.describe_workflow_run(workflow_id, run_id))
        return result

    def prepare_signal(
        self,
        workflow_id: str,
        signal_name: str,
        *,
        args: list[Any] | None = None,
        request_id: str | None = None,
        run_id: str | None = None,
    ) -> PreparedPayloadCommand:
        return self._runner.run(
            self._async.prepare_signal(workflow_id, signal_name, args=args, request_id=request_id, run_id=run_id)
        )

    def prepare_update(
        self,
        workflow_id: str,
        update_name: str,
        *,
        args: list[Any] | None = None,
        request_id: str | None = None,
        wait_for: str | None = None,
        wait_timeout_seconds: int | None = None,
    ) -> PreparedPayloadCommand:
        return self._runner.run(self._async.prepare_update(
            workflow_id, update_name, args=args, request_id=request_id,
            wait_for=wait_for, wait_timeout_seconds=wait_timeout_seconds,
        ))

    def send_prepared_command(self, command: PreparedPayloadCommand) -> dict[str, Any]:
        return self._runner.run(self._async.send_prepared_command(command))

    def prepare_signal_with_start(
        self, workflow_id: str, signal_name: str, *, workflow_type: str, task_queue: str, **options: Any,
    ) -> PreparedPayloadCommand:
        """Prepare both protected inputs for a recoverable atomic intake."""
        return self._runner.run(self._async.prepare_signal_with_start(
            workflow_id, signal_name, workflow_type=workflow_type, task_queue=task_queue, **options,
        ))

    def signal_workflow(
        self,
        workflow_id: str,
        signal_name: str,
        *,
        args: list[Any] | None = None,
        request_id: str | None = None,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        result: dict[str, Any] = self._runner.run(
            self._async.signal_workflow(workflow_id, signal_name, args=args, request_id=request_id, run_id=run_id)
        )
        return result

    def signal_with_start(
        self,
        workflow_id: str,
        signal_name: str,
        *,
        workflow_type: str,
        task_queue: str,
        **options: Any,
    ) -> dict[str, Any]:
        """Start or reuse the workflow's run and signal it atomically.

        Takes the same keyword options as the async
        :meth:`durable_workflow.client.Client.signal_with_start`.
        """
        result: dict[str, Any] = self._runner.run(
            self._async.signal_with_start(
                workflow_id, signal_name, workflow_type=workflow_type, task_queue=task_queue, **options,
            )
        )
        return result

    def query_workflow(self, workflow_id: str, query_name: str, *, args: list[Any] | None = None) -> Any:
        return self._runner.run(self._async.query_workflow(workflow_id, query_name, args=args))

    def cancel_workflow(
        self,
        workflow_id: str,
        *,
        run_id: str | None = None,
        reason: str | None = None,
        cleanup_timeout_seconds: int | None = None,
    ) -> dict[str, Any]:
        result: dict[str, Any] = self._runner.run(self._async.cancel_workflow(
            workflow_id, run_id=run_id, reason=reason, cleanup_timeout_seconds=cleanup_timeout_seconds,
        ))
        return result

    def terminate_workflow(self, workflow_id: str, *, reason: str | None = None) -> None:
        self._runner.run(self._async.terminate_workflow(workflow_id, reason=reason))

    def repair_workflow(self, workflow_id: str) -> WorkflowCommandResult:
        result: WorkflowCommandResult = self._runner.run(self._async.repair_workflow(workflow_id))
        return result

    def redrive_workflow(
        self,
        workflow_id: str,
        failed_run_id: str,
        *,
        request_id: str | None = None,
    ) -> WorkflowCommandResult:
        result: WorkflowCommandResult = self._runner.run(
            self._async.redrive_workflow(workflow_id, failed_run_id, request_id=request_id)
        )
        return result

    def archive_workflow(self, workflow_id: str, *, reason: str | None = None) -> WorkflowCommandResult:
        result: WorkflowCommandResult = self._runner.run(self._async.archive_workflow(workflow_id, reason=reason))
        return result

    def update_workflow(
        self,
        workflow_id: str,
        update_name: str,
        *,
        args: list[Any] | None = None,
        wait_for: str | None = None,
        wait_timeout_seconds: int | None = None,
        request_id: str | None = None,
    ) -> Any:
        return self._runner.run(
            self._async.update_workflow(
                workflow_id,
                update_name,
                args=args,
                wait_for=wait_for,
                wait_timeout_seconds=wait_timeout_seconds,
                request_id=request_id,
            )
        )

    def update_outcome(
        self,
        workflow_id: str,
        update_id: str,
        *,
        wait_for: str = "completed",
        wait_timeout_seconds: int | None = None,
        result_type: Any = None,
    ) -> Any:
        return self._runner.run(
            self._async.update_outcome(
                workflow_id,
                update_id,
                wait_for=wait_for,
                wait_timeout_seconds=wait_timeout_seconds,
                result_type=result_type,
            )
        )

    def update_outcome_receipt(
        self,
        workflow_id: str,
        update_id: str,
        *,
        wait_for: str = "accepted",
        wait_timeout_seconds: int | None = None,
    ) -> dict[str, Any]:
        result: dict[str, Any] = self._runner.run(
            self._async.update_outcome_receipt(
                workflow_id,
                update_id,
                wait_for=wait_for,
                wait_timeout_seconds=wait_timeout_seconds,
            )
        )
        return result

    def get_result(
        self,
        handle: SyncWorkflowHandle,
        *,
        poll_interval: float = 0.5,
        timeout: float = 30.0,
    ) -> Any:
        return self._runner.run(self._async.get_result(handle._handle, poll_interval=poll_interval, timeout=timeout))

    # ── Standalone Activities ─────────────────────────────────────────
    def start_activity(
        self,
        *,
        activity_type: str,
        task_queue: str,
        activity_id: str | None = None,
        activity_class: str | None = None,
        input: list[Any] | None = None,
        business_key: str | None = None,
        retry_policy: dict[str, Any] | None = None,
        start_to_close_timeout_seconds: int | None = None,
        schedule_to_start_timeout_seconds: int | None = None,
        schedule_to_close_timeout_seconds: int | None = None,
        heartbeat_timeout_seconds: int | None = None,
        duplicate_policy: str | None = None,
    ) -> SyncStandaloneActivityHandle:
        handle = self._runner.run(
            self._async.start_activity(
                activity_type=activity_type,
                task_queue=task_queue,
                activity_id=activity_id,
                activity_class=activity_class,
                input=input,
                business_key=business_key,
                retry_policy=retry_policy,
                start_to_close_timeout_seconds=start_to_close_timeout_seconds,
                schedule_to_start_timeout_seconds=schedule_to_start_timeout_seconds,
                schedule_to_close_timeout_seconds=schedule_to_close_timeout_seconds,
                heartbeat_timeout_seconds=heartbeat_timeout_seconds,
                duplicate_policy=duplicate_policy,
            )
        )
        return SyncStandaloneActivityHandle(handle, self._runner)

    def get_activity_handle(
        self,
        activity_id: str,
        *,
        workflow_run_id: str | None = None,
        activity_execution_id: str | None = None,
        activity_type: str = "",
    ) -> SyncStandaloneActivityHandle:
        return SyncStandaloneActivityHandle(
            self._async.get_activity_handle(
                activity_id,
                workflow_run_id=workflow_run_id,
                activity_execution_id=activity_execution_id,
                activity_type=activity_type,
            ),
            self._runner,
        )

    def describe_activity(self, activity_id: str) -> StandaloneActivityExecution:
        result: StandaloneActivityExecution = self._runner.run(self._async.describe_activity(activity_id))
        return result

    def list_activities(
        self,
        *,
        status: str | None = None,
        page_size: int | None = None,
        next_page_token: str | None = None,
    ) -> StandaloneActivityList:
        result: StandaloneActivityList = self._runner.run(
            self._async.list_activities(
                status=status,
                page_size=page_size,
                next_page_token=next_page_token,
            )
        )
        return result

    def get_activity_result(
        self,
        handle: SyncStandaloneActivityHandle,
        *,
        poll_interval: float = 0.5,
        timeout: float = 30.0,
    ) -> Any:
        return self._runner.run(
            self._async.get_activity_result(
                handle._handle,
                poll_interval=poll_interval,
                timeout=timeout,
            )
        )

    # ── Schedules ─────────────────────────────────────────────────────
    def get_schedule_handle(self, schedule_id: str) -> SyncScheduleHandle:
        return SyncScheduleHandle(
            self._async.get_schedule_handle(schedule_id), self._runner
        )

    def create_schedule(
        self,
        *,
        schedule_id: str | None = None,
        spec: ScheduleSpec,
        action: ScheduleAction,
        overlap_policy: str | None = None,
        jitter_seconds: int | None = None,
        max_runs: int | None = None,
        memo: dict[str, Any] | None = None,
        search_attributes: dict[str, Any] | None = None,
        paused: bool = False,
        note: str | None = None,
    ) -> SyncScheduleHandle:
        handle = self._runner.run(
            self._async.create_schedule(
                schedule_id=schedule_id,
                spec=spec,
                action=action,
                overlap_policy=overlap_policy,
                jitter_seconds=jitter_seconds,
                max_runs=max_runs,
                memo=memo,
                search_attributes=search_attributes,
                paused=paused,
                note=note,
            )
        )
        return SyncScheduleHandle(handle, self._runner)

    def list_schedules(
        self,
        *,
        status: str | None = None,
        workflow_type: str | None = None,
        query: str | None = None,
        page_size: int | None = None,
        next_page_token: str | None = None,
    ) -> ScheduleList:
        result: ScheduleList = self._runner.run(
            self._async.list_schedules(
                status=status,
                workflow_type=workflow_type,
                query=query,
                page_size=page_size,
                next_page_token=next_page_token,
            )
        )
        return result

    def describe_schedule(self, schedule_id: str) -> ScheduleDescription:
        result: ScheduleDescription = self._runner.run(self._async.describe_schedule(schedule_id))
        return result

    def update_schedule(
        self,
        schedule_id: str,
        *,
        spec: ScheduleSpec | None = None,
        action: ScheduleAction | None = None,
        overlap_policy: str | None = None,
        jitter_seconds: int | None = None,
        max_runs: int | None = None,
        memo: dict[str, Any] | None = None,
        search_attributes: dict[str, Any] | None = None,
        note: str | None = None,
    ) -> None:
        self._runner.run(
            self._async.update_schedule(
                schedule_id,
                spec=spec,
                action=action,
                overlap_policy=overlap_policy,
                jitter_seconds=jitter_seconds,
                max_runs=max_runs,
                memo=memo,
                search_attributes=search_attributes,
                note=note,
            )
        )

    def pause_schedule(self, schedule_id: str, *, note: str | None = None) -> None:
        self._runner.run(self._async.pause_schedule(schedule_id, note=note))

    def resume_schedule(self, schedule_id: str, *, note: str | None = None) -> None:
        self._runner.run(self._async.resume_schedule(schedule_id, note=note))

    def trigger_schedule(self, schedule_id: str, *, overlap_policy: str | None = None) -> ScheduleTriggerResult:
        result: ScheduleTriggerResult = self._runner.run(
            self._async.trigger_schedule(
                schedule_id, overlap_policy=overlap_policy
            )
        )
        return result

    def delete_schedule(self, schedule_id: str) -> None:
        self._runner.run(self._async.delete_schedule(schedule_id))

    def backfill_schedule(
        self,
        schedule_id: str,
        *,
        start_time: str,
        end_time: str,
        overlap_policy: str | None = None,
    ) -> ScheduleBackfillResult:
        result: ScheduleBackfillResult = self._runner.run(
            self._async.backfill_schedule(
                schedule_id,
                start_time=start_time,
                end_time=end_time,
                overlap_policy=overlap_policy,
            )
        )
        return result
