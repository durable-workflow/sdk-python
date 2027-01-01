"""Activities in processes of their own.

The supervisor never unpickles or invokes the serialized application callback.
Single-byte control messages keep owner disconnect observable even if an
application payload is large or its writer is killed. Attempt-local private
files carry payloads. This module does not grant or report Server authority.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import math
import multiprocessing
import os
import pickle
import selectors
import shutil
import signal
import socket
import sys
import tempfile
import threading
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass, field
from multiprocessing.process import BaseProcess
from pathlib import Path
from typing import Any, Protocol, TypeVar, cast

from . import serializer
from ._failure_reporting import (
    classify_activity_failure,
    exception_message,
    failure_cause_candidates,
    failure_stack_trace,
    require_matching_arguments,
)
from ._typed_values import diagnostics_protected, protected_diagnostics, to_payload_value
from .activity import ActivityContext, ActivityInfo, _set_context, heartbeat_too_large
from .errors import ActivityCancelled, ActivityFailure
from .interceptors import ActivityInterceptorContext, WorkerInterceptor

# An activity in its own process is two spawn-context interpreters (supervisor, then
# callback) that import the SDK and the handler before reporting readiness. On
# a busy host that takes far longer than an idle start, so the default wait is
# generous; Worker.activity_spawn_timeout or ACTIVITY_SPAWN_TIMEOUT_ENV changes it.
DEFAULT_SPAWN_READINESS_TIMEOUT = 30.0
ACTIVITY_SPAWN_TIMEOUT_ENV = "DURABLE_WORKFLOW_ACTIVITY_SPAWN_TIMEOUT"
# worker_lost release cause when a callback misses spawn readiness.
ACTIVITY_SPAWN_READINESS_TIMEOUT = "activity_spawn_readiness_timeout"
_CLOSE_JOIN_TIMEOUT = 5.0
_STOP_TIMEOUT = 5.0

_LOGGER = logging.getLogger("durable_workflow.worker")


def validate_spawn_readiness_timeout(value: float, name: str = "activity_spawn_timeout") -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive, finite number of seconds")
    return float(value)


class CallbackProcessLost(RuntimeError):
    """The owner could not prove the callback outcome or physical stop."""


class CallbackSpawnTimeout(CallbackProcessLost):
    """The callback did not report spawn readiness in time and was confirmed stopped.

    The handler had not been reported started. Raised only after the
    supervisor (and so the callback) is joined, so the claim can be released
    for a retry without two executions overlapping.
    """

    def __init__(self, timeout: float) -> None:
        self.timeout = timeout
        super().__init__(
            f"the process of the activity did not report spawn readiness within {timeout:g}s. If your script "
            'starts without `if __name__ == "__main__":`, add it: each activity process runs the script again. '
            "Otherwise the host may be overloaded: raise Worker.activity_spawn_timeout "
            "(DURABLE_WORKFLOW_ACTIVITY_SPAWN_TIMEOUT) or lower max_concurrent_activity_tasks"
        )


def refuse_in_starting_process() -> None:
    """End an activity process whose script starts a worker of its own.

    A spawned process imports the main script before it calls the activity. A
    script without a ``__main__`` guard starts its worker there, which never
    returns, so the activity would never run. An exception could go unnoticed,
    for example in a background task of the script, so the process ends here.
    """
    if getattr(multiprocessing.current_process(), "_inheriting", False):
        print(
            "durable_workflow: an activity can't start, because its process runs your script again from the "
            'top. Start your program under `if __name__ == "__main__":`, for example '
            '`if __name__ == "__main__": asyncio.run(main())`.',
            file=sys.stderr, flush=True,
        )
        os._exit(1)


@dataclass(frozen=True)
class CallbackInvocation:
    handler: Callable[..., Any]
    args: tuple[Any, ...]
    info: ActivityInfo
    task: dict[str, Any]
    interceptors: tuple[WorkerInterceptor, ...] = ()
    namespace: str | None = None
    observability_supported: bool = False
    remote: bool = False
    execution_context: dict[str, Any] | None = None
    # Captured from the creating worker task: the child must not report
    # protected plaintext in decoder diagnostics either.
    protected_diagnostics: bool = field(default_factory=diagnostics_protected)

    def serialize(self) -> bytes:
        try:
            return pickle.dumps(self, protocol=pickle.HIGHEST_PROTOCOL)
        except Exception as error:
            raise ValueError(
                f"activity {self.info.activity_type!r} requires a spawn-compatible "
                "importable handler, arguments and interceptors"
            ) from error


@dataclass(frozen=True)
class CallbackFailure:
    message: str
    failure_type: str
    failure_class: str
    failure_code: int | None
    stack_trace: str | None
    non_retryable: bool
    cancelled: bool = False
    details: Any = None
    details_unencodable: bool = False
    # Unbounded portable causes below the reported failure; the parent bounds them.
    causes: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class CallbackOutcome:
    value: Any = None
    failure: CallbackFailure | None = None


def _portable_failure_details(details: Any) -> tuple[Any, bool]:
    """Return plain Avro-encodable details for the parent, or mark them unencodable.

    Only portable values cross the process boundary. The parent reports
    unencodable details the same way a direct remote activity does.
    """
    if details is None:
        return None, False
    try:
        value = to_payload_value(details)
        serializer.envelope(value, codec=serializer.AVRO_CODEC, size_warning=None)
        pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)
    except Exception:
        return None, True
    return value, False


def failed_outcome(error: BaseException) -> CallbackOutcome:
    """What the activity's error, which is being handled, tells the Server."""
    if diagnostics_protected() and not isinstance(error, ActivityCancelled):
        _LOGGER.error("the activity failed; payload protection keeps its error out of the report", exc_info=error)
    code = getattr(error, "code", None)
    classification = classify_activity_failure(error)
    details, details_unencodable = _portable_failure_details(classification.details)
    return CallbackOutcome(failure=CallbackFailure(
        message=exception_message(classification.source), failure_type=classification.failure_type,
        failure_class=f"{type(error).__module__}.{type(error).__qualname__}",
        failure_code=code if isinstance(code, int) and not isinstance(code, bool) else None,
        stack_trace=failure_stack_trace(error),
        non_retryable=classification.non_retryable,
        cancelled=isinstance(error, ActivityCancelled),
        details=details, details_unencodable=details_unencodable,
        causes=failure_cause_candidates(classification.source),
    ))


def _write_payload(directory: str, name: str, payload: Any) -> None:
    destination = Path(directory, name)
    temporary = destination.with_suffix(".writing")
    with temporary.open("wb") as stream:
        pickle.dump(payload, stream, protocol=pickle.HIGHEST_PROTOCOL)
    temporary.replace(destination)


def _read_payload(directory: str, name: str) -> Any:
    with Path(directory, name).open("rb") as stream:
        return pickle.load(stream)


def _callback(directory: str, channel: socket.socket) -> None:
    _outlast_stop_signals(directory)
    # Deserialize only in the process that is permitted to run application code.
    heartbeat_lock = threading.Lock()

    def heartbeat_request(details: dict[str, Any] | None) -> None:
        with heartbeat_lock:
            _write_payload(directory, "heartbeat", details)
            channel.sendall(b"H")
            answer = channel.recv(1)
        if answer == b"N":
            raise heartbeat_too_large()
        if answer != b"Y":
            raise ActivityCancelled()

    async def heartbeat(details: dict[str, Any] | None) -> None:
        await asyncio.to_thread(heartbeat_request, details)

    async def invoke(invocation: CallbackInvocation) -> Any:
        _set_context(ActivityContext(info=invocation.info, client=cast(Any, None), heartbeat_callback=heartbeat))
        context = ActivityInterceptorContext(
            worker_id=invocation.info.worker_id, task_queue=invocation.info.task_queue,
            task=invocation.task, activity_type=invocation.info.activity_type, args=invocation.args,
            namespace=invocation.namespace, observability_supported=invocation.observability_supported,
            remote=invocation.remote, execution_context=invocation.execution_context,
        )

        async def call(ctx: ActivityInterceptorContext) -> Any:
            require_matching_arguments(ctx.activity_type, invocation.handler, ctx.args)
            value = (invocation.handler(*ctx.args) if inspect.iscoroutinefunction(invocation.handler)
                     else await asyncio.to_thread(invocation.handler, *ctx.args))
            return await value if inspect.isawaitable(value) else value

        handler = call
        for interceptor in reversed(invocation.interceptors):
            next_handler = handler

            async def intercepted(
                ctx: ActivityInterceptorContext, *, interceptor: WorkerInterceptor = interceptor,
                next_handler: Callable[[ActivityInterceptorContext], Awaitable[Any]] = next_handler,
            ) -> Any:
                return await interceptor.execute_activity(ctx, next_handler)

            handler = intercepted
        try:
            return await handler(context)
        finally:
            _set_context(None)

    try:
        invocation = pickle.loads(Path(directory, "invocation").read_bytes())
        if not isinstance(invocation, CallbackInvocation):
            raise TypeError("invalid callback invocation")
        channel.sendall(b"B")
        with protected_diagnostics(invocation.protected_diagnostics):
            try:
                _write_payload(directory, "outcome", CallbackOutcome(value=asyncio.run(invoke(invocation))))
            except BaseException as error:
                _write_payload(directory, "outcome", failed_outcome(error))
    finally:
        channel.close()


def _outlast_stop_signals(directory: str) -> None:
    """Leave the end of this process to its worker.

    Ctrl+C and systemd send their signal to every process of the worker, which
    drains first. The supervisor's own SIGTERM still ends the callback.
    """
    def terminated(number: int, _frame: Any) -> None:
        if Path(directory, "stopping").exists():
            signal.signal(number, signal.SIG_DFL)
            signal.raise_signal(number)

    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, terminated)


def _stop_owned_callback(callback: BaseProcess, directory: str) -> None:
    if callback.is_alive():
        with contextlib.suppress(OSError):
            Path(directory, "stopping").touch()
        callback.terminate()
        callback.join(timeout=0.5)
    if callback.is_alive():
        callback.kill()
    # If the OS cannot reap it yet, retain the supervisor and ownership. Never
    # send stop evidence before an actual join, even after the owner disappears.
    callback.join()


def _supervise(directory: str, owner: socket.socket) -> None:
    _outlast_stop_signals(directory)
    context = multiprocessing.get_context("spawn")
    supervisor_channel, callback_channel = socket.socketpair()
    callback = context.Process(target=_callback, args=(directory, callback_channel))
    callback_started = False
    stopped = False
    try:
        callback.start()
        callback_started = True
        callback_channel.close()
        with selectors.DefaultSelector() as selector:
            selector.register(owner, selectors.EVENT_READ, "owner")
            selector.register(supervisor_channel, selectors.EVENT_READ, "callback")
            while True:
                for key, _ in selector.select(timeout=0.05):
                    message = cast(socket.socket, key.fileobj).recv(1)
                    if key.data == "owner":
                        if message in (b"", b"F"):
                            return
                        if message == b"S":
                            _stop_owned_callback(callback, directory)
                            stopped = True
                            owner.sendall(b"X")
                        elif message in (b"Y", b"N") and not stopped:
                            supervisor_channel.sendall(message)
                    elif message in (b"B", b"H"):
                        owner.sendall(message)
                    elif message == b"":
                        selector.unregister(supervisor_channel)
                if not stopped and callback.exitcode is not None:
                    callback.join()
                    stopped = True
                    owner.sendall(b"D")
    except (BrokenPipeError, ConnectionResetError):
        pass  # Owner disappeared. The finally block still owns and reaps its callback.
    finally:
        if callback_started:
            _stop_owned_callback(callback, directory)
            callback.close()
        callback_channel.close()
        supervisor_channel.close()
        owner.close()
        shutil.rmtree(directory, ignore_errors=True)


_background: set[asyncio.Task[Any]] = set()


def _in_background(work: Coroutine[Any, Any, Any]) -> None:
    task = asyncio.create_task(work)
    _background.add(task)
    task.add_done_callback(_background.discard)


class _Stoppable(Protocol):
    async def wait_until_stopped(self) -> bool: ...


_Callback = TypeVar("_Callback", bound=_Stoppable)


def release_when_stopped(
    callbacks: set[_Callback], callback: _Callback, then: Callable[[], Awaitable[None]],
) -> None:
    """Give the slot of an unconfirmed callback back once it has ended."""
    async def release() -> None:
        if await callback.wait_until_stopped():
            callbacks.discard(callback)
            with contextlib.suppress(Exception):  # The Server may have ended the attempt.
                await then()

    _in_background(release())


class SupervisedCallback:
    """One owner, one supervisor and one isolated application callback.

    The owner must serialize access to result()/stop(). Cancellation of result()
    leaves the process owned until stop() proves shutdown. A killed supervisor
    never supplies stop evidence. The worker integration remains a separate gate.
    """

    def __init__(
        self, invocation: CallbackInvocation, *, readiness_timeout: float = DEFAULT_SPAWN_READINESS_TIMEOUT,
    ) -> None:
        self._readiness_timeout = validate_spawn_readiness_timeout(readiness_timeout, "readiness_timeout")
        serialized = invocation.serialize()
        self.directory = tempfile.mkdtemp(prefix="dw-activity-")
        try:
            Path(self.directory, "invocation").write_bytes(serialized)
        except BaseException:
            shutil.rmtree(self.directory, ignore_errors=True)
            raise
        self._owner, self._supervisor_channel = socket.socketpair()
        self._owner.setblocking(False)
        self._supervisor = multiprocessing.get_context("spawn").Process(
            target=_supervise, args=(self.directory, self._supervisor_channel),
        )
        self._started = False
        self._closed = False
        self._joined = False
        self._exitcode: int | None = None
        self.stopped = False

    async def start(self) -> None:
        try:
            # Pass only the private directory and control socket to spawn. The
            # payload is already serialized, and this short start cannot leave
            # a background spawn thread untracked if the owner is cancelled.
            self._supervisor.start()
            self._started = True
            self._supervisor_channel.close()
            try:
                message = await asyncio.wait_for(self._receive(), timeout=self._readiness_timeout)
            except asyncio.TimeoutError:
                await self._close_unready()
                raise CallbackSpawnTimeout(self._readiness_timeout) from None
            if message != b"B":
                raise CallbackProcessLost("callback did not prove spawn readiness")
        except BaseException:
            await self.close()
            # A clean supervisor exit, including after the owner cancelled
            # this start, proves its callback was reaped.
            if self._exitcode == 0:
                self.stopped = True
            raise

    async def _close_unready(self) -> None:
        # The supervisor may still be starting on a busy host. Closing the
        # owner channel makes it reap its callback and exit; allow it as long
        # as readiness was allowed. Only a clean supervisor exit proves the
        # callback joined, so anything else stays CallbackProcessLost.
        await self.close(join_timeout=max(2 * _CLOSE_JOIN_TIMEOUT, self._readiness_timeout))
        if self._exitcode != 0:
            raise CallbackProcessLost("callback supervisor did not confirm a clean join after spawn timeout")
        self.stopped = True

    async def _receive(self) -> bytes:
        try:
            message = await asyncio.get_running_loop().sock_recv(self._owner, 1)
        except (ConnectionResetError, OSError) as error:
            raise CallbackProcessLost("callback supervisor disconnected") from error
        if not message:
            raise CallbackProcessLost("callback supervisor disconnected without stop evidence")
        return message

    async def _send(self, message: bytes) -> None:
        await asyncio.get_running_loop().sock_sendall(self._owner, message)

    async def result(self, heartbeat: Callable[[dict[str, Any] | None], Awaitable[None]]) -> CallbackOutcome:
        while True:
            message = await self._receive()
            if message == b"H":
                try:
                    await heartbeat(_read_payload(self.directory, "heartbeat"))
                    answer = b"Y"
                except ActivityFailure:
                    answer = b"N"  # the only failure of a heartbeat that the activity may handle
                await self._send(answer)
            elif message == b"D":
                outcome = _read_payload(self.directory, "outcome")
                if not isinstance(outcome, CallbackOutcome):
                    raise CallbackProcessLost("callback did not produce a typed outcome")
                await self._finish()
                return outcome
            else:
                raise CallbackProcessLost("callback supervisor returned an unexpected result boundary")

    async def stop(self) -> None:
        if self.stopped:
            return
        async def wait_for_stop() -> None:
            while await self._receive() not in (b"D", b"X"):
                pass

        try:
            await self._send(b"S")
            await asyncio.wait_for(wait_for_stop(), timeout=_STOP_TIMEOUT)
        except BaseException:
            await self.close()
            raise
        await self._finish()

    async def wait_until_stopped(self) -> bool:
        """After a stop that took too long: wait for the supervisor's exit.

        The closed channel tells the supervisor to end the callback and exit. A
        clean exit proves that the callback ended.
        """
        if not self.stopped:
            await self._reap()
            self.stopped = self._exitcode == 0
        return self.stopped

    async def _reap(self) -> None:
        # Another close() may finish the join while this one sleeps.
        while not self._joined and self._supervisor.is_alive():
            await asyncio.sleep(0.1)
        if not self._joined:
            await self.close()

    async def _finish(self) -> None:
        # Once stop evidence arrives, cancellation cannot interrupt the OS
        # join and leave a physically exited callback falsely unconfirmed.
        join = asyncio.create_task(self._confirm_join())
        cancelled = False
        while not join.done():
            try:
                await asyncio.shield(join)
            except asyncio.CancelledError:
                cancelled = True
        join.result()
        if cancelled:
            raise asyncio.CancelledError

    async def _confirm_join(self) -> None:
        # The supervisor sends D and X after it has joined the callback, so they
        # prove the stop. Its own exit can take long on a busy host, and must
        # not cost a finished result.
        try:
            with contextlib.suppress(OSError):
                await self._send(b"F")
            await self.close()
        except CallbackProcessLost:
            _in_background(self._reap())
        self.stopped = True

    async def close(self, *, join_timeout: float | None = None) -> None:
        if self._joined:
            return
        if join_timeout is None:
            join_timeout = _CLOSE_JOIN_TIMEOUT
        if not self._closed:
            self._closed = True
            self._owner.close()
            self._supervisor_channel.close()
        if self._started:
            await asyncio.to_thread(self._supervisor.join, join_timeout)
            if self._supervisor.is_alive():
                raise CallbackProcessLost("callback supervisor has not confirmed shutdown")
            self._exitcode = self._supervisor.exitcode
        else:
            shutil.rmtree(self.directory, ignore_errors=True)
        self._supervisor.close()
        self._joined = True
