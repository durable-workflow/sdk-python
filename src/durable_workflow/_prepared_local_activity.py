"""Prepared local admission and the execution of the activity in the worker's process.

Native owns retry policy, execution deadlines and terminal history. Control
observes authority independently of application heartbeats. A request without
an answer is repeated while the worker has the workflow task, always for the
same attempt, so a lost receipt never leads to another callback.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import math
import re
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, TypeVar

from . import serializer
from ._activity_process import CallbackOutcome, CallbackProcessLost, failed_outcome, release_when_stopped
from ._heartbeats import Heartbeats, patience, pause_before
from ._server_time import ends_at
from .activity import heartbeat_too_large
from .cancellation import CancellationContext
from .client import Client
from .errors import ActivityCancelled, ExternalPayloadOversized, ServerError
from .workflow import LocalActivityExecutionAborted, WorkflowClaimLost

log = logging.getLogger("durable_workflow.worker")

_STOP_TIMEOUT = 5.0
_T = TypeVar("_T")
Heartbeat = Callable[[dict[str, Any] | None], Awaitable[None]]
_FIXED_DEADLINES = ("start_to_close_deadline_at", "schedule_to_close_deadline_at")
# The Server says this about an attempt that isn't running any more, mostly because its time was up. Whether the
# workflow task is lost, too, is in its next answer.
_ENDED = {"local_activity_deadline_expired", "stale_activity_attempt"}
_CANCELLED = {"cancellation_requested", "cancellation_deadline_expired"}


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise LocalActivityExecutionAborted(message)


def _text(value: Any) -> str:
    _require(isinstance(value, str) and bool(value.strip()), "prepared receipt lacks a nonempty identity")
    return str(value)


def _timestamp(value: Any) -> datetime:
    _require(isinstance(value, str) and re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})", value,
    ) is not None, "prepared receipt requires an ISO timestamp with timezone")
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError as error:
        raise LocalActivityExecutionAborted("prepared receipt timestamp is invalid") from error


def _same_deadline(actual: Any, expected: Any) -> bool:
    return actual is None if expected is None else _timestamp(actual) == _timestamp(expected)


def _cleanup_deadline(cleanup: Mapping[str, str]) -> datetime:
    return _timestamp(cleanup["cleanup_deadline_at"])


class PreparedCancellationObserved(LocalActivityExecutionAborted):
    """Cancellation was fenced and its original callback physically joined."""


class AttemptOverdue(WorkflowClaimLost):
    """A time limit of the attempt has passed."""


class RunningTogether:
    """What the local activities of one list have to know of each other.

    With the report of a failure that gets a retry, the Server takes the workflow task back. What still runs for that
    task would be stopped halfway, and its end never recorded. So such a report waits until the others have ended.
    """

    def __init__(self, running: int) -> None:
        self._in_time = self._running = running
        self._nothing_in_time = asyncio.Event()
        self._all_ended = asyncio.Event()
        self._turn = asyncio.Lock()

    def time_is_up(self) -> None:
        self._in_time -= 1
        if not self._in_time:
            self._nothing_in_time.set()

    def ended(self, timed_out: bool) -> None:
        """Each one calls this once."""
        if not timed_out:
            self.time_is_up()
        self._running -= 1
        if not self._running:
            self._all_ended.set()

    async def nothing_in_time(self) -> None:
        """Wait until all others have ended or their time is up."""
        await self._nothing_in_time.wait()

    async def turn(self) -> None:
        """Wait until nothing runs, and then for the other reports. Who has the turn passes it on."""
        await self._all_ended.wait()
        await self._turn.acquire()

    def pass_on(self) -> None:
        self._turn.release()


@dataclass
class PreparedAttempt:
    task_id: str
    run_id: str
    owner: str
    epoch: int
    nonce: str
    execution_id: str
    attempt_id: str
    attempt_number: int
    deadlines: dict[str, Any]
    heartbeat_timeout: int | None
    cleanup: Mapping[str, str] | None
    authority_deadline: float
    limit: float = math.inf  # when the first time limit of the attempt passes

    @classmethod
    def admitted(
        cls, receipt: Mapping[str, Any], *, task_id: str, run_id: str, owner: str, epoch: int, nonce: str,
        heartbeat_timeout: int | None, cleanup: Mapping[str, str] | None, request_started: float,
    ) -> PreparedAttempt:
        _require(
            receipt.get("prepared") is True and type(receipt.get("duplicate")) is bool
            and "reason" in receipt and receipt["reason"] is None
            and receipt.get("workflow_task_id") == task_id and receipt.get("lease_owner") == owner
            and type(receipt.get("workflow_task_attempt")) is int and receipt["workflow_task_attempt"] == epoch
            and receipt.get("worker_attempt_id") == nonce
            and type(receipt.get("attempt_number")) is int and receipt["attempt_number"] > 0,
            "local admission changed its original workflow claim or nonce",
        )
        deadlines = {field: receipt.get(field) for field in (*_FIXED_DEADLINES, "heartbeat_deadline_at")}
        attempt = cls(task_id, run_id, owner, epoch, nonce, _text(receipt.get("activity_execution_id")),
                      _text(receipt.get("activity_attempt_id")), receipt["attempt_number"], deadlines,
                      heartbeat_timeout, cleanup, request_started)
        attempt.validate_cleanup(receipt)
        server_time = _timestamp(receipt.get("server_time"))
        _require(_timestamp(receipt.get("lease_expires_at")) > server_time, "local admission has an expired lease")
        cleanup_deadline = _cleanup_deadline(cleanup) if cleanup is not None else None
        for field, deadline in deadlines.items():
            _require(field in receipt and (deadline is None or _timestamp(deadline) > server_time),
                     "local admission omitted or exhausted an execution deadline")
            if deadline is not None and cleanup_deadline is not None:
                _require(_timestamp(deadline) <= cleanup_deadline,
                         "local admission extended its original cleanup budget")
        heartbeat = deadlines["heartbeat_deadline_at"]
        if heartbeat_timeout is not None:
            _require(heartbeat is not None
                     and _timestamp(heartbeat) <= server_time + timedelta(seconds=heartbeat_timeout),
                     "local admission changed its authored application heartbeat timeout")
        else:
            _require(_same_deadline(heartbeat, cleanup_deadline.isoformat() if cleanup_deadline is not None else None),
                     "local admission invented an application heartbeat deadline")
        if cleanup_deadline is not None:
            _require(cleanup_deadline > server_time, "local admission exhausted its original cleanup budget")
        attempt.accept_budget(receipt, request_started)
        attempt.remaining()
        return attempt

    def validate_cleanup(self, receipt: Mapping[str, Any]) -> None:
        actual = receipt.get("cancellation_cleanup")
        if self.cleanup is None:
            _require(actual is None, "local receipt invented cleanup authority")
            return
        fields = {"request_id", "root_request_id", "delivery_history_event_id", "cleanup_deadline_at"}
        if not isinstance(actual, Mapping) or set(actual) != fields or set(self.cleanup) != fields:
            raise LocalActivityExecutionAborted("local receipt changed canonical cleanup authority")
        for field in fields:
            _require(_same_deadline(actual[field], self.cleanup[field]) if field.endswith("deadline_at")
                     else _text(actual[field]) == _text(self.cleanup[field]),
                     "local receipt changed canonical cleanup authority")
        _cleanup_deadline(self.cleanup)

    def validate_identity(self, receipt: Mapping[str, Any]) -> None:
        _require(
            receipt.get("workflow_task_id") == self.task_id
            and type(receipt.get("workflow_task_attempt")) is int and receipt["workflow_task_attempt"] == self.epoch
            and receipt.get("activity_execution_id") == self.execution_id
            and receipt.get("activity_attempt_id") == self.attempt_id
            and ("lease_owner" not in receipt or receipt["lease_owner"] == self.owner),
            "prepared receipt belongs to a different attempt or workflow claim",
        )

    def validate_control(self, receipt: Mapping[str, Any], *, heartbeat: bool = False) -> None:
        self.validate_identity(receipt)
        self.validate_cleanup(receipt)
        active = receipt.get("active")
        _require(
            type(active) is bool and type(receipt.get("renewed")) is bool
            and receipt.get("lease_owner") == self.owner
            and type(receipt.get("stop_required")) is bool and receipt["stop_required"] is not active
            and "reason" in receipt
            and (receipt["reason"] is None and receipt["renewed"] is (not heartbeat) if active
                 else isinstance(receipt["reason"], str) and bool(receipt["reason"]) and receipt["renewed"] is False),
            "local control lacks live authority or an explicit stop",
        )
        recorded = receipt.get("heartbeat_recorded")
        _require(
            recorded is active and (isinstance(receipt.get("heartbeat_history_event_id"), str)
                                   and bool(receipt["heartbeat_history_event_id"].strip()) if active
                                   else receipt.get("heartbeat_history_event_id") is None) if heartbeat
            else recorded is False and receipt.get("heartbeat_history_event_id") is None,
            "supervisor control and application heartbeat receipts must remain distinct",
        )
        server_time = _timestamp(receipt.get("server_time"))
        for field in _FIXED_DEADLINES:
            _require(field in receipt and _same_deadline(receipt[field], self.deadlines[field]),
                     "local control changed an original execution deadline")
        _require("heartbeat_deadline_at" in receipt, "local control omitted the application heartbeat deadline")
        updated = receipt["heartbeat_deadline_at"]
        if self.heartbeat_timeout is None:
            _require(_same_deadline(updated, self.deadlines["heartbeat_deadline_at"]),
                     "local control invented an application heartbeat deadline")
        elif active:
            # Another Server can have recorded the last heartbeat, and by its clock this one can be earlier.
            _require(self.cleanup is None or _timestamp(updated) <= _cleanup_deadline(self.cleanup),
                     "application heartbeat extended a fixed budget")
        if active:
            for field in ("lease_expires_at", "workflow_lease_expires_at"):
                _require(_timestamp(receipt.get(field)) > server_time, "local control returned an expired lease")

    def validate_outcome(self, receipt: Mapping[str, Any]) -> None:
        self.validate_identity(receipt)
        retry = bool(receipt.get("event_type") == "ActivityRetryScheduled")
        created = receipt.get("created_task_ids")
        _require(
            receipt.get("recorded") is True and type(receipt.get("duplicate")) is bool
            and "reason" in receipt and receipt["reason"] is None
            and receipt.get("workflow_run_id") == self.run_id and receipt.get("worker_attempt_id") == self.nonce
            and receipt.get("event_type") in {"ActivityCompleted", "ActivityFailed", "ActivityTimedOut",
                                             "ActivityRetryScheduled"}
            and type(receipt.get("claim_released")) is bool and (retry or not receipt["claim_released"])
            and isinstance(created, list) and len(created) == int(retry),
            "local outcome lacks a canonical receipt for its original attempt",
        )
        _text(receipt.get("event_id"))
        _timestamp(receipt.get("recorded_at"))
        for identity in receipt["created_task_ids"]:
            _text(identity)

    def accept_budget(self, receipt: Mapping[str, Any], started: float) -> None:
        server_time = _timestamp(receipt.get("server_time"))

        def earliest(*values: Any) -> float:
            return min((ends_at(_timestamp(value), server_time, started) for value in values if value is not None),
                       default=math.inf)

        self.heartbeats = receipt.get("heartbeat_deadline_at") is not None
        self.limit = earliest(*(receipt.get(field) for field in (*_FIXED_DEADLINES, "heartbeat_deadline_at")))
        self.authority_deadline = earliest(
            receipt.get("lease_expires_at"), receipt.get("workflow_lease_expires_at"),
            self.cleanup["cleanup_deadline_at"] if self.cleanup is not None else None,
        )

    def remaining(self) -> float:
        """How long a request may take. That has nothing to do with the time limits of the activity."""
        remaining = self.authority_deadline - time.monotonic()
        _require(remaining > 0, "prepared local original authority budget expired")
        return min(5.0, remaining)

    def patience(self, operation: str) -> float:
        """How long one request waits for its answer. A silent one leaves time for another before the limit.

        A slow Server would never be heard, and never hear of the end, if each request was given up after a second.
        Only a heartbeat limit needs the next one that soon.
        """
        soon = self.heartbeats and operation != "outcome"
        return min(self.remaining(), patience(self.limit - time.monotonic(), 5.0, 1.0 if soon else 3.0))

    def overdue(self) -> bool:
        """Whether a time limit may have passed. The Server decides whether it has."""
        return self.limit <= time.monotonic()


class LocalCallback:
    """An activity function that runs in the worker's own process.

    Python can't end a thread, so a function that isn't a coroutine learns of a
    stop at its next heartbeat, and otherwise runs to its end. Its attempt is
    fenced then, and its result is dropped.
    """

    def __init__(self, run: Callable[[LocalCallback], Awaitable[Any]], *, coroutine: bool) -> None:
        self._run = run
        self._coroutine = coroutine
        self._heartbeat: Heartbeat | None = None
        self._lost: asyncio.Future[None] | None = None
        self._task: asyncio.Task[CallbackOutcome] | None = None
        self._stopping = False
        self.left = False  # Its time is up, it still runs, and the worker goes on without it.

    @property
    def stopped(self) -> bool:
        return self._task is None or self._task.done()

    def check(self) -> None:
        """Called before the function starts and at each heartbeat."""
        if self._stopping:
            raise ActivityCancelled("the attempt of this local activity has ended")

    async def heartbeat(self, details: dict[str, Any] | None) -> None:
        self.check()
        assert self._heartbeat is not None and self._lost is not None
        try:
            await self._heartbeat(details)
        except Exception as error:
            # The activity's code must not catch what is about the claim.
            self._stopping = True
            if not self._lost.done():
                self._lost.set_exception(error)
            raise ActivityCancelled("the attempt of this local activity has ended") from error

    async def _outcome(self) -> CallbackOutcome:
        try:
            return CallbackOutcome(value=await self._run(self))
        except (Exception, ActivityCancelled, asyncio.CancelledError) as error:
            if self._stopping and isinstance(error, asyncio.CancelledError):
                raise
            return failed_outcome(error)

    async def result(self, heartbeat: Heartbeat) -> CallbackOutcome:
        self._heartbeat = heartbeat
        self._lost = asyncio.get_running_loop().create_future()
        self._task = asyncio.create_task(self._outcome())
        try:
            waiting: set[asyncio.Future[Any]] = {self._task, self._lost}
            await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
            if self._lost.done():
                self._lost.result()
            return self._task.result()
        finally:
            if not self._lost.done():
                self._lost.cancel()

    def give_up(self) -> None:
        """Tell the function to end."""
        self._stopping = True
        if self._coroutine and self._task is not None and not self._task.done():
            self._task.cancel()

    async def stop(self) -> None:
        self.give_up()
        if self._task is None or self._task.done():
            return
        await asyncio.wait({self._task}, timeout=_STOP_TIMEOUT)
        if not self._task.done():
            raise CallbackProcessLost("the local activity still runs after its attempt has ended")

    async def wait_until_stopped(self) -> bool:
        if self._task is not None and not self._task.done():
            await asyncio.wait({self._task})
        return True


class PreparedLocalRunner:
    def __init__(
        self, client: Client, attempt: PreparedAttempt, *, observe: Callable[[Mapping[str, Any]], Any],
        renewed: Callable[[Mapping[str, Any], float], None], shutdown: asyncio.Event, attempts: int = 1,
        activity_type: str = "",
    ) -> None:
        self.client = client
        self.activity_type = activity_type
        self.attempts = attempts  # how many the activity may have
        self.attempt = attempt
        self.observe = observe
        self.renewed = renewed
        self.shutdown = shutdown
        self.stop_request: CancellationContext | None = None
        self.stop_acknowledged = False
        self.lock = asyncio.Lock()
        self.callback: LocalCallback | None = None

    async def operation(
        self, operation: str, body: Mapping[str, Any], *, overdue: bool = False,
    ) -> dict[str, Any]:
        return await self.client.prepared_local_activity_operation(
            task_id=self.attempt.task_id, lease_owner=self.attempt.owner, workflow_task_attempt=self.attempt.epoch,
            activity_attempt_id=self.attempt.attempt_id, operation=operation, body=body,
            timeout_seconds=_STOP_TIMEOUT if overdue else self.attempt.patience(operation),
        )

    async def _until_answered(self, request: Callable[[], Awaitable[_T]]) -> _T:
        """Repeat ``request`` while the Server gives no answer and the worker has the workflow task."""
        # Imported here because worker imports this module.
        from .worker import _unanswered

        failures = 0
        while True:
            try:
                return await request()
            except Exception as error:
                failures += 1
                delay = pause_before(failures, error)
                if (not _unanswered(error) or self.shutdown.is_set()
                        or self.attempt.authority_deadline - time.monotonic() <= delay):
                    raise
                if failures == 1:
                    log.warning("the Server doesn't answer for the local activity %r, which goes on meanwhile: %r",
                                self.activity_type, error)
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self.shutdown.wait(), timeout=delay)

    async def control(self) -> None:
        """Renew the lease, and learn whether the attempt goes on."""
        await self._until_answered(self._ask)

    async def _ask(self, details: dict[str, Any] | None = None, *, heartbeat: bool = False) -> None:
        async with self.lock:
            if self.shutdown.is_set():
                raise WorkflowClaimLost("worker shutdown abandoned its prepared local claim")
            started = time.monotonic()
            try:
                receipt = await self.operation("heartbeat" if heartbeat else "control",
                                               {"progress": {"details": details} if details else {}}
                                               if heartbeat else {"renew_lease": True})
            except Exception as error:
                ended = isinstance(error, ServerError) and error.reason() in _ENDED
                if ended or self.attempt.overdue():  # Whatever the answer would have been.
                    raise AttemptOverdue("a time limit of the prepared local activity has passed") from error
                raise
            self.attempt.validate_control(receipt, heartbeat=heartbeat)
            if receipt["active"]:
                self.attempt.accept_budget(receipt, started)
                self.attempt.remaining()
                if receipt["renewed"]:  # A heartbeat only says how long it still lasts.
                    self.renewed(receipt, started)
                return
            if receipt["reason"] in _ENDED:
                raise AttemptOverdue("a time limit of the prepared local activity has passed")
            if receipt["reason"] not in _CANCELLED:
                raise WorkflowClaimLost("prepared local callback lost its original authority")
            try:
                context = CancellationContext.from_dict(receipt.get("cancellation_request", {}))
            except (ValueError, TypeError, AttributeError) as error:
                raise LocalActivityExecutionAborted("prepared stop lacks canonical cancellation context") from error
            _require(context.lineage[-1].workflow_run_id == self.attempt.run_id and receipt.get("fenced") is True,
                     "prepared cancellation did not fence this original callback")
            _text(receipt.get("cancellation_history_event_id"))
            self.observe({**context.to_dict(), "history_refresh_page_token": receipt.get("history_refresh_page_token")})
            self.stop_request = context
            raise PreparedCancellationObserved("prepared callback observed cooperative cancellation")

    async def execute(
        self, callback: LocalCallback, callbacks: set[LocalCallback], together: RunningTogether,
    ) -> dict[str, Any] | None:
        """Run the activity and report its end. ``None`` means that the Server has already ended the attempt itself."""
        async def observe() -> None:
            while True:
                until_the_limit = max(0.1, self.attempt.limit - time.monotonic())
                await asyncio.sleep(min(1.0, self.attempt.remaining(), until_the_limit))
                await self.control()

        async def heartbeat(details: dict[str, Any] | None) -> None:
            try:
                await self._ask(details, heartbeat=True)
            except ServerError as error:
                if error.status == 413:
                    raise heartbeat_too_large() from error
                raise

        heartbeats = Heartbeats(heartbeat)
        self.callback = callback
        callbacks.add(callback)
        background: list[asyncio.Task[Any]] = []

        async def first_of(*tasks: asyncio.Task[Any], timeout: float | None = None) -> None:
            await asyncio.wait([*tasks, shutdown], return_when=asyncio.FIRST_COMPLETED, timeout=timeout)
            if shutdown.done():
                raise WorkflowClaimLost("worker shutdown abandoned its prepared local claim")

        async def publish(report: dict[str, Any]) -> dict[str, Any] | None:
            # No renewal goes on beside the report: it could take the attempt that has just ended for a lost one.
            heartbeats.stop()
            observer.cancel()
            await asyncio.gather(observer, return_exceptions=True)
            return await self._publish(report)

        try:
            shutdown = asyncio.create_task(self.shutdown.wait())
            observer = asyncio.create_task(observe())
            background = [shutdown, observer]
            report: dict[str, Any]
            timed_out = False
            try:
                # The Server has just admitted the attempt, and its time runs. So the worker asks nothing else first.
                if self.attempt.overdue():
                    await self.control()
                result = asyncio.create_task(callback.result(heartbeats.send))
                background.append(result)
                await first_of(result, observer)
                if not result.done():
                    await observer
                    raise WorkflowClaimLost("prepared local authority observer stopped")
                outcome = await result
                if outcome.failure is None:
                    report = {"outcome": "completed", "result": serializer.envelope(outcome.value),
                              "payload_codec": serializer.AVRO_CODEC}
                else:
                    failure = outcome.failure
                    report = {"outcome": "failed", "message": failure.message, "exception_type": failure.failure_type,
                              "non_retryable": failure.non_retryable or failure.cancelled}
                if self.attempt.overdue():
                    await self.control()  # With a report that came too late, the Server would take back the whole task.
                if not self._may_retry(report):
                    receipt = await publish(report)
                    together.ended(False)
                    return receipt
            except AttemptOverdue:
                callback.give_up()
                timed_out = True
                together.time_is_up()
                # It may go on beside the others, and after them it has a little time left to end.
                stopped = asyncio.create_task(callback.wait_until_stopped())
                alone = asyncio.create_task(together.nothing_in_time())
                background += [stopped, alone]
                await first_of(stopped, alone)
                if not stopped.done():
                    await first_of(stopped, timeout=_STOP_TIMEOUT)
                if not callback.stopped:
                    callback.left = True
                    log.warning("the time of the local activity %r is up, but its function still runs, and Python "
                                "can't stop it. The workflow goes on without it.", self.activity_type)
                report = {"outcome": "timed_out"}
            waits = self._may_retry(report)
            if timed_out and waits and await self._ended_by_the_server():
                together.ended(timed_out)
                return None
            if waits:
                together.ended(timed_out)
                turn = asyncio.create_task(together.turn())
                background.append(turn)
                # The Server still learns that the attempt is alive, and the worker of a cancellation.
                with contextlib.suppress(AttemptOverdue):
                    await first_of(turn, observer)
                    if not turn.done():
                        await observer
                await first_of(turn)
            receipt = await publish(report)
            if not waits:
                together.ended(timed_out)
            elif receipt is None or not receipt["claim_released"]:
                together.pass_on()
            return receipt
        finally:
            heartbeats.stop()

            async def finish() -> None:
                for pending in background:
                    if not pending.done():
                        pending.cancel()
                await asyncio.gather(*background, return_exceptions=True)
                if callback.left:
                    release_when_stopped(callbacks, callback, self.acknowledge_stop)
                    return
                try:
                    await callback.stop()
                except BaseException:
                    release_when_stopped(callbacks, callback, self.acknowledge_stop)
                    raise
                callbacks.discard(callback)
                await self.acknowledge_stop()

            joined = asyncio.create_task(finish())
            while not joined.done():
                # The original cancellation still propagates after finally.
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.shield(joined)
            joined.result()

    def _may_retry(self, report: Mapping[str, Any]) -> bool:
        return (report["outcome"] != "completed" and not report.get("non_retryable")
                and self.attempt.attempt_number < self.attempts)

    async def _ended_by_the_server(self) -> bool:
        """Whether the Server soon records by itself that the time was up. Then the workflow task stays here."""
        from .worker import _unanswered

        until = time.monotonic() + _STOP_TIMEOUT
        while time.monotonic() < until:
            try:
                async with self.lock:
                    reason = (await self.operation("control", {"renew_lease": True}, overdue=True)).get("reason")
            except Exception as error:
                if _unanswered(error):
                    reason = None
                elif isinstance(error, ServerError):
                    reason = error.reason()
                else:
                    raise
            if reason == "stale_activity_attempt":
                return True
            if reason not in {None, "local_activity_deadline_expired"}:
                return False  # Such as a cancellation. The report gets the same answer.
            await asyncio.sleep(0.2)
        return False

    async def _send_outcome(self, report: dict[str, Any]) -> dict[str, Any]:
        async with self.lock:
            return await self.operation("outcome", {"report": report}, overdue=self.attempt.overdue())

    async def _publish(self, report: dict[str, Any]) -> dict[str, Any] | None:
        while True:
            send = functools.partial(self._send_outcome, report)
            try:
                receipt = await self._until_answered(send)
            except (ExternalPayloadOversized, ServerError) as error:
                # Imported here because worker imports this module.
                from .worker import ACTIVITY_RESULT_TOO_LARGE, _activity_result_too_large_message

                reason = error.reason() if isinstance(error, ServerError) else None
                if reason == "local_activity_timeout_not_due":
                    await asyncio.sleep(0.1)  # The Server's clock decides.
                    continue
                if reason in {"stale_activity_attempt", "local_activity_outcome_mismatch"}:
                    return None
                if reason in _CANCELLED:
                    with contextlib.suppress(AttemptOverdue):
                        await self.control()  # This answer has all about the cancellation.
                    raise
                message = _activity_result_too_large_message(error)
                if message is None or report["outcome"] != "completed":
                    raise
                report = {"outcome": "failed", "message": message, "exception_type": ACTIVITY_RESULT_TOO_LARGE,
                          "non_retryable": True}
                continue
            self.attempt.validate_outcome(receipt)
            return receipt

    def holds(self, callbacks: set[LocalCallback]) -> bool:
        """Whether its function still runs although it had to stop."""
        return self.callback is not None and not self.callback.left and self.callback in callbacks

    async def acknowledge_stop(self) -> None:
        if self.stop_request is None or self.stop_acknowledged:
            return
        # A physical join, or the absence of any spawned callback, is proved
        # before this diagnostic receipt. It grants no execution authority.
        body = {"request_id": self.stop_request.request_id}
        receipt = await self._until_answered(
            lambda: self.operation("acknowledge-cancellation", body, overdue=True))
        _require(receipt.get("acknowledged") is True and type(receipt.get("duplicate")) is bool
                 and "reason" in receipt and receipt["reason"] is None,
                 "joined prepared callback stop was not acknowledged")
        _text(receipt.get("history_event_id"))
        self.stop_acknowledged = True
