"""Drive the shared worker lifecycle cells against one Native server.

Run under the interpreter of the installed SDK, next to the Native server's
loopback. Each worker process from ``fixture.py`` reaches the server through
its own recording proxy, which can hold a poll reply or a report, answer a
lease renewal with a transient failure, or stop forwarding polls. The harness
is the only clock: every timeline point is the harness's own monotonic time
when it observed the event (a proxy exchange, a worker's stdout line, a
history read, a status read or a process exit).

The receipt holds synthetic identities and runtime record fields only. It has
no credential, payload content or host path.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import re
import signal
import sys
import time
import uuid
from importlib import metadata
from pathlib import Path
from typing import Any

import httpx

from durable_workflow import Client

HERE = Path(__file__).resolve().parent
FIXTURE = HERE / "fixture.py"
SCHEMA = "durable-workflow.worker-lifecycle-receipts/v1"
WORKFLOW = "lifecycle.workflow"
CANCEL_WORKFLOW = "lifecycle.cancel-workflow"
SINGLE_ATTEMPT_WORKFLOW = "lifecycle.single-attempt-workflow"
DELIVERY_CAPABILITY = "activity_delivery_release_v1"
# Each budget is a default of the SDK (tests/test_worker_lifecycle_qualification.py
# checks them). The receipt names the commit that the wheel was built from.
SHUTDOWN_TIMEOUT_MS = 30_000  # Worker(shutdown_timeout=30.0)
BUDGET_MS = {
    # Worker._execute_activity_in_process.observe_ownership sleeps 1.0 s
    "observation_interval_ms": 1_000,
    # Client.activity_task_status bounds each observation at 5.0 s
    "observation_request_timeout_ms": 5_000,
    # SupervisedCallback.stop waits 5.0 s for the stopped callback
    "callback_cleanup_timeout_ms": 5_000,
}
TERMINAL = {"ActivityCompleted": "completed", "ActivityFailed": "failed", "ActivityCancelled": "cancelled"}
STEP_TIMEOUT = 45.0
_HOP = {"connection", "keep-alive", "transfer-encoding", "content-length", "content-encoding", "host",
        "accept-encoding", "upgrade", "proxy-connection", "te", "trailer"}


class LifecycleFailure(RuntimeError):
    """A lifecycle cell did not reach its expected observation."""


def now() -> float:
    return time.monotonic()


async def until(what: str, check: Any, timeout: float = STEP_TIMEOUT, interval: float = 0.02) -> Any:
    deadline = now() + timeout
    while True:
        value = check()
        if asyncio.iscoroutine(value):
            value = await value
        if value:
            return value
        if now() >= deadline:
            raise LifecycleFailure(f"timed out waiting for {what}")
        await asyncio.sleep(interval)


class Proxy:
    """A recording HTTP/1.1 proxy between one worker process and Native."""

    def __init__(self, upstream: str) -> None:
        self.upstream = upstream
        self.http = httpx.AsyncClient(base_url=upstream, timeout=None)
        self.server: asyncio.base_events.Server | None = None
        self.port = 0
        self.polls: list[float] = []
        self.claim: dict[str, Any] | None = None
        self.claim_at: float | None = None
        self.claimed = asyncio.Event()
        self.hold_claim = False
        self.release_claim = asyncio.Event()
        self.claim_released_at: float | None = None
        self.claim_reader_closed = asyncio.Event()
        self.gate = False
        self.faults: set[str] = set()
        self.injected: list[tuple[float, str]] = []
        self.hold_reports = False
        self.release_reports = asyncio.Event()
        self.reports: list[dict[str, Any]] = []
        self.cancellation_deliveries: list[tuple[float, dict[str, Any]]] = []
        self.report_held = asyncio.Event()
        self.hold_deregistration = False
        self.deregistered_at: float | None = None
        self.registration: dict[str, bool] | None = None
        self.releases: list[dict[str, Any]] = []
        self.connections: set[asyncio.Task[Any]] = set()

    async def start(self) -> str:
        self.server = await asyncio.start_server(self._connection, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]
        return f"http://127.0.0.1:{self.port}"

    async def close(self) -> None:
        if self.server is not None:
            self.server.close()
        for task in list(self.connections):
            task.cancel()
        await asyncio.gather(*self.connections, return_exceptions=True)
        await self.http.aclose()

    async def _connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        self.connections.add(task)
        try:
            while True:
                head = await reader.readuntil(b"\r\n\r\n")
                request = head.decode("latin-1").split("\r\n")
                method, target, _ = request[0].split(" ", 2)
                headers: list[tuple[str, str]] = []
                length = 0
                for line in request[1:]:
                    if not line:
                        continue
                    name, value = line.split(":", 1)
                    name, value = name.strip(), value.strip()
                    if name.lower() == "transfer-encoding":
                        raise LifecycleFailure("chunked worker requests are not expected")
                    if name.lower() == "content-length":
                        length = int(value)
                    headers.append((name, value))
                body = await reader.readexactly(length) if length else b""
                response = await self._exchange(reader, method, target, headers, body)
                if response is None:
                    return
                status, reply_headers, content = response
                lines = [f"HTTP/1.1 {status} {httpx.codes.get_reason_phrase(status) or 'Status'}"]
                lines += [f"{name}: {value}" for name, value in reply_headers if name.lower() not in _HOP]
                lines.append(f"content-length: {len(content)}")
                writer.write(("\r\n".join(lines) + "\r\n\r\n").encode("latin-1") + content)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError, asyncio.LimitOverrunError):
            pass
        finally:
            writer.close()
            self.connections.discard(task)

    async def _upstream(self, reader: asyncio.StreamReader, method: str, target: str,
                        headers: list[tuple[str, str]], body: bytes, *, detach: bool = False) -> httpx.Response | None:
        forwarded = [(name, value) for name, value in headers if name.lower() not in _HOP]
        request = asyncio.ensure_future(self.http.request(method, target, headers=forwarded, content=body))
        if detach:
            return await request
        # A worker that abandons its request closes the connection. Cancel the
        # upstream exchange too, so no reply reaches a request nobody reads.
        closed = asyncio.ensure_future(reader.read(1))
        done, _ = await asyncio.wait({request, closed}, return_when=asyncio.FIRST_COMPLETED)
        if request in done:
            closed.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await closed
            return request.result()
        request.cancel()
        with contextlib.suppress(BaseException):
            await request
        if closed.result() != b"":
            raise LifecycleFailure("pipelined worker requests are not expected")
        return None

    async def _exchange(self, reader: asyncio.StreamReader, method: str, target: str,
                        headers: list[tuple[str, str]], body: bytes) -> tuple[int, Any, bytes] | None:
        path = target.split("?", 1)[0]
        arrived = now()
        action = re.fullmatch(r".*/worker/activity-tasks/([^/]+)/([a-z-]+)", path)
        verb = action.group(2) if action else None
        poll = path.endswith("/worker/activity-tasks/poll")
        if poll:
            self.polls.append(arrived)
            if self.gate and self.claim is not None:
                # Never forwarded: this worker takes no further attempt.
                await reader.read(1)
                return None
        if verb in self.faults:
            self.injected.append((arrived, verb))
            payload = {"message": "injected transient outage", "reason": "backend_unavailable"}
            return 503, [("content-type", "application/json"), ("retry-after", "0")], json.dumps(payload).encode()
        report = None
        if verb in ("complete", "fail"):
            report = {"action": verb, "task_id": action.group(1), "received": arrived,
                      "body": json.loads(body or b"{}")}
            self.reports.append(report)
            if self.hold_reports:
                self.report_held.set()
                await self.release_reports.wait()
                report["forwarded"] = now()
        if path.endswith("/deregister") and self.hold_deregistration:
            # Removal follows the release of the held reply.
            await self.release_claim.wait()
        response = await self._upstream(reader, method, target, headers, body, detach=report is not None)
        if response is None:
            return None
        responded_at = now()
        content = response.content
        if report is not None:
            report["status"] = response.status_code
            report["responded"] = responded_at
            with contextlib.suppress(ValueError):
                report["receipt"] = response.json()
        if method == "POST" and path.endswith("/deliver-cancellation") and response.is_success:
            delivery = response.json()
            if isinstance(delivery, dict) and delivery.get("delivered") is True:
                self.cancellation_deliveries.append((responded_at, delivery))
        if path.endswith("/deregister") and response.is_success:
            self.deregistered_at = now()
        if method == "POST" and path.endswith("/worker/register") and response.is_success:
            offered = DELIVERY_CAPABILITY in (json.loads(body or b"{}").get("capabilities") or [])
            reply = response.json()
            descriptor = (reply.get("server_capabilities") or {}).get(DELIVERY_CAPABILITY) or {}
            self.registration = {"offered": offered, "accepted": (
                descriptor.get("supported") is True and descriptor.get("version") == 1
                and DELIVERY_CAPABILITY in (reply.get("capabilities") or [DELIVERY_CAPABILITY])
                and isinstance(reply.get("registration_token"), str))}
        if verb == "release":
            with contextlib.suppress(ValueError):
                self.releases.append({"at": responded_at, "status": response.status_code, "body": response.json()})
        if poll and response.is_success:
            task = (response.json() or {}).get("task")
            if isinstance(task, dict) and self.claim is None:
                self.claim, self.claim_at = task, now()
                self.claimed.set()
                if self.hold_claim:
                    watch = asyncio.ensure_future(reader.read(1))
                    watch.add_done_callback(lambda _: self.claim_reader_closed.set())
                    await self.release_claim.wait()
                    self.claim_released_at = now()
                    watch.cancel()
                    with contextlib.suppress(BaseException):
                        await watch
        return response.status_code, list(response.headers.items()), content


class WorkerProcess:
    """One fixture process; its stdout lines are timestamped as they arrive."""

    def __init__(self, label: str) -> None:
        self.label = label
        self.process: asyncio.subprocess.Process | None = None
        self.lines: list[tuple[float, dict[str, Any]]] = []
        self.reader: asyncio.Task[None] | None = None
        self.exit: tuple[float, int] | None = None

    async def start(self, logs: Path, role: str, endpoint: str, token_file: str, queue: str, worker_id: str,
                    mode: str, control: Path) -> None:
        env = {key: value for key, value in os.environ.items() if not key.startswith("DURABLE_WORKFLOW_")}
        env.update({"LIFECYCLE_CONTROL": str(control),
                    "PYTHONUNBUFFERED": "1"})
        stderr = (logs / f"{worker_id}.log").open("wb")
        self.process = await asyncio.create_subprocess_exec(
            sys.executable, "-I", str(FIXTURE), role, "--endpoint", endpoint, "--token-file", token_file,
            "--queue", queue, "--worker-id", worker_id, "--mode", mode,
            stdout=asyncio.subprocess.PIPE, stderr=stderr, env=env,
        )
        stderr.close()
        self.reader = asyncio.create_task(self._read())
        await self.stage("ready", timeout=60)

    async def _read(self) -> None:
        assert self.process is not None and self.process.stdout is not None
        while line := await self.process.stdout.readline():
            with contextlib.suppress(ValueError):
                self.lines.append((now(), json.loads(line)))
        code = await self.process.wait()
        self.exit = (now(), code)

    def stages(self, name: str) -> list[tuple[float, dict[str, Any]]]:
        return [(at, line) for at, line in self.lines if line.get("stage") == name]

    async def stage(self, name: str, timeout: float = STEP_TIMEOUT) -> tuple[float, dict[str, Any]]:
        def seen() -> Any:
            if self.exit is not None and not self.stages(name):
                raise LifecycleFailure(f"{self.label} exited with {self.exit[1]} before {name}")
            return self.stages(name)[0] if self.stages(name) else None
        return await until(f"{self.label} {name}", seen, timeout)

    def signal(self, signum: int) -> float:
        assert self.process is not None
        sent = now()
        self.process.send_signal(signum)
        return sent

    async def wait_exit(self, timeout: float = STEP_TIMEOUT) -> tuple[float, int]:
        await until(f"{self.label} exit", lambda: self.exit, timeout, interval=0.005)
        assert self.exit is not None
        return self.exit

    async def stop(self) -> None:
        """SIGTERM the worker and require a successful drain."""
        if self.process is None:
            return
        if self.exit is None:
            with contextlib.suppress(ProcessLookupError):
                self.process.send_signal(signal.SIGTERM)
            try:
                await self.wait_exit(SHUTDOWN_TIMEOUT_MS / 1000 + 10)
            except LifecycleFailure:
                with contextlib.suppress(ProcessLookupError):
                    self.process.kill()
                await self.wait_exit(10)
        assert self.exit is not None
        if self.exit[1] != 0:
            raise LifecycleFailure(f"{self.label} exited with {self.exit[1]}")


class Lifecycle:
    def __init__(self, args: argparse.Namespace, client: Client) -> None:
        self.args = args
        self.client = client
        self.logs = Path(args.out) / "logs"
        self.logs.mkdir(parents=True, exist_ok=True)
        self.control_root = Path(args.out) / "control"
        self.cleanup: list[Any] = []

    async def __aenter__(self) -> Lifecycle:
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.release_all()

    async def release_all(self) -> None:
        for item in reversed(self.cleanup):
            with contextlib.suppress(Exception):
                if isinstance(item, WorkerProcess):
                    await item.stop()
                else:
                    await item.close()
        self.cleanup.clear()

    async def proxy(self) -> Proxy:
        proxy = Proxy(self.args.endpoint)
        await proxy.start()
        self.cleanup.append(proxy)
        return proxy

    async def worker(self, role: str, queue: str, suffix: str, mode: str = "complete",
                     proxy: Proxy | None = None) -> WorkerProcess:
        control = self.control_root / queue
        control.mkdir(parents=True, exist_ok=True)
        endpoint = f"http://127.0.0.1:{proxy.port}" if proxy is not None else self.args.endpoint
        process = WorkerProcess(f"{queue}-{suffix}")
        self.cleanup.append(process)
        await process.start(self.logs, role, endpoint, self.args.token_file, queue, f"{queue}-{suffix}", mode,
                            control)
        return process

    def release(self, queue: str, name: str = "finish") -> None:
        (self.control_root / queue / name).touch()

    async def events(self, workflow_id: str, run_id: str) -> list[dict[str, Any]]:
        return [event async for event in self.client.iter_history(workflow_id, run_id)]

    async def first_event(self, run: dict[str, str], kind: str, predicate: Any = None,
                          timeout: float = STEP_TIMEOUT) -> tuple[float, dict[str, Any]]:
        async def check() -> Any:
            for event in await self.events(run["workflow_id"], run["run_id"]):
                if event["event_type"] == kind and (predicate is None or predicate(event["payload"])):
                    return now(), event["payload"]
            return None
        return await until(f"{kind} in history", check, timeout)

    async def start(self, queue: str, workflow_type: str = WORKFLOW, workflow_id: str | None = None) -> dict[str, str]:
        workflow_id = workflow_id or queue
        handle = await self.client.start_workflow(workflow_type=workflow_type, workflow_id=workflow_id,
                                                  task_queue=queue, input=[])
        assert handle.run_id is not None
        return {"workflow_id": workflow_id, "run_id": handle.run_id}

    async def settled(self, run: dict[str, str]) -> list[dict[str, Any]]:
        closed = ("WorkflowCompleted", "WorkflowFailed", "WorkflowCancelled")
        async def check() -> Any:
            events = await self.events(run["workflow_id"], run["run_id"])
            return events if any(event["event_type"] in closed for event in events) else None
        return await until("a closed workflow run", check)


def attempt(started: dict[str, Any], callbacks: int) -> dict[str, Any]:
    return {"id": started["attempt_id"], "owner": started["owner"], "number": started["number"],
            "callbacks": callbacks}


def callbacks(process: WorkerProcess, attempt_id: str) -> int:
    return sum(1 for _, line in process.stages("callback_started") if line["attempt_id"] == attempt_id)


def started_attempts(events: list[dict[str, Any]], activity_id: str) -> dict[str, dict[str, Any]]:
    """Each attempt's fence, from its ActivityStarted record."""
    attempts = {}
    for event in events:
        payload = event["payload"]
        if event["event_type"] == "ActivityStarted" and payload["activity_execution_id"] == activity_id:
            attempts[payload["activity_attempt_id"]] = {
                "id": payload["activity_attempt_id"], "owner": payload["task"]["lease_owner"],
                "number": payload["attempt_number"],
            }
    return attempts


def outcomes(run: dict[str, str], events: list[dict[str, Any]], activity_id: str) -> list[dict[str, Any]]:
    """Durable terminal outcomes: a failure that the runtime retried is not terminal."""
    retried = {event["payload"]["activity_attempt_id"] for event in events
               if event["event_type"] == "ActivityRetryScheduled"}
    found = []
    for event in events:
        kind = TERMINAL.get(event["event_type"])
        payload = event["payload"]
        if kind is None or payload.get("activity_execution_id") != activity_id:
            continue
        attempt_id = payload.get("activity_attempt_id") or (payload.get("activity") or {}).get("attempt_id")
        if kind == "failed" and attempt_id in retried:
            continue
        outcome = {"run_id": run["run_id"], "activity_id": activity_id, "attempt_id": attempt_id, "kind": kind}
        if kind == "failed":
            outcome["exception_type"] = payload["exception_type"]
            outcome["non_retryable"] = payload["non_retryable"]
        found.append(outcome)
    return found


def count(events: list[dict[str, Any]], kind: str, activity_id: str) -> int:
    return sum(1 for event in events if event["event_type"] == kind
               and event["payload"].get("activity_execution_id") == activity_id)


def timeline(origin: float, **points: float | None) -> dict[str, int]:
    missing = [name for name, value in points.items() if value is None]
    if missing:
        raise LifecycleFailure(f"timeline is missing {missing}")
    return {name: int((value - origin) * 1000) for name, value in points.items() if value is not None}


def retry_record(payload: dict[str, Any]) -> dict[str, Any]:
    reason = payload.get("failure_reason") or payload.get("exception_type")
    return {"attempt_id": payload["activity_attempt_id"], "activity_id": payload["activity_execution_id"],
            "reason": reason}


def lease_expiry_observed_at(claim: dict[str, Any], closed_at: float, reason: str | None,
                             retry_at: float, retry: dict[str, Any]) -> float:
    if reason not in ("lease_expired", "attempt_closed"):
        raise LifecycleFailure(f"original fence reported unexpected closure reason {reason!r}")
    expected = {"attempt_id": claim["activity_attempt_id"], "activity_id": claim["activity_execution_id"],
                "reason": "lease_expired"}
    if retry_record(retry) != expected:
        raise LifecycleFailure("history did not record lease_expired for the original attempt")
    # If Native already closed the attempt at the first status read, the retry
    # event is the first observation that establishes expiry as the cause.
    return closed_at if reason == "lease_expired" else retry_at


async def sigterm_drain(life: Lifecycle) -> dict[str, Any]:
    queue = f"lifecycle-drain-{uuid.uuid4().hex[:8]}"
    await life.worker("driver", queue, "driver")
    proxy = await life.proxy()
    original = await life.worker("activity", queue, "original", "drain", proxy)
    origin = now()
    run = await life.start(queue)
    started_at, started = await original.stage("callback_started")
    # The worker keeps one long poll open for its other slots.
    await until("a poll in flight during the callback", lambda: [at for at in proxy.polls if at > started_at])
    sigterm = original.signal(signal.SIGTERM)
    drain_at, _ = await original.stage("drain_started")
    await asyncio.sleep(0.5)
    life.release(queue)
    recorded_at, _ = await life.first_event(run, "ActivityCompleted")
    exit_at, status = await original.wait_exit(SHUTDOWN_TIMEOUT_MS / 1000 + 5)
    events = await life.settled(run)
    activity_id = next(event["payload"]["activity_execution_id"] for event in events
                       if event["event_type"] == "ActivityScheduled")
    return {
        "run_id": run["run_id"], "activity_id": activity_id,
        "original_attempt": attempt(started, callbacks(original, started["attempt_id"])),
        "terminal_outcomes": outcomes(run, events, activity_id),
        "exit_status": status,
        "new_polls_after_drain_starts": sum(1 for at in proxy.polls if at >= sigterm),
        "timeline_ms": timeline(origin, callback_started=started_at, sigterm=sigterm, drain_started=drain_at,
                                outcome_recorded=recorded_at, exit=exit_at),
    }


async def replace(life: Lifecycle, queue: str, run: dict[str, str], mode: str = "complete",
                  ) -> tuple[WorkerProcess, list[dict[str, Any]]]:
    replacement = await life.worker("activity", queue, "replacement", mode, await life.proxy())
    await replacement.stage("callback_started")
    if mode == "hold":
        return replacement, []
    await life.first_event(run, "ActivityCompleted")
    await replacement.stop()
    return replacement, await life.settled(run)


def recovery(run: dict[str, str], events: list[dict[str, Any]], original: WorkerProcess,
             replacement: WorkerProcess, claim: dict[str, Any], retry: dict[str, Any]) -> dict[str, Any]:
    activity_id = claim["activity_execution_id"]
    attempts = started_attempts(events, activity_id)
    first = attempts[claim["activity_attempt_id"]]
    others = [value for key, value in attempts.items() if key != first["id"]]
    if len(others) != 1:
        raise LifecycleFailure(f"expected one replacement attempt, found {len(others)}")
    second = others[0]
    return {
        "run_id": run["run_id"], "activity_id": activity_id,
        "original_attempt": {**first, "callbacks": callbacks(original, first["id"])},
        "replacement_attempt": {**second, "callbacks": callbacks(replacement, second["id"])},
        "retry": retry_record(retry),
        "terminal_outcomes": outcomes(run, events, activity_id),
    }


async def shutdown_deregistration(life: Lifecycle) -> dict[str, Any]:
    queue = f"lifecycle-dereg-{uuid.uuid4().hex[:8]}"
    await life.worker("driver", queue, "driver")
    proxy = await life.proxy()
    proxy.hold_claim = proxy.hold_deregistration = True
    original = await life.worker("activity", queue, "original", "hold", proxy)
    origin = now()
    run = await life.start(queue)
    await until("the held claim", proxy.claimed.is_set)
    sigterm = original.signal(signal.SIGTERM)
    await original.stage("drain_started")
    # Drain abandons the open poll; release its reply once nobody reads it.
    with contextlib.suppress(LifecycleFailure):
        await until("the abandoned poll", proxy.claim_reader_closed.is_set, timeout=1.0)
    proxy.release_claim.set()
    await until("the released reply", lambda: proxy.claim_released_at)
    await until("deregistration", lambda: proxy.deregistered_at)
    _, status = await original.wait_exit()
    if status != 0:
        raise LifecycleFailure(f"original worker exited with {status}")
    retry_at, retry = await life.first_event(run, "ActivityRetryScheduled")
    replacement, events = await replace(life, queue, run)
    assert proxy.claim is not None
    receipt = recovery(run, events, original, replacement, proxy.claim, retry)
    receipt["timeline_ms"] = timeline(origin, claim=proxy.claim_at, sigterm=sigterm,
                                      reply_released=proxy.claim_released_at, deregistered=proxy.deregistered_at,
                                      retry=retry_at)
    return receipt


async def shutdown_expiry(life: Lifecycle) -> dict[str, Any]:
    queue = f"lifecycle-expiry-{uuid.uuid4().hex[:8]}"
    await life.worker("driver", queue, "driver")
    proxy = await life.proxy()
    proxy.hold_claim = True
    original = await life.worker("activity", queue, "original", "hold", proxy)
    origin = now()
    run = await life.start(queue)
    await until("the held claim", proxy.claimed.is_set)
    claim = proxy.claim
    assert claim is not None
    original.signal(signal.SIGKILL)
    stopped_at, _ = await original.wait_exit()
    await proxy.close()
    fence = {"task_id": claim["task_id"], "activity_attempt_id": claim["activity_attempt_id"],
             "lease_owner": claim["lease_owner"]}

    async def closed_fence() -> tuple[float, str | None] | None:
        status = await life.client.activity_task_status(**fence)
        if status.get("can_continue") is False:
            return now(), status.get("reason")
        return None

    closed_at, reason = await until("the original activity fence to close", closed_fence, interval=0.05)
    retry_at, retry = await life.first_event(run, "ActivityRetryScheduled")
    expired_at = lease_expiry_observed_at(claim, closed_at, reason, retry_at, retry)
    print(f"shutdown_expiry: original fence {reason}, durable retry lease_expired", flush=True)
    replacement, events = await replace(life, queue, run)
    receipt = recovery(run, events, original, replacement, claim, retry)
    receipt["timeline_ms"] = timeline(origin, claim=proxy.claim_at, process_stopped=stopped_at,
                                      lease_expired=expired_at, retry=retry_at)
    return receipt


async def fenced_worker_release(life: Lifecycle) -> dict[str, Any]:
    queue = f"lifecycle-release-{uuid.uuid4().hex[:8]}"
    await life.worker("driver", queue, "driver")
    proxy = await life.proxy()
    proxy.gate = True
    original = await life.worker("activity", queue, "original", "release", proxy)
    run = await life.start(queue)
    await original.stage("callback_started")
    # Renewal keeps failing transiently until only the release reserve is left.
    proxy.faults = {"renew-lease", "heartbeat"}
    released = await until("the worker_lost release", lambda: [
        report for report in proxy.reports if report["action"] == "fail" and "status" in report], timeout=60)
    report = released[0]
    if report["body"].get("failure", {}).get("type") != "worker_lost":
        raise LifecycleFailure("the release was not a worker_lost failure")
    _, retry = await life.first_event(run, "ActivityRetryScheduled")
    await original.stop()
    replacement, events = await replace(life, queue, run)
    assert proxy.claim is not None
    receipt = recovery(run, events, original, replacement, proxy.claim, retry)
    # The accepted report is the runtime's retry of the original attempt as worker_lost.
    receipt["retry"]["recorded"] = 200 <= report["status"] < 300 and any(
        event["event_type"] == "ActivityRetryScheduled"
        and event["payload"]["activity_attempt_id"] == report["body"]["activity_attempt_id"]
        and event["payload"].get("exception_type") == "worker_lost" for event in events)
    return receipt


def stale_attempt_refused(report: dict[str, Any], claim: dict[str, Any]) -> bool:
    receipt = report.get("receipt")
    attempt_id = claim["activity_attempt_id"]
    return (
        report.get("status") == 409 and report.get("task_id") == claim["task_id"]
        and report["body"].get("activity_attempt_id") == attempt_id
        and report["body"].get("lease_owner") == claim["lease_owner"]
        and isinstance(receipt, dict) and receipt.get("reason") == "stale_attempt"
        and receipt.get("recorded") is False and receipt.get("task_id") == claim["task_id"]
        and receipt.get("activity_attempt_id") == attempt_id
    )


async def stale_report(life: Lifecycle) -> dict[str, Any]:
    queue = f"lifecycle-stale-{uuid.uuid4().hex[:8]}"
    await life.worker("driver", queue, "driver")
    proxy = await life.proxy()
    proxy.gate = proxy.hold_reports = True
    original = await life.worker("activity", queue, "original", "complete", proxy)
    run = await life.start(queue)
    await until("the held original report", proxy.report_held.is_set)
    # The original lease lapses while its completion is still in transit: the
    # worker cannot renew it, and its own worker_lost release is held too.
    proxy.faults = {"renew-lease", "heartbeat"}
    _, retry = await life.first_event(run, "ActivityRetryScheduled")
    replacement = await life.worker("activity", queue, "replacement", "hold", await life.proxy())
    await replacement.stage("callback_started")
    proxy.release_reports.set()
    await until("the stale report reply", lambda: all("status" in report for report in proxy.reports))
    life.release(queue)
    await life.first_event(run, "ActivityCompleted")
    await replacement.stop()
    await original.stop()
    events = await life.settled(run)
    assert proxy.claim is not None
    receipt = recovery(run, events, original, replacement, proxy.claim, retry)
    original_id = proxy.claim["activity_attempt_id"]
    stale = [report for report in proxy.reports if report["body"].get("activity_attempt_id") == original_id]
    if not any(report["action"] == "complete" for report in stale):
        raise LifecycleFailure("no original completion reached the proxy")
    if not all(stale_attempt_refused(report, proxy.claim) for report in stale):
        raise LifecycleFailure("Native did not return the expected stale_attempt refusal for the original fence")
    if any(
        TERMINAL.get(event["event_type"]) and event["payload"].get("activity_attempt_id") == original_id
        for event in events
    ):
        raise LifecycleFailure("the original attempt recorded a terminal outcome")
    receipt["stale_report"] = {"attempt_id": original_id, "recorded": False}
    receipt["stale_report_statuses"] = sorted({report["status"] for report in stale})
    receipt["stale_report_reasons"] = sorted({report["receipt"]["reason"] for report in stale})
    return receipt


async def terminal_report(life: Lifecycle) -> dict[str, Any]:
    queue = f"lifecycle-terminal-{uuid.uuid4().hex[:8]}"
    await life.worker("driver", queue, "driver")
    proxy = await life.proxy()
    proxy.hold_reports = True
    original = await life.worker("activity", queue, "original", "failure", proxy)
    origin = now()
    run = await life.start(queue)
    started_at, started = await original.stage("callback_started")
    selected_at, _ = await original.stage("outcome_selected")
    await until("the held failure report", proxy.report_held.is_set)
    sigterm = original.signal(signal.SIGTERM)
    await original.stage("drain_started")
    proxy.release_reports.set()
    released_at = await until("the forwarded report", lambda: proxy.reports[0].get("forwarded"))
    recorded_at, _ = await life.first_event(run, "ActivityFailed")
    _, status = await original.wait_exit()
    if status != 0:
        raise LifecycleFailure(f"worker exited with {status}")
    events = await life.settled(run)
    scheduled = next(event["payload"] for event in events if event["event_type"] == "ActivityScheduled")
    activity_id = scheduled["activity_execution_id"]
    policy = scheduled["activity"]["retry_policy"]
    cancellations = count(events, "ActivityCancelled", activity_id)
    if cancellations:
        raise LifecycleFailure("the terminal failure was replaced by a cancellation")
    return {
        "run_id": run["run_id"], "activity_id": activity_id,
        "original_attempt": attempt(started, callbacks(original, started["attempt_id"])),
        "terminal_outcomes": outcomes(run, events, activity_id),
        "retry_policy": {key: policy[key] for key in ("max_attempts", "non_retryable_error_types")},
        "scheduled_retries": count(events, "ActivityRetryScheduled", activity_id),
        "durable_cancellations": cancellations,
        "report_status": proxy.reports[0]["status"],
        "timeline_ms": timeline(origin, outcome_selected=selected_at, sigterm=sigterm,
                                report_released=released_at, outcome_recorded=recorded_at),
    }


def process_gone(pid: int) -> bool:
    try:
        state = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
    except (FileNotFoundError, ProcessLookupError, IndexError):
        return True
    return state in ("Z", "X")


async def cancellation_latency(life: Lifecycle) -> dict[str, Any]:
    queue = f"lifecycle-cancel-{uuid.uuid4().hex[:8]}"
    driver = await life.proxy()
    await life.worker("driver", queue, "driver", proxy=driver)
    original = await life.worker("activity", queue, "original", "cancel", await life.proxy())
    budget = dict(BUDGET_MS)  # declared before the run
    origin = now()
    run = await life.start(queue, CANCEL_WORKFLOW)
    started_at, started = await original.stage("callback_started")
    async def watch() -> float:
        while not process_gone(started["pid"]):
            await asyncio.sleep(0.002)
        return now()

    watcher = asyncio.create_task(watch())
    handle = life.client.get_workflow_handle(run["workflow_id"], run_id=run["run_id"])
    try:
        cancel = getattr(handle, "request_cancellation", None) or handle.cancel  # the name up to 2.63
        request = await cancel(cleanup_timeout_seconds=60)
        accepted_at = now()
        request_id = request["cancellation_request"]["request_id"]
        delivered_at, delivery = await until("the driver's canonical cancellation reply", lambda: next((
            (at, reply) for at, reply in driver.cancellation_deliveries
            if reply.get("workflow_run_id") == run["run_id"] and reply.get("request_id") == request_id
            and reply.get("call_kind") == "activity" and reply.get("sequence") == 1
        ), None))
        fence = {"task_id": started["task_id"], "activity_attempt_id": started["attempt_id"],
                 "lease_owner": started["owner"]}
        reply = await life.client.activity_task_status(**fence)
        if any(reply.get(field) != value for field, value in fence.items()):
            raise LifecycleFailure("canonical cancellation status changed the original activity fence")
        observation = {key: reply.get(key) for key in ("cancel_requested", "can_continue")}
        stopped_at = await asyncio.wait_for(watcher, STEP_TIMEOUT)
    finally:
        watcher.cancel()
        await asyncio.gather(watcher, return_exceptions=True)
    events = await life.settled(run)
    await original.stop()
    if not any(
        event["event_type"] == "CooperativeCancellationDelivered"
        and event["payload"].get("workflow_command_id") == request_id
        and event["payload"].get("sequence") == delivery["sequence"]
        and event["payload"].get("task", {}).get("id") == delivery["task_id"]
        for event in events
    ):
        raise LifecycleFailure("history did not confirm the driver's observed cancellation reply")
    activity_id = next(event["payload"]["activity_execution_id"] for event in events
                       if event["event_type"] == "ActivityScheduled")
    return {
        "run_id": run["run_id"], "activity_id": activity_id,
        "original_attempt": attempt(started, callbacks(original, started["attempt_id"])),
        "terminal_outcomes": outcomes(run, events, activity_id),
        "observation": observation,
        "budget_ms": budget,
        "timeline_ms": timeline(origin, callback_started=started_at, request_accepted=accepted_at,
                                canonical_delivery=delivered_at, callback_stopped=stopped_at),
    }


def provisional_claim(proxy: Proxy) -> dict[str, Any]:
    claim = proxy.claim
    if claim is None or claim.get("admission_required") is not True:
        raise LifecycleFailure("the worker did not negotiate provisional delivery")
    return claim


def provisional_receipt(run: dict[str, str], events: list[dict[str, Any]], claim: dict[str, Any],
                        original: WorkerProcess, replacement: WorkerProcess) -> dict[str, Any]:
    """The replacement's single start on the same run, with no retry of the reservation."""
    activity_id = claim["activity_execution_id"]
    attempts = started_attempts(events, activity_id)
    if claim["activity_attempt_id"] in attempts:
        raise LifecycleFailure("the reserved delivery recorded a start")
    if len(attempts) != 1:
        raise LifecycleFailure(f"expected one started attempt, found {len(attempts)}")
    (second,) = attempts.values()
    scheduled = next(event["payload"] for event in events if event["event_type"] == "ActivityScheduled")
    original_attempt = {"id": claim["activity_attempt_id"], "owner": claim["lease_owner"],
                        "number": claim["attempt_number"]}
    return {
        "run_id": run["run_id"], "activity_id": activity_id,
        "original_attempt": {**original_attempt, "callbacks": callbacks(original, original_attempt["id"])},
        "replacement_attempt": {**second, "callbacks": callbacks(replacement, second["id"])},
        "terminal_outcomes": outcomes(run, events, activity_id),
        "max_attempts": scheduled["activity"]["retry_policy"]["max_attempts"],
        "activity_starts": count(events, "ActivityStarted", activity_id),
        "scheduled_retries": count(events, "ActivityRetryScheduled", activity_id),
    }


async def complete_replacement(life: Lifecycle, queue: str, run: dict[str, str],
                               ) -> tuple[WorkerProcess, float, list[dict[str, Any]]]:
    replacement = await life.worker("activity", queue, "replacement", "complete", await life.proxy())
    await replacement.stage("callback_started")
    recorded_at, _ = await life.first_event(run, "ActivityCompleted")
    await replacement.stop()
    return replacement, recorded_at, await life.settled(run)


async def shutdown_provisional_delivery(life: Lifecycle) -> dict[str, Any]:
    queue = f"lifecycle-provisional-{uuid.uuid4().hex[:8]}"
    await life.worker("driver", queue, "driver")
    proxy = await life.proxy()
    original = await life.worker("activity", queue, "original", "drain", proxy)
    # A stopping worker keeps its polls open only while it still runs something.
    busy = await life.start(queue, workflow_id=f"{queue}-busy")
    _, running = await original.stage("callback_started")
    proxy.claim = None
    proxy.claimed.clear()
    proxy.hold_claim = True
    origin = now()
    run = await life.start(queue, SINGLE_ATTEMPT_WORKFLOW)
    await until("the held reservation", proxy.claimed.is_set)
    claim = provisional_claim(proxy)
    sigterm = original.signal(signal.SIGTERM)
    drain_at, _ = await original.stage("drain_started")
    # The draining worker reads the held reply on its still-open poll.
    await asyncio.sleep(0.1)
    released_at = now()
    proxy.release_claim.set()
    release = await until("the release acknowledgement", lambda: proxy.releases[0] if proxy.releases else None)
    if release["status"] != 200:
        raise LifecycleFailure(f"Native refused the provisional release with status {release['status']}")
    life.release(queue)
    exit_at, status = await original.wait_exit(SHUTDOWN_TIMEOUT_MS / 1000 + 5)
    replacement_started = now()
    replacement, recorded_at, events = await complete_replacement(life, queue, run)
    receipt = provisional_receipt(run, events, claim, original, replacement)
    body = release["body"]
    receipt["release"] = {"attempt_id": body.get("activity_attempt_id"), "owner": body.get("lease_owner"),
                          "outcome": body.get("outcome")}
    receipt["exit_status"] = status
    receipt["timeline_ms"] = timeline(origin, claim=proxy.claim_at, sigterm=sigterm, drain_started=drain_at,
                                      reply_released=released_at, release_acknowledged=release["at"],
                                      exit=exit_at, replacement_started=replacement_started,
                                      outcome_recorded=recorded_at)
    finished = [event["payload"]["activity_attempt_id"] for event in await life.settled(busy)
                if event["event_type"] == "ActivityCompleted"]
    if finished != [running["attempt_id"]]:
        raise LifecycleFailure("the stopping worker didn't finish the activity that it ran")
    return receipt


async def shutdown_provisional_idle(life: Lifecycle) -> None:
    """An idle worker signs off at once, and the delivery on its way to it starts once, on another worker."""
    queue = f"lifecycle-provisional-idle-{uuid.uuid4().hex[:8]}"
    await life.worker("driver", queue, "driver")
    proxy = await life.proxy()
    proxy.hold_claim = True
    original = await life.worker("activity", queue, "original", "hold", proxy)
    run = await life.start(queue, SINGLE_ATTEMPT_WORKFLOW)
    await until("the held reservation", proxy.claimed.is_set)
    claim = provisional_claim(proxy)
    replacement = await life.worker("activity", queue, "replacement", "complete")
    original.signal(signal.SIGTERM)
    _, status = await original.wait_exit(SHUTDOWN_TIMEOUT_MS / 1000 + 5)
    if status != 0 or proxy.deregistered_at is None:
        raise LifecycleFailure(f"the idle worker exited with {status}, signed off: {proxy.deregistered_at is not None}")
    recorded_at, _ = await life.first_event(run, "ActivityCompleted")
    if recorded_at - proxy.deregistered_at > 2:
        raise LifecycleFailure(f"the activity ended {recorded_at - proxy.deregistered_at:.1f} s after the sign-off")
    receipt = provisional_receipt(run, await life.settled(run), claim, original, replacement)
    if (proxy.releases or receipt["original_attempt"]["callbacks"] or receipt["scheduled_retries"]
            or receipt["replacement_attempt"]["number"] != 1 or receipt["replacement_attempt"]["callbacks"] != 1):
        raise LifecycleFailure(f"the delivery didn't start once, on the second worker: {receipt}")
    await replacement.stop()


async def shutdown_provisional_expiry(life: Lifecycle) -> dict[str, Any]:
    queue = f"lifecycle-provisional-expiry-{uuid.uuid4().hex[:8]}"
    await life.worker("driver", queue, "driver")
    proxy = await life.proxy()
    proxy.hold_claim = True
    original = await life.worker("activity", queue, "original", "hold", proxy)
    origin = now()
    run = await life.start(queue, SINGLE_ATTEMPT_WORKFLOW)
    await until("the held reservation", proxy.claimed.is_set)
    claim = provisional_claim(proxy)
    # The held reply never reaches the worker: it neither admits nor releases.
    original.signal(signal.SIGKILL)
    stopped_at, _ = await original.wait_exit()
    await proxy.close()
    if proxy.releases:
        raise LifecycleFailure("the killed worker released its delivery")
    replacement_started = now()
    # Native returns the reservation to the queue when its lease expires.
    replacement, recorded_at, events = await complete_replacement(life, queue, run)
    receipt = provisional_receipt(run, events, claim, original, replacement)
    receipt["timeline_ms"] = timeline(origin, claim=proxy.claim_at, process_stopped=stopped_at,
                                      replacement_started=replacement_started, outcome_recorded=recorded_at)
    return receipt


async def negotiates_delivery_admission(life: Lifecycle) -> bool:
    """Whether an activity worker and the runtime agree on provisional delivery."""
    proxy = await life.proxy()
    await life.worker("activity", f"lifecycle-negotiation-{uuid.uuid4().hex[:8]}", "probe", "hold", proxy)
    registration = await until("the probe registration", lambda: proxy.registration)
    return registration["offered"] and registration["accepted"]


CASES = {
    "sigterm_drain": sigterm_drain,
    "shutdown_deregistration": shutdown_deregistration,
    "shutdown_expiry": shutdown_expiry,
    "fenced_worker_release": fenced_worker_release,
    "stale_report": stale_report,
    "terminal_report": terminal_report,
    "cancellation_latency": cancellation_latency,
}
PROVISIONAL_CASES = {
    "shutdown_provisional_delivery": shutdown_provisional_delivery,
    "shutdown_provisional_expiry": shutdown_provisional_expiry,
}
# A worker that negotiates delivery admission never starts an attempt for a
# held delivery, so the shared contract replaces the two v1 delivery cells.
V1_DELIVERY_CASES = ("shutdown_deregistration", "shutdown_expiry")
PROVISIONAL_MATRIX = ("sigterm_drain", "shutdown_provisional_delivery", "shutdown_provisional_expiry",
                      "fenced_worker_release", "stale_report", "terminal_report", "cancellation_latency")


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--token-file", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--identity", required=True, help="JSON file with sdk, runtime and source entries")
    parser.add_argument("--case", action="append", choices=sorted({*CASES, *PROVISIONAL_CASES}))
    args = parser.parse_args()
    if not re.fullmatch(r"http://127\.0\.0\.1:[0-9]+", args.endpoint):
        raise SystemExit("the runtime must be reached on loopback")
    identity = json.loads(Path(args.identity).read_text())
    installed = metadata.version("durable-workflow")
    if installed != identity["sdk"]["version"].partition("+")[0] or not metadata.distribution("durable-workflow").files:
        raise SystemExit(f"installed durable-workflow {installed} is not the artifact under qualification")
    token = Path(args.token_file).read_text()
    receipt: dict[str, Any] = {"schema": SCHEMA, **identity, "cases": {}}
    receipt["run"]["budgets"] = {
        "source": {"repository": "durable-workflow/sdk-python", "revision": identity["run"]["sdk_source"]},
        "values_ms": {"shutdown_timeout_ms": SHUTDOWN_TIMEOUT_MS, **BUDGET_MS},
    }
    deadline = now() + 90
    async with httpx.AsyncClient(base_url=args.endpoint, timeout=2) as probe:
        while True:
            with contextlib.suppress(httpx.HTTPError):
                if (await probe.get("/api/ready")).is_success:
                    break
            if now() >= deadline:
                raise SystemExit("disposable Native failed to become ready")
            await asyncio.sleep(0.25)
    async with Client(args.endpoint, token=token, namespace="default") as client:
        info = await client.get_cluster_info()
        if info.get("version") != identity["runtime"]["version"]:
            raise SystemExit(f"runtime reports {info.get('version')!r}")
        async with Lifecycle(args, client) as life:
            provisional = await negotiates_delivery_admission(life)
        print(f"Activity delivery admission negotiated: {provisional}", flush=True)
        receipt["run"]["activity_delivery_admission"] = provisional
        selected = args.case or list(PROVISIONAL_MATRIX if provisional else CASES)
        mismatched = set(selected) & set(V1_DELIVERY_CASES if provisional else PROVISIONAL_CASES)
        if mismatched:
            raise SystemExit(f"{', '.join(sorted(mismatched))} cannot run: the worker "
                             + ("negotiates" if provisional else "does not negotiate")
                             + " activity delivery admission")
        cells = {**CASES, **PROVISIONAL_CASES}
        for name in selected:
            async with Lifecycle(args, client) as life:
                started = now()
                receipt["cases"][name] = await cells[name](life)
                print(f"{name}: observed in {now() - started:.1f} s", flush=True)
        if provisional and not args.case:
            # The shared contract has no cell for it, so it isn't in the receipt.
            async with Lifecycle(args, client) as life:
                await shutdown_provisional_idle(life)
                print("shutdown_provisional_idle: observed", flush=True)
    Path(args.out, "worker-lifecycle-receipt.json").write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
