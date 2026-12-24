"""SIGTERM and Ctrl+C on a plain ``await worker.run()``."""
from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import textwrap
import time
from typing import Any

import pytest

from durable_workflow._activity_process import CallbackInvocation, SupervisedCallback
from durable_workflow.activity import ActivityInfo

SIGNALS = [signal.SIGTERM, signal.SIGINT]

PROGRAM = textwrap.dedent("""
    import asyncio, signal, sys, time
    from unittest.mock import AsyncMock
    from durable_workflow import Client, Worker, activity, serializer
    from tests.test_worker import compatible_cluster_info
    from tests.fake_server import accepts_registration

    @activity.defn(name="slow")
    {definition}

    async def main():
        client = AsyncMock(spec=Client)
        client.namespace = "default"
        client.get_cluster_info.return_value = compatible_cluster_info()
        accepts_registration(client)
        {registration}
        tasks = [{{"task_id": "t1", "activity_attempt_id": "a1", "activity_type": "slow",
                   "arguments": serializer.encode([], codec="avro"), "payload_codec": "avro",
                   "attempt_number": 1, "lease_owner": "w1"}}]
        async def poll(**_):
            if tasks:
                return tasks.pop()
            await asyncio.sleep(60)
        client.poll_activity_task.side_effect = poll
        async def complete(**_):
            print("completed", flush=True)
        client.complete_activity_task.side_effect = complete
        worker = Worker(client, task_queue="q1", worker_id="w1", activities=[slow], shutdown_timeout=20)
        {setup}
        await worker.run()
        print("returned", flush=True)
        {after}
    asyncio.run(main())
""")

SYNC = "def slow():\n    print('running', flush=True)\n    time.sleep(1)\n    return 'done'"
ASYNC = "async def slow():\n    print('running', flush=True)\n    await asyncio.sleep(1)\n    return 'done'"


def _start(definition: str = SYNC, *, setup: str = "", after: str = "",
           registration: str = "") -> subprocess.Popen[str]:
    program = PROGRAM.format(definition=definition, setup=setup, after=after, registration=registration)
    return subprocess.Popen(
        [sys.executable, "-c", program], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    )


def _line(process: subprocess.Popen[str]) -> str:
    assert process.stdout is not None
    return process.stdout.readline().strip()


def _wait_for_error_line(process: subprocess.Popen[str], text: str) -> None:
    assert process.stderr is not None
    seen = ""
    for line in process.stderr:
        seen += line
        if text in line:
            return
    raise AssertionError(seen)


@pytest.mark.parametrize("definition", [SYNC, ASYNC], ids=["def", "async def"])
@pytest.mark.parametrize("number", SIGNALS)
def test_the_running_activity_finishes(number: signal.Signals, definition: str) -> None:
    process = _start(definition)
    assert _line(process) == "running"
    process.send_signal(number)
    output, errors = process.communicate(timeout=30)
    assert output.split() == ["completed", "returned"]
    assert process.returncode == 0
    assert f"got {number.name}: it takes no new tasks and finishes the running ones" in errors
    assert "Traceback" not in errors


@pytest.mark.parametrize("number", SIGNALS)
def test_a_second_signal_ends_the_process(number: signal.Signals) -> None:
    process = _start(ASYNC.replace("sleep(1)", "sleep(15)"))
    assert _line(process) == "running"
    started = time.monotonic()
    process.send_signal(number)
    _wait_for_error_line(process, "second signal")
    process.send_signal(number)
    output, _ = process.communicate(timeout=30)
    assert "completed" not in output
    assert process.returncode == -number
    assert time.monotonic() - started < 10


def test_a_handler_of_the_application_stays() -> None:
    process = _start(setup="asyncio.get_running_loop().add_signal_handler("
                           "signal.SIGTERM, lambda: print('mine', flush=True))")
    assert _line(process) == "running"
    process.send_signal(signal.SIGTERM)
    assert [_line(process), _line(process)] == ["mine", "completed"]
    process.kill()
    process.communicate(timeout=30)


def test_a_program_that_goes_on_still_ends() -> None:
    process = _start(setup="import durable_workflow._stop_signals as s; s._PROGRAM_END_SECONDS = 0.2",
                     after="await asyncio.sleep(60)")
    assert _line(process) == "running"
    process.send_signal(signal.SIGTERM)
    output, _ = process.communicate(timeout=30)
    assert output.split() == ["completed", "returned"]
    assert process.returncode == -signal.SIGTERM


@pytest.mark.parametrize("number", SIGNALS)
def test_a_worker_that_never_reached_the_server_ends_quietly(number: signal.Signals) -> None:
    process = _start(registration="client.register_worker.side_effect = __import__('httpx').ConnectError('refused')")
    _wait_for_error_line(process, "can't register yet")
    process.send_signal(number)
    output, errors = process.communicate(timeout=30)
    assert output.split() == ["returned"]
    assert process.returncode == 0
    assert "Traceback" not in errors


def signalled() -> str:
    """Ctrl+C and systemd send their signal to every process of the worker."""
    for process in (os.getpid(), os.getppid()):
        for number in SIGNALS:
            os.kill(process, number)
    time.sleep(0.3)
    return "done"


async def no_heartbeat(_details: Any) -> bool:
    return True


def endless() -> None:
    time.sleep(60)


def _callback(handler: Any) -> SupervisedCallback:
    return SupervisedCallback(CallbackInvocation(
        handler=handler, args=(), task={},
        info=ActivityInfo(task_id="t1", activity_type="slow", activity_attempt_id="a1", attempt_number=1,
                          task_queue="q1", worker_id="w1"),
    ))


@pytest.mark.asyncio
async def test_a_cooperative_activity_outlasts_a_signal_to_its_processes() -> None:
    callback = _callback(signalled)
    await callback.start()
    try:
        assert (await asyncio.wait_for(callback.result(no_heartbeat), 30)).value == "done"
    finally:
        await callback.close()


@pytest.mark.asyncio
async def test_a_cooperative_activity_is_still_stopped_at_once() -> None:
    callback = _callback(endless)
    await callback.start()
    started = time.monotonic()
    await callback.stop()
    await callback.close()
    assert callback.stopped
    # Usually under half a second; a drain would wait for the endless activity.
    assert time.monotonic() - started < 3
