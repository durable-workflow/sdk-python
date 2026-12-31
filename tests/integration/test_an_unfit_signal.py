"""A signal that the workflow can't read doesn't stop its run (durable-workflow/server#2331)."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import uuid
from dataclasses import dataclass
from typing import Any

import pytest

from durable_workflow import Client, PayloadProtection, Replayer, Worker, activity, workflow

pytest.importorskip("nacl")
SECRET = "not a number"
KEY = PayloadProtection({"k1": b"1" * 32}, active_key_id="k1")
#: The same name for another key: what it sealed can't be authenticated with KEY.
FORGED = PayloadProtection({"k1": b"2" * 32}, active_key_id="k1")
MISSING = PayloadProtection({"k2": b"3" * 32}, active_key_id="k2")
charged: dict[str, int] = {}


@dataclass
class Amount:
    n: int


@activity.defn(name="unfit-charge")
def charge(run: str) -> int:
    charged[run] = charged.get(run, 0) + 1
    return charged[run]


class Body:
    def __init__(self) -> None:
        self.got: list[int] = []

    def in_a_scope(self, ctx: workflow.WorkflowContext) -> Any:
        yield ctx.wait_condition(lambda: bool(self.got), key="in a scope")

    def run(self, ctx: workflow.WorkflowContext, body: str, run: str) -> Any:
        if body == "scope":
            yield from ctx.cancellation_scope(lambda: self.in_a_scope(ctx))
            return self.got
        wait = ctx.wait_condition(lambda: bool(self.got), key="got")
        if body == "race":
            first = yield ctx.select({"got": wait, "late": ctx.start_timer(600)})
            return [first.key, *self.got]
        if body == "slow race":
            first = yield ctx.select({"got": wait, "late": ctx.start_timer(4)})
            return [first.key, *self.got]
        if body == "wait":
            yield wait
            return self.got
        yield ctx.start_timer(2)
        yield ctx.local_activity("unfit-charge", [run])
        if body == "local":
            yield ctx.wait_condition(lambda: bool(self.got), key="later")
        return self.got


@workflow.defn(name="unfit-typed", typed=True)
class Typed(Body):
    @workflow.signal("go")
    def go(self, amount: Amount) -> None:
        self.got.append(amount.n)

    def run(self, ctx: workflow.WorkflowContext, body: str, run: str) -> Any:
        return (yield from super().run(ctx, body, run))


@workflow.defn(name="unfit-plain")
class Plain(Body):
    @workflow.signal("go")
    def go(self, amount: int) -> None:
        self.got.append(amount)

    def run(self, ctx: workflow.WorkflowContext, body: str, run: str) -> Any:
        return (yield from super().run(ctx, body, run))


@pytest.mark.parametrize(("body", "wrong", "worker_key", "sender_key", "result"), [
    ("wait", [[{"n": SECRET}]], None, None, [7]),
    ("wait", [[{"n": SECRET}]] * 3, None, None, [7]),
    ("wait", [[{"m": SECRET}]], None, None, [7]),
    ("race", [[{"n": SECRET}]], None, None, ["got", 7]),
    ("slow race", [[{"n": SECRET}]], None, None, ["late"]),
    ("scope", [[{"n": SECRET}]] * 2, None, None, [7]),
    ("local", [[{"n": SECRET}]], None, None, [7]),
    ("never read", [[{"n": SECRET}]], None, None, []),
    ("wait", [[SECRET]], KEY, KEY, [7]),
    ("wait", [[]], KEY, KEY, [7]),
    ("wait", [[5, SECRET]], KEY, KEY, [7]),
    ("wait", [[5]], KEY, None, [7]),
    ("wait", [[5]], KEY, FORGED, [7]),
    ("wait", [[5]], KEY, MISSING, None),
    ("wait", [[5]], None, KEY, None),
], ids=[
    "wait", "three times", "a field is missing", "race", "the timer wins", "scope", "after a local activity",
    "never read", "encrypted", "encrypted, no argument", "encrypted, too many", "not encrypted", "forged",
    "key missing", "no keys",
])
async def test_the_run_goes_on(
    server_url: str, server_token: str, caplog: pytest.LogCaptureFixture, body: str, wrong: list[list[Any]],
    worker_key: PayloadProtection | None, sender_key: PayloadProtection | None, result: list[Any] | None,
) -> None:
    caplog.set_level(logging.WARNING)
    run_id = f"py-unfit-{uuid.uuid4().hex[:8]}"
    kind = Typed if worker_key is None and sender_key is None else Plain
    right: Any = {"n": 7} if kind is Typed else 7

    def connect(key: PayloadProtection | None) -> Client:
        return Client(server_url, token=server_token, namespace="default", payload_protection=key)

    async with connect(worker_key) as client, connect(sender_key) as sender:
        worker = Worker(client, task_queue=run_id, workflows=[kind], activities=[charge], poll_timeout=2)
        task = asyncio.create_task(worker.run())

        async def kinds() -> list[str]:
            run = await client.describe_workflow(run_id)
            return [event["event_type"] async for event in client.iter_history(run_id, run.run_id)]

        async def until(done: Any, seconds: float = 20) -> None:
            async with asyncio.timeout(seconds):
                while not done(await kinds()):
                    await asyncio.sleep(0.1)

        try:
            handle = await client.start_workflow(
                workflow_type=kind.__workflow_name__, workflow_id=run_id, task_queue=run_id,  # type: ignore[attr-defined]
                input=[body, run_id],
            )
            await until(lambda seen: "ConditionWaitOpened" in seen or "TimerScheduled" in seen)
            for arguments in wrong:
                await sender.signal_workflow(run_id, "go", args=arguments)
            if result is None:
                await asyncio.sleep(4)
                run = await client.describe_workflow(run_id)
                assert (run.status, "SignalRejected" in await kinds()) == ("waiting", False) or run.status == "pending"
                return
            await until(lambda seen: seen.count("SignalRejected") == len(wrong))
            if body not in {"slow race", "never read"}:
                await client.signal_workflow(run_id, "go", args=[right])
            assert await client.get_result(handle, timeout=20) == result
            run = await client.describe_workflow(run_id)
            exported = await client.export_history(run_id, run.run_id)
        finally:
            await worker.stop()
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
    assert charged.get(run_id, 0) == (1 if body in {"local", "never read"} else 0)
    assert caplog.text.count("asked to withdraw signal go") == len(wrong)
    assert SECRET not in caplog.text and "Traceback" not in caplog.text
    if worker_key is None:
        assert Replayer(workflows=[kind]).replay(exported) is not None


class Keeper:
    def __init__(self) -> None:
        self.kept: list[Any] = []

    @workflow.signal("map")
    def keep_map(self, data: dict[str, Any]) -> None:
        self.kept.append(data)

    @workflow.signal("maybe")
    def keep_maybe(self, data: dict[str, Any] | None) -> None:
        self.kept.append(data)

    @workflow.signal("number")
    def keep_number(self, data: float) -> None:
        self.kept.append(data)

    def run(self, ctx: workflow.WorkflowContext) -> Any:
        yield ctx.wait_condition(lambda: len(self.kept) == 6, key="kept")
        return self.kept


@workflow.defn(name="keeper")
class PlainKeeper(Keeper):
    pass


@workflow.defn(name="typed-keeper", typed=True)
class TypedKeeper(Keeper):
    pass


@pytest.mark.parametrize("kind", [PlainKeeper, TypedKeeper])
@pytest.mark.parametrize("key", [None, KEY], ids=["plain", "encrypted"])
async def test_a_signal_that_fits_stays(
    server_url: str, server_token: str, kind: type, key: PayloadProtection | None,
) -> None:
    name = f"py-fits-{uuid.uuid4().hex[:8]}"
    sent = [("map", {}), ("map", {"2024": 5}), ("maybe", {}), ("maybe", None), ("maybe", {"1": "a"}), ("number", 5)]
    async with Client(server_url, token=server_token, namespace="default", payload_protection=key) as client:
        worker = Worker(client, task_queue=name, workflows=[kind], activities=[], poll_timeout=2)
        task = asyncio.create_task(worker.run())
        try:
            handle = await client.start_workflow(
                workflow_type=kind.__workflow_name__, workflow_id=name, task_queue=name,  # type: ignore[attr-defined]
                input=[],
            )
            await asyncio.sleep(1)
            for signal, data in sent:
                await client.signal_workflow(name, signal, args=[data])
            assert await client.get_result(handle, timeout=20) == [data for _, data in sent]
        finally:
            await worker.stop()
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
