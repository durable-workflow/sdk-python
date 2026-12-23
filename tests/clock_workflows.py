"""Workflows that read the clock or make random values, for test_clock_warning."""

from __future__ import annotations

import datetime
import random
import time
import uuid
from datetime import date
from datetime import datetime as moment
from time import time as now
from typing import Any

from durable_workflow import activity, workflow


def order_id() -> str:
    return str(uuid.uuid4())  # expected: uuid.uuid4() > ctx.uuid4()


@activity.defn(name="tests.clock.charge")
def charge() -> float:
    return time.time()


@workflow.defn(name="tests.clock")
class ClockWorkflow:
    def __init__(self) -> None:
        self.began = moment.now()  # expected: datetime.now() > ctx.replay_now()
        self.seen: list[Any] = []

    @workflow.signal("go")
    def go(self) -> None:
        self.seen.append(now())  # expected: time.time() > ctx.replay_now().timestamp()

    @workflow.query("age")
    def age(self) -> float:
        return time.time()

    def run(self, ctx: Any) -> Any:
        import uuid as ids

        first = ids.uuid1()  # expected: uuid.uuid1() > ctx.uuid4()
        yield ctx.wait_condition(
            lambda: bool(self.seen) or time.time() > 5,  # expected: time.time() > ctx.replay_now().timestamp()
            key="seen",
        )
        yield ctx.schedule_activity("tests.clock.charge", [order_id(), self.pick()])
        return first, date.today()  # expected: date.today() > ctx.replay_now().date()

    def pick(self) -> int:
        return random.choice([1, 2])  # expected: random.choice() > ctx.random().choice()


@workflow.defn(name="tests.clock.right")
class RightWorkflow:
    def run(self, ctx: Any) -> Any:
        def stamp() -> float:
            return time.time()

        time_of_day = ctx.start_time
        ctx.replay_now()
        yield ctx.side_effect(time.time)
        yield ctx.side_effect(lambda: uuid.uuid4().hex)
        yield ctx.side_effect(stamp)
        yield ctx.schedule_activity(charge, [str(ctx.uuid4()), ctx.random().random()])
        return time_of_day - datetime.timedelta(seconds=1)


@workflow.defn(name="tests.clock.start")
class StartWorkflow:
    def run(self, context: workflow.WorkflowContext) -> Any:
        yield context.sleep(5)
        return self.age(5, at=context)

    def age(self, seconds: int, at: Any) -> Any:
        return began(at) - at.start_time


def began(ctx: Any) -> Any:
    return ctx.now()


class Stopwatch:
    def now(self) -> int:
        return 0


@workflow.defn(name="tests.clock.others")
class OtherClocksWorkflow:
    def __init__(self) -> None:
        self.ctx = Stopwatch()

    def run(self, ctx: Any) -> Any:
        yield ctx.sleep(5)
        watch = Stopwatch()
        began(watch)
        began(ctx=self.ctx)
        ctx = watch
        return watch.now() + self.ctx.now() + ctx.now()
