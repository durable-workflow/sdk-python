"""After a replay, a waiting workflow is dropped. Python tells it to end, and its `finally` blocks run."""

from __future__ import annotations

import gc
import logging
import sys
import threading
from typing import Any

import pytest

from durable_workflow import workflow
from durable_workflow.workflow import replay


def throws(ctx: workflow.WorkflowContext) -> Any:
    booking: Any = None
    try:
        booking = yield ctx.schedule_activity("book", [])
    finally:
        ctx.logger.warning("releases")
        booking.release()


def takes_a_step(ctx: workflow.WorkflowContext) -> Any:
    try:
        yield ctx.schedule_activity("book", [])
    finally:
        ctx.logger.warning("releases")
        yield ctx.schedule_activity("release", [])


def nests(ctx: workflow.WorkflowContext) -> Any:
    try:
        yield from takes_a_step(ctx)
    finally:
        ctx.logger.warning("ends")
        raise LookupError("nothing is booked")


def catches_everything(ctx: workflow.WorkflowContext) -> Any:
    while True:
        try:
            return (yield ctx.schedule_activity("book", []))
        except BaseException as error:
            ctx.logger.warning("caught %r", error)


def has_a_bare_except(ctx: workflow.WorkflowContext) -> Any:
    while True:
        try:
            return (yield ctx.schedule_activity("book", []))
        except:  # noqa: E722
            yield ctx.start_timer(1)


def repeats_with_a_bare_except(ctx: workflow.WorkflowContext) -> Any:
    while True:
        try:
            return (yield ctx.schedule_activity("book", []))
        except:  # noqa: E722
            ctx.logger.warning("try again")


def catches_everything_in_a_nested_generator(ctx: workflow.WorkflowContext) -> Any:
    while True:
        try:
            yield from catches_everything(ctx)
        except BaseException as error:
            ctx.logger.warning("caught %r", error)


@pytest.mark.parametrize(("body", "ignored"), [
    (throws, False), (takes_a_step, False), (nests, False),
    (has_a_bare_except, False), (repeats_with_a_bare_except, True),
    (catches_everything, True), (catches_everything_in_a_nested_generator, True),
])
def test_it_ends_at_once_and_says_nothing(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, body: Any, ignored: bool,
) -> None:
    raised: list[str] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda error: raised.append(str(error.exc_value)))
    caplog.set_level(logging.DEBUG)

    @workflow.defn(name="dropped")
    class Dropped:
        def run(self, ctx: workflow.WorkflowContext) -> Any:
            return (yield from body(ctx))

    gc.disable()
    try:
        # In a thread, so that a workflow that never ends fails the test in place of stopping it.
        replayed = threading.Thread(target=lambda: replay(Dropped, [], []).close(), daemon=True)
        replayed.start()
        replayed.join(20)
        assert not replayed.is_alive()
    finally:
        gc.enable()
    assert caplog.messages == []
    # Python's own message about a workflow that goes on although it is told to end.
    assert set(raised) == ({"generator ignored GeneratorExit"} if ignored else set())
