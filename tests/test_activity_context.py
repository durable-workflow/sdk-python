from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import activity, serializer
from durable_workflow.activity import ActivityContext, ActivityInfo, _set_context
from durable_workflow.client import Client
from durable_workflow.errors import ActivityCancelled, ActivityFailure, NonRetryableError, ServerError
from durable_workflow.worker import Worker
from tests.fake_server import accepts_registration


def _make_info(**overrides: object) -> ActivityInfo:
    defaults = {
        "task_id": "t1",
        "activity_type": "my-act",
        "activity_attempt_id": "aa1",
        "attempt_number": 1,
        "task_queue": "q1",
        "worker_id": "w1",
    }
    defaults.update(overrides)
    return ActivityInfo(**defaults)  # type: ignore[arg-type]


class TestActivityInfo:
    def test_frozen(self) -> None:
        info = _make_info()
        with pytest.raises(AttributeError):
            info.task_id = "t2"  # type: ignore[misc]

    def test_fields(self) -> None:
        info = _make_info(attempt_number=3, task_queue="custom-q")
        assert info.attempt_number == 3
        assert info.task_queue == "custom-q"


class TestActivityContext:
    @pytest.mark.asyncio
    async def test_heartbeat_no_cancel(self) -> None:
        mock_client = AsyncMock(spec=Client)
        mock_client.heartbeat_activity_task = AsyncMock(return_value={"cancel_requested": False})
        ctx = ActivityContext(info=_make_info(), client=mock_client)

        await ctx.heartbeat({"progress": 50})

        mock_client.heartbeat_activity_task.assert_called_once_with(
            task_id="t1",
            activity_attempt_id="aa1",
            lease_owner="w1",
            details={"progress": 50},
        )
        assert not ctx.is_cancelled

    @pytest.mark.asyncio
    async def test_heartbeat_cancel_requested(self) -> None:
        mock_client = AsyncMock(spec=Client)
        mock_client.heartbeat_activity_task = AsyncMock(return_value={"cancel_requested": True})
        ctx = ActivityContext(info=_make_info(), client=mock_client)

        with pytest.raises(ActivityCancelled):
            await ctx.heartbeat()

        assert ctx.is_cancelled

    @pytest.mark.asyncio
    async def test_heartbeat_none_details(self) -> None:
        mock_client = AsyncMock(spec=Client)
        mock_client.heartbeat_activity_task = AsyncMock(return_value={})
        ctx = ActivityContext(info=_make_info(), client=mock_client)

        await ctx.heartbeat()

        mock_client.heartbeat_activity_task.assert_called_once_with(
            task_id="t1",
            activity_attempt_id="aa1",
            lease_owner="w1",
            details=None,
        )


class TestContextVar:
    def test_outside_activity_raises(self) -> None:
        _set_context(None)
        with pytest.raises(RuntimeError, match="outside of an activity"):
            activity.context()

    def test_inside_activity(self) -> None:
        mock_client = AsyncMock(spec=Client)
        ctx = ActivityContext(info=_make_info(), client=mock_client)
        _set_context(ctx)
        try:
            assert activity.context() is ctx
            assert activity.context().info.task_id == "t1"
        finally:
            _set_context(None)


@pytest.fixture
def mock_client() -> AsyncMock:
    client = AsyncMock(spec=Client)
    accepts_registration(client)
    client.poll_workflow_task = AsyncMock(return_value=None)
    client.poll_activity_task = AsyncMock(return_value=None)
    client.complete_activity_task = AsyncMock(return_value={"outcome": "completed"})
    client.fail_activity_task = AsyncMock(return_value={"outcome": "failed"})
    client.heartbeat_activity_task = AsyncMock(return_value={})
    return client


class TestWorkerActivityContext:
    @pytest.mark.asyncio
    async def test_context_available_during_execution(self, mock_client: AsyncMock) -> None:
        captured: list[ActivityInfo] = []

        @activity.defn(name="ctx-act")
        def ctx_activity() -> str:
            captured.append(activity.context().info)
            return "ok"

        worker = Worker(mock_client, task_queue="q1", workflows=[], activities=[ctx_activity])
        task = {
            "task_id": "at1",
            "activity_attempt_id": "aa1",
            "activity_type": "ctx-act",
            "attempt_number": 2,
            "arguments": serializer.encode([], codec="avro"),
            "payload_codec": "avro",
        }
        await worker._run_activity_task(task)

        assert len(captured) == 1
        assert captured[0].task_id == "at1"
        assert captured[0].activity_attempt_id == "aa1"
        assert captured[0].attempt_number == 2
        assert captured[0].task_queue == "q1"

    @pytest.mark.asyncio
    async def test_context_cleared_after_execution(self, mock_client: AsyncMock) -> None:
        @activity.defn(name="clean-act")
        def clean_activity() -> str:
            return "done"

        worker = Worker(mock_client, task_queue="q1", workflows=[], activities=[clean_activity])
        task = {
            "task_id": "at2",
            "activity_attempt_id": "aa2",
            "activity_type": "clean-act",
            "arguments": serializer.encode([], codec="avro"),
            "payload_codec": "avro",
        }
        await worker._run_activity_task(task)

        with pytest.raises(RuntimeError, match="outside of an activity"):
            activity.context()

    @pytest.mark.asyncio
    async def test_context_cleared_after_failure(self, mock_client: AsyncMock) -> None:
        @activity.defn(name="fail-act")
        def fail_activity() -> None:
            raise ValueError("boom")

        worker = Worker(mock_client, task_queue="q1", workflows=[], activities=[fail_activity])
        task = {
            "task_id": "at3",
            "activity_attempt_id": "aa3",
            "activity_type": "fail-act",
            "arguments": serializer.encode([], codec="avro"),
            "payload_codec": "avro",
        }
        await worker._run_activity_task(task)

        with pytest.raises(RuntimeError, match="outside of an activity"):
            activity.context()

    @pytest.mark.asyncio
    async def test_heartbeat_cancels_activity(self, mock_client: AsyncMock) -> None:
        mock_client.heartbeat_activity_task = AsyncMock(return_value={"cancel_requested": True})

        @activity.defn(name="hb-act")
        async def heartbeat_activity() -> str:
            ctx = activity.context()
            await ctx.heartbeat({"progress": 50})
            return "should not reach"

        worker = Worker(mock_client, task_queue="q1", workflows=[], activities=[heartbeat_activity])
        task = {
            "task_id": "at4",
            "activity_attempt_id": "aa4",
            "activity_type": "hb-act",
            "arguments": serializer.encode([], codec="avro"),
            "payload_codec": "avro",
        }
        await worker._run_activity_task(task)

        mock_client.fail_activity_task.assert_called_once()
        call_kwargs = mock_client.fail_activity_task.call_args.kwargs
        assert call_kwargs["failure_type"] == "ActivityCancelled"
        assert call_kwargs["non_retryable"] is True

    @pytest.mark.asyncio
    async def test_cancellation_survives_user_generic_except(self, mock_client: AsyncMock) -> None:
        """A user activity with ``except Exception:`` must not swallow cancellation.

        Regression guard: when the server signals cancellation via the heartbeat
        response, the activity function may have a broad ``except Exception:``
        block (for logging, retry, etc.). That block must *not* catch
        ``ActivityCancelled``, so the worker still reports the activity as
        cancelled rather than completing normally.
        """
        mock_client.heartbeat_activity_task = AsyncMock(return_value={"cancel_requested": True})

        @activity.defn(name="hb-swallow-act")
        async def activity_with_broad_except() -> str:
            ctx = activity.context()
            try:
                await ctx.heartbeat()
            except Exception:  # noqa: BLE001 — intentional: simulates user mistake
                return "swallowed cancellation"
            return "no cancel"

        worker = Worker(
            mock_client, task_queue="q1", workflows=[], activities=[activity_with_broad_except]
        )
        task = {
            "task_id": "at-swallow",
            "activity_attempt_id": "aa-swallow",
            "activity_type": "hb-swallow-act",
            "arguments": serializer.encode([], codec="avro"),
            "payload_codec": "avro",
        }
        outcome = await worker._run_activity_task(task)

        assert outcome == "cancelled"
        mock_client.fail_activity_task.assert_called_once()
        call_kwargs = mock_client.fail_activity_task.call_args.kwargs
        assert call_kwargs["failure_type"] == "ActivityCancelled"
        mock_client.complete_activity_task.assert_not_called()

    @pytest.mark.asyncio
    async def test_non_retryable_error(self, mock_client: AsyncMock) -> None:
        @activity.defn(name="nr-act")
        def non_retryable_activity() -> None:
            raise NonRetryableError("permanent failure")

        worker = Worker(
            mock_client, task_queue="q1", workflows=[], activities=[non_retryable_activity]
        )
        task = {
            "task_id": "at5",
            "activity_attempt_id": "aa5",
            "activity_type": "nr-act",
            "arguments": serializer.encode([], codec="avro"),
            "payload_codec": "avro",
        }
        await worker._run_activity_task(task)

        mock_client.fail_activity_task.assert_called_once()
        call_kwargs = mock_client.fail_activity_task.call_args.kwargs
        assert call_kwargs["non_retryable"] is True
        assert "permanent failure" in call_kwargs["message"]

    @pytest.mark.asyncio
    async def test_attempt_number_defaults_to_1(self, mock_client: AsyncMock) -> None:
        captured: list[int] = []

        @activity.defn(name="default-attempt-act")
        def default_attempt_activity() -> str:
            captured.append(activity.context().info.attempt_number)
            return "ok"

        worker = Worker(
            mock_client, task_queue="q1", workflows=[], activities=[default_attempt_activity]
        )
        task = {
            "task_id": "at6",
            "activity_attempt_id": "aa6",
            "activity_type": "default-attempt-act",
            "arguments": serializer.encode([], codec="avro"),
            "payload_codec": "avro",
        }
        await worker._run_activity_task(task)

        assert captured == [1]


def nested(levels: int) -> dict[str, Any]:
    value: Any = None
    for _ in range(levels - 1):  # the dict is a level, too
        value = [value]
    return {"cursor": value}


@pytest.mark.parametrize("details", [
    {"cursor": object()}, {"cursor": float("nan")}, {"cursor": b"raw"}, {"cursor": 2**63}, {1: "one"},
    {"cursor": (1, 2)}, nested(17), nested(1100), {"cursor": [None] * 9},
], ids=["object", "nan", "bytes", "integer", "key", "tuple", "17 levels", "nested", "many"])
async def test_details_that_the_next_attempt_could_not_read_are_never_sent(details: dict[Any, Any]) -> None:
    sent: list[Any] = []

    async def send(value: Any) -> None:
        sent.append(value)

    ctx = ActivityContext(info=_make_info(), client=AsyncMock(), heartbeat_callback=send)
    with serializer.avro_decode_limits(serializer.AvroDecodeLimits(max_values=9)):
        with pytest.raises(ActivityFailure, match="details can't be encoded") as refused:
            await ctx.heartbeat(details)
        assert (refused.value.failure_type, refused.value.non_retryable, sent) == ("ActivityCodecError", True, [])
        await ctx.heartbeat({"cursor": 1})
    await ctx.heartbeat(nested(16))
    assert sent == [{"cursor": 1}, nested(16)]


async def test_a_heartbeat_that_the_server_refuses_as_too_large_fails_for_good() -> None:
    client = AsyncMock()
    client.heartbeat_activity_task.side_effect = ServerError(413, {"reason": "payload_too_large", "limit": 2097152})
    with pytest.raises(ActivityFailure) as refused:
        await ActivityContext(info=_make_info(), client=client).heartbeat({"cursor": "x"})
    assert (refused.value.failure_type, refused.value.non_retryable) == ("ActivityHeartbeatTooLarge", True)
