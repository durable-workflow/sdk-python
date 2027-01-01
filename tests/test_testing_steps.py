"""What `WorkflowEnvironment` does with each kind of step (sdk-python#694)."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from durable_workflow import ActivityFailed, ActivityFailure, ChildWorkflowFailed, workflow
from durable_workflow._test_run import RunHistory
from durable_workflow.errors import DurableOperationCancelled, WorkflowCancelled
from durable_workflow.testing import NEVER_FINISHES, WorkflowEnvironment
from durable_workflow.workflow import CancellationPolicy, ParentClosePolicy, UpsertSearchAttributes, WorkflowContext


def run(
    body: Callable[[Any, WorkflowContext], Any], prepare: Callable[[WorkflowEnvironment], Any] = lambda env: None,
    start_time: datetime | None = None,
) -> tuple[Any, WorkflowEnvironment]:
    """Run ``body`` as a workflow with the signal "approve"."""

    @workflow.defn(name="steps")
    class Steps:
        def __init__(self) -> None:
            self.approved = False

        @workflow.signal("approve")
        def approve(self) -> None:
            self.approved = True

        def run(self, ctx: WorkflowContext) -> Any:
            return (yield from body(self, ctx))

    env = WorkflowEnvironment(iteration_limit=50, start_time=start_time)
    for name in ("charge", "ship", "refund"):
        env.register_activity_result(name, f"{name} done")
    prepare(env)
    return env.execute_workflow(Steps), env


def refuse(*args: Any) -> None:
    raise ActivityFailure("CardRefused", "no funds", non_retryable=True, details={"code": 51})


def test_versions_answer_as_in_a_new_run() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        patched = yield ctx.patched("new-tax")
        version = yield ctx.get_version("rounding", 1, 3)
        yield ctx.deprecate_patch("old")
        return patched, version, (yield ctx.schedule_activity("charge", []))

    assert run(body)[0] == (True, 3, "charge done")


def test_metadata_and_side_effects_are_recorded() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        yield ctx.upsert_memo({"stage": "paid", "note": "x"})
        yield ctx.upsert_memo({"note": None})
        yield ctx.upsert_search_attributes({"stage": "paid"})
        number = yield ctx.side_effect(lambda: 7)
        return number, (yield ctx.schedule_activity("charge", []))

    assert run(body)[0] == (7, "charge done")


@pytest.mark.parametrize(("value", "kind"), [
    ("paid", "keyword"), ("in transit", "string"), (["a"], "keyword_list"), (True, "bool"), (3, "int"), (0.5, "float"),
])
def test_a_search_attribute_is_recorded_with_its_type(value: Any, kind: str) -> None:
    events: list[dict[str, Any]] = []
    history = RunHistory(events, "order-1", "run-1", datetime(2026, 1, 1, tzinfo=timezone.utc), [])
    assert history.record(UpsertSearchAttributes({"stage": value, "gone": None}))
    assert events[-1]["payload"]["attribute_types"] == {"stage": kind}


def test_a_local_activity_uses_the_activity_mocks_and_its_retry_policy() -> None:
    calls = []

    def busy(value: str) -> str:
        calls.append(value)
        if len(calls) < 2:
            raise RuntimeError("busy")
        return "charged"

    def body(state: Any, ctx: WorkflowContext) -> Any:
        first = yield ctx.local_activity("charge", ["x"], retry_policy={"max_attempts": 3})
        return first, (yield ctx.schedule_activity("ship", []))

    assert run(body, lambda env: env.register_activity("charge", busy))[0] == ("charged", "ship done")
    assert calls == ["x", "x"]


@pytest.mark.parametrize("call", ["schedule_activity", "local_activity"])
def test_a_failure_has_the_type_that_the_activity_gave_it(call: str) -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        try:
            yield getattr(ctx, call)("charge", [], retry_policy={"max_attempts": 5})
        except ActivityFailed as error:
            return error.exception_type, str(error), error.non_retryable, error.exception_payload["details"]

    result, env = run(body, lambda env: env.register_activity("charge", refuse))
    assert result[:3] == ("CardRefused", "no funds", True)
    assert result[3]
    assert env.mock_calls[0].attempt_count == 1


def test_a_policy_names_failures_that_are_not_retried() -> None:
    def fail() -> None:
        raise ActivityFailure("CardRefused", "no funds")

    def body(state: Any, ctx: WorkflowContext) -> Any:
        with pytest.raises(ActivityFailed):
            yield ctx.schedule_activity(
                "charge", [], retry_policy={"max_attempts": 5, "non_retryable_error_types": ["CardRefused"]},
            )

    assert run(body, lambda env: env.register_activity("charge", fail))[1].mock_calls[0].attempt_count == 1


@pytest.mark.parametrize("approved", [False, True])
def test_a_condition_times_out_unless_a_signal_makes_it_true(approved: bool) -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        answer = yield ctx.wait_condition(lambda: state.approved, key="approved", timeout=3600)
        return answer, (yield ctx.schedule_activity("ship", []))

    assert run(body, lambda env: approved and env.signal("approve"))[0] == (approved, "ship done")


def test_an_activity_mock_can_send_the_signal() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        yield ctx.schedule_activity("charge", [])
        yield ctx.wait_condition(lambda: state.approved, key="approved")
        return "approved"

    assert run(body, lambda env: env.register_activity("charge", lambda: env.signal("approve")))[0] == "approved"


def test_a_wait_that_nothing_ends_is_named() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        yield ctx.wait_condition(lambda: state.approved, key="approved")

    with pytest.raises(RuntimeError, match=r"waits for condition 'approved'.*env\.signal\(\)"):
        run(body)


def test_an_external_signal_is_delivered_unless_the_test_says_otherwise() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        first = yield ctx.signal_external_workflow("order-1", "paid", [{"amount": 3}])
        second = yield ctx.signal_external_workflow("order-2", "paid", [])
        return first.outcome, second.outcome, (yield ctx.schedule_activity("ship", []))

    result, env = run(body, lambda env: env.register_external_signal_outcome("order-2", "target_not_found"))
    assert result == ("delivered", "target_not_found", "ship done")
    assert [(sent.workflow_id, sent.signal_name, sent.arguments) for sent in env.sent_signals] == [
        ("order-1", "paid", [{"amount": 3}]), ("order-2", "paid", []),
    ]
    with pytest.raises(ValueError, match="outcome"):
        env.register_external_signal_outcome("order-2", "lost")


def test_the_clock_moves_with_the_timers_only() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        times = [ctx.start_time, ctx.now()]
        yield ctx.schedule_activity("charge", [])
        times.append(ctx.now())
        yield ctx.start_timer(3600)
        times.append(ctx.now())
        yield [ctx.start_timer(20), ctx.schedule_activity("ship", []), ctx.start_timer(10)]
        yield ctx.start_timer(1)
        times += [ctx.now(), ctx.start_time]
        return ctx.workflow_id, [time.isoformat() for time in times]

    start = datetime(2026, 12, 1, 9, 30, tzinfo=timezone.utc)
    expected = [(start + timedelta(seconds=after)).isoformat() for after in (0, 0, 0, 3600, 3621, 0)]
    assert run(body, start_time=start)[0] == ("test-workflow", expected)
    with pytest.raises(ValueError, match="time zone"):
        WorkflowEnvironment(start_time=datetime(2026, 12, 1))


# -- Races ---------------------------------------------------------------


def race(state: Any, ctx: WorkflowContext, **others: Any) -> Any:
    return ctx.select({"charge": ctx.schedule_activity("charge", []), "timeout": ctx.start_timer(60), **others})


def test_an_activity_beats_a_timer() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        won = yield race(state, ctx)
        return won.key, won.value, (yield ctx.schedule_activity("ship", []))

    assert run(body)[0] == ("charge", "charge done", "ship done")


def test_a_timer_beats_an_activity_that_never_finishes() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        won = yield race(state, ctx)
        yield won.handles["charge"].cancel()
        with pytest.raises(DurableOperationCancelled):
            yield won.handles["charge"]
        return won.key, (yield ctx.schedule_activity("refund", []))

    result, env = run(body, lambda env: env.register_activity_result("charge", NEVER_FINISHES))
    assert result == ("timeout", "refund done")
    assert env.mock_calls[0].status == "running"


def test_the_shorter_timer_and_the_shorter_deadline_win() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        keys = []
        for wait in (20, 5, None):
            won = yield ctx.select({
                "long": ctx.start_timer(30), "short": ctx.start_timer(10),
                "approved": ctx.wait_condition(lambda: state.approved, key="approved", timeout=wait),
            })
            keys.append((won.key, won.value))
        return keys

    assert run(body)[0] == [("short", None), ("approved", False), ("short", None)]


def test_a_failure_wins_a_race() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        won = yield race(state, ctx)
        with pytest.raises(ActivityFailed, match="no funds"):
            won.result()
        return won.key, won.succeeded

    assert run(body, lambda env: env.register_activity("charge", refuse))[0] == ("charge", False)


def test_the_losers_go_on_and_can_be_awaited() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        won = yield ctx.select({
            "charge": ctx.schedule_activity("charge", []), "ship": ctx.schedule_activity("ship", []),
            "timer": ctx.start_timer(5), "child": ctx.start_child_workflow("invoice", []),
        })
        yield ctx.start_timer(60)
        rest = []
        for key in ("ship", "timer", "child"):
            rest.append((yield won.handles[key]))
        return won.key, rest

    result, _ = run(body, lambda env: env.register_child_workflow_result("invoice", "sent"))
    assert result == ("charge", ["ship done", None, "sent"])


def test_a_signal_during_a_race_decides_it() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        won = yield ctx.select({
            "charge": ctx.schedule_activity("charge", []),
            "approved": ctx.wait_condition(lambda: state.approved, key="approved"),
        })
        return won.key, (yield ctx.schedule_activity("ship", []))

    def prepare(env: WorkflowEnvironment) -> None:
        def charge() -> Any:
            env.signal("approve")
            return NEVER_FINISHES

        env.register_activity("charge", charge)

    assert run(body, prepare)[0] == ("approved", "ship done")


def test_a_group_in_a_race_ends_with_its_last_member() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        keys = []
        for last in ("invoice", "open"):
            both = [ctx.start_child_workflow("invoice", []), ctx.start_child_workflow(last, [])]
            keys.append((yield ctx.select({"both": both, "timer": ctx.start_timer(10)})).key)
        return keys

    def prepare(env: WorkflowEnvironment) -> None:
        env.register_child_workflow_result("invoice", "sent")
        env.register_child_workflow_result("open", NEVER_FINISHES)

    assert run(body, prepare)[0] == ["both", "timer"]


def test_consecutive_races_stay_apart() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        keys = []
        for _ in range(3):
            keys.append((yield race(state, ctx)).key)
        return keys

    assert run(body)[0] == ["charge"] * 3


# -- Groups --------------------------------------------------------------


@pytest.mark.parametrize("policy", ["settle", "propagate", "cancel_remaining"])
def test_a_group_follows_its_failure_policy(policy: Any) -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        calls = [ctx.schedule_activity(name, []) for name in ("ship", "charge", "refund")]
        try:
            outcomes = yield ctx.parallel(calls, on_failure=policy)
        except ActivityFailed as error:
            return error.exception_type, (yield ctx.schedule_activity("refund", []))
        return [outcome.succeeded for outcome in outcomes]

    result, _ = run(body, lambda env: env.register_activity("charge", refuse))
    assert result == ([True, False, True] if policy == "settle" else ("CardRefused", "refund done"))


def test_a_failed_child_keeps_its_type() -> None:
    def fail() -> None:
        raise ValueError("no invoice")

    def body(state: Any, ctx: WorkflowContext) -> Any:
        try:
            yield ctx.start_child_workflow("invoice", [])
        except ChildWorkflowFailed as error:
            return str(error)

    assert run(body, lambda env: env.register_child_workflow("invoice", fail))[0] == "no invoice"


# -- Scopes --------------------------------------------------------------


@pytest.mark.parametrize("before", [False, True])
def test_a_scope_runs_its_steps(before: bool) -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        if before:
            yield ctx.schedule_activity("charge", [])

        def inner() -> Any:
            shipped = yield ctx.schedule_activity("ship", [])
            yield ctx.start_timer(5)
            yield [ctx.schedule_activity("ship", []), ctx.start_timer(1)]
            won = yield race(state, ctx)
            return shipped, won.key

        result = yield from ctx.cancellation_scope(inner)
        with ctx.cancellation_shield():
            return result, (yield ctx.schedule_activity("refund", []))

    assert run(body)[0] == (("ship done", "charge"), "refund done")


# -- Cancellation --------------------------------------------------------


def wait(kind: str, state: Any, ctx: WorkflowContext) -> Any:
    return {
        "timer": lambda: ctx.start_timer(3600),
        "activity": lambda: ctx.schedule_activity("open", []),
        "child": lambda: ctx.start_child_workflow("open", []),
        "condition": lambda: ctx.wait_condition(lambda: state.approved, key="approved"),
        "condition with a timeout": lambda: ctx.wait_condition(lambda: state.approved, key="approved", timeout=3600),
        "group": lambda: [ctx.start_timer(3600), ctx.schedule_activity("charge", [])],
        "race": lambda: ctx.select({
            "late": ctx.start_timer(3600), "approved": ctx.wait_condition(lambda: state.approved, key="approved"),
        }),
    }[kind]()


@pytest.mark.parametrize("after", [0, 60])
@pytest.mark.parametrize(
    "kind", ["timer", "activity", "child", "condition", "condition with a timeout", "group", "race"],
)
def test_a_cancelled_run_cleans_up(kind: str, after: float) -> None:
    seen: dict[str, Any] = {}

    def body(state: Any, ctx: WorkflowContext) -> Any:
        try:
            yield wait(kind, state, ctx)
        except WorkflowCancelled as cancelled:
            assert cancelled.context is not None
            seen["reason"] = cancelled.context.reason
            seen["after"] = (cancelled.context.requested_at - ctx.start_time).total_seconds()
            seen["cleanup"] = yield ctx.schedule_activity("refund", [])
            yield ctx.start_timer(5)
            raise

    def prepare(env: WorkflowEnvironment) -> None:
        env.register_activity_result("open", NEVER_FINISHES)
        env.register_child_workflow_result("open", NEVER_FINISHES)
        env.cancel("order withdrawn", after=after)

    with pytest.raises(WorkflowCancelled):
        run(body, prepare)
    assert seen == {"reason": "order withdrawn", "after": after, "cleanup": "refund done"}


def test_a_workflow_can_end_normally_after_its_cancellation() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        try:
            yield ctx.start_timer(3600)
        except WorkflowCancelled:
            return "stopped"

    assert run(body, lambda env: env.cancel())[0] == "stopped"


def test_a_shield_holds_the_cancellation_back() -> None:
    done = []

    def body(state: Any, ctx: WorkflowContext) -> Any:
        with ctx.cancellation_shield():
            yield ctx.start_timer(60)
            done.append((yield ctx.schedule_activity("ship", [])))
        yield ctx.start_timer(60)
        done.append("too far")

    with pytest.raises(WorkflowCancelled):
        run(body, lambda env: env.cancel(after=10))
    assert done and set(done) == {"ship done"}


def test_a_cleanup_has_a_deadline() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        try:
            yield ctx.start_timer(3600)
        except WorkflowCancelled:
            yield ctx.start_timer(60)
            return "cleaned"

    assert run(body, lambda env: env.cancel(cleanup_timeout=61))[0] == "cleaned"
    with pytest.raises(WorkflowCancelled, match="the cleanup did not end in time"):
        run(body, lambda env: env.cancel(cleanup_timeout=59))


def test_what_needs_a_server_says_so() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        def inner() -> Any:
            yield ctx.start_timer(3600)

        yield from ctx.cancellation_scope(inner)

    with pytest.raises(NotImplementedError, match="against a Server"):
        run(body, lambda env: env.cancel(after=5))


# -- Values that the workflow changes later -------------------------------


def test_history_keeps_a_value_as_it_was_at_the_step() -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        drawn = yield ctx.side_effect(lambda: {"items": ["book"]})
        drawn["items"].append("pen")
        tags = {"Tags": ["new"]}
        yield ctx.upsert_search_attributes(tags)
        tags["Tags"].append("open")
        order = {"items": ["book"]}
        step = ctx.local_activity("count", [order])
        order["items"].append("pen")
        return drawn["items"], tags["Tags"], (yield step)

    result, _ = run(body, lambda env: env.register_activity("count", lambda order: len(order["items"])))
    assert result == (["book", "pen"], ["new", "open"], 1)


# -- Options of a step ----------------------------------------------------


@pytest.mark.parametrize("options", [
    {"cancellation_policy": "abandon", "schedule_to_close_timeout": 60},
    {"cancellation_policy": CancellationPolicy.WAIT_CANCELLATION_COMPLETED},
    {"queue": "gpu", "start_to_close_timeout": 5, "heartbeat_timeout": 2},
], ids=str)
def test_an_activity_keeps_its_options(options: dict[str, Any]) -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        first = yield ctx.schedule_activity("work", [], **options)
        both = yield [ctx.schedule_activity("work", [], **options), ctx.start_timer(5)]
        return first, both[0]

    assert run(body, lambda env: env.register_activity_result("work", 7))[0] == (7, 7)


@pytest.mark.parametrize("options", [
    {"workflow_id": "order-42-shipment"},
    {"parent_close_policy": ParentClosePolicy.TERMINATE, "cancellation_policy": "try_cancel"},
    {"parent_close_policy": "request_cancellation", "workflow_id": "named", "task_queue": "shipping"},
], ids=str)
def test_a_child_keeps_its_options(options: dict[str, Any]) -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        try:
            result = yield ctx.start_child_workflow("shipment", [], **options)
        except ChildWorkflowFailed:
            return "failed"
        yield ctx.start_timer(5)
        return result

    def broken() -> None:
        raise ValueError("no truck")

    assert run(body, lambda env: env.register_child_workflow_result("shipment", "sent"))[0] == "sent"
    assert run(body, lambda env: env.register_child_workflow("shipment", broken))[0] == "failed"


# -- Signals at a time ---------------------------------------------------


@pytest.mark.parametrize(("after", "winner"), [(60, "approved"), (7200, "late")])
def test_a_signal_comes_before_or_after_a_timer(after: float, winner: str) -> None:
    def body(state: Any, ctx: WorkflowContext) -> Any:
        won = yield wait("race", state, ctx)
        in_time = yield ctx.wait_condition(lambda: state.approved, key="again", timeout=3000)
        return won.key, in_time, (ctx.now() - ctx.start_time).total_seconds()

    late = winner == "late"
    expected = (winner, not late, 6600 if late else 60)
    assert run(body, lambda env: env.signal("approve", after=after))[0] == expected


def test_a_late_signal_reaches_the_next_run() -> None:
    @workflow.defn(name="chain")
    class Chain:
        def __init__(self) -> None:
            self.approved = False

        @workflow.signal("approve")
        def approve(self) -> None:
            self.approved = True

        def run(self, ctx: WorkflowContext, link: int) -> Any:
            if link == 1:
                yield ctx.start_timer(100)
                return ctx.continue_as_new(2)
            in_time = []
            for _ in range(2):
                in_time.append((yield ctx.wait_condition(lambda: self.approved, key="approved", timeout=20)))
            return in_time

    env = WorkflowEnvironment()
    env.signal("approve", after=130)
    assert env.execute_workflow(Chain, 1) == [False, True]
    with pytest.raises(ValueError, match="after"):
        env.signal("approve", after=-1)
