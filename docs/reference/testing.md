# Testing

## Locate a replay divergence

Replay a captured history against the current workflow definition and read the
authored location from the divergence report.

```python
from durable_workflow.replay_verify import verify_replay

report = verify_replay(ApproveOrder, captured_history)
location = (report.divergence or {}).get("workflow_source")
if location:
    print(f"{location['function']} ({location['file']}:{location['line']})")
```

For example, `ApproveOrder.run (orders.py:42)` identifies the yield that
disagreed with the recorded history. Use the accompanying workflow sequence
and recorded event types to confirm which command changed. The location may
be absent when there is no suspended yield, such as when the current workflow
returns before a recorded step.

## Find changed arguments

A replay test also compares the arguments of each activity, local activity and
signal to another workflow with the recorded ones. If you rename a field of the
workflow's input, an open run reads the field as empty and would give its next
activity an empty value:

```text
The arguments of activity "charge" (step 1) differ from the recorded ones (recorded -> now):
  [0].amount: 4200 -> 0
```

`Replayer.replay()` raises this as `ChangedArgumentsError`, and `verify_replay()`
reports it as drift. A replay uses the recorded result of a completed step, so a
change that you made on purpose does no harm there. Accept it by naming the
activity or the signal:

```python
Replayer(workflows=[OrderWorkflow], accept_changed_arguments=["charge"])
verify_replay(OrderWorkflow, history, accept_changed_arguments=["charge"])
```

`python -m durable_workflow.replay_verify` takes `--accept-changed-arguments charge`.

- The order of a map's keys doesn't matter, a field with `None` equals a missing
  one, and `2` equals `2.0`.
- Arguments that the test can't read, for example because it has no key for
  them, are not compared. `ReplayOutcome.arguments_not_compared` names those steps.
- A value that differs in every replay, such as `uuid.uuid4()` in workflow code,
  is reported too. Make it with `yield ctx.side_effect(...)` or in an activity.

A running worker can compare them as well, see
[Changed arguments](worker.md#changed-arguments).

## Compare how a run ends

If the history is that of a run that has ended, a replay test also compares the end:

| The run | The workflow must now |
| --- | --- |
| completed | complete with an equal result, by the rules for arguments above |
| failed | fail with the same exception type; the message may differ |
| continued as new | continue as new; the next run's arguments aren't in the history |
| was cancelled, was terminated or ran out of time | end in any way: the run didn't decide its end alone |

```text
The workflow now completes with another result (recorded -> now):
  result.total: 4200 -> 0
```

`Replayer.replay()`, `replay_history()` and `replay_history_file()` raise this as
`NonDeterministicReplayError`, and `verify_replay()` reports it as drift. If you changed
the end on purpose, put the change behind `yield ctx.patched(...)`, or test with the
history of a newer run. If the test can't read the recorded result,
`ReplayOutcome.arguments_not_compared` says so.

## Test timers, signals and cancellation

`WorkflowEnvironment` gives the run a clock of its own. The clock jumps to the next
timer, so a test of a week's wait takes no time. `after` says when a signal or a
cancellation arrives, in seconds of that clock:

```python
from durable_workflow import WorkflowCancelled, workflow
from durable_workflow.testing import WorkflowEnvironment


@workflow.defn(name="approve-order")
class ApproveOrder:
    def __init__(self):
        self.approved = False

    @workflow.signal("approve")
    def approve(self):
        self.approved = True

    def run(self, ctx, order_id):
        try:
            in_time = yield ctx.wait_condition(lambda: self.approved, key="approved", timeout=3600)
        except WorkflowCancelled:
            with ctx.cancellation_shield():
                yield ctx.schedule_activity("release-stock", [order_id])
            raise
        return "approved" if in_time else "too late"


def test_approval():
    env = WorkflowEnvironment()
    env.signal("approve", after=60)
    assert env.execute_workflow(ApproveOrder, "order-42") == "approved"


def test_nobody_answers():
    env = WorkflowEnvironment()
    env.signal("approve", after=7200)
    assert env.execute_workflow(ApproveOrder, "order-42") == "too late"


def test_the_order_is_withdrawn():
    env = WorkflowEnvironment()
    env.register_activity_result("release-stock", None)
    env.cancel("order withdrawn", after=60)
    try:
        env.execute_workflow(ApproveOrder, "order-42")
    except WorkflowCancelled:
        assert [call.name for call in env.mock_calls] == ["release-stock"]
    else:
        raise AssertionError("the run was not cancelled")
```

- **Races:** `env.register_activity_result("charge", NEVER_FINISHES)` leaves an activity
  open, so that the timer or the signal wins.
- **Time:** `WorkflowEnvironment(start_time=...)` sets the start that `ctx.start_time` returns.
- **Signals to other workflows:** `env.sent_signals` lists them, and
  `env.register_external_signal_outcome(workflow_id, "target_not_found")` refuses one.
- **Only with a Server:** cancelling a cancellation scope, or a run that waits inside one.
  The environment raises `NotImplementedError` for these. It also doesn't run updates and
  queries.

## Test failures, retries and compensation

Synchronous mock exceptions become terminal history events. The production
replayer then raises `ActivityFailed` or `ChildWorkflowFailed` at the authored
yield, so the workflow's handlers and compensation code run normally:

```python
from durable_workflow import workflow
from durable_workflow.errors import ActivityFailed
from durable_workflow.testing import WorkflowEnvironment
from durable_workflow.workflow import ActivityRetryPolicy


@workflow.defn(name="checkout-test")
class Checkout:
    def run(self, ctx):
        yield ctx.schedule_activity("reserve", [])
        try:
            return (yield ctx.schedule_activity(
                "charge", [], retry_policy=ActivityRetryPolicy(max_attempts=3)
            ))
        except ActivityFailed as error:
            yield ctx.schedule_activity("release", [])
            return {"compensated": True, "failure_type": error.exception_type}


def decline():
    raise ValueError("payment unavailable")


env = WorkflowEnvironment()
env.register_activity_result("reserve", None)
env.register_activity("charge", decline)
env.register_activity_result("release", None)
assert env.execute_workflow(Checkout) == {
    "compensated": True, "failure_type": "ValueError"
}
assert env.mock_calls[1].attempt_count == 3
assert env.mock_calls[1].status == "failed"
```

Each logical call invokes its mock once per attempt. Later workflow replays
reuse its final history event and do not invoke the old mock again. The last
attempt's error reaches the workflow when its retry budget is exhausted.
As on the Server, an activity without a policy, or with one that names no
`max_attempts`, is tried again until it succeeds. A local activity and a child
workflow run once. Non-retryable type lists match either a short error name or
its qualified Python class name.

An activity mock raising `NonRetryableError` stops immediately with
`ActivityFailed.non_retryable=True`. Its reported type is the outer
`NonRetryableError`; a supplied cause does not replace that type. Child
exceptions follow the existing workflow failure mapper. `ChildWorkflowFailed`
exposes the child class/message; the published child-history contract does not
carry an activity-style `non_retryable` field. Use the child retry policy's
type exclusions to stop retries for a named child error.

Register a child callable with
`env.register_child_workflow("credit-check", check_credit)`. It receives the
child arguments as positional arguments and can return a value or raise an
ordinary exception. `register_child_workflow_result()` still registers a
canned success. A later child result or callable registration replaces the
previous one. Missing mocks remain actionable `KeyError` fixture errors.

`env.mock_calls` contains `MockCallRecord` objects in logical execution order,
with `kind`, `name`, `run_number`, `attempt_count`, `status` and the last
observed `failure`. These observations span a continue-as-new chain and reset
on the next `execute_workflow()` call. They are test records, separate from
durable history. A later successful attempt keeps the last observed failure
available while setting the call's status to `completed`.

A mock that fails 100 times in a row isn't called again. If nothing else ends
the wait, such as a timer in a race, the test fails with a `RuntimeError` that
has the last error as its cause, and the record says `attempt_limit_exceeded`.
To test what the workflow does with an activity that failed for good, schedule
it with `max_attempts`, or raise `NonRetryableError` in the mock.
`WorkflowEnvironment(mock_attempt_limit=...)` changes the 100.

The waiting time between retries does not move the clock. Mocks must be
synchronous callables. Test retry delays, the timeouts of activities and the
recovery after a crash with a Server and workers.

## Mock a Nexus service operation

Register a result or a synchronous callable by endpoint, service and operation
name. The mock runs once for each authored call, even when later workflow tasks
replay that call. A later registration for the same three names replaces the
previous mock.

```python
from durable_workflow import workflow
from durable_workflow.errors import NexusOperationFailed
from durable_workflow.testing import WorkflowEnvironment


@workflow.defn(name="create-invoice")
class InvoiceWorkflow:
    def run(self, ctx, customer):
        try:
            operation = yield ctx.call_nexus_service(
                "billing", "invoices", "create", [customer]
            )
            return operation.result
        except NexusOperationFailed as error:
            return {"refused": error.service_error_type}


env = WorkflowEnvironment()
env.register_nexus_operation_result(
    "billing", "invoices", "create", {"id": "invoice-1"}
)
assert env.execute_workflow(InvoiceWorkflow, "customer-1") == {"id": "invoice-1"}


def decline(customer):
    raise NexusOperationFailed(
        "Payment declined", service_error_type="PaymentDeclined", reason="insufficient_funds"
    )


env.register_nexus_operation("billing", "invoices", "create", decline)
assert env.execute_workflow(InvoiceWorkflow, "customer-1") == {"refused": "PaymentDeclined"}
```

Callable mocks receive the operation arguments as positional arguments. An
ordinary exception becomes `NexusOperationFailed`, with the original exception
class in `service_error_type` and its message preserved. Raising
`NexusOperationFailed` directly also preserves its reason and typed failure
metadata. Workflow code can catch the failure and yield compensation commands.
An unmocked operation raises an actionable `KeyError` from the harness.

`call_nexus_service()` normally waits for completion and returns a
`NexusOperationResult` whose `result` contains the mocked value.
`start_nexus_operation()` normally waits for acceptance: it returns an accepted,
started operation with a synthetic service-call ID and no completed result.
Explicit acceptance waits and asynchronous modes follow the same distinction.

These mocks run in-process without service endpoints or network requests.
They do not test namespace authorization, delayed remote completion, service
retries, timeouts or cancellation. Use a real Server and service workers for
those checks.

::: durable_workflow.testing
