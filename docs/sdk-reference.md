# API reference

Every public class and function, with its arguments and errors:

- [Client](reference/client.md)
- [The client without `async`](reference/sync.md)
- [Worker](reference/worker.md)
- [Workflow and its context](reference/workflow.md)
- [Activity and its context](reference/activity.md)
- [Errors](reference/errors.md)
- [Retry policies](reference/retry_policy.md)
- [Test tools](reference/testing.md)
- [Settings from the environment](reference/env_config.md)
- [Values on the wire](reference/serializer.md)
- [External storage](reference/external_storage.md)
- [Metrics](reference/metrics.md)

## Find it by task

The guides show how to use them.

### Start and look at workflows

- <a id="python-sdk-reference"></a><a id="install"></a><a id="quickstart"></a><a id="requirements"></a>[Install the SDK and run a first workflow](index.md#first-workflow)
- <a id="duplicate-workflow-ids"></a><a id="workflow-deadlines"></a>[Start workflows, set deadlines, choose IDs](guides/client.md)
- <a id="inspect-a-runs-activities-unreleased"></a><a id="inspect-a-runs-activities"></a><a id="whole-run-histories-and-workflow-lists"></a>[List workflows, read a run's history and activities](guides/client.md#look-at-a-run)
- <a id="schedule-visibility-and-paging"></a>[Schedules](guides/client.md#schedules)
- <a id="authentication"></a><a id="environment-variables-unreleased"></a><a id="environment-variables"></a><a id="tls-trust"></a>[Settings from the environment, tokens and certificates](guides/client.md#settings-from-the-environment)

### Write workflows

- <a id="deterministic-parallel-groups"></a><a id="choose-a-failure-policy"></a><a id="features"></a>[Steps one after the other and several at once](guides/workflows.md)
- <a id="race-a-timer-in-a-selection"></a>[The first of two steps](guides/workflows.md#the-first-of-two-steps)
- <a id="name-a-child-workflow"></a>[Child workflows](guides/workflows.md#child-workflows)
- <a id="workflow-time-and-durable-waits"></a><a id="advancing-replay-clock"></a>[The time in a workflow](guides/workflows.md#the-time)
- <a id="read-the-history-budget"></a><a id="continue-on-the-promoted-build"></a>[Start again with a short history](guides/workflows.md#start-again-with-a-short-history)
- <a id="saga-compensation"></a>[Undo finished steps](guides/workflows.md#undo-finished-steps)
- <a id="schedule-origin"></a>[Know which schedule started the run](guides/workflows.md#know-which-schedule-started-the-run)
- <a id="evolve-workflow-code-with-patches"></a><a id="check-open-runs-before-removing-a-branch"></a><a id="stage-a-patch-on-a-native-task-queue"></a><a id="sdk-behaviour-flags"></a>[Change the code while runs are open](guides/workflows.md#change-the-code-while-runs-are-open)
- <a id="nexus-service-calls"></a>[Call a service with Nexus](guides/workflows.md#call-a-service-with-nexus)
- <a id="workflow-signals-queries-and-updates"></a><a id="signal-with-start"></a><a id="signal-another-workflow"></a>[Signals, updates and queries](guides/messages.md)
- <a id="reserve-cleanup-time-before-a-timeout"></a><a id="cancellation-scopes"></a><a id="cancel-a-scope-from-an-update"></a>[Cancellation, cleanup and scopes](guides/cancellation.md)

### Write activities

- <a id="retry-policy-scopes"></a><a id="activity-retries-and-timeouts"></a><a id="activity-heartbeat-refusals"></a><a id="activity-lease-renewal"></a><a id="acknowledged-heartbeat-checkpoints"></a>[Retries, deadlines and heartbeats](guides/activities.md)
- <a id="activity-execution-identity"></a><a id="provisional-activity-delivery"></a>[A key against doing it twice](guides/activities.md#a-key-against-doing-it-twice)
- <a id="local-activities"></a>[Local activities](guides/activities.md#local-activities)
- <a id="worker-sessions"></a>[Keep activities on one worker](guides/activities.md#keep-activities-on-one-worker)
- <a id="start-a-standalone-activity"></a>[An activity without a workflow](guides/activities.md#an-activity-without-a-workflow)
- <a id="activity-failure-payloads"></a><a id="activity-failure-causes"></a>[Errors and their causes](guides/errors.md)

### Values

- <a id="typed-activity-values"></a><a id="avro-payload-type-boundaries"></a>[Your own types](guides/values.md#your-own-types)
- <a id="external-payload-storage"></a><a id="set-a-namespaces-storage-policy"></a><a id="payload-size-warnings"></a><a id="workflow-task-completion-size"></a>[Large values](guides/values.md#large-values)
- <a id="avro-json-payloads"></a><a id="avro-decode-limits"></a>[Readable JSON, and limits when reading](guides/values.md#readable-json-on-the-wire)

### Test and run

- <a id="replay-captured-histories"></a><a id="test-workflows-that-call-nexus-services"></a>[Tests, and replay of recorded runs](guides/testing.md)
- <a id="poll-failures"></a><a id="compatibility"></a>[Workers](guides/workers.md)
- <a id="metrics"></a><a id="worker-interceptors"></a>[Logs, metrics and code around every task](guides/observing.md)
