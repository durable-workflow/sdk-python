# Changelog

All notable changes to the `durable-workflow` Python SDK are documented here.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.76.0]

This version needs Durable Workflow Server 3.85.0 or later.

### Changed

- **A list with a local activity and other steps ends with its first failure**, like every other list. The same goes for a
  list of local activities alone if one of them has a `cancellation_policy`. Until now both waited for all their members.
  A local activity that is running then still runs to its end first. One that waits for its next attempt doesn't get it
  any more.
- **A heartbeat no longer raises an error while the Server can't be reached.** `heartbeat()` and `heartbeat_sync()` return
  after a second at most, and the worker sends the newest heartbeat again until the Server answers. Code that caught
  `ActivityHeartbeatUnavailable` to do that itself can go.

### Removed

- `ActivityHeartbeatUnavailable`, because nothing raises it any more.

### Fixed

- **A local activity that returns in time no longer counts as timed out because another one blocks the event loop.** If an
  `async` activity called `time.sleep()`, for example, the worker saw the end of the others only afterwards, and compared
  their time limits with that time. So an activity that had its result ran again. Now the time at which the function
  returned decides.
- **A workflow that opens or cancels a scope gets on while the Server's answers take 2.5 seconds or longer.** The worker
  gave the request and the reading of the history after it 5 seconds together, and each repeat had the same 5 seconds. So
  the run stood still until the Server was faster. Now each repeat gets twice the time, also when the worker asks the
  Server whether an activity may start.
- **A slow Server no longer costs a local activity its result.** In a list or with a `cancellation_policy`, the worker
  asked the Server again between the admission of an attempt and its start, and once more between its end and the report.
  In a list, no member started before the last one was admitted. All of that counted towards the activity's time limits. So
  with answers that took a second or more, an activity that ended in time was counted as timed out and ran again, or never
  started at all. Now each one starts as soon as it's admitted, and its end is reported at once. An ordinary activity also
  starts right after its admission: the worker no longer renews the lease first, which cost one more request for each
  activity, and with `activity_processes=True` it doesn't ask again either.
- **A worker that takes longer than 30 seconds to stop keeps its tasks.** Once it was asked to stop, it no longer told the
  Server that it's alive. After 30 seconds the Server took it for dead and gave its tasks to another worker: a local
  activity ran twice, and an activity in a worker session, or a local one with a single attempt, failed while it was
  still running. Now the worker reports until its last task has ended, and says that it takes no new ones. Only then it
  signs off.
- **An activity outlasts a short outage of the Server.** An activity that sent a heartbeat while the Server was away for a
  few seconds failed, unless it caught the error. With a `heartbeat_timeout`, a single lost heartbeat could end the attempt.
  A local activity with a `cancellation_policy` or in a list was stopped, and the workflow task began again, so an activity
  with one attempt failed and others ran twice. Now all kinds of activities go on, and the worker repeats its requests
  until the Server answers or the lease is over.
- **Clocks that differ no longer cost a step.** With several Servers behind one address, or on a worker machine whose clock
  is wrong, the worker took a lease or a time limit for over that wasn't. An activity with a `heartbeat_timeout` or in a
  worker session was then dropped before its function ran, and its run waited until the lease of several minutes was over
  or failed. With `activity_processes=True` on a machine whose clock was ahead by more than the lease, no activity ran at
  all. Local activities with a `heartbeat_timeout` were affected too. Now the worker measures each lease and limit only
  against the Server's time in the same answer, and counts it down on its own monotonic clock. Differences of a few
  seconds still count against start-to-close limits that come from the namespace's default.
- **The cleanup of a cancelled scope no longer gets lost if the scope around it, or the run, is cancelled soon after.** It
  happened if the step that the workflow waited for had ended between the two requests, for example while no worker ran.
  The workflow then got only the outer cancellation, and the inner scope went on with the step's own end. Now it gets the
  inner cancellation at that step, and the outer one at its next step.
- **A local activity that ends shortly before its time limit keeps its result.** This is about local activities with a
  `cancellation_policy` or in a list. If the limit passed while the worker was still reporting the end, the workflow task
  failed, and the result was lost, also for the others in the list. The function was also stopped early by the time that
  the worker's requests took. And if the limit passed before the function had even begun, the workflow task failed too. Now
  the Server alone decides whether the time is up, and the workflow gets the timeout.
- **A worker session outlasts a pause between two activities.** The worker renewed the session's lease only while an
  activity ran in it. After a pause longer than `lease_seconds`, 120 by default, another worker could get the next
  activity, without the file or the model that the first one holds. With `allow_reacquire_after_failure=False`, the
  activity never started. Now the worker renews the lease until the workflow ends, the session is closed or its
  `ttl_seconds` are over.
- **A local activity whose time is up at the Server a little earlier than at the worker no longer stops the others in its
  list.** If the worker asked in that short time, it took the whole workflow task as lost, and the others ran again. Now
  only this one has ended.
- **A list with local activities right after an update no longer makes the run stand still.** If a run handled an update
  while it waited, and the workflow's next step was such a list, every workflow task failed with
  `NonDeterministicReplayError`. Runs that stand still for this reason go on with this version.
- **An update is answered before the next attempt of a local activity starts, not after it.** This was so for a local
  activity with a `cancellation_policy` or in a list. An update that arrived before an attempt got its answer only when
  the attempt was over, and if the worker died in it, the update's handler ran again. Now the worker sends the answers
  first, before the first attempt too. If the update cancels a scope, a run on Server 3.84.0 can stand still, so update
  the Server to 3.85.0 first.
- **A single local activity right after an update runs at once again**, without asking the Server first. In
  `ctx.cancellation_shield()`, the Server stopped it if the run was cancelled meanwhile.
- **Another step's end no longer makes a healthy workflow task fail** while a local activity waits for its next attempt.
  This is about local activities with a `cancellation_policy` or in a list. The worker now reports that the workflow
  waits, and the attempt starts when it's due. In a list, the other local activities run meanwhile.
- **A race with a wait that has no time left takes the run's cancellation while that wait is open.** If the run was
  cancelled at that moment, every workflow task failed, and the run stood still. A scope's cancellation did arrive there
  since 2.75.0. Server 3.84.0 ends such a wait as soon as it's open, so no run has been seen in this state.
- **A cancelled scope no longer waits for a step from outside.** If a workflow kept the loser of a race, opened a scope
  and awaited the loser in it, it got the scope's cancellation only when the loser had ended. Now it arrives at once, at
  that await. The step goes on, and a later await outside the scope, or in a shield in its cleanup, gives its own end. If a
  scope with `shield_parent=True` awaits the step, the cancellation of a scope around it or of the run comes after that
  scope, and the await gives the step's own end.
- **Half an emoji in a local activity's error no longer makes the run stand still.** Cutting a text, as in `text[:100]` on
  text that came as UTF-16, can leave half a character, which a request can't hold. If such an attempt failed, a later one
  succeeded and the workflow then opened a cancellation scope, the worker couldn't record the activity. Each new try of the
  workflow task ran it again. Now a question mark takes the place of that half, in each report of an error.
- **A failing local activity no longer stops the others in its list.** This is about lists that also hold other steps or
  a local activity with a `cancellation_policy`. If a member failed and was to get another attempt, or if its time was up,
  the worker stopped the members that were still running. They ran a second time after more than a minute, and one with
  a single attempt counted as failed, although nothing was wrong with it. Now the worker lets them end and records them
  first. So the next attempt of the one that failed also begins only after that.
  If two members get another attempt at the same time, the second one still loses its error and waits for more than a
  minute, or the run stands still. That needs a change in the Server, which this version is ready for.
- **A local activity whose function hangs past its time limit no longer keeps the workflow waiting for its lease.** This
  is about local activities with a `cancellation_policy` or in a list with other steps. Python can't stop such a
  function, unless it's a coroutine. The worker gives it five more seconds, writes a line to the log, and goes on without
  it.
- **A run that is cancelled while a local activity in a list waits for its next attempt no longer stands still.** If one
  of these lists had a member that had failed, every workflow task failed with "prepared cleanup requires
  the canonical cancellation delivery".
- **A history whose times aren't in order no longer makes a cancelled run stand still.** With several Servers behind one
  address, an event can have an earlier time than the one before it. If that was a step of a scope's or the run's
  cancellation, every workflow task failed. The events' sequence numbers already say what came first, so the worker no
  longer compares their times.

## [2.75.0]

This version needs Durable Workflow Server 3.84.0 or later, like 2.74.0.

### Changed

- **A step that its scope's cancellation found open gives the workflow that cancellation at each await.** Until now it
  depended on how the step ended and on the moment: the workflow could still get the step's result, or its failure, at a
  later await. The step at which the workflow gets the cancellation counts as open, and the cancellation of the run does
  the same. Any other step that had ended by itself before keeps its result or its failure.
- **A call that the SDK refuses always fails the workflow task, and the run waits for corrected code.** Until now a wrong
  option, a race without members or a condition in a group raised an ordinary error in the workflow. Without an `except`
  block the run failed for good, and with one it went on without the step. Now it makes no difference what the code does
  with the error. The reason names the call, its line and the wrong value, and with payload protection on, the value
  stays in the worker's log. A step that protection doesn't cover fails the task like this, too. An update handler that
  makes a wrong call still fails only its update.
- **The duration of a timer and the time limit of a wait take any number.** `ctx.start_timer(1.5)` was refused, and
  `ctx.sleep(1.5)` was rounded up. Now both round up, and so does the `timeout` of `ctx.wait_condition(...)`. A number
  below 0 counts as 0. Infinity and NaN are refused.
- **A list in a race takes only child workflows.** `ctx.select()` also took lists with activities, timers or conditions,
  which the Server refuses at every attempt. Now the call itself is refused, and the reason names the member. A
  `ctx.parallel()` group in a race made the whole run fail. It's refused too: use a plain list.

### Fixed

- **A race without time in a cancelled scope no longer stops the run.** When the code had just cancelled its own scope and
  then raced a step against a condition with a time limit of 0, as it does when a deadline has passed, every later workflow
  task failed or was refused. Now the workflow gets the scope's cancellation there, as at the same wait without a race.
- **A worker that stood still no longer leaves its activity lying.** A worker has to confirm an activity before it runs it.
  If the process stood still right after it had asked for that, for longer than the Server reserves the activity, it gave
  the activity up, although the Server had started the attempt. Nobody ran it until its lease of 5 minutes ended. With
  only one attempt allowed, it failed without ever having run. Now the worker asks again until the Server answers.
- **A NUL character in the reason of a scope's cancellation no longer stops the run.** The Server refuses such a reason,
  and with it every workflow task of the run, so other updates got no answer either. An update handler that passes on a
  text from outside could do that. Now the SDK refuses the call: in an update handler, only that update fails. Half an
  emoji, as after a text was cut, is refused there too.
- **A run that waits because of a text with half an emoji now has its reason on the Server.** In the name of an activity
  or a task queue, for example, the worker couldn't send such a text at all. Only its log said so. Now the workflow task
  fails with the reason, which names the field.
- **A signal or an update now finds the workflow where it waits.** A workflow went past a step that ends in the same
  workflow task, such as a side effect, a memo, a local activity, a condition that was already true or the start of a
  cancellation scope. Then it waited for a step that was already open. Handlers of messages that arrived there still saw
  the workflow as it was before. An update that cancels the scope in which the workflow waits could therefore not find
  the scope, and failed or did nothing. This began with 2.72.0.

## [2.74.0]

This version needs Durable Workflow Server 3.84.0 or later. **Update the Server first:** a worker of this version doesn't
start with an older one, and says why. Its runs wait until a worker can start.

Most of the faults below were about the cancellation of scopes, runs and races at an unlucky moment. Random workflow
programs found them while their workers were stopped, killed and frozen.

### Fixed

- **A run no longer stands still if its scope is cancelled after a group that ran in a race failed.** That is a list of
  child workflows in `ctx.select()` that lost the race, or won it, and that the workflow awaits with its handle. If one
  of the children has failed, the workflow goes on with that failure. But the worker delivered the cancellation at the
  handle, which the Server refused with `cancellation_delivery_sequence_mismatch` or
  `cancellation_delivery_not_eligible`. If the cancellation was already there, a later replay failed with `scoped
  delivery changes its original call kind or range`, for a run that is cancelled as well.
- **A run no longer stands still if a member of a race starts late in a cancelled scope.** Such a member starts only when
  the workflow awaits it: the condition that lost, or the other member if a condition was already true. If the workflow
  had left the scope by then, and its cancellation had reached a child workflow that was still open there, the worker
  tried to start the member in the cancelled scope. The Server refused that, and each later task did the same. The
  workflow now gets the scope's cancellation.
- **A run no longer stands still if it is cancelled just after the workflow cancelled and left a scope.** It happened if
  that scope was inside another one, and a child workflow in it was still open. The worker delivered both cancellations
  at the child, and after that no worker could read the run's history: each workflow task failed with `scope delivery
  changes its original prepared boundary`. The child now gets one cancellation. A run that already has both in its
  history can't go on: end it and start it again.
- **A run no longer stands still if a group with `on_failure` is cancelled with its scope and another group follows.** If
  the later list of steps had no `on_failure`, each workflow task after that failed with `workflow skipped or crossed
  its original scoped cancellation boundary`. A run that stands still like that goes on once a worker of this version
  takes it.
- **A run no longer stands still if its scope is cancelled while the workflow reads the winner of a race.** That is a
  member of `ctx.select()` that has already ended, awaited as in `yield race.handles["work"]`. Each later workflow task
  failed with `the committed winner has no terminal member history`. The run's cancellation at that place did the same.
  The workflow gets the cancellation there, and can wait for the member again in its cleanup, which returns its result.
  A run that stands still like that goes on once a worker of this version takes it.
- **A run no longer stands still after scopes inside each other are cancelled from the inside out.** It took at least
  three: if two inner ones were cancelled together, and the outer one later, each workflow task failed with
  `overlapping subtree deliveries require their qualified replay consumer`. The run's cancellation instead of the outer
  scope's did the same. A run that stands still like that goes on once a worker of this version takes it.
- **A run no longer stands still after a race in the cleanup of a cancelled scope.** An activity with a timer as its time
  limit is such a race, in `ctx.select()`. If the cleanup ran in the scope itself, in a `ctx.cancellation_shield()`, or
  around it in another scope that was cancelled too, no worker could replay the run once both members of the race had
  ended. Each workflow task then failed with `cancellation_scope_cleanup_changed`. A run that stands still like that goes
  on once a worker of this version takes it. Groups, and a cleanup outside of all scopes, were all right.
- **A run no longer stands still if a step gets the cancellation of its scope again, and the scope's own cleanup has a
  timer.** That is a step that the workflow starts after it caught the cancellation, or a condition that lost its race,
  awaited there. The replay took the timer of the cleanup for that step, and each workflow task failed with
  `cancellation_scope_cleanup_changed` or with a timer where the code waits for a condition. Cleanup outside of the
  scope was all right. A run that stands still like that goes on once a worker of this version takes it.
- **Waiting again for a condition that lost its race always starts its time limit anew.** That is `yield
  first.handles["approved"]` after `ctx.select()`. If the first time limit had already passed, the wait ended at once
  as timed out. And if it passed just while the worker began the new wait, the run stood still: each workflow task
  failed with `NonDeterministicReplayError`. A run that stands still like that goes on once a worker of this version
  takes it. A condition that is already true still returns `True` at once.
- **A worker that had to stop an activity signs off at the Server.** If a task ran longer than `shutdown_timeout`, the
  worker stopped it, but had no time left to remove its registration, and `run()` ended with an error. The Server then
  kept the worker's other tasks until their leases ended. The worker now has up to five seconds more for it. It still
  doesn't sign off while a thread of a stopped activity runs, and that now also holds for local activities: another
  worker can't start the activity again before the lease ends.
- **Two cancellations in scopes inside each other no longer get in each other's way.** The workflow cancels a scope and
  leaves it while a child workflow in it is still open. If the run was cancelled just then, the worker began to deliver
  the run's cancellation before the scope's had ended, and the Server refused it with
  `cancellation_scope_descendant_delivery_pending`. The workflow task failed, and the run went on only with its next
  attempt. The worker now ends the first delivery before it begins the next one.
- **A mistake in a dropped workflow no longer fails a task of another run.** A `finally` block that has
  `if ctx.patched("x"):` without `yield` could run late, while the worker replayed another run, if an object of the
  workflow kept its own generator. Python's garbage collector ends such a generator at any time. The other run's task
  then failed with `StepNeverYielded` and was tried again. Nothing else that such a block does reaches another run.
- **No workflow task fails any more if a run is cancelled while the worker delivers the cancellation of a scope.** The
  task failed with "workflow cancellation observation is malformed", and the run went on with the next one.

## [2.73.0]

This version needs Durable Workflow Server 3.84.0 or later. **Update the Server first:** a worker of this version doesn't
start with an older one, and says why. Its runs wait until a worker can start.

### Changed

- **With payload protection on, the text of an error stays in the worker**
  ([durable-workflow/.github#1095](https://github.com/durable-workflow/.github/issues/1095)). An error often quotes the
  value that it is about. The Server now gets the error's type and a fixed sentence. The message, the causes and the
  stack trace are in the worker's log. If your workflow or client reads the message of a failed activity, workflow or
  update, go by its type instead. Nothing changes without payload protection. See
  [Errors stay in the worker](docs/guides/payload-protection.md#errors-stay-in-the-worker).

### Fixed

- **A workflow with a bare `except:` in a loop no longer stops its worker.** After each task, the worker drops a waiting
  workflow, and Python tells the code to end with `GeneratorExit`. A bare `except:` catches that too, and so does
  `except BaseException:`. A loop that only logs there and tries again went on each time, and the worker told it to end
  forever, so none of its other runs went on. It does so at most 100 times now. Python then prints
  "generator ignored GeneratorExit": write `except Exception:` in such a loop.
- **An ordinary error in a workflow task no longer counts as a difference from history.** The worker now tells the Server
  which of the two it is. Until now, the Server guessed it from the error's text, and could mark a run as
  blocked for replay, with up to five minutes between the tries, although the code only sent a value that can't be encoded.
  Every failed workflow task has a reason now, also one whose start input can't be read (`payload_type_mismatch`) or
  whose workflow type isn't registered (`workflow_task_failure`). In each case, the run goes on by itself once a
  corrected worker is there.

## [2.72.0]

This version needs Durable Workflow Server 3.84.0 or later. **Update the Server first:** a worker of this version doesn't
start with an older one, and says why. Its runs wait until a worker can start.

### Changed

- **A workflow can pass on large values.** With external payload storage, the arguments of a child workflow, of
  `continue_as_new()` and of a signal to another workflow may now have more than 2 MB. Until now, they failed the
  workflow task ([durable-workflow/server#2341](https://github.com/durable-workflow/server/issues/2341)).
- **A search attribute is sent as written.** The SDK no longer takes the space around a date, or around a text that is too
  long with it, out of the value. If the Server refuses a value, the run waits, its description names the attribute and
  the reason, and it goes on with corrected code. An open run that recorded a date without the space that its workflow
  writes can't go on: write the date without it.

### Removed

- **Storage drivers for S3, Google Cloud Storage, Azure and a local directory.** With `Client(external_storage=…)`, the
  SDK stored a large value itself and sent an `external_storage` reference. The Server refuses such a reference: with a
  large argument or result, a run stood still, and a start failed with `ExternalPayloadUnsupported`.
  - **What to do instead:** let the Server store large values, as in
    [Large values](https://python.durable-workflow.com/guides/values/#large-values). It's a setting of the namespace, and
    the SDK needs none. Take `external_storage` and `external_storage_threshold_bytes` out of your code.
  - These arguments are gone: `external_storage` and `external_storage_threshold_bytes` of `Client`,
    `Client.complete_activity_task()`, `Client.complete_query_task()`, `Worker`, `commands_to_server_commands()` and
    `to_server_command()`; `external_storage` and `external_storage_cache` of `Replayer.replay()`, `workflow.replay()`,
    `query_state()`, `validate_update()`, `WorkflowContext`, `InvocableActivityHandler`, `serializer.decode_envelope()`
    and `serializer.decode_envelopes()`; `external_storage_cache` of `Worker`. `external_storage_cache` of `Client` stays.
  - These names are gone: `ExternalStorageDriver`, `LocalFilesystemExternalStorage`, `S3ExternalStorage`,
    `GCSExternalStorage`, `AzureBlobExternalStorage`, `external_storage_driver_from_policy`, `ExternalPayloadReference`,
    `EXTERNAL_PAYLOAD_REFERENCE_SCHEMA`, `store_external_payload`, `fetch_external_payload`, `delete_external_payload`,
    `external_storage_envelope`, `serializer.external_storage_envelope_many` and the exception
    `RuntimeCapabilityUnsupported`.
  - If a history still has an `external_storage` reference, the SDK says so in the error: it can't read the value.
- **`RunOfAnEarlierRelease`** and the check behind it. Only runs that began before Server 3.77.1 raised it. The hints to
  SDK 2.64.0 in two other error messages are gone, too.
- **`payload_reference` of `WorkflowStreamAppendItem` and `WorkflowStreamItem`**
  ([durable-workflow/server#2341](https://github.com/durable-workflow/server/issues/2341)). Server 3.84.0 refuses a
  reference in a stream item, and a workflow that sent one would stand still. The item's value goes into `payload`. If you
  kept a reference of your own in this field, put it into `payload`, too.

### Fixed

- **A local activity ran again and again behind a step that the Server refuses**
  ([durable-workflow/.github#1089](https://github.com/durable-workflow/.github/issues/1089)), for example behind a search
  attribute that is too long. The worker ran it before the Server had seen the step, and the refusal left no record of it.
  Now the Server accepts such a step first. This costs two more requests for each local activity with a new search
  attribute, memo or similar step in front of it. Local activities in a row, also with side effects and patches between
  them, need no more requests than before.
- **A refused list with local activities now says why.** The Server's reason was left out of the failed workflow task.
- **A query and a workflow task that read large values at the same time.** Both use the cache of the client, each in its
  own thread. One could take a value out of the cache while the other looked it up, and the query or the workflow task
  failed with a `KeyError`.
- **A replay test accepted a workflow that ends in another way than the recorded run**, for example with another
  result, or that takes one more step before its end, for example a wait for a condition that already holds. It now
  fails, see [Compare how a run ends](docs/reference/testing.md#compare-how-a-run-ends). A worker isn't affected: it
  never replays a run that has ended to go on with it.
- **`replay_history_file()` couldn't read an exported history** and raised `KeyError: 'events'`, although the testing
  guide shows it with one. It and `replay_history()` now take every form of a history that `Replayer.replay()` takes,
  and compare arguments as that does.
- **After a restart of the Server, a worker logged "Check proxy and HTTP timeout budgets"** for each kind of poll, just
  before the message that it lost the Server. The advice now comes only if something cuts polls again and again while
  the Server answers.

## [2.71.0]

### Removed

- **Staged workflow patches, logical turns and SDK behavior flags**
  ([durable-workflow/.github#1043](https://github.com/durable-workflow/.github/issues/1043)). With staged patches, a run
  could stand still for good, and `patched()` could return `False` without a word.
  - **If you never used `supported_patch_ids`,** nothing changes. `ctx.patched()`, `ctx.deprecate_patch()` and
    `ctx.get_version()` need no option, and a run keeps the branch that its history has.
  - **If you used it,** let the open runs of that task queue finish first, and then take the option out. If the Server
    has `DW_WORKFLOW_TURN_ENROLLMENT` on, a run that is still open waits from then on, without a message: the Server gives
    it only to workers with the option.
  - These names are gone: `supported_patch_ids` of `Worker` and `Client.register_worker()`, `staged_patch_ids` of
    `Replayer.replay()` and `workflow.replay()`, `tracked_turns` of `workflow.replay()`,
    `Client.tracked_workflow_task_history()`, and the exception `UnsupportedSdkBehaviorFlag`.
  - These arguments of `Client` served only these features and are gone, too: `worker_protocol_version` of
    `poll_workflow_task()`, `poll_workflow_task_response()`, `complete_workflow_task()`, `fail_workflow_task()` and
    `workflow_task_history()`, and `registration_token` of `approve_update_validation_task()` and
    `reject_update_validation_task()`. The client sends the registration token by itself.
  - `export_history()` no longer has `schema_version`; leave it out. Version 3, which lists logical turns, was the reason
    for it. `verify_bundle()` and `Replayer` don't take such exports any more. `Replayer` also refuses a portable export
    that lists turns, and says why. Use 2.70.0 for those.
- **`AvroNotInstalledError`.** Nothing has raised it since 2.70.0.

### Fixed

- **Too many or too large steps in one workflow task no longer end the run.** More than the Server takes at once (32 MB or
  5,000 events by default) failed the run for good. Now the workflow task fails with the size and the limit, and the run
  goes on once the workflow's code is corrected. A local activity that ran in that task doesn't run again
  ([durable-workflow/.github#1061](https://github.com/durable-workflow/.github/issues/1061)).
- **Local activities at once may have more results than fit into one request.** Such a run failed, for example with 22
  results of 1.5 MB. Now the worker records them in parts.

## [2.70.0]

### Changed

- **Values are encoded several times faster**, large ones as well as small ones. The bytes stay the same.
- **`fastavro` is no longer needed.** The SDK writes and reads its Avro payloads itself, encrypted ones too. If your own
  code uses `fastavro`, add it to your dependencies. `AvroNotInstalledError` is still there, but nothing raises it.

### Fixed

- **A task no longer waits until its lease ends when the answer of its poll got lost.** If the Server couldn't be reached
  for a moment after that, the worker polled with a new request ID, and the Server held the task for the old one. Now
  the next poll repeats the ID until an answer arrives, and gets the task at once
  ([#824](https://github.com/durable-workflow/sdk-python/issues/824)).
- **Values with up to 1,024 nested lists and maps now work everywhere.** Above about 500 levels, a workflow that recorded
  or returned such a value, or passed it on, stood still, because its task failed with `RecursionError` each time. The
  client couldn't read such a run either. One level more is refused with a clear error: a client's call raises it, an
  activity fails for good, and in a workflow only the task fails, so the run goes on once the code is corrected
  ([#823](https://github.com/durable-workflow/sdk-python/issues/823)).
  On Python 3.10 and 3.11, the client can still read only about 980 levels, because Python's own JSON reader stops there.
- **A run with many large results needs much less memory.** For each workflow task, the worker decoded all recorded
  results and held them until the task ended. With enough of them, it could run out of memory again and again, and the
  run could stand still. Now a result stays encoded until the workflow gets it
  ([#828](https://github.com/durable-workflow/sdk-python/issues/828)). Two things change with that: a damaged result
  fails the workflow task when the workflow reaches its step, and no longer before the workflow's code starts. And a
  workflow that changes the result of a race's member gets the recorded one when it reads it again.

## [2.69.0]

### Changed

- **A query and an update validation read the run's history like a workflow task**
  ([server#2345](https://github.com/durable-workflow/server/issues/2345)): page by page, however large the history is.
  With `sticky_cache_capacity`, a worker that still has the run reads only the events after the ones that it has.
- **Many short local activities in one task are much faster.** Between two of them, the worker renews the task's lease at
  most once a second, and it no longer copies or reads all earlier steps for each one. A cancellation that arrives
  between two of them reaches the workflow within about a second.

### Fixed

- **A workflow task replays only the events that it was given.** If the run got a new event while the worker read the
  history's pages, the workflow saw that event too early.
  The same goes for the history that the worker reads again after a checkpoint or a cancellation in the middle of a task.
- **A worker that can't read the whole history never answers a query or approves an update.** It reports the failure
  as its own, and not as the validator's rejection.

## [2.68.0]

**This release needs Durable Workflow Server 3.83.0 or later.** Stop the workers, update the Server, then start the
workers with this release. A worker doesn't start with an older Server and says which version it found:

```text
This SDK needs Durable Workflow Server 3.83.0 or later. The Server at http://localhost:8080 is 3.82.0.
```

### Fixed

- **`Client.append_workflow_stream()` no longer loses items.** With external payload storage, an item over the storage's
  threshold could be lost: the client sent a reference, and the Server deleted the stored value after a while. Now every item
  goes inline. An append can have as many bytes as one payload, 2 MB by default, and more raises an error that names the
  limit.
- **A payload with too many values no longer stops a run for good**
  ([.github#1058](https://github.com/durable-workflow/.github/issues/1058)). A worker reads at most 1,048,576 values and
  map keys from one payload, but it wrote more, and then no worker could read the history. Now the encoder keeps the same
  limits, those of `set_avro_decode_limits()` included. A value of the workflow's code fails the workflow task, and the run
  goes on with corrected code. A client's call raises `AvroDecodeLimitExceeded`. The limit of 1,024 levels
  holds in the encoder, too, also in a program that has raised Python's recursion limit.
- **An activity whose result can't be encoded fails with `ActivityCodecError`.** The worker only logged a warning, so the
  Server started the activity again when its lease had ended.
- **A heartbeat whose details can't be encoded raises `ActivityFailure` with the type `ActivityCodecError`**
  ([.github#1058](https://github.com/durable-workflow/.github/issues/1058)), before anything is sent. The activity ran again
  without end before, because the error was an ordinary one, such as a `ValueError` for a `NaN`. Now it fails for good, or
  goes on if it handles the error. Details nest at most 16 levels and otherwise have the types and limits of a payload,
  without `bytes`. A tuple and a key that is no string are refused, because the next attempt read a list and a string in
  their place.
- **A value that is too large no longer stops a run** ([.github#1060](https://github.com/durable-workflow/.github/issues/1060)).
  The Server takes 2 MB for one encoded value by default, and 262,144 bytes for the answer to an update or a query. The
  errors name the size and the limit, and mention external payload storage where it helps.
  - An activity whose result is larger fails once with `ActivityResultTooLarge`, a local one too. Before, the worker
    couldn't report the result, so the activity ran again when its lease ended.
  - A heartbeat that is larger raises `ActivityFailure` with the type `ActivityCodecError`. The heartbeats of a local
    activity may have 16 MB together.
  - A local activity can send any number of heartbeats. The Server takes 1,000 for all its attempts, and the 1,001st made
    it fail for good. Now the newest one then takes the place of the attempt's last one.
  - A workflow task that reports a failure may have the Server's full 32 MB. The worker applied its limit of 1 MB for a
    failure report to the whole task, so a local activity that failed after one with a large result stopped the run.
  - When a workflow task has done more than 2 MB that isn't recorded yet, or its steps make more than 1,000 events, the
    worker records it before the next local activity runs, and goes on in the same task. The Server writes at most 5,000
    events at once by default.
  - A local activity doesn't run if its arguments, or a step before it, are too large. It couldn't be recorded and ran
    again with every try. Now the task fails first. Arguments that have to go to the storage are stored before the
    activity's code runs.
  - An update whose answer is larger fails with the type `UpdateResultTooLarge`, and the run goes on.
  - The answer to a query had only half of the limit, because the worker sent it twice.
  - Any other value of the workflow fails the task with the reason `payload_encode_failed`, and the run goes on with
    corrected code.
- **With external payload storage, runs no longer stand still** where the Server takes a payload only inline: the arguments
  of child workflows, of continue-as-new and of signals to other runs, stream items, the answers to updates and queries, and
  the arguments and results of local activities in a group or a scope. The worker stored them if they were over the
  namespace's threshold.
- **If a payload can't be stored, everything that fits inline goes inline.** Before, a payload over the namespace's
  threshold waited for the storage, and a local activity in the same workflow task ran again and again meanwhile. If all
  payloads of a request fit inline, storing them may take 5 seconds. What ran before a larger payload is recorded without
  it, and no local activity starts until it is stored.
- **Storage that is set up or comes back while a worker runs is used at once.** The worker read the namespace's policy only
  once. Now it reads it again before it refuses a value.
- **A forgotten `yield` before `ctx.append_workflow_stream()`, `close_workflow_stream()` or `error_workflow_stream()` fails
  the task**, as for every other step. The items were dropped without a word.
- **A value that is nested too deeply, or can't be in a memo, no longer ends a run**
  ([.github#1058](https://github.com/durable-workflow/.github/issues/1058)). With such a value in a step's arguments, in a
  memo or in the workflow's own result, or with any value that can't be encoded in a stream item, the run failed for
  good. A workflow that handled the error went on without the step. That is a mistake in the code, so now the workflow task fails and names the step, whatever the workflow does with
  the error, and the run goes on with corrected code.
- **A run that waits for an activity to stop doesn't hold up other runs**
  ([.github#1056](https://github.com/durable-workflow/.github/issues/1056)). After a scope with a waiting activity was
  cancelled, the workflow task went on asking until the activity had stopped, and kept one of the worker's slots. Now it
  ends at once, and the Server wakes the run.
- **`scope.cancel()` reaches every step that was started in the scope**
  ([#785](https://github.com/durable-workflow/sdk-python/issues/785),
  [.github#1046](https://github.com/durable-workflow/.github/issues/1046)). A child workflow or activity that had lost a
  race, or whose group had failed, ran on unless the workflow awaited it, even after the workflow had ended. Now it's
  cancelled when the workflow waits for its next step, or before the run ends. If the run is cancelled, a shield holds that
  back as before. An awaited handle of such a step raises `CancellationScopeCancelled`.
- **A local activity doesn't run again when its workflow task fails**
  ([.github#1052](https://github.com/durable-workflow/.github/issues/1052)). After a step that was never yielded, or any
  other mistake in the workflow, each new try ran the local activities of that task again. Now the worker records them
  first, with everything before them, and the next try fails at the same place without running them.

- **A run no longer stands still after the workflow cancels its own scope in a task that answers an update**
  ([#805](https://github.com/durable-workflow/sdk-python/issues/805)). If another scope opened in the same task, the
  worker took the workflow's request for one of the update's handler, and every replay failed. Now history says whose
  request it was. This needs Server 3.83.0.
- **An update that cancels a scope no longer makes tasks fail while the cancellation of another scope waits**
  ([server#2337](https://github.com/durable-workflow/server/pull/2337)) for a child or an activity to stop. The update is
  answered after that cancellation, and other updates at once. This needs Server 3.83.0.
- **A signal that doesn't fit no longer blocks its run** ([server#2331](https://github.com/durable-workflow/server/issues/2331)).
  If a signal's arguments have the wrong number or type, or they can't be opened although the worker has the keys, every try
  of the task failed, and the right signal afterwards didn't help. Now the Server withdraws the signal, and the run goes on
  as if it hadn't come. The signature of the handler decides. The worker logs a warning with the signal's name and ID and
  the reason, never the value. If a key or a stored object is missing, the run waits, as before.
- **An encrypted query, update or signal can have any dictionary for a parameter of type `dict`.** An empty one, and one
  with a key such as `"2024"`, was refused.

### Changed

- **A value that can't be encoded after a local activity fails the workflow task, not the run.** It's the same without a
  local activity before it: the run waits, says why, and goes on once the code is corrected.

## [2.67.0]

**This release needs Durable Workflow Server 3.82.0 or later.** Stop the workers, update the Server, then start the
workers with this release. A worker doesn't start with an older Server and says which version it found:

```text
This SDK needs Durable Workflow Server 3.82.0 or later. The Server at http://localhost:8080 is 3.81.0.
```

### Removed

- **`parallel_group_policies` is gone from `Worker`, `Replayer.replay`, `replay`, `query_state` and `validate_update`.**
  Every worker runs all three policies of `ctx.parallel`. Delete the argument.
- **The capabilities `prepared_local_activities` and `prepared_local_activity_groups` need no naming any more**
  ([#796](https://github.com/durable-workflow/sdk-python/issues/796)). Every worker with workflows has them. Delete them
  from `Worker(capabilities=[...])`. `replay`, `query_state` and `validate_update` lose `prepare_local_activities`,
  `prepare_local_activity_groups` and `local_activity_cancellation_policies`.

### Changed

- **A local activity always runs in the worker's own process.** With `prepared_local_activities` it ran in a process of
  its own, so it had to be importable, and a cancelled run could end that process. Now a cancelled run cancels a
  coroutine at once, and any other function gets `ActivityCancelled` at its next heartbeat. Without heartbeats it runs to
  its end first.

### Fixed

- **`ctx.parallel` works without a worker option** ([#794](https://github.com/durable-workflow/sdk-python/issues/794)).
  A run stood still at its first `ctx.parallel`, also with the default policy, if the worker didn't name the policy in
  `parallel_group_policies`. Only a warning in the worker's log said so.
- **A run now shows why its worker can't go on with a task.** The worker dropped such a task and logged a warning, and the
  same happened after each lease. Examples are a local activity in `ctx.parallel` or `ctx.select`, and a payload that
  can't be stored. Now the task fails with the reason, and the Server tries it again after a pause that grows.
- **A list of local activities and other steps, and a local activity with a `cancellation_policy`, work without a worker
  option** ([#796](https://github.com/durable-workflow/sdk-python/issues/796)). A run stood still at them.
- **A run no longer stands still if it cancels the loser of a race right before a local activity or side effect.** This
  happened if a condition with a time limit, or one in another race, had come true in the same task. The Server refused
  the task each time with `cancellation_scope_checkpoint_sequence_mismatch`.
- **A run no longer stands still when a workflow awaits a race's loser outside of the race's cancellation scope**
  ([#790](https://github.com/durable-workflow/sdk-python/issues/790)). If the loser was a condition, the scope's
  cancellation didn't reach the wait for it, whether the workflow or an update cancelled the scope. If a condition had
  decided the race at once, every attempt of the task failed as non-deterministic.
- **Any step can stand before a local activity or a cancellation scope** ([#792](https://github.com/durable-workflow/sdk-python/issues/792)).
  Before, the run stood still if a workflow cancelled the loser of a race and opened a scope
  right after it. A local activity could run twice if a signal to another workflow, a service call or the cancellation
  of a scope or loser stood before it.

## [2.66.0]

**This release belongs to Server 3.81.0. Update both together:** stop the workers, update the Server and start the new
workers. Older workers can miss activities of a cleanup on Server 3.81.0, and this version needs that Server to clean up
after a cancellation scope.

A child workflow that lost a race in a cancellation scope isn't cancelled with the scope unless the workflow awaits it
([#785](https://github.com/durable-workflow/sdk-python/issues/785)): after `scope.cancel()`, await its handle.

### Changed

- **A cleanup around a cancellation scope runs when the whole run is cancelled, also without a shield**
  ([.github#904](https://github.com/durable-workflow/.github/issues/904)). The run's cancellation now arrives where the
  scope's `CancellationScopeCancelled` leaves the outermost scope. Before, it interrupted the next step, so the first step
  of the cleanup never started. Code that catches the error and goes on isn't interrupted any more: check
  `ctx.is_cancellation_requested` first. A run that was cancelled in a scope before the
  upgrade may fail its replay as non-deterministic.

### Fixed

- **A local activity or side effect no longer runs twice if its condition had already lost.** The workflow saw its
  condition come true in a race or with a time limit, and ran the next local activity in the same task. If another member
  had ended first, or the time was over, the Server refused the task, and it ran again. Now the end of such a condition is
  recorded before the code runs.
- **A cancelled run no longer loses a local activity in `ctx.cancellation_shield()`.** On a worker with
  `"prepared_local_activities"`, the run's cancellation stopped the activity, and the run failed. Now it ends first, and the
  cancellation comes after the shield. A list of local activities and other steps can't run in a shield, except in the
  cleanup after the run's cancellation: the task fails, and the worker's log says what to change.
- **Two different records of a task never have the same ID.** The Server would refuse the second one.
- **A cancelled run also gets its cancellation if it waits in a scope for a step that started before the scope.** Before, the
  cancellation waited until the step ended. If that took longer than the cleanup time, the run ended without its cleanup.
- **`cancel()` on a child workflow or a group of a race raises `ValueError`.** Before, the Server refused the request, and the
  run stood still. The error comes also if the member has ended. Only activities and timers can be cancelled like this. To
  cancel child workflows, start the race in `ctx.cancellation_scope()`, cancel the scope and await the member's handle.
- **A run goes on if a local activity is followed by a scope or by a wait for a step of a cancelled scope.** The task ended
  with the local activity alone, and nothing woke the run again. Now the local activity is recorded first, and the same
  task opens the scope or delivers the cancellation.
- **`scope.cancel()` reaches the steps of a scope that the workflow has left, also if it awaits them in a shield.** Before,
  the shield held the cancellation back until the step ended by itself. If the run had been cancelled too, its cleanup
  time ran out meanwhile, and the cleanup never ran.
- **A signal, query or update reaches a handler that takes its arguments with `*args` in place of `self`**, such as a
  decorator's wrapper without `functools.wraps`, a `lambda *args` or a callable object. Before, the worker declared it as a
  handler without arguments, so the Server refused every argument.
- **A run no longer stands still if it's cancelled while the workflow waits for a member of a race after the race's scope
  has ended**, for example `yield race.handles["late"]` outside the scope. It gets the cancellation there.
- **`ctx.now()` now returns the same time in a failed run and its redrive.** Workflow, query, and update-validation
  tasks now read the Server's `replay_clock` (`durable-workflow.worker-replay-clock/v1`) entry instant, and offline
  export replay reads `workflow.started_at` for ordinary runs, so entry time uses the canonical run `started_at` rather
  than `WorkflowStarted.recorded_at`. That can be up to a few milliseconds earlier. With
  `changed_arguments="block"`, a run that passed such a time to a step has to end before you update.
- **Replaying long message streams now scales linearly with message count.** `WorkflowContext._accept_message_stream`
  and `MessageStream.receive` now use an indexed `deque`-backed queue with O(1) deduplication, in-order append, cursor
  advancement, and batch pop instead of linear queue scans, repeated sorting, and front-slice deletion.
- **Queries and offline replay with an active staged patch now succeed after a group, a race, or a local activity.**
  `WorkflowTurnReplay.defers_observation` previously required a `workflow_task_turn_inputs` entry for every outcome,
  which hid group outcomes, race winners, and local activities indefinitely. It now defers only non-local outcomes that
  arrived after the last workflow turn started.
- **Queries and offline replay now succeed on a run closed before its first task when the workflow begins with a
  cancellation scope.** A run terminated, cancelled before delivery, or timed out before a worker ran its first task
  never reached the opening scope, so replay no longer treats that external closure as a non-deterministic scope change.
  Runs whose own workflow code completed, failed, continued as new, or finished cleanup without opening the scope are
  still refused.
- **Queries on a run that failed with a long error message now answer, and long query failures return an error instead
  of timing out.** Replay now matches a recorded `WorkflowFailed` message truncated by failure reporting against the
  workflow's exception, and `/worker/query-tasks/{id}/fail` reports are bounded to the Server's 32 KB failure object
  limit.
- **Awaiting the handle of a timer whose scope was cancelled ends at once instead of waiting forever.** Re-awaiting a
  selection timer handle after its cancellation scope was cancelled now raises `CancellationScopeCancelled` immediately
  (matching cancelled waits and abandoned activities), and replaying past it allows a subsequent run cancellation to be
  delivered cleanly.
- **A workflow that reaches a staged patch its worker doesn't declare says so.** The Server refused such a task before too,
  without the patch's name. The task's failure now names it, and the run goes on once a worker lists it in
  `supported_patch_ids`.
- **A worker takes the activities of a cleanup also if its poll had been open for a while.** The Server reserves an
  activity for a worker, which then confirms it. In a cancelled run that reservation can be as short as a few seconds
  from Server 3.81.0 on. The worker counted it from when it had sent the poll, which can be 30 seconds earlier, took it
  for expired and never ran the activity. Now it counts from when the answer arrives.
- **A short interruption at the start of an activity no longer costs an attempt.** If the worker's first renewal of the
  lease failed, the worker went on with the lease from the poll's answer. It counted that from when it had sent the poll
  too, so a poll that had been open for long left no time. The worker then failed the attempt without running the
  activity. With one attempt, the step was lost, for example a refund in a cleanup. Now this lease and the activity's own
  timeouts count from when the answer arrives.

## [2.65.1]

### Fixed

- **A cancelled run no longer stands still at a group that waits for all its members after one has failed.** That is
  `ctx.parallel(..., on_failure="settle")` with a failed member and another one that is still open. The worker didn't
  deliver the run's cancellation there, and it didn't accept a delivery that history already had. The fix needs Server
  3.80.0, because older Servers refuse that delivery
  ([server#2252](https://github.com/durable-workflow/server/issues/2252)).

## [2.65.0]

**Up to 2.64.0, a cancelled saga inside a cancellation scope undid nothing: refunds that it had to make never ran.** This
version undoes its steps. You are affected if a workflow uses `ctx.saga()` inside `ctx.cancellation_scope()`, and the run
or the scope was cancelled while the saga waited for a step. If the scope was cancelled while the saga was undoing its
steps, the rest wasn't undone. A saga without a scope always undid its steps.

- **Look at your cancelled runs, and at runs that went on after a cancelled scope.** What such a saga had charged or booked
  is still charged or booked. In the run's history, undo steps are missing after the cancellation, and the workflow got
  a `SagaCompensationFailed`.
- This version doesn't repair those runs: a run that went past the failed saga goes on as it was.
- A run that still waits in the saga when you update is safe. If it's cancelled later, its steps are undone.

**Runs that began before Durable Workflow Server 3.77.1 have to end, or continue as new, with SDK
2.64.0 before you update.** Runs that 2.64.0 began on Server 3.77.1 or later go on.

**A child workflow is now cancelled with its parent.** If the workflow is cancelled while it waits for a child, the child
is cancelled too, as activities are. The same happens if the child's scope is cancelled, or if another step of a group with
`cancel_remaining` fails. Before, the child ran to its end. To keep it running, pass `cancellation_policy="abandon"`:

```python
yield ctx.start_child_workflow("ship", [order_id], cancellation_policy="abandon")
```

- A child that was started with 2.64.0 or earlier runs on, because its history says so.
- A child still runs on when its parent *ends* without waiting for it. That is `parent_close_policy`, which hasn't changed.
- **With Server 3.78.0, a run can stand still** if its scope is cancelled while somebody else is already cancelling the
  child in it, and the child's cleanup takes longer than the scope's. Server 3.79.0 fixes it, and such a run then goes on.

**Workflows that wait for months:** an open run goes on after an upgrade to the next minor version. A
run that began two minor versions earlier may stop with an error. Before you upgrade, read
[Workflows that wait for months](https://durable-workflow.com/docs/deployment#long-waits).

These older runs stop:

- A run that waited for a condition, or received a signal, an update or a message of a stream, before
  the Server was updated. Its worker logs `RunOfAnEarlierRelease`:

  ```text
  This run began before Durable Workflow Server 3.77.1, and this SDK can't read what it recorded then.
  Your workflow's code isn't the reason. Let the run end with a worker on SDK 2.64.0, or continue it as
  new there, and update the SDK afterwards.
  ```

- A run in which SDK 2.63 reached a condition or a `ctx.select()` that was already decided, and one that
  wrote a search attribute with spaces around its text, or an empty one, on an earlier Server. It stops with
  `NonDeterministicReplayError`, whose message also names SDK 2.64.0.

A run that stops isn't lost. It stays open, and goes on where it was when its worker runs SDK 2.64.0 again.

- **History exports** of a Server before 3.77.1 fail the check with `integrity.checksum_mismatch` if they
  hold an empty map or a map with the keys 0, 1 and so on. Check them with SDK 2.64.0.
- **A run goes on if the cancellation of its own scope comes late.** The workflow cancels a scope, and the Server or
  the workers are away until the scope's cleanup time is over, 30 seconds by default. In 2.64.0, the run then stood
  still. With Server 3.79.0 or later it goes on, also if it stands still now. An earlier Server refuses the late
  delivery, and the worker's log says that the scope's cleanup time is over.
- **A cleanup in a scope can take longer than the scope's cleanup time.** In 2.64.0, the run stood still if a timer of
  the cleanup ended after that time. Such a run goes on, with any supported Server.
- **Workers can be replaced one by one, with one exception.** From Server 3.79.0 on, a replay can fail for a while if a
  workflow cancels a scope of its own and chooses its next step by the time that the cleanup has left, as in
  `if error.context.remaining() > 10:`. It happens if a worker with this release delivers the cancellation, and a worker
  with 2.64.0 then gets the run: it works out another time. The run goes on once a worker with this release has it
  again. The length of a timer may depend on that time: replay takes the recorded one.
- **A shield also holds back the cancellation of its scope.** If the workflow cancels a scope while a
  `ctx.cancellation_shield()` or a `ctx.saga()` in it is open, the shield's steps finish first, and the next step after
  it raises `CancellationScopeCancelled`. Before, the step in the shield was cancelled, so a refund could get lost.
  **Update the Server to 3.79.0 first.** With Server 3.78.0, a run whose shield outlasts the scope's cleanup time, 30
  seconds by default, waits until you update the Server. The worker's log says so. Nothing is lost.
- **A local activity runs in the cleanup of a cancelled scope**, in `ctx.cancellation_shield()`. 2.64.0 skipped it: the
  call raised `CancellationScopeCancelled` once more, and nothing said that the activity never ran. Runs that went on
  without it stay as they are. If a scope around the cancelled one is still open, the call is refused, as in any open
  scope, and the run waits. Use `ctx.schedule_activity(...)` there.
  **Update all workers of such a workflow:** a worker with 2.64.0 can't replay a run in which the local activity ran.
  Its log has `NonDeterministicReplayError`, and the run goes on once a worker with this release has it again.
- **A cleanup in a cancelled scope can run a timer together with other steps**, as in
  `yield [ctx.start_timer(5), ctx.schedule_activity(...)]`. In 2.64.0, the run stood still there. It also did if another
  scope around the cancelled one was open and the cleanup started anything but a timer. Such runs go on.
- **A scope can be cancelled after a scope inside it was cancelled**, by the workflow or with the whole run. In 2.64.0,
  the run stood still then. Such runs go on. The inner scope keeps its own cancellation, and its cleanup goes on. The
  next step that belongs to the outer scope raises `CancellationScopeCancelled` with the outer scope's `scope_id`. If
  one update cancels both scopes, each gets its own cancellation too; in 2.64.0, the run failed with a `ValueError`.
- **A stopping worker drops no task.** After SIGTERM, a worker with 2.64.0 could still get a task of a workflow or a
  check of an update, and did nothing with it. If the worker was busy, the run stood still until it had ended, up to 30
  seconds by default, although other workers were free. Now a busy worker does what its open polls still bring, or
  gives an activity back. It starts no new poll.
- **An idle worker stops at once,** also if it has activities. It took 2 seconds before.
- **A query is answered when the worker stops,** within the shutdown time, if it's running or the busy worker still gets
  it. Before, the worker dropped it, and the caller waited for another worker.
- **The log says why an activity didn't run.** If the Server refuses its start, the worker logs a warning with the
  activity, its run and the Server's reason, for example `activity_delivery_cancelled`. 2.64.0 logged it only at the
  level INFO, without the activity and its run.
- **`durable_workflow.errors.ACTIVITY_LEASE_EXPIRED_EXCEPTION_CLASS` is gone.** `ActivityFailed.failure_reason` says
  why a worker was lost.
- **`WorkflowEnvironment` records the type of a search attribute**, as the Server does.
- **A run says rightly whether its cleanup worked.** In 2.64.0, a run that reached its time limit inside a
  cancellation scope closed with `timeout_cleanup.outcome: "failed"`, even if its cleanup finished. A cancelled run
  counted as cleaned up even if the cleanup gave up: it cancelled a scope of its own, and the workflow ended with that
  cancellation. Now the cleanup only counts as finished if the workflow ends with the very exception that it got for
  the run's cancellation or time limit. **A `WorkflowCancelled` of your own counts as a failed cleanup**, also with
  `raise … from error`. To end the run after its cleanup, use `raise`.
- **A query answers after a run reached its time limit and its cleanup failed.** In 2.64.0, it got the error of the
  cleanup.

## [2.64.0]

**This release needs Durable Workflow Server 3.77.1 or later.** Stop the workers, update the
Server, then start the workers with this release. A worker checks the version once, when it
starts, and says what it found. Its message names 3.77.0, for which there is no image:

```text
This SDK needs Durable Workflow Server 3.77.0 or later. The Server at http://localhost:8080 is 3.76.0.
```

- **Runs that are open during the upgrade** go on if they began under 2.63. Let runs that an
  earlier release began end before you update: some of them can't be replayed any more.
- **Upgrade all workers of a task queue together.** A run that a new worker has continued can't
  go back to an older one.

These public names are gone:

| Gone | Use instead |
| --- | --- |
| `ContinueAsNewTargetUnsupported`, `ServiceOperationsUnavailable` | Nothing. The Server has these features, so nothing raises them. Remove the imports |
| `Worker(require_query_task_authority=...)` | Leave it out. The worker always requires it |
| `workflow.apply_update()` | `workflow.replay()`. It runs every update that history has applied, and `update_answers` holds the answers that are still missing |
| `Client.request_workflow_cancellation()`, `WorkflowHandle.request_cancellation()` | `Client.cancel_workflow()`, `WorkflowHandle.cancel()`. To close a run at once, as `cancel()` did before, use `terminate_workflow()` or `terminate()` |
| `ParentClosePolicy.REQUEST_CANCEL`, `parent_close_policy="request_cancel"` | `REQUEST_CANCELLATION`, which lets the child clean up, or `TERMINATE` |
| `Worker(capabilities=["cooperative_cancellation"])`, also with `"timeout_cleanup"` or `"nexus_cooperative_cancellation"` | Leave them out: every worker can do it. If activities that send no heartbeats must stop when they are cancelled, set `activity_processes=True` |
| `workflow.replay()` with `allow_cancellation_scopes`, `allow_cancellation_scope_authoring`, `allow_cancellation_scope_delivery` or `cancellation_scope_capability`, and `Replayer.replay()` with `cancellation_scopes` | Leave them out |
| `workflow.replay()` with `replay_clock_entry` or `condition_resolution_task` | `task_started_at`, the start of the workflow task as a timestamp |
| `workflow.replay()` with `allow_condition_deadlines`, `allow_continue_as_new_target_build`, `allow_ordered_condition_inputs`, `author_ordered_condition_inputs`, `pending_condition_input` or `service_operations_supported` | Leave them out |
| `Replayer.replay()`, `replay_history()` and `replay_history_file()` with `replay_clock_entry` or `service_operations_supported` | Leave them out |
| `Client.complete_workflow_task(condition_wait_resolution_clock_wait_id=...)` | The command `resolve_condition_wait` with the wait's `sequence` |
| `NexusOperationResult.to_recorded_payload()` and `.from_recorded_payload()`, `NEXUS_OPERATION_RESULT_SCHEMA`, `NEXUS_OPERATION_RESULT_VERSION` | `dataclasses.asdict(result)`, if you store results yourself |
| The commands `durable-workflow-replay-conformance` and `durable-workflow-workflow-updates-conformance`, with their modules | `durable-workflow-replay-verify`, to replay your own runs |
| The environment variables `DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION` and `DURABLE_WORKFLOW_CONTROL_PLANE_VERSION` | Remove them. The SDK sends the versions that it was written for |
| `server_compatibility.json` in the package | The version in the first line of these notes |

### Changed

- **`cancel()` lets the workflow clean up.** It closed the run at once before. That is what
  `terminate()` does, and the run's status is then `terminated`. `cancel()` takes `cleanup_timeout_seconds`
  and returns the Server's answer. If the cleanup takes longer, the Server closes the run with the
  status `cancelled` and the `closed_reason` `cleanup_timed_out`. The synchronous client has it too.
  A run that no worker has picked up closes at once. A run with more than 10,000 history events does as
  well, without a cleanup. Let long workflows continue as new before that. In both cases the answer's
  `cancellation_request` is `None`.
- **`handle.cancel()` cancels the handle's own run.** If the workflow has gone on in a later run, the
  Server refuses it with `selected_run_not_current`. `client.cancel_workflow(workflow_id)` cancels
  whichever run is current.
- **Update the programs that cancel workflows together with the workers.** With Server 3.77.1,
  `request_cancellation()` of an earlier SDK gets a 404.
- **A cancelled workflow can clean up, without a setting.** After `cancel()`, the step
  that the workflow waits for raises `WorkflowCancelled`, and scopes, cancellation policies and
  `timeout_cleanup_seconds` work with every worker. A workflow without an `except` for it is
  closed as cancelled.
- **A cancelled run says when its cleanup failed.** If the workflow ends with another error than the
  cancellation, for example because a refund failed, the run's `closed_reason` is `cleanup_failed`.
  The `WorkflowCancelled` that `handle.result()` raises names the error, also in `cleanup_failure`.
  `WorkflowEnvironment` does the same. It raised `WorkflowFailed` before.
- **Activities stay in the worker's process.** A worker with `cooperative_cancellation` ran each
  activity in a process of its own. Now `Worker(activity_processes=True)` does that, and it is off
  unless you set it. Without it, a cancelled activity gets `ActivityCancelled` from its next
  heartbeat, and one that sends no heartbeats runs to its end.
- **A cancellation no longer interrupts an async activity at any `await`.** It could, when the
  worker renewed the lease before the next heartbeat. The heartbeat also raised
  `ActivityWorkerLost` in that case, and raises `ActivityCancelled` now.
- **A local activity that has begun ends before the cancellation arrives.** Its result is
  recorded, and the next step raises `WorkflowCancelled`. If it sends a heartbeat and stops
  because of `ActivityCancelled`, its own step raises.
- **A local activity without `async` runs in a thread,** no longer on the worker's event loop. It
  can use `heartbeat_sync()`, and the worker keeps its workflow task while it runs.
- **An activity without a retry policy is tried again until it succeeds.** Server 3.77.1 does that:
  after 1 second, then after twice as long each time, up to 100 seconds. Say
  `retry_policy=ActivityRetryPolicy(max_attempts=1)` for a step that must not run twice.
  `ActivityRetryPolicy` still allows 3 attempts unless you say otherwise.
- **`WorkflowEnvironment` retries like the Server.** A test whose mock always fails, without a
  retry policy in the workflow, now ends with a `RuntimeError` after 100 failures. Set
  `max_attempts` in the workflow, or raise `NonRetryableError` in the mock.
- **A condition that is already true when the workflow reaches it is part of the history,** as a
  wait that ends at once. A wait is opened once, however many signals arrive that don't end it.
- **`ctx.now()` after a condition** is the time at which the worker found it true, also when it
  was true at once or won a race.
- **Signal and update handlers run where the Server says so,** with `SignalApplied` and
  `UpdateApplied`. A workflow that reads `self` without waiting sees all messages that were
  applied before its next step.
- **A task answers all open updates and then goes on with the workflow,** where it needed a task
  for each of them before.
- **An update keeps its answer.** If its handler raises an error on replay, or would answer
  something else, the run goes on. Before, the run stopped.

- **With payload protection, a local activity, a signal to another workflow, a Nexus call, a write
  to a workflow stream or a read from a message stream ends the run.** The error says which step it was:
  `Payload protection doesn't cover local activities, so this workflow can't run one while protection is on.`
  It said `payload_envelope_unsupported` before, and an `except` in the workflow could catch it.
  Now it can't, and compensation for earlier steps doesn't run. Use an ordinary activity instead.
  Steps that a run took before you turned protection on stay valid.

- The error for a step that a group or the worker doesn't support names only the kind of step, no
  longer its arguments.

- **An error without a message says so.** `raise ValueError()` in an activity, a workflow or an update
  handler is reported as `ValueError was raised without a message.`, and no longer as `ValueError`.
  The error of a local activity keeps the spaces at the ends of its message.
- **A search attribute keeps its spaces.** Server 3.77.1 records `"  x  "` as it is written, and no
  longer as `x`, so a search for `x` may not find the run any more. An empty text is a value now. To
  remove an attribute, set it to `None`. The SDK still leaves the spaces out around a date, and
  around a text that would be too long with them.
- **A time limit, a wait or a number of attempts that isn't a whole number is refused at once,** in the
  workflow and in the client: `start_to_close_timeout must be a whole number, not 1.5`. A retry policy
  checks its numbers where you create it. Before, the workflow's task was repeated without an end.
  `60.0` and `"60"` go out as `60`. Server 3.77.1 no longer takes them as they are.

- **A worker that stops leaves its worker sessions to the next one,** with Server 3.77.1. Before, a
  run that still needed the session stood still. `WorkerSession.close()` and
  `Client.close_worker_session()` end a session for good. Their default reason is now
  `closed_by_activity`.
- **With payload protection, `heartbeat()` with details sends the heartbeat without them,** and the
  log says so once. Before, the activity failed and was tried again.

### Added

- `ActivityRetryPolicy(max_attempts=None)` for no limit, also in `ActivityRetryPolicy.exponential()`.
- The worker's log says when the next attempt of a failed activity follows, or that it was the last.
- A cancellation reaches a workflow that waits for a race or a group that includes a condition, a
  signal or a child workflow.

### Fixed

- **A run that had set a search attribute to an empty text stood still** at its next task, with
  `search_attribute_type_mismatch`. It goes on now, also if it began under 2.63.
- **A local activity could run twice when the Server was away for a few seconds.** The worker gave up
  its workflow task if a renewal of the lease failed for longer than its short retry, or if the
  completion failed after the time that the lease had at first. It now repeats every request about a
  workflow task until the renewed lease is over, also after a 503 whose reason it doesn't know.
- **A worker could stay idle after the Server had heard nothing from it for about a minute**, for
  example because the computer slept. If another worker got one of its workflow tasks meanwhile, the
  first worker never took a task again, although its process went on. You recognize it by the
  warning `worker heartbeat failed` with `worker_registration_superseded`, again and again. The
  worker now finishes the tasks that it has, registers again and goes on. With an earlier release,
  restart the worker.
- **Two worker processes with the same `worker_id` held each other's runs up**, for example two
  replicas with a fixed ID. The Server takes the report of a workflow task only from the process that
  registered last, but the other one went on taking tasks, and each of those waited for its lease to
  end. You recognize it by `lease_credential_mismatch` in the log. The process that registered first
  now stops: it finishes the activities that it runs, and `run()` raises an error that names the ID.
  Leave `worker_id` out, or give each process its own.
- **`SagaCompensationFailed` says why the compensation failed.** The message was `saga compensation
  'refund' failed after …`, without the error of the compensation. It's now `saga compensation
  'refund' failed: no funds (after …)`.
- **A query on a cancelled run failed with `workflow replay failed before query`** if the
  cancellation came through a scope, or if the cleanup still waited for an activity when its time was
  over.
- **`yield [ctx.local_activity(...), ctx.local_activity(...)]` works without a setting.** It
  failed again and again with `local groups require negotiated atomic prepared admission`. A list
  that also has other kinds of steps needs two capabilities, and the error now names them.
- **With `capabilities=["prepared_local_activities"]`, a cancelled run could lose its cleanup.** A
  local activity never ran if the cancellation came through a scope
  ([#655](https://github.com/durable-workflow/sdk-python/issues/655)) or if the cleanup had no
  `ctx.cancellation_shield()`. The worker's log said `prepared cleanup requires a shield after
  canonical cancellation delivery`. These cleanups now run.
- With `"prepared_local_activity_groups"`, a list of local activities stood still with
  `NonDeterministicReplayError` if a later member ended before an earlier one. It now goes on, also
  if it already stood still before the upgrade.
- **You can change the options of a step while runs are open:** how long a timer runs, the
  cancellation policy of an activity or a child workflow, a child's parent close policy, the
  shielding of a scope, and `on_failure` of `ctx.parallel`, except from or to `"settle"`. Before,
  a run in which this step had begun stood still with `NonDeterministicReplayError`. A step that
  has begun keeps what it began with. A run that stands still because of this goes on after the
  upgrade.
- A prepared local activity whose timeouts, retry policy or cancellation policy changed between
  two attempts never got its next attempt. It now runs with the options of its first attempt.
- A run that was cancelled just when a condition in `ctx.select()` became true stood still. It now
  gets the cancellation at its next step, also if it already stood still before the upgrade.
- `yield handle.cancel()` on a member that had ended before was sent again in every task, and a
  run that then opened a cancellation scope stood still. Nothing is sent now. Wake a run that
  stands still because of this once after the upgrade:
  `await client.get_workflow_handle(workflow_id).repair()`.
- `yield handle.cancel()` on a condition that lost its race did stop the run. It now does nothing,
  because the wait has ended.
- A run stood still when it was cancelled, or its scope was, after a race in `ctx.select` that a
  condition had won at once. The worker looked for the cancellation at the race that the workflow
  had already left. It now arrives at the step where the workflow waits, also in runs that already
  stood still.
- **A cancelled run stopped a refund, or another cleanup, that was running in a scope.** It
  happened if the run was cancelled while a `ctx.cancellation_shield()`, or a `ctx.saga()` that was
  undoing steps, was open inside `ctx.cancellation_scope()`. The shield's steps now finish first, as
  they do outside a scope. If the workflow cancels the scope itself, that still arrives in the
  shield. A run whose cleanup was stopped before the upgrade goes on from there as it was.
- **A run stood still, without its cleanup, when it was cancelled at the step right after one of
  these calls:** reading a handle of `ctx.select()`, as in `yield race.handles["shipment"]`,
  cancelling a member with `yield race.handles["deadline"].cancel()`, or `yield []`, an empty list of
  steps. The same happened if its scope was cancelled there. You recognize it by
  `NonDeterministicReplayError` with `committed cancellation call kind or range changed` or `scoped
  delivery changes its original call kind or range`, and for the empty list also by `group contains
  an unqualified member`. The cleanup now runs. A run that stood still before the upgrade goes on too,
  unless its cleanup time is over.
- **With 2.63.1, an update didn't decide a race in `ctx.select()`.** If an update made the condition
  true while the condition raced a timer, the workflow only went on when the timer fired, and the timer
  won. The same happened with a signal if a message of a stream had arrived earlier in the race.
  `wait_condition` alone was right, also with a `timeout`. The condition now wins at once. After the
  upgrade, look for runs that wait in such a race although its condition is true, and send them any
  signal or update that the workflow has a handler for: the run then goes on, and the condition wins.
  `repair()` doesn't help. If the timer has already won, the run keeps that result.
- **`receive(max_items)` could lose a message.** If more messages arrived after a batch that had room
  for them, a later replay added them to that batch, and the workflow never acted on them. A batch now
  keeps its size, and a later message goes to the next `receive()`. This only concerns `max_items`
  above 1; `receive_one()` was right. A run in which it had already happened can stand still after the
  upgrade. You recognize it by `NonDeterministicReplayError` with `recorded ['ConditionWaitOpened']` or
  `condition_key_changed` at a step where the workflow reads a stream. Terminate it and start the
  workflow again with the messages that it hasn't handled. To avoid that, let runs that read batches
  finish before you upgrade.
- **A run that stood still with 2.63.1 after a race can stay that way.** It had waited for a signal that
  was already there, went on into `ctx.select()` with a condition, and got another message while the
  race was open. Its history has a `SelectionResolved` for a condition that wasn't true, followed by
  `ConditionWaitOpened` for the earlier wait. Terminate it and start the workflow again.
- A run from 2.63.1 can stand still if a signal arrived in the moment in which the worker opened a scope
  or delivered a cancellation, and you upgraded before the worker's next task for that run. It only
  concerns a run that had not waited for a condition or received a signal or an update before. You
  recognize it by `NonDeterministicReplayError` at the step after that signal. Terminate it and start
  the workflow again.
- A run with payload protection that cancelled one of its scopes stood still. The worker now sends
  the cancellation, without the reason, because nothing encrypts it.
- When the Server refuses a worker, the worker's log shows the Server's reason in words, for example
  which SDK version it needs. It showed only a code.
- With payload protection, every query and every update that you waited for raised
  `PayloadProtectionError: payload_protection_required`, although the handler had run. The client took
  the Server's placeholder for an encrypted result to be readable text. It now opens the
  encrypted result, if the answer names the workflow and the query or update that you asked for.

## [2.63.1]

**Exported history files with an empty map are accepted.** Since 3.0, the Server computes a wrong
checksum for them, so the SDK refused them, although nobody had changed them.

- **Who is affected:** anyone who checks an exported run with
  `durable-workflow-history-bundle-verify`, `verify_bundle` or `verify_bundle_json`, or replays
  it. It happens with the files of every Server from 3.0 to 3.76.0, if they hold an empty map (`{}`).
  The file of a run that has just started always does.
- **How to recognize it:** the check reports `integrity.checksum_mismatch`, and a replay ends
  with "Portable history export integrity verification failed".
- **What to do:** update the SDK and use the same file again. It needs no new export. Workers and
  runs aren't affected.

### Fixed

- Servers 3.0 to 3.76.0 compute the checksum as if an empty map were `[]`. Server 3.77.1 computes
  it over the file as it is. The SDK accepts both. A changed file still fails.
- An empty memo may be `[]`, as Servers up to 3.76.0 write it, or `{}`, as Server 3.77.1 does.

## [2.63.0]

**`ctx.now()` is the workflow's current time.** Until now it was the time the run started, for
as long as the run lasted. A workflow that compared it with a deadline never saw the time pass.

- **Who is affected:** workflows that call `ctx.now()`. Since 2.62.0 the worker warns about them
  when it starts.
- **What changes:** `ctx.now()` is the time the last step ended, on the first run and on every
  replay. `ctx.replay_now()` gives the same. `ctx.start_time` is still the start of the run.
- **Runs that are open during the upgrade** continue without a repair. If such a run has already
  taken a different path because of the old time, it keeps the old time until it ends. If it
  only passed the time to an activity, the worker can warn once about a changed argument; the
  recorded result stays valid.
- **What to do:** upgrade all workers of a task queue together. An older worker can't go on with
  a run that took a new path because of the time.

### Changed

- The time is available after every step. `ctx.replay_now()` no longer raises
  `ReplayClockUnavailable`, for example inside a cancellation scope, after a side effect or
  after a group of activities. The exception is gone: remove it from imports.
- After a side effect or a local activity, the time stays as it was.
- The cleanup time left in `WorkflowCancelled.context.remaining()` follows the same clock.
- An activity called with the wrong number of arguments fails for good, and the failure names the
  activity and the number of arguments. It was retried like any other error before.

### Fixed

- `ActivityRetryPolicy(max_attempts=...)` works with any number of attempts. From 45 attempts
  without `maximum_interval_seconds`, or 1,002 with it, the Server refused the activity with
  `invalid_activity_retry_policy`, and the run stood still. Such a run goes on after the upgrade.
  Without `maximum_interval_seconds`, the wait between two attempts now grows up to a year.

## [2.62.2]

**In `ctx.select()`, a signal made a condition win although it was false.** A workflow could
take a refusal for an approval, without any error. Upgrade all workers now.

- **Who is affected:** workflows, with every release from 2.4.2 to 2.62.1, that use
  `ctx.wait_condition(...)`, with or without `timeout`, as a member of `ctx.select()`, for
  example against a timer or a child workflow:

  ```python
  first = yield ctx.select({
      "approved": ctx.wait_condition(lambda: self.approved, key="approved"),
      "late": ctx.start_timer(3600),
  })
  ```

  Any signal decided this race for `"approved"`, also `approve` with `False` and signals that
  have nothing to do with it. The same happened to a condition that had lost its race and that
  the workflow waited for later through its handle. `yield ctx.wait_condition(...)` on its own
  isn't affected, also with a `timeout`. Updates didn't cause it.
- **How to recognize it:** in the run's history, a signal is followed by
  `ConditionWaitSatisfied` and `SelectionResolved` with `"operation_kind": "condition"`. Look at
  the value of that signal, or of the last one before it that sets the condition. If it leaves
  the condition false, the run went on as if the condition were true. The run itself shows no
  error. Runs that have already ended can be affected too.
- **What changes:** the worker evaluates the condition after every signal. While it is false, the
  race goes on, and a timer or the condition's own `timeout` keeps its original time.
- **What to do after the upgrade:** check the runs that raced a condition since you use
  `ctx.select()`. The upgrade doesn't change a race that was already decided: such a run goes on
  from the recorded winner. Races that are still open decide correctly from now on, without a
  repair. If such an open race holds a condition with its own `timeout`, that `timeout` starts
  again with every signal that leaves the condition false.
- **Upgrade all workers of a task queue together.** An older worker still decides wrongly. It
  also can't continue a run whose race went on after a signal: its workflow tasks fail with
  `NonDeterministicReplayError` until a worker with 2.62.2 takes them. For the same reason,
  don't go back to an older release while such runs are open.

## [2.62.1]

Two fixes. Upgrade the workers for both.

**A workflow that uses a step as if it were its result no longer fails for good.**

- **Who is affected:** workflows, with every release, that forget `yield` before a step whose
  result they use. 2.62.0 already handles this if `run` has no `yield` at all:

  ```python
  yield ctx.sleep(60)
  receipt = ctx.schedule_activity("charge", [order])  # `yield` is missing
  return receipt["id"]
  ```

- **How to recognize it:** the run is `failed`, with an error such as
  `TypeError: 'ScheduleActivity' object is not subscriptable`.
- **What to do after the upgrade:** such a run now stays open, and the worker logs
  `StepNeverYielded` with the step, its line and the correct code. Write `yield` there and
  restart the worker, and the run goes on. Runs that have already failed stay as they are.
  If they matter, start them again.

**A busy computer no longer costs a finished activity its result.**

- **Who is affected:** workers with `capabilities=["cooperative_cancellation"]`, which run
  each activity in a process of its own. If such a process took more than 5 seconds to exit,
  the worker dropped the finished result. It also kept the activity's slot until its restart.
  After `max_concurrent_activity_tasks` such cases it took no more activities.
- **How to recognize it:** the worker logs `callback stop remains unconfirmed`, and the
  activity runs again or times out, although it had finished.
- **What to do after the upgrade:** nothing. The restart for the upgrade frees the slots.

### Changed

- If a workflow forgets a step and then raises an exception, the text of `StepNeverYielded`
  names both. Until now it named only the step, and the exception was only in the log
  ([.github#959](https://github.com/durable-workflow/.github/issues/959)).
- The log of a failed activity starts its traceback at your code. The SDK's own lines above
  it are gone.
- If the Server isn't running or refuses the token, Python prints about 35 lines instead of
  up to 107, and the last one still says what is wrong. The errors of the HTTP client stay
  as `__cause__`, without their own frames.

## [2.62.0]

**A workflow that forgets `yield` no longer ends as completed.**

- **Who is affected:** workflows, with every release, whose `run` creates a step and has no
  `yield` at all, returns a step, or puts one into a variable that nothing reads:

  ```python
  def run(self, ctx, order):
      ctx.schedule_activity("charge", [order])  # `yield` is missing
      return "done"
  ```

- **How to recognize it:** the run is `completed`, but its history has no event for the
  step. The activity never ran, and there was no error.
- **What to do:** upgrade the workers. Such a run now stays open, and the worker logs
  `StepNeverYielded` with the step, its line and the correct code. Write `yield` there and
  restart the worker, and the run goes on. Runs that have already completed without their
  step stay as they are. If the step matters, start these runs again.

### Added

- `ctx.start_time` is the time the run started
  ([.github#957](https://github.com/durable-workflow/.github/issues/957)).

### Changed

- `ctx.now()` gives a `FutureWarning`, once per workflow, when a worker or a test
  registers it. It returns the time the run started, not the current time, and still does.
  Use `ctx.start_time` for the start, or `ctx.replay_now()` for the current time.
- A worker logs one line when it loses the Server and one when the Server answers again.
  Each kind of poll and the heartbeat used to log lines of their own. An outage that lasts
  is still repeated as an error, after a minute and then every five minutes.
- The warning that a long poll ended early comes from the second time on, because one such
  end is an ordinary restart of the Server. A proxy whose timeout is too short cuts every
  poll.
- The [portal](https://python.durable-workflow.com/) has short guides for everything the SDK
  does, with examples that run in our tests. They replace the long reference page. Its
  links still work and lead to the right guide
  ([#693](https://github.com/durable-workflow/sdk-python/issues/693)).

### Fixed

- A workflow whose `run` has no `yield` at all completed without running its steps. Now the
  workflow task fails with `StepNeverYielded`, which names the call and its line, as it
  already does for one forgotten `yield` among others. The run goes on after you correct
  the code. The same holds for a step that the code puts into a variable and never reads,
  as in `receipt = ctx.schedule_activity(...)`. Runs that completed this way still replay
  and answer queries ([.github#959](https://github.com/durable-workflow/.github/issues/959)).
- If the Server says while the worker finishes a workflow task that it doesn't know the
  worker, the worker logs only that it registers again. Servers from 3.76.0 on answer so.
  The worker used to report the task as failed as well, which such a Server refuses, and
  logged a traceback ([.github#954](https://github.com/durable-workflow/.github/issues/954)).

## [2.61.1]

**A workflow that changes the value of a side effect keeps the right value.**

- **Who is affected:** workflows, with every release, that change a list, dictionary or
  object that `yield ctx.side_effect(...)` returned before they wait for the next step:

  ```python
  cart = yield ctx.side_effect(lambda: {"items": ["book"]})
  cart["items"].append("pen")
  yield ctx.start_timer(60)
  ```

- **How to recognize it:** after the next step the change is there twice, here `book`,
  `pen`, `pen`. There was no error. History recorded the value with the change, and the
  worker then made the change again.
- **What to do:** upgrade the workers. Runs that have already recorded such a value keep
  it. If the wrong value matters, start these runs again. Until you can upgrade, change a
  copy: `cart = copy.deepcopy((yield ctx.side_effect(...)))`.

### Fixed

- History records the value of a side effect as the function returned it, and lists in
  `ctx.upsert_search_attributes` as they were at the call.
- `ctx.local_activity` passes its arguments as they were at the call, like
  `ctx.schedule_activity`. A list inside an argument that changed before the `yield`
  reached the function changed.
- A worker whose registration the Server doesn't accept any more asks for queries once a
  second. It used to ask again at once, about 20 times a second.
- `WorkflowEnvironment` runs a child workflow with an ID of its own again. With 2.61.0 a
  test of a workflow that calls `ctx.start_child_workflow(..., workflow_id=...)` fails with
  `child_workflow_id_changed`. Workers aren't affected.
- `WorkflowEnvironment` also accepts every `cancellation_policy` of activities and child
  workflows and every `parent_close_policy`. Before, any value but the default failed the
  test with `activity_cancellation_policy_changed` or `child_workflow_policy_changed`.

## [2.61.0]

**A worker registers again when the Server no longer knows it.**

- **Who is affected:** every release, if the Server starts with an empty database while a
  worker runs, for example after `docker compose down -v`, or if a computer sleeps for more
  than a day.
- **How to recognize it:** the worker runs, but takes no tasks. It logs
  `worker heartbeat failed: server returned 404` with `worker_not_registered` every minute.
- **What to do:** restart the worker, and upgrade it. From this release on it registers
  again by itself and logs one line. An activity that runs at that moment finishes
  ([.github#954](https://github.com/durable-workflow/.github/issues/954)).

**`WorkflowEnvironment` runs every kind of workflow step.** Until now it stopped with
`unsupported command` or waited until the iteration limit for steps that our own guides
recommend ([#694](https://github.com/durable-workflow/sdk-python/issues/694)).

### Added

- `WorkflowEnvironment` runs `ctx.patched`, `ctx.get_version`, `ctx.deprecate_patch`,
  `ctx.upsert_memo`, local activities, `ctx.select`, lists with a policy, conditions with
  a timeout, cancellation scopes and shields, signals to other workflows, `ctx.now()` and
  `ctx.replay_now()`.
- `env.cancel(reason)` requests the run's cancellation, so that a test can check the
  cleanup. `execute_workflow` raises `WorkflowCancelled` when the run has ended.
- `env.signal(name, args, after=60)` and `env.cancel(after=60)` arrive after so many
  seconds of the run's clock. The clock jumps to the next timer, so the test doesn't wait.
  `WorkflowEnvironment(start_time=...)` sets the start.
- `NEVER_FINISHES` as the result of an activity or child workflow leaves it open, so that
  a timer or a signal wins the race against it.
- `env.register_external_signal_outcome(workflow_id, outcome)` and `env.sent_signals`.
- `env.execute_workflow(..., workflow_id=...)` sets `ctx.workflow_id`.

### Changed

- If nothing in a test can end a wait, `execute_workflow` says at once what the workflow
  waits for. It used to run to the iteration limit.
- `WorkflowEnvironment` raises `NotImplementedError` for the cancellation of a scope.
  Test that against a Server.

### Fixed

- The text of a `ServerError` no longer contains the Server's whole capability list, which
  made log lines of about 20 KB. `error.body` still has it.
- An `ActivityFailure` that a mock raises keeps its type, and `non_retryable=True` stops
  the retries. It arrived as the type `ActivityFailure` and was tried again.

## [2.60.0]

**A race that is already decided when it begins ends at once.**

- **Who is affected:** every release, if a workflow uses `ctx.select` with a
  `wait_condition`, and the signal or update that makes the condition true arrives before
  the race begins, for example during the activity before it. `wait_condition` alone, with
  or without a `timeout`, was right.
- **How to recognize it:** the workflow reports that the time is up although the signal
  came in time, or it waits until the child or activity in the race ends. The run's
  history has `SignalReceived` before `ConditionWaitOpened` and no
  `ConditionWaitSatisfied` after it.
- **What to do:** upgrade the workers. A run that already waits in such a race goes on
  when the other member ends, or when you send the signal again.

### Added

- The worker and `WorkflowEnvironment` warn if workflow code calls `time.time()`,
  `datetime.now()`, `uuid.uuid4()`, `random.random()` or a similar function, whose value
  is another one on every replay. `NonDeterministicCallWarning` names the file, the line
  and the context's method to use instead. It appears once per call and stops nothing
  ([#684](https://github.com/durable-workflow/sdk-python/issues/684)).

### Changed

- A worker refuses a Server at its start only if it can't work with it. It no longer
  looks at `auth_composition_contract`, `control_plane.version` and
  `control_plane.request_contract`, which it never used. If the Server doesn't support
  sticky execution, the worker logs a warning and runs without its workflow cache
  ([#690](https://github.com/durable-workflow/sdk-python/issues/690)).

### Fixed

- If a condition in `ctx.select` already holds when the race begins, it wins at once, the
  first one in the list if there are several, and the race starts no member. Awaiting the
  handle of such a member starts it, and cancelling it does nothing. A race that an
  earlier release has opened replays as it was recorded
  ([.github#942](https://github.com/durable-workflow/.github/issues/942)).
- A query is answered while a failed or cancelled run is closing. For a moment after the
  last step, it was refused with status 409 and "workflow replay failed before query"
  ([#688](https://github.com/durable-workflow/sdk-python/issues/688)).

### Removed

- `parse_auth_composition_contract`, `AuthCompositionContract`,
  `AuthCompositionContractError` and the constants `AUTH_COMPOSITION_…`. They checked a
  description of how tools combine their settings, and nothing in the SDK used the result
  ([#690](https://github.com/durable-workflow/sdk-python/issues/690)).
- The module `durable_workflow.python_conformance` and the command
  `durable-workflow-python-conformance`. They described what a test runner for the
  former PHP Server had to record, and no such runner exists. To check that your
  workflow code still fits recorded runs, use a
  [replay test](https://python.durable-workflow.com/reference/testing/)
  ([.github#937](https://github.com/durable-workflow/.github/issues/937)).

## [2.59.1]

**A workflow that waits for signals no longer gets stuck or ends a wait too early
when several signals arrive at once.**

- **Who is affected:** every release, on every Server, if a workflow has more than one
  `wait_condition` that depends on signals, and one of these happens:
  - A signal arrives before the first workflow task, for example with
    `signal_with_start`, and the first wait is therefore already true.
  - Two or more signals arrive before the task that ends a wait.
- **How to recognize it:** the run stays open, and its workflow tasks fail with
  `NonDeterministicReplayError` and `condition_key_changed`, although you didn't change
  the code. Or a wait ends early without an error, because the workflow remembered a
  signal count such as `seen = self.changes`, and replay counted fewer signals.
- **What to do:** upgrade the workers. A run that is stuck goes on by itself within a
  minute. A wait that already ended too early stays ended.

### Fixed

- Replay gives a workflow task the signals and updates that it had already seen when
  it opened its next wait. It compares when they were recorded with when the task was
  leased. Before, it held them back until that wait. A run that went on after a wait
  had ended too early keeps replaying
  ([#682](https://github.com/durable-workflow/sdk-python/issues/682)).

### Changed

- The package has more keywords on PyPI.

## [2.59.0]

**A worker that stops during a short outage no longer loses the result of a finished
activity.**

- **Who is affected:** every release, when a worker is stopped while the Server is
  slow, away or under storage pressure.
- **How to recognize it:** the activity finished, but its history says
  `ActivityFailed` with the reason `worker_deregistered` or `lease_expired`. The
  worker logged `cancelled 1 task(s) after shutdown timeout`, and neither the log nor
  the error said that a finished result was lost.
- **What to do:** upgrade the workers. An affected activity ran again if its retry
  policy allowed it. If not, check whether its work is done before you start a new
  run.

**An activity can't hang silently any more because the script lacks
`if __name__ == "__main__":`.** This affects only workers with
`capabilities=["cooperative_cancellation"]`. They run each activity in a process of
its own, and that process runs your script again from the top. The activity never
ran, and the log didn't mention the script. Start your program with
`if __name__ == "__main__": asyncio.run(main())`. The worker now prints that line at
once.

**Replay tests now find a step whose arguments changed.** After a field of a
workflow's input is renamed, an open run reads the field as empty and gives its
next activity an empty value. No replay test noticed.

**A replay test that passed can now fail** with `ChangedArgumentsError`. The
message shows the step, the recorded value and the new one. If you changed the
arguments on purpose, accept it with
`Replayer(..., accept_changed_arguments=["charge"])`. Running workers behave as
before.

### Added

- `Replayer`, `verify_replay()` and `verify_golden_history()` compare the
  arguments of activities, local activities and signals to other workflows with
  the recorded ones, by the same rules as the other SDKs. `accept_changed_arguments`,
  or `--accept-changed-arguments` on the command line, names activities and signals
  whose arguments may change. `ReplayOutcome.arguments_not_compared` names the
  steps whose recorded arguments can't be read
  ([.github#879](https://github.com/durable-workflow/.github/issues/879)).
- `Worker(..., changed_arguments="warn")` logs such a step of a running workflow,
  and `"block"` holds the run. The default is `"off"`.

### Changed

- `ActivityFailed.lease_loss_reason()` recognizes a lost worker by the
  `failure_reason` that the Server records, no longer by the name of an exception
  class. A history that has only the class name is still recognized
  ([server#2114](https://github.com/durable-workflow/server/issues/2114)).

### Fixed

- A stopping worker repeats the report of a finished activity until its shutdown
  time ends, and for at least 5 seconds. A request without an answer is repeated
  after 10 seconds. If the Server never takes the report, `run()` and `stop()` log and
  raise an error that names the activity, its workflow and the last failure. A
  warning names an activity that is still running when the shutdown time ends
  ([.github#933](https://github.com/durable-workflow/.github/issues/933)).
- An activity never ran if its worker had `capabilities=["cooperative_cancellation"]`
  and the script started it without `if __name__ == "__main__":`. The activity's
  process ran the script again and started a second worker. That process now ends at
  once and prints the missing line.

## [2.58.0]

**A forgotten `yield` is now an error with its line, and a worker finishes its
running tasks on SIGTERM and Ctrl+C.** Both were silent: the step never ran, and
the running activity was lost.

**Search your workflows for steps without `yield` before you upgrade**, such as a
line with only `ctx.schedule_activity(...)`, or `if ctx.patched("..."):`. An open
run that reaches one after the upgrade stops there: its workflow task fails with
the call and its line, and the run waits.

- **To let it go on**, deploy workers with the added `yield`, or without the line.
- **An open run that already passed the place** goes on as it did, also on this
  release, as long as the line stays as it is. With an added `yield` its replay
  fails, because its history has no such step. Finish those runs first, or put the
  corrected line behind a new `yield ctx.patched(...)` and keep the old one for them.
- **Completed runs** replay as before.

### Added

- `await worker.run()` drains on SIGTERM and Ctrl+C: the worker takes no new tasks,
  finishes the running ones for up to `shutdown_timeout` seconds and returns. A
  second signal ends the process at once. A signal that your program handles itself
  is left alone. The processes of cooperative activities no longer end at a signal
  that systemd or the terminal sends to the whole group.

### Fixed

- A step that is never yielded fails the workflow task and names the call and its
  line, when its value is dropped, stands in a result or in another step's
  arguments, or is used as a condition (`ctx.patched`, `ctx.get_version`,
  `ctx.wait_condition`). The run completed without the step, with an internal
  object as its result, or always took the new branch.
- `client.get_result()`, `get_activity_result()`, `update_outcome()` and
  `worker.run_until()` outlast an outage of the Server: a read that gets no
  answer, or 429, 502, 503 or 504, is repeated until the caller's timeout. It was
  tried for about a second. The `TimeoutError` then says how long the Server was away
  ([.github#928](https://github.com/durable-workflow/.github/issues/928)).
- A worker whose Server restarts no longer logs a warning about proxies for every
  poll.

### Changed

- `asyncio.gather()` with workflow steps says to yield a list instead.
- The replay error names `ctx.patched()`. A second `run()` on one worker says to
  create a new one.
- `WorkflowFailed` has the `workflow_id` and `run_id` of the failed run. On Python
  3.11 and later, its traceback also shows them, with the last activity that failed.
- The worker's `activity_execution_budget_expired` says which timeout ended, for
  example that no heartbeat came in time.

## [2.57.2]

**A short outage of the Server no longer costs running activities or a run's
cleanup.** This is for workers with `cooperative_cancellation`. Upgrade the
workers. Nothing changes for running workflows.

- **You were affected** if the worker's log says `claim abandoned` for an activity
  that was running, or `stopped but its cancellation receipt failed`.
- **You were also affected** if `run_until()` raised `TimeoutError` for a workflow
  that had completed, while another worker ran on the same task queue.

### Fixed

- One failed check whether the worker still owns an activity stopped the activity,
  which then ran again from the start. The worker checks once a second. The
  activity now goes on while its claim lasts: until the lease or a deadline ends
  that the Server last confirmed.
- A cancelled activity repeats the confirmation that it has stopped. It was tried
  once. Without it, a run that waits for the stop (`wait_cancellation_completed`)
  closed at the end of its cleanup time without having cleaned up
  ([.github#924](https://github.com/durable-workflow/.github/issues/924)).
- `Worker.run_until()` returns when another worker on the same task queue completed
  the workflow. It asked for the run's status only after one of its own polls
  returned, so it could wait until its timeout and raise `TimeoutError` although
  the workflow had completed.

### Changed

- [python.durable-workflow.com](https://python.durable-workflow.com/) starts with
  the README's first workflow. It started the previous major version of the
  Server, in several steps.
- The guides for [separate processes](https://python.durable-workflow.com/guides/separate-workers/)
  and [payload protection](https://python.durable-workflow.com/guides/payload-protection/)
  start the Server with one command.

## [2.57.1]

**The first start is easier.** The README's first workflow starts a Server with
one Docker command, runs as written and works on every further run. Workers and
clients say what they are doing and what went wrong. Nothing changes for running
workflows.

### Changed

- A worker says that it started, with its task queue, workflows and activities.
  The line goes to the log at the level INFO, and to standard error when the
  application doesn't configure logging.
- The log line of a failed activity names the activity and the attempt.
- An error says what to do when the Server can't be reached, when the token is
  missing or wrong, and when the workflow ID is already used.
- A client that waits for a result says when no worker can take the run's next
  task, for example `no worker on the task queue "hello" runs the workflow type
  "greter" yet; its workers run "greeter"`. A mistyped workflow type, activity
  type or task queue looked like a slow run. The warning comes after 5 and 30
  seconds, and the timeout error repeats it. `Worker.run_until()` does the same.
- A result arrives sooner. The client first reads after 0.05 seconds and slows
  down to `poll_interval`, instead of waiting 0.5 seconds each time.

### Fixed

- Starting an activity survives a slow Server. The worker gave up after two tries
  of 3 seconds, and the attempt was lost although the activity never ran. It now
  waits 10 seconds per try and repeats the request until the reservation ends.

## [2.57.0]

**A step that the worker can't run is no longer an error in your workflow.** This
is for workflows that use cancellation scopes.

- **Before,** the workflow got a `CancellationScopeNotSupported`, for example when
  it opened a scope on a worker without the capability `cooperative_cancellation`,
  or called a local activity in a scope. Code that handles errors took that for a
  failure: a saga compensated steps that had succeeded.
- **Now,** the workflow task fails, the worker logs the reason, and the Server
  retries the task. A worker that can run the step goes on with the run.
- **If you caught the error on purpose,** for example to go on without a scope,
  remove that code. The run now waits at this step until a suitable worker or
  changed workflow code takes over.

**Before you upgrade,** finish or terminate the open runs that use cancellation
scopes. Workflows without scopes need nothing: their histories replay the same
way.

### Changed

- A step that the worker refuses in a cancellation scope, or a scope that it can't
  open, fails the workflow task instead of raising
  `CancellationScopeNotSupported` in the workflow or the update handler
  (durable-workflow/.github#917).
- A running worker stops when the Server has refused one kind of its requests
  with 401 or 403 for 5 minutes. `Worker.run()` then raises the new
  `WorkerTokenRefused`, which names the route and the status. Until now the
  worker tried again for good, so it looked alive and did nothing. The new
  option `refused_token_timeout` changes the time (durable-workflow/.github#911).

### Fixed

- A new step in a cancelled scope raises the scope's cancellation at once. Before,
  the Server refused the step when the code went on in the scope, for example
  because an activity had completed just before the cancellation, and the run got
  stuck without its cleanup. Shielded cleanup that starts after the cancellation
  works for every kind of step, and in a new scope too. A workflow that tries more
  than 1,000 steps in a cancelled scope fails its task with an error that names
  the scope (durable-workflow/.github#916).
- A cancelled run lost its cleanup when an activity with the policy
  `wait_cancellation_completed` ended in the moment before its worker noticed
  the cancellation. The Server refused the activity's outcome, and the worker
  never said that the activity had stopped, so the run waited until its cleanup
  time was over. The worker now acknowledges the stop (#661).

## [2.56.6]

Three cases in which a cancelled run loses its cleanup: with a cancellation
scope and a shield, right after a local activity, and with a local activity in
the cleanup after a scope.

**Who is affected:** workers with the capability `cooperative_cancellation`, up
to 2.56.5 (the first and the last case since 2.50.0), whose workflows do one of
these:

| The workflow | What happens when it's cancelled |
| --- | --- |
| opens a `cancellation_scope()` inside a `cancellation_shield()`, or a shield inside a scope | the scope's cancellation is delivered while the shield runs, and the run can't be replayed any more ([#652](https://github.com/durable-workflow/sdk-python/issues/652)) |
| calls `local_activity()` and then waits for a timer or an activity | if the request comes right after the local activity, before its task is complete, the run can't be replayed any more ([#651](https://github.com/durable-workflow/sdk-python/issues/651)) |
| catches a scope's cancellation outside the scope, and cleans up with `local_activity()` | the local activity never runs ([#654](https://github.com/durable-workflow/sdk-python/issues/654)) |

The last two only affect workers with the capability `local_activities` and
without `prepared_local_activities`.

**How to recognize an affected run:** it stays `waiting` or `pending` after the
cancellation, and its cleanup doesn't run. The worker logs a
`NonDeterministicReplayError`. In the last case it logs `workflow exceeded the
prepared local replay admission limit` instead.

**What to do:** upgrade every worker. That prevents all three cases. In the last
case, runs that are stuck go on by themselves.

In the first two cases the Server has blocked the stuck runs, so they also need
a repair. **For a cancelled run that needs Server 3.75.0**, because 3.74.0
refuses the repair with `422`. Upgrade the workers, then the Server, and then
repair each run before its cleanup time is over (10 minutes by default). After
that the Server closes the run without its cleanup:

```sh
dw workflow:repair WORKFLOW_ID
```

or `await client.repair_workflow("WORKFLOW_ID")`. If only a scope was cancelled,
and not the run, the repair works on Server 3.74.0 too.

**Don't mix releases, or go back to 2.56.5, while a run has a scope that 2.56.6
opened inside a shield.** Older workers can't replay such a run, because its
history says `shield_parent=True`. In the other direction, a scope that an older
worker opened inside a shield replays on 2.56.6, but the run's cancellation still
arrives in it.

### Fixed

- A scope that is opened inside a shield is opened with `shield_parent=True`,
  so the run's cancellation waits until the shield ends. The scope still takes
  its own cancellation at once. A delivery that history already has inside a
  shield is replayed as recorded.
- A cancellation that was requested right after a local activity is delivered at
  the wait that follows it. Runs that an earlier release cancelled at the local
  activity get it there too, except if the workflow opened a scope right after
  the local activity.
- A local activity runs in a shield, or in a cleanup after a scope, although the
  run's cancellation is already requested.

### Not covered

- The cancellation of a scope *around* a shield still arrives inside the shield.
- With the capability `prepared_local_activities`, a local activity can't clean up
  after a scope took the cancellation, and the run stays open until its cleanup
  time is over. Use an ordinary activity for that step
  ([#655](https://github.com/durable-workflow/sdk-python/issues/655)).

## [2.56.5]

A cancelled run can lose its cleanup, whatever its cleanup time.

**Who is affected:** every release from 2.4.0 to 2.56.4, in a worker that uses
the capability `cooperative_cancellation`. It happens when a run's cancellation
is requested while one of its workflow tasks is running, and that task ends in a
child workflow, a group, a `select()`, a condition or a signal wait. The Server
refuses the task's result, the worker reports that as an `InvalidArgument`
error, and the Server takes the report for a replay error and blocks the run.

Measured on Server 3.74.0, for a child workflow, a condition and a signal wait:

| Cleanup time of the cancellation | 2.56.4 | 2.56.5 |
| --- | --- | --- |
| 30 seconds | the run closes without its cleanup | the cleanup runs within 5 seconds |
| 600 seconds, the default | the run is blocked, and its cleanup doesn't run | the cleanup runs within 5 seconds |

The same happens at the work deadline of a run with `timeout_cleanup_seconds`:
2.56.4 loses the cleanup, and 2.56.5 runs it.

An activity or a timer isn't affected. **For a group or a `select()` you also
need Server 3.75.0:** on 3.74.0 the cleanup still stops after its first step.

**How to recognize an affected run:** its cancellation is requested, nothing
new appears in its history, and the worker has logged `failed to complete
workflow task` with `cancellation_cleanup_command_not_available` or
`development_selection_cancellation_unqualified`.

**What to do:** upgrade every worker. A run that is already blocked stays
blocked until it is repaired. Server 3.74.0 refuses that repair while a
cancellation is requested, so on 3.74.0 the run closes without its cleanup when
its cleanup time is over
([server#2057](https://github.com/durable-workflow/server/issues/2057)).

Histories that replay on an earlier release replay the same way on this one.

### Fixed

- A workflow task whose result the Server refuses is reported as
  `WorkflowTaskCompletionRefused`, with the reason
  `workflow_task_completion_refused`. The Server retries the task with a growing
  delay. This is the same for every refused result, for example a queue name
  that is too long: before, such a run was blocked until a repair, and now it
  continues once the cause is gone
  ([sdk-python#645](https://github.com/durable-workflow/sdk-python/issues/645)).
- The same holds when the Server refuses another request of a workflow task. For
  example, Server 3.74.0 refuses to open a cancellation scope once the run's
  cancellation is requested. That blocked the run until a repair. Now the Server
  retries the task, and the run continues once the Server is upgraded to 3.75.0,
  which opens such a scope, if its cleanup time isn't over by then.
- A query on a run that ended with an exception returns the workflow's last
  state. Before, it was refused with `query_workflow_state_unavailable`. This
  covers a cancellation that the workflow raises again, an error in the cleanup,
  and a workflow that failed
  ([sdk-python#643](https://github.com/durable-workflow/sdk-python/issues/643)).

## [2.56.4]

Four faults in workflows that use `ctx.cancellation_scope()`. In each of them
the run stays open and stops moving.

**Who is affected:** every release that can open a cancellation scope, 2.50.0 to
2.56.3. A run stops when

1. a side effect, a memo or a search attribute comes directly before the scope,
   with no activity, timer or child workflow between them. Nothing has to go
   wrong for this: it happens on every such run. After `patched()` or
   `get_version()` the run goes on late, or not at all
   ([sdk-python#638](https://github.com/durable-workflow/sdk-python/issues/638));
2. its scope is cancelled while the workflow waits at a `select()`, just before
   it reaches a `select()` or a group, or after a group in the scope has failed
   ([sdk-python#633](https://github.com/durable-workflow/sdk-python/issues/633));
3. an update handler cancels the scope, and the next step of the workflow is
   `patched()`, `get_version()` or the run's first group
   ([sdk-python#639](https://github.com/durable-workflow/sdk-python/issues/639)); or
4. the Server's answer to a request for a scope is late or gets lost
   ([sdk-python#635](https://github.com/durable-workflow/sdk-python/issues/635)).

**How to recognize an affected run:** it is open, and nothing new appears in its
history. In the first case the last event is the step before the scope, such as
`SideEffectRecorded`, and the worker logs nothing. In the others the worker has
logged `replay failed` or a refused completion for the run.

**What to do:** upgrade every worker. New runs are then fine. Runs that have
already stopped don't continue on their own:

1. Send the run a signal that it handles. A repair answers `repair_not_needed`
   and changes nothing. A workflow without a signal handler can only be
   terminated and started again.
2. A scope can only be cancelled within its cleanup time, which is 30 seconds
   unless you set it. After that, terminate the run and start it again.
3. Repair the run.
4. Repair the run. If the scope was being cancelled, the cleanup time applies as
   in the second case.

**Until you can upgrade:** put a timer or an activity between the step and the
scope. That avoids the first case:

```python
order_id = yield ctx.side_effect(new_order_id)
yield ctx.start_timer(1)
result = yield from ctx.cancellation_scope(ship)
```

This changes the workflow's code, so deploy it as you deploy any other change
that open runs have to replay.

Histories that replay on an earlier release replay the same way on this one.

### Fixed

- The worker commits the steps before a scope first and then opens or cancels the
  scope in the same workflow task.
- A scope is cancelled at an open `select()`, before a `select()` or a group that
  was not scheduled yet, and at the step after a failed group. A `select()` that
  is won while its scope is being cancelled no longer blocks the run's replay.
- Version markers skip the place in history that an update handler's
  cancellation request takes.
- A late or lost answer to a scope request makes the Server retry the workflow
  task. It no longer counts as a replay failure, which blocks the run.

### Changed

- A `select()` of two activities or two timers is still refused by the Server.
  The task's error now says which pairs are possible.

## [2.56.3]

Four faults around cancellation. Three concern `wait_condition()`, and one of
those failed the workflow.

**Who is affected:** workflows that

1. have two waits in one cancellation scope, where the first is already true
   when the code reaches it. The next signal or update that arrives during the
   second wait fails the workflow or the update
   ([sdk-python#629](https://github.com/durable-workflow/sdk-python/issues/629));
2. are cancelled, as a run or as a scope, at the step after a wait that was
   already true ([sdk-python#626](https://github.com/durable-workflow/sdk-python/issues/626));
3. cancel a scope at a wait that a signal has woken before without making its
   condition true ([sdk-python#627](https://github.com/durable-workflow/sdk-python/issues/627));
   or
4. are cancelled at a `select()` when one of its members finishes at that very
   moment ([sdk-python#632](https://github.com/durable-workflow/sdk-python/issues/632)).

**How to recognize an affected run:**

1. It failed with `cancellation_scope_member_not_supported`, although the Server
   is 3.63.0 or later.
2. It stays open after the cancellation, and its workflow tasks fail with
   `NonDeterministicReplayError`.
3. It stays open after the cancellation, and the worker logs nothing.
4. Its cleanup ran, but it stays open. Its last workflow task fails with
   `NonDeterministicReplayError` and names `SelectionResolved`.

**What to do:** upgrade every worker.

- Workflows that failed in the first case can't be recovered. Start them again if
  you still need their work.
- Open runs whose workflow tasks are still retried continue on their own.
  Repair the runs that the Server has blocked. If it refuses the repair, send
  the run a signal that it handles.
- Runs in the third case have no task waiting. A signal continues them.
- The Server refuses to repair a cancelled run. In the fourth case it closes the
  run when the cleanup time ends, 10 minutes after the cancellation unless you
  set it.
- A scope can only be cancelled within its cleanup time, which is 30 seconds
  unless you set it. After that the scope can't be cancelled any more. Terminate
  the run.

**Until you can upgrade:** the first case can't happen if the code checks the
condition itself and only waits when it is false:

```python
if not self.ready:
    yield ctx.wait_condition(lambda: self.ready, key="ready")
```

This changes the workflow's code, so deploy it as you deploy any other change
that open runs have to replay.

A run that an earlier release cancelled at the already-true wait keeps the
cleanup that it started there.

### Fixed

- An already-true wait leaves the next step's cancellation, and its place in the
  scope, to that step.
- A wait that a signal has woken takes its scope's cancellation at its latest
  opening. Before, only the first one was checked, which is closed by then.
- A run that is cancelled at a `select()` ignores a winner that was recorded
  while the cancellation was being delivered.

## [2.56.2]

`wait_condition()` could return `False` for a condition that was already true,
and the run then finished with a wrong result and no error
([sdk-python#622](https://github.com/durable-workflow/sdk-python/issues/622)).

**Who is affected:** workflows where a wait is already true when the code
reaches it, and a later wait has the same key (or no key) and the same
predicate source, for example two waits written in one loop. Waits with
different keys, or with differently written predicates, are not affected.

**How to recognize an affected run:** its history has a `ConditionWaitOpened`
event whose `condition_wait_occurrence_id` skips a number, such as
`python:condition-wait:1` with no `:0` before it, and that wait timed out. If the
same ID opens again after the timeout, the run did use the wrong result. A run
can also show it by the branch it took.

**What to do:** upgrade every worker. Open runs then continue without a repair,
unless the Server has already blocked them:

- A run that hasn't used the wrong result yet gets the correct one.
- A run whose history shows that it used the wrong result keeps it, so it
  replays and finishes as it would have before. For example, a refund it
  scheduled because of the false timeout stays part of the run.
- If nothing in the history depends on the result, the run continues with the
  correct one.

Check runs that finished on an earlier release yourself: a completed run is
not changed.

### Fixed

- Replay no longer gives an already-true wait the record of a later wait. It
  now compares the recorded `condition_wait_occurrence_id`, not only the key and
  the predicate. Histories from before 2.15.0 have no such ID and replay as
  they did.
- Some runs stopped with a nondeterminism error for the same reason. They
  replay again on this release; repair a run that the Server has blocked.

## [2.56.1]

A Python worker that receives a capabilities digest it cannot resolve now reads
the object that digest names from cluster info, instead of the Server's full
capabilities set
([sdk-python#609](https://github.com/durable-workflow/sdk-python/issues/609)).

### Fixed

- When a worker answer names a capabilities digest the client cannot resolve,
  the client now puts `worker_protocol.answer_capabilities` from
  `GET /api/cluster/info` in its place, the object a digest names (Native
  3.72.0 and later; [#609](https://github.com/durable-workflow/sdk-python/issues/609)).
  It used `worker_protocol.server_capabilities`, the full set, which can also
  hold members a worker only gets by negotiating them, such as workflow task
  turns. On a Server that does not publish `answer_capabilities`, the client
  still uses `server_capabilities`. When `answer_capabilities_digest` equals
  the digest that could not be resolved, the client holds that pair, so the
  next request sends that digest instead of `none`.

## [2.56.0]

A start or child can reserve time for cleanup before its timeout, workflow
code can read the history budget replay-safely, and the client can check
which open runs still use a version branch
([sdk-python#599](https://github.com/durable-workflow/sdk-python/issues/599)).
`Replayer.replay()` now replays a continue-as-new successor's history export
with its arguments. Histories that 2.55.0 wrote replay unchanged.

### Added

- `Client.workflow_version_usage(workflow_type, change_id, min_version, *,
  state=None, limit=50, cursor=None)` (async and sync) reads Native's
  open-run version usage, `GET /api/workflow-version-usage`
  ([#599](https://github.com/durable-workflow/sdk-python/issues/599)). The
  new `WorkflowVersionUsagePage` holds `counts` of open runs that recorded a
  version below the minimum (`legacy`), at or above it (`current`) or no
  usable decision (`unknown`, with `unknown_reason`), one page of
  `WorkflowVersionUsageRun`s in run-ID order, and `next_cursor`. Options
  outside Native's limits raise `ValueError` before any request, a Server
  without the `workflow_version_usage` capability raises
  `RuntimeCapabilityUnsupported`, and an answer that doesn't match the query
  or doesn't hold together raises the new `InvalidVersionUsageResponse`. It
  matches the PHP SDK's `workflowVersionUsage()` and the Go client's
  `WorkflowVersionUsage`.
- `Client.start_workflow()`, `signal_with_start()` and
  `prepare_signal_with_start()` (async and sync) take
  `timeout_cleanup_seconds`, which reserves the last part of a run's timeout
  for cleanup written in the workflow
  ([#599](https://github.com/durable-workflow/sdk-python/issues/599)). The
  workflow receives `WorkflowTimeoutCleanupRequested`, runs its cleanup and
  re-raises, and the run still closes as timed out. The client checks native
  Server's rule before a request (1 to 86,400 seconds, an execution or run
  timeout must be set, and the allowance must be shorter than each) and sends
  the field only when set. Native's HTTP 422 `timeout_cleanup_not_supported`,
  when no live worker on the queue advertises timeout cleanup, raises the new
  `TimeoutCleanupNotSupported` with `task_queue`; nothing is started. It
  matches the PHP SDK's `timeoutCleanupSeconds` from 3.63.0.
- `ctx.start_child_workflow(..., timeout_cleanup_seconds=...)` gives a child
  its own allowance on the `start_child_workflow` command, checked against
  the child's own timeouts. Native doesn't record it on
  `ChildWorkflowScheduled`, so replay doesn't compare it.
- `WorkflowContext.history_budget()` yields a replay-safe reading of the
  Server's history budget for the run
  ([#599](https://github.com/durable-workflow/sdk-python/issues/599)):
  `budget = yield ctx.history_budget()` returns the new `HistoryBudget`, with
  `event_count`, `size_bytes`, `fan_out`, `continue_as_new_recommended`,
  `pressure` and `pressure_dimensions` from the workflow task that first made
  the reading. The first run records it as a side effect of type
  `durable-workflow.history-budget`, the same record the PHP SDK writes since
  3.63.0, and replay returns the recorded figures. A recorded side effect that
  isn't a budget reading fails replay with `NonDeterministicReplayError`
  reason `history_budget_record_mismatch`. Without Server figures,
  `event_count` counts the received history. `replay()` takes
  `history_budget_task`, which the worker passes for each claim.

### Fixed

- `Replayer.replay()` given a Native history export of a continue-as-new
  successor now replays it with the run's arguments. Native records those
  arguments only in the export's `payloads.arguments`, not on the
  successor's `WorkflowStarted` event, so the replayer used to start the run
  with no arguments: a workflow with required parameters failed with
  `workflow_entry_arguments_mismatch`, and one with defaults could replay
  down a different path. When `WorkflowStarted` carries no input, the
  replayer now reads the export's arguments. A regression test replays an
  unmodified Native 3.71.0 export of a successor run.

## [2.55.0]

A parent can give a child workflow an explicit workflow ID
([sdk-python#600](https://github.com/durable-workflow/sdk-python/issues/600)),
and the storage fixtures and docs follow Native's `local`-only storage policy
([sdk-python#602](https://github.com/durable-workflow/sdk-python/issues/602)).
Histories that 2.54.2 wrote replay unchanged.

### Added

- `WorkflowContext.start_child_workflow(..., workflow_id=...)` and the
  `StartChildWorkflow.workflow_id` field give a child workflow an explicit ID
  instead of one the Server assigns
  ([sdk-python#600](https://github.com/durable-workflow/sdk-python/issues/600)).
  The ID is checked against the Server's rule (1 to 128 ASCII letters, digits
  or `._:-`, and not `.` or `..`) and sent as the `start_child_workflow`
  command's `workflow_id`. When the Server doesn't advertise
  `child_workflow_explicit_id`, the Worker fails the workflow task with
  `child_workflow_explicit_id_unavailable` before submitting anything. An ID
  that already names a workflow is refused by the Server with
  `409 child_workflow_id_unavailable`, which rolls back the completion.
  Replay compares the ID with the recorded
  `ChildWorkflowScheduled.requested_child_id` and refuses a change with
  `child_workflow_id_changed`; histories without an explicit ID replay as
  before. The PHP, Rust and TypeScript SDKs set the same field.
- `StoragePayloadTestResult.reference_identity_sha256`, which Native's `local`
  storage check returns in place of a reference URI.

### Changed

- The `namespace-set-storage-driver-parity.json` and `storage-test-parity.json`
  control-plane fixtures model Native's `local` policy with `config.uri`
  instead of an `s3` policy with disk, bucket, prefix, region, endpoint and
  auth profile, which Native refuses
  ([sdk-python#602](https://github.com/durable-workflow/sdk-python/issues/602)).
  The `dw` CLI's copy moved too.
- `Client.set_namespace_external_storage` and `Client.test_external_storage`
  still send `driver` and `config` as given, so they keep working with
  runtimes that accept other drivers. Their docstrings and the SDK reference
  now say that Native accepts only `local` and keeps only `config.uri`, and
  that its `422 development_external_storage_driver_unqualified` and
  `422 storage_driver_unavailable` refusals are raised as `InvalidArgument`.

## [2.54.2]

The payload codec refuses blobs whose base64 padding bits are set
([.github issue 824](https://github.com/durable-workflow/.github/issues/824)).
Histories that 2.54.1 wrote replay unchanged.

### Fixed

- A payload blob whose base64 text sets padding bits, such as
  `wwHioz3/VYAiNwB=` for `wwHioz3/VYAiNwA=`, is refused with
  `invalid_payload_framing`. `base64.b64decode(validate=True)` ignores those
  bits, so the codec accepted blobs that the Go, Rust and TypeScript SDKs
  refuse ([.github issue 824](https://github.com/durable-workflow/.github/issues/824)).
  The tests decode the shared framing vectors in
  `schema/avro-value-framing-v1.json`.

## [2.54.1]

Ordered condition waits under a scope's cancellation replay offline and no
longer leave a run stuck (sdk-python#583). Histories that 2.54.0 wrote replay
unchanged.

### Fixed

- Receipt-ordered condition waits in cancellation scopes, on a Server started
  with `DW_ORDERED_CONDITION_WAIT_AUTHORING=1` (sdk-python#583):
  - A signal received before a scope's fence, while a scoped ordered wait
    could take it, no longer leaves the run waiting. Once the fence cancels
    the wait at another call (a selection handle or a timer), the worker now
    applies the signal at the delivery. Before, it stayed bound to the
    cancelled wait and never ran. The next ordered wait then saw the state
    its handler set, and the condition evaluation that follows the signal's
    task settles that wait.
  - Offline replay no longer needs the Server's pending-input snapshot to
    decide an open ordered wait when the history applied every signal and
    update it received. The snapshot can only be empty then. With an
    unapplied input in history, replay still needs the claim's snapshot.
- Five live Native 3.67.0 exports with ordered authoring join the replay
  corpus. They cover a scoped wait cancelled at the wait, at a selection
  handle, at a timer and from an outer scope, and a signal received before
  the fence.

## [2.54.0]

Activities in a cancellation scope can use the `abandon` policy on Native
3.67.0 and later, and selections can race a child, a group of children or a
condition against a timer (sdk-python#582). Histories that 2.53.0 wrote replay
unchanged.

### Added

- A scoped activity can use the `abandon` cancellation policy on Native
  3.67.0 and later (sdk-python#582), when the Server lists `abandon` in
  `cancellation_scopes.activity_cancellation_policies`. It still needs a
  `schedule_to_close_timeout`. The scope's cancellation leaves the activity
  running and records its result as usual. The call that receives the
  delivery raises `CancellationScopeCancelled`. A later await of the
  activity's `select` handle returns its result if it was recorded before
  `CancellationScopeDelivered`. Otherwise the await raises the scoped
  cancellation at once, and a result recorded later doesn't change that.
  Without `abandon` in the list the refusal is unchanged, and replay keeps a
  refusal an older Server recorded. Offline replay reads a history that
  records a scoped `abandon` activity as coming from such a Server.
- Live coverage for the selection pairs Native 3.67.0 adds: a timer racing
  a child workflow, an all-group of children or a condition wait, in and out
  of a cancellation scope. The SDK already left pair checks to the Server, so
  these need no code change. When the condition reads its inputs in receipt
  order, the timer's fire is a `SelectionCandidateReady`, and replay
  resolves the condition first, over the signals received before the fire.
- Fifteen live Native 3.67.0 exports join the replay corpus: each new pair
  with both winners, in and out of a scope, and a scoped `abandon` activity
  that finishes before or after the scope's delivery.

## [2.53.0]

Update handlers can cancel a cancellation scope, as in the Go, PHP and Rust
SDKs (sdk-python#548), and queries work on runs with cancellation scopes on
Native 3.65.0 and earlier. Histories that 2.52.1 wrote replay unchanged.

### Added

- Update handlers can cancel a cancellation scope (sdk-python#548), as Go,
  PHP 3.59.0 and Rust 6.3.0 can. `ctx.cancellation_scope_id()` names the
  scope of the operation the run is waiting on, from an update or query
  handler. `ctx.request_scope_cancellation(scope_id, reason=None,
  cleanup_timeout_seconds=None)` cancels a scope this run opened, from an
  update handler. The worker sends `request_scope_cancellation` ahead of the
  update's `complete_update` in the same completion, and Server delivers the
  cancellation on a later workflow task. A failed update sends no request.
  Query handlers stay read-only.
- Replay leaves a scope request that an update made out of the workflow's
  steps, and the workflow's sequence skips it. It recognises the request by
  the update's workflow task in history. Replaying the update must make the
  same requests. Two live Native 3.65.0 exports join the replay corpus.

### Fixed

- A query or update-validation task on a run with cancellation scopes no
  longer fails replay with `invalid_cancellation_scope_history`. Native
  leaves each event's namespace out of these tasks' history, and scope replay
  checks it. The worker now gives those events its own namespace, which the
  task was claimed in.

## [2.52.1]

A sticky worker no longer binds a signal to a selection-group condition wait
differently from a cold replay (sdk-python#573). Histories that 2.52.0 wrote
replay unchanged.

### Fixed

- A sticky worker now replays a signal consumed by a selection-group
  condition wait the same way a cold read does (sdk-python#573). Once a
  signal is applied, Native adds `workflow_sequence` to the worker's view of
  its `SignalReceived` event (Server#1878). A sticky history suffix, a
  resumed tail or a tracked prefix starts after the events the worker
  already caches, so the cached event kept its earlier form, and replay
  could bind the signal to a different wait than a cold read of the same
  history. The worker now adds the member to the cached event from the
  `SignalApplied` or `ConditionWaitSatisfied` that applied the signal. When
  those events cannot determine it, and the member would choose a
  selection-group condition wait, the worker reads the full history
  instead. A full-history read on a sticky hit now accepts this one added
  member and keeps the fresh copy, instead of discarding the cache and
  replaying cold.

## [2.52.0]

Hardens binary Avro decoding against payloads that expand into millions of
allocations (sdk-python#564), with limits shared by every Durable Workflow
SDK, and decodes 2 to 3 times faster. Legitimate payloads and recorded
histories decode unchanged.

### Security

- Binary Avro payloads are decoded within nesting-depth and value-count
  limits (sdk-python#564). fastavro has neither, so a compact frame that
  passed the Server's size and hash checks could exhaust a worker's stack or
  memory. Payloads are now decoded by a bounded reader in the SDK, which
  does not recurse and checks every array and map block header before it
  reads any item. A payload is refused with `AvroDecodeLimitExceeded`, a
  `ValueError`, whose `codec_error` is one of these codes:
  - `avro_value_limit_exceeded`: more than 1,048,576 decoded values. The
    top-level value, each array item, and each map key and value count as
    one each, so a top-level array of 1,048,575 items still decodes.
  - `avro_block_count_exceeds_input`: a block that declares more items than
    there are bytes left.

  Arrays and maps nested more than 1,024 deep are refused as
  `invalid_payload_framing`. Replay reports these codes as
  `failure.codec_error`. The Go, PHP, Python and Rust SDKs share these
  defaults. Change them for the whole process with
  `serializer.set_avro_decode_limits(AvroDecodeLimits(...))`, or for one
  block of code with `serializer.avro_decode_limits(...)`. The depth limit
  can only be lowered. The reader also refuses malformed input that fastavro
  accepted, as `invalid_payload_framing`: a boolean byte other than 0 or 1,
  a long wider than 64 bits, the most negative block count, and a sized
  block whose byte size does not match its items. The SDK's encoder never writes any of these. Decoding
  the benchmark payload is about 2.5 times faster than before.

## [2.51.0]

Condition waits can join cancellation scopes on Native 3.63.0 and later, and
workflow stream emits refuse cleanly on a Server that would drop them. Both
are additive. Histories recorded by 2.50.2 replay unchanged.

### Added

- Condition waits join cancellation scopes on Native 3.63.0 and later
  (sdk-python#563, durable-workflow/server#1808). When the Server's
  `cancellation_scopes` capability lists `condition_wait` in `member_kinds`,
  `ctx.wait_condition(...)` inside a scope sends `cancellation_scope_id`,
  and Native records its timeout in the scope too. The scope's cancellation
  closes the open wait with `ConditionWaitCancelled` and cancels its timeout
  in the same step, and the wait raises `CancellationScopeCancelled`. A wait
  that resolved first keeps its result. A signal sent after the cancellation
  runs its handler but does not satisfy the cancelled wait.
- A `select` member's handle is a scope delivery point when the capability
  lists `selection_handle` in `delivery_call_kinds` (Native 3.63.0 and
  later). Awaiting a scoped member's handle after `scope.cancel(...)`
  raises `CancellationScopeCancelled` there, with no extra wait. A Server
  without `delivery_call_kinds` delivers at every call kind but a selection
  handle, as before.
- The worker checks the deliver route's `wait_cancellations`: one receipt per
  frozen wait, naming the wait's scoped cancellation or the outcome it kept.
  Replay checks each scoped `ConditionWaitCancelled` against its preparation
  and frozen wait, as it already checks `wait_members` and their descriptor
  hashes.

### Changed

- On a Server that does not list `condition_wait`, a scoped
  `ctx.wait_condition(...)` still raises `CancellationScopeNotSupported`
  (`cancellation_scope_member_not_supported`). Python workflows have no
  signal wait, so `signal_wait` changes nothing. Replay keeps a refusal that
  history recorded on such a Server after the Server is upgraded.
  `Replayer.replay(..., cancellation_scopes=True)` replays a history with
  scoped waits under the 3.63.0 lists.

### Fixed

- A workflow that appends to, closes or errors a workflow stream now fails
  its workflow task with `workflow_stream_directives_unavailable` (failure
  type `RuntimeCapabilityUnsupported`) when the Server's cluster info does
  not advertise `workflow_stream_directives`. Native before 3.62.0 recorded
  the `record_side_effect` and dropped its `workflow_stream` directive, so
  stream readers never saw the items or the close
  (durable-workflow/server#1870). The task is retried, and it succeeds once
  the Server is upgraded to Native 3.62.0 or later. A prepared local-activity
  checkpoint carrying a stream directive is abandoned on such a Server for
  the same reason (#561).

## [2.50.2]

The `2.50.1` tag was pushed before its release approval was recorded, so it
was never published. 2.50.2 ships the same change.

### Fixed

- Prepared local activities send the lease owner's `registration_token` on
  the `local-activities` routes: `prepare`, `recover`, `checkpoint`,
  `checkpoint-group`, and each attempt's `control`, `heartbeat`, `outcome`
  and `acknowledge-cancellation`. Native verifies the token there, as on
  every other lease request (durable-workflow/server#1827), and refuses a
  request without it with `409 lease_credential_mismatch`.

## [2.50.0]

Python workflows can cancel part of themselves. On a Native Server that
advertises `cancellation_scopes` version 1 (Native 3.58.0 and later),
`ctx.cancellation_scope(...)` groups activities, timers and child workflows,
and `scope.cancel(reason)` cancels them while the workflow keeps running
(sdk-python#545).

### Added

- Cancellation scopes. A worker registered with `cooperative_cancellation`
  enables them when discovery advertises `cancellation_scopes` version 1. A
  scope body that takes a parameter receives the `CancellationScope`;
  `yield scope.cancel(reason, cleanup_timeout_seconds=...)` records
  `request_scope_cancellation`, and the call waiting in the scope when Server
  delivers it raises `CancellationScopeCancelled`. Scoped child workflows
  follow their `cancellation_policy`. A delivery that waits for a child to
  close completes the workflow task and delivers again when the child closes.
  Two-member selections can hold scoped members, and a call made before the
  scope opened stays a root member beside them.
- `CancellationScopeNotSupported`. It is raised in workflow code for scopes on
  a Server without the capability (`cancellation_scope_execution_not_supported`),
  for signal or condition waits and local activities in a scope
  (`cancellation_scope_member_not_supported`), for scoped `abandon` activities
  (`cancellation_scope_activity_abandon_not_supported`), and for a member kind
  or policy the Server does not list.
- `Replayer.replay(..., cancellation_scopes=True)` for offline replay of scope
  histories.

### Changed

- `ctx.cancellation_scope(...)` without the capability now raises
  `CancellationScopeNotSupported` in workflow code instead of abandoning the
  workflow task. The private candidate switches still enable the preview.
- A scoped member's descriptor hash keeps an all-group's
  `parallel_group_policy`, as Native records it.

## [2.49.0]

Python workers admit activities provisionally on Native servers that offer it,
so a worker that is shutting down hands a reserved activity back instead of
leaving it to expire. With `avro_json=True`, they can also receive activity
arguments as Avro JSON (Native 3.57.0 and later, server switch on). Workers
without activities, and servers without either capability, behave as before.

### Added

- Provisional activity delivery (`activity_delivery_release_v1`, sdk-python#539).
  A `Worker` with activities lists it at registration and uses it when the
  registration reply confirms it. A reserved activity is admitted before any
  activity code, lease confirmation or payload resolution touches it. A
  draining worker releases it instead, so it returns to its queue without a
  failure or a retry. `Worker.stop()` lets the in-flight activity poll answer
  for up to 2 seconds so a reservation already on its way is released too.
  A refused or expired reservation runs nothing.
  `Client.poll_activity_task(...)` takes `release_provisional` for low-level
  pollers and still returns only admitted tasks.
- Avro JSON activity arguments. With `Client(..., avro_json=True)`, an
  activity worker that negotiated provisional delivery also lists
  `avro_json_activity_arguments_v2` (never `_v1`) when discovery advertises
  it with version 2, and sends its registration token on activity polls once
  the registration confirms it. The arguments are converted back to binary
  in received member order, so the activity reads `{"b": 1, "a": 2}` as
  `b, a`, as a binary worker does.

## [2.48.0]

With `Client(..., avro_json=True)`, workers read workflow tasks and history
as Avro JSON again on Native 3.57.0 and later, and dictionaries keep their
insertion order in Avro JSON in both directions. Users who have not opted in
are unaffected.

### Changed

- Avro JSON maps keep their order (server#1794). The client writes each
  dict's members in insertion order, no longer in UTF-8 key order, and
  converts Avro JSON in a Server answer back to binary with each map's
  entries in the order the members arrived, which reproduces the stored
  bytes. The codec matches the Server's `avro-json-value-v2.json` vectors
  byte for byte; `avro-json-value-v1.json` values still decode equal.
- Workflow workers ask for Avro JSON workflow-task responses again, under
  the version 2 descriptor only. A `Worker` lists
  `avro_json_workflow_task_responses_v2` when discovery advertises it with
  version 2 (Native 3.57.0 and later), keeps it only when the registration
  reply confirms it, and sends the registration token on its polls, history
  pages and completions. It never lists
  `avro_json_workflow_task_responses_v1`: a Server that advertises only v1
  (3.56.0 or older) stores Avro JSON maps in UTF-8 key order, and the worker
  reads binary there.

  Side-effect, local activity and activity continuation results stay binary,
  and activity arguments stay binary because the SDK does not implement
  provisional activity delivery.

## [2.47.1]

With `Client(..., avro_json=True)`, a replayed run sees dictionaries in the
same key order as the first execution again. Users who have not opted in are
unaffected.

### Fixed

- With `Client(..., avro_json=True)`, a cold replay could read a dictionary
  in a different key order than the first execution did, and workflow code
  that iterates it could take a different path (server#1598). Avro JSON
  maps are written in UTF-8 key order, while Python dicts keep insertion
  order, and Native stores and serves them in that canonical order. Two
  paths did this:
  - Local activity results were sent as Avro JSON, although workflow code
    reads them in process on the first execution. They are now sent as
    binary, which Native stores as the SDK's own bytes. Side-effect results
    and activity continuation results stay binary for the same reason, as in
    the PHP SDK (sdk-php#688).
  - Workflow workers asked for Avro JSON workflow-task responses
    (`avro_json_workflow_task_responses_v1`), whose history maps the Server
    writes in UTF-8 key order. That reordered in-process values on replay,
    and a run moving between such a worker and a binary worker (a rollback
    or a mixed fleet) saw different orders. Workers no longer list the flag
    and read workflow tasks and history as binary. Python will opt in again
    once the Server keeps the stored map order (server#1794). Any Avro JSON
    that reaches the client in an answer is still normalized to binary.

  Every other Avro JSON route is unchanged.

## [2.47.0]

Optional Avro JSON payloads (server#1598). Binary Avro stays the default.
Opt in with `Client(..., avro_json=True)`. The client uses Avro JSON only on
routes whose Native switch discovery advertises, and falls back to binary on
its own. History, exports and replay stay binary.

### Added

- Optional Avro JSON payloads (server#1598). `Client(..., avro_json=True)`,
  default `False`, also accepted by the blocking client and
  `Client.from_env`. The client sends a payload as
  `{"codec": "avro-json", "value": ...}` only on routes whose Server switch
  `GET /api/cluster/info` advertises: keyed signals (current and selected
  run), the `signal_input` of signal-with-start, keyed updates, message-stream
  appends, activity results, failure details and heartbeat envelopes,
  workflow-task completion commands and query-task `result_envelope`. Start
  input, query arguments, schedules, protected payloads and external
  references stay binary. A `422 unsupported_payload_codec` from an instance
  with the switch off is resent once as binary under the same key or lease,
  and the route stays binary until discovery refreshes. A `Worker` on such a
  client registers `avro_json_workflow_task_responses_v1` when the Server
  advertises it and sends its registration token on polls, history pages and
  completions. Every Avro JSON payload in an answer is converted to canonical
  binary before SDK code reads it, so history and replay stay binary. Strict
  JSON-only mode is not exposed: SDK workers use the negotiated mode with
  binary fallback. Activity arguments stay binary until the SDK implements
  provisional activity delivery.

## [2.46.0]

A Nexus call no longer loops on a Server that does not run service
operations, and workers read recorded SDK behaviour flags. Native release
builds do not author flags yet (server#1784). This release is one of the
readers that must be deployed before authoring is turned on.

### Added

- Workers read recorded SDK behaviour flags (worker protocol 1.24,
  sdk-python#516), as the Go SDK does. A worker that negotiates logical turns
  offers the `sdk_behavior_flags_reader` capability when Native advertises
  it, and registration fails with
  `sdk_behavior_flags_reader_registration_mismatch` if Native does not
  acknowledge it. The worker validates each `SdkBehaviorFlagsActivated`
  record against its logical turn and the claim's
  `effective_sdk_behavior_flags`. This SDK knows no flags yet. A claim with an
  effective unknown flag is released (`unsupported_sdk_behavior_flag`) before
  workflow code runs, queries and update validations are refused with that
  reason, and `Replayer` raises the new `UnsupportedSdkBehaviorFlag`. Native
  authoring stays off in release builds until server#1784.

### Fixed

- A Nexus call (`call_nexus_service`, `start_nexus_operation`) no longer loops
  against a Server that does not run it (sdk-python#517). The worker reads
  `start_service_operation` from the worker `supported_workflow_task_commands`,
  as the PHP SDK does. When it is missing, an unrecorded call raises the new
  `ServiceOperationsUnavailable` at its yield and sends nothing. Uncaught, it
  fails the run once, non-retryable, with the PHP SDK's
  `service_operations_unavailable` message. Before, Native refused each
  completion with 422 `unsupported_workflow_command` and the task was retried
  forever (server#1746). Recorded calls replay as before.

## [2.45.0]

Portable activity failure causes (server#1477). Sending them needs Native
Server 3.54.0 or later with `DW_ACTIVITY_FAILURE_CAUSES_ENABLED` on. Roll out
in this order: upgrade every workflow worker of the queue to a reader such as
this release, then turn the setting on, then release activity workers that
send causes. Against a Server that does not advertise the descriptor,
activity workers send no causes.

### Added

- Portable activity failure causes on live workers (server#1477). Workflow
  workers register `activity_failure_cause_chain_reader` and expose the
  causes Server retains on `ActivityRetryScheduled` and `ActivityFailed` as
  `ActivityFailed.causes`, immediate cause first, in live tasks as well as
  offline replay. A history page refused with 409
  `activity_failure_causes_reader_required` is fatal to that workflow task:
  the worker abandons the task (`ActivityFailureCauseReaderRequired`).
- `FailureCause(failure_type, message, cause=...)` is a portable,
  application-authored cause. Chain it below an `ActivityFailure` with
  `raise ... from`. When Server advertises the v1
  `activity_failure_cause_chain` descriptor, remote activity failures send
  the explicit `FailureCause` chain below the reported failure as
  `failure.causes`. The list ends at the first link that is not a
  `FailureCause`, at the first blank, U+0000, invalid UTF-8 or over-long
  type or message, after `max_causes` entries, or before the entry that
  would exceed `max_encoded_bytes`. Strings are never trimmed or
  truncated, and an empty list is not sent. Causes never change the
  reported type, `non_retryable` flag, details or retries. A 409
  `activity_failure_causes_reader_unavailable` or 422
  `invalid_activity_failure_causes` (`ActivityFailureCausesRefused`) is
  answered by reporting the same failure once without causes.
  `Client.fail_activity_task()` takes `causes=`.
- `Client.export_portable_history()` and `WorkflowHandle.export_portable_history()`
  (and their sync forms) request the revision-1
  `durable-workflow.portable.history-export` envelope, verify its four
  members and outer integrity (and signature with `signing_key=`), and
  return it for `Replayer.replay()` or import. `export_history()` raises
  `PortableHistoryExportRequired` for a run that retains causes.

## [2.44.1]

### Fixed

- `Replayer.replay()` infers the start input from a Native
  `WorkflowStarted` event, both in the `get_history()` event list and in a
  schema-2 `export_history()` export. Native records the start arguments on
  the accepted start command (`payload.command.payload`), and an export names
  each event's type in `type` rather than `event_type`. Replaying either one
  without `start_input=` failed with `WorkflowEntryArgumentsMismatchError` for
  any workflow that takes arguments (sdk-python#446).

## [2.44.0]

### Added

- `create_namespace()` and `update_namespace()` (async and sync) take
  `max_workflow_execution_timeout_seconds` and `max_workflow_run_timeout_seconds`,
  and `NamespaceDescription` reports them. Native Server 3.51.0 applies them to
  new workflow starts: an omitted timeout gets the maximum and a larger one is
  clamped. On update, an omitted maximum is unchanged, `None` clears it, and
  1 to 3,153,600,000 seconds sets it.
- `Client.from_env()` and `durable_workflow.sync.Client.from_env()` build a
  client from the environment variables shared by every Durable Workflow SDK
  (durable-workflow/.github#621), and `EnvironmentConfig.from_env()` returns
  the resolved values. The canonical names are `DURABLE_WORKFLOW_SERVER_URL`,
  `DURABLE_WORKFLOW_NAMESPACE` (default `default`),
  `DURABLE_WORKFLOW_AUTH_TOKEN` (shared token), `DURABLE_WORKFLOW_CLIENT_TOKEN`,
  `DURABLE_WORKFLOW_WORKER_TOKEN` and `DURABLE_WORKFLOW_TASK_QUEUE`. The aliases
  `DURABLE_WORKFLOW_RUNTIME_URL`, `DURABLE_WORKFLOW_RUNTIME_NAMESPACE` and
  `DURABLE_WORKFLOW_TOKEN` are also accepted. A canonical name wins over its
  alias, the role-specific tokens win over the shared token, an empty value
  counts as unset, and arguments passed in code win over the environment.
  Constructing `Client(...)` directly still reads none of these variables.

## [2.43.0]

### Changed

- A local activity that sets no start-to-close, schedule-to-close or heartbeat
  timeout now gets a start-to-close timeout of
  `DEFAULT_LOCAL_ACTIVITY_START_TO_CLOSE_TIMEOUT` (3,600 seconds), matching
  Native's default for a remote activity, so every new activity has a finite
  deadline (durable-workflow/.github#528). Any explicit timeout replaces the
  default. Replay does not compare local timeouts, so existing histories replay
  unchanged. (#483)

## [2.42.0]

### Security

- Workers send their registration token with lease requests, continuation
  history, the fleet heartbeat and worker-session requests when the Server
  advertises `lease_registration_token`. Native Server 3.50.0 requires the
  token from every worker by default, so upgrade workers before the Server.
  Against an older Server the worker sends no token and behaves as before.

## [2.41.0]

### Added

- Offline replay reads the portable history export and exposes ordered activity
  failure causes through `ActivityFailed.causes`. Existing failures without
  a cause chain expose an empty tuple.

### Fixed

- Offline replay rejects explicitly unsupported history export revisions before
  executing workflow code. Legacy exports without a revision keep their
  existing behavior.

### Documentation

- The SDK guides and package description focus on self-hosted Durable Workflow
  Server.

## [2.40.0]

### Added

- Python workers can declare staged workflow patches with
  `Worker(..., supported_patch_ids=[...])`. On a Native Server that
  negotiates protocol 1.24, workers preserve earlier patch decisions when
  replay reaches a new logical turn. Fresh decisions use the state frozen
  for their claim. Query and update replay use the same turn history.
  [Staged rollout guide](docs/sdk-reference.md#stage-a-patch-on-a-native-task-queue)
- `Client.export_history()` accepts `schema_version=3` for tracked histories.
  The history verifier checks the logical turns and input applications against
  the exported history and its integrity record.

## [2.39.0]

### Changed

- A recorded activity, child-workflow or side-effect result that the worker
  cannot decode no longer blocks the run. This covers an external payload
  whose stored bytes no longer match the size or SHA-256 in its recorded
  reference, a frame that does not decode, and an unsupported codec. The
  worker faults the workflow task with `reason: payload_type_mismatch` and
  the history `sequence` of the result event, before any workflow code runs.
  Previously it sent an untyped `replay failed` failure, which the Server
  held for repair. The run stays open. A worker that can decode the result,
  or the restored external object, resumes the same run without repeating
  the settled work. The failure message is fixed text that never contains
  the value or the storage location.
- A runtime external payload reference in a workflow task whose object fails
  verification, either in the SDK or by the Server (HTTP 422
  `external_payload_integrity_mismatch`), no longer fails the poll. The
  worker keeps the claim and faults the workflow task at the event that
  recorded the reference, as above. Previously the poll raised
  `ExternalPayloadIntegrityMismatch`, the claim was abandoned to its lease,
  and the Server delivered it again without any recorded fault.
- Every `payload_type_mismatch` workflow-task failure now also reports
  `failure.codec_error`, a fixed code for the decode step that failed.
  A recorded value that does not bind to its declared type or handler
  reports `value_kind_mismatch`. External payload bytes that differ from
  the reference report `external_payload_sha256_mismatch` or
  `external_payload_size_mismatch`, or `external_payload_integrity_mismatch`
  when the Server refused the object without naming the check. Decoder and payload protection
  failures report their own codes, such as `invalid_payload_framing` and
  `payload_authentication_failed`. Any other decode failure reports
  `payload_decode_failed`. `PayloadTypeMismatch.codec_error` carries the
  same code, and `Client.fail_workflow_task()` accepts it as
  `failure_codec_error`.

### Added

- `WorkflowRun.workflow_task_retry` reads the pending retry of a faulted
  workflow task from run describe: `available_at` and
  `consecutive_fault_count`. It is `None` when the Server does not report
  one.

### Upgrade note

- The SDK omits workflow execution and run timeouts unless you set them.
  A Server with namespace timeout limits can still set effective deadlines.
  To keep the former one-hour execution and ten-minute run limits, set them
  explicitly on each start, including signal-with-start.

  ```python
  handle = await client.start_workflow(
      workflow_type="orders.process",
      task_queue="orders",
      workflow_id="order-42",
      execution_timeout_seconds=3600,
      run_timeout_seconds=600,
  )
  ```

## [2.38.0]

### Changed

- Applying a received signal no longer fails the workflow run when the worker
  cannot apply it. Each case faults the workflow task with a fixed message, a
  typed `reason` and the history `sequence` of the signal's `SignalReceived`:
  - Recorded signal arguments that this worker cannot decode, or that do not
    bind to a `typed=True` handler's annotations, use
    `reason: payload_type_mismatch`. This includes a payload codec that the
    worker does not support. Previously the worker sent an untyped replay
    failure, and the Server held the run for repair. A typed binding failure
    used to fail the run.
  - A signal is recorded as applied when history has a `SignalApplied` naming
    it, a `ConditionWaitSatisfied` naming it (`workflow_signal_id`), or a
    `MessageCursorAdvanced` that moves the instance message cursor to it. The
    Server writes these only when a workflow task that applied the signal
    completes. `SignalApplied` needs the run's captured contract, or the
    contract bound by a continue-as-new or ordered-condition run, to declare
    the signal. `ConditionWaitSatisfied` needs the signal to satisfy the wait.
    The cursor advance is written whenever a task consumes the signal.
  - A signal that a `SignalApplied` or `ConditionWaitSatisfied` names, and
    whose handler the workflow class no longer registers, raises the new
    `SignalHandlerUnavailable` (`reason: signal_handler_unavailable`).
    Previously the signal was skipped. Any other signal without a handler is
    still skipped, including one that only a `MessageCursorAdvanced` records,
    because the Server also advances the cursor for a signal that no handler
    takes. This trade-off has a cost. On a run without a contract, a handled
    signal that wakes a condition wait without satisfying it (a false wake
    under the default resolution clock) is recorded only by the cursor
    advance. A worker that no longer registers its handler skips it, and the
    handler's effect is lost without a fault. Faulting instead would hold
    every run without a contract that receives a misnamed signal. Keep a
    signal handler registered while runs that used it are open.
  - A handler that raises before the signal is recorded as applied raises the
    new `SignalHandlerFailed` (`reason: signal_handler_failed`). Previously
    the worker completed the task with a `fail_workflow` command.
    This includes a handler that an earlier task ran before the signal's own
    task completed, because no row records that application.
  - None of these faults blocks replay. The run stays open, and a worker
    that can apply the signal resumes it. Workflow code never receives them.
  - A handler that raises while replaying a signal that history records as
    applied raises `NonDeterministicReplayError` with
    `reason: recorded_command_detail_mismatch` and the same sequence. This
    blocks replay until the run is repaired.
  - The handler's exception goes in the stack trace, capped at 4,096 bytes.
    Under payload protection the stack trace names only the exception class.
  - When replay for a newly claimed update reaches one of these faults, the
    workflow task faults and the new update stays pending.
- `workflow.replay()` now raises `PayloadTypeMismatch` (with
  `recorded="signal_arguments"`) for recorded signal arguments that do not
  decode. The `WorkflowPayloadDecodeError` that it used to raise is now the
  `__cause__`.
- `NonDeterministicReplayError.history_sequence` is new. It is the history
  sequence the mismatch concerns, when there is one, and the worker reports
  it as the failure `sequence`.
  `NonDeterministicReplayError.recorded_signal_application` is new and is
  `True` when a signal handler raised while replaying a recorded application.

### Fixed

- A typed `dict` or `dict[str, T]` binding now reads an empty Avro list as an
  empty map, so an ordinary empty PHP array reaches a typed activity argument,
  workflow argument, handler argument, result type or nested dataclass map
  field as `{}` (#440, durable-workflow/.github#529). A nonempty list is still
  refused, null is still refused unless the map is `Optional`, and untyped
  values and `list` bindings keep receiving the list.

## [2.37.0]

### Changed

- A claimed update whose arguments do not decode, or do not bind to a
  `typed=True` handler's annotations, now fails with
  `exception_type: update_argument_decode_failed` and the fixed message "The
  update arguments could not be decoded for the update handler. The update
  was not applied." The handler does not run, and the workflow run continues.
  The failure never includes the caller's value or the decoder's diagnostic.
  Previously the failure type was the decoder's exception class, the message
  quoted its diagnostic, and a typed binding failure was reported as
  `update handler failed`.
- Replaying an update that already succeeded no longer fails the workflow run:
  - Recorded arguments that this worker cannot decode or bind to its handler
    fault the workflow task with `reason: payload_type_mismatch` and the
    history `sequence` of the update's `UpdateAccepted`. A recorded result
    that cannot be decoded uses the sequence of its `UpdateCompleted`.
  - A workflow class that no longer registers the update handler faults the
    task with the new `UpdateHandlerUnavailable`
    (`reason: update_handler_unavailable`) at the same sequence.
  - Both faults use fixed failure text and leave the run open for a
    compatible worker. The update name and decoder detail go in the stack
    trace, which is value-free under payload protection.
  - A handler that now raises, returns a result that cannot be encoded, or
    returns a different result from the recorded one raises
    `NonDeterministicReplayError` with
    `reason: recorded_command_detail_mismatch`, which blocks replay until the
    run is repaired. `NonDeterministicReplayError.reason` is new and is `None`
    for other mismatches.
  - Previously each of these cases completed the task with a `fail_workflow`
    command, apart from undecodable arguments, which sent an untyped replay
    failure.
  - A newly claimed update whose earlier committed update cannot be replayed
    now faults the workflow task instead of failing the new update.
- `workflow.replay()` now raises `PayloadTypeMismatch` (with
  `recorded="update_arguments"`) for committed update arguments that do not
  decode. The `WorkflowPayloadDecodeError` that it used to raise is now the
  `__cause__`.
- Committed update arguments in a payload codec that this worker does not
  support now fault the workflow task with `payload_type_mismatch`, and the
  run waits for a compatible worker. Previously the run was held for operator
  repair. Waiting is right for a codec or protection key that a newer or
  differently keyed worker wrote. A history in a legacy codec that no current
  worker can decode keeps retrying instead of being held for repair.
- The `route` label on `durable_workflow_client_requests` and
  `durable_workflow_client_request_duration_seconds` changes value for these
  requests:
  - A run-scoped signal now reports
    `/workflows/{workflow_id}/runs/{run_id}/signal/{name}`, signal-with-start
    reports `/workflows/{workflow_id}/signal-with-start/{name}`, and
    `Client.get_run_activities()` reports
    `/workflows/{workflow_id}/runs/{run_id}/activities`. Each was `unknown`.
  - A path with an empty segment, including a trailing `/` after an
    identifier, now reports `unknown` instead of the shorter operation's
    template.

  Every `route` value is one of a fixed set of templates or `unknown`.
  Identifiers, query strings and fragments never appear in it.

### Security

- Every identifier the client places in a request path is now sent as exactly
  one percent-encoded path segment, so a value containing `/`, `?`, `#` or `%`
  can no longer reach a different endpoint. Previously, for example,
  `cancel_workflow("other/terminate?")` sent
  `POST /api/workflows/other/terminate`. This covers schedule IDs, workflow
  and run IDs in cancel, terminate, repair, archive, redrive, run listing,
  run description and history export, and workflow, activity and query task
  IDs in worker calls, which were sent unescaped. Letters, digits and
  `.`, `_`, `:`, `-` and `~` are sent as-is and everything else is
  percent-encoded as UTF-8, the same rule for every path, so an ID containing
  `:` is now sent literally where some calls sent `%3A`. An empty identifier,
  `.` or `..` raises `ValueError` before any request is sent, because no
  encoding keeps it in place. The metric `route` label of an escaped request
  stays its operation's template.

## [2.36.0]

### Changed

- After the worker reports a workflow-task failure, it holds that run's
  re-delivered workflow task for `min(5 s, 1 s · 2^(n-1))` plus up to 10 %
  jitter before running it, where `n` counts the run's consecutive faults with
  the same failure reason and history sequence. A held task uses one of the
  worker's `max_concurrent_workflow_tasks` slots, and its lease is renewed
  until it runs. A successful completion of the run's workflow task resets the
  count. The short cap gives other workers, such as a compatible replacement,
  a chance at the run every few seconds. A Server that delays the retried task
  for every worker remains the real fix (durable-workflow/server#1500); this
  hold is a bounded client-side guard.
  Waiting-for-history acknowledgements and poll or transport failures are
  unchanged. Previously a worker that could not replay a run, for example
  after a `payload_type_mismatch` fault, could fault the same task many times
  a second.

## [2.35.0]

### Changed

- **Behaviour change:** while a recorded activity or child-workflow result
  binds to its declared `result_type`, a dataclass constructor that raises
  any exception, for example a `LookupError` or `AssertionError` from
  `__post_init__`, now faults the workflow task like any other binding
  failure, with or without payload protection. The worker sends a fenced
  workflow-task failure with `failure.reason = "payload_type_mismatch"` and
  the result event's `failure.sequence`, and no `fail_workflow` command. The
  run keeps waiting until a worker whose `result_type` accepts the value
  resumes it. Previously, without payload protection, an exception other than
  `ValueError` failed the run with the constructor's message. Code that relied
  on that run failure now sees the task fault and a waiting run instead.

### Security

- With payload protection enabled, two more failure reports carry only
  structural text. An unhandled workflow-task error caused by a decode or
  binding failure is reported as the field path and declared type, without
  the traceback. A workflow start input that cannot be decoded is reported
  with the error type and a payload protection error's fixed code, for example
  `cannot decode workflow start input with codec 'avro': PayloadProtectionError
  (payload_plaintext_invalid); the protected value is not shown`, without the
  codec detail or traceback. The worker now applies protected diagnostics for
  the whole task dispatch, including these reports. Without payload
  protection, both reports are unchanged.

## [2.34.2]

### Security

- With payload protection enabled, failures sent to the Server no longer
  include decoder or validation text that could quote decrypted payload
  values. Previously a decoded value could reach the Server in plaintext
  through a constructor or `__post_init__` message, the decoder detail, or a
  traceback. This covered the `payload_type_mismatch` fault, typed activity
  arguments, typed workflow, update and query inputs, and local and
  supervised activities. Those failures now report only the field path, the
  declared type and the sequences, for example
  `card: expected Card; the protected value is not shown`. A dataclass
  constructor error of any type is reported as that structural
  `TypedValueError`. Without payload protection, diagnostics are unchanged.

## [2.34.1]

### Fixed

- A `payload_type_mismatch` workflow-task fault now reports a fixed SDK message
  and type. Declared type names, field paths, decoder text and update IDs
  appear only in `failure.stack_trace`. Servers scan the failure type and
  message for replay-block phrases such as `ServerError` or `InvalidArgument`.
  In 2.34.0 a declared type with such a name could turn the fault into a
  replay block that needs operator repair, instead of a retry that a
  compatible worker can resume.

## [2.34.0]

### Changed

- **Behaviour change:** a recorded activity or child-workflow result that
  cannot bind to its declared `result_type` now faults the workflow task
  instead of raising a catchable `TypedValueError` at the `yield` (#421,
  durable-workflow/.github#546). This applies to single calls, parallel
  groups and `ctx.select`. The worker sends a fenced workflow-task failure with
  `failure.reason = "payload_type_mismatch"` and `failure.sequence`, the history
  sequence of the recorded result event. The run keeps waiting, and a worker
  whose `result_type` accepts the value resumes the original run. Workflow
  code can no longer branch on a failed binding and record commands that a
  corrected worker would not reproduce on replay.
  - **Upgrade note:** remove `except TypedValueError` blocks around
    `result_type` yields; they no longer run. If a result is legitimately
    optional, declare `result_type=T | None`. If its shape varies, declare
    `Any` and inspect the value. A selection winner whose result cannot bind no
    longer appears as `SelectionResult.failure`.
  - Argument encoding, `typed=True` handler arguments and client-side
    `handle.result(result_type=...)` are unchanged.
- `PayloadTypeMismatch` is exported for worker logs and diagnostics, and
  `Client.fail_workflow_task` accepts `failure_sequence`.

### Added

- `ActivityFailure` accepts `details=`, a payload value reported with a remote
  activity failure (#415). Local activity failures do not carry details yet
  (durable-workflow/server#1460).

### Fixed

- The invocable-activity adapter (`InvocableActivityHandler`) applies the
  same nested failure classification as managed workers (#419). The innermost
  classified layer supplies `failure.type`, `failure.message` and
  `failure.details`, and `outcome.retryable` is false if any classified layer
  is non-retryable. It now honours `ActivityFailure` at all; it previously
  reported one as a retryable failure of type `ActivityFailure`. Unusable
  details are reported as `null` instead of losing the failure.
- `Worker.run_until` now keeps its workflow and activity polls open at the
  same time, as `Worker.run` does. It used to poll one at a time and go back to
  the workflow poll after every activity. An activity retry schedules no
  workflow task, so each retry waited for an empty workflow poll to time out:
  35 seconds with the default `poll_timeout`. Retries now start when their
  backoff expires. The workflow is still checked before the first poll and
  after every poll, and `timeout` keeps its meaning (#416).
- A classified activity failure now keeps its classification through
  `raise ... from error` wrappers (#415, durable-workflow/.github#543).
  `ActivityFailure` and `NonRetryableError` are classified. The innermost
  classified layer supplies the reported type, message and details. The
  failure is non-retryable if any classified layer is, so a wrapper can stop
  retries but never re-enable them. Previously the outermost exception
  decided: an ordinary wrapper reported its own class as a retryable failure,
  and a retryable `ActivityFailure` around a non-retryable one cleared the
  stop. Direct remote, supervised remote and local activities all apply the
  rule. The raised exception's class and full chained traceback are still
  reported.
- Release verification waits for PyPI's index to converge before checking the
  unpinned default install, with the same bounded retry as the exact-version
  checks. A newly published release no longer fails verification while the
  index still offers the previous version (#414).

## [2.33.0]

### Added

- `ActivityFailure(failure_type, message, *, non_retryable=False)` lets a
  managed activity report a language-neutral failure type and retry flag, the
  same contract the PHP and Rust SDKs use (#411,
  durable-workflow/.github#530). For example,
  `raise ActivityFailure("ledger.period_closed", "The ledger period is closed", non_retryable=True)`
  stops after that attempt, and a workflow in any language sees
  `ledger.period_closed` as the failure type. The type is a nonempty UTF-8
  string of at most 255 bytes with no surrounding whitespace.
- Direct remote execution, the cooperative callback subprocess, and local
  activities all report the selected type. Local activity retry policies match
  `non_retryable_error_types` against that type exactly, as the Server does,
  and replay reads the same recorded failure. The Python exception class is
  still reported separately where the runtime accepts it.
- Existing `NonRetryableError` and ordinary exception class-name reporting are
  unchanged.

## [2.32.0]

### Added

- Workers adopt the condition-wait resolution clock contract
  (durable-workflow/server#1424, durable-workflow/.github#525) and register the
  `condition_wait_resolution_clock` capability. On a lease that allows it, a
  new root `wait_condition` records the `task_start_v1` policy, and its reopens
  keep the first opening's choice.
- The task that first runs past a satisfied marked wait confirms that exact
  wait on its completion, whatever resumed it and even with no new commands
  (an empty completion carries the confirmation). `ctx.replay_now()` then reads
  the instant the lease bound to that wait, or keeps the previous value when
  none is bound. A wait whose continuation already ran in an earlier task is
  never confirmed late. A marked receipt-ordered wait uses the bound instant on
  its positive resolution.
- Replay reads the same instant from `ConditionWaitSatisfied`. A satisfaction
  without the clock keeps the previous value as before. Present but invalid
  recorded evidence makes portable time unavailable (`ReplayClockUnavailable`).
- A completion or claim refused with a `condition_wait_resolution_clock_*`
  reason is not reported as a workflow-task failure, which Native Server would
  record as a replay failure that blocks the run. The worker logs the refusal,
  abandons the claim to its lease so the Server delivers the task again, and
  keeps polling. A poll refused with
  `condition_wait_resolution_clock_worker_required` is retried like any other
  poll error.
- When a confirming task's local activity preparation is refused with
  `condition_wait_resolution_clock_requires_completion`, the worker runs those
  local activities inline and sends their results with the confirmation in one
  completion. A refused cancellation-scope opening completes the confirmation
  alone, and the next task opens the scope.
- When a Server refuses a confirmation that has no commands, the worker reports
  the task as waiting for history instead and continues.

## [2.31.0]

### Added

- `ctx.replay_now()` now has a value after a `wait_condition`. A satisfied
  wait keeps the value the code read before the wait, on the first execution
  and on every replay, because the Server records `ConditionWaitSatisfied`
  only after that code has run. A timed-out wait reads its condition-timeout
  `TimerFired` time; a Core `ConditionWaitTimedOut` is used only at that same
  instant, and ordered-input timeouts keep the previous value. On published
  Native Server 3.33.1, a replacement worker and offline replay of the
  exported history return the same values. (durable-workflow/.github#215)

### Upgrade note

- Workflow code that catches `ReplayClockUnavailable` after a `wait_condition`
  takes the other branch when it replays under this release. Version such code
  or drain those runs first.

## [2.30.0]

### Added

- `ctx.replay_now()` advances after an ordinary mixed parallel group of
  supported remote operations. It compares canonical milliseconds and keeps
  the first authored member's full recorded timestamp on a tie. Native Server
  activity and timer groups return the same time after worker replacement and
  offline replay of the exported history. (durable-workflow/.github#215)
- After `ctx.select()` returns its validated winner, `ctx.replay_now()` reads
  the recorded selection decision time at full precision. A later completion
  from a losing member leaves that time unchanged, and query reconstruction
  replays the same value. (durable-workflow/.github#215)

### Fixed

- Replay of paginated Native Server history now preserves the fixed
  `ctx.now()` value from the recorded workflow start. (durable-workflow/.github#215)

## [2.29.0]

### Added

- `ctx.replay_now()` returns the parent's recorded resolution time after an
  ordinary parallel group of child workflows. It compares canonical
  milliseconds and preserves the first authored member's recorded precision
  on a tie. Live worker replacement and offline replay of exported Native
  Server history return the same time. (durable-workflow/.github#215)

## [2.28.0]

### Added

- `ctx.replay_now()` returns the recorded time after an ordinary parallel group
  of plain durable timers. It picks the latest member by canonical milliseconds
  and keeps the first authored member's full timestamp on a tie. Exported
  Native Server history supplies the same time as worker replay.
  (durable-workflow/.github#215)

## [2.27.0]

### Added

- The `protection` extra enables opt-in ProtectedValue v1 Avro payloads with
  caller- and worker-held namespace keys. Supported values stay encrypted
  across Native Server task delivery, durable histories, and external
  storage. The developer portal includes a runnable cold-worker key rotation
  guide. (durable-workflow/.github#217)

## [2.26.0] - 2026-11-29

### Added

- `ctx.parallel(..., on_failure=...)` lets a workflow cancel open siblings on
  failure or collect an ordered result or failure from every member. Workers
  negotiate the policies enabled through `parallel_group_policies`. Plain
  list yields keep their existing behavior. (durable-workflow/.github#232)

## [2.25.0] - 2026-11-28

### Changed

- Cooperative activity callbacks now wait up to 30 seconds, instead of a
  fixed 5, for their spawned process to report readiness. Set the wait with
  `DURABLE_WORKFLOW_ACTIVITY_SPAWN_TIMEOUT` or `worker.activity_spawn_timeout`.
  A callback that misses it is stopped and joined, frees its activity slot, and
  its claim is released as a retryable `worker_lost` failure (cause
  `activity_spawn_readiness_timeout`) whose message names the setting, instead
  of being reported as an activity failure. Claim loss or shutdown during a
  slow start no longer waits for readiness (sdk-python#388).

### Fixed

- History bundle verification accepts available external storage references
  without inline Avro framing. Inline Avro payloads still require the framing
  and fingerprint checks. ([#389](https://github.com/durable-workflow/sdk-python/pull/389))

## [2.24.0] - 2026-11-26

### Added

- `ctx.replay_now()` is available at ordinary workflow entry, before any
  durable step. It returns the run's canonical start from the workflow task's
  `replay_clock` carrier (`WorkerReplayClock` v1, sent by Server 3.6.0 and
  later, durable-workflow/server#1156). Every lease of the same run carries the
  same value, so replay is unchanged. A task without a valid carrier, or whose
  carrier disagrees with the history's start kind, keeps entry unavailable, and
  a redrive anchor that history already proves is never replaced. Update tasks
  rebuild the workflow with their own carrier. A query task or pre-accept
  update validation rebuilds with its own task's `replay_clock`. When that
  task has no `replay_clock` key (Servers before 3.30.0, which lack
  durable-workflow/server#1338), a rebuild in which the workflow reads the
  clock at entry fails the query or validation, even if the workflow catches
  `ReplayClockUnavailable`, rather than answering with state the workflow task
  never computed. An explicit `null`, or an object this SDK rejects, means the
  workflow task had no carrier either, so the rebuild proceeds. `replay()`,
  `Replayer.replay()`, `replay_history()` and `apply_update()` accept the
  task's object as `replay_clock_entry`. `ctx.now()` still returns the fixed
  start time. Read the replay clock note under Changed before upgrading
  workers. (durable-workflow/.github#215)
- Workers with cooperative cancellation enabled advertise the `timeout_cleanup`
  capability, version 1: `capabilities` lists it and `capability_manifest`
  carries `{supported: true, minimum_protocol_version: "1.20", version: 1}`. A
  native Server can then admit starts that reserve time for deadline-triggered
  timeout cleanup on their queue. When workflow code lets the delivered
  `WorkflowTimeoutCleanupRequested` escape, uncaught or re-raised, the
  `fail_workflow` command carries `failure.interruption: "timeout_cleanup"`,
  and the Server records the cleanup as completed. An exception the
  application constructs or wraps, a compensation failure and an ordinary or
  explicit `cause: "cancellation"` request stay ordinary failures, which the
  Server records as failed cleanup. `FailWorkflow` gains an optional
  `interruption` field. Workers without cooperative cancellation are unchanged
  and never send the marker; listing `timeout_cleanup` without
  `cooperative_cancellation` raises `ValueError`. Read the mixed-queue note
  under Changed before starting opted-in runs.
  ([Server #1201](https://github.com/durable-workflow/server/issues/1201))
- `ActivityHeartbeatUnavailable`, exported from `durable_workflow`. An
  activity's `heartbeat()` or `heartbeat_sync()` raises it when a transient
  outage, such as a Server failover (durable-workflow/cloud#752), outlasts the
  client's transport retries. Before, this case raised a plain `ServerError`,
  or the raw `httpx` connection or timeout error. The heartbeat is still not
  retried further, because it runs inside activity code and a hidden retry
  would block the activity. The activity can catch the error, keep working or
  retry with backoff, and complete. The error subclasses `ServerError`, so
  existing `except ServerError` handlers still catch it. It carries the
  Server's `Retry-After` as `retry_after` (or `None`) and the underlying error
  as `cause`. It is raised only for the failures the worker already treats as
  transient (#383): connection and timeout errors, a 500, 502, 503 or 504
  without a reason or with `server_error`, a 503 `storage_unavailable` or
  `backend_unavailable`, and a 5xx or 429 with `retryable: true`.
  Cancellation, a lost lease or closed attempt, 4xx refusals and 5xx errors
  with a typed reason keep their existing errors. See "Activity heartbeats
  during a failover" in the worker reference, and the heartbeat note under
  Changed. (#385)

### Changed

These notes need action before upgrading workers or starting new kinds of
runs. Native Server 3.30.0 is the matching Server release.

- **Compatibility: heartbeat outage errors.** `ActivityContext.heartbeat()`
  and `heartbeat_sync()` now raise `ActivityHeartbeatUnavailable` (a
  `ServerError`) during a transient Server failure. Code that caught
  `httpx.TransportError` or `httpx.HTTPError` around a heartbeat must catch
  the new type. An outage that escapes the activity is now recorded with
  failure type `ActivityHeartbeatUnavailable` instead of `ServerError` or the
  `httpx` error's name, such as `ReadTimeout` or `ConnectError`. This matters
  for retry policies that list those names in `non_retryable_error_types`, and
  for workflow code that inspects `ActivityFailed.exception_type` or
  `exception_class`. Activities run in a cooperative-cancellation callback
  process are unchanged: a failed heartbeat there abandons the claim, and the
  error never reaches activity code. (#385)
- **Compatibility: replay clock at workflow entry.** `ctx.replay_now()` now
  returns the run's start time when it is read at workflow entry, before any
  durable step, whenever the Server sends the task's `replay_clock` entry
  instant (Server 3.6.0 and later). Earlier SDK releases reported the clock as
  unavailable there. A running workflow whose code catches that unavailable
  error at entry and branches on it will take the other branch when it
  replays on the new SDK, which can change its next commands. Before upgrading
  workers, put such code behind workflow versioning (a version marker or a new
  workflow type) or let those runs finish. Code that reads the clock only
  after a durable step, or never catches the error, is unaffected. On Servers
  before 3.30.0 (without durable-workflow/server#1338), queries and update
  validations of workflows that read the clock at entry fail instead of
  answering, so upgrade the Server to 3.30.0 alongside the SDK. `ctx.now()`
  is unchanged. (durable-workflow/.github#215)
- **Compatibility: timeout cleanup on mixed queues.** Server admits a start
  with `timeout_cleanup_seconds` when at least one live worker on its task
  queue advertises `timeout_cleanup`. It doesn't check the other workers, and
  any of them can claim the cleanup turn. Server refuses the cleanup marker
  from a worker that didn't advertise the capability, so an escaped
  interruption there is recorded as `failed` or `expired`. But a worker
  without timeout-cleanup support may never see the interruption: if its
  workflow code returns, the run is recorded as cleanup `completed` although
  no cleanup ran. Before starting opted-in runs on a queue, upgrade every
  worker on it to a supporting SDK with cooperative cancellation enabled: PHP
  SDK 3.31.0 or later (3.32.0 or later for the stricter marker rule), Rust SDK
  4.25.0 or later, Python SDK 2.24.0 or later.
  ([Server #1201](https://github.com/durable-workflow/server/issues/1201))
- **Compatibility: Server 500 answers.** A plain HTTP 500, or one with the
  Server's generic `server_error` reason, is now retried as transient instead
  of stopping the worker: registration retries instead of ending
  `Worker.run()`, and activity outcomes and workflow-task completions are
  resent while the lease lasts. A 5xx with a typed `reason`, a
  `retryable: false` answer and every 4xx keep their handling. See Fixed.
  (#383)

### Fixed

- The worker now rides out a Server or database failover that answers HTTP 500
  and then 503 (found in a Cloud HA run, durable-workflow/cloud#752). Before,
  the PHP SDK worker exited there. Python's pollers and heartbeats already kept
  running, but three gaps remained:
  - **Plain HTTP 500:** a 500 without a protocol `reason` (for example
    `{"message": "Server Error"}`), or with the Server's generic
    `server_error` reason that a database failover returns, now counts as
    transient, like an upstream 502, 503 or 504. Before, an activity completion or failure report hit by
    one was dropped after the client's three quick attempts, and registration
    hit by one stopped `Worker.run()`. A 5xx with a typed `reason`, a
    `retryable: false` answer and every 4xx refusal keep their handling.
  - **Workflow-task completions:** a completion that fails transiently is now
    resent with the shared backoff while the task's `lease_expires_at` covers
    the next wait (60 seconds when the lease is unknown). Before, it was given
    up after about a second and the task waited for its lease to expire. Each
    resend has the same task ID, lease owner, attempt and commands, so lease
    fencing is unchanged. When the lease runs out the worker logs an error and
    the Server delivers the task again.
  - **`Retry-After`:** the worker now honours a `Retry-After` header, both the
    delta-seconds and the HTTP-date form, capped at 60 seconds. It applies to
    polls, registration, activity outcomes and workflow-task completions.
    Errors raised for HTTP responses expose the parsed value as `retry_after`.
    `TransportRetryPolicy` honours the header between its own attempts, capped
    at `max_backoff_seconds`.

## [2.23.1] - 2026-11-24

2.23.1 is the first published release containing the 2.23.0 changes. The
`2.23.0` tag exists but was never published to PyPI or GitHub Releases.

### Fixed

- Replay applies signal and update effects in durable receipt order when
  evaluating a condition wait with a timeout. It keeps the first true prefix and
  compares it with the original timer or the competing child terminal. Ordered
  authoring stays disabled until every Server process sharing the database
  supports marked waits. (durable-workflow/.github#230)

## [2.23.0] - 2026-11-23

### Added

- `ctx.continue_as_new(..., target_build="promoted")` can move the successor
  onto the queue's eligible promoted build. The current worker registration
  must advertise support. Plain continue-as-new keeps the predecessor's build.
  An unavailable promotion follows the normal workflow-task retry path.
  (durable-workflow/workflow#880)

## [2.22.1] - 2026-11-23

### Fixed

- Replay mismatches report the authored Python function, filename and source
  line when replay can identify the yielded operation. The replay verifier and
  worker show the same location alongside the existing mismatch details.

## [2.22.0] - 2026-11-21

### Added

- Standalone activity starts accept `duplicate_policy` with native Server
  3.14.0 or later. `use-existing` returns the active execution's identifiers.
  A duplicate under the default `fail` policy raises `ActivityAlreadyStarted`.

### Changed

- Workers record the parallel failure-order marker by default. Before
  upgrading, ensure every worker polling the same queue runs SDK 2.21.0 or
  later. Set `record_parallel_failure_order=False` on the worker or
  `DURABLE_WORKFLOW_RECORD_PARALLEL_FAILURE_ORDER=false` to turn off recording.
  All workers from 2.21.0 onward replay runs with a recorded marker. Drain
  marked runs before rolling back below 2.21.0. (#351)

## [2.21.2] - 2026-11-21

### Fixed

- A workflow handle bound to a run polls that run for its result. It follows
  the recorded continue-as-new successor and skips history when the final
  run description includes its result envelope. (#352)

## [2.21.1] - 2026-11-21

### Fixed

- A parallel list group schedules at the next free command sequence after a
  resolved selection or an applied update. Replay still assigns a cancelled
  selection member to its original selection when the Server omits the
  selection metadata from the cancellation event. (#350)

## [2.21.0] - 2026-11-21

### Added

- Opt-in first-recorded-failure selection for `all()` groups (`yield [...]`), as a two-phase rollout (#307). With `Worker(..., record_parallel_failure_order=True)` or `DURABLE_WORKFLOW_RECORD_PARALLEL_FAILURE_ORDER=true`, a new run records the version marker `durable_workflow.parallel_failure_order` (version 1) directly before its first group that contains an activity or child workflow. A marked run raises the failure recorded first in history, even when every member had settled before the workflow resumed. Workers up to 2.20.0 raise the lowest-position failure in that case, so the exception a workflow caught depended on whether its task ran before or after the other members finished. The first recorded failure is still raised as soon as it is recorded, and the other members keep running, are not cancelled, and have their outcomes ignored. Ties follow durable event order, as the shared parallel-group contract specifies. Workflow's embedded engine compares millisecond timestamps and then member index, so failures recorded in the same millisecond can be chosen differently (durable-workflow/.github#415). Any other value of the environment variable is refused when the `Worker` is created.
  - **Default off; enable it only after every worker on the task queue runs this release or later.** Published 2.20.0 and earlier cannot replay a marked run. The Server marks the workflow task replay-blocked with no retry, and the run waits until it is repaired, which can hand it to an old worker again. With recording off, new runs send exactly the commands 2.20.0 sends. Turning recording off again is safe. Rolling back below this release requires marked runs to be drained first. The next minor release turns recording on by default (#351).
  - **Replay safety:** every worker of this release follows a marker a run already recorded, whether or not recording is on, for every workflow task, query and update. A marked run needs no per-group decision, because the first failure a task sees in append-only history is the first every later replay sees. A run whose first such group was recorded without the marker keeps the earlier rule for its whole life. Its settled groups raise the lowest-position failure, and a failure raised while siblings are open still records the #338 decision. This holds even when a task recorded no command after catching the failure, or another worker answered an update in between. A run with a cancellation request when it reaches its first group records no marker.
  - **Regression evidence:** fixtures recorded by published 2.19.1 on a Server built from main replay under the earlier rule. They cover a settled group in flight, a catch followed by a task that recorded no command, an update answered by 2.19.1 before or between later tasks, and a select() cancellation. Marked runs recorded on native and PHP Server replay under the new rule without the setting. New fixtures cover the first task with recording on and off. Existing fixtures, including `parallel-group-metadata-emission`, the completion-limit fixtures and `business-clock-parallel-failure-selection-gap`, are unchanged.
- `ActivityFailed.lease_loss_reason()` tells workflow code whether an activity attempt failed because its worker lost the claim. It returns `"worker_lost"` when a worker released a claim it could not maintain (failure type `worker_lost`, see Fixed). For a lease the Server settled (`Workflow\V2\Exceptions\ActivityLeaseExpiredException`), it returns the recorded `failure_reason`, `"lease_expired"` or `"worker_deregistered"`, defaulting to `"lease_expired"`. It returns `None` for any other failure. `ActivityFailed.failure_reason` now carries that recorded field. The default activity retry policy is unchanged.

### Changed

- `ActivityLeaseAuthorityLost` is renamed `ActivityWorkerLost`. The old name stays importable from `durable_workflow.errors` as a deprecated alias of the same class, so existing `except ActivityLeaseAuthorityLost` handlers keep working. `durable_workflow.errors.WORKER_LOST_FAILURE_TYPE` (`"worker_lost"`) and `ACTIVITY_LEASE_EXPIRED_EXCEPTION_CLASS` name the two recorded forms of a lost claim.

### Fixed

- A completion refused as `413 payload_too_large` because the worker's cached payload policy is stale no longer loses the computed result.
  - **The bug:** the worker resolves the runtime external payload policy (`namespace.external_payload_storage`, including `threshold_bytes`) once and keeps it. When the Server lowered its limit mid-run, a result under the old threshold was sent inline and refused. Python did not exit, unlike PHP, but logged `failed to complete`. The result was lost, and the activity failed later as a lost lease.
  - **The fix:** on such a 413 for an activity completion, failure report or workflow-task completion, the worker rediscovers the policy (`GET /api/cluster/info`, retried through outages with the shared backoff while the lease lasts). If the policy changed, it re-encodes the request, externalising payloads the new threshold requires, and resends once. The 413 is refused before the request is processed, so the resend is safe. The worker never exits and never reruns the activity.
  - **Undeliverable results:** some activity results still cannot be delivered. That covers a result that is still too large after rediscovery, one with no external storage to offload to, and one over the upload limit. Instead of expiring silently, the attempt is now reported as a non-retryable failure with `failure.type` and `failure.class` set to `ActivityResultTooLarge`, the same as PHP and Rust, and a message naming the Server's limit. The worker keeps running.
  - **Unchanged:** an oversized workflow-task completion still fails the run with the structural-limit failure.
- A cluster-info read failure at worker startup no longer stops the worker.
  - **Retried:** `GET /api/cluster/info` has no side effects, so `Worker.run()` and `run_until()` now treat any failed connection and any 5xx or 429 answer to it as transient, unless the Server says `retryable: false`. Before, only the narrower transient set did (for example 503 `storage_unavailable`), so a plain `500` stopped the worker. The read is retried with the shared backoff `uniform(0, min(4, 0.25 * 2**(n - 1)))` seconds until the runtime answers.
  - **Logging:** startup retries now escalate like poll outages, to ERROR after 60 s and then every 5 minutes.
  - **Still fatal:** typed refusals keep their behavior. A 401 or 403 is fatal at startup.
- A worker answer that names a capabilities digest the worker does not hold no longer strands the request (PHP and Rust parity). Before, it raised `ServerCapabilitiesDigestError`, and a leased task sat until its lease expired. In a lab run with garbled digests, 0 of 10 workflows finished in 150 s.
  - **Non-idempotent requests are never resent.** For a completion, failure report or heartbeat, the client keeps the answer as received, since everything but the capabilities object is valid. It reads the capabilities with a read-only `GET /api/cluster/info` (`worker_protocol.server_capabilities`, the same object) and forgets its held digest, so later requests send `none` and learn a fresh copy. If discovery is unavailable, the field is dropped; no caller reads capabilities from those answers.
  - **Task polls** are safe to repeat, so a poll is instead resent once with `none` to get the full object. An unknown digest on that resend, or in an answer to a request that already sent `none`, is a protocol error.
  - **Error bodies:** an unknown digest in an error body is dropped. The real HTTP error surfaces unchanged and is not resent.
- A worker no longer exits when the runtime is warming up or briefly unavailable while it registers (same issue as durable-workflow/sdk-php#448). Before, `Worker.run()` and `Worker.run_until()` raised once the client's three transport attempts had failed on `GET /api/cluster/info` or `POST /api/worker/register`. That covered native Server's `503 {"reason":"storage_unavailable"}` during warm-up, a refused connection and an upstream 502/503/504.
  - **Retried:** discovery and registration are now repeated with the backoff shared across SDKs, `uniform(0, min(4, 0.25 * 2**(n - 1)))` seconds, logging a warning each time. The transient failures are: refused, reset or timed-out connections; upstream 502/503/504 without a protocol body; 503 `storage_unavailable` or `backend_unavailable`; and any 5xx or 429 with `retryable: true`.
  - **Still fatal:** `retryable: false`, HTTP 401/403, other 4xx refusals and an incompatible Server still stop the worker. It now logs `worker <id> stopping: registration failed with a non-retryable error: ...` at error level first.
  - **Activity outcomes:** an activity completion or failure report that hits one of those transients is now sent again with the same backoff while the attempt's lease covers the next wait. Before, it was dropped after the client's three quick attempts, with only a warning. A transient never turns a completion into a failure report. When the lease runs out, the worker stops resending and logs an error, and the Server settles the attempt at lease expiry.
  - **Duplicate completions:** a resend answered `409 stale_attempt` with `recorded: false`, the same task, attempt and lease owner, and activity, attempt and task status all `completed` is this worker's committed completion and counts as delivered. That is what native Server 3.17.0 answers after a transient hid the committed first completion, and it is the same rule as PHP. Any other `stale_attempt` is a closed attempt and is never treated as success.
  - **Poll-time auth refusals:** pollers still retry 401/403 so credentials can rotate under a running worker. PHP and Rust stop the worker instead. Every such refusal is now logged at ERROR level, not rate-limited as a warning, including refusals before a later recovery.
  - **Poll backoff:** poll retry waits now follow `uniform(0, min(10, 0.25 * 2**(n - 1)))` seconds, the shared full jitter with a 10 s cap, while still honouring a bounded Server retry delay. Before, the ceiling started at 1 s and doubled to 30 s, which slowed recovery.
  - **Long outages:** a poller failing continuously for 60 s now logs the outage at ERROR level, then every 5 minutes while it lasts. Before, it logged only a warning about once a minute. A successful poll resets this.
  - **Heartbeats:** worker heartbeats already rode out these failures.
- `WorkflowHandle.result()` and `Client.get_result()` on a handle bound to a run that continued as new no longer silently return `None` (#356). They now follow the continue-as-new chain to the run that actually ended, as the PHP and Rust SDKs do. That run's result is returned, or its typed failure is raised. The chain is followed through each `WorkflowContinuedAsNew` event's `continued_to_run_id`; when no successor is recorded, the newest run named by the status read is used. A chain that cannot be followed raises `WorkflowFailed`.
- An activity worker no longer silently drops a claimed task when lease renewal fails transiently (#352, same bug as durable-workflow/sdk-php#445). Before, if the `renew-lease` confirmation sent right after an activity poll timed out, hit a connection reset or got a 5xx/429, the poll raised `ActivityLeaseAuthorityLost("activity_initial_lease_unavailable")` and the worker discarded the task. The Server then held the lease (300 s by default) until it expired and, with the default single attempt, failed the workflow.
  - **Keeps working:** the activity now runs under the lease it already holds, and renewal is retried inside that lease. The backoff is the same in every SDK: the *n*-th retry waits `uniform(0, min(4, 0.25 * 2**n))` seconds, so 0.25 s doubling to a 4 s cap, with full jitter. Each renewal exchange is bounded to leave a reserve of the lease (at most 10 s, at most a fifth of the grant). An unconfirmed lease is charged from the poll's start, because the Server stamps it only after receiving the poll.
  - **Stops before it releases:** if renewal still has not succeeded when only the reserve is left, the worker stops the execution. An async activity is cancelled. A thread activity is asked to stop: its next `heartbeat_sync()` raises `ActivityWorkerLost`. A callback process is stopped. The worker waits for that stop for up to half of the reserve.
  - **Releases through the Server:** only once every execution of the claim is confirmed stopped does the worker release the claim, following the cross-SDK contract shared with PHP and Rust. It sends `POST /worker/activity-tasks/{id}/fail` with `failure.type = "worker_lost"` (recorded as `exception_type`, and matchable in `non_retryable_error_types`), `failure.class = "ActivityWorkerLost"`, `non_retryable = false`, the local cause `activity_lease_renewal_unavailable` in the message, and `details = {"reason": "worker_lost", "cause": "activity_lease_renewal_unavailable"}`. The retry policy then applies right away.
  - **Waits for expiry if it cannot stop:** if the execution does not stop in time, for example a thread that never heartbeats, nothing is sent. The Server settles the attempt at lease expiry (`lease_expired`), so two executions of one attempt never overlap. A claim that never started is released directly. A typed Server refusal (for example `lease_expired` or `run_closed`) still ends the claim as before. See "Activity lease renewal" in the SDK reference.
  - **Replay safety:** worker-side lease handling only. No workflow commands or recorded history change.

### Changed

- Workers send far fewer response bytes on a Server that supports the capabilities digest (#352, durable-workflow/server#1262).
  - **The header:** worker-plane requests now send `X-Durable-Workflow-Server-Capabilities-Digest` (`none` until the first full copy arrives).
  - **The Server's answer:** the Server replaces each repeated `server_capabilities` object (about 17 KB on native 3.15/3.16) with its digest, or sends a full copy tagged with a `digest` member.
  - **What callers see:** the SDK restores elided copies before any caller sees the answer, in success bodies, error bodies and negotiated poll envelopes, up to three levels deep. It strips the `digest` member, so callers still see complete capabilities.
  - **Overlapping requests:** each answer is resolved against the digest and object its own request was sent with. A request in flight during a rolling deploy that changes the capabilities restores the object it was sent with, while later requests use the newer digest.
  - **Errors:** a digest the worker does not hold raises the new `ServerCapabilitiesDigestError`, a protocol failure.
  - **Older Servers** ignore the header and answer in full as before.
- Response bodies are bounded after decoding: 128 MiB by default, configurable with `Client(max_response_body_bytes=...)` (and the sync client). httpx decodes `Content-Encoding: gzip` transparently, so before this a small compressed answer could expand without limit in memory.
  - **How:** each response stream is counted as it decodes, inflating at most 1 MiB at a time. It is refused with the new `ResponseBodyTooLarge` before httpx decodes past the limit, and that error is not retried. The bound also applies to runtime external-payload fetches.
  - **Encodings:** the client now asks only for `gzip`, which is what native Server sends. Any other response `Content-Encoding` is refused with `httpx.DecodingError`.
- `WorkflowHandle.result()` and `Client.get_result()` no longer read the run's history for a completed run when the status read already carries that run's `output_envelope`. The status read is `GET /workflows/{id}`, which the result poll makes anyway. Failed, cancelled, terminated and timed-out runs still read the history for their typed failure, and so does a completed run whose status read has no `output_envelope` or names a different run.

## [2.20.0] - 2026-11-19

Both additions need **native Server 3.15.0 or later**, the first Server release that advertises `capabilities.signal_with_start` and the `signal_external_workflow` worker command. Each is discovered from the Server's capabilities and refused before anything is sent on an older Server, so the SDK's supported Server baselines are unchanged and every other feature keeps working on older Servers. Worker protocol (1.20) and control-plane (2) versions are unchanged.

### Added

- `Client.signal_with_start()` (and the sync client's) starts a workflow or reuses its open run and records one signal on it in a single Server transaction, so the run cannot close between a separate start and signal (durable-workflow/.github#222, server#1133). It needs a Server that advertises `capabilities.signal_with_start` (native Server 3.15.0 or later) and raises `RuntimeCapabilityUnsupported` before sending otherwise. An open run, including the newest run after continue-as-new, is reused with its input and deadlines unchanged (`start_outcome == "returned_existing_active"`); `duplicate_policy="fail"` refuses it. A closed run is refused with `run_not_active` unless `closed_run_policy="start_new_run"`, which starts a fresh run after it. `request_id` is the signal's command key (generated as `sdk-python-signal-with-start-<uuid>` when omitted): a retry returns the original receipt, even after the run closed. Every refusal raises the new `SignalWithStartFailed` (a `SignalFailed`) with the Server's `reason`, and nothing was written.
- Workflow code can signal another workflow durably with `ctx.signal_external_workflow(workflow_id, signal_name, args=None, *, run_id=None)` (durable-workflow/.github#223, durable-workflow/server#1134). Yielding it sends the `signal_external_workflow` command and resumes with an `ExternalSignalResult` (`outcome`, `reason`, `target_run_id`, `target_command_id`, `target_signal_id`, `retained`, `delivered`). A missing, closed or refusing target is a returned outcome (`target_not_found`, `target_closed` or `rejected` with the Server's reason), not an exception, because the Server records it as a result and workflow code decides what to do. Arguments travel as an inline Avro payload envelope, like child workflow arguments. A signal name the Server would refuse (blank, a control character below U+0020 or U+007F, more than 191 characters or more than 255 UTF-8 bytes) raises the new `InvalidSignalName` (a `ValueError` with `reason`) in workflow code when the command is created, so nothing is sent and the task does not fail with a 422. The command is yielded on its own; a parallel group or selection member is refused.
  - **Replay safety:** replay matches `ExternalSignalRequested` at the command's sequence and returns the outcome from the following `ExternalSignalDelivered` or `ExternalSignalFailed`. A recorded signal is never sent again, including on a cold replacement worker and while its outcome is not yet recorded. A different target, run, signal name or arguments at that sequence raises `NonDeterministicReplayError`. Existing histories are unchanged.
  - **Server requirement:** native Server 3.15.0 or later. The Worker submits the command only when the Server advertises `signal_external_workflow` in `worker_protocol.server_capabilities` (and lists it in `supported_workflow_task_commands` when that list is present). Otherwise it fails the workflow task with `signal_external_workflow_unavailable` before submitting, so the signal is never sent outside history.

## [2.19.1] - 2026-11-18

### Fixed

- A discarded replay finalized during garbage collection could read the parent workflow's replay clock. Clock reads made while a collection runs now raise `ReplayClockUnavailable`, and recorded history is unchanged (#343, #344). In detail: code run by Python's cyclic garbage collector can no longer read the business replay clock. When a discarded replay (for example an outcome that was never closed and is only reachable from a reference cycle) is collected, CPython finalizes the objects in that cycle in no specified order. If the discarded workflow generator was finalized before the replay lifetime that owns it, its `finally` block ran outside discard handling and `ctx.replay_now()` on a still-active parent workflow returned the parent's time instead of raising `ReplayClockUnavailable`. Whether this happened depended on when an automatic collection had last run, so it showed up as an intermittent test failure on Python 3.10 (#343). `replay_now()` now raises `ReplayClockUnavailable` for every read made while a collection runs on the reading thread.
  - **Replay safety:** no command, history field or recorded value changes. Only reads made from finalizers or weakref callbacks during a collection are affected, and those never ran at a deterministic point in workflow code.

## [2.19.0] - 2026-11-18

### Added

- `WorkflowContext.schedule_origin` returns the schedule fire that started the run as a `ScheduleOrigin` (`schedule_id`, `occurrence_time`, `trigger_number`), or `None` for a run no schedule started (durable-workflow/.github#243). It reads the run's `ScheduleTriggered` history event, so it is available on the first workflow task and identical on replay. `occurrence_time` is the time the scheduler evaluated (the jittered fire time for a tick, the enumerated time for a backfill), not the run's start time, and is `None` for a manual trigger. Histories without the event read `None`, so existing runs replay unchanged.
- A 409 `request_id_ambiguous` refusal from native Server 3.9.2 and later now raises the typed `SignalFailed` or `UpdateFailed` with `reason == "request_id_ambiguous"` and the sent `request_id`, like `request_id_conflict` (durable-workflow/.github#216). It means the command key matches an ambiguous legacy retained identity (a raw legacy key and a hashed key, or keys differing only by case on a case-insensitive database). Nothing was written and no receipt was selected; it is never resent automatically. The new `errors.REQUEST_ID_AMBIGUOUS` names the reason. A legacy receipt retained before the Server recorded command intent is still returned as a receipt with `retained: True` and `intent_verified: False`. Signal and update docstrings now describe command keys as 1-255 Unicode characters, matching the Server limit.

### Fixed

- An `all()` group (`yield [...]`) whose member fails while other members are still running no longer blocks the run. Server wakes the workflow once, for the failure, and never again for that group. The worker used to send the group's whole scheduling batch again on that wake, and native Server refused the completion with `409 parallel_sequence_mismatch` (2.17.2 and 2.18.0 on native Server 3.12.0 and 3.13.0). The first recorded member failure is now raised at the yield as soon as it is recorded, as in Workflow's embedded engine. The other members keep running and their outcomes are ignored. A wake while a group is open, such as a signal, also no longer sends the group again. (#338)
  - **Recorded decision:** the task that raises a failure early first records which member it raised, as a side effect whose result is keyed `durable_workflow.parallel_failure_decision`, at the sequence right after the group. Replay raises exactly that member. History has no workflow-task boundaries, so without the record a member failing after the task read history but before its completion was written would make a later replay choose differently. Workflow code after such a group therefore starts one sequence later.
  - **Replay safety:** a history in which every member settled before the workflow did anything else replays as before, raising the failure with the lowest input position. This is now the documented default for groups with no recorded policy, matching Workflow's embedded engine and the PHP and Rust SDKs. The explicit policies remain tracked in #307.
  - **Visible effect:** when a member fails while a sibling is still running, workflow code after the group, such as a compensation, now starts one sequence later than it would have, because the decision record takes the sequence right after the group. Nothing else about the group changes: the same failure reaches the same `except` block.
  - **Runs already blocked under 2.18.0 or earlier recover after the upgrade.** Upgrade every worker on the task queue to 2.19.0, wait until the group's other members have finished, then repair the run (`WorkflowHandle.repair()` or `Client.repair_workflow()`). The repaired workflow task raises the group's failure on the upgraded worker instead of sending the group again, and the run continues. Upgrading alone is not enough, because native Server sends no new workflow task to a blocked run. Native Server 3.13.0 refuses the repair with `development_workflow_task_repair_active_work_unqualified` while a member is still running, and also when the blocked run has received a signal or an accepted update, so a run in that state stays blocked. Checked on native Server 3.13.0: a run blocked by a 2.18.0 worker stayed `waiting` after the upgrade until it was repaired, then ran its compensation and completed.

## [2.18.0] - 2026-11-18

### Added

- `ActivityRetryPolicy.exponential(...)` creates generated activity retry schedules with a finite 60-second default maximum interval (durable-workflow/.github#219). Omitting `maximum_interval_seconds` caps every generated delay at 60 seconds, so nine total attempts wait `1, 2, 4, 8, 16, 32, 60, 60` seconds. An explicit finite, non-negative `maximum_interval_seconds` selects a different cap; `None`, infinities and NaN are refused. `max_attempts` still counts the first attempt, and the command keeps the existing `backoff_seconds` wire shape and whole-second rounding, so the same policy works for Server-scheduled activities and, through `.to_dict()`, local activities.
  - **Who is affected:** only code that calls the new factory. Nothing changes for existing code. The legacy `ActivityRetryPolicy(...)` constructor keeps its original behavior: omitting `maximum_interval_seconds`, or passing `None`, still applies no cap (with 20 attempts the last generated delay is about three days). Keep using the constructor where an uncapped schedule is intended; the factory has no uncapped mode.
  - **Replay safety:** retry delays are generated when the command is first scheduled and are recorded in history as an explicit `backoff_seconds` list. Histories recorded under 2.17.2 and earlier, including uncapped schedules, replay with their recorded delays unchanged, and explicit backoff lists are never rewritten. Adopt the factory in new workflow definitions or new versions; do not change the policy of a command that an existing run must replay.
- Read-only acknowledged heartbeat checkpoint accessors: `activity.context().last_heartbeat_checkpoint()`, `last_heartbeat_details(result_type=...)`, `last_heartbeat_at()` and `heartbeat_resume_version()`, with the immutable `ActivityHeartbeatCheckpoint` and `ActivityHeartbeatResumeUnavailable`. Activity workers now advertise `activity_heartbeat_resume`. Only a claim that delivers the v1 contract for its own execution, attempt, workflow, run and namespace supplies a snapshot; claims from older or nonparticipating Servers, inline local activities and Server-free tests raise `ActivityHeartbeatResumeUnavailable` instead of inventing an empty checkpoint, and a supported claim with no checkpoint returns `None`. Received details, contract version and acknowledgement time stay immutable across heartbeat outcomes. Installed cold-replacement qualification remains tracked separately. (durable-workflow/.github#218, #333)

### Fixed

- Local activity retries keep their workflow task leased while they wait out a backoff. The worker renews the lease at least every 5 seconds during the wait. Before, a backoff as long as the Server's workflow-task lease (60 seconds by default on native Server, which equals the new generated default cap) let the lease lapse, so the Server reclaimed the task and the local activity ran again from its first attempt. The full backoff is still waited and recorded unchanged. (durable-workflow/.github#219)
- A workflow-task completion the Server refuses over its history-transaction budget (`409` with reason `history_transaction_limit_exceeded` or `completion_budget_exceeded`) now raises `WorkflowTaskHistoryLimitExceeded`, a subclass of `WorkflowTaskCompletionTooLarge`. The worker fails the run once with a non-retryable `fail_workflow` command whose message starts with `Structural limit exceeded:` and names the limit kind, measured value and configured limit when the Server reports them. Previously it reported a workflow-task failure, so a fan-out of about 1,000 × 22 KB arguments (a 30 MB completion, under the 32 MiB wire limit) left the run pending with a failed task and no recorded progress on native Server 3.12.0. This SDK change makes the refusal a typed structural-limit run failure instead of a replay block; it does not make such a fan-out fit. The full fix for documented-size fan-outs, raising native Server's default history-transaction budget above the 32 MiB completion cap, needs native Server 3.13.0 (durable-workflow/server#1231). (durable-workflow/.github#228, #337)

## [2.17.2] - 2026-11-13

### Fixed

- The query client guide, SDK reference and API docstring now document the Server receipt returned by `Client.query_workflow()`, `WorkflowHandle.query()` and the synchronous client. Read `receipt["result"]` for the decoded handler value, including a successful `None`. Runtime behavior is unchanged. (#316, #317)
- Query workers return valid Avro values containing bytes without also trying to serialize those bytes as plain JSON. The authoritative `result_envelope` is unchanged; JSON-compatible results retain their optional plain projection. (#319)

### Changed

- Replay refuses explicit `parallel_group_policy` histories before constructing application state until a qualified policy consumer is enabled. Absent-policy histories retain their wait, failure-selection and clock behavior. Explicit propagation is being prepared behind disabled worker admission. (#307)

### Added

- Experimental timeout-cleanup parser/exception preparation (workflow#863, workflow#1129, server#1201). This patch advertises no timeout-cleanup capability and does not qualify producer delivery or enable timeout cleanup. `CancellationContext.from_dict()` reads the context's optional top-level `cause`: absent or `"cancellation"` is an ordinary cancellation, `"timeout"` marks a timeout-cleanup request (the run passed its work deadline and is now in cleanup), and any other value raises `ValueError`. The context carries no other timeout fields: its existing `cleanup_deadline_at` is the cleanup deadline, and the timeout kind and work deadline stay on the `WorkflowTimeoutCleanupStarted` event. `cause` and `is_timeout` are readable on the context, and `to_dict()` writes `cause` back exactly as received, including an explicit `"cancellation"`, leaving ordinary contexts byte-identical. A timeout request is raised at the authored call as the new experimental `WorkflowTimeoutCleanupRequested`, a subclass of `WorkflowCancelled`, so existing `except WorkflowCancelled:` handlers, such as saga compensation, run on timeout too. It stays `BaseException`-rooted and is not an `asyncio.CancelledError`. Test `cause`, the cross-SDK discriminator, to tell the two apart. `cause` is never inherited: a child cancelled under a timeout request, scoped or not, receives an ordinary cancellation without `cause`.

## [2.17.1] - 2026-11-13

### Fixed

- `Client` refuses supplied `token`, `control_token` and `worker_token` values with edge whitespace or control characters before choosing a role or opening an HTTP client. The error names only the option. Values are never trimmed, and empty values retain their existing fallback behavior. (#304)

- Replay supports histories in which a run's own close settled the work it never awaited (server#1193, workflow#1117/#1121, Workflow 2.28.0). When a run completes, fails or continues as new, each still-open activity, such as a `select()` loser, gets an `ActivityCancelled` with `cancellation_reason: run_closed` just before the terminal event. Replay, query and update replay now skip that cancellation and leave the activity open, as the workflow saw it. It never resolves a selection member, never supplies replay time, and is never taken as a list group's first positional failure. Before this fix, a close's cancellation of a lower-index member could replace the failure the workflow handled. Replay also accepts the new `abandoned_activities` key on `WorkflowCompleted`, `WorkflowFailed` and `WorkflowContinuedAsNew`, which lists abandon-policy activities left running at close.
- Activity workers treat a `run_closed` refusal as final. A completion refused with `recorded: false, reason: run_closed` is split on its `activity_status`, as in the PHP worker. When it is `completed` or `failed`, the activity was an abandon-policy activity that kept running after its run closed and its own outcome closed it: the task counts as completed and logs at info level. Otherwise the close cancelled the activity: its outcome is dropped, the task is reported as aborted (never completed), and a warning is logged. A failure or cancellation report refused with `run_closed` is not reported again and logs at info level. A claim refused with `run_closed` counts as an answered poll, with no failure backoff. A heartbeat refused with `run_closed` raises `ActivityLeaseAuthorityLost` and publishes no outcome, as before.

## [2.17.0] - 2026-11-13

### Added

- `Client.update_outcome()` and `Client.update_outcome_receipt()` read an accepted update's outcome later by its update id with `GET /api/workflows/{workflow_id}/updates/{update_id}`, and never submit the update again (durable-workflow/.github#212, server#1131). `update_outcome()` waits for the outcome by default and returns the decoded result, including `None`, with optional `result_type` decoding. A still-pending update raises the new `UpdateStillPending`, which carries `workflow_id`, `run_id`, `update_name`, `update_id`, `request_id` and `update_status` and tells the caller to read again by update id; it is never returned as `None`. A failed update raises `UpdateFailed`, a rejected one `UpdateRejected`, and an unknown or pruned id the new `UpdateNotFound` (a subclass of `UpdateFailed`). `update_outcome_receipt()` returns the raw receipt and answers at once by default. Both need a Server that advertises `capabilities.update_outcome_reads` (native 3.6.0 and later); on an older Server they raise `RuntimeCapabilityUnsupported` after discovery, without reading or resubmitting anything. `WorkflowHandle` and the synchronous client and handle have the same methods.

- Update outcome reads check the request and answer. An empty, `.` or `..` workflow or update id, an unknown `wait_for` or a non-positive `wait_timeout_seconds` raises `ValueError` before any request, including discovery, so `..` can never resolve onto the workflow's describe route. A successful answer must name the requested `update_id`, carry a string `update_status` and, when it echoes a `workflow_id`, match it. `update_outcome()` returns a value only for a completed receipt. Any other answer raises the new `UnrecognizedUpdateOutcome` with `workflow_id`, `update_id` and `body`, and never returns a value. With `wait_timeout_seconds`, the HTTP timeout becomes that wait plus 30 seconds whenever that is longer than the client's `timeout`, so a long Server-side wait is not cut off.

### Changed

- The `Client.update_workflow()` and `WorkflowHandle.update()` docstrings now say what they always did: they return the Server receipt, not the decoded result, and the Server answers at `wait_for="accepted"` when it is omitted. A receipt with `update_status: "accepted"` is a pending update even though its `result` is `None`.

### Fixed

- A workflow-task completion the Server refuses as too large (Server 3.6.0's typed `413 payload_too_large` with `limit_kind: workflow_task_completion_bytes`, over 16 payload limits, 32 MiB by default) now raises `WorkflowTaskCompletionTooLarge` with the Server's `limit` and the encoded request `size` (durable-workflow/.github#228). The worker no longer reports this as a workflow-task failure, which made the Server retry the same oversized completion or block replay. It never resends the refused completion: it completes the same task once with a non-retryable `fail_workflow` command whose message starts with `Structural limit exceeded: workflow_task_completion_bytes:`, so the run fails with the `structural_limit` failure category and guidance to split the fan-out, use child workflows or continue-as-new. If that follow-up is rejected too, the worker logs it and never calls `/fail`. Other 413 responses and 5xx retries are unchanged.

## [2.16.0] - 2026-11-12

### Added

- Workers with a sticky cache (`sticky_cache_capacity > 0`) advertise `sticky_history_suffix` (#300, server#1017). On Server 3.5.0 or later, a sticky hit receives only the history after the sequence the worker cached, instead of the full history on every workflow task. A suffix is used only when it continues the cached history exactly; otherwise the worker drops the entry and refetches full history.

## [2.15.2] - 2026-11-11

### Fixed

- `Worker.run_until()` now records the schedule-to-start histogram for activity tasks, as `run()` already did (#188).

## [2.15.1] - 2026-11-11

### Fixed

- Local activities no longer retry with zero delay once their backoff list runs out. Each later retry repeats the final backoff entry, as Server-scheduled activities do (durable-workflow/.github#219).

## [2.15.0] - 2026-11-11

### Added

- Worker schedule-to-start histogram `durable_workflow_worker_task_schedule_to_start_seconds` for workflow and activity dispatches, tagged only with `task_kind` and `task_queue`. It requires Server's `claimed_task_ready_age` capability and a valid integer `ready_age_ms`, records Server-computed milliseconds as seconds, preserves real zero and omits missing/invalid samples. The shared metrics contract is pinned at revision 2. Published-Server and installed-package acceptance remains pending in #188.

- Condition wait opens carry a deterministic `python:condition-wait:{ordinal}` occurrence ID for each authored call, including selection members. False-wake reopens preserve the first open's ID and remaining timeout; legacy chains without an ID keep that absence even when later physical opens have an ID. Separate calls and grace waits receive new ordinals. These identities enable unresolved-open deduplication on supporting runtimes. (#259)

- Opt-in typed workflow values (#184). `@workflow.defn(..., typed=True)` decodes the arguments of `run` (after `ctx`) and of every signal, query, update and update-validator handler to their annotations. `ctx.start_child_workflow(..., result_type=T)` decodes a child's result, and `WorkflowHandle.result(result_type=T)` / `Client.get_result(..., result_type=T)` decode a workflow's result on the client. Dataclass and `Enum` values in client workflow, signal, update, query and schedule arguments, child and continue-as-new arguments, and workflow and update results are sent as their neutral values. A typed `TypedValueError` names the path but never the value. Untyped workflows receive plain values as before, so in-flight histories replay unchanged.

- Typed run-activity visibility through `Client.get_run_activities` and `WorkflowHandle.get_activities`, with activity/attempt metadata, exact run/namespace binding, explicit unavailable fields and preserved diagnostic authority. Standalone activity listing is unchanged. Shared delivery remains tracked in durable-workflow/.github#235.

- `ActivityInfo.activity_execution_id` exposes the received logical activity identity without task/attempt/session fallbacks. Prepared local callbacks receive their validated admission ID; inline local callbacks and older claims without an ID expose `None`. These IDs are public idempotency metadata, not live-claim or external-effect authority, and replace no credentials, heartbeat/current-attempt checks, per-effect suffixes or outcome reconciliation. Shared identity acceptance remains tracked in durable-workflow/.github#211.

- Lazy `Client.iter_workflows`, `Client.iter_history` and `WorkflowHandle.iter_history` follow opaque page tokens while retaining only the current page and bounded cursor bookkeeping. They preserve run/filter/namespace identity, follow empty continued pages, stop on early close, and surface HTTP, cancellation and invalid/cyclic cursor errors. Existing one-page methods keep their contracts. (durable-workflow/.github#247)

### Fixed

- Replay consumes an already-open duplicate of a condition wait when the older physical wait is satisfied with a true predicate. A wait opened after that satisfaction remains a separate authored call with its own timeout. (#256)

- Worker batch encoding converts dataclass and Enum workflow results, update results and continue-as-new arguments to neutral Avro values, matching individual command encoding. Typed results previously failed during real Worker submission. (#184)

## [2.14.1] - 2026-11-04

### Fixed

- `wait_condition` predicate fingerprints no longer change across Python versions or worker processes. Every earlier release hashed the predicate's bytecode and the `repr` of its constants. So upgrading Python (for example 3.12 to 3.13) failed replay of every in-flight run at its first wait, and a predicate containing a nested function (a generator expression, a nested lambda, or a comprehension on 3.10 and 3.11) got a new fingerprint in every process, so a restart or cache loss failed replay with `condition_fingerprint_changed`. New waits record a v2 fingerprint (`dwpy2:sha256:...`) computed from the predicate's module, qualified name and a canonical form of its source AST, with no bytecode, addresses, paths or line numbers. Without source (for example `eval` or a REPL) no fingerprint is sent, and the wait is identified by its key and call order. A v1 value recorded by an earlier release still matches when this process computes the same v1; otherwise it is accepted as unverifiable instead of failing replay, so drift in those predicates is no longer detected. A reopen sends the fingerprint its first open recorded, so a wait opened before the upgrade keeps its v1 value, and a keyless wait links a v1 value only within its own chain. A keyless wait without source links its false-wake reopens within its chain, as before. **Rollback and mixed fleets:** a run that opened a wait under this release records a v2 fingerprint, which 2.14.0 and earlier refuse on replay. Don't roll a task queue back below this release once such waits exist, and upgrade every worker on a queue together. (#258)

- Same-line `wait_condition` lambdas whose bodies contain list, dict or set comprehensions share one combined fingerprint on every Python version. Put those predicates on separate lines to detect a change from one candidate to another. (#258)

## [2.14.0] - 2026-11-04

**Upgrade from 2.13.2 and earlier.** Every earlier release fails replay when a condition wait has an orphaned duplicate open whose timer fires later, which Server 3.0.x can record (#253 below).

### Fixed

- Replay no longer fails when a condition wait has an orphaned duplicate open whose timer fires later. Server 3.0.x can record a second open of the same wait while the first is still open (server#1015). The first open's timeout used to end the logical wait in replay, while history continued with the reopened wait, so replay raised `NonDeterministicReplayError`. A wait now counts as reopened when the next open of the same wait was recorded before the earlier wait's own end. A wait that timed out before the next open is still finished, and the next open is a separate call. Every earlier release has this gap; it is not a 2.13.2 regression. (#253)
- Replay now refuses a recorded condition-wait reopen that records a longer timeout than the wait's first open, or that adds or drops the timeout, with a `NonDeterministicReplayError` whose detail starts `condition_wait_reopen_timeout_exceeded`. Earlier versions linked such a reopen silently. Reopens with the full timeout (written before 2.13.2) or with the time remaining (2.13.2 and later) still replay. This matches sdk-php#271. (#248)
- Typed-value refusals never repeat user data. A map entry is named by its position (`scores[entry 1]`), not its key, and a dataclass whose `__post_init__` raises `ValueError` or a payload nested too deeply fails with a non-retryable `TypedValueError` that does not carry the original message. (#252)

### Added

- Opt-in typed activity values (#184). `@activity.defn(..., typed=True)` decodes an activity's positional arguments to its parameter annotations, and `ctx.schedule_activity(..., result_type=T)` decodes the completed result in single calls, parallel groups and selections. Supported types are dataclasses, `Enum` (including `IntEnum` and `StrEnum`), `Optional[T]`, `list[T]`, `dict[str, T]` and scalars; other annotations raise `TypeError` up front. Undeclared keys are ignored and missing fields take their defaults. A mismatch raises the new `TypedValueError`, which names the field path but never the value. It is non-retryable in a typed activity and is raised at the `yield` for `result_type`. Dataclass and `Enum` activity arguments and results are now sent as their neutral values, the same bytes as `dataclasses.asdict()` with each enum's `.value`; these values were refused before. Untyped activities and calls receive plain values as before, so in-flight histories replay unchanged.

## [2.13.2] - 2026-11-04

### Fixed

- A `wait_condition` timeout now counts from when the wait first opens. Before, a signal that left the predicate false reopened the wait with the full `timeout` again, so every such signal pushed the timeout later: a 300-second wait signalled after 2 minutes timed out after 7. The reopen now carries the seconds left before the first open's deadline, rounded up and never below 0, measured at the latest recorded history time. Histories without recorded times keep the authored timeout, and histories written by earlier versions still replay. (#245)
- Replay now enforces the recorded search attributes (Workflow protocol 1.20 replay identity). A workflow whose `upsert_search_attributes` differs from its `SearchAttributesUpserted` history fails replay with a `NonDeterministicReplayError` whose detail starts `search_attribute_value_mismatch`, as memo replay already does for memos. Values are compared as Core's `UpsertSearchAttributesCall` normalizes them (trimmed strings and list items, a blank string as null) and with their types (`1`, `1.0`, `True` and `"1"` differ). An authored tuple is checked as the JSON list it is sent as. Values outside that portable domain, on either side, are refused rather than coerced: non-string or non-portable keys, objects, sets, bytes, maps, non-string list items, non-finite floats and out-of-range integers. A `SearchAttributesUpserted` event without `attributes` is refused rather than skipped, with a detail starting `search_attribute_update_missing`. One without a workflow sequence is refused with `durable_command_sequence_missing` (or `durable_command_sequence_invalid` for zero, negative, string, float or bool) rather than given one, and a second upsert at the same sequence with `duplicate_search_attribute_update`. An upsert that shares its workflow sequence with any other durable command record is refused with `durable_command_sequence_collision`. Every lifecycle row that carries a command's sequence claims it, including activity heartbeat, retry and cancellation-acknowledged rows, child cancellation rows, service operation scheduling, cancellation scope openings, continue-as-new, and cooperative and scope cancellation deliveries, which claim every sequence in their `sequence_span` (absent or null means 1, as in Core; any other value that is not a positive integer is refused with `durable_command_sequence_invalid`); events that only point at a step, such as a signal receipt, an update or a cancellation request, claim no sequence. When the history records `attribute_types`, it must type exactly the update's non-null keys, and each type must be a known type that can hold the value; anything else, including a malformed type value, fails with `search_attribute_type_mismatch`. The SDK's upsert declares no types and the Server records a key's namespace-registered type ahead of the inferred one, so a string may be recorded as `keyword`, `string` or `datetime` and an integer as `int` or `float`; search-attribute type identity is therefore not pinned for Python. History without `attribute_types` keeps value-only identity. Replay diagnostics name reasons, keys, JSON types, sequences and event types, never a recorded or authored value. (#235)

### Corrected

- **2.13.1 claim withdrawn (#237).** The 2.13.1 entry said "The cancellation clock prefers a reused step's `reused_recorded_at`." As an observable result, that is incorrect. The test behind it was not a history Workflow 2.19 can write: it had no redrive `WorkflowStarted` and delivered the cancellation before the reused step. Redrive writes the successor's start and its reused prefix together, so a successor cancellation always follows the prefix and `remaining()` is computed from that delivery. A reused event's `reused_recorded_at` therefore cannot reach the budget, and the preference changes no observable result. Replay behavior is unchanged. The 2.13.1 start-clock change (`ctx.now()` from `replayed_started_at`) is unaffected. Valid successor fixtures replace the evidence, and the 2.13.1 fixture `redrive-start-replayed-clock`, which has only a partial redrive envelope, is registered as non-qualifying.
- **Redrive successor evidence is checked against Core's full cancellation shape (#239).** The test check for a successor's own cancellation now requires what Workflow 28893f97 writes: a root `durable-workflow.cancellation-context/v1` context whose lineage is exactly the request's own address, a null `parent_request_id`, `requested_at` no later than the request, `command_type` `request_cancellation` on the request, and a single-call `call_kind` on the delivery that matches the recorded call. A delivery to a call resolved before the request is refused, and so is any event recorded at an unscheduled step the delivery consumed. The unreleased #236 fixture `redrive-reused-upserts-cancellation-clock` has no `command_type`, so it is registered as non-qualifying and `redrive-successor-reused-upserts-cancellation-clock` replaces it. Tests and fixtures only; replay behavior is unchanged.

### Added

- Replay of Workflow 2.19 redrive reuse is qualified for `MemoUpserted` and for `SearchAttributesUpserted` value identity. Neither event is a replay clock source: `ctx.now()` stays the persisted start time, which on a redriven run is the failed run's start, and the cancellation budget does not move on an upsert. Search-attribute type identity is not qualified. The SDK's upsert declares no `attribute_types`, and the Server records namespace-registered types the SDK cannot see, so recorded types are not compared with authored ones. They are only checked to be well formed and able to hold the recorded value. Signal waits (`SignalWaitOpened`, `SignalReceived`, `SignalApplied`) are scoped out for Python, because the SDK cannot author a Core signal wait. Reused signal-wait events replay for history validity only: a cold replay applies the recorded signal once, takes no time from these events and opens no wait again. This does not qualify Python workers for Core signal waits. (#235)

## [2.13.1] - 2026-11-03

### Fixed

- A run created by redrive now replays from the failed run's start time. `ctx.now()` and `ctx.uuid7()` read `WorkflowStarted.replayed_started_at` when `recovery_kind` is `redrive`, as Core does, so workflow code before the failed step sees the same clock as the failed run. An invalid value is refused rather than ignored. The cancellation clock prefers a reused step's `reused_recorded_at`. (#232)

## [2.13.0] - 2026-11-03

### Added

- `Worker.status()` returns a read-only `WorkerStatus` snapshot for health
  endpoints and orchestrator probes. Readiness requires this worker's own
  acknowledged registration, running pollers and a successful latest Server
  exchange per role; liveness reports event-loop progress, exited pollers and
  stalled requests. Snapshots perform no network I/O and can be read from
  another thread. Adds `WorkerState` and `WorkerRoleStatus`, a runnable probe
  example and a Kubernetes guide. Existing worker behavior is unchanged.

### Fixed

- History-bundle verification and bundle simulation now fail a
  retention-pruned export (`workflow.details_state: "pruned"`) with the
  `history.details_pruned` error, matching PHP Core, instead of reporting it
  as `ok`. Retained bundles and older exports without the marker are
  unchanged.

## [2.12.4] - 2026-11-02

### Added

- Declare minimum stable Server releases per major, including native Server 3.x,
  while preserving the legacy 2.x declaration. Include the compatibility record
  in installed wheels and source distributions and verify it against release
  source. Worker protocol and capability negotiation remain unchanged.

## [2.12.3] - 2026-11-02

### Fixed

- Report exceptions with empty or whitespace-only messages using meaningful
  fallback text, so workflow and activity failures reach callers instead of
  being rejected as invalid failure reports. Preserve the exception type,
  stack trace and task identity in ordinary and supervised activity workers.
- Apply the same blank-message handling to invocable activities, queries and
  update validators while keeping nonblank diagnostic text unchanged.

## [2.12.1] - 2026-10-29

### Fixed

- Preserve the committed condition reopen when another signal arrives during
  a signal's completion. Replacement workers replay both signals exactly once
  without skipping durable waits or weakening definition-drift checks.

## [2.12.0] - 2026-10-27

### Added

- Expose immutable received retry policy and original attempt metadata through
  `ActivityInfo.retry_info`, with explicit unknown, legacy-null and unlimited
  states and a last-configured-attempt check.
- Expose nullable original workflow/run IDs in remote, inline and prepared
  activity contexts without substituting task or activity-attempt IDs.
- Add an optional `run_id` to async and sync signal calls, with canonical
  activity guidance for stable business-event keys and delivery reconciliation.

### Fixed

- Preserve the bound run when `WorkflowHandle.signal` sends a signal, instead
  of silently targeting whichever run is current.

## [2.11.2] - 2026-10-25

### Fixed

- Bound each worker poll HTTP attempt with an absolute deadline, including
  responses that keep sending progress. Preserve cancellation, retry budgets
  and the original poll identity.
- Accept negotiated poll-progress responses alongside ordinary JSON, applying
  their original status and retry headers before normal error handling.
- Warn when a connection failure or gateway error cuts a poll short, naming
  the observed duration and configured wait.

## [2.11.1] - 2026-10-24

### Fixed

- Keep the bounded `Worker.run_until` helper polling after a matching typed
  backend-lock refusal. Backoff stays inside the original caller deadline,
  releases reserved capacity and stops promptly on cancellation. Malformed,
  foreign and fatal refusals retain their existing error behavior.

## [2.11.0] - 2026-10-23

### Fixed

- Bound failure messages, stacks and diagnostic payloads before reporting them.
  The complete encoded request defaults to 1 MiB, including JSON escaping and
  markers, and respects lower configured or discovered limits. Preserve failure
  type, retry policy and claim identity; refuse an identity that cannot fit.

## [2.10.1] - 2026-10-23

### Fixed

- Keep worker deregistration inside the remaining shutdown deadline. When the
  runtime advertises generation-fenced receipts, retry matching transient or
  lost responses with the original registration token. Without advertised
  fencing, use one legacy attempt. Exhausted or uncertain shutdown keeps
  registration removal unconfirmed instead of reporting success.

## [2.10.0] - 2026-10-23

### Added

- Activity and child mock failures in `WorkflowEnvironment` now reach authored
  workflow handlers through replay. Explicit retry budgets invoke each attempt
  without sleeping; per-call counts and a configurable cap keep tests bounded.
- Synchronous callable child workflow mocks alongside canned child results.
- Nexus operation mocks in `WorkflowEnvironment`, keyed by endpoint, service
  and operation. Register canned responses or synchronous callables; workflow
  code receives completion, acceptance or `NexusOperationFailed` through replay.
- Explicit verified `tls_context` configuration for async and synchronous
  clients, including cloned query clients and runtime payload transfers.
  Applications can add a private CA while retaining certifi's public roots.

### Fixed

- Name exception classes and static routes in poll warnings, including
  message-less transport failures, while preserving credential-safe summaries.
  Record local request cancellation as `CancelledError` instead of `pending`,
  including cancellation during transport retry backoff.

- Verify schema-2 history exports, including the lossless Avro memo authority
  and its JSON projection. Retain schema-1 support, reject malformed or unknown
  versions and preserve integrity-only promotion limits. Match the published
  canonical JSON encoding for Unicode and finite floats in checksums/signatures.
- Bound client metric routes to reviewed operation templates, including
  update-validation tasks, worker sessions, streams and Nexus operations.
  Unknown paths emit `unknown`; static poll routes retain `/poll`. Variable
  identifiers and query strings do not create metric series.
- Honor explicitly configured and inherited metric recorders even when they
  evaluate to false, rather than silently replacing them with the no-op.
- Back off workflow, activity and query polling independently after repeated
  HTTP or transport failures, with jitter and a 30-second cap. Successful polls
  reset the delay, and repeated authentication warnings are rate-limited.

## [2.9.1] - 2026-10-22

### Security

- Require a patched certifi trust bundle that removes the affected emSign root.
  Installing this version upgrades older certifi resolutions too. Normal TLS
  and hostname verification and explicit private certificate authorities remain
  unchanged.

## [2.9.0] - 2026-10-22

### Added

- Read-only `WorkflowContext.workflow_id` and `run_id` properties expose the
  original task-bound identity during workflow execution and cold replay.
  Continue-as-new successors keep the workflow ID and receive their own run ID.
  IDs in business arguments remain separate, including numeric strings.

## [2.8.0] - 2026-10-21

### Added

- Capability-gated activity runtime lease renewal, including automatic Worker
  maintenance during loading, callbacks and publication. Preserve the original
  task, attempt, owner and business deadlines without recording application
  progress or adding a protocol floor. Older runtimes retain their behavior.
- A bounded `Client.renew_activity_task_lease` method using the connected
  runtime's affirmative discovery and the Client's actual transport credentials.

### Fixed

- Stop settled activity maintenance independently of cancellation, including
  callbacks that catch cancellation. Late outcomes remain fenced, and a running
  synchronous callback keeps its executor slot until it physically exits.
- Stop default async and synchronous activities when a heartbeat explicitly
  refuses continued execution. Preserve the Server reason separately from
  cancellation and fence completion/failure even when user code catches the
  refusal. The worker frees its slot after the callback exits.

- Reject canonical version markers missing their change ID or supported-range
  bounds. Consistent historical duplicate ranges may still differ when each
  contains the frozen version.
- Share one frozen numeric version across `get_version`, `patched` and
  `deprecate_patch` for the same change ID, while validating each call's range
  and preserving retained duplicate-marker sequences.

## [2.7.0] - 2026-10-21

### Added

- Optional execution telemetry and standard logging correlation for workflow,
  query and activity scopes. The telemetry extra installs only the API;
  applications own providers, exporters, sampling and shutdown.
- Bounded W3C propagation gated by the Server's actual observability capability.
  Recover run parents and validated dispatch/command/outcome links only after
  original poll identities and existing authority fences. Baggage defaults
  empty and is never carried on links.
- Isolated async/thread contexts and fresh provider factories for supervised
  callbacks. Cold replay recovers the run parent without re-emitting completed
  activity attempts. Application request IDs and business values are preserved.

## [2.6.2] - 2026-10-20

### Fixed

- Preserve workflow entry argument-binding refusals before application code
  runs, with truthful Worker capability discovery for compatible deployment
  routing. Workflow body exceptions remain ordinary workflow failures.
- Run synchronous remote activities outside the asyncio event loop so other
  workflow tasks, polls and heartbeats can progress.
- Reject unsupported coroutine signal/update handlers and generator handlers
  before registration or replay, including inherited and wrapped handlers.
  Guard returned values without removing the Worker's existing asynchronous
  query and update-validator support. Local synchronous query/validation helpers
  refuse and close returned coroutines.

## [2.6.1] - 2026-10-19

### Fixed

- Raise `WorkflowAlreadyStarted` for the current Server's
  `instance_already_started` duplicate-start reason, retaining support for the
  historical `duplicate_not_allowed` reason.
- Correct start-policy documentation to `fail` and `use-existing`, including
  active versus closed instances and preservation of original input/deadlines.
  Start admission and workflow lifecycle behavior are unchanged.

## [2.6.0] - 2026-10-18

### Added

- Cooperatively cancel a completion-waiting Nexus service call at its original
  durable boundary when the runtime advertises the owned `workflow_run` binding.
  Preserve the original request, claim-release receipt and cleanup deadline.

### Fixed
- Commit workflow-authored Nexus admission with the original leased workflow
  task. Pending calls wait for durable service history, and cold replay retains
  the original call instead of invoking the operation from the Worker.
- Preserve typed terminal results, failures, external arguments and recorded
  legacy side-effect outcomes across Nexus replay.

## [2.5.1] - 2026-10-10

### Fixed
- Select the legacy patch branch when an existing unmarked history has already
  reached its next durable operation, preserving pending activities without
  scheduling them again.
- Reuse one version decision per change ID and validate each call's supported
  range. Repeated patch calls now record one marker on new histories.
- Replay consistent duplicate markers written by earlier Python SDKs without
  rewriting their histories or shifting committed cancellation boundaries.
  Conflicting decisions remain explicit replay errors.

## [2.5.0] - 2026-10-08

### Added
- Opt-in sticky execution with bounded entries, encoded history bytes and TTL.
  Retain durable history and validate prefixes before reusing Server-issued
  page cursors. Eviction, expiry, replacement and mismatches use cold replay.
- Cache counters and a runnable sticky execution example. Server 2.5.10 exposes
  the replay modes needed for warm history reuse. Workers keep the cache disabled
  unless `sticky_cache_capacity` is positive.

## [2.4.3] - 2026-10-08

### Fixed
- Preserve accepted update handler failures as `UpdateFailed`, including the
  failure message, HTTP status, Server response and workflow, run, update and
  failure identities. Existing `InvalidArgument` catches remain compatible.

## [2.4.2] - 2026-10-07

### Fixed
- Acknowledge replay waiting on an already pending timer, activity or child
  through the existing waiting-for-history protocol. Empty command lists no
  longer produce rejected workflow task completions.
- Reject message-stream completion metadata without commands before sending a
  waiting acknowledgement, preventing stream progress from being discarded.

## [2.4.1] - 2026-10-07

### Fixed
- Keep already scheduled scalar timers, remote activities and child workflows
  pending during signal wakeups and cold worker replay. Replay no longer emits
  another scheduling command for the same recorded operation, including
  shielded cancellation cleanup timers.
- Reject changed timer delays when history records the original delay, while
  preserving compatibility with older histories that omit it.

## [2.3.9] - 2026-10-04

### Fixed
- Honor the configured Client HTTP timeout for ordinary control, discovery and
  worker requests. Explicit long-poll timeouts retain their existing grace.

## [2.3.8] - 2026-10-03

### Fixed
- Preserve the configured worker poll window after Server discovery for workflow,
  activity and query tasks. HTTP grace remains separate, so short polls release
  Server admission slots when requested.

## [2.3.7] - 2026-09-29

### Fixed
- Request bounded workflow history pages in Python workers so long valid
  histories no longer require an unbounded Server poll response. A worker now
  stops rather than replaying partial history if a later page fetch fails.

## [2.3.6] - 2026-09-29

### Fixed
- Keep up to 1,024 verified external payload references in the default worker
  replay cache while retaining the 16 MiB byte limit. This avoids repeated
  downloads for histories with many distinct external payloads.

## [2.3.5] - 2026-09-27

### Fixed
- Return completed workflow results and typed failures when their terminal
  event is beyond the first Server history page. Clients and workflow handles
  can request further pages with the Server's opaque page token.

## [2.3.4] - 2026-09-26

### Fixed
- Retry workflow-task heartbeat after a compatible Server reports temporary
  database loss with an unknown outcome. The worker checks the exact task,
  lease owner, and attempt before resending the same request, including on
  path-prefixed managed runtime URLs. Server 2.4.11 adds this response; older
  Servers retain their existing behavior.

## [2.3.3] - 2026-09-26

### Fixed
- Workers recognize Server's typed long-poll capacity response for workflow,
  activity, and query polls. They release the poll reservation and wait for the
  advertised retry delay without duplicate transport retries or an error warning.
  Unrelated or malformed rate-limit responses keep their existing error path.

## [2.1.0] - 2026-09-23

### Added
- Async and sync clients and selected workflow handles can redrive a failed run
  by source run ID, with an optional idempotency request ID. This requires a
  Server that exposes the run-targeted redrive operation.

### Fixed
- Cold replay reuses completed activities copied into a redrive successor
  without scheduling them again. An uncaught recorded activity failure carries
  its failed-step identity; handled or translated failures do not claim one.

## [2.0.4] - 2026-09-08

### Fixed
- On supporting Servers, retry a draining refusal for a completion payload
  with its exact activity, workflow, or query lease and immutable payload slot.
  Client uploads, unknown capabilities, and hard storage fences remain blocked.
- Preserve computed outcomes during late upload pressure. Existing storage
  retries stay interruptible and do not execute handlers again; Server upload
  allowances, namespace quotas, and stale-lease errors remain authoritative.

## [2.0.3] - 2026-09-08

### Fixed
- Workers now retry retryable storage-admission refusals without re-executing
  handlers or changing task identities. Completed outcomes and prepared payload
  uploads survive acknowledgement retries; successful uploads are not repeated.
- Registration, polling, heartbeat, and completion retries remain interruptible
  during shutdown. Authentication and stale-lease failures remain terminal.

## [2.0.2] - 2026-09-06

### Fixed
- Persisted execution and run deadlines now raise the exported
  `WorkflowTimedOut` exception instead of returning `None` from workflow results.
  This terminal runtime outcome is distinct from the caller's polling
  `TimeoutError`; selected history and other terminal exceptions are unchanged.

## [2.0.1] - 2026-09-02

### Fixed
- Cold replay now treats an intervening durable step as the authoritative
  boundary for later signals and updates, even when they retain an older
  condition sequence. Post-condition activities can therefore complete before
  those receivers advance the workflow without rebinding them to a closed wait.

## [2.0.0] - 2026-09-01

The Python SDK `2.0.0` promotes the qualified release candidate to the stable
2.0 line. This Avro-only SDK release is supported with Server `2.0.0`; JSON
remains HTTP transport and is not a workflow payload codec.
Earlier SDK versions remain historical releases and are not alternate supported
2.0 baselines; no prerelease compatibility shim is provided.

### Added
- Worker registration now explicitly refuses local activities, worker
  sessions, and sticky execution at the portable worker-affinity protocol
  floor instead of advertising an unimplemented routing contract.
- `WorkflowContext.select()` starts independent durable operations and returns
  the first persisted winner with stable member identity. Non-winning handles
  remain available to await or cancel explicitly across replay and restart.
- `WorkflowContext.message_stream()` now consumes named repeated input in
  ordered bounded batches. Runtime-owned cursor and wait metadata survives
  replay, worker replacement, server restart, duplicates, and continue-as-new
  without exposing the reserved transport signal to workflow declarations.
- `WorkflowContext.upsert_memo()` now authors validated memo patches, replays
  `MemoUpserted` identities, carries opaque payload envelopes, and fails before
  completion when runtime capability discovery does not advertise memo updates.
- Workflow Streams are now a first-party client and workflow-authoring surface
  with list, describe, resumable at-least-once subscription, idempotent append,
  close, and error operations. Run-scoped stream items support runtime-mediated
  external payload references, and replay-safe workflow commands derive stable
  per-item idempotency keys from the durable command identity.
- List-yield parallel composition now accepts nested activity, child-workflow,
  and timer groups, schedules every durable leaf through the existing command
  protocol, restores the nested input shape on replay, and keeps stable full
  group paths across restart and duplicate terminal delivery.
- `WorkflowContext.saga()` provides deterministic reverse-order activity
  compensation for failures and cooperative cancellation.
  `SagaCompensationFailed` preserves both the initiating and compensation
  failures as structured diagnostics.
- Clients and workers now externalize large Avro payloads through the
  authenticated namespace runtime using only the runtime URL, namespace, and
  role credential. Opaque references are resolved before decode with bounded
  caching, size/SHA-256 verification, typed retryable and terminal failures,
  and no SDK delete authority over runtime-owned objects. Direct local, S3,
  GCS, and Azure adapters remain explicit self-hosted integrations and are
  never inferred from the runtime's backing driver.
- List-based activity, child-workflow, and timer fan-out now emits the stable
  language-neutral parallel-group identity and path metadata consumed by
  service-mode and embedded replay implementations.
- Declared update validators now run through durable, synchronous pre-accept
  worker tasks. Capability discovery fails closed, validation replay does not
  invoke the handler or commit workflow state, and typed failures preserve the
  Server's retryability and fencing outcomes.
- The optimized `fastavro` payload path now uses the fixed recursive
  `durable_workflow.protocol.Value` schema with explicit named branches and
  Avro single-object framing. Cross-language fixtures cover every branch,
  schema evolution, nested values, and stable policy failures.
- A repeatable benchmark reports JSON, legacy-wrapper, and fixed-schema raw and
  HTTP-envelope sizes plus adapter/encode/decode latency over the shared
  checked-in corpus, with an enforced production-path regression budget
  calibrated with explicit headroom.
- Schedule listing now exposes server-side status, workflow-type, visibility-
  query, page-size, and continuation-token filters on async and sync clients.
  `ScheduleListError` preserves typed filter and cursor refusal evidence.
- `durable-workflow-python-conformance --compose` now accepts nested host
  runner evidence tables, resolved artifact/source aliases, boolean `passed`
  result cells, nested protocol trace planes, and no-PHP audit check aliases
  when composing full published-artifact Python conformance results.
- `durable-workflow-python-conformance --compose` now normalizes runbook-style
  scenario and capability identifiers such as `server-up` and
  `result-returned`, plus common status, trace-plane, and no-PHP audit aliases,
  before evaluating host evidence.
- `durable-workflow-python-conformance --compose` now accepts runner-native
  host evidence aliases such as `scenarioEvidence`, `capabilityResults`,
  `officialCli`, `firstUserFlow`, `traces`, and `languageNeutralityAudit`,
  so full published-artifact runs are not marked uncovered just because the
  runner records observations under natural collection names.
- `durable-workflow-python-conformance` now exposes a host-evidence
  composition contract and `--compose` mode so published-artifact runners can
  turn raw observations into a complete Python parity result document before
  evaluation.
- `durable-workflow-python-conformance` now exposes the Python SDK
  published-artifact parity contract and evaluates host result documents,
  rejecting smoke-only evidence unless the official CLI path, cold first-user
  setup, protocol traces, no-PHP-assumption audit, concrete artifact versions,
  and complete capability table are all present.
- `Client.delete_namespace()` now exercises the namespace lifecycle cleanup
  control-plane surface and returns the server's per-table cleanup counts on
  `NamespaceDescription.deleted`.

### Fixed
- The README and PyPI project description now require Server worker protocol
  `>=1.19,<2.0`. Package and API-reference release validation derive that
  interval from the shipped SDK protocol and reject semantic guidance drift.
- Cold replay now classifies an already-satisfied condition before binding the
  next durable history row. Signals and updates accepted across worker
  replacement can therefore advance through the transient wait without
  consuming the following activity or a later condition wait.
- Yielded continue-as-new commands now preserve pending memo and search-
  attribute upserts in the same order as returned continuations, while replayed
  metadata updates remain consumed exactly once.
- High-level workers now explicitly advertise memo-upsert and typed-search-
  attribute command support when registering with Server. Worker requests use
  protocol 1.19, while direct `Client.register_worker()` callers retain full
  control of their explicit capability list.
- Completed parallel activity, child-workflow, timer, and mixed groups now
  replay results and select failures by their durable yielded positions rather
  than terminal-event recording order. Chronological signals, updates, and
  condition-wait interactions retain their history order.
- Worker workflow, activity, query, update, and update-validation tasks now
  reject every missing, null, or otherwise non-exact root payload codec before
  decoding envelopes or invoking application code. Customer-owned Avro values
  and metadata remain free to use `codec` and `payload_codec` keys.
- Explicit JSON and unknown payload-codec tags now fail closed before null,
  absent, empty-argument, or already-decoded replay shortcuts. Untagged
  no-payload sentinels and Avro-encoded null values retain their intended
  behavior.
- The Python API reference now describes query decorators and query-state
  replay as parts of the shipped server-routed worker query path while keeping
  its Server capability negotiation requirements explicit.
- Workflow and update-validation discovery now use one Server-multiplexed long
  poll per workflow reservation. A worker with one workflow slot can discover
  either task kind promptly without leasing excess replay work, increasing idle
  request load, or hiding poll reservations from heartbeat slot reporting.
- Package publication now treats exact-version PyPI JSON as the authoritative
  integrity surface. The rendered project-page audit remains visible evidence,
  but a client challenge or presentation mismatch no longer blocks creation of
  the matching source prerelease after immutable artifacts have been verified.
- PyPI qualification now keeps exact-version metadata and exact and documented
  prerelease installs release-blocking without requiring the project root or a
  bare install to select a release candidate over historical final releases.
  Stable 2.0 qualification retains strict root and default-install checks while
  preserving non-yanked 0.x history.
- Package metadata now identifies the Python SDK as a release candidate in the
  Durable Workflow 2.0 train and describes the shipped worker-routed query
  path without overstating pre-accept update-validator support.
- Query calls and update wait stages now fail before dispatch with typed,
  actionable errors when Server discovery is missing, unavailable, or
  explicitly lacks the requested capability.
- Worker deregistration treats an already-absent registration as an idempotent
  success, allowing cleanup-first published-artifact conformance runs to
  continue without hiding authorization or other deregistration failures.
- API-reference deployment now installs its exact rendered command from public
  PyPI before handing a candidate to GitHub Pages. Package publication invokes
  the same fail-safe deployment after the release is installable, while a
  delayed or failed publication leaves the prior reference live.
- The published API reference now renders its exact prerelease installation
  command and qualified Server pairing from the package release manifest.
- Worker shutdown now quiesces inline `run_until()` work and fully stops the
  query-poller thread before deregistration. A worker that cannot stop every
  execution path by its shutdown deadline reports a failure and keeps its
  registration instead of allowing stale completions after lease recovery.
- Workers configured with only `worker_token` can now authenticate cluster
  discovery and complete registration, polling, heartbeat, and graceful
  deregistration without receiving a control credential. Actual worker and
  control operations remain fail-closed across credential roles.
- Successful worker registrations are now removed through the worker protocol
  after pollers and in-flight tasks drain. Shutdown is idempotent, surfaces
  authentication and protocol failures, and retains cleanup context without
  replacing a primary worker-loop failure.
- Scoped worker and control tokens are no longer substituted across protocol
  planes. Missing role-appropriate credentials fail before transport, while the
  shared token continues to authorize both planes.
- The MkDocs search overlay no longer widens the document beyond responsive
  viewports, keeping search and navigation usable without horizontal panning.
- Client construction now rejects base URLs with a terminal SDK-owned `/api`
  suffix, query, or fragment while preserving self-hosted and managed-runtime
  path prefixes. The quickstart also uses unique durable workflow identities
  and documents typed duplicate-start handling.
- Current condition-timeout history uses explicit timer and condition identity
  without adjacency inference, while the metadata-poor historical shape keeps a
  narrowly bounded replay fallback. Interleaved updates and signals no longer
  shift the ordinary activity cursor.
- Worker registration now advertises each workflow's declared signal, query,
  and update contract with typed parameter metadata, allowing the server to
  admit declared Python workflow updates while preserving typed refusals.
- Explicit release recovery rejects terminally superseded plans before and
  after publication preflight while keeping completed-plan verification
  idempotent.
- Synchronous clients now keep their async HTTP connection pool, returned
  handles, and cleanup on one client-owned event loop for the client's lifetime.
- Worker-routed queries now replay signal-woken condition waits that reopen the
  same logical wait until all recorded signals have been applied, so long-lived
  queryable workflows report the latest signal-mutated state.
- Python conformance CLI evidence now accepts terminal stdout/JSON captured on
  nested CLI command records while still rejecting generic scenario outputs as
  proof of the public CLI result path.
- Python conformance source-policy evidence now accepts the explicit
  `local_product_source_checkouts_used=false` published-artifact runner alias.
- `durable-workflow-python-conformance --compose` now accepts actual CLI
  terminal-result evidence from `workflow:start --wait`, `workflow:describe`,
  and `workflow:show-run --follow` instead of only generic result aliases.
- `durable-workflow-replay-conformance` now declares `outcome: pass` when
  every required Python replay shard scenario passes, so full replay evidence
  is no longer reported as non-passing.
- Worker query tasks now treat null or empty compact history payload fields as
  missing when a history export carries the durable activity result or signal
  arguments, so cold replay after worker restart does not answer queries from
  an unmodified workflow instance.
- Worker query tasks now replay from the bundled history export when the
  inline task history is empty or truncated, so cold query replay reconstructs
  activity-derived state instead of answering from a fresh workflow instance.
- Python parent workflows now decode successful child workflow completions from
  the server's documented `ChildRunCompleted.output` history payload, while
  still accepting the older `result` alias. This prevents completed child
  workflow returns from replaying as `None`.
- Condition-wait replay now binds signals that arrive during a leased
  workflow task to the next recorded wait when the server history records
  those signals before the task's `ConditionWaitOpened` row. This avoids
  applying rapid signal batches to the previous wait and prevents replay from
  completing with a later wait/timer history step left unconsumed.
- Condition-wait replay now prefers the recorded event-order wait binding over
  a signal's stored `workflow_sequence` when several signals arrive before a
  reopened wait. This handles server histories where later signals are accepted
  while the previous wait is still open but must replay against the next
  physical wait.
- Condition-wait replay now lets a true predicate finish the current wait
  before any following same-key wait is considered stale terminal history.
  This keeps query and signal replay aligned with histories that include
  unresolved `ConditionWaitOpened` plus condition-timeout `TimerScheduled`
  rows after a replayed false reopen, while preserving pending sequential
  same-key waits and resolved reopens that must remain replay history.
- Workflow workers now report unhandled workflow-task execution errors back to
  the server instead of leaving the leased task pending until the lease or CLI
  wait times out. This lets the server observe and retry or fail the task
  promptly when command serialization or interceptor code raises after a task
  has been claimed.
- Workflow-task completion now retries transient transport failures and server
  throttling/5xx rejections before preserving emitted commands or reporting a
  definite task failure, reducing stuck waiting runs when a signal-satisfied
  wait completes immediately after replay-driven query activity.
- Ambiguous workflow-task completion failures no longer get reported back as
  durable task failures after commands have been produced. Definite server
  rejections are still treated as failed workflow tasks even when the
  best-effort failure report cannot be sent, but transport/ownership ambiguity
  preserves the emitted commands so replay-driven signal completion is not
  converted into a stuck failed task.
- Repeated condition-wait openings for the same logical wait now replay through
  every matching signal before deciding whether the wait is still pending, so
  long-running signal/query workflows do not get stuck on the first signal.
- Signal and update receivers recorded while a condition wait is open now
  replay at that specific wait, so later signal-driven waits are not satisfied
  or consumed too early when no activity or timer result separates them.
- Signal and update receivers recorded after an activity result now replay after
  the workflow consumes that activity result, so receiver-mutated state is not
  overwritten by deterministic post-activity setup before a `wait_condition`.
- Python workflow replay now throws terminal `ActivityFailed` history events
  into the generator as a typed `ActivityFailed` exception, including the
  recorded activity and failure metadata. Activity-only saga workflows can
  catch the exception and schedule compensation instead of replaying the
  original activity command again.
- Worker heartbeat `process_metrics` now report instantaneous values
  instead of process-lifetime aggregates. `cpu_percent` is the share of
  wall time the worker spent on CPU during the interval since the
  previous heartbeat (previously the lifetime average, which converged
  to a fixed value within minutes and stopped tracking live load), and
  `memory_bytes` is the current resident set size sampled from
  `/proc/self/statm` on Linux (previously `ru_maxrss`, which is the
  process-lifetime high-water mark and never decreased after a startup
  spike). Platforms without `/proc` no longer report `memory_bytes`
  rather than reporting a misleading peak. The heartbeat protocol shape
  is unchanged; the server records whatever the worker sends, so the
  Worker Status surface starts showing accurate live numbers as soon as
  workers upgrade.

### Changed
- Release-plan recovery now consumes immutable, exact-version release-note
  preparation authority before publishing a newly recorded plan.
- `tests/test_client.py` now closes the `schedule.history` polyglot
  parity slice. `test_get_schedule_history_matches_polyglot_fixture`
  asserts the full decoded payload envelope per event (`id`,
  `recorded_at`, `payload`, plus the workflow attribution fields)
  so the Python parity check covers the same wire content the CLI
  parity check covers when it asserts the printed JSON envelope
  matches the shared fixture's `response_body`. A companion
  `test_iter_schedule_history_walks_polyglot_fixture` exercises
  `Client.iter_schedule_history` against the shared fixture to lock
  in the cursor-advance semantics across pages.

### Notes
- Stable 2.0 remains gated on published-artifact qualification. Server-routed
  Python queries and synchronous pre-accept update validation are implemented;
  validator-bearing workers fail closed when discovery cannot prove that the
  Server enforces the acceptance boundary.

## [0.4.18] — 2026-05-08

### Added
- `durable-workflow-replay-verify` and `durable-workflow-history-bundle-verify`
  console scripts plus matching Python APIs (`verify_replay`,
  `verify_golden_history`, `simulate_bundles`,
  `verify_history_bundle`, `aggregate_verdicts`,
  `promotion_decision_for*`). These produce verdicts and
  `promotion_decision` values that match the platform replay
  contract, replay cross-runtime golden histories against registered
  workflow classes, and integrity-check exported history bundles for
  promotion gates.
- `InvocableActivityHandler`, `handle_invocable_http_request`,
  `handle_invocable_lambda_event`, and
  `lambda_invocable_activity_handler` for activity-grade external
  execution from HTTP servers and serverless runtimes. The carrier
  shares the external-task input/result envelope with first-party
  workers and rejects workflow-task inputs.
- `CONFORMANCE.md` — per-repo platform conformance claim listing the
  fixtures this SDK serves, the targets it claims (`official_sdk`,
  `worker_protocol_implementation`), and the release gate that blocks
  PyPI publication when conformance regresses.
- `docs/reference/invocable.md` covering the invocable adapter for
  the generated API reference site.

### Changed
- Worker registration enforces the `worker_protocol.version: "1.1"`
  feature floor advertised by `/api/cluster/info` and fails closed
  with a clear error when the server's advertised feature set is
  missing capabilities the SDK relies on.
- Workers and the serializer reject unsupported payload codecs at
  encode and decode time instead of silently passing the raw bytes
  through; misconfigured deployments surface a typed error instead
  of a downstream decode failure.
- Built-package smoke (`scripts/smoke-built-package.py`) now verifies
  installed wheel and source distribution metadata, the PEP 561
  `py.typed` marker, every name in `__all__`, that reference modules
  resolve from `site-packages` rather than the source checkout, and
  that the README quickstart still replays. The PyPI/TestPyPI publish
  workflow runs the smoke before uploading artifacts.

## [0.4.3] — 2026-04-24

### Added
- `Client.get_schedule_history(schedule_id, *, limit=None, after_sequence=None)`
  returns one `ScheduleHistoryPage` of the schedule's audit stream, and
  `Client.iter_schedule_history(...)` is an async iterator that walks every
  remaining `ScheduleHistoryEvent` with paging hidden. `ScheduleHandle`
  exposes the same surface as `handle.history(...)` and
  `handle.iter_history(...)`. History remains available for deleted
  schedules so post-mortem review still works after a schedule is
  removed.

## [0.4.2] — 2026-04-24

### Added
- `WorkflowEnvironment` now drives `continue_as_new` chains end-to-end.
  Each link's input, workflow type, history, and terminal command are
  exposed through the `runs` / `run_count` properties, signals can be
  queued for a specific link via `env.signal(..., run=N)`, and chains
  that switch workflow types use the new `env.register_workflow(cls)`
  registration. Chain length is bounded by `continue_as_new_limit`
  (default `50`); exceeding the limit raises `RuntimeError` so tests
  catch runaway continuations.

## [0.4.1] — 2026-04-23

### Changed
- `Client.set_namespace_external_storage` (and its sync facade) now takes the
  namespace as `name`, matching `describe_namespace`, `create_namespace`, and
  `update_namespace`. The 0.4.0 spelling `namespace=` is still accepted as a
  deprecated keyword alias that emits a `DeprecationWarning`; it will be
  removed in a future release. Passing both `name` and `namespace` raises
  `TypeError`.

## [0.4.0] — 2026-04-23

### Added
- Workflow control-plane parity across the async and sync clients for list,
  describe, cancel, terminate, history, history export, and run visibility,
  plus a public history replayer and released golden replay fixtures.
- Task-queue, worker, and namespace control-plane coverage for build-id rollout
  visibility, drain/resume mutation, worker build-id reporting, namespace
  controls, activity-task operations, schedule visibility/mutation, and search
  attribute management.
- External payload storage support for reference envelopes, object-store
  drivers, expiry metadata, retention/delete helpers, storage policy parity,
  and verified-byte caching.
- Bridge webhook client support, invocable activity carrier support, replay-safe
  UUIDv7 and patch-marker helpers, worker interceptors, payload codec batching,
  and explicit Avro payload adapters.

### Changed
- PyPI/TestPyPI publish builds now run the installed-package smoke before
  uploading artifacts, so release candidates verify the wheel and source
  distribution import from site-packages and replay the README quickstart.
- Polyglot parity coverage now spans CLI/Python shared control-plane fixtures,
  including workflow maintenance, task queues, storage drivers, and system
  maintenance endpoints, reducing drift between released SDK behavior and other
  Durable Workflow surfaces.

## [0.3.1] — 2026-04-21

### Changed
- **Breaking (pre-1.0):** `WorkflowCancelled` and `ActivityCancelled` now inherit
  from `BaseException` (not `DurableWorkflowError` / `Exception`), so a generic
  `except Exception:` block in activity code or result handlers no longer
  silently swallows cancellation. Callers that relied on catching cancellation
  via `except Exception:` or `except DurableWorkflowError:` must now either
  catch the class by name (e.g. `except (ActivityCancelled, WorkflowCancelled):`)
  or catch `BaseException`. Mirrors the standard-library precedent set by
  `asyncio.CancelledError` and `KeyboardInterrupt`.

## [0.3.0] — 2026-04-19

### Added
- Plane-scoped SDK bearer tokens: `Client(..., control_token=..., worker_token=...)`
  and the sync wrapper now support least-privilege server deployments where
  operator/admin credentials are separate from worker credentials. The existing
  `token=` argument remains the shared fallback.
- `Worker.run_until(workflow_id=..., timeout=...)` for examples, smoke tests,
  and single-workflow scripts that need to run a worker until one workflow
  reaches a terminal state.
- A Docker Compose order-processing example under `examples/order_processing`
  that starts a local server and runs a multi-activity Python workflow
  end-to-end.
- `ctx.wait_condition(...)` durable primitive with replayer support, for
  workflows that pause until a signal- or update-driven predicate holds.
- `@workflow.signal`, `@workflow.query`, and `@workflow.update` decorators
  with in-workflow dispatch: signals apply during replay, queries execute
  against a replayed workflow instance, and updates run on a worker with
  acceptance + application recorded in history.
- `ctx.sleep(seconds)` sugar over `StartTimer` for readability.
- In-process `WorkflowEnvironment` testing harness that boots a worker
  and client against a fake server for unit-style tests without Docker.
- Activity retry policy support: `ActivityRetryPolicy(...)` on
  `ctx.schedule_activity(...)` serializes retry bounds onto the
  server-side command.
- SDK metrics hooks (`MetricsRecorder` / `PrometheusMetricsRecorder`)
  for worker-side operational telemetry.

### Changed
- Worker compatibility checks now use `/api/cluster/info` protocol manifests
  as the authority instead of the top-level server app version. SDK 0.3.x
  requires `control_plane.version: "2"`,
  `control_plane.request_contract` schema
  `durable-workflow.v2.control-plane-request.contract` version `1`, and
  `worker_protocol.version: "1.0"`. Missing, unknown, or undiscoverable
  compatibility states fail closed.
- `Client.get_result()` now decodes `WorkflowCompleted` output with the event
  or workflow payload codec instead of assuming JSON.
- History-event decoding in `client.py` and `workflow.py` now requires the
  server's canonical PascalCase `event_type` values (`WorkflowCompleted`,
  `ActivityCompleted`, `TimerFired`, etc.). The prior snake_case fallback
  and the `output`-or-`result` key fallback on `WorkflowCompleted` have
  been removed; unknown event-type shapes are ignored instead of silently
  tolerated. (#432)

## [0.2.0] — 2026-04-17

### Added
- Runtime server version compatibility check at worker registration. On
  `Worker.run()`, the SDK now calls `/api/cluster/info` and refuses to
  register against a server whose major version falls outside the set the
  SDK knows how to talk to. This prevents a 0.2.x worker from silently
  attempting to drive a future breaking-release server. (#302)
- `Client.get_cluster_info()` — fetches the server version and declared
  capability manifest from `/api/cluster/info`.
- Avro payload codec support as a core runtime dependency.
  `serializer.encode()`, `serializer.decode()`, and
  `serializer.envelope()` now accept a `codec=` argument, and
  `decode_envelope()` honors the inner codec tag. The Worker decodes
  Avro-coded activity arguments and echoes the inbound codec on its
  `complete_activity_task` result. Wire format is the Durable Workflow
  generic-wrapper (base64 of `0x00` + Avro binary of a `{json: string,
  version: int}` record), byte-compatible with the PHP
  `Workflow\Serializers\Avro` serializer. (#362)

### Changed
- Avro is now the default codec for new payloads produced by the client,
  serializer helpers, schedules, workflow commands, and activity results.
  JSON payloads remain supported for compatibility with existing history.
- Replayed activity results now decode using the event payload codec.

## [0.1.0] — 2026-04-12

Initial PyPI release. HTTP+JSON worker and client for the Durable
Workflow server, covering workflow authoring, activity execution, signal
and update commands, and the worker protocol over long-poll HTTP.
