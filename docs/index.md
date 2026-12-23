---
title: Durable Workflow Python SDK
description: Write a process with many steps as ordinary Python code. After a crash or a deploy, it carries on where it stopped.
hide:
  - toc
---

<div class="dw-landing" data-docs-surface="python-sdk-landing" markdown="1">

<section class="dw-hero" aria-labelledby="durable-workflows-in-python" markdown="1">

<div class="dw-hero__copy" markdown="1">

<p class="dw-eyebrow">Python SDK 2.14.1 · Python 3.10 or newer</p>

# Durable workflows in Python.

Write a process with many steps as an ordinary Python function. After a crash, a
deploy or a three-day wait, it carries on where it stopped.

<div class="dw-hero__actions">
  <a class="dw-button dw-button--primary" data-docs-destination="local-self-hosted" data-access="no-account-required" href="#first-workflow">Run your first workflow <span aria-hidden="true">→</span></a>
  <a class="dw-button dw-button--secondary" data-docs-destination="guides" href="#guides">Guides</a>
</div>

</div>

<div class="dw-example" markdown="1">

<div class="highlight dw-example__code"><pre><code id="dw-example-code"></code></pre></div>

<div class="dw-example__install" data-docs-action="install" markdown="1">

```bash
pip install durable-workflow
```

</div>

</div>

</section>

<section class="dw-section dw-model" aria-labelledby="how-the-pieces-fit" markdown="1">

## How the pieces fit

Your code runs in your own processes. The Server records every step and hands out
the next one.

<ul class="dw-role-grid" aria-label="SDK concepts">
  <li><a class="dw-role-card" data-sdk-role="workflow" href="guides/workflows/" ><span class="dw-role-card__step">01</span><strong>Workflow</strong><span>Says which steps to take, and in which order.</span><span class="dw-role-card__link">Write a workflow →</span></a></li>
  <li><a class="dw-role-card" data-sdk-role="activity" href="guides/activities/" ><span class="dw-role-card__step">02</span><strong>Activity</strong><span>Does one step, such as a payment or a query. If it fails, it can run again.</span><span class="dw-role-card__link">Write an activity →</span></a></li>
  <li><a class="dw-role-card" data-sdk-role="worker" href="guides/workers/" ><span class="dw-role-card__step">03</span><strong>Worker</strong><span>The process that runs your workflows and activities.</span><span class="dw-role-card__link">Run a worker →</span></a></li>
  <li><a class="dw-role-card" data-sdk-role="client" href="guides/client/" ><span class="dw-role-card__step">04</span><strong>Client</strong><span>Starts workflows from your app, and asks for results.</span><span class="dw-role-card__link">Use the client →</span></a></li>
</ul>

</section>

<section class="dw-section dw-first-run" id="first-workflow" data-docs-journey="local-self-hosted" data-workflow-type="greeter" data-activity-type="greet" data-task-queue="python-workers" aria-labelledby="run-your-first-local-workflow" markdown="1">

## Run your first local workflow

One Python file holds the whole example: a workflow, its activity, a worker that
runs both, and a client that starts a run. You need Docker, and Python 3.10 or
later.

### 1. Start Server { #start-server }

The Server runs on your machine. Clients and workers identify themselves with its
token, here `dev-token`.

<div id="start-server-code" markdown="1">

```bash
docker rm -f durable-workflow-server >/dev/null 2>&1 || true
docker run -d --name durable-workflow-server \
  -p 127.0.0.1:8080:8080 \
  -v durable-workflow-quickstart:/app/database \
  -e DW_AUTH_TOKEN=dev-token \
  -e DW_WATERLINE_ENABLED=true \
  -e DW_WATERLINE_COOKIE_SECURE=false \
  durableworkflow/server:3 &&
until curl -sf http://localhost:8080/api/ready >/dev/null; do sleep 1; done &&
echo "The Server is ready."
```

</div>

<div class="dw-quickstart-grid" markdown="1">
<div class="dw-quickstart-copy" markdown="1">

<p class="dw-eyebrow">Step 2 of 3</p>

### Save `hello.py` { #save-greeter }

First [start Server](#start-server) and create a project with the SDK:

<div id="create-project-code" markdown="1">

```bash
mkdir hello-workflow && cd hello-workflow
python3 -m venv .venv && . .venv/bin/activate
pip install durable-workflow
```

</div>

Then save this program as `hello.py` and [run it in step 3](#run-greeter). The
worker runs your workflow and its activity. The client starts a run and waits for
the result.

</div>
<div class="dw-quickstart-code" markdown="1">

<div id="greeter-program-code" markdown="1">

```python
import asyncio
from uuid import uuid4

from durable_workflow import Client, Worker, activity, workflow


# An activity does the work that can fail: it calls APIs, databases and so on.
@activity.defn(name="greet")
def greet(name: str) -> str:
    return f"hello, {name}"


# A workflow yields activities. The Server records every result, so a restarted
# worker goes on where the workflow was.
@workflow.defn(name="greeter")
class GreeterWorkflow:
    def run(self, ctx, name):
        result = yield ctx.schedule_activity("greet", [name])
        return result


async def main():
    workflow_id = f"greet-{uuid4().hex}"
    async with Client("http://localhost:8080", token="dev-token") as client:
        worker = Worker(
            client,
            task_queue="python-workers",
            workflows=[GreeterWorkflow],
            activities=[greet],
        )
        handle = await client.start_workflow(
            workflow_type="greeter",
            workflow_id=workflow_id,
            task_queue="python-workers",
            input=["world"],
        )
        await worker.run_until(workflow_id=workflow_id, timeout=30.0)
        print(await client.get_result(handle))


if __name__ == "__main__":
    asyncio.run(main())
```

</div>

</div>
</div>


### 3. Run it { #run-greeter }

<div id="run-program-code" markdown="1">

```bash
python hello.py
```

</div>

<div class="dw-checkpoint" markdown="1">

The program prints the result of the workflow:

<div id="workflow-output-code" markdown="1">

```text
hello, world
```

</div>

</div>

Each start is a new run, so you can run the program as often as you like. Open
<http://localhost:8080/waterline> and enter `dev-token` to see your runs and their history.
`docker rm -f durable-workflow-server` removes the Server and its data.

**Next:** [retry a failing activity, wait for a signal and call other
workflows](https://durable-workflow.com/docs/polyglot/python/). A worker that runs
for good calls `await worker.run()` in a process of its own. It finishes its running
tasks on SIGTERM and Ctrl+C. For production, use a
[Server with its own database and tokens](https://durable-workflow.com/docs/polyglot/server/).

</section>

<section class="dw-section dw-depth" aria-labelledby="guides" markdown="1">

## Guides

<div class="dw-link-grid">
  <a class="dw-link-card" href="guides/messages/"><strong>Talk to a running workflow</strong><span>Send a signal, change something with an update, or ask with a query.</span><span>Read →</span></a>
  <a class="dw-link-card" href="guides/workflows/#the-first-of-two-steps"><strong>Wait for the first of two</strong><span>For example an approval or a deadline.</span><span>Read →</span></a>
  <a class="dw-link-card" href="guides/errors/"><strong>Handle errors</strong><span>Say why a step failed, and react to it in the workflow.</span><span>Read →</span></a>
  <a class="dw-link-card" href="guides/testing/"><strong>Test without a Server</strong><span>Run a workflow in memory. Three days pass at once.</span><span>Read →</span></a>
  <a class="dw-link-card" href="guides/workflows/#change-the-code-while-runs-are-open"><strong>Change code while runs are open</strong><span>Keep old runs on the old path.</span><span>Read →</span></a>
  <a class="dw-link-card" href="guides/client/#schedules"><strong>Start on a schedule</strong><span>Every night, every hour, or once a month.</span><span>Read →</span></a>
  <a class="dw-link-card" href="guides/observing/"><strong>See what happens</strong><span>Logs, metrics and traces.</span><span>Read →</span></a>
  <a class="dw-link-card" href="sdk-reference/"><strong>API reference</strong><span>Every class, method and option.</span><span>Read →</span></a>
</div>

The guides here cover this SDK. The [Durable Workflow
docs](https://durable-workflow.com/docs/introduction/) explain the concepts and how to run
a Server. For a whole project, see the [Django
app](https://github.com/durable-workflow/sample-app/tree/main/apps/python-django) in our
Sample App. Releases are on [PyPI](https://pypi.org/project/durable-workflow/), and the
source is on [GitHub](https://github.com/durable-workflow/sdk-python).

</section>

</div>
