---
title: Durable Workflow Python SDK
description: Install the first-party Python SDK and run a durable workflow on self-hosted Server.
hide:
  - toc
---

<div class="dw-landing" data-docs-surface="python-sdk-landing" markdown="1">

<section class="dw-hero" aria-labelledby="durable-workflows-in-python" markdown="1">

<div class="dw-hero__copy" markdown="1">

<p class="dw-eyebrow">Python SDK · 2.14.1 published</p>

# Durable workflows in Python.

Define workflows and activities, run an async worker, and start durable work
from Python with self-hosted Server.

<div class="dw-hero__actions">
  <a class="dw-button dw-button--primary" data-docs-destination="local-self-hosted" data-access="no-account-required" href="#first-workflow">Run with Server <span aria-hidden="true">→</span></a>
  <a class="dw-text-link" data-docs-destination="api-reference" href="reference/client/">API reference</a>
</div>

<p class="dw-hero__facts"><span>Python 3.10+</span><span>Async-first</span><span>Fully typed</span></p>

</div>

<div class="dw-install-card" data-docs-action="install" markdown="1">

## Install

<div id="install-package-code" markdown="1">

```bash
pip install durable-workflow
```

</div>

Use a virtual environment and lock the resolved package version with the rest
of your application dependencies.

<p class="dw-install-card__links"><a data-docs-destination="pypi" href="https://pypi.org/project/durable-workflow/">View on PyPI</a><a data-docs-destination="github" href="https://github.com/durable-workflow/sdk-python">Source on GitHub</a></p>

</div>

</section>

<section class="dw-section dw-model" aria-labelledby="how-the-pieces-fit" markdown="1">

## How the pieces fit

A client asks the runtime to do durable work. A worker receives tasks and
dispatches them to your workflow and activity code.

<ul class="dw-role-grid" aria-label="SDK concepts">
  <li><a class="dw-role-card" data-sdk-role="client" href="reference/client/" ><span class="dw-role-card__step">01</span><strong>Client</strong><span>Starts and controls workflow runs from your app.</span><span class="dw-role-card__link">Client API →</span></a></li>
  <li><a class="dw-role-card" data-sdk-role="worker" href="reference/worker/" ><span class="dw-role-card__step">02</span><strong>Worker</strong><span>Polls a task queue and dispatches registered handlers.</span><span class="dw-role-card__link">Worker API →</span></a></li>
  <li><a class="dw-role-card" data-sdk-role="workflow" href="reference/workflow/" ><span class="dw-role-card__step">03</span><strong>Workflow</strong><span>Describes replay-safe orchestration and durable decisions.</span><span class="dw-role-card__link">Workflow API →</span></a></li>
  <li><a class="dw-role-card" data-sdk-role="activity" href="reference/activity/" ><span class="dw-role-card__step">04</span><strong>Activity</strong><span>Performs side effects such as API calls and database work.</span><span class="dw-role-card__link">Activity API →</span></a></li>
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
docker run -d --name durable-workflow-server -p 127.0.0.1:8080:8080 \
  -e DW_AUTH_TOKEN=dev-token -e DW_WATERLINE_ENABLED=true \
  -e DW_WATERLINE_COOKIE_SECURE=false durableworkflow/server:3
until curl -sf http://localhost:8080/api/ready > /dev/null; do sleep 1; done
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

<section class="dw-section dw-runtime" id="runtime-choices" aria-labelledby="run-durable-workflow-server" markdown="1">

## Run Durable Workflow Server

<div class="dw-runtime-grid">
  <article class="dw-runtime-card dw-runtime-card--primary" data-runtime="self-hosted" data-access="no-account-required">
    <span class="dw-tag">Available without an account</span>
    <h3>Self-hosted Server</h3>
    <p>Run the published Server image locally, then follow the complete Python journey above.</p>
    <a class="dw-text-link" data-docs-destination="self-hosted-quickstart" href="#first-workflow">Start locally <span aria-hidden="true">→</span></a>
  </article>
</div>

</section>

<section class="dw-section dw-depth" aria-labelledby="continue-building" markdown="1">

## Continue building

<div class="dw-link-grid">
  <a class="dw-link-card" data-docs-destination="sdk-guide" href="https://durable-workflow.com/docs/polyglot/python/"><strong>Python SDK guide</strong><span>Tutorials, architecture, testing, and operations.</span><span>Read the guide →</span></a>
  <a class="dw-link-card" data-docs-destination="api-reference" href="reference/client/"><strong>Generated API reference</strong><span>Signatures, return types, exceptions, and public modules.</span><span>Browse reference →</span></a>
  <a class="dw-link-card" data-docs-destination="pypi" href="https://pypi.org/project/durable-workflow/"><strong>PyPI package</strong><span>Release files, Python requirements, and package metadata.</span><span>Open PyPI →</span></a>
  <a class="dw-link-card" data-docs-destination="github" href="https://github.com/durable-workflow/sdk-python"><strong>SDK source</strong><span>Examples, changelog, source, and contribution guide.</span><span>View source →</span></a>
  <a class="dw-link-card" data-docs-destination="main-docs" href="https://durable-workflow.com/docs/introduction/"><strong>Durable Workflow docs</strong><span>Concepts, runtime choices, operations, and platform guides.</span><span>Open the docs →</span></a>
  <a class="dw-link-card" data-docs-destination="capability-authority" href="https://durable-workflow.com/docs/capabilities/"><strong>Capability authority</strong><span>The supported SDK, runtime, protocol, and feature matrix.</span><span>Check capabilities →</span></a>
  <a class="dw-link-card" data-docs-destination="compatibility-authority" href="https://durable-workflow.com/docs/compatibility/"><strong>Version compatibility</strong><span>Compatibility contracts and machine-owned release boundaries.</span><span>Check compatibility →</span></a>
  <a class="dw-link-card" data-docs-destination="python-django-app" href="https://github.com/durable-workflow/sample-app/tree/main/apps/python-django"><strong>Sample App Django app</strong><span>A Django project on this SDK. Run it with <code>scripts/dev python-django</code>.</span><span>Open the app →</span></a>
</div>

</section>

<section class="dw-section dw-version" aria-labelledby="versioning" markdown="1">

## Versioning

SDK releases follow semantic versioning and negotiate runtime
capabilities with Server at startup. Lock the resolved Python package version
and Server image digest in production builds.

</section>

</div>
