---
title: Durable Workflow Python SDK
description: Install the first-party Python SDK and run a durable workflow on self-hosted Server or a managed Cloud runtime.
hide:
  - toc
---

<div class="dw-landing" data-docs-surface="python-sdk-landing" markdown="1">

<section class="dw-hero" aria-labelledby="durable-workflows-in-python" markdown="1">

<div class="dw-hero__copy" markdown="1">

<p class="dw-eyebrow">Python SDK · 2.14.1 published</p>

# Durable workflows in Python.

Define workflows and activities, run an async worker, and start durable work
from Python. Begin with self-hosted Server or connect an existing managed Cloud
namespace.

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

<section class="dw-section dw-first-run" id="first-workflow" data-docs-journey="local-self-hosted" data-workflow-type="python.greeter" data-activity-type="python.greet" data-task-queue="python-workers" aria-labelledby="run-your-first-local-workflow" markdown="1">

## Run your first local workflow

This source-free path runs one Python file containing an activity, workflow,
worker, and client against the stable Server channel.

### 1. Start Server { #start-server }

Docker keeps this first run local. Select the stable 2.x Server channel:

<div id="server-image-code" markdown="1">

```bash
export DW_SERVER_IMAGE='durableworkflow/server:2'
```

</div>

Then bootstrap and start that qualified image:

<div id="start-server-code" markdown="1">

```bash
export DURABLE_WORKFLOW_RUNTIME_URL='http://127.0.0.1:8080'
export DURABLE_WORKFLOW_RUNTIME_NAMESPACE='default'
export DURABLE_WORKFLOW_TOKEN='local-python-example-token'
docker volume create durable-workflow-python
docker run --rm -v durable-workflow-python:/app/database \
  -e DW_AUTH_DRIVER=token -e DW_AUTH_TOKEN="$DURABLE_WORKFLOW_TOKEN" \
  "$DW_SERVER_IMAGE" server-bootstrap
docker rm -f durable-workflow-python-server >/dev/null 2>&1 || true
docker run -d --name durable-workflow-python-server -p 8080:8080 \
  -v durable-workflow-python:/app/database \
  -e DW_AUTH_DRIVER=token -e DW_AUTH_TOKEN="$DURABLE_WORKFLOW_TOKEN" \
  "$DW_SERVER_IMAGE"
until curl -sf http://127.0.0.1:8080/api/ready >/dev/null; do sleep 1; done
```

</div>

<div class="dw-quickstart-grid" markdown="1">
<div class="dw-quickstart-copy" markdown="1">

<p class="dw-eyebrow">Step 2 of 3</p>

### Save `greeter.py` { #save-greeter }

The named constants make the authoring contract visible: the decorator and
start call share a workflow type, the workflow and decorator share an activity
type, and the client and worker share one task queue. Values cross those
boundaries with the supported Avro authoring codec.

First [start Server](#start-server), then save this complete program and
[run it in step 3](#run-greeter). Copy preserves the whole file and its indentation.

</div>
<div class="dw-quickstart-code" markdown="1">

<div id="greeter-program-code" markdown="1">

```python
import asyncio
import logging
import os
from uuid import uuid4

from durable_workflow import Client, Worker, activity, workflow

WORKFLOW_TYPE = "python.greeter"
ACTIVITY_TYPE = "python.greet"
TASK_QUEUE = "python-workers"


@activity.defn(name=ACTIVITY_TYPE)
def greet(name: str) -> str:
    return f"Hello, {name}!"


@workflow.defn(name=WORKFLOW_TYPE)
class GreeterWorkflow:
    def run(self, ctx, name):
        return (yield ctx.schedule_activity(ACTIVITY_TYPE, [name]))


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    async with Client(
        os.environ["DURABLE_WORKFLOW_RUNTIME_URL"],
        token=os.getenv("DURABLE_WORKFLOW_TOKEN"),
        control_token=os.getenv("DURABLE_WORKFLOW_CLIENT_TOKEN"),
        worker_token=os.getenv("DURABLE_WORKFLOW_WORKER_TOKEN"),
        namespace=os.environ["DURABLE_WORKFLOW_RUNTIME_NAMESPACE"],
    ) as client:
        worker = Worker(
            client,
            task_queue=TASK_QUEUE,
            workflows=[GreeterWorkflow],
            activities=[greet],
        )
        handle = await client.start_workflow(
            workflow_type=WORKFLOW_TYPE,
            workflow_id=f"greeting-{uuid4().hex}",
            task_queue=TASK_QUEUE,
            input=["world"],
        )
        await worker.run_until(workflow_id=handle.workflow_id, timeout=30.0)
        print(await handle.result(timeout=10.0))


asyncio.run(main())
```

</div>

</div>
</div>


### 3. Run it { #run-greeter }

<div id="run-program-code" markdown="1">

```bash
python greeter.py
```

</div>

<div class="dw-checkpoint" data-worker-ready-output="registered" markdown="1">

The SDK reports registration before it handles the workflow, followed by the
completed result:

<div id="workflow-output-code" markdown="1">

```text
worker py-worker-… registered on python-workers
Hello, world!
```

</div>

</div>

</section>

<section class="dw-section dw-runtime" id="runtime-choices" aria-labelledby="choose-who-runs-the-runtime" markdown="1">

## Choose who runs the runtime

The workflow types, activity types, and task queue stay the same. Only the
endpoint, credentials, and operating boundary change.

<div class="dw-runtime-grid">
  <article class="dw-runtime-card dw-runtime-card--primary" data-runtime="self-hosted" data-access="no-account-required">
    <span class="dw-tag">Available without an account</span>
    <h3>Self-hosted Server</h3>
    <p>Run the published Server image locally, then execute the complete Python journey below.</p>
    <a class="dw-text-link" data-docs-destination="self-hosted-quickstart" href="#first-workflow">Start locally <span aria-hidden="true">→</span></a>
  </article>
</div>

</section>

<section class="dw-section dw-depth" aria-labelledby="continue-building" markdown="1">

## Continue building

<div class="dw-link-grid">
  <a class="dw-link-card" data-docs-destination="sdk-guide" href="https://durable-workflow.com/docs/2.0/polyglot/python/"><strong>Python SDK guide</strong><span>Tutorials, architecture, testing, and operations.</span><span>Read the guide →</span></a>
  <a class="dw-link-card" data-docs-destination="api-reference" href="reference/client/"><strong>Generated API reference</strong><span>Signatures, return types, exceptions, and public modules.</span><span>Browse reference →</span></a>
  <a class="dw-link-card" data-docs-destination="pypi" href="https://pypi.org/project/durable-workflow/"><strong>PyPI package</strong><span>Release files, Python requirements, and package metadata.</span><span>Open PyPI →</span></a>
  <a class="dw-link-card" data-docs-destination="github" href="https://github.com/durable-workflow/sdk-python"><strong>SDK source</strong><span>Examples, changelog, source, and contribution guide.</span><span>View source →</span></a>
  <a class="dw-link-card" data-docs-destination="main-docs" href="https://durable-workflow.com/docs/2.0/introduction/"><strong>Durable Workflow 2.0 docs</strong><span>Concepts, runtime choices, operations, and platform guides.</span><span>Open the docs →</span></a>
  <a class="dw-link-card" data-docs-destination="capability-authority" href="https://durable-workflow.com/docs/2.0/capabilities/"><strong>Capability authority</strong><span>The supported SDK, runtime, protocol, and feature matrix.</span><span>Check capabilities →</span></a>
  <a class="dw-link-card" data-docs-destination="compatibility-authority" href="https://durable-workflow.com/docs/2.0/compatibility/"><strong>Version compatibility</strong><span>Compatibility contracts and machine-owned release boundaries.</span><span>Check compatibility →</span></a>
  <a class="dw-link-card" data-docs-destination="python-playground" href="https://github.com/durable-workflow/sample-app#symmetric-sdk-playground"><strong>Sample App Python playground</strong><span>A prepared, symmetric SDK journey with worker-ready checks.</span><span>Open the playground →</span></a>
</div>

</section>

<section class="dw-section dw-version" aria-labelledby="versioning" markdown="1">

## Versioning

Stable 2.x SDK releases follow semantic versioning and negotiate runtime
capabilities with Server at startup. Lock the resolved Python package version
and Server image digest in production builds.

</section>

</div>
