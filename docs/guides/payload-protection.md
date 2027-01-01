# Protect workflow payloads

Pass `PayloadProtection` to a Python `Client` to seal supported application
values before sending them to Server. A `Worker` uses its client's key ring to
open task inputs and seal results. Both clients must use the same namespace.
Keep a separate client for workloads that use ordinary Avro payloads.

Start a Server on your machine, unless one is already running, and install
the SDK with its `protection` extra.

```bash
docker run -d --name durable-workflow-server \
  -p 127.0.0.1:8080:8080 \
  -v durable-workflow-quickstart:/app/database \
  -e DW_AUTH_TOKEN=dev-token \
  -e DW_WATERLINE_ENABLED=true \
  durableworkflow/server:3 &&
until curl -sf http://localhost:8080/api/ready >/dev/null; do sleep 1; done &&
echo "The Server is ready."
```

```bash
python -m pip install 'durable-workflow[protection]'
export SERVER_URL=http://localhost:8080
export WORKFLOW_NAMESPACE=default
export WORKFLOW_TOKEN=dev-token
export WORKFLOW_PROTECTION_KEY_V1="$(python -c 'import base64,secrets; print(base64.b64encode(secrets.token_bytes(32)).decode())')"
export WORKFLOW_PROTECTION_ACTIVE_KEY=v1
```

Set these variables in each terminal. In a deployment, set `WORKFLOW_TOKEN` to
the process's own token: a worker credential for the worker and a client credential for
commands and reading results. Distribute the key ring through your secret
store. Each key below is a base64-encoded random 32-byte value.

## Start with one key

Save the following as `protected_order.py`.

```python
import argparse
import asyncio
import base64
import os

from durable_workflow import Client, PayloadProtection, Worker, workflow

WORKFLOW_TYPE = "example.protected-order"
QUEUE = "python-protected-order"


@workflow.defn(name=WORKFLOW_TYPE)
class ProtectedOrder:
    def run(self, ctx, order: str):
        self.quantity = None
        yield ctx.wait_condition(lambda: self.quantity is not None, key="approved")
        return {"order": order, "quantity": self.quantity}

    @workflow.signal("approve")
    def approve(self, quantity: int) -> None:
        self.quantity = quantity


def protection() -> PayloadProtection:
    keys = {}
    for key_id, variable in (
        ("v1", "WORKFLOW_PROTECTION_KEY_V1"),
        ("v2", "WORKFLOW_PROTECTION_KEY_V2"),
    ):
        encoded = os.getenv(variable)
        if encoded:
            keys[key_id] = base64.b64decode(encoded, validate=True)
    return PayloadProtection(keys, active_key_id=os.environ["WORKFLOW_PROTECTION_ACTIVE_KEY"])


async def main(role: str, workflow_id: str) -> None:
    async with Client(
        os.environ["SERVER_URL"],
        token=os.environ["WORKFLOW_TOKEN"],
        namespace=os.environ.get("WORKFLOW_NAMESPACE", "default"),
        payload_protection=protection(),
    ) as client:
        if role == "worker":
            worker = Worker(client, task_queue=QUEUE, workflows=[ProtectedOrder], poll_timeout=1)
            await worker.run()
        elif role == "start":
            handle = await client.start_workflow(
                workflow_id=workflow_id,
                workflow_type=WORKFLOW_TYPE,
                task_queue=QUEUE,
                input=["private order λ"],
            )
            for _ in range(60):
                if (await handle.describe()).status == "waiting":
                    print(f"{workflow_id} is waiting")
                    return
                await asyncio.sleep(0.5)
            raise TimeoutError("The workflow did not reach its signal wait.")
        else:
            handle = client.get_workflow_handle(workflow_id)
            await handle.signal("approve", [7], request_id="approve-once")
            print(await handle.result())


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("role", choices=["worker", "start", "finish"])
    parser.add_argument("--workflow-id", default="python-payload-rotation")
    args = parser.parse_args()
    try:
        asyncio.run(main(args.role, args.workflow_id))
    except KeyboardInterrupt:
        pass
```

Start a worker in one terminal. In another terminal with the same connection
and key configuration, start the workflow. Choose a new workflow ID on each
repetition and pass it to both caller commands.

```bash
# Worker terminal
python protected_order.py worker

# Caller terminal
python protected_order.py start --workflow-id python-payload-rotation
```

## Rotate the key and resume

When the caller prints that the workflow is waiting, stop the worker with
Ctrl+C. Keep `WORKFLOW_PROTECTION_KEY_V1`, generate the second key once and make it
available to both terminals. Set `v2` active for each process before restarting.

```bash
export WORKFLOW_PROTECTION_KEY_V2="$(python -c 'import base64,secrets; print(base64.b64encode(secrets.token_bytes(32)).decode())')"
export WORKFLOW_PROTECTION_ACTIVE_KEY=v2
```

```bash
# Worker terminal, with both keys and v2 active
python protected_order.py worker

# Caller terminal, with both keys and v2 active
python protected_order.py finish --workflow-id python-payload-rotation
```

The replacement worker replays the old input using `v1` and writes the result
using `v2`. The caller prints `{'order': 'private order λ', 'quantity': 7}`.
Distribute both keys to every caller and worker before changing the active key
in a deployment. Retained payloads keep the key ID and ciphertext they were
written with. Retain old keys through the lifetime of dependent history,
external objects, and backups needed for restore. A missing key produces
`payload_key_unavailable`.

## Turn protection on while workflows are open

Workflows that began without protection have readable values in their history. Give the workers
and clients `allow_plaintext=True` until these workflows have ended:

```python
PayloadProtection(keys, active_key_id="v1", allow_plaintext=True)
```

They then read old values as they are, and encrypt everything that they write. Without it, they
refuse the old values with `payload_protection_required`. Steps that an open workflow has already
taken stay valid, also those that protection doesn't cover. Only a new one ends the workflow, or a
local activity that still has attempts left.

An open workflow that already waits for a message goes on waiting for it. A client with protection
on refuses to send that message, because nothing would encrypt it. If the workflow needs one more
message, send it with a client that has no protection, or end the workflow first.

## What receives protection

The supported values include workflow and ordinary activity arguments and
results, durable side-effect results, and application signal, update, and
worker-backed query payloads. Child and continue-as-new runs inherit
protection. The Server, its database, its storage for large values and operator
tools can hold or display the protected envelope and its public key ID without
access to the key.

**Five steps aren't covered: local activities, signals to other workflows, Nexus operations,
writing to a workflow stream and reading from a message stream.** With protection on, the workflow task fails at such a step, for example with
`Payload protection doesn't cover local activities, so this workflow can't run one while
protection is on.` The run waits until you change the code. Use an ordinary activity instead: its
arguments and result are encrypted.

The reason that you give a cancelled workflow or scope is text that isn't encrypted:

- **`handle.cancel(reason=...)` and `client.cancel_workflow(...)`** send the reason as you write
  it. Operators see it in Waterline and in the `dw` command, so keep private data out of it.
- **`scope.cancel(reason)` and `ctx.request_scope_cancellation(...)`** cancel the scope without
  the reason. The worker leaves it out, and its log says so once. The workflow
  finds `None` as the reason of the cancellation.

Workflow IDs, type and command names, namespace, task queue, searchable fields
and memo remain visible. Keep sensitive values out of them.

## Errors stay in the worker

An error often quotes the value that it is about, also when a library raises it. With protection
on, the Server gets only the error's type and a fixed sentence:

```text
CardDeclined was raised. Payload protection is on, so its message is only in the worker's log.
```

The message, the causes, the details and the stack trace stay in the worker, which writes them to its log. So
keep that log as safe as the values. This holds for a failed activity, workflow, query, update and
update validation.

- **A workflow or client that handles such a failure goes by its type.** The type is the name of the exception's class,
  or the first argument of `ActivityFailure`, for example `"CardDeclined"`. Put no value into it.
- **The SDK's own errors keep their text,** because they name only steps, handlers and sequence
  numbers. If a value doesn't decode into its declared type, the error names the field and the
  type: `card: expected Card; the protected value is not shown`.
- **A call that the SDK refuses** is reported with its rule, such as `heartbeat_timeout must be a whole
  number`. The wrong value itself is only in the worker's log.
- **A message that you pass yourself is sent as written,** for example to
  `client.fail_activity_task(message=...)`.

The details of a heartbeat aren't covered either. The worker sends the
heartbeat without them, and its log says so once. An activity that reads
`last_heartbeat_details()` when it's tried again gets `None`, so it starts from the beginning.

Checkpoints, managed ingress and
server-side projections have separate contracts and lie outside this scope.
For ambiguous responses to protected commands, retry the retained prepared
command with its original request ID and envelope.
