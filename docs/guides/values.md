# Values

Inputs and results can be `None`, `bool`, `int` (64 bits), `float`, `str`, `bytes`, lists,
and dictionaries with text keys. Every SDK reads them the same way.

## Your own types

A dataclass or an `Enum` is sent as a dictionary or its value. To get it back as your type,
ask for it:

```python
from dataclasses import dataclass

from durable_workflow import activity, workflow


@dataclass
class Shipment:
    order_id: str
    note: str | None = None


@activity.defn(name="ship", typed=True)
def ship(shipment: Shipment) -> Shipment:
    return Shipment(shipment.order_id, "on its way")


@workflow.defn(name="fulfil", typed=True)
class Fulfil:
    def run(self, ctx, order_id: str):
        shipped = yield ctx.schedule_activity("ship", [Shipment(order_id)], result_type=Shipment)
        return shipped.note
```

- `typed=True` converts the arguments of an activity, or of a workflow's `run` and its
  handlers.
- `result_type=` converts the result of an activity, a child workflow or
  `handle.result(...)`.
- Annotations can be dataclasses, `Enum`, `list[T]`, `dict[str, T]`, `T | None`, `Any` and
  the types above.

**If you change a dataclass while runs are open,** give new fields a default. A renamed
field is read as if it were missing.

**If a value doesn't fit,** `TypedValueError` names the field. An activity then fails
without a retry. For a result in a workflow, the task fails and the run waits until a
worker can read it.

Convert `datetime`, `UUID`, `Decimal` and pydantic models yourself, or with
`to_avro_payload_value(value)`.

## Large values

One value can have 2 MiB. The client logs a warning at 80% of that; change
it with `payload_size_warning_threshold_percent`. For larger ones turn on
external storage for the namespace. The client then stores them there and sends only a
reference. You don't have to change your code:

```python
async def turn_on(client):
    await client.set_namespace_external_storage(
        "default", driver="local", threshold_bytes=1024 * 1024,
        config={"uri": "file:///var/lib/durable-workflow/payloads"},
    )
```

The address is a folder on the Server's machine.

One workflow task can send 32 MiB in total. If you start very many steps at once, do it in
groups, or the run fails with "Structural limit exceeded".

## Encrypt values

See [payload protection](payload-protection.md).

## Readable JSON on the wire

Values travel as binary Avro. With `Client(..., avro_json=True)` they travel as JSON where
the Server allows it, which is easier to read in a proxy or a log. See
[Avro JSON workers](https://durable-workflow.com/docs/polyglot/avro-json-workers/).

## Limits when reading

The SDK refuses a value with more than 1,048,576 entries or more than 1,024 levels, so that
a small message can't fill the memory. To allow less, use
`serializer.set_avro_decode_limits(AvroDecodeLimits(max_values=100_000))`. A lower limit also
applies to values that are already in a history.
