from __future__ import annotations

import sys
from concurrent.futures import ThreadPoolExecutor

import pytest

from durable_workflow import (
    Client,
    ExternalPayloadCache,
    ExternalPayloadStoragePolicy,
    Replayer,
    RuntimeExternalPayloadReference,
    Worker,
    serializer,
    workflow,
)
from durable_workflow.errors import PayloadTypeMismatch
from durable_workflow.workflow import WorkflowContext

#: How a storage driver of an earlier SDK stored a large value.
IN_A_BUCKET = {"codec": "avro", "external_storage": {
    "schema": "durable-workflow.v2.external-payload-reference.v1", "uri": "s3://payloads/one", "codec": "avro",
    "size_bytes": 7, "sha256": "0" * 64,
}}


@workflow.defn(name="external-storage-replay")
class ExternalStorageReplay:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        return (yield ctx.schedule_activity("large", []))


def test_a_reference_to_a_bucket_is_refused_by_its_name() -> None:
    for read in (lambda: serializer.decode_envelope(IN_A_BUCKET), lambda: serializer.decode_envelopes([IN_A_BUCKET])):
        with pytest.raises(ValueError, match="external_storage reference to a bucket or a directory"):
            read()


def test_the_replayer_names_a_reference_to_a_bucket_in_a_history() -> None:
    history = [
        {"event_type": "WorkflowStarted", "payload": {"workflow_type": "external-storage-replay"}},
        {"event_type": "ActivityScheduled", "payload": {"sequence": 1, "activity_type": "large"}},
        {"event_type": "ActivityCompleted", "payload": {"sequence": 1, "result": IN_A_BUCKET}},
    ]
    with pytest.raises(PayloadTypeMismatch, match="external_storage reference to a bucket") as refused:
        Replayer(workflows=[ExternalStorageReplay]).replay(history)
    assert refused.value.codec_error == "external_payload_unsupported"


def test_the_replayer_names_a_reference_to_a_bucket_in_an_export() -> None:
    export = {
        "workflow": {"instance_id": "large", "run_id": "run"},
        "payloads": {"codec": "avro", "arguments": {"available": True, "data": IN_A_BUCKET}},
        "history_events": [
            {"event_type": "WorkflowStarted", "sequence": 1, "payload": {"workflow_type": "external-storage-replay"}},
        ],
    }
    with pytest.raises(ValueError, match="external_storage reference to a bucket"):
        Replayer(workflows=[ExternalStorageReplay]).replay(export)


def test_external_payload_cache_is_bounded_by_entries_and_bytes() -> None:
    def reference(number: int, size: int) -> RuntimeExternalPayloadReference:
        return RuntimeExternalPayloadReference(f"ep_{number:026}", f"{number:064}", size, "avro")

    cache = ExternalPayloadCache(max_entries=1, max_bytes=20)
    first, second, too_large = reference(1, 5), reference(2, 6), reference(3, 21)
    cache.put(first, b"first")
    cache.put(second, b"second")
    assert cache.get(first) is None
    assert cache.get(second) == b"second"

    cache.put(too_large, b"x" * 21)
    assert cache.get(too_large) is None
    assert cache.current_bytes == 6


async def test_queries_and_workflow_tasks_have_one_cache() -> None:
    async with Client("http://server", external_storage_cache=ExternalPayloadCache(max_bytes=1)) as client:
        worker = Worker(client, task_queue="orders", workflows=[ExternalStorageReplay])
        async with worker._clone_client_for_query_tasks() as clone:
            assert clone.external_storage_cache is client.external_storage_cache


def test_two_threads_can_use_one_cache() -> None:
    """A worker answers queries in a thread of its own."""
    cache = ExternalPayloadCache(max_entries=1)
    references = [RuntimeExternalPayloadReference(f"ep_{number:026}", f"{number:064}", 5, "avro") for number in (1, 2)]

    def use(first: int) -> None:
        for number in range(20_000):
            reference = references[(first + number) % 2]
            cache.put(reference, b"value")
            assert cache.get(reference) in (b"value", None)
            cache.discard(reference)

    interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        with ThreadPoolExecutor(2) as threads:
            list(threads.map(use, range(2)))
    finally:
        sys.setswitchinterval(interval)
    assert (cache.current_bytes, len(cache)) == (0, 0)


def test_external_storage_policy_validates_threshold_and_config_shape() -> None:
    with pytest.raises(ValueError, match="threshold_bytes"):
        ExternalPayloadStoragePolicy.from_dict({"driver": "local", "threshold_bytes": 0})

    with pytest.raises(ValueError, match="threshold_bytes"):
        ExternalPayloadStoragePolicy.from_dict({"driver": "local", "threshold_bytes": True})

    with pytest.raises(ValueError, match="config"):
        ExternalPayloadStoragePolicy.from_dict({"driver": "local", "config": "file:///tmp/payloads"})


def test_external_storage_policy_validates_boolean_fields() -> None:
    with pytest.raises(ValueError, match="enabled"):
        ExternalPayloadStoragePolicy.from_dict({"driver": "local", "enabled": "false"})

    with pytest.raises(ValueError, match="integrity_required"):
        ExternalPayloadStoragePolicy.from_dict({"driver": "local", "integrity_required": 1})

    policy = ExternalPayloadStoragePolicy.from_dict(
        {"driver": "local", "enabled": False, "integrity_required": False}
    )

    assert policy.enabled is False
    assert policy.integrity_required is False
