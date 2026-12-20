"""Namespace storage policy and storage check against an installed Server (sdk-python#602).

Native stores external payloads only with the ``local`` driver and keeps only
``config.uri``. The client sends other drivers as given; Native refuses them.
"""

from __future__ import annotations

import uuid

import pytest

from durable_workflow import Client
from durable_workflow.errors import InvalidArgument


async def test_local_policy_keeps_only_the_uri_and_other_drivers_are_refused(
    server_url: str, server_token: str,
) -> None:
    name = f"storage-{uuid.uuid4().hex[:10]}"
    uri = f"file:///tmp/dw-sdk-python-storage/{name}"
    async with Client(server_url, token=server_token, namespace="default") as admin:
        await admin.create_namespace(name, retention_days=1)

        policy = await admin.set_namespace_external_storage(
            name, driver="local", threshold_bytes=2097152,
            config={"uri": uri, "bucket": "dropped-by-native"},
        )
        storage = policy.external_payload_storage
        assert storage is not None
        assert storage.driver == "local" and storage.enabled is True
        assert storage.threshold_bytes == 2097152
        assert dict(storage.config) == {"uri": uri}
        described = (await admin.describe_namespace(name)).external_payload_storage
        assert described is not None and dict(described.config) == {"uri": uri}

        with pytest.raises(InvalidArgument) as refused:
            await admin.set_namespace_external_storage(name, driver="s3", config={"bucket": "dw-payloads"})
        assert "development_external_storage_driver_unqualified" in str(refused.value)
        still = (await admin.describe_namespace(name)).external_payload_storage
        assert still is not None and still.driver == "local"

    async with Client(server_url, token=server_token, namespace=name) as client:
        result = await client.test_external_storage(
            driver="local", small_payload_bytes=128, large_payload_bytes=3145728,
        )
        assert result.status == "passed", result.raw
        assert result.namespace == name and result.driver == "local"
        assert result.small_payload is not None and result.small_payload.bytes == 128
        assert result.large_payload is not None and result.large_payload.bytes == 3145728
        assert result.large_payload.reference_uri is None
        assert len(result.large_payload.reference_identity_sha256 or "") == 64

        with pytest.raises(InvalidArgument) as refused:
            await client.test_external_storage(driver="s3", small_payload_bytes=128, large_payload_bytes=1024)
        assert "driver" in str(refused.value)
