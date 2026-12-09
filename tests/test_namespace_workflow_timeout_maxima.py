"""Native 3.51.0 namespace maxima for new workflow execution and run timeouts."""
from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from durable_workflow.client import Client

EXECUTION = "max_workflow_execution_timeout_seconds"
RUN = "max_workflow_run_timeout_seconds"


def _response(body: dict[str, object]) -> MagicMock:
    response = MagicMock()
    response.status_code = 200
    response.json.return_value = body
    response.headers = {}
    response.content = b"{}"
    response.text = "{}"
    return response


@pytest.fixture
def client() -> Client:
    return Client("http://server.invalid", token="operator-token")


@pytest.mark.asyncio
async def test_create_sends_only_the_maxima_given(client: Client) -> None:
    with patch.object(client._http, "request", new_callable=AsyncMock, return_value=_response(
        {"name": "billing", EXECUTION: 86400, RUN: 3600}
    )) as mock:
        plain = await client.create_namespace("orders")
        sent_plain = mock.call_args.kwargs["json"]
        bounded = await client.create_namespace(
            "billing", max_workflow_execution_timeout_seconds=86400, max_workflow_run_timeout_seconds=3600
        )
        sent_bounded = mock.call_args.kwargs["json"]
    assert EXECUTION not in sent_plain and RUN not in sent_plain
    assert (sent_bounded[EXECUTION], sent_bounded[RUN]) == (86400, 3600)
    assert plain.max_workflow_run_timeout_seconds == 3600
    assert bounded.max_workflow_execution_timeout_seconds == 86400


@pytest.mark.asyncio
async def test_update_leaves_sets_or_clears_each_maximum(client: Client) -> None:
    response = _response({"name": "orders"})
    with patch.object(client._http, "request", new_callable=AsyncMock, return_value=response) as mock:
        await client.update_namespace("orders", retention_days=7)
        assert mock.call_args.kwargs["json"] == {"retention_days": 7}
        await client.update_namespace("orders", max_workflow_run_timeout_seconds=900)
        assert mock.call_args.kwargs["json"] == {RUN: 900}
        await client.update_namespace("orders", max_workflow_execution_timeout_seconds=None)
        assert mock.call_args.kwargs["json"] == {EXECUTION: None}


@pytest.mark.asyncio
@pytest.mark.parametrize("seconds", [0, 3_153_600_001, True])
async def test_out_of_range_maxima_are_refused_before_a_request(client: Client, seconds: object) -> None:
    with patch.object(client._http, "request", new_callable=AsyncMock) as mock, pytest.raises(ValueError):
        await client.update_namespace("orders", max_workflow_run_timeout_seconds=seconds)  # type: ignore[arg-type]
    mock.assert_not_called()
