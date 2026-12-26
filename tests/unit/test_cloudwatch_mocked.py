from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest

import awswrangler as wr
from awswrangler import exceptions


def _mock_logs_client(statuses: list[str]) -> MagicMock:
    client = MagicMock()
    client.get_query_results.side_effect = [{"status": s, "results": []} for s in statuses]
    return client


@pytest.mark.parametrize(
    "status,expected_exception",
    [
        ("Failed", exceptions.QueryFailed),
        ("Cancelled", exceptions.QueryCancelled),
        ("Timeout", exceptions.QueryFailed),
    ],
)
def test_wait_query_raises_on_final_error_state(status: str, expected_exception: type[Exception]) -> None:
    client = _mock_logs_client(["Scheduled", "Running", status])
    with patch("awswrangler.cloudwatch._utils.client", return_value=client):
        with pytest.raises(expected_exception):
            wr.cloudwatch.wait_query(query_id="query-id", cloudwatch_query_wait_polling_delay=0)
    assert client.get_query_results.call_count == 3


def test_wait_query_returns_on_complete() -> None:
    client = _mock_logs_client(["Running", "Complete"])
    with patch("awswrangler.cloudwatch._utils.client", return_value=client):
        response = wr.cloudwatch.wait_query(query_id="query-id", cloudwatch_query_wait_polling_delay=0)
    assert response["status"] == "Complete"
    assert client.get_query_results.call_count == 2


@pytest.mark.parametrize(
    "start_time,end_time,expected_bounds",
    [
        (
            datetime.fromtimestamp(0, timezone.utc),
            datetime.fromtimestamp(1, timezone.utc),
            {"startTime": 0, "endTime": 1000},
        ),
        (None, datetime.fromtimestamp(0, timezone.utc), {"endTime": 0}),
        (None, None, {}),
    ],
)
def test_filter_log_events_time_bounds(
    start_time: datetime | None, end_time: datetime | None, expected_bounds: dict[str, int]
) -> None:
    with patch("awswrangler.cloudwatch._utils.client") as client:
        client.return_value.filter_log_events.return_value = {"events": []}
        wr.cloudwatch.filter_log_events("group", log_stream_names=["stream"], start_time=start_time, end_time=end_time)

    client.return_value.filter_log_events.assert_called_once_with(
        logGroupName="group", logStreamNames=["stream"], limit=10000, **expected_bounds
    )
