"""Mocked unit tests for awswrangler.timestream."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

import awswrangler as wr
from awswrangler import exceptions


@pytest.mark.parametrize("chunked", [False, True])
def test_query_preserves_timestamp_nanoseconds(chunked: bool) -> None:
    times = ["2025-01-01 00:00:00.123456001", "2025-01-01 00:00:00.123456002"]
    page = {
        "QueryId": "query-id",
        "ColumnInfo": [{"Name": "time", "Type": {"ScalarType": "TIMESTAMP"}}],
        "Rows": [{"Data": [{"ScalarValue": value}]} for value in times],
    }
    with patch("awswrangler.timestream._read._utils.client") as client:
        client.return_value.get_paginator.return_value.paginate.return_value = [page]
        result = wr.timestream.query("SELECT time FROM events", chunked=chunked)
        if chunked:
            assert not isinstance(result, pd.DataFrame)
            result = next(result)

    assert isinstance(result, pd.DataFrame)
    assert result["time"].tolist() == [pd.Timestamp(value) for value in times]


def test_wait_batch_load_task_failed_raises_with_error_message() -> None:
    # ErrorMessage is a member of BatchLoadTaskDescription, not of the top-level response.
    client = MagicMock()
    client.describe_batch_load_task.return_value = {
        "BatchLoadTaskDescription": {
            "TaskId": "task-id",
            "TaskStatus": "FAILED",
            "ErrorMessage": "Data source bucket not found",
        }
    }
    with patch("awswrangler._utils.client", return_value=client):
        with pytest.raises(exceptions.TimestreamLoadError, match="Data source bucket not found"):
            wr.timestream.wait_batch_load_task(task_id="task-id", timestream_batch_load_wait_polling_delay=0)


def test_wait_batch_load_task_failed_without_error_message_still_raises() -> None:
    # ErrorMessage is optional in the response, so a failure without it must still raise TimestreamLoadError.
    client = MagicMock()
    client.describe_batch_load_task.return_value = {
        "BatchLoadTaskDescription": {
            "TaskId": "task-id",
            "TaskStatus": "FAILED",
        }
    }
    with patch("awswrangler._utils.client", return_value=client):
        with pytest.raises(exceptions.TimestreamLoadError):
            wr.timestream.wait_batch_load_task(task_id="task-id", timestream_batch_load_wait_polling_delay=0)
