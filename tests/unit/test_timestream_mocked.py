"""Mocked unit tests for awswrangler.timestream."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

import awswrangler as wr
from awswrangler import exceptions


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


@pytest.mark.parametrize("chunked", [False, True])
def test_query_preserves_nullable_bigint_values(chunked: bool) -> None:
    large_id = 2**53 + 1
    client = MagicMock()
    client.get_paginator.return_value.paginate.return_value = [
        {
            "QueryId": "query-id",
            "NextToken": "next",
            "ColumnInfo": [
                {"Name": "id", "Type": {"ScalarType": "BIGINT"}},
                {"Name": "host", "Type": {"ScalarType": "VARCHAR"}},
            ],
            "Rows": [
                {"Data": [{"ScalarValue": str(large_id)}, {"ScalarValue": "a"}]},
                {"Data": [{"NullValue": True}, {"ScalarValue": "b"}]},
            ],
        },
        {
            "QueryId": "query-id",
            "Rows": [{"Data": [{"ScalarValue": "42"}, {"ScalarValue": "c"}]}],
        },
    ]

    with patch("awswrangler.timestream._read._utils.client", return_value=client):
        result = wr.timestream.query("SELECT id, host FROM events", chunked=chunked)
        if chunked:
            assert not isinstance(result, pd.DataFrame)
            first, second = result
            assert first.attrs == {"QueryId": "query-id", "NextToken": "next"}
            result = pd.concat([first, second], ignore_index=True)

    assert isinstance(result, pd.DataFrame)
    assert int(result["id"].iloc[0]) == large_id
    assert pd.isna(result["id"].iloc[1])
    assert result["id"].iloc[2] == 42
    assert result["host"].tolist() == ["a", "b", "c"]
