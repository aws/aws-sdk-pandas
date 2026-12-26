from unittest.mock import patch

import pytest

import awswrangler as wr


def _describe(**kwargs):
    """Fake DescribeLogStreams over 120 streams."""
    size = kwargs.get("limit", 50)
    assert 1 <= size <= 50
    start = int(kwargs.get("nextToken", 0))
    response = {"logStreams": [{"logStreamName": str(i)} for i in range(start, min(start + size, 120))]}
    if start + size < 120:
        response["nextToken"] = str(start + size)
    return response


@pytest.mark.parametrize("max_items,expected", [(1, 1), (50, 50), (75, 75), (500, 120), (None, 120)])
def test_describe_log_streams_max_items(max_items, expected):
    with patch("awswrangler.cloudwatch._utils.client") as client:
        client.return_value.describe_log_streams.side_effect = _describe
        df = wr.cloudwatch.describe_log_streams("group", max_items=max_items)
    assert len(df) == expected


def test_describe_log_streams_limit_none():
    with patch("awswrangler.cloudwatch._utils.client") as client:
        client.return_value.describe_log_streams.side_effect = _describe
        df = wr.cloudwatch.describe_log_streams("group", limit=None)
    assert len(df) == 120
    assert "limit" not in client.return_value.describe_log_streams.call_args.kwargs
