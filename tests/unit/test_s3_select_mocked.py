"""Offline tests for S3 Select event streams."""

from unittest.mock import Mock

import pytest

from awswrangler.s3._select import _select_object_content


@pytest.mark.parametrize("chunk_size", [1, 7, 4096])
def test_select_preserves_utf8_across_record_events(chunk_size: int) -> None:
    data = '{"name":"Montréal"}\n{"name":"北京🌍"}\n'.encode()
    events = [{"Records": {"Payload": data[i : i + chunk_size]}} for i in range(0, len(data), chunk_size)]
    client = Mock()
    client.select_object_content.return_value = {"Payload": [*events, {"End": {}}]}

    table = _select_object_content(s3_client=client, args={"Key": "data.csv"})

    assert table.to_pylist() == [{"name": "Montréal"}, {"name": "北京🌍"}]
