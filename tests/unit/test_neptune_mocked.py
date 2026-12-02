from __future__ import annotations

import asyncio
from unittest.mock import MagicMock, patch

import pytest

import awswrangler as wr
import awswrangler.pandas as pd
from awswrangler.neptune._client import NeptuneClient

pytest.importorskip("gremlin_python")


def _connect_and_capture_call_from_event_loop() -> bool:
    with patch("awswrangler.neptune._gremlin_init.Client") as client_cls:
        client_cls.return_value = MagicMock()
        wr.neptune.connect("localhost", 8182, iam_enabled=False)._get_gremlin_connection()
    return client_cls.call_args.kwargs["call_from_event_loop"]


def test_gremlin_client_does_not_request_nest_asyncio_outside_event_loop() -> None:
    assert _connect_and_capture_call_from_event_loop() is False


def test_gremlin_client_requests_nest_asyncio_inside_running_event_loop() -> None:
    async def inside_loop() -> bool:
        return _connect_and_capture_call_from_event_loop()

    assert asyncio.run(inside_loop()) is True


def test_gremlin_client_created_outside_loop_is_recreated_inside_running_loop() -> None:
    with patch("awswrangler.neptune._gremlin_init.Client") as client_cls:
        first, second = MagicMock(), MagicMock()
        client_cls.side_effect = [first, second]
        client = wr.neptune.connect("localhost", 8182, iam_enabled=False)

        assert client._get_gremlin_connection() is first
        assert client._get_gremlin_connection() is first  # reused while no loop is running

        async def inside_loop() -> None:
            assert client._get_gremlin_connection() is second
            assert client._get_gremlin_connection() is second  # reused while the loop is running

        asyncio.run(inside_loop())

    first.close.assert_called_once()
    assert [c.kwargs["call_from_event_loop"] for c in client_cls.call_args_list] == [False, True]


def _written_gremlin(df: pd.DataFrame) -> str:
    client = MagicMock(spec=NeptuneClient)
    client.write_gremlin.return_value = True
    assert wr.neptune.to_property_graph(client, df) is True
    return client.write_gremlin.call_args.args[0]


def test_to_property_graph_update_keeps_integer_ids_next_to_float_columns() -> None:
    query = _written_gremlin(pd.DataFrame({"~id": [1, 2], "age": [30, 40], "score": [0.5, 1.5]}))
    assert "V('1')" in query
    assert "V('2')" in query
    assert "'age',30)" in query
    assert "1.0" not in query
    assert "30.0" not in query


def test_to_property_graph_vertices_keep_integer_property_values() -> None:
    query = _written_gremlin(pd.DataFrame({"~id": ["a"], "~label": ["person"], "age": [30], "score": [0.5]}))
    assert "'age',30)" in query
