from __future__ import annotations

import pyarrow as pa

from awswrangler.dynamodb._read import _convert_items_chunked


def test_convert_items_chunked_applies_schema_to_every_chunk() -> None:
    schema = pa.schema([("id", pa.string()), ("value", pa.float64())])
    chunks = [[{"id": "a", "value": 1}, {"id": "b", "value": 2}], [{"id": "c", "value": 3}]]

    dfs = list(_convert_items_chunked(iter(chunks), as_dataframe=True, arrow_kwargs={"schema": schema}))

    assert len(dfs) == 2
    for df in dfs:
        assert str(df["value"].dtype) == "float64"
