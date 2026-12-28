from __future__ import annotations

from decimal import Decimal

import pyarrow as pa

from awswrangler.dynamodb._read import _convert_items_chunked


def test_convert_items_chunked_applies_schema_to_every_chunk() -> None:
    # DynamoDB numbers are deserialized as ``Decimal``, so use them as the input type.
    schema = pa.schema([("id", pa.string()), ("value", pa.decimal128(10, 2))])
    chunks = [
        [{"id": "a", "value": Decimal("1")}, {"id": "b", "value": Decimal("2")}],
        [{"id": "c", "value": Decimal("3")}],
    ]

    dfs = list(_convert_items_chunked(iter(chunks), as_dataframe=True, arrow_kwargs={"schema": schema}))

    assert len(dfs) == 2
    # Without the schema the last chunk infers decimal128(1, 0) and loses the scale.
    for df in dfs:
        assert all(value.as_tuple().exponent == -2 for value in df["value"])
