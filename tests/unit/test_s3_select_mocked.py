from __future__ import annotations

from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow as pa

import awswrangler as wr


@patch("awswrangler.s3._select._utils.table_refs_to_df", return_value=pd.DataFrame())
@patch("awswrangler.s3._select._select_query", return_value=[[]])
@patch("awswrangler.s3._select._path2list", return_value=["s3://bucket/key.csv"])
def test_select_query_does_not_mutate_pyarrow_additional_kwargs(
    path2list: MagicMock, select_query: MagicMock, table_refs_to_df: MagicMock
) -> None:
    schema = pa.schema([("a", pa.int64())])
    pyarrow_additional_kwargs = {"schema": schema, "split_blocks": True}

    wr.s3.select_query(
        sql="SELECT * FROM s3object",
        path="s3://bucket/key.csv",
        input_serialization="CSV",
        input_serialization_params={},
        pyarrow_additional_kwargs=pyarrow_additional_kwargs,
    )

    assert pyarrow_additional_kwargs == {"schema": schema, "split_blocks": True}
    assert select_query.call_args.kwargs["schema"] is schema
