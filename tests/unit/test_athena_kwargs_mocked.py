from __future__ import annotations

from unittest.mock import MagicMock, patch

import pandas as pd

from awswrangler.athena import _read


@patch("awswrangler.athena._read.s3.delete_objects")
@patch("awswrangler.athena._read._apply_query_metadata", side_effect=lambda df, query_metadata: df)
@patch("awswrangler.athena._read.s3.read_parquet")
def test_fetch_parquet_result_does_not_mutate_pyarrow_additional_kwargs(
    read_parquet: MagicMock, apply_query_metadata: MagicMock, delete_objects: MagicMock
) -> None:
    read_parquet.return_value = pd.DataFrame({"a": [1]})
    pyarrow_additional_kwargs = {"split_blocks": True}
    query_metadata = MagicMock()
    query_metadata.data_paths = ["s3://bucket/result.parquet"]
    query_metadata.manifest_location = None

    _read._fetch_parquet_result(
        query_metadata=query_metadata,
        keep_files=True,
        categories=["a"],
        chunksize=None,
        use_threads=True,
        boto3_session=None,
        s3_additional_kwargs=None,
        pyarrow_additional_kwargs=pyarrow_additional_kwargs,
    )

    assert pyarrow_additional_kwargs == {"split_blocks": True}
    assert read_parquet.call_args.kwargs["pyarrow_additional_kwargs"] == {"split_blocks": True, "categories": ["a"]}
