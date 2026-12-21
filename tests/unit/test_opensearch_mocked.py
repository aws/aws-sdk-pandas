from __future__ import annotations

from unittest.mock import MagicMock, patch

import pandas as pd

import awswrangler as wr


@patch("awswrangler.opensearch._write.index_df")
@patch("awswrangler.opensearch._write.pd.read_csv")
def test_index_csv_does_not_mutate_pandas_kwargs(read_csv: MagicMock, index_df: MagicMock) -> None:
    read_csv.return_value = pd.DataFrame({"a": [1]})
    pandas_kwargs = {"sep": "|"}

    wr.opensearch.index_csv(MagicMock(), path="data.csv", index="idx", pandas_kwargs=pandas_kwargs)

    assert pandas_kwargs == {"sep": "|"}
    read_csv.assert_called_once_with("data.csv", sep="|", skip_blank_lines=True)
    index_df.assert_called_once()
