"""Regression coverage for integer-chunk S3 Parquet reads with many small files."""

from io import BytesIO
from unittest.mock import patch

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import awswrangler as wr
from awswrangler.s3 import _read_parquet as reader


@pytest.mark.parametrize("lengths", [[2] * 15, [1, 7, 3, 5, 20, 2, 9], [8], [0, 3, 0, 2]])
@pytest.mark.parametrize("chunked", [True, 1, 7, 10, 30, 100])
@pytest.mark.parametrize("partitioned", [True, False])
def test_parquet_chunk_join(lengths, chunked, partitioned):
    blobs = {}
    ids = []
    days = []
    indices = []
    for i, n in enumerate(lengths):
        day = str(i % 4)
        folder = f"day={day}/" if partitioned else ""
        path = f"s3://demo/data/{folder}{i}.parquet"
        first = len(ids)
        values = list(range(first, first + n))
        ids.extend(values)
        days.extend([day] * n)
        indices.extend(range(n) if chunked is True else (j % chunked for j in range(n)))
        b = BytesIO()
        table = pa.table({"id": pa.array(values, type=pa.int64()), "text": pa.array(["ok"] * n, type=pa.string())})
        pq.write_table(table, b)
        blobs[path] = b.getvalue()

    def open_file(path, **kwargs):
        return BytesIO(blobs[path])

    with patch.object(reader._utils, "client", return_value=object()), patch.object(
        reader, "_path2list", return_value=list(blobs)
    ), patch.object(reader, "open_s3_object", open_file), patch.object(
        reader, "_concat_union_categoricals", wraps=reader._concat_union_categoricals
    ) as joins:
        frames = list(wr.s3.read_parquet("s3://demo/data/", dataset=partitioned, chunked=chunked, use_threads=False))

    assert sum(f.empty for f in frames) == lengths.count(0)
    if chunked is True:
        assert [len(f) for f in frames] == lengths
        assert joins.call_count == 0
    else:
        assert [len(f) for f in frames if not f.empty] == [
            min(chunked, len(ids) - i) for i in range(0, len(ids), chunked)
        ]
    assert [x for f in frames for x in f["id"]] == ids
    assert [x for f in frames for x in f.index] == indices
    assert [x for f in frames for x in f["text"]] == ["ok"] * len(ids)
    if partitioned:
        assert all(isinstance(f["day"].dtype, pd.CategoricalDtype) for f in frames)
        assert [x for f in frames for x in f["day"]] == days
    assert joins.call_count <= len(frames)


@pytest.mark.parametrize("chunked", [6, 10])
def test_chunked_parquet_preserves_large_ids(chunked):
    # Pairwise concatenation of the integer and missing batches would
    # round the IDs to float64 before the text batch forces object dtype.
    ids = [2**60 + 1, 2**60 + 2]
    batches = [pa.array(ids), pa.array([None, None], type=pa.float64()), pa.array(["unknown", "other"])]
    blobs = {}
    for i, batch in enumerate(batches):
        buf = BytesIO()
        pq.write_table(pa.table({"id": batch}), buf)
        blobs[f"s3://demo/data/{i}.parquet"] = buf.getvalue()

    def open_file(path, **kwargs):
        return BytesIO(blobs[path])

    with patch.object(reader._utils, "client", return_value=object()), patch.object(
        reader, "_path2list", return_value=list(blobs)
    ), patch.object(reader, "open_s3_object", open_file):
        (frame,) = wr.s3.read_parquet("s3://demo/data/", chunked=chunked, use_threads=False)

    assert frame["id"].iloc[:2].tolist() == ids
    assert frame["id"].iloc[2:4].isna().all()
    assert frame["id"].iloc[4:].tolist() == ["unknown", "other"]
