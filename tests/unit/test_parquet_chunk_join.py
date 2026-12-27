"""Regression coverage for integer-chunk S3 Parquet reads with many small files."""

from io import BytesIO
from itertools import permutations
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
@pytest.mark.parametrize("order", list(permutations(range(3))))
@pytest.mark.parametrize("nullable", [False, True])
def test_chunked_parquet_preserves_large_ids(chunked, order, nullable):
    # Pairwise concatenation of the integer and missing batches would
    # round the IDs to float64 before the text batch forces object dtype.
    ids = [2**60 + 1, 2**60 + 2]
    if nullable:
        ids[1] = None
    batches = [
        pa.array(ids, type=pa.int64()),
        pa.array([None, None], type=pa.float64()),
        pa.array(["unknown", "other"]),
    ]
    blobs = {}
    for i, index in enumerate(order):
        buf = BytesIO()
        pq.write_table(pa.table({"id": batches[index]}), buf)
        blobs[f"s3://demo/data/{i}.parquet"] = buf.getvalue()

    def open_file(path, **kwargs):
        return BytesIO(blobs[path])

    with patch.object(reader._utils, "client", return_value=object()), patch.object(
        reader, "_path2list", return_value=list(blobs)
    ), patch.object(reader, "open_s3_object", open_file):
        (frame,) = wr.s3.read_parquet("s3://demo/data/", chunked=chunked, use_threads=False)

    for i, index in enumerate(order):
        actual = frame["id"].iloc[2 * i : 2 * i + 2]
        expected = batches[index].to_pylist()
        assert actual.isna().tolist() == [v is None for v in expected]
        assert actual.dropna().tolist() == [v for v in expected if v is not None]


@pytest.mark.parametrize("chunked", [2, 3])
def test_chunked_parquet_preserves_ids_across_chunk_boundary(chunked):
    # The decimal belongs to the first chunk only. Concatenating the whole
    # second file before slicing rounds the ID that belongs to the next chunk.
    ids = [2**60 + 1, 2**60 + 2]
    blobs = {}
    for i, values in enumerate([[1.5] * (chunked - 1), [0, ids[0]], [ids[1]]]):
        buf = BytesIO()
        pq.write_table(pa.table({"id": values}), buf)
        blobs[f"s3://demo/data/{i}.parquet"] = buf.getvalue()

    def open_file(path, **kwargs):
        return BytesIO(blobs[path])

    with patch.object(reader._utils, "client", return_value=object()), patch.object(
        reader, "_path2list", return_value=list(blobs)
    ), patch.object(reader, "open_s3_object", open_file):
        first, second = wr.s3.read_parquet("s3://demo/data/", chunked=chunked, use_threads=False)

    assert first["id"].tolist() == [1.5] * (chunked - 1) + [0.0]
    assert second["id"].tolist() == ids
