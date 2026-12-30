import logging
import os

import pandas as pd
import pytest

from awswrangler._utils import ensure_cpu_count, get_even_chunks_sizes, parse_path
from awswrangler.exceptions import InvalidArgumentValue
from awswrangler.s3._write_dataset import _get_bucket_number, _get_bucketing_series

logging.getLogger("awswrangler").setLevel(logging.DEBUG)


@pytest.mark.parametrize(
    "total_size,chunk_size,upper_bound,result",
    [
        (10, 4, True, (4, 3, 3)),
        (2, 3, True, (2,)),
        (1, 1, True, (1,)),
        (2, 1, True, (1, 1)),
        (11, 4, True, (4, 4, 3)),
        (1_001, 500, True, (334, 334, 333)),
        (1_002, 500, True, (334, 334, 334)),
        (10, 4, False, (5, 5)),
        (1, 1, False, (1,)),
        (2, 1, False, (1, 1)),
        (11, 4, False, (6, 5)),
        (1_001, 500, False, (501, 500)),
        (1_002, 500, False, (501, 501)),
    ],
)
def test_get_even_chunks_sizes(total_size, chunk_size, upper_bound, result):
    assert get_even_chunks_sizes(total_size, chunk_size, upper_bound) == result


@pytest.mark.parametrize("use_threads,result", [(True, os.cpu_count()), (False, 1), (-1, 1), (1, 1), (5, 5)])
def test_ensure_cpu_count(use_threads, result):
    assert ensure_cpu_count(use_threads=use_threads) == result


@pytest.mark.parametrize(
    "path,result",
    [
        ("s3://bucket", ("bucket", "")),
        ("s3://bucket/", ("bucket", "")),
        ("s3://bucket/prefix/file.csv", ("bucket", "prefix/file.csv")),
        ("s3://bucket//file.csv", ("bucket", "/file.csv")),
        ("s3://bucket/s3://source/file.csv", ("bucket", "s3://source/file.csv")),
        ("s3://bucket/archive/s3://source/file.csv", ("bucket", "archive/s3://source/file.csv")),
        ("s3://bucket/archive/s3://source/s3://file.csv", ("bucket", "archive/s3://source/s3://file.csv")),
        ("s3://bucket/s3://", ("bucket", "s3://")),
        (
            "s3://arn:aws:s3:us-east-1:123456789012:accesspoint/test-ap",
            ("arn:aws:s3:us-east-1:123456789012:accesspoint:test-ap", ""),
        ),
        (
            "s3://arn:aws:s3:us-east-1:123456789012:accesspoint/test-ap/file.csv",
            ("arn:aws:s3:us-east-1:123456789012:accesspoint:test-ap", "file.csv"),
        ),
        (
            "s3://arn:aws:s3:us-east-1:123456789012:accesspoint:test-ap/file.csv",
            ("arn:aws:s3:us-east-1:123456789012:accesspoint:test-ap", "file.csv"),
        ),
        (
            "s3://arn:aws:s3:us-east-1:123456789012:accesspoint/test-ap/archive/s3://source/file.csv",
            ("arn:aws:s3:us-east-1:123456789012:accesspoint:test-ap", "archive/s3://source/file.csv"),
        ),
    ],
)
def test_parse_path(path, result):
    assert parse_path(path) == result


@pytest.mark.parametrize(
    "path", ["", "bucket/key", "https://bucket/key", "S3://bucket/key", "https://host/s3://bucket/key"]
)
def test_parse_path_invalid_scheme(path):
    with pytest.raises(InvalidArgumentValue, match="MUST start with 's3://'"):
        parse_path(path)


def test_get_bucketing_series_multiple_columns() -> None:
    df = pd.DataFrame({"c0": [1, 2, 3], "c1": ["a", "b", "c"]}, index=[5, 5, 9])
    series = _get_bucketing_series(df=df, bucketing_info=(["c1", "c0"], 7))
    assert series.index.tolist() == [5, 5, 9]
    assert series.tolist() == [_get_bucket_number(7, [c1, c0]) for c1, c0 in [("a", 1), ("b", 2), ("c", 3)]]


def test_get_bucket_number_non_ascii_string():
    # Hive and Trino hash string bytes as signed Java bytes
    assert _get_bucket_number(5, ["São Paulo"]) == 2
