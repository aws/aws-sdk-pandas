import logging
import os

import pytest

from awswrangler._arrow import _extract_partitions_from_path
from awswrangler._utils import ensure_cpu_count, get_even_chunks_sizes, parse_path
from awswrangler.exceptions import InvalidArgumentValue
from awswrangler.s3._write_dataset import _get_bucket_number, _get_subgroup_prefix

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


def test_get_bucket_number_non_ascii_string():
    # Hive and Trino hash string bytes as signed Java bytes
    assert _get_bucket_number(5, ["São Paulo"]) == 2


@pytest.mark.parametrize(
    "value,expected_segment",
    [
        ("N/A", "status=N%2FA"),
        ("N", "status=N"),
        ("a/b/c", "status=a%2Fb%2Fc"),
        ("100%", "status=100%25"),
        ("a%2Fb", "status=a%252Fb"),
        ("%25", "status=%2525"),
        ("2020-01-01 01:01:01", "status=2020-01-01 01:01:01"),
    ],
)
def test_partition_value_escaping_roundtrip(value, expected_segment):
    path_root = "s3://bucket/prefix/"
    prefix = _get_subgroup_prefix((value,), ["status"], path_root)
    assert prefix == f"{path_root}{expected_segment}/"
    assert _extract_partitions_from_path(path_root, f"{prefix}file.parquet") == {"status": value}


def test_extract_partitions_preserves_non_slash_percent_sequences():
    path_root = "s3://bucket/prefix/"
    assert _extract_partitions_from_path(path_root, f"{path_root}status=foo%20bar/file.parquet") == {
        "status": "foo%20bar"
    }
    assert _extract_partitions_from_path(path_root, f"{path_root}status=N%2fa/file.parquet") == {"status": "N/a"}
