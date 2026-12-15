"""Protect literal dataset prefixes from wildcard interpretation."""

from io import BytesIO
from unittest.mock import patch

import pandas as pd
import pytest

import awswrangler as wr


class MemoryS3:
    def __init__(self):
        self.objects = {}
        self.listed = []
        self.list_kwargs = []
        self.delete_kwargs = []

    def get_paginator(self, operation):
        assert operation == "list_objects_v2"
        return self

    def paginate(self, Bucket, Prefix, **kwargs):
        assert Bucket == "demo"
        self.listed.append(Prefix)
        self.list_kwargs.append(kwargs)
        budget = kwargs.get("PaginationConfig", {}).get("MaxItems", len(self.objects))
        for key in self.objects:
            if key.startswith(Prefix) and key > kwargs.get("StartAfter", ""):
                if not budget:
                    break
                budget -= 1
                yield {"Contents": [{"Key": key, "Size": len(self.objects[key])}]}

    def delete_objects(self, Bucket, Delete, **kwargs):
        assert Bucket == "demo"
        self.delete_kwargs.append(kwargs)
        for item in Delete["Objects"]:
            self.objects.pop(item["Key"])
        return {"Deleted": Delete["Objects"]}

    def put_object(self, Bucket, Key, Body, **kwargs):
        self.objects[Key] = bytes(Body)
        return {}


@pytest.mark.parametrize("literal", ["ordinary", "Report [old]", "Each?", "*", "["])
@pytest.mark.parametrize("mode", ["overwrite", "overwrite_partitions"])
def test_repeated_parquet_replacement(literal, mode):
    s3 = MemoryS3()
    partitioned = mode == "overwrite_partitions"
    root = "orders/" if partitioned else f"orders/region={literal}/"
    target = f"orders/region={literal}/"
    sibling = "orders/region=Report o/other.parquet"
    s3.objects[sibling] = b"keep"
    with patch("awswrangler._utils.client", return_value=s3), patch(
        "awswrangler.s3._write_dataset.client", return_value=s3
    ):
        for version in range(3):
            frame = pd.DataFrame({"region": [literal] * 10000, "v": [version] * 10000})
            wr.s3.to_parquet(
                frame,
                path="s3://demo/" + root,
                dataset=True,
                index=False,
                use_threads=False,
                partition_cols=["region"] if partitioned else None,
                mode=mode if version else "append",
            )
    assert s3.objects.pop(sibling) == b"keep"
    visible = pd.concat([pd.read_parquet(BytesIO(data)) for data in s3.objects.values()])
    print(mode, repr(literal), "prefixes", s3.listed, "visible", len(visible))
    assert len(visible) == 10000
    assert visible["v"].eq(2).all()
    assert s3.listed == [target, target]


def test_explicit_glob_delete_keeps_matching_behavior():
    s3 = MemoryS3()
    s3.objects = {"orders/a.parquet": b"drop", "orders/b.csv": b"keep"}
    with patch("awswrangler._utils.client", return_value=s3):
        wr.s3.delete_objects(path="s3://demo/orders/*.parquet", use_threads=False)
    assert s3.objects == {"orders/b.csv": b"keep"}


@pytest.mark.parametrize("prefix", ["orders/", "orders/[old]/"])
@pytest.mark.parametrize(
    "options", [{"PaginationConfig": {"MaxItems": 1}}, {"Prefix": "sibling/"}, {"StartAfter": "zzzz"}]
)
def test_root_overwrite_always_lists_complete_destination(prefix, options):
    s3 = MemoryS3()
    s3.objects = {prefix + "a.csv": b"old", prefix + "b.csv": b"old", "sibling/keep.csv": b"keep"}
    with patch("awswrangler._utils.client", return_value=s3), patch(
        "awswrangler.s3._write_dataset.client", return_value=s3
    ):
        wr.s3.to_csv(
            pd.DataFrame({"v": [1, 2]}),
            path="s3://demo/" + prefix,
            dataset=True,
            index=False,
            mode="overwrite",
            use_threads=False,
            s3_additional_kwargs=options,
        )
    assert s3.objects.pop("sibling/keep.csv") == b"keep"
    assert len(s3.objects) == 1 and b"old" not in s3.objects.values()
    assert s3.listed == [prefix]


@pytest.mark.parametrize("region", ["ordinary", "Report [old]"])
def test_partition_cleanup_uses_only_destination_and_request_options(region):
    from awswrangler.s3._write_dataset import _delete_objects

    prefix = f"orders/region={region}/"
    s3 = MemoryS3()
    s3.objects = {prefix + "a": b"old", prefix + "b": b"old", "sibling/keep": b"keep"}
    expected = {"RequestPayer": "requester", "ExpectedBucketOwner": "123456789012"}
    options = {
        **expected,
        "Bucket": "different",
        "Delete": {"Objects": [{"Key": "sibling/keep"}]},
        "Key": "sibling/keep",
        "Prefix": "sibling/",
        "StartAfter": "zzzz",
        "PaginationConfig": {"MaxItems": 1},
    }
    with patch("awswrangler._utils.client", return_value=s3), patch(
        "awswrangler.s3._write_dataset.client", return_value=s3
    ):
        _delete_objects(
            keys=(region,),
            path_root="s3://demo/orders/",
            use_threads=False,
            mode="overwrite_partitions",
            partition_cols=["region"],
            s3_additional_kwargs=options,
        )
    assert s3.objects == {"sibling/keep": b"keep"}
    assert s3.listed == [prefix]
    assert s3.list_kwargs == [{**expected, "PaginationConfig": {"PageSize": 1000}}]
    assert s3.delete_kwargs == [expected]


@pytest.mark.parametrize("region", ["ordinary", "Report [old]"])
def test_partition_cleanup_preserves_delete_metadata(region):
    from awswrangler.s3._write_dataset import _delete_objects

    prefix = f"orders/region={region}/"
    s3 = MemoryS3()
    s3.objects = {prefix + "a": b"old"}
    options = {"ChecksumAlgorithm": "SHA256", "MFA": "test 123456", "BypassGovernanceRetention": False}
    with patch("awswrangler._utils.client", return_value=s3), patch(
        "awswrangler.s3._write_dataset.client", return_value=s3
    ):
        _delete_objects(
            keys=(region,),
            path_root="s3://demo/orders/",
            use_threads=False,
            mode="overwrite_partitions",
            partition_cols=["region"],
            s3_additional_kwargs=options.copy(),
        )
    assert not s3.objects
    assert s3.list_kwargs == [{"PaginationConfig": {"PageSize": 1000}}]
    assert s3.delete_kwargs == [options]
