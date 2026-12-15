"""Offline regressions for S3 DeleteObjects per-key failures during replacement."""

from io import BytesIO
from unittest.mock import patch

import pandas as pd
import pytest

import awswrangler as wr


class MemoryS3:
    def __init__(self, failed=None):
        self.objects = {}
        self.writes = []
        self.deletes = []
        self.failed = failed or {}

    def get_paginator(self, operation):
        assert operation == "list_objects_v2"
        return self

    def paginate(self, Bucket, Prefix, **kwargs):
        assert Bucket == "demo"
        return [{"Contents": [{"Key": k, "Size": len(v)} for k, v in self.objects.items() if k.startswith(Prefix)]}]

    def delete_objects(self, Bucket, Delete, **kwargs):
        assert Bucket == "demo"
        deleted, errors = [], []
        self.deletes.append(Delete["Objects"])
        for item in Delete["Objects"]:
            key = item["Key"]
            if key in self.failed:
                errors.append({"Key": key, "Code": self.failed[key]})
            else:
                self.objects.pop(key, None)
                deleted.append(item)
        return {"Deleted": deleted, "Errors": errors, "ResponseMetadata": {"HTTPStatusCode": 200}}

    def put_object(self, Bucket, Key, Body, **kwargs):
        assert Bucket == "demo"
        self.writes.append(Key)
        self.objects[Key] = bytes(Body)
        return {}


@pytest.mark.parametrize("threads", [False, 2])
@pytest.mark.parametrize("code", ["InternalError", "AccessDenied"])
def test_delete_reports_one_error_among_successes(code, threads):
    keys = [f"data/{i}" for i in range(2001)]
    s3 = MemoryS3({keys[-1]: code})
    s3.objects.update(dict.fromkeys(keys, b"old"))
    with patch("awswrangler._utils.client", return_value=s3), pytest.raises(wr.exceptions.ServiceApiError) as exc:
        wr.s3.delete_objects([f"s3://demo/{k}" for k in keys], use_threads=threads)
    assert code in str(exc.value) and keys[-1] in str(exc.value)
    assert keys[-1] in s3.objects


@pytest.mark.parametrize("mode", ["overwrite", "overwrite_partitions"])
@pytest.mark.parametrize("fmt", ["csv", "parquet"])
@pytest.mark.parametrize("fail", [False, True])
def test_dataset_overwrite_stops_on_unsuccessful_delete(mode, fmt, fail):
    s3 = MemoryS3()
    writer = wr.s3.to_csv if fmt == "csv" else wr.s3.to_parquet
    read = pd.read_csv if fmt == "csv" else pd.read_parquet
    frame = pd.DataFrame({"region": ["us"] * 10000, "units": list(range(10000))})

    def save(kind):
        return writer(
            frame,
            path="s3://demo/ledger/",
            dataset=True,
            use_threads=False,
            index=False,
            partition_cols=["region"],
            mode=kind,
        )

    with patch("awswrangler._utils.client", return_value=s3), patch(
        "awswrangler.s3._write_dataset.client", return_value=s3
    ):
        save("append")
        old = s3.writes.pop()
        if fail:
            s3.failed[old] = "InternalError"
        raised = False
        try:
            save(mode)
        except wr.exceptions.ServiceApiError as error:
            assert "InternalError" in str(error) and old in str(error)
            raised = True
    rows = sum(len(read(BytesIO(v))) for v in s3.objects.values())
    print(fmt, mode, "failure injected", fail, "raised", raised, "new writes", len(s3.writes), "visible rows", rows)
    assert raised is fail
    assert len(s3.writes) == int(not fail)
    assert rows == len(frame)
    assert (old in s3.objects) is fail
