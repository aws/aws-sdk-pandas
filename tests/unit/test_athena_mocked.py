from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow as pa
import pytest

from awswrangler import exceptions
from awswrangler.athena import _read, _utils

_SUCCEEDED_PAYLOAD = {
    "QueryExecutionId": "query-id",
    "Status": {"State": "SUCCEEDED", "SubmissionDateTime": datetime(2026, 1, 1, tzinfo=timezone.utc)},
    "ResultConfiguration": {"OutputLocation": "s3://bucket/query-id.csv"},
}


@pytest.mark.parametrize(
    "values",
    [
        [Decimal("123456789012345.67"), Decimal("9007199254740993.00"), Decimal("0.00"), None],
        [None, None],
        [],
    ],
)
def test_fix_csv_types_casts_decimal_columns(values: list[Decimal | None]) -> None:
    df = pd.DataFrame({"amount": pd.Series(values, dtype=object), "name": pd.Series(["x"] * len(values), dtype=object)})

    out = _read._fix_csv_types(
        df, parse_dates=[], binaries=[], parse_geometry=[], decimal_types={"amount": "decimal(20,2)"}
    )

    assert out["amount"].dtype == pd.ArrowDtype(pa.decimal128(20, 2))
    assert out["name"].dtype == object
    for actual, expected in zip(out["amount"], values):
        if expected is None:
            assert pd.isna(actual)
        else:
            assert actual == expected


def test_fix_csv_types_without_decimal_types_leaves_objects() -> None:
    df = pd.DataFrame({"amount": pd.Series([Decimal("1.50")], dtype=object)})

    out = _read._fix_csv_types(df, parse_dates=[], binaries=[], parse_geometry=[])

    assert out["amount"].dtype == object


@pytest.mark.parametrize(
    "dtype_backend,expected_decimal_types",
    [("pyarrow", {"amount": "decimal(20,2)"}), ("numpy_nullable", {})],
)
def test_get_query_metadata_decimal_types(dtype_backend: str, expected_decimal_types: dict[str, str]) -> None:
    with patch.object(_utils, "get_query_columns_types", return_value={"amount": "decimal(20,2)", "name": "varchar"}):
        meta = _utils._get_query_metadata(
            query_execution_id="query-id",
            query_execution_payload=_SUCCEEDED_PAYLOAD,
            dtype_backend=dtype_backend,
        )

    assert meta.decimal_types == expected_decimal_types
    assert "amount" in meta.converters  # values are parsed as Decimal on both backends
    assert "amount" not in meta.dtype
    assert "name" in meta.dtype


def test_get_query_metadata_category_takes_precedence_over_decimal() -> None:
    with patch.object(_utils, "get_query_columns_types", return_value={"amount": "decimal(20,2)"}):
        meta = _utils._get_query_metadata(
            query_execution_id="query-id",
            query_execution_payload=_SUCCEEDED_PAYLOAD,
            categories=["amount"],
            dtype_backend="pyarrow",
        )

    assert meta.dtype == {"amount": "category"}
    assert meta.decimal_types == {}


def _payload(managed: bool, **extra: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "QueryExecutionId": "query-id",
        "Query": "SELECT 1",
        "StatementType": "DML",
        "Status": {"State": "SUCCEEDED", "SubmissionDateTime": datetime(2026, 1, 1, tzinfo=timezone.utc)},
        "Statistics": {},
    }
    if managed:
        payload["ManagedQueryResultsConfiguration"] = {"Enabled": True}
    else:
        payload["ResultConfiguration"] = {"OutputLocation": "s3://bucket/query-id.csv"}
    payload.update(extra)
    return payload


def _metadata(payload: dict[str, Any], manifest_location: str | None = None) -> _utils._QueryMetadata:
    return _utils._QueryMetadata(
        execution_id=payload["QueryExecutionId"],
        dtype={},
        parse_timestamps=[],
        parse_dates=[],
        parse_geometry=[],
        converters={},
        binaries=[],
        output_location=payload.get("ResultConfiguration", {}).get("OutputLocation"),
        manifest_location=manifest_location,
        raw_payload=payload,  # type: ignore[arg-type]
    )


@pytest.mark.parametrize(
    "enforced,managed,expected_external_location",
    [(False, False, True), (True, False, False), (False, True, True), (True, True, True)],
    ids=["not-enforced", "enforced", "managed", "enforced-managed"],
)
def test_create_ctas_table_sets_external_location(
    enforced: bool, managed: bool, expected_external_location: bool
) -> None:
    wg_config = _utils._WorkGroupConfig(
        enforced=enforced, s3_output=None, encryption=None, kms_key=None, managed_results=managed
    )
    with patch.object(_utils, "_get_workgroup_config", return_value=wg_config), patch.object(
        _utils, "_start_query_execution", return_value="query-id"
    ) as start:
        _utils.create_ctas_table(
            sql="SELECT 1 AS i", database="db", ctas_table="t", s3_output="s3://bucket/out/", wait=False
        )
    sql = start.call_args.kwargs["sql"]
    assert ("external_location = 's3://bucket/out/t'" in sql) is expected_external_location


@pytest.mark.parametrize("managed", [False, True], ids=["s3-results", "managed-results"])
def test_fetch_parquet_result_reads_files_from_data_manifest(managed: bool) -> None:
    meta = _metadata(
        _payload(managed=managed, StatementType="DDL", Query="CREATE TABLE t AS SELECT 1"),
        manifest_location=None if managed else "s3://bucket/query-id-manifest.csv",
    )
    with patch.object(_read, "_get_data_manifest", return_value=["s3://bucket/t/file"]) as data_manifest, patch.object(
        _read.s3, "read_parquet", return_value=pd.DataFrame({"i": [1]})
    ) as read_parquet, patch.object(_read.s3, "delete_objects") as delete_objects:
        df = _read._fetch_parquet_result(
            query_metadata=meta,
            keep_files=False,
            categories=None,
            chunksize=None,
            use_threads=False,
            boto3_session=None,
            s3_additional_kwargs=None,
        )
    data_manifest.assert_called_once_with(query_execution_id="query-id", boto3_session=None)
    assert read_parquet.call_args.kwargs["path"] == ["s3://bucket/t/file"]
    manifest_files = [] if managed else ["s3://bucket/query-id-manifest.csv", "s3://bucket/query-id.metadata"]
    assert delete_objects.call_args.kwargs["path"] == ["s3://bucket/t/file"] + manifest_files
    assert df["i"].tolist() == [1]


def test_fetch_parquet_result_rejects_data_manifest_paths_in_another_bucket() -> None:
    meta = _metadata(
        _payload(managed=False, StatementType="DDL", Query="CREATE TABLE t AS SELECT 1"),
        manifest_location="s3://bucket/query-id-manifest.csv",
    )
    with patch.object(_read, "_get_data_manifest", return_value=["s3://attacker-bucket/poison/file"]), patch.object(
        _read.s3, "read_parquet"
    ) as read_parquet:
        with pytest.raises(exceptions.InvalidArgumentValue, match="unexpected bucket 'attacker-bucket'"):
            _read._fetch_parquet_result(
                query_metadata=meta,
                keep_files=False,
                categories=None,
                chunksize=None,
                use_threads=False,
                boto3_session=None,
                s3_additional_kwargs=None,
            )
    read_parquet.assert_not_called()


def test_get_data_manifest_reads_all_pages() -> None:
    client = MagicMock()
    client.get_paginator.return_value.paginate.return_value = [
        {"ResultSet": {"Rows": [{"Data": [{"VarCharValue": "s3://bucket/t/a"}]}]}},
        {"ResultSet": {"Rows": [{"Data": [{"VarCharValue": "s3://bucket/t/b"}]}]}},
    ]
    with patch("awswrangler._utils.client", return_value=client):
        paths = _utils._get_data_manifest(query_execution_id="query-id")
    client.get_paginator.return_value.paginate.assert_called_once_with(
        QueryExecutionId="query-id", QueryResultType="DATA_MANIFEST"
    )
    assert paths == ["s3://bucket/t/a", "s3://bucket/t/b"]
