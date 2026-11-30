from __future__ import annotations

import warnings
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock, patch

import botocore.exceptions
import pandas as pd
import pyarrow as pa
import pytest

from awswrangler import exceptions
from awswrangler.athena import _read, _utils
from awswrangler.athena._engine import _is_duckdb_engine

_DUCKDB = {"SelectedEngineVersion": "DuckDB", "EffectiveEngineVersion": "DuckDB"}


_V3 = {"SelectedEngineVersion": "Athena engine version 3", "EffectiveEngineVersion": "Athena engine version 3"}


def _payload(engine: dict[str, str], managed: bool, **extra: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "QueryExecutionId": "query-id",
        "Query": "SELECT 1",
        "StatementType": "DML",
        "SubstatementType": "SELECT",
        "Status": {"State": "SUCCEEDED", "SubmissionDateTime": datetime(2026, 1, 1, tzinfo=timezone.utc)},
        "EngineVersion": engine,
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


_V3_S3_RESULTS_PAYLOAD = _payload(_V3, managed=False)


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
            query_execution_payload=_V3_S3_RESULTS_PAYLOAD,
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
            query_execution_payload=_V3_S3_RESULTS_PAYLOAD,
            categories=["amount"],
            dtype_backend="pyarrow",
        )

    assert meta.dtype == {"amount": "category"}
    assert meta.decimal_types == {}


@pytest.mark.parametrize(
    "engine_version,expected",
    [
        (_DUCKDB, True),
        ({"SelectedEngineVersion": "DuckDB"}, True),
        ({"SelectedEngineVersion": "AUTO", "EffectiveEngineVersion": "duckdb"}, True),
        ({"SelectedEngineVersion": "Athena DuckDB"}, False),
        (_V3, False),
        ({"SelectedEngineVersion": "AUTO", "EffectiveEngineVersion": "Athena engine version 3"}, False),
        ({}, False),
        (None, False),
    ],
)
def test_is_duckdb_engine(engine_version: dict[str, str] | None, expected: bool) -> None:
    assert _is_duckdb_engine(engine_version) is expected


def _work_group(engine: dict[str, str], managed: bool, output: str | None = None) -> dict[str, Any]:
    config: dict[str, Any] = {"EnforceWorkGroupConfiguration": False, "EngineVersion": engine}
    if managed:
        config["ManagedQueryResultsConfiguration"] = {"Enabled": True}
    if output:
        config["ResultConfiguration"] = {"OutputLocation": output}
    return {"WorkGroup": {"Name": "wg", "Configuration": config}}


@pytest.mark.parametrize(
    "engine,managed,output,expected_duckdb,expected_managed",
    [
        (_DUCKDB, True, None, True, True),
        (_DUCKDB, False, "s3://bucket/results/", True, False),
        (_V3, True, None, False, True),
        (_V3, False, "s3://bucket/results/", False, False),
    ],
)
def test_get_workgroup_config_detects_engine(
    engine: dict[str, str], managed: bool, output: str | None, expected_duckdb: bool, expected_managed: bool
) -> None:
    with patch.object(_utils, "get_work_group", return_value=_work_group(engine, managed, output)):
        config = _utils._get_workgroup_config(workgroup="wg")
    assert config.duckdb is expected_duckdb
    assert config.managed_results is expected_managed
    assert config.s3_output == output


def test_get_workgroup_config_without_workgroup_keeps_v3_defaults() -> None:
    with patch.object(
        _utils, "get_work_group", return_value=_work_group(_V3, False, "s3://bucket/results/")
    ) as get_work_group:
        config = _utils._get_workgroup_config(workgroup=None)
    get_work_group.assert_called_once_with(workgroup="primary", boto3_session=None)
    assert config == _utils._WorkGroupConfig(
        enforced=False, s3_output=None, encryption=None, kms_key=None, managed_results=False, duckdb=False
    )


def test_get_workgroup_config_without_workgroup_detects_duckdb_primary() -> None:
    with patch.object(_utils, "get_work_group", return_value=_work_group(_DUCKDB, True)):
        config = _utils._get_workgroup_config(workgroup=None)
    assert config.duckdb is True
    assert config.managed_results is True


def test_get_workgroup_config_without_workgroup_requires_get_work_group_permission() -> None:
    error = botocore.exceptions.ClientError({"Error": {"Code": "AccessDeniedException"}}, "GetWorkGroup")
    with patch.object(_utils, "get_work_group", side_effect=error), pytest.raises(botocore.exceptions.ClientError):
        _utils._get_workgroup_config(workgroup=None)


def _wg_config(duckdb: bool, managed: bool) -> _utils._WorkGroupConfig:
    return _utils._WorkGroupConfig(
        enforced=False,
        s3_output=None if managed else "s3://bucket/results/",
        encryption=None,
        kms_key=None,
        managed_results=managed,
        duckdb=duckdb,
    )


def _resolve(**kwargs: Any) -> None:
    args: dict[str, Any] = {
        "sql": "SELECT 1",
        "database": "db",
        "data_source": None,
        "ctas_approach": True,
        "unload_approach": False,
        "unload_parameters": None,
        "categories": None,
        "chunksize": None,
        "s3_output": None,
        "workgroup": "wg",
        "encryption": None,
        "kms_key": None,
        "keep_files": True,
        "ctas_database": None,
        "ctas_temp_table_name": None,
        "ctas_bucketing_info": None,
        "ctas_write_compression": None,
        "athena_query_wait_polling_delay": 0.1,
        "use_threads": False,
        "s3_additional_kwargs": None,
        "boto3_session": None,
    }
    args.update(kwargs)
    _read._resolve_query_without_cache(**args)


@pytest.mark.parametrize("managed", [True, False], ids=["managed-results", "s3-results"])
@pytest.mark.parametrize("ctas_approach,unload_approach", [(True, False), (False, True), (False, False)])
def test_duckdb_managed_results_always_use_regular_path(
    managed: bool, ctas_approach: bool, unload_approach: bool
) -> None:
    with patch.object(
        _read, "_get_workgroup_config", return_value=_wg_config(duckdb=True, managed=managed)
    ), patch.object(
        _read, "_resolve_query_without_cache_regular", return_value=pd.DataFrame()
    ) as regular, patch.object(_read, "_resolve_query_without_cache_ctas") as ctas, patch.object(
        _read, "_resolve_query_without_cache_unload"
    ) as unload, warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        _resolve(ctas_approach=ctas_approach, unload_approach=unload_approach)
    regular.assert_called_once()
    ctas.assert_not_called()
    unload.assert_not_called()
    assert any("unload_approach" in str(w.message) for w in caught) is unload_approach


@pytest.mark.parametrize(
    "wg_config,message",
    [
        (_wg_config(duckdb=True, managed=False), "not supported on Athena DuckDB"),
        (_wg_config(duckdb=True, managed=True), "not supported on Athena DuckDB"),
        (_wg_config(duckdb=False, managed=True), "not supported with managed query results"),
    ],
    ids=["duckdb-s3-results", "duckdb-managed-results", "v3-managed-results"],
)
def test_start_query_execution_rejects_result_reuse(wg_config: _utils._WorkGroupConfig, message: str) -> None:
    with patch("awswrangler._utils.client") as client, pytest.raises(
        exceptions.InvalidArgumentCombination, match=message
    ):
        _utils._start_query_execution(
            sql="SELECT 1",
            wg_config=wg_config,
            s3_output="s3://bucket/results/",
            result_reuse_configuration={"ResultReuseByAgeConfiguration": {"Enabled": True, "MaxAgeInMinutes": 1}},
        )
    client.return_value.start_query_execution.assert_not_called()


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
        _payload(_V3, managed=managed, StatementType="DDL", Query="CREATE TABLE t AS SELECT 1"),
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
