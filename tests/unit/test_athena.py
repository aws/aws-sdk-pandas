import datetime
import logging
import string
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock, patch

import boto3
import botocore
import numpy as np
import pyarrow as pa
import pytest
from pandas import ArrowDtype
from pandas import DataFrame as PandasDataFrame

import awswrangler as wr
import awswrangler.pandas as pd

from .._utils import (
    assert_pandas_equals,
    ensure_athena_ctas_table,
    ensure_athena_query_metadata,
    ensure_data_types,
    ensure_data_types_category,
    get_df,
    get_df_category,
    get_df_list,
    get_df_txt,
    get_time_str_with_random_suffix,
    pandas_equals,
)

logging.getLogger("awswrangler").setLevel(logging.DEBUG)

pytestmark = pytest.mark.distributed


@pytest.mark.skip_on_duckdb(reason="query result reuse")
def test_start_query_execution_with_result_reuse_configuration(path, glue_database, glue_table, athena_workgroup):
    df = pd.DataFrame({"c0": [0, 1], "c1": ["foo", "bar"]})
    wr.s3.to_parquet(
        df=df,
        path=path,
        dataset=True,
        database=glue_database,
        table=glue_table,
        mode="overwrite",
    )

    sql = f"select * from {glue_table}"
    result_reuse_configuration = {"ResultReuseByAgeConfiguration": {"Enabled": True, "MaxAgeInMinutes": 1}}
    query_execution_result1 = wr.athena.start_query_execution(
        sql=sql,
        database=glue_database,
        result_reuse_configuration=result_reuse_configuration,
        wait=True,
        workgroup=athena_workgroup,
    )
    assert query_execution_result1["Query"] == sql
    assert query_execution_result1["ResultReuseConfiguration"] == result_reuse_configuration
    assert not query_execution_result1["Statistics"]["ResultReuseInformation"]["ReusedPreviousResult"]

    query_execution_result2 = wr.athena.start_query_execution(
        sql=sql,
        database=glue_database,
        result_reuse_configuration=result_reuse_configuration,
        wait=True,
        workgroup=athena_workgroup,
    )
    assert query_execution_result2["Query"] == sql
    assert query_execution_result2["ResultReuseConfiguration"] == result_reuse_configuration
    assert query_execution_result2["Statistics"]["ResultReuseInformation"]["ReusedPreviousResult"]


@pytest.mark.skip_on_duckdb(reason="query result reuse")
def test_read_sql_query_with_result_reuse_configuration(path, glue_database, glue_table, athena_workgroup):
    df = pd.DataFrame({"c0": [0, 1], "c1": ["foo", "bar"]})
    wr.s3.to_parquet(
        df=df,
        path=path,
        dataset=True,
        database=glue_database,
        table=glue_table,
        mode="overwrite",
    )

    sql = f"select * from {glue_table}"
    result_reuse_configuration = {"ResultReuseByAgeConfiguration": {"Enabled": True, "MaxAgeInMinutes": 1}}
    df1 = wr.athena.read_sql_query(
        sql=sql,
        database=glue_database,
        ctas_approach=False,
        unload_approach=False,
        result_reuse_configuration=result_reuse_configuration,
        workgroup=athena_workgroup,
    )
    df2 = wr.athena.read_sql_query(
        sql=sql,
        database=glue_database,
        ctas_approach=False,
        unload_approach=False,
        result_reuse_configuration=result_reuse_configuration,
        workgroup=athena_workgroup,
    )
    assert pandas_equals(df1, df2)
    assert not df1.query_metadata["Statistics"]["ResultReuseInformation"]["ReusedPreviousResult"]
    assert df2.query_metadata["Statistics"]["ResultReuseInformation"]["ReusedPreviousResult"]


def test_read_sql_query_with_result_reuse_configuration_error(glue_database, athena_workgroup):
    # default behavior: ctas_approach is True and unload_approach is False
    with pytest.raises(wr.exceptions.InvalidArgumentCombination):
        wr.athena.read_sql_query(
            sql="select 1",
            database=glue_database,
            result_reuse_configuration={"ResultReuseByAgeConfiguration": {"Enabled": True, "MaxAgeInMinutes": 1}},
            workgroup=athena_workgroup,
        )

    # ctas_approach is False and default unload_approach is False
    with pytest.raises(wr.exceptions.InvalidArgumentCombination):
        wr.athena.read_sql_query(
            sql="select 1",
            database=glue_database,
            ctas_approach=False,
            unload_approach=True,
            result_reuse_configuration={"ResultReuseByAgeConfiguration": {"Enabled": True, "MaxAgeInMinutes": 1}},
            workgroup=athena_workgroup,
        )


def test_read_sql_query_managed_results(glue_database, workgroup_managed):
    df = wr.athena.read_sql_query(
        sql="SELECT 1 AS c",
        database=glue_database,
        workgroup=workgroup_managed,
        ctas_approach=False,
        unload_approach=False,
    )
    assert df["c"].tolist() == [1]
    assert df.query_metadata["Status"]["State"] == "SUCCEEDED"
    assert df.query_metadata.get("ResultConfiguration", {}).get("OutputLocation") is None


@pytest.mark.parametrize(
    "ctas_approach,unload_approach,sql,expected",
    [
        (True, False, "SELECT 1 AS c", [1]),
        (True, False, "SELECT 1 AS c WHERE false", []),
        (False, True, "SELECT 1 AS c", [1]),
    ],
    ids=["ctas", "ctas-empty", "unload"],
)
def test_read_sql_query_managed_results_ctas_and_unload(
    glue_database, workgroup_managed, path, ctas_approach, unload_approach, sql, expected
):
    df = wr.athena.read_sql_query(
        sql=sql,
        database=glue_database,
        workgroup=workgroup_managed,
        ctas_approach=ctas_approach,
        unload_approach=unload_approach,
        s3_output=path,
        keep_files=False,
    )
    assert df["c"].tolist() == expected
    assert wr.s3.list_objects(path) == []


@pytest.mark.parametrize(
    "ctas_approach,unload_approach,sql,expected",
    [
        (True, False, "SELECT 1 AS c", [1]),
        (True, False, "SELECT 1 AS c WHERE false", []),
        (False, False, "SELECT 1 AS c", [1]),
        (False, True, "SELECT 1 AS c", [1]),
    ],
    ids=["ctas", "ctas-empty", "csv", "copy"],
)
def test_read_sql_query_duckdb_s3_results(
    glue_database, duckdb_s3_workgroup, path, ctas_approach, unload_approach, sql, expected
):
    df = wr.athena.read_sql_query(
        sql=sql,
        database=glue_database,
        workgroup=duckdb_s3_workgroup,
        ctas_approach=ctas_approach,
        unload_approach=unload_approach,
        s3_output=path,
        keep_files=False,
    )
    assert df["c"].tolist() == expected
    assert df.query_metadata["EngineVersion"]["EffectiveEngineVersion"] == "DuckDB"
    assert df.query_metadata["ResultConfiguration"]["OutputLocation"].startswith(path)


def test_create_ctas_table_and_unload_duckdb_s3_results(glue_database, glue_ctas_database, duckdb_s3_workgroup, path):
    ctas = wr.athena.create_ctas_table(
        sql="SELECT 1 AS c, 'a' AS p",
        database=glue_database,
        ctas_database=glue_ctas_database,
        s3_output=path,
        partitioning_info=["p"],
        wait=True,
        workgroup=duckdb_s3_workgroup,
    )
    df_ctas = wr.athena.get_query_results(query_execution_id=ctas["ctas_query_metadata"].execution_id)
    assert df_ctas["c"].tolist() == [1]

    unloaded = wr.athena.unload(
        sql="SELECT 1 AS c", path=f"{path}unload/", database=glue_database, workgroup=duckdb_s3_workgroup
    )
    assert unloaded.data_paths and all(p.startswith(f"{path}unload/") for p in unloaded.data_paths)
    assert wr.s3.read_parquet(unloaded.data_paths)["c"].tolist() == [1]


def test_get_query_results_managed_results_ctas(glue_database, glue_ctas_database, workgroup_managed, path):
    ctas = wr.athena.create_ctas_table(
        sql="SELECT 1 AS c",
        database=glue_database,
        ctas_database=glue_ctas_database,
        s3_output=path,
        wait=True,
        workgroup=workgroup_managed,
    )
    df = wr.athena.get_query_results(query_execution_id=ctas["ctas_query_metadata"].execution_id)
    assert df["c"].tolist() == [1]


def test_read_sql_query_managed_results_chunked(glue_database, workgroup_managed):
    chunks = list(
        wr.athena.read_sql_query(
            sql="SELECT 1 AS c",
            database=glue_database,
            workgroup=workgroup_managed,
            ctas_approach=False,
            unload_approach=False,
            chunksize=1,
        )
    )
    assert len(chunks) == 1
    assert chunks[0]["c"].tolist() == [1]
    assert chunks[0].query_metadata["Status"]["State"] == "SUCCEEDED"
    assert chunks[0].query_metadata.get("ResultConfiguration", {}).get("OutputLocation") is None


def test_read_sql_query_managed_results_empty_chunked(glue_database, workgroup_managed):
    chunks = list(
        wr.athena.read_sql_query(
            sql="SELECT CAST(NULL AS BIGINT) AS c WHERE 1 = 0",
            database=glue_database,
            workgroup=workgroup_managed,
            ctas_approach=False,
            unload_approach=False,
            chunksize=2,
        )
    )
    assert len(chunks) == 1
    assert chunks[0].empty
    assert chunks[0].columns.tolist() == ["c"]
    assert str(chunks[0].dtypes["c"]) == "Int64"
    assert chunks[0].query_metadata["Status"]["State"] == "SUCCEEDED"
    assert chunks[0].query_metadata.get("ResultConfiguration", {}).get("OutputLocation") is None


def test_read_sql_query_managed_results_cache_hit(glue_database, workgroup_managed):
    unique_key = get_time_str_with_random_suffix()
    sql = f"SELECT 1 AS c, '{unique_key}' AS k"

    df1 = wr.athena.read_sql_query(
        sql=sql,
        database=glue_database,
        workgroup=workgroup_managed,
        ctas_approach=False,
        unload_approach=False,
        athena_cache_settings={"max_cache_seconds": 300},
    )
    df2 = wr.athena.read_sql_query(
        sql=sql,
        database=glue_database,
        workgroup=workgroup_managed,
        ctas_approach=False,
        unload_approach=False,
        athena_cache_settings={"max_cache_seconds": 300},
    )

    assert pandas_equals(df1, df2)
    assert df1.query_metadata["QueryExecutionId"] == df2.query_metadata["QueryExecutionId"]
    assert df2.query_metadata["Status"]["State"] == "SUCCEEDED"
    assert df2.query_metadata.get("ResultConfiguration", {}).get("OutputLocation") is None


def test_read_sql_query_managed_results_chunksize_true(glue_database, workgroup_managed):
    chunks = list(
        wr.athena.read_sql_query(
            sql="SELECT 1 AS c UNION ALL SELECT 2 AS c",
            database=glue_database,
            workgroup=workgroup_managed,
            ctas_approach=False,
            unload_approach=False,
            chunksize=True,
        )
    )
    assert len(chunks) == 1
    assert sorted(chunks[0]["c"].tolist()) == [1, 2]
    assert chunks[0].query_metadata["Status"]["State"] == "SUCCEEDED"
    assert chunks[0].query_metadata.get("ResultConfiguration", {}).get("OutputLocation") is None


def test_get_query_results_managed_results_empty_chunked(glue_database, workgroup_managed):
    query_id = wr.athena.start_query_execution(
        sql="SELECT CAST(NULL AS BIGINT) AS c WHERE 1 = 0",
        database=glue_database,
        workgroup=workgroup_managed,
        wait=False,
    )

    chunks = list(wr.athena.get_query_results(query_execution_id=query_id, chunksize=2))
    assert len(chunks) == 1
    assert chunks[0].empty
    assert chunks[0].columns.tolist() == ["c"]
    assert str(chunks[0].dtypes["c"]) == "Int64"
    assert chunks[0].query_metadata["Status"]["State"] == "SUCCEEDED"
    assert chunks[0].query_metadata.get("ResultConfiguration", {}).get("OutputLocation") is None


def test_read_sql_query_managed_results_dtype_backend_pyarrow(glue_database, workgroup_managed):
    df = wr.athena.read_sql_query(
        sql="SELECT 1 AS c, 'x' AS s",
        database=glue_database,
        workgroup=workgroup_managed,
        ctas_approach=False,
        unload_approach=False,
        dtype_backend="pyarrow",
    )
    assert df["c"].tolist() == [1]
    assert df["s"].tolist() == ["x"]
    assert any("[pyarrow]" in str(dtype) for dtype in df.dtypes.to_list())
    assert df.query_metadata["Status"]["State"] == "SUCCEEDED"
    assert df.query_metadata.get("ResultConfiguration", {}).get("OutputLocation") is None


def test_workgroup_config_with_managed_results_enabled():
    with patch(
        "awswrangler.athena._utils.get_work_group",
        return_value={
            "WorkGroup": {
                "Configuration": {
                    "EnforceWorkGroupConfiguration": True,
                    "ResultConfiguration": {"OutputLocation": "s3://bucket/prefix/"},
                    "ManagedQueryResultsConfiguration": {"Enabled": True},
                }
            }
        },
    ):
        wg_config = wr.athena._utils._get_workgroup_config(workgroup="managed-wg")
    assert wg_config.managed_results is True


def test_workgroup_config_with_managed_results_disabled():
    with patch(
        "awswrangler.athena._utils.get_work_group",
        return_value={
            "WorkGroup": {
                "Configuration": {
                    "EnforceWorkGroupConfiguration": False,
                    "ResultConfiguration": {"OutputLocation": "s3://bucket/prefix/"},
                    "ManagedQueryResultsConfiguration": {"Enabled": False},
                }
            }
        },
    ):
        wg_config = wr.athena._utils._get_workgroup_config(workgroup="managed-wg")
    assert wg_config.managed_results is False


def test_workgroup_config_without_managed_results():
    with patch(
        "awswrangler.athena._utils.get_work_group",
        return_value={
            "WorkGroup": {
                "Configuration": {
                    "EnforceWorkGroupConfiguration": False,
                    "ResultConfiguration": {"OutputLocation": "s3://bucket/prefix/"},
                }
            }
        },
    ):
        wg_config = wr.athena._utils._get_workgroup_config(workgroup="managed-wg")
    assert wg_config.managed_results is False


def test_start_query_execution_skips_result_config_for_managed_results():
    wg_config = wr.athena._utils._WorkGroupConfig(
        enforced=False, s3_output=None, encryption=None, kms_key=None, managed_results=True
    )
    with patch("awswrangler.athena._utils._utils.client") as mock_client:
        mock_client.return_value.start_query_execution.return_value = {"QueryExecutionId": "query-1"}
        with patch("awswrangler.athena._utils._utils.try_it", return_value={"QueryExecutionId": "query-1"}) as mock_try:
            wr.athena._utils._start_query_execution(sql="SELECT 1", wg_config=wg_config, workgroup="managed-wg")
    assert "ResultConfiguration" not in mock_try.call_args.kwargs


def test_start_query_execution_includes_result_config_without_managed_results():
    wg_config = wr.athena._utils._WorkGroupConfig(
        enforced=False, s3_output=None, encryption=None, kms_key=None, managed_results=False
    )
    with patch("awswrangler.athena._utils._get_s3_output", return_value="s3://bucket/output/"):
        with patch("awswrangler.athena._utils._utils.client") as mock_client:
            mock_client.return_value.start_query_execution.return_value = {"QueryExecutionId": "query-1"}
            with patch(
                "awswrangler.athena._utils._utils.try_it", return_value={"QueryExecutionId": "query-1"}
            ) as mock_try:
                wr.athena._utils._start_query_execution(sql="SELECT 1", wg_config=wg_config, workgroup="regular-wg")
    assert "ResultConfiguration" in mock_try.call_args.kwargs
    assert mock_try.call_args.kwargs["ResultConfiguration"] == {"OutputLocation": "s3://bucket/output/"}


def test_get_s3_output_not_called_for_managed_results():
    query_metadata = wr.athena._utils._QueryMetadata(
        execution_id="query-1",
        dtype={},
        parse_timestamps=[],
        parse_dates=[],
        parse_geometry=[],
        converters={},
        binaries=[],
        output_location=None,
        manifest_location=None,
        raw_payload={},
    )
    wg_config = wr.athena._utils._WorkGroupConfig(
        enforced=False, s3_output=None, encryption=None, kms_key=None, managed_results=True
    )
    with patch("awswrangler.athena._read._get_s3_output") as mock_get_s3_output:
        with patch("awswrangler.athena._read._start_query_execution", return_value="query-1"):
            with patch("awswrangler.athena._read._get_query_metadata", return_value=query_metadata):
                with patch("awswrangler.athena._read._fetch_api_result", return_value=pd.DataFrame()) as mock_fetch:
                    wr.athena._read._resolve_query_without_cache_regular(
                        sql="SELECT 1",
                        wg_config=wg_config,
                        database="my_db",
                        data_source=None,
                        s3_output=None,
                        keep_files=True,
                        chunksize=None,
                        categories=None,
                        encryption=None,
                        workgroup="managed-wg",
                        kms_key=None,
                        use_threads=False,
                        athena_query_wait_polling_delay=0.1,
                        s3_additional_kwargs=None,
                        boto3_session=None,
                        execution_params=None,
                        result_reuse_configuration=None,
                        dtype_backend="numpy_nullable",
                        client_request_token=None,
                    )
    mock_get_s3_output.assert_not_called()
    mock_fetch.assert_called_once()


def test_fetch_api_result_reads_rows_for_managed_results():
    query_metadata = wr.athena._utils._QueryMetadata(
        execution_id="query-1",
        dtype={"c": "Int64"},
        parse_timestamps=[],
        parse_dates=[],
        parse_geometry=[],
        converters={},
        binaries=[],
        output_location=None,
        manifest_location=None,
        raw_payload={"QueryExecutionId": "query-1"},
    )
    pages = [
        {
            "ResultSet": {
                "ResultSetMetadata": {"ColumnInfo": [{"Name": "c"}]},
                "Rows": [
                    {"Data": [{"VarCharValue": "c"}]},
                    {"Data": [{"VarCharValue": "3"}]},
                ],
            }
        }
    ]
    mock_client = MagicMock()
    mock_client.get_paginator.return_value.paginate.return_value = pages
    with patch("awswrangler.athena._read._utils.client", return_value=mock_client):
        df = wr.athena._read._fetch_api_result(query_metadata=query_metadata, chunksize=None, boto3_session=None)
    assert df["c"].tolist() == [3]
    assert str(df.dtypes["c"]) == "Int64"
    assert df.query_metadata == {"QueryExecutionId": "query-1"}


def test_fetch_api_result_reads_rows_for_managed_results_chunked():
    query_metadata = wr.athena._utils._QueryMetadata(
        execution_id="query-1",
        dtype={"c": "Int64"},
        parse_timestamps=[],
        parse_dates=[],
        parse_geometry=[],
        converters={},
        binaries=[],
        output_location=None,
        manifest_location=None,
        raw_payload={"QueryExecutionId": "query-1"},
    )
    pages = [
        {
            "ResultSet": {
                "ResultSetMetadata": {"ColumnInfo": [{"Name": "c"}]},
                "Rows": [
                    {"Data": [{"VarCharValue": "c"}]},
                    {"Data": [{"VarCharValue": "1"}]},
                    {"Data": [{"VarCharValue": "2"}]},
                ],
            }
        },
        {
            "ResultSet": {
                "ResultSetMetadata": {"ColumnInfo": [{"Name": "c"}]},
                "Rows": [
                    {"Data": [{"VarCharValue": "3"}]},
                ],
            }
        },
    ]
    mock_client = MagicMock()
    mock_client.get_paginator.return_value.paginate.return_value = pages
    with patch("awswrangler.athena._read._utils.client", return_value=mock_client):
        dfs = wr.athena._read._fetch_api_result(query_metadata=query_metadata, chunksize=2, boto3_session=None)
        chunks = list(dfs)
    assert [df["c"].tolist() for df in chunks] == [[1, 2], [3]]
    assert all(df.query_metadata == {"QueryExecutionId": "query-1"} for df in chunks)


def test_fetch_api_result_reads_empty_rows_for_managed_results_chunked():
    query_metadata = wr.athena._utils._QueryMetadata(
        execution_id="query-1",
        dtype={"c": "Int64"},
        parse_timestamps=[],
        parse_dates=[],
        parse_geometry=[],
        converters={},
        binaries=[],
        output_location=None,
        manifest_location=None,
        raw_payload={"QueryExecutionId": "query-1"},
    )
    pages = [
        {
            "ResultSet": {
                "ResultSetMetadata": {"ColumnInfo": [{"Name": "c"}]},
                "Rows": [{"Data": [{"VarCharValue": "c"}]}],
            }
        }
    ]
    mock_client = MagicMock()
    mock_client.get_paginator.return_value.paginate.return_value = pages
    with patch("awswrangler.athena._read._utils.client", return_value=mock_client):
        dfs = wr.athena._read._fetch_api_result(query_metadata=query_metadata, chunksize=2, boto3_session=None)
        chunks = list(dfs)
    assert len(chunks) == 1
    assert chunks[0].empty
    assert chunks[0].columns.tolist() == ["c"]
    assert str(chunks[0].dtypes["c"]) == "Int64"
    assert chunks[0].query_metadata == {"QueryExecutionId": "query-1"}


def test_get_query_results_uses_api_fetch_for_managed_results():
    query_metadata = wr.athena._utils._QueryMetadata(
        execution_id="query-1",
        dtype={},
        parse_timestamps=[],
        parse_dates=[],
        parse_geometry=[],
        converters={},
        binaries=[],
        output_location=None,
        manifest_location=None,
        raw_payload={},
    )
    mock_client = MagicMock()
    mock_client.get_query_execution.return_value = {"QueryExecution": {"StatementType": "DML", "Query": "SELECT 1"}}
    with patch("awswrangler.athena._read._get_query_metadata", return_value=query_metadata):
        with patch("awswrangler.athena._read._utils.client", return_value=mock_client):
            with patch("awswrangler.athena._read._fetch_api_result", return_value=pd.DataFrame()) as mock_fetch_api:
                with patch("awswrangler.athena._read._fetch_csv_result") as mock_fetch_csv:
                    wr.athena.get_query_results(query_execution_id="query-1")
    mock_fetch_api.assert_called_once()
    mock_fetch_csv.assert_not_called()


def test_get_query_results_uses_parquet_for_ctas_without_output_location():
    query_metadata = wr.athena._utils._QueryMetadata(
        execution_id="query-1",
        dtype={},
        parse_timestamps=[],
        parse_dates=[],
        parse_geometry=[],
        converters={},
        binaries=[],
        output_location=None,
        manifest_location="s3://bucket/query-manifest.csv",
        raw_payload={},
    )
    mock_client = MagicMock()
    mock_client.get_query_execution.return_value = {
        "QueryExecution": {"StatementType": "DDL", "Query": "CREATE TABLE foo AS SELECT 1"}
    }
    with patch("awswrangler.athena._read._get_query_metadata", return_value=query_metadata):
        with patch("awswrangler.athena._read._utils.client", return_value=mock_client):
            with patch("awswrangler.athena._read._fetch_parquet_result", return_value=pd.DataFrame()) as mock_parquet:
                with patch("awswrangler.athena._read._fetch_api_result") as mock_fetch_api:
                    with patch("awswrangler.athena._read._fetch_csv_result") as mock_fetch_csv:
                        wr.athena.get_query_results(query_execution_id="query-1")
    mock_parquet.assert_called_once()
    mock_fetch_api.assert_not_called()
    mock_fetch_csv.assert_not_called()


def test_result_reuse_rejected_with_managed_results():
    with patch(
        "awswrangler.athena._executions._check_for_cached_results",
        return_value=wr.athena._executions._CacheInfo(has_valid_cache=False),
    ):
        with patch(
            "awswrangler.athena._executions._get_workgroup_config",
            return_value=wr.athena._utils._WorkGroupConfig(
                enforced=False, s3_output=None, encryption=None, kms_key=None, managed_results=True
            ),
        ):
            with pytest.raises(
                wr.exceptions.InvalidArgumentCombination,
                match="not supported with managed query results workgroups",
            ):
                wr.athena.start_query_execution(
                    sql="SELECT 1",
                    database="my_db",
                    workgroup="managed-wg",
                    result_reuse_configuration={
                        "ResultReuseByAgeConfiguration": {"Enabled": True, "MaxAgeInMinutes": 1}
                    },
                )


@pytest.mark.skip_on_duckdb(reason="ctas_approach is ignored with managed query results")
def test_athena_ctas(
    path, path2, path3, glue_table, glue_table2, glue_database, glue_ctas_database, kms_key, athena_workgroup
):
    df = get_df_list()
    columns_types, partitions_types = wr.catalog.extract_athena_types(df=df, partition_cols=["par0", "par1"])
    assert len(columns_types) == 17
    assert len(partitions_types) == 2
    with pytest.raises(wr.exceptions.InvalidArgumentValue):
        wr.catalog.extract_athena_types(df=df, file_format="avro")
    wr.s3.to_parquet(
        df=get_df_list(),
        path=path,
        index=True,
        use_threads=True,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
        partition_cols=["par0", "par1"],
    )
    dirs = wr.s3.list_directories(path=path)
    for d in dirs:
        assert d.startswith(f"{path}par0=")
    df = wr.s3.read_parquet_table(table=glue_table, database=glue_database)
    assert len(df.index) == 3
    ensure_data_types(df=df, has_list=True)
    df = wr.athena.read_sql_table(
        table=glue_table,
        database=glue_database,
        ctas_approach=True,
        encryption="SSE_KMS",
        kms_key=kms_key,
        s3_output=path2,
        keep_files=False,
        workgroup=athena_workgroup,
    )
    assert len(df.index) == 3
    ensure_data_types(df=df, has_list=True)
    ensure_athena_query_metadata(df=df, ctas_approach=True, encrypted=True)
    final_destination = f"{path3}{glue_table2}/"

    # keep_files=False
    wr.s3.delete_objects(path=path3)
    dfs = wr.athena.read_sql_query(
        sql=f"SELECT * FROM {glue_table}",
        database=glue_database,
        ctas_approach=True,
        chunksize=1,
        keep_files=False,
        ctas_parameters=wr.typing.AthenaCTASSettings(
            temp_table_name=glue_table2,
        ),
        s3_output=path3,
        workgroup=athena_workgroup,
    )
    assert wr.catalog.does_table_exist(database=glue_database, table=glue_table2) is False
    assert len(wr.s3.list_objects(path=path3)) > 2
    assert len(wr.s3.list_objects(path=final_destination)) > 0
    for df in dfs:
        ensure_data_types(df=df, has_list=True)
        ensure_athena_query_metadata(df=df, ctas_approach=True, encrypted=False)
    assert len(wr.s3.list_objects(path=path3)) == 0

    # keep_files=True
    wr.s3.delete_objects(path=path3)
    dfs = wr.athena.read_sql_query(
        sql=f"SELECT * FROM {glue_table}",
        database=glue_database,
        ctas_approach=True,
        chunksize=2,
        keep_files=True,
        ctas_parameters=wr.typing.AthenaCTASSettings(
            temp_table_name=glue_table2,
        ),
        s3_output=path3,
        workgroup=athena_workgroup,
    )
    assert wr.catalog.does_table_exist(database=glue_database, table=glue_table2) is False
    assert len(wr.s3.list_objects(path=path3)) > 2
    assert len(wr.s3.list_objects(path=final_destination)) > 0
    for df in dfs:
        ensure_data_types(df=df, has_list=True)
        ensure_athena_query_metadata(df=df, ctas_approach=True, encrypted=False)
    assert len(wr.s3.list_objects(path=path3)) > 2

    # ctas_database_name
    wr.s3.delete_objects(path=path3)
    dfs = wr.athena.read_sql_query(
        sql=f"SELECT * FROM {glue_table}",
        database=glue_database,
        ctas_approach=True,
        chunksize=1,
        keep_files=False,
        ctas_parameters=wr.typing.AthenaCTASSettings(
            database=glue_ctas_database,
            temp_table_name=glue_table2,
        ),
        s3_output=path3,
        workgroup=athena_workgroup,
    )
    assert wr.catalog.does_table_exist(database=glue_ctas_database, table=glue_table2) is False
    assert len(wr.s3.list_objects(path=path3)) > 2
    assert len(wr.s3.list_objects(path=final_destination)) > 0
    for df in dfs:
        ensure_data_types(df=df, has_list=True)
        ensure_athena_query_metadata(df=df, ctas_approach=True, encrypted=False)
    assert len(wr.s3.list_objects(path=path3)) == 0


def test_athena_read_sql_ctas_bucketing(
    path, path2, glue_table, glue_table2, glue_database, glue_ctas_database, athena_workgroup
):
    df = pd.DataFrame({"c0": [0, 1], "c1": ["foo", "bar"]})
    wr.s3.to_parquet(
        df=df,
        path=path,
        dataset=True,
        database=glue_database,
        table=glue_table,
    )
    df_ctas = wr.athena.read_sql_query(
        sql=f"SELECT * FROM {glue_table}",
        ctas_approach=True,
        database=glue_database,
        ctas_parameters=wr.typing.AthenaCTASSettings(
            database=glue_ctas_database,
            temp_table_name=glue_table2,
            bucketing_info=(["c0"], 1),
        ),
        s3_output=path2,
        pyarrow_additional_kwargs={"ignore_metadata": True},
        workgroup=athena_workgroup,
    )
    df_no_ctas = wr.athena.read_sql_query(
        sql=f"SELECT * FROM {glue_table}",
        ctas_approach=False,
        database=glue_database,
        s3_output=path2,
        pyarrow_additional_kwargs={"ignore_metadata": True},
        workgroup=athena_workgroup,
    )
    assert df_ctas.equals(df_no_ctas)


def test_athena_create_ctas(
    path, glue_table, glue_table2, glue_database, glue_ctas_database, kms_key, athena_workgroup
):
    boto3_session = boto3.DEFAULT_SESSION
    wr.s3.to_parquet(
        df=get_df_list(),
        path=path,
        index=False,
        use_threads=True,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
        partition_cols=["par0", "par1"],
    )

    # Select *
    ctas_query_info = wr.athena.create_ctas_table(
        sql=f"select * from {glue_table}",
        database=glue_database,
        encryption="SSE_KMS",
        kms_key=kms_key,
        wait=False,
        workgroup=athena_workgroup,
    )
    ensure_athena_ctas_table(ctas_query_info=ctas_query_info, boto3_session=boto3_session)

    # Schema only (i.e. WITH NO DATA)
    ctas_query_info = wr.athena.create_ctas_table(
        sql=f"select * from {glue_table}",
        database=glue_database,
        ctas_table=glue_table2,
        schema_only=True,
        wait=True,
        workgroup=athena_workgroup,
    )
    ensure_athena_ctas_table(ctas_query_info=ctas_query_info, boto3_session=boto3_session)

    # Convert to new data storage and compression
    ctas_query_info = wr.athena.create_ctas_table(
        sql=f"select string, bool from {glue_table}",
        database=glue_database,
        storage_format="avro",
        write_compression="snappy",
        wait=False,
        workgroup=athena_workgroup,
    )
    ensure_athena_ctas_table(ctas_query_info=ctas_query_info, boto3_session=boto3_session)

    # Partition and save to CTAS database
    ctas_query_info = wr.athena.create_ctas_table(
        sql=f"select * from {glue_table}",
        database=glue_database,
        ctas_database=glue_ctas_database,
        partitioning_info=["par0", "par1"],
        wait=True,
        workgroup=athena_workgroup,
    )
    ensure_athena_ctas_table(ctas_query_info=ctas_query_info, boto3_session=boto3_session)


def test_athena_create_ctas_with_named_params(path, glue_table, glue_database, glue_ctas_database, athena_workgroup):
    wr.s3.to_parquet(
        df=get_df_list(),
        path=path,
        index=False,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
    )

    wr.athena.create_ctas_table(
        sql=f"SELECT * FROM {glue_table} WHERE par1 = :par1",
        database=glue_database,
        ctas_database=glue_ctas_database,
        params={"par1": "b"},
        paramstyle="named",
        wait=True,
        workgroup=athena_workgroup,
    )


def test_athena_create_ctas_with_qmark_params(path, glue_table, glue_database, glue_ctas_database, athena_workgroup):
    wr.s3.to_parquet(
        df=get_df_list(),
        path=path,
        index=False,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
    )

    wr.athena.create_ctas_table(
        sql=f"SELECT * FROM {glue_table} WHERE par1 = ?",
        database=glue_database,
        ctas_database=glue_ctas_database,
        params=["'b'"],
        paramstyle="qmark",
        wait=True,
        workgroup=athena_workgroup,
    )


def test_athena_create_ctas_with_execution_params_deprecation_warning(
    path, glue_table, glue_database, glue_ctas_database, athena_workgroup
):
    wr.s3.to_parquet(
        df=get_df_list(),
        path=path,
        index=False,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
    )

    with pytest.raises(DeprecationWarning):
        wr.athena.create_ctas_table(
            sql=f"SELECT * FROM {glue_table} WHERE par1 = ?",
            database=glue_database,
            ctas_database=glue_ctas_database,
            execution_params=["b"],
            wait=True,
            workgroup=athena_workgroup,
        )


def test_athena_create_ctas_with_params_and_execution_params_error(
    path, glue_table, glue_database, glue_ctas_database, athena_workgroup
):
    wr.s3.to_parquet(
        df=get_df_list(),
        path=path,
        index=False,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
    )

    with pytest.raises(wr.exceptions.InvalidArgumentCombination):
        wr.athena.create_ctas_table(
            sql=f"SELECT * FROM {glue_table} WHERE par1 = ?",
            database=glue_database,
            ctas_database=glue_ctas_database,
            execution_params=["b"],
            params=["b"],
            paramstyle="qmark",
            wait=True,
            workgroup=athena_workgroup,
        )


def test_athena(path, glue_database, glue_table, kms_key, workgroup0, workgroup1, athena_workgroup, athena_engine):
    wr.s3.to_parquet(
        df=get_df(),
        path=path,
        index=True,
        use_threads=True,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
        partition_cols=["par0", "par1"],
    )
    dfs = wr.athena.read_sql_query(
        sql=f"SELECT * FROM {glue_table}",
        database=glue_database,
        ctas_approach=False,
        chunksize=1,
        encryption="SSE_KMS",
        kms_key=kms_key,
        workgroup=workgroup0,
        keep_files=False,
    )
    for df2 in dfs:
        ensure_data_types(df=df2)
        ensure_athena_query_metadata(df=df2, ctas_approach=False, encrypted=False)
    df = wr.athena.read_sql_query(
        sql=f"SELECT * FROM {glue_table}",
        database=glue_database,
        ctas_approach=False,
        workgroup=workgroup1,
        keep_files=False,
    )
    assert len(df.index) == 3
    ensure_data_types(df=df)
    ensure_athena_query_metadata(df=df, ctas_approach=False, encrypted=False)
    wr.athena.repair_table(table=glue_table, database=glue_database, workgroup=athena_workgroup)
    assert len(wr.athena.describe_table(database=glue_database, table=glue_table, workgroup=athena_workgroup).index) > 0
    engine_specific_columns = ["Type"] if athena_engine == "duckdb" else []
    assert (
        wr.catalog.table(database=glue_database, table=glue_table).drop(columns=engine_specific_columns).to_dict()
        == wr.athena.describe_table(database=glue_database, table=glue_table, workgroup=athena_workgroup)
        .drop(columns=engine_specific_columns)
        .to_dict()
    )
    df = wr.athena.read_sql_query(
        sql=f"SELECT * FROM {glue_table} WHERE iint8 = :iint8_value",
        database=glue_database,
        ctas_approach=False,
        workgroup=workgroup1,
        keep_files=False,
        params={"iint8_value": 1},
    )
    assert len(df.index) == 1
    ensure_athena_query_metadata(df=df, ctas_approach=False, encrypted=False)
    if athena_engine == "v3":
        query = wr.athena.show_create_table(database=glue_database, table=glue_table, workgroup=athena_workgroup)
        assert (
            query.split("LOCATION")[0] == f"CREATE EXTERNAL TABLE `{glue_table}`"
            f"( `iint8` tinyint,"
            f" `iint16` smallint,"
            f" `iint32` int,"
            f" `iint64` bigint,"
            f" `float` float,"
            f" `ddouble` double,"
            f" `decimal` decimal(3,2),"
            f" `string_object` string,"
            f" `string` string,"
            f" `date` date,"
            f" `timestamp` timestamp,"
            f" `bool` boolean,"
            f" `binary` binary,"
            f" `category` double,"
            f" `__index_level_0__` bigint) "
            f"PARTITIONED BY ( `par0` bigint, `par1` string) "
            f"ROW FORMAT SERDE 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' "
            f"STORED AS INPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' "
            f"OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat' "
        )


@pytest.mark.skip_on_duckdb(reason="ORC tables")
def test_athena_orc(path, glue_database, glue_table, athena_workgroup):
    df = pd.DataFrame({"c0": [1, 2, 3], "c1": ["foo", "bar", "foo"], "par": ["a", "b", "c"]})
    df["c0"] = df["c0"].astype("Int64")
    df["c1"] = df["c1"].astype("string")
    df["par"] = df["par"].astype("string")

    wr.s3.to_orc(
        df=df,
        path=path,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
        partition_cols=["par"],
    )
    df_out = wr.athena.read_sql_table(
        table=glue_table, database=glue_database, ctas_approach=False, keep_files=False, workgroup=athena_workgroup
    )
    df_out = df_out.sort_values(by="c0", ascending=True).reset_index(drop=True)

    assert_pandas_equals(df, df_out)


@pytest.mark.parametrize(
    "ctas_approach,unload_approach",
    [
        pytest.param(False, False, id="regular"),
        pytest.param(True, False, id="ctas"),
        pytest.param(False, True, id="unload"),
    ],
)
@pytest.mark.parametrize(
    "col_name,col_value", [("string", "Washington"), ("iint32", "1"), ("date", "DATE '2020-01-01'")]
)
def test_athena_paramstyle_qmark_parameters(
    path: str,
    path2: str,
    glue_database: str,
    glue_table: str,
    workgroup0: str,
    ctas_approach: bool,
    unload_approach: bool,
    col_name: str,
    col_value: Any,
) -> None:
    wr.s3.to_parquet(
        df=get_df(),
        path=path,
        index=False,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
        partition_cols=["par0", "par1"],
    )

    df_out = wr.athena.read_sql_query(
        sql=f"SELECT * FROM {glue_table} WHERE {col_name} = ?",
        database=glue_database,
        ctas_approach=ctas_approach,
        unload_approach=unload_approach,
        workgroup=workgroup0,
        params=[col_value],
        paramstyle="qmark",
        keep_files=False,
        s3_output=path2,
    )
    ensure_data_types(df=df_out)
    ensure_athena_query_metadata(df=df_out, ctas_approach=ctas_approach, encrypted=False)

    assert len(df_out) == 1


@pytest.mark.parametrize(
    "ctas_approach,unload_approach",
    [
        pytest.param(False, False, id="regular"),
        pytest.param(True, False, id="ctas"),
        pytest.param(False, True, id="unload"),
    ],
)
def test_athena_paramstyle_qmark_skip_caching(
    path: str,
    path2: str,
    glue_database: str,
    glue_table: str,
    workgroup0: str,
    ctas_approach: bool,
    unload_approach: bool,
) -> None:
    wr.s3.to_parquet(
        df=get_df(),
        path=path,
        index=False,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
        partition_cols=["par0", "par1"],
    )

    df_out = wr.athena.read_sql_query(
        sql=f"SELECT * FROM {glue_table} WHERE string = ?",
        database=glue_database,
        ctas_approach=ctas_approach,
        unload_approach=unload_approach,
        workgroup=workgroup0,
        params=["Washington"],
        paramstyle="qmark",
        keep_files=False,
        s3_output=path2,
        athena_cache_settings={"max_cache_seconds": 300},
    )

    assert len(df_out) == 1 and df_out.iloc[0]["string"] == "Washington"

    df_out = wr.athena.read_sql_query(
        sql=f"SELECT * FROM {glue_table} WHERE string = ?",
        database=glue_database,
        ctas_approach=ctas_approach,
        unload_approach=unload_approach,
        workgroup=workgroup0,
        params=["Seattle"],
        paramstyle="qmark",
        keep_files=False,
        s3_output=path2,
        athena_cache_settings={"max_cache_seconds": 300},
    )

    assert len(df_out) == 1 and df_out.iloc[0]["string"] == "Seattle"


def test_read_sql_query_parameter_formatting_respects_prefixes(path, glue_database, glue_table, workgroup0):
    wr.s3.to_parquet(
        df=get_df(),
        path=path,
        index=True,
        use_threads=True,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
        partition_cols=["par0", "par1"],
    )
    df = wr.athena.read_sql_query(
        sql=f"SELECT * FROM {glue_table} WHERE string = :string OR string_object = :string_object",
        database=glue_database,
        ctas_approach=False,
        workgroup=workgroup0,
        keep_files=False,
        params={"string": "Seattle", "string_object": "boo"},
    )
    assert len(df) == 2


@pytest.mark.parametrize(
    "col_name,col_value",
    [("string", "Seattle"), ("date", datetime.date(2020, 1, 1)), ("bool", True), ("category", 1.0)],
)
def test_read_sql_query_parameter_formatting(path, glue_database, glue_table, workgroup0, col_name, col_value):
    wr.s3.to_parquet(
        df=get_df(),
        path=path,
        index=True,
        use_threads=True,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
        partition_cols=["par0", "par1"],
    )
    df = wr.athena.read_sql_query(
        sql=f"SELECT * FROM {glue_table} WHERE {col_name} = :value",
        database=glue_database,
        ctas_approach=False,
        workgroup=workgroup0,
        keep_files=False,
        params={"value": col_value},
    )
    assert len(df.index) == 1


@pytest.mark.parametrize("col_name", [("string"), ("date"), ("bool"), ("category")])
def test_read_sql_query_parameter_formatting_null(path, glue_database, glue_table, workgroup0, col_name):
    wr.s3.to_parquet(
        df=get_df(),
        path=path,
        index=True,
        use_threads=True,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
        partition_cols=["par0", "par1"],
    )
    df = wr.athena.read_sql_query(
        sql=f"SELECT * FROM {glue_table} WHERE {col_name} IS :value",
        database=glue_database,
        ctas_approach=False,
        workgroup=workgroup0,
        keep_files=False,
        params={"value": None},
    )
    assert len(df.index) == 1


@pytest.mark.xfail(raises=botocore.exceptions.ClientError, reason="QueryId not found.")
def test_athena_query_cancelled(glue_database, athena_workgroup):
    query_execution_id = wr.athena.start_query_execution(
        sql="SELECT " + "rand(), " * 10000 + "rand()", database=glue_database, workgroup=athena_workgroup
    )
    wr.athena.stop_query_execution(query_execution_id=query_execution_id)
    with pytest.raises(wr.exceptions.QueryCancelled):
        assert wr.athena.wait_query(query_execution_id=query_execution_id)


def test_athena_query_failed(glue_database, athena_workgroup):
    query_execution_id = wr.athena.start_query_execution(
        sql="SELECT random(-1)", database=glue_database, workgroup=athena_workgroup
    )
    with pytest.raises(wr.exceptions.QueryFailed):
        assert wr.athena.wait_query(query_execution_id=query_execution_id)


def test_athena_read_list(glue_database, athena_workgroup, athena_engine):
    df = wr.athena.read_sql_query(
        sql="SELECT ARRAY[1, 2, 3] AS col0", database=glue_database, ctas_approach=False, workgroup=athena_workgroup
    )
    assert len(df) == 1
    assert len(df.index) == 1
    assert len(df.columns) == 1
    if athena_engine == "duckdb":
        assert list(df["col0"].iloc[0]) == [1, 2, 3]
    else:
        assert df["col0"].iloc[0] == "[1, 2, 3]"


def test_athena_read_json(glue_database, athena_workgroup, athena_engine):
    sql = {
        "v3": """
            WITH dataset AS (
            SELECT
                CAST('HELLO ATHENA' AS JSON) AS some_str,
                CAST(12345 AS JSON) AS some_int,
                CAST(MAP(ARRAY['a', 'b'], ARRAY[1,2]) AS JSON) AS some_map
            )
            SELECT * FROM dataset
        """,
        "duckdb": "SELECT to_json('HELLO ATHENA') AS some_str, to_json(12345) AS some_int, "
        "to_json(MAP {'a': 1, 'b': 2}) AS some_map",
    }[athena_engine]
    df = wr.athena.read_sql_query(sql=sql, database=glue_database, ctas_approach=False, workgroup=athena_workgroup)
    assert len(df) == 1
    assert len(df.index) == 1
    assert len(df.columns) == 3
    assert df["some_str"].iloc[0] == '"HELLO ATHENA"'
    assert df["some_int"].iloc[0] == "12345"
    assert df["some_map"].iloc[0] == '{"a":1,"b":2}'


def test_athena_read_json_extract(glue_database, athena_workgroup):
    sql = """
        WITH dataset AS (
          SELECT '{"name": "Susan Smith",
                   "org": "engineering",
                   "projects": [{"name":"project1", "completed":false},
                   {"name":"project2", "completed":true}]}'
            AS myblob
        )
        SELECT
          json_extract(myblob, '$.name') AS name,
          json_extract(myblob, '$.projects') AS projects
        FROM dataset
    """
    df = wr.athena.read_sql_query(sql=sql, database=glue_database, ctas_approach=False, workgroup=athena_workgroup)
    assert len(df) == 1
    assert len(df.index) == 1
    assert len(df.columns) == 2
    assert df["name"].iloc[0] == '"Susan Smith"'
    assert df["projects"].iloc[0] == '[{"name":"project1","completed":false},{"name":"project2","completed":true}]'


def test_sanitize_dataframe_column_names():
    with pytest.warns(UserWarning, match=r"Duplicate*"):
        test_df = pd.DataFrame({"a": [1, 2], "b": [3, 4]})
        test_df.columns = ["a", "a"]
        assert wr.catalog.sanitize_dataframe_columns_names(df=pd.DataFrame({"A": [1, 2], "a": [3, 4]})).equals(test_df)
    assert wr.catalog.sanitize_dataframe_columns_names(
        df=pd.DataFrame({"A": [1, 2], "a": [3, 4]}), handle_duplicate_columns="drop"
    ).equals(pd.DataFrame({"a": [1, 2]}))
    assert wr.catalog.sanitize_dataframe_columns_names(
        df=pd.DataFrame({"A": [1, 2], "a": [3, 4], "a_1": [5, 6]}), handle_duplicate_columns="rename"
    ).equals(pd.DataFrame({"a": [1, 2], "a_1": [3, 4], "a_1_1": [5, 6]}))


def test_sanitize_names():
    assert wr.catalog.sanitize_column_name("CamelCase") == "camelcase"
    assert wr.catalog.sanitize_column_name("CamelCase2") == "camelcase2"
    assert wr.catalog.sanitize_column_name("Camel_Case3") == "camel_case3"
    assert wr.catalog.sanitize_column_name("Cámël_Casë4仮") == "camel_case4_"
    assert wr.catalog.sanitize_column_name("Camel__Case5") == "camel__case5"
    assert wr.catalog.sanitize_column_name("Camel{}Case6") == "camel_case6"
    assert wr.catalog.sanitize_column_name("Camel.Case7") == "camel_case7"
    assert wr.catalog.sanitize_column_name("xyz_cd") == "xyz_cd"
    assert wr.catalog.sanitize_column_name("xyz_Cd") == "xyz_cd"
    assert wr.catalog.sanitize_table_name("CamelCase") == "camelcase"
    assert wr.catalog.sanitize_table_name("CamelCase2") == "camelcase2"
    assert wr.catalog.sanitize_table_name("Camel_Case3") == "camel_case3"
    assert wr.catalog.sanitize_table_name("Cámël_Casë4仮") == "camel_case4_"
    assert wr.catalog.sanitize_table_name("Camel__Case5") == "camel__case5"
    assert wr.catalog.sanitize_table_name("Camel{}Case6") == "camel_case6"
    assert wr.catalog.sanitize_table_name("Camel.Case7") == "camel_case7"
    assert wr.catalog.sanitize_table_name("xyz_cd") == "xyz_cd"
    assert wr.catalog.sanitize_table_name("xyz_Cd") == "xyz_cd"


def test_athena_ctas_empty(glue_database, athena_workgroup):
    sql = """
        WITH dataset AS (
          SELECT 0 AS id
        )
        SELECT id
        FROM dataset
        WHERE id != 0
    """
    df1 = wr.athena.read_sql_query(sql=sql, database=glue_database, workgroup=athena_workgroup)
    assert df1.empty is True
    ensure_athena_query_metadata(df=df1, ctas_approach=True, encrypted=False)
    assert (
        len(list(wr.athena.read_sql_query(sql=sql, database=glue_database, chunksize=1, workgroup=athena_workgroup)))
        == 1
    )


def test_athena_struct_simple(path, glue_database, athena_workgroup, athena_engine):
    sql = "SELECT CAST(ROW(1, 'foo') AS ROW(id BIGINT, value VARCHAR)) AS col0"
    # Regular approach
    df = wr.athena.read_sql_query(sql=sql, database=glue_database, ctas_approach=False, workgroup=athena_workgroup)
    assert len(df) == 1
    assert len(df.index) == 1
    assert len(df.columns) == 1
    assert df["col0"].iloc[0] == {"v3": "{id=1, value=foo}", "duckdb": {"id": 1, "value": "foo"}}[athena_engine]
    # CTAS and UNLOAD
    with pytest.raises(wr.exceptions.InvalidArgumentCombination):
        wr.athena.read_sql_query(
            sql=sql, database=glue_database, ctas_approach=True, unload_approach=True, workgroup=athena_workgroup
        )
    # CTAS approach
    df_ctas = wr.athena.read_sql_query(sql=sql, database=glue_database, ctas_approach=True, workgroup=athena_workgroup)
    assert len(df_ctas.index) == 1
    assert len(df_ctas.columns) == 1
    assert df_ctas["col0"].iloc[0]["id"] == 1
    assert df_ctas["col0"].iloc[0]["value"] == "foo"
    # UNLOAD approach
    df_unload = wr.athena.read_sql_query(
        sql=sql,
        database=glue_database,
        ctas_approach=False,
        unload_approach=True,
        s3_output=path,
        workgroup=athena_workgroup,
    )
    assert df_unload.equals(df_ctas)


def test_athena_struct_nested(path, glue_database, athena_workgroup):
    sql = (
        "SELECT CAST("
        "    ROW(1, ROW(2, ROW(3, '4'))) AS"
        "    ROW(field0 BIGINT, field1 ROW(field2 BIGINT, field3 ROW(field4 BIGINT, field5 VARCHAR)))"
        ") AS col0"
    )
    # CTAS approach
    df_ctas = wr.athena.read_sql_query(sql=sql, database=glue_database, ctas_approach=True, workgroup=athena_workgroup)
    assert len(df_ctas.index) == 1
    assert len(df_ctas.columns) == 1
    assert df_ctas["col0"].iloc[0]["field0"] == 1
    assert df_ctas["col0"].iloc[0]["field1"]["field2"] == 2
    assert df_ctas["col0"].iloc[0]["field1"]["field3"]["field4"] == 3
    assert df_ctas["col0"].iloc[0]["field1"]["field3"]["field5"] == "4"
    # UNLOAD approach
    df_unload = wr.athena.read_sql_query(
        sql=sql,
        database=glue_database,
        ctas_approach=False,
        unload_approach=True,
        s3_output=path,
        workgroup=athena_workgroup,
    )
    assert df_unload.equals(df_ctas)


def test_athena_time_zone(glue_database, athena_workgroup, athena_engine):
    sql = "SELECT current_timestamp AS value, typeof(current_timestamp) AS type"
    df = wr.athena.read_sql_query(sql=sql, database=glue_database, ctas_approach=False, workgroup=athena_workgroup)
    assert len(df.index) == 1
    assert len(df.columns) == 2
    assert df["type"][0] == {"v3": "timestamp(3) with time zone", "duckdb": "TIMESTAMP WITH TIME ZONE"}[athena_engine]
    assert df["value"][0].year == datetime.datetime.utcnow().year


@pytest.mark.parametrize("dtype_backend", ["numpy_nullable", "pyarrow"])
def test_athena_time_type(glue_database: str, dtype_backend: str, athena_workgroup: str, athena_engine: str) -> None:
    df = wr.athena.read_sql_query(
        "SELECT time '13:24:11' as col",
        glue_database,
        ctas_approach=False,
        dtype_backend=dtype_backend,
        workgroup=athena_workgroup,
    )
    if dtype_backend == "pyarrow" or athena_engine == "duckdb":
        assert df["col"].iloc[0] == datetime.time(13, 24, 11)
    else:
        assert df["col"].iloc[0] == "13:24:11"


@pytest.mark.parametrize(
    "ctas_approach",
    [
        pytest.param(False),
        pytest.param(
            True,
            marks=pytest.mark.xfail(
                raises=NotImplementedError, reason="Unable to create pandas categorical from pyarrow table"
            ),
        ),
    ],
)
def test_category(path: str, glue_table: str, glue_database: str, ctas_approach: bool, athena_workgroup: str) -> None:
    df = get_df_category()
    wr.s3.to_parquet(
        df=df,
        path=path,
        dataset=True,
        database=glue_database,
        table=glue_table,
        mode="overwrite",
        partition_cols=["par0", "par1"],
    )

    df2 = wr.athena.read_sql_query(
        f"SELECT * FROM {glue_table}",
        database=glue_database,
        categories=list(df.columns),
        ctas_approach=ctas_approach,
        workgroup=athena_workgroup,
    )
    ensure_data_types_category(df2)


@pytest.mark.parametrize(
    "ctas_approach",
    [
        pytest.param(False),
        pytest.param(
            True,
            marks=pytest.mark.xfail(
                raises=NotImplementedError, reason="Unable to create pandas categorical from pyarrow table"
            ),
        ),
    ],
)
def test_category_chunked(
    path: str, glue_table: str, glue_database: str, ctas_approach: bool, athena_workgroup: str
) -> None:
    df = get_df_category()
    wr.s3.to_parquet(
        df=df,
        path=path,
        dataset=True,
        database=glue_database,
        table=glue_table,
        mode="overwrite",
        partition_cols=["par0", "par1"],
    )

    dfs = wr.athena.read_sql_query(
        f"SELECT * FROM {glue_table}",
        database=glue_database,
        categories=list(df.columns),
        ctas_approach=ctas_approach,
        chunksize=1,
        workgroup=athena_workgroup,
    )
    for df2 in dfs:
        ensure_data_types_category(df2)


@pytest.mark.parametrize("workgroup", [None, 0, 1, 2, 3])
@pytest.mark.parametrize("encryption", [None, "SSE_S3", "SSE_KMS"])
@pytest.mark.parametrize("ctas_approach", [False, True])
def test_athena_encryption(
    path,
    path2,
    glue_database,
    glue_table,
    glue_table2,
    kms_key,
    ctas_approach,
    encryption,
    workgroup,
    workgroup0,
    workgroup1,
    workgroup2,
    workgroup3,
    v3_workgroup,
):
    kms_key = None if (encryption == "SSE_S3") or (encryption is None) else kms_key
    if workgroup is None:
        workgroup = v3_workgroup
    elif workgroup == 0:
        workgroup = workgroup0
    elif workgroup == 1:
        workgroup = workgroup1
    elif workgroup == 2:
        workgroup = workgroup2
    elif workgroup == 3:
        workgroup = workgroup3
    df = pd.DataFrame({"a": [1, 2], "b": ["foo", "boo"]})
    wr.s3.to_parquet(
        df=df,
        path=path,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
        s3_additional_kwargs=None,
    )
    df2 = wr.athena.read_sql_table(
        table=glue_table,
        ctas_approach=ctas_approach,
        database=glue_database,
        encryption=encryption,
        workgroup=workgroup,
        kms_key=kms_key,
        keep_files=True,
        ctas_parameters=wr.typing.AthenaCTASSettings(
            temp_table_name=glue_table2,
        ),
        s3_output=path2,
    )
    assert wr.catalog.does_table_exist(database=glue_database, table=glue_table2) is False
    assert df2.shape == (2, 2)


def test_athena_nested(path, glue_database, glue_table, athena_workgroup):
    df = pd.DataFrame(
        {
            "c0": [[1, 2, 3], [4, 5, 6]],
            "c1": [[[1, 2], [3, 4]], [[5, 6], [7, 8]]],
            "c2": [[["a", "b"], ["c", "d"]], [["e", "f"], ["g", "h"]]],
            "c3": [[], [[[[[[[[1]]]]]]]]],
            "c4": [{"a": 1}, {"a": 1}],
            "c5": [{"a": {"b": {"c": [1, 2]}}}, {"a": {"b": {"c": [3, 4]}}}],
        }
    )
    wr.s3.to_parquet(
        df=df,
        path=path,
        index=False,
        use_threads=True,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
    )
    df2 = wr.athena.read_sql_query(
        sql=f"SELECT c0, c1, c2, c4 FROM {glue_table}", database=glue_database, workgroup=athena_workgroup
    )
    assert len(df2.index) == 2
    assert len(df2.columns) == 4


def test_athena_get_query_column_types(path, glue_database, glue_table, athena_workgroup):
    df = get_df()
    wr.s3.to_parquet(
        df=df,
        path=path,
        index=False,
        use_threads=True,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
    )
    query_execution_id = wr.athena.start_query_execution(
        sql=f"SELECT * FROM {glue_table}", database=glue_database, workgroup=athena_workgroup
    )
    wr.athena.wait_query(query_execution_id=query_execution_id)
    column_types = wr.athena.get_query_columns_types(query_execution_id=query_execution_id)
    assert len(column_types) == len(df.columns)
    assert set(column_types.keys()) == set(df.columns)


@pytest.mark.skip_on_duckdb(reason="ctas_approach is ignored with managed query results")
def test_athena_undefined_column(glue_database, athena_workgroup):
    with pytest.raises(wr.exceptions.InvalidArgumentValue):
        wr.athena.read_sql_query("SELECT 1", glue_database, workgroup=athena_workgroup)
    with pytest.raises(wr.exceptions.InvalidArgumentValue):
        wr.athena.read_sql_query("SELECT NULL AS my_null", glue_database, workgroup=athena_workgroup)


def test_glue_database():
    # Round 1 - Create Database
    glue_database_name = f"database_{get_time_str_with_random_suffix()}"
    wr.catalog.create_database(name=glue_database_name, description="Database Description")
    databases = wr.catalog.get_databases()
    test_database_name = ""
    test_database_description = ""

    for database in databases:
        if database["Name"] == glue_database_name:
            test_database_name = database["Name"]
            test_database_description = database["Description"]

    assert test_database_name == glue_database_name
    assert test_database_description == "Database Description"

    # Round 2 - Delete Database
    wr.catalog.delete_database(name=glue_database_name)
    databases = wr.catalog.get_databases()
    test_database_name = ""
    test_database_description = ""

    for database in databases:
        if database["Name"] == glue_database_name:
            test_database_name = database["Name"]
            test_database_description = database["Description"]

    assert test_database_name == ""
    assert test_database_description == ""


def test_read_sql_query_wo_results(path, glue_database, glue_table, athena_workgroup, athena_engine):
    wr.catalog.create_parquet_table(database=glue_database, table=glue_table, path=path, columns_types={"c0": "int"})
    sql = f"ALTER TABLE {glue_database}.{glue_table} SET LOCATION '{path}dir/'"
    df = wr.athena.read_sql_query(sql, database=glue_database, ctas_approach=False, workgroup=athena_workgroup)
    if athena_engine == "duckdb":
        assert df.columns.to_list()[0] == "action"
    else:
        assert df.empty
    ensure_athena_query_metadata(df=df, ctas_approach=False, encrypted=False)


@pytest.mark.parametrize("ctas_approach", [False, True])
def test_read_sql_query_wo_results_chunked(path, glue_database, glue_table, ctas_approach, athena_workgroup):
    wr.catalog.create_parquet_table(database=glue_database, table=glue_table, path=path, columns_types={"c0": "int"})
    sql = f"SELECT * FROM {glue_database}.{glue_table}"

    counter = 0
    for df in wr.athena.read_sql_query(
        sql, database=glue_database, ctas_approach=ctas_approach, chunksize=100, workgroup=athena_workgroup
    ):
        assert df.empty
        counter += 1

    assert counter == 1


@pytest.mark.skip_on_duckdb(reason="ctas_approach is ignored with managed query results")
@pytest.mark.xfail(raises=botocore.exceptions.ClientError)
def test_read_sql_query_wo_results_ctas(path, glue_database, glue_table, athena_workgroup):
    wr.catalog.create_parquet_table(database=glue_database, table=glue_table, path=path, columns_types={"c0": "int"})
    sql = f"ALTER TABLE {glue_database}.{glue_table} SET LOCATION '{path}dir/'"
    with pytest.raises(wr.exceptions.InvalidCtasApproachQuery):
        wr.athena.read_sql_query(sql, database=glue_database, ctas_approach=True, workgroup=athena_workgroup)


def test_read_sql_query_duplicated_col_name(glue_database, athena_workgroup, athena_engine):
    sql = "SELECT 1 AS foo, 2 AS foo"
    df = wr.athena.read_sql_query(sql, database=glue_database, ctas_approach=False, workgroup=athena_workgroup)
    assert df.shape == (1, 2)
    assert df.columns.to_list() == ["foo", {"v3": "foo.1", "duckdb": "foo_1"}[athena_engine]]


@pytest.mark.skip_on_duckdb(reason="ctas_approach is ignored with managed query results")
def test_read_sql_query_duplicated_col_name_ctas(glue_database, athena_workgroup):
    sql = "SELECT 1 AS foo, 2 AS foo"
    with pytest.raises(wr.exceptions.InvalidCtasApproachQuery):
        wr.athena.read_sql_query(sql, database=glue_database, ctas_approach=True, workgroup=athena_workgroup)


def test_parse_describe_table():
    df = get_df_txt()
    parsed_df = wr.athena._utils._parse_describe_table(df)
    assert parsed_df["Partition"].to_list() == [False, False, False, True, True]
    assert parsed_df["Column Name"].to_list() == ["iint8", "iint16", "iint32", "par0", "par1"]


def test_parse_describe_table_preserves_first_column_metadata() -> None:
    df = pd.DataFrame(
        {
            "col_name": [" day ", "id", "# Partition Information", "day"],
            "data_type": ["date", "int", "", "date"],
            "comment": ["event date", "", "", ""],
        }
    )

    parsed_df = wr.athena._utils._parse_describe_table(df)

    assert parsed_df["Partition"].to_list() == [True, False]
    assert parsed_df["Comment"].to_list() == ["event date", ""]


def test_describe_table(path, glue_database, glue_table, athena_workgroup):
    wr.catalog.create_parquet_table(database=glue_database, table=glue_table, path=path, columns_types={"c0": "int"})
    assert wr.athena.describe_table(database=glue_database, table=glue_table, workgroup=athena_workgroup).shape == (
        1,
        4,
    )


@pytest.mark.parametrize("data_source", [None, "AwsDataCatalog"])
@pytest.mark.parametrize("ctas_approach", [False, True])
def test_athena_nan_inf(glue_database, ctas_approach, data_source, athena_workgroup):
    sql = (
        "SELECT CAST('NaN' AS DOUBLE) AS nan, CAST('Infinity' AS DOUBLE) AS inf, "
        "-CAST('Infinity' AS DOUBLE) AS inf_n, CAST(1.2 AS DOUBLE) AS regular"
    )
    df = wr.athena.read_sql_query(
        sql, glue_database, ctas_approach, data_source=data_source, workgroup=athena_workgroup
    )
    assert df.shape == (1, 4)
    assert df.dtypes.to_list() == ["float64", "float64", "float64", "float64"]
    assert np.isnan(df.nan.iloc[0])
    assert df.inf.iloc[0] == np.inf
    assert df.inf_n.iloc[0] == -np.inf
    assert df.regular.iloc[0] == 1.2


def test_athena_ctas_data_source(glue_database, athena_workgroup):
    sql = (
        "SELECT CAST('NaN' AS DOUBLE) AS nan, CAST('Infinity' AS DOUBLE) AS inf, "
        "-CAST('Infinity' AS DOUBLE) AS inf_n, CAST(1.2 AS DOUBLE) AS regular"
    )
    with pytest.raises(wr.exceptions.InvalidArgumentCombination):
        wr.athena.read_sql_query(sql, glue_database, True, data_source="foo", workgroup=athena_workgroup)


def test_chunked_ctas_false(glue_database, athena_workgroup):
    sql = "SELECT 1 AS foo, 2 AS boo"
    df_iter = wr.athena.read_sql_query(
        sql, database=glue_database, ctas_approach=False, chunksize=True, workgroup=athena_workgroup
    )
    assert len(list(df_iter)) == 1


def test_bucketing_catalog_parquet_table(path, glue_database, glue_table):
    nb_of_buckets = 3
    bucket_cols = ["col0"]
    wr.catalog.create_parquet_table(
        database=glue_database,
        table=glue_table,
        path=path,
        columns_types={"col0": "int", "col1": "double"},
        bucketing_info=(bucket_cols, nb_of_buckets),
    )

    table = next(wr.catalog.get_tables(name_contains=glue_table))
    assert table["StorageDescriptor"]["NumberOfBuckets"] == nb_of_buckets
    assert table["StorageDescriptor"]["BucketColumns"] == bucket_cols


@pytest.mark.parametrize("bucketing_data", [[0, 1, 2], [False, True, False], ["b", "c", "d"]])
@pytest.mark.parametrize(
    "dtype",
    [
        "int",
        "int8",
        "Int8",
        "int16",
        "Int16",
        "int32",
        "Int32",
        "int64",
        "Int64",
        "bool",
        "boolean",
        "object",
        "string",
    ],
)
def test_bucketing_parquet_dataset(path, glue_database, glue_table, bucketing_data, dtype, athena_workgroup):
    # Skip invalid combinations of data and data types
    if type(bucketing_data[0]) == int and "int" not in dtype.lower():  # noqa: E721
        pytest.skip()
    if type(bucketing_data[0]) == bool and "bool" not in dtype.lower():  # noqa: E721
        pytest.skip()
    if type(bucketing_data[0]) == str and (dtype != "string" or dtype != "object"):  # noqa: E721
        pytest.skip()

    nb_of_buckets = 2
    df = pd.DataFrame({"c0": bucketing_data, "c1": ["foo", "bar", "baz"]})
    r = wr.s3.to_parquet(
        df=df,
        path=path,
        database=glue_database,
        table=glue_table,
        dataset=True,
        mode="overwrite",
        bucketing_info=(["c0"], nb_of_buckets),
    )

    assert len(r["paths"]) == 2
    assert r["paths"][0].endswith("bucket-00000.snappy.parquet")
    assert r["paths"][1].endswith("bucket-00001.snappy.parquet")

    dtype = None
    if isinstance(bucketing_data[0], int):
        dtype = pd.Int64Dtype()
    if isinstance(bucketing_data[0], bool):
        dtype = pd.BooleanDtype()
    if isinstance(bucketing_data[0], str):
        dtype = pd.StringDtype()

    first_bucket_df = wr.s3.read_parquet(path=[r["paths"][0]], pyarrow_additional_kwargs={"ignore_metadata": True})
    assert len(first_bucket_df) == 2
    assert pandas_equals(pd.Series([bucketing_data[0], bucketing_data[2]], dtype=dtype), first_bucket_df["c0"])
    assert pandas_equals(pd.Series(["foo", "baz"], dtype=pd.StringDtype()), first_bucket_df["c1"])

    second_bucket_df = wr.s3.read_parquet(path=[r["paths"][1]], pyarrow_additional_kwargs={"ignore_metadata": True})
    assert len(second_bucket_df) == 1
    assert pandas_equals(pd.Series([bucketing_data[1]], dtype=dtype), second_bucket_df["c0"])
    assert pandas_equals(pd.Series(["bar"], dtype=pd.StringDtype()), second_bucket_df["c1"])

    loaded_dfs = [
        wr.s3.read_parquet(path=path),
        wr.athena.read_sql_table(
            table=glue_table, database=glue_database, ctas_approach=False, workgroup=athena_workgroup
        ),
    ]

    for loaded_df in loaded_dfs:
        assert len(loaded_df) == 3
        assert all(x in bucketing_data for x in loaded_df["c0"].to_list())


def test_bucketing_catalog_csv_table(path, glue_database, glue_table):
    nb_of_buckets = 3
    bucket_cols = ["col0"]
    wr.catalog.create_csv_table(
        database=glue_database,
        table=glue_table,
        path=path,
        columns_types={"col0": "int", "col1": "double"},
        bucketing_info=(bucket_cols, nb_of_buckets),
    )

    table = next(wr.catalog.get_tables(name_contains=glue_table))
    assert table["StorageDescriptor"]["NumberOfBuckets"] == nb_of_buckets
    assert table["StorageDescriptor"]["BucketColumns"] == bucket_cols


@pytest.mark.parametrize("bucketing_data", [[0, 1, 2], [False, True, False], ["b", "c", "d"]])
@pytest.mark.parametrize(
    "dtype",
    [
        "int",
        "int8",
        "Int8",
        "int16",
        "Int16",
        "int32",
        "Int32",
        "int64",
        "Int64",
        "bool",
        "boolean",
        "object",
        "string",
    ],
)
def test_bucketing_csv_dataset(path, glue_database, glue_table, bucketing_data, dtype, athena_workgroup):
    # Skip invalid combinations of data and data types
    if type(bucketing_data[0]) == int and "int" not in dtype.lower():  # noqa: E721
        pytest.skip()
    if type(bucketing_data[0]) == bool and "bool" not in dtype.lower():  # noqa: E721
        pytest.skip()
    if type(bucketing_data[0]) == str and (dtype != "string" or dtype != "object"):  # noqa: E721
        pytest.skip()

    nb_of_buckets = 2
    df = pd.DataFrame({"c0": bucketing_data, "c1": ["foo", "bar", "baz"]})
    r = wr.s3.to_csv(
        df=df,
        path=path,
        database=glue_database,
        table=glue_table,
        dataset=True,
        mode="overwrite",
        bucketing_info=(["c0"], nb_of_buckets),
        index=False,
    )

    assert len(r["paths"]) == 2
    assert r["paths"][0].endswith("bucket-00000.csv")
    assert r["paths"][1].endswith("bucket-00001.csv")

    first_bucket_df = wr.s3.read_csv(path=[r["paths"][0]], header=None, names=["c0", "c1"]).reset_index(drop=True)
    assert len(first_bucket_df) == 2
    assert pandas_equals(pd.Series([bucketing_data[0], bucketing_data[2]]), first_bucket_df["c0"])
    assert pandas_equals(pd.Series(["foo", "baz"]), first_bucket_df["c1"])

    second_bucket_df = wr.s3.read_csv(path=[r["paths"][1]], header=None, names=["c0", "c1"]).reset_index(drop=True)
    assert len(second_bucket_df) == 1
    assert pandas_equals(pd.Series([bucketing_data[1]]), second_bucket_df["c0"])
    assert pandas_equals(pd.Series(["bar"]), second_bucket_df["c1"])

    loaded_dfs = [
        wr.s3.read_csv(path=path, header=None, names=["c0", "c1"]),
        wr.athena.read_sql_table(
            table=glue_table, database=glue_database, ctas_approach=False, workgroup=athena_workgroup
        ),
    ]

    for loaded_df in loaded_dfs:
        assert len(loaded_df) == 3
        assert all(x in bucketing_data for x in loaded_df["c0"].to_list())


@pytest.mark.parametrize("bucketing_data", [[0, 1, 2, 3], [False, True, False, True], ["b", "c", "d", "e"]])
def test_combined_bucketing_partitioning_parquet_dataset(
    path, glue_database, glue_table, bucketing_data, athena_workgroup
):
    nb_of_buckets = 2
    df = pd.DataFrame(
        {"c0": bucketing_data, "c1": ["foo", "bar", "baz", "boo"], "par_col": ["par1", "par1", "par2", "par2"]}
    )
    r = wr.s3.to_parquet(
        df=df,
        path=path,
        database=glue_database,
        table=glue_table,
        dataset=True,
        mode="overwrite",
        partition_cols=["par_col"],
        bucketing_info=(["c0"], nb_of_buckets),
    )

    assert len(r["paths"]) == 4
    assert r["paths"][0].endswith("bucket-00000.snappy.parquet")
    assert r["paths"][1].endswith("bucket-00001.snappy.parquet")
    partitions_values_keys = list(r["partitions_values"].keys())
    assert partitions_values_keys[0] in r["paths"][0]
    assert partitions_values_keys[0] in r["paths"][1]

    assert r["paths"][2].endswith("bucket-00000.snappy.parquet")
    assert r["paths"][3].endswith("bucket-00001.snappy.parquet")
    assert partitions_values_keys[1] in r["paths"][2]
    assert partitions_values_keys[1] in r["paths"][3]

    dtype = None
    if isinstance(bucketing_data[0], int):
        dtype = pd.Int64Dtype()
    if isinstance(bucketing_data[0], bool):
        dtype = pd.BooleanDtype()
    if isinstance(bucketing_data[0], str):
        dtype = pd.StringDtype()

    bucket_df = wr.s3.read_parquet(path=[r["paths"][0]], pyarrow_additional_kwargs={"ignore_metadata": True})
    assert len(bucket_df) == 1
    assert pandas_equals(pd.Series([bucketing_data[0]], dtype=dtype), bucket_df["c0"])
    assert pandas_equals(pd.Series(["foo"], dtype=pd.StringDtype()), bucket_df["c1"])

    bucket_df = wr.s3.read_parquet(path=[r["paths"][1]], pyarrow_additional_kwargs={"ignore_metadata": True})
    assert len(bucket_df) == 1
    assert pandas_equals(pd.Series([bucketing_data[1]], dtype=dtype), bucket_df["c0"])
    assert pandas_equals(pd.Series(["bar"], dtype=pd.StringDtype()), bucket_df["c1"])

    bucket_df = wr.s3.read_parquet(path=[r["paths"][2]], pyarrow_additional_kwargs={"ignore_metadata": True})
    assert len(bucket_df) == 1
    assert pandas_equals(pd.Series([bucketing_data[2]], dtype=dtype), bucket_df["c0"])
    assert pandas_equals(pd.Series(["baz"], dtype=pd.StringDtype()), bucket_df["c1"])

    bucket_df = wr.s3.read_parquet(path=[r["paths"][3]], pyarrow_additional_kwargs={"ignore_metadata": True})
    assert len(bucket_df) == 1
    assert pandas_equals(pd.Series([bucketing_data[3]], dtype=dtype), bucket_df["c0"])
    assert pandas_equals(pd.Series(["boo"], dtype=pd.StringDtype()), bucket_df["c1"])

    loaded_dfs = [
        wr.s3.read_parquet(path=path),
        wr.athena.read_sql_table(
            table=glue_table, database=glue_database, ctas_approach=False, workgroup=athena_workgroup
        ),
    ]

    for loaded_df in loaded_dfs:
        assert len(loaded_df) == 4
        assert all(x in bucketing_data for x in loaded_df["c0"].to_list())


@pytest.mark.parametrize("bucketing_data", [[0, 1, 2, 3], [False, True, False, True], ["b", "c", "d", "e"]])
def test_combined_bucketing_partitioning_csv_dataset(path, glue_database, glue_table, bucketing_data, athena_workgroup):
    nb_of_buckets = 2
    df = pd.DataFrame(
        {"c0": bucketing_data, "c1": ["foo", "bar", "baz", "boo"], "par_col": ["par1", "par1", "par2", "par2"]}
    )
    r = wr.s3.to_csv(
        df=df,
        path=path,
        database=glue_database,
        table=glue_table,
        dataset=True,
        mode="overwrite",
        partition_cols=["par_col"],
        bucketing_info=(["c0"], nb_of_buckets),
        index=False,
    )

    assert len(r["paths"]) == 4
    assert r["paths"][0].endswith("bucket-00000.csv")
    assert r["paths"][1].endswith("bucket-00001.csv")
    partitions_values_keys = list(r["partitions_values"].keys())
    assert partitions_values_keys[0] in r["paths"][0]
    assert partitions_values_keys[0] in r["paths"][1]

    assert r["paths"][2].endswith("bucket-00000.csv")
    assert r["paths"][3].endswith("bucket-00001.csv")
    assert partitions_values_keys[1] in r["paths"][2]
    assert partitions_values_keys[1] in r["paths"][3]

    bucket_df = wr.s3.read_csv(path=[r["paths"][0]], header=None, names=["c0", "c1"])
    assert len(bucket_df) == 1
    assert pandas_equals(pd.Series([bucketing_data[0]]), bucket_df["c0"])
    assert pandas_equals(pd.Series(["foo"]), bucket_df["c1"])

    bucket_df = wr.s3.read_csv(path=[r["paths"][1]], header=None, names=["c0", "c1"])
    assert len(bucket_df) == 1
    assert pandas_equals(pd.Series([bucketing_data[1]]), bucket_df["c0"])
    assert pandas_equals(pd.Series(["bar"]), bucket_df["c1"])

    bucket_df = wr.s3.read_csv(path=[r["paths"][2]], header=None, names=["c0", "c1"])
    assert len(bucket_df) == 1
    assert pandas_equals(pd.Series([bucketing_data[2]]), bucket_df["c0"])
    assert pandas_equals(pd.Series(["baz"]), bucket_df["c1"])

    bucket_df = wr.s3.read_csv(path=[r["paths"][3]], header=None, names=["c0", "c1"])
    assert len(bucket_df) == 1
    assert pandas_equals(pd.Series([bucketing_data[3]]), bucket_df["c0"])
    assert pandas_equals(pd.Series(["boo"]), bucket_df["c1"])

    loaded_dfs = [
        wr.s3.read_csv(path=path, header=None, names=["c0", "c1"]),
        wr.athena.read_sql_table(
            table=glue_table, database=glue_database, ctas_approach=False, workgroup=athena_workgroup
        ),
    ]

    for loaded_df in loaded_dfs:
        assert len(loaded_df) == 4
        assert all(x in bucketing_data for x in loaded_df["c0"].to_list())


def test_multiple_bucketing_columns_parquet_dataset(path, glue_database, glue_table):
    nb_of_buckets = 2
    df = pd.DataFrame({"c0": [0, 1, 2, 3], "c1": [4, 6, 5, 7], "c2": ["foo", "bar", "baz", "boo"]})
    r = wr.s3.to_parquet(
        df=df,
        path=path,
        database=glue_database,
        table=glue_table,
        dataset=True,
        mode="overwrite",
        bucketing_info=(["c0", "c1"], nb_of_buckets),
    )

    assert len(r["paths"]) == 2
    assert r["paths"][0].endswith("bucket-00000.snappy.parquet")
    assert r["paths"][1].endswith("bucket-00001.snappy.parquet")

    first_bucket_df = wr.s3.read_parquet(path=[r["paths"][0]], pyarrow_additional_kwargs={"ignore_metadata": True})
    assert len(first_bucket_df) == 2
    assert pandas_equals(pd.Series([0, 3], dtype=pd.Int64Dtype()), first_bucket_df["c0"])
    assert pandas_equals(pd.Series([4, 7], dtype=pd.Int64Dtype()), first_bucket_df["c1"])
    assert pandas_equals(pd.Series(["foo", "boo"], dtype=pd.StringDtype()), first_bucket_df["c2"])

    second_bucket_df = wr.s3.read_parquet(path=[r["paths"][1]], pyarrow_additional_kwargs={"ignore_metadata": True})
    assert len(second_bucket_df) == 2
    assert pandas_equals(pd.Series([1, 2], dtype=pd.Int64Dtype()), second_bucket_df["c0"])
    assert pandas_equals(pd.Series([6, 5], dtype=pd.Int64Dtype()), second_bucket_df["c1"])
    assert pandas_equals(pd.Series(["bar", "baz"], dtype=pd.StringDtype()), second_bucket_df["c2"])


@pytest.mark.skip_on_duckdb(reason="bucket pruning")
@pytest.mark.parametrize("dtype", ["int", "str", "bool"])
def test_bucketing_csv_saving(path, glue_database, glue_table, dtype, athena_workgroup):
    nb_of_rows = 1_000
    if dtype == "int":
        nb_of_buckets = 10
        saving_factor = 10
        data = np.arange(nb_of_rows)
        query_params = {"c0": 0}
    elif dtype == "str":
        nb_of_buckets = 10
        saving_factor = 9.9
        data = [string.ascii_letters[i % nb_of_buckets] for i in range(nb_of_rows)]
        query_params = {"c0": "a"}
    elif dtype == "bool":
        nb_of_buckets = 2
        saving_factor = 2.1
        data = [bool(i % nb_of_buckets) for i in range(nb_of_rows)]
        query_params = {"c0": True}
    else:
        raise ValueError(f"Invalid Argument for dtype: {dtype}")
    query = f"SELECT c0 FROM {glue_table} WHERE c0=:c0"
    df = pd.DataFrame({"c0": data})

    # Regular
    wr.s3.to_csv(
        df=df,
        path=path,
        database=glue_database,
        table=glue_table,
        dataset=True,
        mode="overwrite",
        index=False,
    )
    df2 = wr.athena.read_sql_query(
        query, database=glue_database, params=query_params, ctas_approach=False, workgroup=athena_workgroup
    )
    scanned_regular = df2.query_metadata["Statistics"]["DataScannedInBytes"]

    # Bucketed
    wr.s3.to_csv(
        df=df,
        path=path,
        database=glue_database,
        table=glue_table,
        dataset=True,
        mode="overwrite",
        bucketing_info=(["c0"], nb_of_buckets),
        index=False,
    )
    df3 = wr.athena.read_sql_query(
        query, database=glue_database, params=query_params, ctas_approach=False, workgroup=athena_workgroup
    )
    scanned_bucketed = df3.query_metadata["Statistics"]["DataScannedInBytes"]

    assert df2.equals(df3)
    assert scanned_regular >= scanned_bucketed * saving_factor


@pytest.mark.skip_on_duckdb(reason="bucket pruning")
def test_bucketing_combined_csv_saving(path, glue_database, glue_table, athena_workgroup):
    nb_of_rows = 1_000
    nb_of_buckets = 10
    df = pd.DataFrame(
        {
            "c0": np.arange(nb_of_rows),
            "c1": [string.ascii_letters[i % nb_of_buckets] for i in range(nb_of_rows)],
            "c2": [bool(i % 2) for i in range(nb_of_rows)],
        }
    )
    query = f"SELECT c0 FROM {glue_table} WHERE c0=0 AND c1='a' AND c2=TRUE"

    # Regular
    wr.s3.to_csv(
        df=df,
        path=path,
        database=glue_database,
        table=glue_table,
        dataset=True,
        mode="overwrite",
        index=False,
    )
    df2 = wr.athena.read_sql_query(query, database=glue_database, ctas_approach=False, workgroup=athena_workgroup)
    scanned_regular = df2.query_metadata["Statistics"]["DataScannedInBytes"]

    # Bucketed
    wr.s3.to_csv(
        df=df,
        path=path,
        database=glue_database,
        table=glue_table,
        dataset=True,
        mode="overwrite",
        bucketing_info=(["c0", "c1", "c2"], nb_of_buckets),
        index=False,
    )
    df3 = wr.athena.read_sql_query(query, database=glue_database, ctas_approach=False, workgroup=athena_workgroup)
    scanned_bucketed = df3.query_metadata["Statistics"]["DataScannedInBytes"]

    assert df2.equals(df3)
    assert scanned_regular >= scanned_bucketed * nb_of_buckets


def test_start_query_execution_wait(path, glue_database, glue_table, athena_workgroup):
    wr.s3.to_parquet(
        df=get_df(),
        path=path,
        index=True,
        use_threads=True,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
        partition_cols=["par0", "par1"],
    )

    sql = f"SELECT * FROM {glue_table}"
    query_id = wr.athena.start_query_execution(sql=sql, database=glue_database, wait=False, workgroup=athena_workgroup)

    query_execution_result = wr.athena.start_query_execution(
        sql=sql, database=glue_database, wait=True, workgroup=athena_workgroup
    )

    assert isinstance(query_id, str)
    assert isinstance(query_execution_result, dict)
    assert query_execution_result["Query"] == sql
    assert query_execution_result["StatementType"] == "DML"
    assert query_execution_result["QueryExecutionContext"]["Database"] == glue_database


def test_get_query_results(path, glue_table, glue_database, athena_workgroup):
    sql = (
        "SELECT CAST("
        "    ROW(1, ROW(2, ROW(3, '4'))) AS"
        "    ROW(field0 BIGINT, field1 ROW(field2 BIGINT, field3 ROW(field4 BIGINT, field5 VARCHAR)))"
        ") AS col0"
    )

    df_ctas: pd.DataFrame = wr.athena.read_sql_query(
        sql=sql, database=glue_database, ctas_approach=True, unload_approach=False, workgroup=athena_workgroup
    )
    query_id_ctas = df_ctas.query_metadata["QueryExecutionId"]
    df_get_query_results_ctas = wr.athena.get_query_results(query_execution_id=query_id_ctas)
    pandas_equals(df_get_query_results_ctas, df_ctas)

    df_unload: pd.DataFrame = wr.athena.read_sql_query(
        sql=sql,
        database=glue_database,
        ctas_approach=False,
        unload_approach=True,
        s3_output=path,
        workgroup=athena_workgroup,
    )
    query_id_unload = df_unload.query_metadata["QueryExecutionId"]
    df_get_query_results_df_unload = wr.athena.get_query_results(query_execution_id=query_id_unload)
    pandas_equals(df_get_query_results_df_unload, df_unload)

    wr.catalog.delete_table_if_exists(database=glue_database, table=glue_table)
    wr.s3.to_parquet(
        df=get_df(),
        path=path,
        index=True,
        use_threads=True,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
        partition_cols=["par0", "par1"],
    )

    reg_sql = f"SELECT * FROM {glue_table}"

    df_regular: pd.DataFrame = wr.athena.read_sql_query(
        sql=reg_sql, database=glue_database, ctas_approach=False, unload_approach=False, workgroup=athena_workgroup
    )
    query_id_regular = df_regular.query_metadata["QueryExecutionId"]
    df_get_query_results_df_regular = wr.athena.get_query_results(query_execution_id=query_id_regular)
    assert pandas_equals(df_get_query_results_df_regular, df_regular)


def test_athena_generate_create_query(path, glue_database, glue_table, athena_workgroup, athena_engine):
    wr.catalog.delete_table_if_exists(database=glue_database, table=glue_table)
    wr.catalog.create_parquet_table(database=glue_database, table=glue_table, path=path, columns_types={"c0": "int"})
    query: str = wr.athena.generate_create_query(database=glue_database, table=glue_table)
    create_query_no_partition: str = "\n".join(
        [
            f"CREATE EXTERNAL TABLE `{glue_table}`(",
            "  `c0` int)",
            "ROW FORMAT SERDE ",
            "  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' ",
            "STORED AS INPUTFORMAT ",
            "  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' ",
            "OUTPUTFORMAT ",
            "  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'",
            "LOCATION",
            f"  '{path}'",
            "TBLPROPERTIES (",
            "  'compressionType'='none', ",
            "  'classification'='parquet', ",
            "  'projection.enabled'='false', ",
            "  'typeOfData'='file')",
        ]
    )
    assert query == create_query_no_partition
    wr.catalog.delete_table_if_exists(database=glue_database, table=glue_table)
    wr.catalog.create_parquet_table(
        database=glue_database,
        table=glue_table,
        path=path,
        columns_types={"c0": "int"},
        partitions_types={"col2": "date"},
    )
    query: str = wr.athena.generate_create_query(database=glue_database, table=glue_table)
    create_query_partition: str = "\n".join(
        [
            f"CREATE EXTERNAL TABLE `{glue_table}`(",
            "  `c0` int)",
            "PARTITIONED BY ( ",
            "  `col2` date)",
            "ROW FORMAT SERDE ",
            "  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' ",
            "STORED AS INPUTFORMAT ",
            "  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' ",
            "OUTPUTFORMAT ",
            "  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'",
            "LOCATION",
            f"  '{path}'",
            "TBLPROPERTIES (",
            "  'compressionType'='none', ",
            "  'classification'='parquet', ",
            "  'projection.enabled'='false', ",
            "  'typeOfData'='file')",
        ]
    )

    assert query == create_query_partition

    wr.catalog.delete_table_if_exists(database=glue_database, table=glue_table)
    create_view: str = "\n".join(
        [
            f"""CREATE OR REPLACE VIEW "{glue_table}" AS """,
            (
                "SELECT CAST(ROW (1, ROW (2, ROW (3, '4'))) AS "
                "ROW(field0 bigint, field1 ROW(field2 bigint, field3 ROW(field4 bigint, field5 varchar)))) col0\n\n"
            ),
        ]
    )
    wr.athena.start_query_execution(sql=create_view, database=glue_database, wait=True, workgroup=athena_workgroup)
    query: str = wr.athena.generate_create_query(database=glue_database, table=glue_table)
    view_query_as_stored_by_engine = {
        "v3": create_view,
        "duckdb": (
            f"""CREATE OR REPLACE VIEW "{glue_table}" AS \n"""
            """SELECT CAST("row"(1, "row"(2, "row"(3, '4'))) AS STRUCT(field0 BIGINT, field1 STRUCT(field2 BIGINT, """
            """field3 STRUCT(field4 BIGINT, field5 VARCHAR)))) AS col0"""
        ),
    }[athena_engine]
    assert query == view_query_as_stored_by_engine


def test_get_query_execution(workgroup0: str, workgroup1: str):
    query_execution_ids = wr.athena.list_query_executions(
        workgroup=workgroup0, max_results=10
    ) + wr.athena.list_query_executions(workgroup=workgroup1, max_results=10)
    assert query_execution_ids
    query_execution_detail = wr.athena.get_query_execution(query_execution_id=query_execution_ids[0])
    query_executions_df = wr.athena.get_query_executions(query_execution_ids)
    assert isinstance(query_executions_df, PandasDataFrame)
    assert isinstance(query_execution_detail, dict)
    assert set(query_execution_ids).intersection(set(query_executions_df["QueryExecutionId"].values.tolist()))
    query_execution_ids1 = query_execution_ids + ["aaa", "bbb"]
    query_executions_df, unprocessed_query_executions_df = wr.athena.get_query_executions(
        query_execution_ids1, return_unprocessed=True
    )
    assert isinstance(unprocessed_query_executions_df, PandasDataFrame)
    assert set(query_execution_ids).intersection(set(query_executions_df["QueryExecutionId"].values.tolist()))
    assert {"aaa", "bbb"}.intersection(set(unprocessed_query_executions_df["QueryExecutionId"].values.tolist()))


@pytest.mark.parametrize("max_results", [55, 3])
def test_list_query_executions_max_results(workgroup0: str, max_results: int):
    for _ in range(max_results + 1):
        wr.athena.start_query_execution(sql="SELECT random(10)", workgroup=workgroup0, wait=False)

    query_execution_ids = wr.athena.list_query_executions(workgroup=workgroup0, max_results=max_results + 1)
    assert len(query_execution_ids) > max_results

    query_execution_ids_max_results = wr.athena.list_query_executions(workgroup=workgroup0, max_results=max_results)
    assert len(query_execution_ids_max_results) == max_results


@pytest.mark.skip_on_duckdb(reason="ctas_approach is ignored with managed query results")
@pytest.mark.parametrize("compression", [None, "snappy", "gzip"])
def test_read_sql_query_ctas_write_compression(path, glue_database, glue_table, compression, athena_workgroup):
    wr.s3.to_parquet(
        df=get_df(),
        path=path,
        index=True,
        use_threads=True,
        dataset=True,
        mode="overwrite",
        database=glue_database,
        table=glue_table,
        partition_cols=["par0", "par1"],
    )

    with patch(
        "awswrangler.athena._read._create_ctas_table", wraps=wr.athena._utils._create_ctas_table
    ) as mock_create_ctas_table:
        wr.athena.read_sql_query(
            sql=f"SELECT * FROM {glue_table}",
            database=glue_database,
            ctas_approach=True,
            ctas_parameters={
                "compression": compression,
            },
            workgroup=athena_workgroup,
        )

        mock_create_ctas_table.assert_called_once()

        if compression:
            assert mock_create_ctas_table.call_args[1]["write_compression"] == compression


def test_athena_date_recovery(path, glue_database, glue_table, athena_workgroup):
    df = pd.DataFrame(
        {
            # Valid datetime64 values
            "date1": [datetime.date(2020, 1, 3), datetime.date(2020, 1, 4), pd.NaT],
            # Object column because of None
            "date2": [datetime.date(2021, 1, 3), datetime.date(2021, 1, 4), None],
            # Object column because dates are out of bounds for pandas datetime types
            "date3": [datetime.date(3099, 1, 3), datetime.date(3099, 1, 4), datetime.date(4080, 1, 5)],
        }
    )
    df["date1"] = pd.to_datetime(df["date1"])
    wr.s3.to_parquet(
        df=df,
        path=path,
        dataset=True,
        database=glue_database,
        table=glue_table,
    )
    df2 = wr.athena.read_sql_query(
        sql=f"SELECT * FROM {glue_table}", database=glue_database, ctas_approach=False, workgroup=athena_workgroup
    )
    # Round-trip dtype/resolution may differ (e.g. datetime64[ns] vs [us]) depending on pandas version.
    assert_pandas_equals(df, df2, check_dtype=False, check_datetimelike_compat=True)


@pytest.mark.parametrize("ctas_approach", [False, True])
def test_read_sql_query_decimal_pyarrow_backend(glue_database, workgroup0, ctas_approach):
    df = wr.athena.read_sql_query(
        sql="SELECT CAST('123456789012345.67' AS DECIMAL(20,2)) AS amount, CAST(NULL AS DECIMAL(20,2)) AS missing",
        database=glue_database,
        ctas_approach=ctas_approach,
        workgroup=workgroup0,
        dtype_backend="pyarrow",
        keep_files=False,
    )
    assert df["amount"].dtype == ArrowDtype(pa.decimal128(20, 2))
    assert df["amount"].iloc[0] == Decimal("123456789012345.67")
    assert df["missing"].isna().iloc[0]
