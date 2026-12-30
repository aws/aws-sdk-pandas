from __future__ import annotations

import io
import uuid
import warnings
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Generator
from unittest.mock import MagicMock, patch

import botocore.exceptions
import pandas as pd
import pyarrow as pa
import pytest

import awswrangler as wr
from awswrangler import exceptions
from awswrangler.athena import _cache, _read, _result_stream, _utils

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


def _ipc_stream(batches: list[pa.RecordBatch], schema: pa.Schema) -> io.BytesIO:
    sink = io.BytesIO()
    with pa.ipc.new_stream(sink, schema) as writer:
        for batch in batches:
            writer.write_batch(batch)
    sink.seek(0)
    return sink


class _FakeAthenaClient:
    def __init__(self, body: io.BytesIO, content_type: str = "application/vnd.apache.arrow.stream") -> None:
        self.body = body
        self.content_type = content_type
        self.calls: list[str] = []

    def get_query_result_stream(self, QueryExecutionId: str) -> dict[str, Any]:
        self.calls.append(QueryExecutionId)
        return {"Body": self.body, "ContentType": self.content_type}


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
    assert _utils._is_duckdb_engine(engine_version) is expected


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


def test_build_duckdb_ctas_sql() -> None:
    sql = _utils._build_duckdb_ctas_sql(
        sql="SELECT 1 AS i, 'a' AS s",
        fully_qualified_name='"db"."t"',
        location="s3://bucket/path/t/",
        storage_format="parquet",
        write_compression="zstd",
        partitioning_info=["s"],
        bucketing_info=None,
        field_delimiter=None,
        schema_only=True,
    )
    assert sql == (
        'CREATE TABLE "db"."t"\n'
        'PARTITIONED BY ("s")\n'
        "WITH (\n"
        "    type = 'HIVE',\n"
        "    location = 's3://bucket/path/t/',\n"
        "    format = 'PARQUET',\n"
        "    write_compression = 'ZSTD'\n"
        ")\n"
        "AS SELECT 1 AS i, 'a' AS s\n"
        "WITH NO DATA"
    )


def test_build_duckdb_ctas_sql_rejects_bucketing() -> None:
    with pytest.raises(exceptions.InvalidArgumentCombination):
        _utils._build_duckdb_ctas_sql(
            sql="SELECT 1 AS i",
            fully_qualified_name='"db"."t"',
            location="s3://bucket/t/",
            storage_format=None,
            write_compression=None,
            partitioning_info=None,
            bucketing_info=(["i"], 2),
            field_delimiter=None,
            schema_only=False,
        )


@pytest.mark.parametrize(
    "kwargs,expected",
    [
        ({}, "COPY (SELECT 1) TO 's3://b/p/' (FORMAT parquet, PER_THREAD_OUTPUT true)"),
        (
            {"compression": "ZSTD", "partitioned_by": ["a", 'we"ird']},
            'COPY (SELECT 1) TO \'s3://b/p/\' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY ("a", "we""ird"))',
        ),
        (
            {"file_format": "CSV", "field_delimiter": "'"},
            "COPY (SELECT 1) TO 's3://b/p/' (FORMAT csv, DELIMITER '''', PER_THREAD_OUTPUT true)",
        ),
    ],
)
def test_build_duckdb_copy_sql(kwargs: dict[str, Any], expected: str) -> None:
    args: dict[str, Any] = {
        "sql": "SELECT 1",
        "path": "s3://b/p/",
        "file_format": "PARQUET",
        "compression": None,
        "field_delimiter": None,
        "partitioned_by": None,
    }
    args.update(kwargs)
    assert _read._build_duckdb_copy_sql(**args) == expected


def _duckdb_extension_batch() -> pa.RecordBatch:
    bools = pa.ExtensionArray.from_storage(pa.bool8(), pa.array([1, 0, None], pa.int8()))
    uuids = pa.ExtensionArray.from_storage(
        pa.uuid(), pa.array([uuid.UUID(int=1).bytes, None, uuid.UUID(int=2).bytes], pa.binary(16))
    )
    hugeints = pa.ExtensionArray.from_storage(
        pa.opaque(pa.binary(16), "hugeint", "DuckDB"),
        pa.array([(-5).to_bytes(16, "little", signed=True), None, (2**100).to_bytes(16, "little")], pa.binary(16)),
    )
    nested_bools = pa.ListArray.from_arrays(
        pa.array([0, 2, 2, 3], pa.int32()),
        pa.ExtensionArray.from_storage(pa.bool8(), pa.array([1, 0, 1], pa.int8())),
        mask=pa.array([False, True, False]),
    )
    struct = pa.StructArray.from_arrays([bools], names=["x"])
    fixed_size_bools = pa.FixedSizeListArray.from_arrays(
        pa.ExtensionArray.from_storage(pa.bool8(), pa.array([1, 0, 0, 0, 0, 1], pa.int8())),
        2,
        mask=pa.array([False, True, False]),
    )
    map_offsets = pa.array([0, 1, 1, 2], pa.int32())
    map_mask = pa.array([False, True, False])
    two_uuids = pa.ExtensionArray.from_storage(
        pa.uuid(), pa.array([uuid.UUID(int=1).bytes, uuid.UUID(int=2).bytes], pa.binary(16))
    )
    uuid_map = pa.MapArray.from_arrays(map_offsets, pa.array(["a", "b"]), two_uuids, mask=map_mask)
    uuid_list_map = pa.MapArray.from_arrays(
        map_offsets,
        pa.array(["a", "b"]),
        pa.ListArray.from_arrays(pa.array([0, 1, 2], pa.int32()), two_uuids),
        mask=map_mask,
    )
    return pa.RecordBatch.from_arrays(
        [bools, uuids, hugeints, nested_bools, struct, fixed_size_bools, uuid_map, uuid_list_map, pa.array([1, 2, 3])],
        names=["b", "u", "h", "lb", "st", "fb", "um", "ulm", "i"],
    )


@pytest.mark.skipif(not hasattr(pa, "bool8"), reason="requires pyarrow with canonical extension types")
@pytest.mark.parametrize("offset", [0, 1])
def test_normalize_batch_converts_duckdb_extension_types(offset: int) -> None:
    batch = _duckdb_extension_batch().slice(offset)
    out = _result_stream._normalize_batch(batch)
    expected = {
        "b": [True, False, None],
        "u": [str(uuid.UUID(int=1)), None, str(uuid.UUID(int=2))],
        "h": [Decimal(-5), None, Decimal(2**100)],
        "lb": [[True, False], None, [True]],
        "st": [{"x": True}, {"x": False}, {"x": None}],
        "fb": [[True, False], None, [False, True]],
        "um": [[("a", str(uuid.UUID(int=1)))], None, [("b", str(uuid.UUID(int=2)))]],
        "ulm": [[("a", [str(uuid.UUID(int=1))])], None, [("b", [str(uuid.UUID(int=2))])]],
        "i": [1, 2, 3],
    }
    assert out.to_pydict() == {k: v[offset:] for k, v in expected.items()}
    assert out.schema == _result_stream._normalize_schema(batch.schema)
    out.validate(full=True)


def _numbers_stream(num_rows: int, batch_rows: int = 2048) -> tuple[io.BytesIO, pa.Schema]:
    schema = pa.schema([("i", pa.int64()), ("s", pa.string())])
    batches = [
        pa.RecordBatch.from_pydict(
            {
                "i": list(range(start, min(start + batch_rows, num_rows))),
                "s": ["x"] * (min(batch_rows, num_rows - start)),
            },
            schema=schema,
        )
        for start in range(0, num_rows, batch_rows)
    ]
    return _ipc_stream(batches, schema), schema


def _fetch(client: _FakeAthenaClient, **kwargs: Any) -> Any:
    payload = _payload(_DUCKDB, managed=True)
    with patch("awswrangler._utils.client", return_value=client):
        result = _result_stream._fetch_stream_result(
            query_metadata=_metadata(payload), use_threads=False, boto3_session=None, **kwargs
        )
        if not isinstance(result, pd.DataFrame):
            result = list(result)
    return result


def test_fetch_stream_result_dataframe() -> None:
    body, _ = _numbers_stream(5000)
    df = _fetch(_FakeAthenaClient(body), chunksize=None)
    assert len(df) == 5000
    assert df["i"].dtype == pd.Int64Dtype()
    assert df.query_metadata["QueryExecutionId"] == "query-id"


def test_fetch_stream_result_chunksize_int() -> None:
    body, _ = _numbers_stream(5000)
    dfs = _fetch(_FakeAthenaClient(body), chunksize=1500)
    assert [len(df) for df in dfs] == [1500, 1500, 1500, 500]
    assert pd.concat(dfs)["i"].tolist() == list(range(5000))


def test_fetch_stream_result_chunksize_true_yields_parquet_sized_chunks() -> None:
    body, _ = _numbers_stream(70_000)
    dfs = _fetch(_FakeAthenaClient(body), chunksize=True)
    assert [len(df) for df in dfs] == [65_536, 4_464]


def test_fetch_stream_result_empty_is_typed() -> None:
    body, _ = _numbers_stream(0)
    df = _fetch(_FakeAthenaClient(body), chunksize=None)
    assert list(df.columns) == ["i", "s"]
    assert df["i"].dtype == pd.Int64Dtype()
    dfs = _fetch(_FakeAthenaClient(_numbers_stream(0)[0]), chunksize=10)
    assert len(dfs) == 1
    assert dfs[0].empty


def test_fetch_stream_result_categories() -> None:
    body, _ = _numbers_stream(5000)
    df = _fetch(_FakeAthenaClient(body), chunksize=None, categories=["s", "i"])
    assert isinstance(df["s"].dtype, pd.CategoricalDtype)
    assert df["s"].cat.categories.tolist() == ["x"]
    assert isinstance(df["i"].dtype, pd.CategoricalDtype)
    assert df["i"].tolist() == list(range(5000))


def test_fetch_stream_result_categories_and_pyarrow_backend() -> None:
    body, _ = _numbers_stream(10)
    df = _fetch(_FakeAthenaClient(body), chunksize=None, categories=["s"], dtype_backend="pyarrow")
    assert df["s"].dtype == pd.ArrowDtype(pa.dictionary(pa.int32(), pa.string()))
    assert df["i"].dtype == pd.ArrowDtype(pa.int64())


def test_fetch_stream_result_rejects_other_content_types() -> None:
    body, _ = _numbers_stream(1)
    with pytest.raises(exceptions.UnsupportedType):
        _fetch(_FakeAthenaClient(body, content_type="text/csv"), chunksize=None)
    assert body.closed


def test_fetch_stream_result_closes_body_after_reading() -> None:
    body, _ = _numbers_stream(10)
    _fetch(_FakeAthenaClient(body), chunksize=None)
    assert body.closed


def test_fetch_stream_result_closes_body_when_iteration_is_abandoned() -> None:
    body, _ = _numbers_stream(5000)
    with patch("awswrangler._utils.client", return_value=_FakeAthenaClient(body)):
        dfs = _result_stream._fetch_stream_result(
            query_metadata=_metadata(_payload(_DUCKDB, managed=True)),
            chunksize=1000,
            use_threads=False,
            boto3_session=None,
        )
        assert isinstance(dfs, Generator)
        next(dfs)
        assert not body.closed
        dfs.close()
    assert body.closed


def test_fetch_select_result_uses_stream_for_duckdb_managed_results() -> None:
    client = _FakeAthenaClient(_numbers_stream(3)[0])
    with patch("awswrangler._utils.client", return_value=client):
        df = _read._fetch_select_result(
            query_metadata=_metadata(_payload(_DUCKDB, managed=True)),
            keep_files=True,
            chunksize=None,
            use_threads=False,
            boto3_session=None,
            s3_additional_kwargs=None,
        )
    assert client.calls == ["query-id"]
    assert len(df) == 3


def test_fetch_select_result_falls_back_without_stream_api() -> None:
    client = MagicMock(spec=["get_paginator"])
    with patch("awswrangler._utils.client", return_value=client), patch.object(
        _read, "_fetch_api_result", return_value=pd.DataFrame()
    ) as fetch_api, pytest.warns(UserWarning, match="GetQueryResultStream"):
        _read._fetch_select_result(
            query_metadata=_metadata(_payload(_DUCKDB, managed=True)),
            keep_files=True,
            chunksize=None,
            use_threads=False,
            boto3_session=None,
            s3_additional_kwargs=None,
        )
    fetch_api.assert_called_once()


@pytest.mark.parametrize("engine", [_DUCKDB, _V3])
def test_fetch_select_result_reads_csv_for_s3_results(engine: dict[str, str]) -> None:
    with patch.object(_read, "_fetch_csv_result", return_value=pd.DataFrame()) as fetch_csv:
        _read._fetch_select_result(
            query_metadata=_metadata(_payload(engine, managed=False)),
            keep_files=True,
            chunksize=True,
            use_threads=False,
            boto3_session=None,
            s3_additional_kwargs=None,
        )
    assert fetch_csv.call_args.kwargs["chunksize"] > 1  # chunksize=True means a single chunk for CSV


def test_get_query_metadata_skips_column_types_for_stream() -> None:
    client = _FakeAthenaClient(io.BytesIO())
    with patch("awswrangler._utils.client", return_value=client), patch.object(
        _utils, "get_query_columns_types"
    ) as get_types:
        meta = _utils._get_query_metadata(
            query_execution_id="query-id", query_execution_payload=_payload(_DUCKDB, managed=True)
        )
    get_types.assert_not_called()
    assert meta.dtype == {}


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


def test_unload_approach_reads_parquet_in_batches_with_chunksize_true() -> None:
    with patch.object(_read, "_resolve_query_without_cache_unload", return_value=iter([])) as unload:
        _resolve(
            wg_config=_wg_config(duckdb=False, managed=False), ctas_approach=False, unload_approach=True, chunksize=True
        )
    assert unload.call_args.kwargs["chunksize"] is True


@pytest.mark.parametrize("ctas_approach,unload_approach", [(True, False), (False, True), (False, False)])
def test_duckdb_managed_results_always_use_regular_path(ctas_approach: bool, unload_approach: bool) -> None:
    with patch.object(
        _read, "_resolve_query_without_cache_regular", return_value=pd.DataFrame()
    ) as regular, patch.object(_read, "_resolve_query_without_cache_ctas") as ctas, patch.object(
        _read, "_resolve_query_without_cache_unload"
    ) as unload, warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        _resolve(
            wg_config=_wg_config(duckdb=True, managed=True),
            ctas_approach=ctas_approach,
            unload_approach=unload_approach,
        )
    regular.assert_called_once()
    ctas.assert_not_called()
    unload.assert_not_called()
    assert any("unload_approach" in str(w.message) for w in caught) is unload_approach


def test_duckdb_s3_results_keep_ctas_approach() -> None:
    with patch.object(_read, "_resolve_query_without_cache_ctas", return_value=pd.DataFrame()) as ctas, patch.object(
        _read.catalog, "delete_table_if_exists"
    ):
        _resolve(wg_config=_wg_config(duckdb=True, managed=False), ctas_approach=True)
    ctas.assert_called_once()


def test_fetch_parquet_result_uses_data_paths() -> None:
    meta = _metadata(_payload(_DUCKDB, managed=False))._replace(data_paths=["s3://bucket/t/file.parquet"])
    with patch.object(_read.s3, "read_parquet", return_value=pd.DataFrame({"i": [1]})) as read_parquet, patch.object(
        _read, "_get_data_manifest"
    ) as data_manifest:
        df = _read._fetch_parquet_result(
            query_metadata=meta,
            keep_files=True,
            categories=None,
            chunksize=None,
            use_threads=False,
            boto3_session=None,
            s3_additional_kwargs=None,
        )
    data_manifest.assert_not_called()
    assert read_parquet.call_args.kwargs["path"] == ["s3://bucket/t/file.parquet"]
    assert df["i"].tolist() == [1]


def test_get_query_results_rejects_duckdb_copy() -> None:
    payload = _payload(_DUCKDB, managed=False, SubstatementType="COPY_TO", Query="COPY (SELECT 1) TO 's3://b/p/'")
    client = MagicMock()
    client.get_query_execution.return_value = {"QueryExecution": payload}
    with patch("awswrangler._utils.client", return_value=client), patch.object(
        _read, "_get_query_metadata", return_value=_metadata(payload)
    ), pytest.raises(exceptions.UndetectedType):
        wr.athena.get_query_results(query_execution_id="query-id")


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
        _payload(_V3, managed=False, StatementType="DDL", Query="CREATE TABLE t AS SELECT 1"),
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


def test_show_create_table_is_rejected_on_duckdb() -> None:
    with patch.object(
        _utils, "_get_workgroup_config", return_value=_wg_config(duckdb=True, managed=True)
    ), pytest.raises(exceptions.InvalidArgumentValue, match="generate_create_query"):
        wr.athena.show_create_table(table="t", database="db", workgroup="wg")


@pytest.mark.parametrize(
    "database,data_source,expected_sql",
    [
        ("db", None, """CALL glue_repair_table('"AwsDataCatalog"."db"."t''1"')"""),
        ("`db`", "cat", """CALL glue_repair_table('"cat"."db"."t''1"')"""),
        (None, None, """CALL glue_repair_table('"AwsDataCatalog"."default"."t''1"')"""),
    ],
)
def test_repair_table_on_duckdb_calls_glue_repair_table(
    database: str | None, data_source: str | None, expected_sql: str
) -> None:
    with patch.object(
        _utils, "_get_workgroup_config", return_value=_wg_config(duckdb=True, managed=True)
    ), patch.object(_utils, "_start_query_execution", return_value="qid") as start, patch.object(
        _utils._executions, "wait_query", return_value={"Status": {"State": "SUCCEEDED"}}
    ):
        state = wr.athena.repair_table(table="t'1", database=database, data_source=data_source, workgroup="wg")

    assert state == "SUCCEEDED"
    assert start.call_args.kwargs["sql"] == expected_sql


def test_generate_create_query_for_duckdb_view() -> None:
    glue = MagicMock()
    glue.get_table.return_value = {
        "Table": {
            "TableType": "VIRTUAL_VIEW",
            "ViewOriginalText": "SELECT c0 FROM db.t ",
            "Parameters": {"duckdb_view": "true", "duckdb_view_version": "1"},
        }
    }
    with patch("awswrangler._utils.client", return_value=glue):
        query = wr.athena.generate_create_query(table="v", database="db")
    assert query == 'CREATE OR REPLACE VIEW "v" AS \nSELECT c0 FROM db.t'


def test_describe_duckdb_table_uses_describe_columns_and_current_catalog_columns() -> None:
    glue_table = {
        "Table": {
            "StorageDescriptor": {
                "Columns": [
                    {"Name": "a", "Type": "int", "Comment": "old a", "Parameters": {"iceberg.field.current": "false"}},
                    {
                        "Name": "a",
                        "Type": "bigint",
                        "Comment": "new a",
                        "Parameters": {"iceberg.field.current": "true"},
                    },
                    {"Name": "b", "Type": "string"},
                ]
            },
            "PartitionKeys": [{"Name": "p", "Type": "string", "Comment": "partition"}],
        }
    }
    glue = MagicMock()
    glue.get_table.return_value = glue_table
    describe_rows = [["a", "BIGINT", "YES"], ["b", "VARCHAR", "YES"], ["c", "DATE", "YES"], ["p", "VARCHAR", "YES"]]
    with patch.object(_utils._utils, "client", return_value=glue), patch.object(
        _utils, "_start_query_execution", return_value="query-id"
    ), patch.object(_utils._executions, "wait_query"), patch.object(
        _utils, "_get_query_result_rows", return_value=describe_rows
    ):
        df = _utils._describe_duckdb_table(
            wg_config=_wg_config(duckdb=True, managed=True),
            table="t",
            database="db",
            workgroup="wg",
            s3_output=None,
            encryption=None,
            kms_key=None,
            athena_query_wait_polling_delay=0.1,
            boto3_session=None,
        )
    assert df.to_dict("list") == {
        "Column Name": ["a", "b", "c", "p"],
        "Type": ["BIGINT", "VARCHAR", "DATE", "VARCHAR"],
        "Partition": [False, False, False, True],
        "Comment": ["new a", "", "", "partition"],
    }


@pytest.mark.parametrize("database", ["db", "`db`"])
def test_describe_table_on_duckdb_accepts_backtick_quoted_databases(database: str) -> None:
    with patch.object(
        _utils, "_get_workgroup_config", return_value=_wg_config(duckdb=True, managed=True)
    ), patch.object(_utils, "_describe_duckdb_table", return_value=pd.DataFrame()) as describe:
        _utils.describe_table(table="t", database=database, workgroup="wg")
    assert describe.call_args.kwargs["database"] == "db"


@pytest.mark.parametrize("table_type", ["ICEBERG", "iceberg"])
def test_generate_create_query_rejects_iceberg_tables(table_type: str) -> None:
    glue_client = MagicMock()
    glue_client.get_table.return_value = {
        "Table": {
            "TableType": "EXTERNAL_TABLE",
            "StorageDescriptor": {"Columns": [{"Name": "c0", "Type": "bigint"}], "Location": "s3://bucket/t"},
            "Parameters": {"table_type": table_type},
        }
    }
    with patch.object(_utils._utils, "client", return_value=glue_client):
        with pytest.raises(wr.exceptions.InvalidArgumentValue, match="Iceberg"):
            wr.athena.generate_create_query(table="t", database="db")


def test_read_sql_query_with_zero_max_local_cache_entries() -> None:
    manager = _cache._cache_manager
    orig_cache = manager._cache.copy()
    orig_pqueue = manager._pqueue.copy()
    orig_max_size = manager.max_cache_size
    try:
        manager._cache.clear()
        manager._pqueue.clear()
        manager.max_cache_size = 100

        payload = _payload(_V3, managed=False, QueryExecutionId="qid-zero")
        client = MagicMock()
        client.get_work_group.return_value = {
            "WorkGroup": {
                "Configuration": {
                    "EnforceWorkGroupConfiguration": False,
                    "ResultConfiguration": {"OutputLocation": "s3://bucket/out/"},
                }
            }
        }
        client.get_paginator.return_value.paginate.return_value = [{"QueryExecutionIds": []}]
        client.start_query_execution.return_value = {"QueryExecutionId": "qid-zero"}
        client.get_query_execution.return_value = {"QueryExecution": payload}

        with patch("awswrangler._utils.client", return_value=client), patch.object(
            _utils, "get_query_columns_types", return_value={"a": "bigint"}
        ), patch.object(_read, "_fetch_csv_result", return_value=pd.DataFrame({"a": [1]})) as fetch_csv:
            df = wr.athena.read_sql_query(
                "SELECT 1 AS a",
                database="db",
                workgroup="wg",
                ctas_approach=False,
                athena_cache_settings={"max_cache_seconds": 60, "max_local_cache_entries": 0},
            )

        fetch_csv.assert_called_once()
        assert df.to_dict("list") == {"a": [1]}
        assert len(manager._cache) == 0
        assert len(manager._pqueue) == 0
    finally:
        manager._cache = orig_cache
        manager._pqueue = orig_pqueue
        manager.max_cache_size = orig_max_size


def test_local_metadata_cache_manager_evicts_oversized_batch_and_deduplicates() -> None:
    manager = _cache._LocalMetadataCacheManager()
    manager.max_cache_size = 3
    items = [
        {
            "QueryExecutionId": f"q{i}",
            "Status": {"State": "SUCCEEDED", "SubmissionDateTime": datetime(2026, 1, 1, 0, 0, i, tzinfo=timezone.utc)},
        }
        for i in range(5)
    ]

    manager.update_cache(items)  # type: ignore[arg-type]
    assert set(manager._cache) == {"q2", "q3", "q4"}
    assert len(manager._pqueue) == 3

    # Duplicate QueryExecutionId must not grow or desynchronize _pqueue
    manager.update_cache([items[3], items[4]])  # type: ignore[arg-type]
    assert set(manager._cache) == {"q2", "q3", "q4"}
    assert len(manager._pqueue) == 3

    # Disabling the cache via max_cache_size=0 clears entries immediately and update_cache stays safe
    manager.max_cache_size = 0
    assert manager._cache == {}
    assert manager._pqueue == []
    manager.update_cache([items[4]])  # type: ignore[arg-type]
    assert manager._cache == {}
    assert manager._pqueue == []


def test_local_metadata_cache_manager_trims_when_max_cache_size_shrinks() -> None:
    manager = _cache._LocalMetadataCacheManager()
    manager.max_cache_size = 3
    items = [
        {
            "QueryExecutionId": f"q{i}",
            "Status": {"State": "SUCCEEDED", "SubmissionDateTime": datetime(2026, 1, 1, 0, 0, i, tzinfo=timezone.utc)},
        }
        for i in range(3)
    ]
    manager.update_cache(items)  # type: ignore[arg-type]
    assert set(manager._cache) == {"q0", "q1", "q2"}
    assert len(manager._pqueue) == 3

    manager.max_cache_size = 2
    assert set(manager._cache) == {"q1", "q2"}
    assert len(manager._pqueue) == 2

    manager.max_cache_size = 1
    assert set(manager._cache) == {"q2"}
    assert len(manager._pqueue) == 1

    manager.max_cache_size = 0
    assert manager._cache == {}
    assert manager._pqueue == []


def test_read_sql_query_with_warm_cache_and_zero_max_local_cache_entries() -> None:
    manager = _cache._cache_manager
    orig_cache = manager._cache.copy()
    orig_pqueue = manager._pqueue.copy()
    orig_max_size = manager.max_cache_size
    try:
        manager._cache.clear()
        manager._pqueue.clear()
        manager.max_cache_size = 100

        now = datetime.now(timezone.utc)
        warm_payload = _payload(
            _V3,
            managed=False,
            QueryExecutionId="qid-warm",
            Query="SELECT 1 AS a",
            Status={"State": "SUCCEEDED", "SubmissionDateTime": now, "CompletionDateTime": now},
        )
        miss_payload = _payload(_V3, managed=False, QueryExecutionId="qid-fresh", Query="SELECT 1 AS a")

        client = MagicMock()
        client.get_work_group.return_value = {
            "WorkGroup": {
                "Configuration": {
                    "EnforceWorkGroupConfiguration": False,
                    "ResultConfiguration": {"OutputLocation": "s3://bucket/out/"},
                }
            }
        }
        client.get_paginator.return_value.paginate.side_effect = [
            [{"QueryExecutionIds": ["qid-warm"]}],
            [{"QueryExecutionIds": []}],
        ]
        client.batch_get_query_execution.return_value = {"QueryExecutions": [warm_payload]}
        client.start_query_execution.return_value = {"QueryExecutionId": "qid-fresh"}
        client.get_query_execution.return_value = {"QueryExecution": miss_payload}

        with patch("awswrangler._utils.client", return_value=client), patch.object(
            _read, "_resolve_query_with_cache", return_value=pd.DataFrame({"a": [1]})
        ) as resolve_with_cache, patch.object(
            _utils, "get_query_columns_types", return_value={"a": "bigint"}
        ), patch.object(_read, "_fetch_csv_result", return_value=pd.DataFrame({"a": [2]})) as fetch_csv:
            cached_df = wr.athena.read_sql_query(
                "SELECT 1 AS a",
                database="db",
                workgroup="wg",
                ctas_approach=False,
                athena_cache_settings={"max_cache_seconds": 60, "max_local_cache_entries": 10},
            )
            assert cached_df.to_dict("list") == {"a": [1]}
            assert "qid-warm" in manager._cache
            resolve_with_cache.assert_called_once()
            client.start_query_execution.assert_not_called()

            fresh_df = wr.athena.read_sql_query(
                "SELECT 1 AS a",
                database="db",
                workgroup="wg",
                ctas_approach=False,
                athena_cache_settings={"max_cache_seconds": 60, "max_local_cache_entries": 0},
            )

        assert fresh_df.to_dict("list") == {"a": [2]}
        resolve_with_cache.assert_called_once()
        client.start_query_execution.assert_called_once()
        fetch_csv.assert_called_once()
        assert manager._cache == {}
        assert manager._pqueue == []
    finally:
        manager._cache = orig_cache
        manager._pqueue = orig_pqueue
        manager.max_cache_size = orig_max_size
