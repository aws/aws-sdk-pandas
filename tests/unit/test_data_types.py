import datetime
import uuid

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from awswrangler import _data_types
from awswrangler._data_types import (
    athena2pandas,
    athena2pyarrow,
    cast_pandas_with_athena_types,
    pyarrow2athena,
    pyarrow2mysql,
)
from awswrangler.athena._write_iceberg import _validate_athena_ddl_type as validate_athena_ddl_type
from awswrangler.exceptions import InvalidArgumentValue, UnsupportedType


@pytest.mark.parametrize(
    "dtype,expected",
    [
        ("binary", pa.binary()),
        ("varbinary", pa.binary()),
        ("BINARY", pa.binary()),
        ("VARBINARY", pa.binary()),
    ],
)
def test_athena2pyarrow_binary_types(dtype, expected):
    assert athena2pyarrow(dtype) == expected


@pytest.mark.parametrize("dtype", ["i", "n", "ary", "bin"])
def test_athena2pyarrow_rejects_binary_substrings(dtype):
    with pytest.raises(UnsupportedType, match=f"Unsupported Athena type: {dtype}"):
        athena2pyarrow(dtype)


@pytest.mark.parametrize(
    "dtype,expected",
    [
        ("struct<roleType:string>", pa.struct([("roleType", pa.string())])),
        ("ARRAY<STRUCT<roleType:STRING>>", pa.list_(pa.struct([("roleType", pa.string())]))),
        ("map<string,struct<firstName:int>>", pa.map_(pa.string(), pa.struct([("firstName", pa.int32())]))),
    ],
)
def test_athena2pyarrow_preserves_nested_field_name_case(dtype, expected):
    assert athena2pyarrow(dtype) == expected


@pytest.mark.parametrize(
    "dtype,expected",
    [
        ("decimal(11,5)", pa.decimal128(11, 5)),
        ("DECIMAL(38, 9)", pa.decimal128(38, 9)),
        # The scale is optional in Athena and defaults to 0
        ("decimal(15)", pa.decimal128(15, 0)),
        ("array<decimal(15)>", pa.list_(pa.decimal128(15, 0))),
        (
            "struct<a:decimal(10),b:decimal(10,2)>",
            pa.struct([("a", pa.decimal128(10, 0)), ("b", pa.decimal128(10, 2))]),
        ),
    ],
)
def test_athena2pyarrow_decimal(dtype, expected):
    assert athena2pyarrow(dtype) == expected


@pytest.mark.parametrize("dtype", ["binary", "varbinary"])
def test_athena2pandas_binary_types(dtype):
    assert athena2pandas(dtype) == "bytes"


@pytest.mark.parametrize(
    "dtype,expected",
    [
        ("INTEGER", "Int32"),
        ("BIGINT", "Int64"),
        ("UTINYINT", "UInt8"),
        ("UBIGINT", "UInt64"),
        ("HUGEINT", "decimal"),
        ("VARCHAR", "string"),
        ("BOOLEAN", "boolean"),
        ("BLOB", "bytes"),
        ("UUID", "string"),
        ("TIMESTAMP WITH TIME ZONE", "datetime64"),
        ("TIMESTAMP_NS", "datetime64"),
        ("TIME WITH TIME ZONE", "string"),
        ("INTEGER[]", "object"),
        ("VARCHAR[3]", "object"),
        ("STRUCT(a INTEGER)", "object"),
        ("MAP(VARCHAR, INTEGER)", "object"),
        ("DECIMAL(10,2)", "decimal"),
        ("ENUM('a', 'b')", "string"),
    ],
)
def test_athena2pandas_duckdb_type_names(dtype: str, expected: str) -> None:
    assert athena2pandas(dtype) == expected


@pytest.mark.parametrize("dtype", [pa.binary(), pa.large_binary(), pa.binary(16)])
def test_pyarrow2athena_binary_types(dtype):
    assert pyarrow2athena(dtype) == "binary"


@pytest.mark.parametrize(
    "dtype,expected",
    [
        (pa.uint8(), "TINYINT UNSIGNED"),
        (pa.uint16(), "SMALLINT UNSIGNED"),
        (pa.uint32(), "INTEGER UNSIGNED"),
        (pa.uint64(), "BIGINT UNSIGNED"),
    ],
)
def test_pyarrow2mysql_unsigned_types(dtype, expected):
    assert pyarrow2mysql(dtype, string_type="TEXT") == expected


@pytest.mark.parametrize(
    "dtype,expected",
    [
        (pa.decimal128(38, 10), "decimal(38,10)"),
        (pa.decimal128(10, 2), "decimal(10,2)"),
    ],
)
def test_pyarrow2athena_decimal_within_athena_limit(dtype, expected):
    assert pyarrow2athena(dtype) == expected


@pytest.mark.parametrize("dtype", [pa.decimal256(39, 10), pa.decimal256(76, 10)])
def test_pyarrow2athena_rejects_decimal_above_athena_precision(dtype):
    # Athena and the Glue Data Catalog only support decimal precision up to 38. A
    # decimal(76,10) column type makes CreateTable fail, so it must not be emitted.
    with pytest.raises(UnsupportedType, match="precision above 38"):
        pyarrow2athena(dtype)


def test_pyarrow2athena_rejects_nested_decimal_above_athena_precision():
    with pytest.raises(UnsupportedType, match="precision above 38"):
        pyarrow2athena(pa.list_(pa.decimal256(40, 2)))


@pytest.mark.parametrize("series_dtype", [object, pd.StringDtype()])
def test_cast_pandas_date_vectorizes_iso_strings(monkeypatch, series_dtype):
    df = pd.DataFrame({"event_date": pd.Series(["2024-01-02", None, np.nan, pd.NaT, "2000-02-29"], dtype=series_dtype)})

    def fail_scalar_cast(value):
        raise AssertionError(f"unexpected scalar date cast for {value!r}")

    monkeypatch.setattr(_data_types, "_cast2date", fail_scalar_cast)

    result = cast_pandas_with_athena_types(df, {"event_date": "date"})

    assert result["event_date"].tolist() == [
        datetime.date(2024, 1, 2),
        None,
        None,
        None,
        datetime.date(2000, 2, 29),
    ]
    assert result["event_date"].dtype == object


@pytest.mark.skipif(str(pd.Series(["2024-01-02"]).dtype) != "str", reason="pandas does not infer str dtype")
def test_cast_pandas_date_vectorizes_pandas_3_string_dtype(monkeypatch):
    df = pd.DataFrame({"event_date": ["2024-01-02", None]})

    def fail_scalar_cast(value):
        raise AssertionError(f"unexpected scalar date cast for {value!r}")

    monkeypatch.setattr(_data_types, "_cast2date", fail_scalar_cast)

    result = cast_pandas_with_athena_types(df, {"event_date": "date"})

    assert result["event_date"].tolist() == [datetime.date(2024, 1, 2), None]


@pytest.mark.parametrize(
    "values",
    [
        [],
        [None, pd.NA],
    ],
)
def test_cast_pandas_date_preserves_empty_string_dtype(values):
    df = pd.DataFrame({"event_date": pd.Series(values, dtype="string")})
    expected = df["event_date"].apply(lambda value: _data_types._cast2date(value)).replace(to_replace={pd.NaT: None})

    result = cast_pandas_with_athena_types(df, {"event_date": "date"})

    pd.testing.assert_series_equal(result["event_date"], expected)


def test_cast_pandas_date_falls_back_for_mixed_values(monkeypatch):
    original_cast2date = _data_types._cast2date
    calls = []

    def spy_scalar_cast(value):
        calls.append(value)
        return original_cast2date(value)

    values = [
        "2024-01-02",
        "01/03/2024",
        "",
        datetime.date(2024, 1, 4),
        datetime.datetime(2024, 1, 5, 12, 30),
        pd.Timestamp("2024-01-06 12:30"),
        "2024-01-07T23:30:00-05:00",
        0,
        1.5,
        None,
        np.nan,
        pd.NaT,
        np.inf,
    ]
    df = pd.DataFrame({"event_date": pd.Series(values, dtype=object)})
    expected = df["event_date"].apply(lambda value: original_cast2date(value)).replace(to_replace={pd.NaT: None})
    monkeypatch.setattr(_data_types, "_cast2date", spy_scalar_cast)

    result = cast_pandas_with_athena_types(df, {"event_date": "date"})

    assert len(calls) == len(values)
    pd.testing.assert_series_equal(result["event_date"], expected)


def test_cast2date_preserves_date_subclasses():
    values = [
        datetime.date(2024, 1, 4),
        datetime.datetime(2024, 1, 5, 12, 30),
        pd.Timestamp("2024-01-06 12:30"),
    ]

    for value in values:
        assert _data_types._cast2date(value) is value


def test_cast_pandas_date_falls_back_for_mixed_format_string_dtype(monkeypatch):
    original_cast2date = _data_types._cast2date
    calls = []

    def spy_scalar_cast(value):
        calls.append(value)
        return original_cast2date(value)

    df = pd.DataFrame({"event_date": pd.Series(["2024-01-02", "01/03/2024"], dtype="string")})
    monkeypatch.setattr(_data_types, "_cast2date", spy_scalar_cast)

    result = cast_pandas_with_athena_types(df, {"event_date": "date"})

    assert len(calls) == 2
    assert result["event_date"].tolist() == [datetime.date(2024, 1, 2), datetime.date(2024, 1, 3)]


def test_cast_pandas_date_falls_back_for_native_numeric_dtype(monkeypatch):
    original_cast2date = _data_types._cast2date
    calls = []

    def spy_scalar_cast(value):
        calls.append(value)
        return original_cast2date(value)

    df = pd.DataFrame({"event_date": pd.Series([0.0, 1.5, np.nan, np.inf], dtype="float64")})
    monkeypatch.setattr(_data_types, "_cast2date", spy_scalar_cast)

    result = cast_pandas_with_athena_types(df, {"event_date": "date"})

    assert len(calls) == 4
    assert result["event_date"].tolist() == [
        datetime.date(1970, 1, 1),
        datetime.date(1970, 1, 1),
        None,
        None,
    ]


def test_cast_pandas_date_preserves_invalid_iso_exception(monkeypatch):
    original_cast2date = _data_types._cast2date
    calls = []

    def spy_scalar_cast(value):
        calls.append(value)
        return original_cast2date(value)

    df = pd.DataFrame({"event_date": pd.Series(["2024-02-30"], dtype="string")})
    monkeypatch.setattr(_data_types, "_cast2date", spy_scalar_cast)

    with pytest.raises(ValueError):
        cast_pandas_with_athena_types(df, {"event_date": "date"})

    assert calls == ["2024-02-30"]


@pytest.mark.parametrize(
    "type_str",
    [
        "INT",
        "DECIMAL(10,2)",
        "GEOMETRY(Point, 4326)",
        'text COLLATE "C"',
        '"MySchema"."MyType"',
        '"MySchema"."My,Type"',  # commas inside quoted identifiers are inert
        "ENUM('small','medium','large')",  # MySQL enum values require single quotes
        "SET('a','b','c')",
        "TIMESTAMP WITH TIME ZONE",
        "NUMBER(*,2)",  # Oracle star precision
        "[dbo].[MyType]",  # SQL Server bracket-quoted UDT
        "hierarchyid",
        "INT COMMENT 'it''s a col'",  # MySQL attribute with doubled-quote escaping
        "VARCHAR(256) ENCODE lzo",  # Redshift encoding attribute
        "DOUBLE(8,3) UNSIGNED",
        "int4range[]",
        "INTERVAL YEAR(4) TO MONTH",
    ],
)
def test_validate_database_type_accepts_legitimate_types(type_str):
    assert _data_types._validate_database_type("col", type_str) == type_str


@pytest.mark.parametrize(
    "type_str",
    [
        "INT); DROP TABLE users; --",
        "INT, evil INT REFERENCES other_table(id)",  # top-level comma: extra column defs
        "INT'",  # unbalanced single quote
        "INT DEFAULT '(', evil TEXT DEFAULT ')'",  # single-quote-hidden parens: comma is unquoted at depth 0
        'text COLLATE "C',  # unbalanced double quote
        "INT -- comment",
        "INT /* c */",
        "`INT`",
        "INT)",
        "(INT",
        "",
        "   ",
        None,
        5,
    ],
)
def test_validate_database_type_rejects_breakouts(type_str):
    with pytest.raises(InvalidArgumentValue):
        _data_types._validate_database_type("col", type_str)


def test_validate_varchar_length_integral_semantics():
    assert _data_types._validate_varchar_length("c", 256) == 256
    assert _data_types._validate_varchar_length("c", np.int64(256)) == 256  # pandas .str.len().max() idiom
    for bad in (True, "256); DROP TABLE t; --", 2.5, None):
        with pytest.raises(InvalidArgumentValue):
            _data_types._validate_varchar_length("c", bad)


def test_database_types_from_pandas_validates_dtype_overrides():
    df = pd.DataFrame({"c0": [1], "c1": ["x"]})
    with pytest.raises(InvalidArgumentValue):
        _data_types.database_types_from_pandas(
            df=df,
            index=False,
            dtype={"c0": "INT); DROP TABLE users; --"},
            varchar_lengths_default="VARCHAR(256)",
            varchar_lengths=None,
            converter_func=_data_types.pyarrow2postgresql,
        )


@pytest.mark.parametrize(
    "type_str",
    [
        "INT DEFAULT $$($$, evil text DEFAULT $$)$$",  # dollar-quoting depth manipulation (PG/Redshift)
        'INT DEFAULT "(", evil TEXT DEFAULT ")"',  # quote-hidden parens depth manipulation (MySQL)
        "VARCHAR($$)",
        "INT\x00",  # control characters surface as confusing driver errors downstream
        "INT\n, evil INT",
    ],
)
def test_validate_database_type_rejects_quoting_bypasses(type_str):
    with pytest.raises(InvalidArgumentValue):
        _data_types._validate_database_type("col", type_str)


def test_validate_varchar_length_max_and_positivity():
    assert _data_types._validate_varchar_length("c", "MAX") == "MAX"
    assert _data_types._validate_varchar_length("c", "max") == "max"
    for bad in (0, -1, np.int64(0)):
        with pytest.raises(InvalidArgumentValue):
            _data_types._validate_varchar_length("c", bad)


def test_database_types_from_pandas_validates_varchar_lengths_default():
    df = pd.DataFrame({"c1": ["x"]})
    with pytest.raises(InvalidArgumentValue):
        _data_types.database_types_from_pandas(
            df=df,
            index=False,
            dtype=None,
            varchar_lengths_default="VARCHAR(256)); DROP TABLE t; --",
            varchar_lengths=None,
            converter_func=_data_types.pyarrow2postgresql,
        )


@pytest.mark.parametrize(
    "type_str",
    [
        "int",
        "string",
        "decimal(38,2)",
        "array<struct<a:int,b_x:string>>",
        "map<string,int>",
        "struct<a:struct<b:decimal(10, 2)>>",
        "timestamp with time zone",
        "array<timestamp with time zone>",
        "double precision",
    ],
)
def test_validate_athena_ddl_type_accepts_grammar(type_str):
    assert validate_athena_ddl_type("col", type_str) == type_str


@pytest.mark.parametrize(
    "type_str",
    [
        "struct<a:int>) LOCATION 's3://evil'",  # report payload: quote + unbalanced paren
        "int) LOCATION (x",  # all-legal charset, unbalanced brackets
        "struct<a>b:int>",  # field name broke the angle grammar at build time
        "int; DROP TABLE t",
        "int -- comment",
        "`int`",
        'struct<a:int> TBLPROPERTIES ("k"="v")',
        "int\n",
        "",
        None,
        123,
    ],
)
def test_validate_athena_ddl_type_rejects_breakouts(type_str):
    with pytest.raises(InvalidArgumentValue):
        validate_athena_ddl_type("col", type_str)


def test_struct_field_name_breakout_is_caught_at_ddl_emission():
    # Data-derived field names flow through pyarrow2athena unvalidated (read paths must
    # accept arbitrary existing data); the DDL emitter is the enforcement point.
    malicious = pa.struct([pa.field("a>b:int,x", pa.int64())])
    built = pyarrow2athena(malicious)
    with pytest.raises(InvalidArgumentValue):
        validate_athena_ddl_type("col", built)


@pytest.mark.parametrize(
    "type_str",
    [
        "int, extra int",  # top-level comma: extra column definition
        "(<)>",  # interleaved brackets defeat independent counters
        "array<int)",
    ],
)
def test_validate_athena_ddl_type_rejects_structural_injection(type_str):
    with pytest.raises(InvalidArgumentValue):
        validate_athena_ddl_type("col", type_str)


def test_pyarrow_types_from_pandas_maps_uuid_objects_to_string() -> None:
    df = pd.DataFrame({"id": [uuid.uuid4(), uuid.uuid4()], "name": ["a", "b"]})
    types = _data_types.pyarrow_types_from_pandas(df=df, index=False)
    assert types["id"] == pa.string()
    assert (
        _data_types.database_types_from_pandas(
            df=df,
            index=False,
            dtype=None,
            varchar_lengths_default=255,
            varchar_lengths=None,
            converter_func=_data_types.pyarrow2mysql,
        )["id"]
        == "VARCHAR(255)"
    )
