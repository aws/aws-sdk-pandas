from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from unittest.mock import patch

import pytest

from awswrangler.athena import _cache

_CTAS_TEMPLATE = (
    'CREATE TABLE "db"."temp_table"\nWITH(\n    external_location = \'s3://bucket/temp_table/\',\n'
    "    write_compression = 'SNAPPY',\n    format = 'PARQUET')\nAS {}"
)


def _query_info(query: str, statement_type: str) -> dict[str, Any]:
    return {
        "QueryExecutionId": "previous-query-id",
        "Query": query,
        "StatementType": statement_type,
        "Status": {"State": "SUCCEEDED", "CompletionDateTime": datetime.now(timezone.utc)},
    }


def _check(sql: str, previous: dict[str, Any]) -> _cache._CacheInfo:
    with patch.object(_cache, "_get_last_query_infos", return_value=[previous]):
        return _cache._check_for_cached_results(
            sql=sql,
            boto3_session=None,
            workgroup=None,
            athena_cache_settings={"max_cache_seconds": 900},
        )


@pytest.mark.parametrize(
    "previous_sql,sql",
    [
        ("SELECT * FROM t WHERE name = 'Bob'", "SELECT * FROM t WHERE name = 'bob'"),
        ("SELECT * FROM t WHERE city = 'New York'", "SELECT * FROM t WHERE city = 'NewYork'"),
        ("SELECT * FROM t WHERE code = 'a''B'", "SELECT * FROM t WHERE code = 'a''b'"),
        ("SELECT a AS x FROM t", "SELECT a AS X FROM t"),
        ("SELECT a b FROM t", "SELECT ab FROM t"),
        ("SELECT a -- b\n, c FROM t", "SELECT a -- b, c\nFROM t"),
        ("SELECT * FROM t", "select * from t"),
        ("SELECT * FROM t", "SELECT *\nFROM t"),
        ("(SELECT * FROM t)", "SELECT * FROM t"),
    ],
)
@pytest.mark.parametrize("statement_type", ["DML", "DDL"])
def test_cache_misses_when_query_is_not_an_exact_match(previous_sql: str, sql: str, statement_type: str) -> None:
    previous_query = _CTAS_TEMPLATE.format(previous_sql) if statement_type == "DDL" else previous_sql
    cache_info = _check(sql, _query_info(previous_query, statement_type))
    assert cache_info.has_valid_cache is False


@pytest.mark.parametrize(
    "previous_sql,sql",
    [
        ("SELECT * FROM t WHERE name = 'Bob'", "SELECT * FROM t WHERE name = 'Bob'"),
        ("SELECT * FROM t", "SELECT * FROM t;"),
        ("SELECT * FROM t;", "SELECT * FROM t"),
        ("SELECT * FROM t", "\n  SELECT * FROM t ;\n"),
        ("\nSELECT *\n  FROM t\n", "SELECT *\n  FROM t"),
        ("WITH x AS (SELECT 1 AS a) SELECT * FROM x", "WITH x AS (SELECT 1 AS a) SELECT * FROM x"),
        ("(SELECT 1) UNION (SELECT 2)", "(SELECT 1) UNION (SELECT 2)"),
    ],
)
@pytest.mark.parametrize("statement_type", ["DML", "DDL"])
def test_cache_hits_on_exact_match_ignoring_outer_whitespace_and_semicolon(
    previous_sql: str, sql: str, statement_type: str
) -> None:
    previous_query = _CTAS_TEMPLATE.format(previous_sql) if statement_type == "DDL" else previous_sql
    cache_info = _check(sql, _query_info(previous_query, statement_type))
    assert cache_info.has_valid_cache is True
    assert cache_info.file_format == ("parquet" if statement_type == "DDL" else "csv")
