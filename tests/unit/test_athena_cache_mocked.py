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
    ],
)
@pytest.mark.parametrize("statement_type", ["DML", "DDL"])
def test_cache_does_not_match_queries_with_different_string_literals(
    previous_sql: str, sql: str, statement_type: str
) -> None:
    previous_query = _CTAS_TEMPLATE.format(previous_sql) if statement_type == "DDL" else previous_sql
    cache_info = _check(sql, _query_info(previous_query, statement_type))
    assert cache_info.has_valid_cache is False


@pytest.mark.parametrize("statement_type", ["DML", "DDL"])
def test_cache_matches_queries_differing_only_in_keyword_case_and_whitespace(statement_type: str) -> None:
    previous_sql = "SELECT *\n  FROM t\n  WHERE name = 'Bob' AND city = 'New York'"
    previous_query = _CTAS_TEMPLATE.format(previous_sql) if statement_type == "DDL" else previous_sql
    cache_info = _check(
        "select * from T where NAME = 'Bob' and city = 'New York';", _query_info(previous_query, statement_type)
    )
    assert cache_info.has_valid_cache is True
    assert cache_info.file_format == ("parquet" if statement_type == "DDL" else "csv")
