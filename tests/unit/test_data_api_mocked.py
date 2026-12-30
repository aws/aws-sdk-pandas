from __future__ import annotations

import re
from unittest.mock import MagicMock, patch

import pandas as pd

import awswrangler as wr
from awswrangler.data_api.rds import RdsDataApi


def test_rds_read_sql_query_preserves_nullable_bigints_with_duplicate_column_names() -> None:
    with patch("awswrangler._utils.client") as client:
        client.return_value.execute_statement.return_value = {
            "columnMetadata": [{"name": "id", "typeName": "BIGINT"}, {"name": "id", "typeName": "BIGINT"}],
            "records": [
                [{"longValue": 1}, {"isNull": True}],
                [{"longValue": 2}, {"longValue": 2**63 - 1}],
            ],
        }
        con = wr.data_api.rds.connect(resource_arn="resource", database="db")
        df = wr.data_api.rds.read_sql_query("SELECT a.id, b.id FROM a LEFT JOIN b ON a.k = b.k", con=con)

    assert int(df.iloc[1, 1]) == 2**63 - 1
    expected = pd.DataFrame({0: [1, 2], 1: pd.Series([None, 2**63 - 1], dtype="Int64")})
    expected.columns = ["id", "id"]
    pd.testing.assert_frame_equal(df, expected)


def test_redshift_read_sql_query_preserves_bigints_when_later_page_contains_null() -> None:
    client = MagicMock()
    client.execute_statement.return_value = {"Id": "query"}
    client.describe_statement.return_value = {"Status": "FINISHED", "HasResultSet": True}
    metadata = [{"name": "id", "typeName": "int8"}]
    client.get_paginator.return_value.paginate.return_value = [
        {"ColumnMetadata": metadata, "Records": [[{"longValue": 2**53}], [{"longValue": 2**53 + 1}]]},
        {"ColumnMetadata": metadata, "Records": [[{"isNull": True}]]},
    ]
    with patch("awswrangler._utils.client", return_value=client):
        con = wr.data_api.redshift.connect(cluster_id="cluster", database="db")
        df = wr.data_api.redshift.read_sql_query("SELECT id FROM t", con=con)

    assert int(df.iloc[1, 0]) == 2**53 + 1
    expected = pd.DataFrame({"id": pd.Series([2**53, 2**53 + 1, None], dtype="Int64")})
    pd.testing.assert_frame_equal(df, expected)


def test_rds_to_sql_binds_columns_with_spaces_and_hyphens() -> None:
    con = MagicMock(spec=RdsDataApi)
    con.execute.return_value = pd.DataFrame({"TABLE_NAME": ["t"]})  # table exists, so no CREATE TABLE path

    wr.data_api.rds.to_sql(
        df=pd.DataFrame({"first name": ["Ada"], "last-name": ["Lovelace"]}),
        con=con,
        table="t",
        database="db",
    )

    batch = con.batch_execute.call_args.kwargs
    placeholder_names = re.findall(r":(\w+)", batch["sql"])
    parameters = {parameter["name"]: parameter["value"] for parameter in batch["parameter_sets"][0]}
    assert [parameters.get(name) for name in placeholder_names] == [
        {"stringValue": "Ada"},
        {"stringValue": "Lovelace"},
    ]
