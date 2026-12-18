from __future__ import annotations

import re
from unittest.mock import MagicMock

import pandas as pd

import awswrangler as wr
from awswrangler.data_api.rds import RdsDataApi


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


def test_rds_to_sql_keeps_integers_next_to_float_columns() -> None:
    con = MagicMock(spec=RdsDataApi)
    con.execute.return_value = pd.DataFrame({"TABLE_NAME": ["t"]})  # table exists, so no CREATE TABLE path

    wr.data_api.rds.to_sql(
        df=pd.DataFrame({"id": [9007199254740993, 2], "price": [1.5, 2.25]}),
        con=con,
        table="t",
        database="db",
    )

    parameter_sets = con.batch_execute.call_args.kwargs["parameter_sets"]
    assert [[parameter["value"] for parameter in parameters] for parameters in parameter_sets] == [
        [{"longValue": 9007199254740993}, {"doubleValue": 1.5}],
        [{"longValue": 2}, {"doubleValue": 2.25}],
    ]
