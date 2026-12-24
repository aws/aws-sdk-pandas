from __future__ import annotations

import re
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest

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


@pytest.mark.parametrize("chunksize", [0, -1, float("nan"), 1.5, True])
def test_rds_to_sql_rejects_invalid_chunksize_before_overwrite(chunksize: int) -> None:
    con = MagicMock(spec=RdsDataApi)

    with pytest.raises(wr.exceptions.InvalidArgumentValue, match="chunksize"):
        wr.data_api.rds.to_sql(
            df=pd.DataFrame({"id": [1]}),
            con=con,
            table="t",
            database="db",
            mode="overwrite",
            chunksize=chunksize,
        )

    con.begin_transaction.assert_not_called()
    con.execute.assert_not_called()
    con.batch_execute.assert_not_called()


@pytest.mark.parametrize("chunksize", [1, np.int64(1)])
def test_rds_to_sql_accepts_integer_chunksize(chunksize: int) -> None:
    con = MagicMock(spec=RdsDataApi)
    con.execute.return_value = pd.DataFrame({"TABLE_NAME": ["t"]})

    wr.data_api.rds.to_sql(
        df=pd.DataFrame({"id": [1, 2]}),
        con=con,
        table="t",
        database="db",
        chunksize=chunksize,
    )

    assert con.batch_execute.call_count == 2
