import pandas as pd
import pyarrow as pa

from awswrangler._arrow import _df_to_table


def test_df_to_table_casts_in_schema_order() -> None:
    df = pd.DataFrame({"a": [1, 2], "b": [3, 4], "c": [5, 6]})
    schema = pa.schema([("c", pa.int64()), ("a", pa.int64())])

    table = _df_to_table(df, schema=schema, index=False, dtype={"a": "smallint", "b": "int", "c": "double"})

    assert table.column_names == ["c", "a"]
    assert table.schema.types == [pa.float64(), pa.int16()]
    assert table.to_pydict() == {"c": [5.0, 6.0], "a": [1, 2]}
