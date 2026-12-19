import pandas as pd
import pytest

import awswrangler as wr

geopandas = pytest.importorskip("geopandas")
shapely = pytest.importorskip("shapely")


@pytest.mark.skip_on_duckdb(reason="geospatial functions such as ST_Point")
def test_athena_geospatial(path, glue_table, glue_database, athena_workgroup):
    df = wr.athena.read_sql_query(
        """
        SELECT
            1 AS value
            , ST_Point(-121.7602, 46.8527) AS point
            , ST_LineFromText('LINESTRING(1 2, 3 4)') AS line
            , ST_Polygon('POLYGON ((1 1, 1 4, 4 4, 4 1))') AS polygon
            , ST_Polygon('POLYGON EMPTY') AS polygon_empty
        """,
        database=glue_database,
        ctas_approach=False,
        workgroup=athena_workgroup,
    )

    assert isinstance(df, geopandas.GeoDataFrame)

    assert isinstance(df["value"], pd.Series)
    assert isinstance(df["point"], geopandas.GeoSeries)
    assert isinstance(df["line"], geopandas.GeoSeries)
    assert isinstance(df["polygon"], geopandas.GeoSeries)
    assert isinstance(df["polygon_empty"], geopandas.GeoSeries)

    assert isinstance(df["point"][0], shapely.geometry.point.Point)
    assert isinstance(df["line"][0], shapely.geometry.linestring.LineString)
    assert isinstance(df["polygon"][0], shapely.geometry.polygon.Polygon)
    assert isinstance(df["polygon_empty"][0], shapely.geometry.polygon.Polygon)
