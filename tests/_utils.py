from __future__ import annotations

import os
import random
import re
import sys
import time
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from timeit import default_timer as timer
from types import TracebackType
from typing import Any, Iterator

import boto3
import botocore.exceptions
import pyarrow as pa
from packaging import version
from pandas import DataFrame as PandasDataFrame
from pandas import Series as PandasSeries
from pandas.testing import assert_frame_equal, assert_series_equal
from pytest import FixtureRequest
from typing_extensions import Literal

import awswrangler as wr
import awswrangler.pandas as pd
from awswrangler._distributed import EngineEnum, MemoryFormatEnum
from awswrangler._utils import try_it

is_ray_modin = wr.engine.get() == EngineEnum.RAY and wr.memory_format.get() == MemoryFormatEnum.MODIN
is_pandas_2_x = False
is_python_3_8_x = sys.version_info.major == 3 and sys.version_info.minor == 8

if is_ray_modin:
    from modin.pandas import DataFrame as ModinDataFrame
    from modin.pandas import Series as ModinSeries
else:
    import pandas as _pd

    if version.parse(_pd.__version__) >= version.parse("2.0.0"):
        is_pandas_2_x = True


CFN_VALID_STATUS = ["CREATE_COMPLETE", "ROLLBACK_COMPLETE", "UPDATE_COMPLETE", "UPDATE_ROLLBACK_COMPLETE"]


class ExecutionTimer:
    def __init__(
        self,
        request: FixtureRequest,
        name_override: str | None = None,
        data_paths: str | list[str] | None = None,
    ):
        self.test = name_override or request.node.originalname

        self.scenario: str | None = None
        match = re.search(r"\[(.+?)\]", request.node.name)
        if match:
            self.scenario = match.group(1)

        self.data_paths = data_paths

    def _stringify_paths(self, data_paths: str | list[str] | None) -> str | None:
        if data_paths is None:
            return None

        if isinstance(data_paths, list):
            return ", ".join(data_paths)

        return data_paths

    def _calculate_data_size(self, data_paths: str | list[str] | None) -> int | None:
        if data_paths is None:
            return None

        sizes = [size for size in wr.s3.size_objects(data_paths).values() if size]
        return sum(sizes)

    def __enter__(self) -> "ExecutionTimer":
        self.before = timer()
        return self

    def __exit__(
        self,
        exception_type: type[BaseException] | None,
        exception_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool | None:
        self.elapsed_time = round((timer() - self.before), 3)
        print(f"Elapsed time ({self.test}[{self.scenario}]): {self.elapsed_time:.3f} sec")
        output_path = "load.csv"
        is_success = exception_value is None

        pd.DataFrame(
            {
                "datetime": [datetime.now().strftime("%Y-%m-%d %H:%M:%S")],
                "test": [self.test],
                "scenario": [self.scenario],
                "elapsed_time": [self.elapsed_time],
                "is_success": [is_success],
                "data_path": [self._stringify_paths(self.data_paths)],
                "data_size": [self._calculate_data_size(self.data_paths)],
            }
        ).to_csv(output_path, mode="a", index=False, header=not os.path.exists(output_path))
        return None


def _get_unique_suffix() -> str:
    return str(uuid.uuid4())[:8]


def ts(x: str) -> datetime:
    return datetime.strptime(x, "%Y-%m-%d %H:%M:%S.%f")


def dt(x: str) -> date:
    return datetime.strptime(x, "%Y-%m-%d").date()


def get_df() -> pd.DataFrame:
    df = pd.DataFrame(
        {
            "iint8": [1, None, 2],
            "iint16": [1, None, 2],
            "iint32": [1, None, 2],
            "iint64": [1, None, 2],
            "float": [0.0, None, 1.1],
            "ddouble": [0.0, None, 1.1],
            "decimal": [Decimal((0, (1, 9, 9), -2)), None, Decimal((0, (1, 9, 0), -2))],
            "string_object": ["foo", None, "boo"],
            "string": ["Seattle", None, "Washington"],
            "date": [dt("2020-01-01"), None, dt("2020-01-02")],
            "timestamp": [ts("2020-01-01 00:00:00.0"), None, ts("2020-01-02 00:00:01.0")],
            "bool": [True, None, False],
            "binary": [b"0", None, b"1"],
            "category": [1.0, None, 2.0],
            "par0": [1, 1, 2],
            "par1": ["a", "b", "b"],
        }
    )
    df["iint8"] = df["iint8"].astype("Int8")
    df["iint16"] = df["iint16"].astype("Int16")
    df["iint32"] = df["iint32"].astype("Int32")
    df["iint64"] = df["iint64"].astype("Int64")
    df["float"] = df["float"].astype("float32")
    df["string"] = df["string"].astype("string")
    df["category"] = df["category"].astype("category")

    return df


def get_df_list() -> pd.DataFrame:
    df = pd.DataFrame(
        {
            "iint8": [1, None, 2],
            "iint16": [1, None, 2],
            "iint32": [1, None, 2],
            "iint64": [1, None, 2],
            "float": [0.0, None, 1.1],
            "ddouble": [0.0, None, 1.1],
            "decimal": [Decimal((0, (1, 9, 9), -2)), None, Decimal((0, (1, 9, 0), -2))],
            "string_object": ["foo", None, "boo"],
            "string": ["foo", None, "boo"],
            "date": [dt("2020-01-01"), None, dt("2020-01-02")],
            "timestamp": [ts("2020-01-01 00:00:00.0"), None, ts("2020-01-02 00:00:01.0")],
            "timestamp2": [ts("2020-01-01 00:00:00.0"), ts("2020-01-02 00:00:01.0"), ts("2020-01-03 00:00:01.0")],
            "bool": [True, None, False],
            "binary": [b"0", None, b"1"],
            "category": [1.0, None, 2.0],
            "list": [[1, 2], None, [3, 4]],
            "list_list": [[[1, 2], [3, 4]], None, [[5, 6], [7, 8]]],
            "par0": [1, 1, 2],
            "par1": ["a", "b", "b"],
        }
    )
    df["iint8"] = df["iint8"].astype("Int8")
    df["iint16"] = df["iint16"].astype("Int16")
    df["iint32"] = df["iint32"].astype("Int32")
    df["iint64"] = df["iint64"].astype("Int64")
    df["float"] = df["float"].astype("float32")
    df["string"] = df["string"].astype("string")
    df["category"] = df["category"].astype("category")

    return df


def get_df_cast() -> pd.DataFrame:
    df = pd.DataFrame(
        {
            "iint8": [None, None, None],
            "iint16": [None, None, None],
            "iint32": [None, None, None],
            "iint64": [None, None, None],
            "float": [None, None, None],
            "ddouble": [None, None, None],
            "decimal": [None, None, None],
            "string": [None, None, None],
            "date": [None, None, dt("2020-01-02")],
            "timestamp": [None, None, None],
            "timestamp2": [ts("2020-01-01 00:00:00.0"), ts("2020-01-02 00:00:01.0"), ts("2020-01-03 00:00:01.0")],
            "bool": [True, None, None],
            "binary": [None, None, None],
            "category": [None, None, None],
            "par0": [1, 1, 2],
            "par1": ["a", "b", "b"],
        }
    )

    return df


def get_df_csv() -> pd.DataFrame:
    df = pd.DataFrame(
        {
            "id": [1, 2, 3],
            "string_object": ["foo", None, "boo"],
            "string": ["foo", None, "boo"],
            "float": [1.0, None, 2.0],
            "int": [1, None, 2],
            "date": [dt("2020-01-01"), None, dt("2020-01-02")],
            "timestamp": [ts("2020-01-01 00:00:00.0"), None, ts("2020-01-02 00:00:01.0")],
            "bool": [True, None, False],
            "par0": [1, 1, 2],
            "par1": ["a", "b", "b"],
        }
    )
    df["string"] = df["string"].astype("string")
    df["int"] = df["int"].astype("Int64")
    df["par1"] = df["par1"].astype("string")
    return df


def get_df_txt() -> pd.DataFrame:
    df = pd.DataFrame(
        {
            "col_name": [
                "iint8               ",
                "iint16              ",
                "iint32              ",
                "par0                ",
                "par1                ",
                "",
                "# Partition Information",
                "# col_name            ",
                "",
                "par0                ",
                "par1                ",
            ],
            "data_type": [
                "tinyint             ",
                "smallint            ",
                "int                 ",
                "bigint              ",
                "string              ",
                " ",
                " ",
                "data_type           ",
                " ",
                "bigint              ",
                "string              ",
            ],
            "comment": [
                "                    ",
                "                    ",
                "                    ",
                "                    ",
                "                    ",
                "                    ",
                " ",
                "comment             ",
                " ",
                "                    ",
                "                    ",
            ],
        }
    )
    return df


def get_df_category():
    df = pd.DataFrame(
        {
            "id": [1, 2, 3],
            "string_object": ["foo", None, "boo"],
            "string": ["foo", None, "boo"],
            "binary": [b"1", None, b"2"],
            "float": [1.0, None, 2.0],
            "int": [1, None, 2],
            "par0": [1, 1, 2],
            "par1": ["a", "b", "b"],
        }
    )
    df["string"] = df["string"].astype("string")
    df["int"] = df["int"].astype("Int64")
    df["par1"] = df["par1"].astype("string")
    return df


def get_df_quicksight() -> pd.DataFrame:
    df = pd.DataFrame(
        {
            "iint8": [1, None, 2],
            "iint16": [1, None, 2],
            "iint32": [1, None, 2],
            "iint64": [1, None, 2],
            "float": [0.0, None, 1.1],
            "ddouble": [0.0, None, 1.1],
            "decimal": [Decimal((0, (1, 9, 9), -2)), None, Decimal((0, (1, 9, 0), -2))],
            "string_object": ["foo", None, "boo"],
            "string": ["foo", None, "boo"],
            "date": [dt("2020-01-01"), None, dt("2020-01-02")],
            "timestamp": [ts("2020-01-01 00:00:00.0"), None, ts("2020-01-02 00:00:01.0")],
            "bool": [True, None, False],
            "category": [1.0, None, 2.0],
            "par0": [1, 1, 2],
            "par1": ["a", "b", "b"],
        }
    )
    df["iint8"] = df["iint8"].astype("Int8")
    df["iint16"] = df["iint16"].astype("Int16")
    df["iint32"] = df["iint32"].astype("Int32")
    df["iint64"] = df["iint64"].astype("Int64")
    df["float"] = df["float"].astype("float32")
    df["string"] = df["string"].astype("string")
    df["category"] = df["category"].astype("category")
    return df


def get_df_dtype_backend(dtype_backend: Literal["numpy_nullable", "pyarrow"] = "numpy_nullable") -> pd.DataFrame:
    df = pd.DataFrame(
        {
            "int8_nullable": [1, None, 3],
            "int16_nullable": [1, None, 3],
            "int32_nullable": [1, None, 3],
            "int64_nullable": [1, None, 3],
            "float_nullable": [0.0, None, 2.2],
            "bool_nullable": [True, None, False],
            "string_nullable": ["Washington", None, "Seattle"],
            "date_nullable": [dt("2020-01-01"), None, dt("2020-01-02")],
            "timestamp_nullable": [ts("2020-01-01 00:00:00.0"), None, ts("2020-01-02 00:00:01.0")],
        }
    )
    if dtype_backend == "numpy_nullable":
        df["int8_nullable"] = df["int8_nullable"].astype(pd.Int8Dtype())
        df["int16_nullable"] = df["int16_nullable"].astype(pd.Int16Dtype())
        df["int32_nullable"] = df["int32_nullable"].astype(pd.Int32Dtype())
        df["int64_nullable"] = df["int64_nullable"].astype(pd.Int64Dtype())
        df["float_nullable"] = df["float_nullable"].astype(pd.Float64Dtype())
        df["bool_nullable"] = df["bool_nullable"].astype(pd.BooleanDtype())
        df["string_nullable"] = df["string_nullable"].astype(pd.StringDtype())
        df["timestamp_nullable"] = df["timestamp_nullable"].astype(pd.DatetimeTZDtype())
        df["date_nullable"] = df["date_nullable"].astype(pd.StringDtype())
    elif dtype_backend == "pyarrow":
        df["int8_nullable"] = df["int8_nullable"].astype(pd.ArrowDtype(pa.int8()))
        df["int16_nullable"] = df["int16_nullable"].astype(pd.ArrowDtype(pa.int16()))
        df["int32_nullable"] = df["int32_nullable"].astype(pd.ArrowDtype(pa.int32()))
        df["int64_nullable"] = df["int64_nullable"].astype(pd.ArrowDtype(pa.int64()))
        df["float_nullable"] = df["float_nullable"].astype(pd.ArrowDtype(pa.float64()))
        df["bool_nullable"] = df["bool_nullable"].astype(pd.ArrowDtype(pa.bool_()))
        df["string_nullable"] = df["string_nullable"].astype(pd.ArrowDtype(pa.string()))
        df["date_nullable"] = df["date_nullable"].astype(pd.ArrowDtype(pa.date32()))
        df["timestamp_nullable"] = df["timestamp_nullable"].astype(pd.ArrowDtype(pa.timestamp("ns")))
    else:
        raise ValueError(f"Unknown dtype_backend: {dtype_backend}")
    return df


def ensure_data_types(df: pd.DataFrame, has_list: bool = False, has_category: bool = True) -> None:
    if "iint8" in df.columns:
        assert str(df["iint8"].dtype).startswith("Int")
    assert str(df["iint16"].dtype).startswith("Int")
    assert str(df["iint32"].dtype).startswith("Int")
    assert str(df["iint64"].dtype) == "Int64"
    assert str(df["float"].dtype).startswith("float")
    assert str(df["ddouble"].dtype) == "float64"
    assert str(df["decimal"].dtype) in ("object", "float64")
    if "string_object" in df.columns:
        assert str(df["string_object"].dtype) == "string"
    assert str(df["string"].dtype) == "string"
    assert str(df["date"].dtype) in ("object", "O") or str(df["date"].dtype).startswith("datetime64")
    assert str(df["timestamp"].dtype) in ("object", "O") or str(df["timestamp"].dtype).startswith("datetime64")
    assert str(df["bool"].dtype) in ("boolean", "Int64", "object")
    if "binary" in df.columns:
        assert str(df["binary"].dtype) == "object"
    if has_category:
        assert str(df["category"].dtype) == "float64"
    if has_list is True:
        assert str(df["list"].dtype) == "object"
        assert str(df["list_list"].dtype) == "object"
    if "__index_level_0__" in df.columns:
        assert str(df["__index_level_0__"].dtype) == "Int64"
    assert str(df["par0"].dtype) in ("Int64", "category")
    assert str(df["par1"].dtype) in ("string", "category")
    row = df.query("iint16 == 1")
    if not row.empty:
        row = row.iloc[0]
        assert str(type(row["decimal"]).__name__) == "Decimal"
        assert str(type(row["date"]).__name__) == "date"
        if "binary" in df.columns:
            assert str(type(row["binary"]).__name__) == "bytes"
        if has_list is True:
            assert str(type(row["list"][0]).__name__) == "int64"
            assert str(type(row["list_list"][0][0]).__name__) == "int64"


def ensure_data_types_category(df: pd.DataFrame) -> None:
    assert len(df.columns) in (7, 8)
    assert str(df["id"].dtype) in ("category", "Int64")
    assert str(df["string_object"].dtype) == "category"
    assert str(df["string"].dtype) == "category"
    if "binary" in df.columns:
        assert str(df["binary"].dtype) == "category"
    assert str(df["float"].dtype) == "category"
    assert str(df["int"].dtype) in ("category", "Int64")
    assert str(df["par0"].dtype) in ("category", "Int64")
    assert str(df["par1"].dtype) == "category"


def ensure_data_types_csv(df: pd.DataFrame) -> None:
    if "__index_level_0__" in df:
        assert str(df["__index_level_0__"].dtype).startswith("Int")
    assert str(df["id"].dtype).startswith("Int")
    if "string_object" in df:
        assert str(df["string_object"].dtype) == "string"
    if "string" in df:
        assert str(df["string"].dtype) == "string"
    if "float" in df:
        assert str(df["float"].dtype).startswith("float")
    if "int" in df:
        assert str(df["int"].dtype).startswith("Int")
    else:
        assert str(df["date"].dtype) == "object"
    assert str(df["timestamp"].dtype).startswith("datetime")
    if "bool" in df:
        assert str(df["bool"].dtype) == "boolean"
    if "par0" in df:
        assert str(df["par0"].dtype).startswith("Int")
    if "par1" in df:
        assert str(df["par1"].dtype) == "string"


def ensure_athena_ctas_table(ctas_query_info: dict[str, Any], boto3_session: boto3.Session) -> None:
    query_metadata = (
        wr.athena._utils._get_query_metadata(
            query_execution_id=ctas_query_info["ctas_query_id"], boto3_session=boto3_session
        )
        if "ctas_query_id" in ctas_query_info
        else ctas_query_info["ctas_query_metadata"]
    )
    assert query_metadata.raw_payload["Status"]["State"] == "SUCCEEDED"
    wr.catalog.delete_table_if_exists(database=ctas_query_info["ctas_database"], table=ctas_query_info["ctas_table"])


def ensure_athena_query_metadata(df, ctas_approach=True, encrypted=False):
    assert df.query_metadata is not None
    assert isinstance(df.query_metadata, dict)
    assert df.query_metadata["QueryExecutionId"] is not None
    assert df.query_metadata["Query"] is not None
    assert df.query_metadata["StatementType"] is not None
    if encrypted:
        assert df.query_metadata["ResultConfiguration"]["EncryptionConfiguration"]
    assert df.query_metadata["QueryExecutionContext"] is not None
    assert df.query_metadata["Status"]["SubmissionDateTime"] is not None
    assert df.query_metadata["Status"]["CompletionDateTime"] is not None
    assert df.query_metadata["Statistics"] is not None
    assert df.query_metadata["WorkGroup"] is not None
    has_managed_results = df.query_metadata.get("ManagedQueryResultsConfiguration", {}).get("Enabled", False)
    if not has_managed_results:
        assert df.query_metadata["ResultConfiguration"]["OutputLocation"] is not None
    if ctas_approach and not has_managed_results:
        assert df.query_metadata["Statistics"]["DataManifestLocation"] is not None


def get_time_str_with_random_suffix() -> str:
    time_str = datetime.utcnow().strftime("%Y%m%d%H%M%S%f")
    return f"{time_str}_{random.randrange(16**6):06x}"


def path_generator(bucket: str) -> Iterator[str]:
    s3_path = f"s3://{bucket}/{get_time_str_with_random_suffix()}/"
    print(f"S3 Path: {s3_path}")
    objs = wr.s3.list_objects(s3_path)
    wr.s3.delete_objects(path=objs)
    yield s3_path
    objs = wr.s3.list_objects(s3_path)
    wr.s3.delete_objects(path=objs)


def extract_cloudformation_outputs():
    outputs = {}
    client = boto3.client("cloudformation")
    stacks = [
        "aws-sdk-pandas-base",
        "aws-sdk-pandas-databases",
        "aws-sdk-pandas-opensearch",
        "aws-sdk-pandas-glueray",
        "aws-sdk-pandas-cleanrooms",
    ]
    response = try_it(client.describe_stacks, botocore.exceptions.ClientError, max_num_tries=5)
    for stack in response.get("Stacks"):
        if (stack["StackName"] in stacks) and (stack["StackStatus"] in CFN_VALID_STATUS):
            for output in stack.get("Outputs"):
                outputs[output.get("OutputKey")] = output.get("OutputValue")
    return outputs


def list_workgroups():
    client = boto3.client("athena")
    attempt = 1
    while True:
        try:
            return client.list_work_groups()
        except botocore.exceptions.ClientError as ex:
            if ex.response["Error"]["Code"] != "ThrottlingException":
                raise ex
            if attempt > 5:
                raise ex
            time.sleep(attempt + random.randrange(start=0, stop=3, step=1))


def validate_workgroup_key(workgroup):
    if "ResultConfiguration" in workgroup["Configuration"]:
        if "EncryptionConfiguration" in workgroup["Configuration"]["ResultConfiguration"]:
            if "KmsKey" in workgroup["Configuration"]["ResultConfiguration"]["EncryptionConfiguration"]:
                kms_client = boto3.client("kms")
                key = try_it(
                    kms_client.describe_key,
                    kms_client.exceptions.NotFoundException,
                    KeyId=workgroup["Configuration"]["ResultConfiguration"]["EncryptionConfiguration"]["KmsKey"],
                )["KeyMetadata"]
                if key["KeyState"] != "Enabled":
                    return False
    return True


ATHENA_ENGINE_V3 = {"SelectedEngineVersion": "Athena engine version 3"}
ATHENA_ENGINE_DUCKDB = {"SelectedEngineVersion": "DuckDB"}

_CONFIGURATION_UPDATE_KEYS = {
    "ResultConfiguration": "ResultConfigurationUpdates",
    "ManagedQueryResultsConfiguration": "ManagedQueryResultsConfigurationUpdates",
}


def _workgroup_config_matches(actual: dict[str, Any], expected: dict[str, Any]) -> bool:
    for key, expected_value in expected.items():
        actual_value = actual.get(key)
        if key == "EngineVersion":
            actual_value = {"SelectedEngineVersion": (actual_value or {}).get("SelectedEngineVersion")}
        elif isinstance(expected_value, dict):
            actual_value = {k: (actual_value or {}).get(k) for k in expected_value}
        if actual_value != expected_value:
            return False
    return True


def _update_workgroup(client: Any, wkg_name: str, config: dict[str, Any], max_attempts: int = 5) -> None:
    """Update the workgroup, tolerating concurrent updates of the same workgroup by other pytest-xdist workers."""
    for attempt in range(1, max_attempts + 1):
        try:
            client.update_work_group(
                WorkGroup=wkg_name,
                ConfigurationUpdates={_CONFIGURATION_UPDATE_KEYS.get(k, k): v for k, v in config.items()},
            )
            return
        except client.exceptions.InvalidRequestException as ex:
            updated_concurrently = "concurrent" in str(ex)
            if not updated_concurrently or attempt == max_attempts:
                raise
        time.sleep(attempt + random.random())
        current_config = client.get_work_group(WorkGroup=wkg_name)["WorkGroup"]["Configuration"]
        if _workgroup_config_matches(current_config, config):
            return


def create_workgroup(wkg_name, config):
    """Create the workgroup, or bring an existing one in line with ``config``."""
    client = boto3.client("athena")
    wkgs = list_workgroups()
    wkgs = [x["Name"] for x in wkgs["WorkGroups"]]
    deleted = False
    if wkg_name in wkgs:
        wkg = try_it(client.get_work_group, botocore.exceptions.ClientError, max_num_tries=5, WorkGroup=wkg_name)[
            "WorkGroup"
        ]
        if validate_workgroup_key(workgroup=wkg) is False:
            client.delete_work_group(WorkGroup=wkg_name, RecursiveDeleteOption=True)
            deleted = True
        elif not _workgroup_config_matches(wkg["Configuration"], config):
            _update_workgroup(client, wkg_name, config)
    if wkg_name not in wkgs or deleted is True:
        try:
            client.create_work_group(
                Name=wkg_name,
                Configuration=config,
                Description=f"AWS SDK for pandas Test - {wkg_name}",
            )
        except client.exceptions.InvalidRequestException as ex:
            created_by_another_worker = "already" in str(ex)
            if not created_by_another_worker:
                raise
    return wkg_name


def to_pandas(df: pd.DataFrame | pd.Series) -> PandasDataFrame | PandasSeries:
    """Convert Modin data frames to pandas for comparison."""
    if isinstance(df, (PandasDataFrame, PandasSeries)):
        return df
    elif wr.memory_format.get() == MemoryFormatEnum.MODIN and isinstance(df, (ModinDataFrame, ModinSeries)):
        return df._to_pandas()
    raise ValueError("Unknown data frame type %s", type(df))


def pandas_equals(df1: pd.DataFrame | pd.Series, df2: pd.DataFrame | pd.Series) -> bool:
    """Check data frames for equality converting them to pandas first."""
    df1, df2 = to_pandas(df1), to_pandas(df2)
    return df1.equals(df2)


def _canonicalize_fixed_offset_tz(df: PandasDataFrame | PandasSeries) -> PandasDataFrame | PandasSeries:
    # pyarrow/pandas may wrap a fixed UTC offset as either datetime.timezone or pytz.FixedOffset
    # depending on the read path and library versions. The offset is identical; only the wrapper
    # class differs, which trips assert_*_equal's dtype check. Canonicalize to datetime.timezone.
    def _canon(s: PandasSeries) -> PandasSeries:
        tz = getattr(s.dtype, "tz", None)
        if tz is not None and (offset := tz.utcoffset(None)) is not None:
            return s.dt.tz_convert(timezone(offset))
        return s

    if isinstance(df, PandasSeries):
        return _canon(df)
    df = df.copy(deep=False)  # column reassignment below must not mutate the caller's frame
    for col in df.columns:
        df[col] = _canon(df[col])
    return df


def assert_pandas_equals(
    df1: pd.DataFrame | pd.Series,
    df2: pd.DataFrame | pd.Series,
    check_dtype: bool = True,
    check_datetimelike_compat: bool = False,
) -> None:
    df1, df2 = to_pandas(df1), to_pandas(df2)
    df1, df2 = _canonicalize_fixed_offset_tz(df1), _canonicalize_fixed_offset_tz(df2)

    if isinstance(df1, PandasDataFrame):
        assert_frame_equal(df1, df2, check_dtype=check_dtype, check_datetimelike_compat=check_datetimelike_compat)
    elif isinstance(df1, PandasSeries):
        assert_series_equal(df1, df2, check_dtype=check_dtype, check_datetimelike_compat=check_datetimelike_compat)
    else:
        raise ValueError(f"Unsupported type {type(df1)}")


def assert_columns_in_pandas_data_frame(df: pd.DataFrame, columns: list[str]) -> None:
    """Check data frame for columns"""
    for col in columns:
        assert col in df.columns
