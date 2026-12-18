"""Amazon Athena Module containing all to_* write functions."""

from __future__ import annotations

import logging
import re
import typing
import uuid
from typing import Any, Dict, Literal, TypedDict

import boto3
import pandas as pd

from awswrangler import _data_types, _utils, catalog, exceptions, s3
from awswrangler._config import apply_configs
from awswrangler.athena._executions import wait_query
from awswrangler.athena._utils import (
    _get_workgroup_config,
    _start_query_execution,
    _WorkGroupConfig,
)
from awswrangler.typing import GlueTableSettings

_logger: logging.Logger = logging.getLogger(__name__)


def _escape_athena_string_literal(value: Any) -> str:
    # Used for caller-supplied values spliced inside SQL string literals, e.g.
    # COMMENT '<value>' or TBLPROPERTIES ('<key>'='<value>').
    #
    # The wrapping single quotes around the splice site are *delimiters* — they tell
    # Athena "this is a string literal" and are part of the DDL grammar, not escaping.
    # A naive splice f"'{value}'" lets a value containing ' close the literal and
    # append arbitrary DDL (e.g. LOCATION '...').
    #
    # Athena/Trino string literals have exactly one escape mechanism: a single quote
    # inside the literal must be doubled. Pre-doubling caller quotes here means the
    # whole value parses as one literal regardless of what it contains.
    return str(value).replace("'", "''")


def _escape_athena_dml_identifier(name: Any) -> str:
    # For identifiers (column/table names) spliced inside DOUBLE-QUOTE delimited
    # identifiers in DML statements (SELECT/INSERT/MERGE/DELETE), e.g. "<name>".
    # Column names can originate from the Glue Data Catalog during automatic schema
    # reconciliation, so they are not necessarily caller-trusted.
    #
    # Athena's Trino-based DML engine escapes an embedded double-quote in a delimited
    # identifier by doubling it. Without this, a name containing " closes the
    # identifier and the remainder is parsed as SQL.
    return str(name).replace('"', '""')


# Athena (Hive) DDL splices column type strings verbatim into CREATE/ALTER statements and the
# type position has no quoting mechanism. Type strings can carry data-derived struct field names
# and caller-supplied dtype overrides, so before splicing we require the full string to stay
# within the DDL type grammar: a conservative charset, properly nested brackets (an unbalanced
# or interleaved bracket is what a column-list breakout needs), and no comma outside brackets
# (which would start an extra column definition). Spaces stay legal at top level because real
# Athena types contain them ("timestamp with time zone"); the residual this accepts is extra
# words inside the caller's own column definition, which crosses no boundary.
_ATHENA_DDL_TYPE_CHARSET: re.Pattern[str] = re.compile(r"[A-Za-z0-9_<>,:() ]+")
_BRACKET_PAIRS = {")": "(", ">": "<"}


def _validate_athena_ddl_type(col_name: str, type_str: str, extra_chars: str = "") -> str:
    def _reject() -> None:
        raise exceptions.InvalidArgumentValue(
            f"Invalid Athena type {type_str!r} for column {col_name!r}: type strings spliced into "
            "DDL may only contain letters, digits, underscores, properly nested brackets, and "
            "commas/spaces inside brackets. Rename the offending nested field in the source data, "
            "or fix the `dtype` override."
        )

    charset = _ATHENA_DDL_TYPE_CHARSET
    if extra_chars:
        # Glue types of crawled tables can have struct field names with "-", ".", "$" or non-ASCII letters;
        # "--" would start a SQL comment
        charset = re.compile(rf"[\w<>,:() {re.escape(extra_chars)}]+")
    if not isinstance(type_str, str) or charset.fullmatch(type_str) is None or "--" in type_str:
        _reject()
    stack: list[str] = []
    for char in type_str:
        if char in "(<":
            stack.append(char)
        elif char in ")>":
            if not stack or stack.pop() != _BRACKET_PAIRS[char]:
                _reject()
        elif char == "," and not stack:
            _reject()
    if stack:
        _reject()
    return type_str


# Iceberg partition columns may be identifiers or transform expressions (e.g. "day(ts)",
# "truncate(10, col)") and are spliced verbatim into PARTITIONED BY — same grammar rules.
def _validate_partition_transform(value: str) -> str:
    return _validate_athena_ddl_type("partition_cols", value)


def _escape_athena_ddl_identifier(name: Any) -> str:
    # For identifiers spliced inside BACKTICK delimited identifiers in DDL statements
    # (CREATE TABLE / ALTER TABLE), e.g. `<name>`. Athena's Hive-based DDL engine uses
    # backticks (not double quotes) for identifier quoting and escapes an embedded
    # backtick by doubling it. Mixing the two families is a syntax error, so DDL and
    # DML splices use separate helpers.
    return str(name).replace("`", "``")


def _athena_type_to_duckdb(col_name: str, type_str: str) -> str:
    return _data_types.athena2duckdb(_validate_athena_ddl_type(col_name, type_str))


def _create_iceberg_table(
    df: pd.DataFrame,
    database: str,
    table: str,
    path: str | None,
    wg_config: _WorkGroupConfig,
    partition_cols: list[str] | None,
    additional_table_properties: dict[str, Any] | None,
    index: bool = False,
    data_source: str | None = None,
    workgroup: str | None = None,
    s3_output: str | None = None,
    encryption: str | None = None,
    kms_key: str | None = None,
    boto3_session: boto3.Session | None = None,
    dtype: dict[str, str] | None = None,
    columns_comments: dict[str, Any] | None = None,
) -> None:
    if not path:
        raise exceptions.InvalidArgumentValue("Must specify table location to create the table.")

    columns_types, _ = catalog.extract_athena_types(df=df, index=index, dtype=dtype)
    if wg_config.duckdb:
        create_statements = _create_duckdb_iceberg_table_sql(
            table=table,
            path=path,
            columns_types=columns_types,
            partition_cols=partition_cols,
            additional_table_properties=additional_table_properties,
            columns_comments=columns_comments,
        )
    else:
        create_statements = [
            _create_iceberg_table_sql(
                table=table,
                path=path,
                columns_types=columns_types,
                partition_cols=partition_cols,
                additional_table_properties=additional_table_properties,
                columns_comments=columns_comments,
            )
        ]
    for statement_index, statement in enumerate(create_statements):
        query_execution_id: str = _start_query_execution(
            sql=statement,
            workgroup=workgroup,
            wg_config=wg_config,
            database=database,
            data_source=data_source,
            s3_output=s3_output,
            encryption=encryption,
            kms_key=kms_key,
            boto3_session=boto3_session,
        )
        try:
            wait_query(query_execution_id=query_execution_id, boto3_session=boto3_session)
        except exceptions.QueryFailed:
            is_create_statement = statement_index == 0
            if (
                wg_config.duckdb
                and is_create_statement
                and catalog.does_table_exist(database=database, table=table, boto3_session=boto3_session)
            ):
                # Another session created the table first, its column comments are kept
                return
            raise


def _create_iceberg_table_sql(
    table: str,
    path: str,
    columns_types: dict[str, str],
    partition_cols: list[str] | None,
    additional_table_properties: dict[str, Any] | None,
    columns_comments: dict[str, Any] | None,
) -> str:
    cols_str: str = ", ".join(
        [
            f"`{_escape_athena_ddl_identifier(k)}` {_validate_athena_ddl_type(k, v)}"
            if (columns_comments is None or columns_comments.get(k) is None)
            else f"`{_escape_athena_ddl_identifier(k)}` {_validate_athena_ddl_type(k, v)} "
            f"COMMENT '{_escape_athena_string_literal(columns_comments[k])}'"
            for k, v in columns_types.items()
        ]
    )
    # partition_cols may be partition transform expressions (e.g. "day(ts)", "truncate(10, col)"),
    # not plain identifiers, so they are spliced verbatim rather than quoted as identifiers.
    partition_cols_str: str = (
        f"PARTITIONED BY ({', '.join([_validate_partition_transform(col) for col in partition_cols])})"
        if partition_cols
        else ""
    )
    table_properties_str: str = (
        ", "
        + ", ".join(
            [
                f"'{_escape_athena_string_literal(key)}'='{_escape_athena_string_literal(value)}'"
                for key, value in additional_table_properties.items()
            ]
        )
        if additional_table_properties
        else ""
    )

    return (
        f"CREATE TABLE IF NOT EXISTS `{_escape_athena_ddl_identifier(table)}` ({cols_str}) "
        f"{partition_cols_str} "
        f"LOCATION '{_escape_athena_string_literal(path)}' "
        f"TBLPROPERTIES ('table_type' ='ICEBERG', 'format'='parquet'{table_properties_str})"
    )


def _create_duckdb_iceberg_table_sql(
    table: str,
    path: str,
    columns_types: dict[str, str],
    partition_cols: list[str] | None,
    additional_table_properties: dict[str, Any] | None,
    columns_comments: dict[str, Any] | None,
) -> list[str]:
    """Build the statements creating an Iceberg table on Athena DuckDB.

    Athena DuckDB uses DuckDB column types, table options in ``WITH (...)``, and ``COMMENT ON COLUMN`` statements
    for column comments. Athena runs one statement per query, so the table is created without ``IF NOT EXISTS``,
    which tells the session that created the table apart from one that lost a race to create it.
    """
    escaped_table = _escape_athena_dml_identifier(table)
    cols_str = ", ".join(
        f'"{_escape_athena_dml_identifier(name)}" {_athena_type_to_duckdb(name, type_str)}'
        for name, type_str in columns_types.items()
    )
    partition_cols_str = (
        f"PARTITIONED BY ({', '.join(_validate_partition_transform(col) for col in partition_cols)}) "
        if partition_cols
        else ""
    )
    table_options = {"type": "ICEBERG", "location": path, "format": "parquet", **(additional_table_properties or {})}
    options_str = ", ".join(
        f"\"{_escape_athena_dml_identifier(key)}\" = '{_escape_athena_string_literal(value)}'"
        for key, value in table_options.items()
    )
    statements = [f'CREATE TABLE "{escaped_table}" ({cols_str}) {partition_cols_str}WITH ({options_str})']
    for name, comment in (columns_comments or {}).items():
        if comment is not None and name in columns_types:
            statements.append(
                f'COMMENT ON COLUMN "{escaped_table}"."{_escape_athena_dml_identifier(name)}" '
                f"IS '{_escape_athena_string_literal(comment)}'"
            )
    return statements


class _SchemaChanges(TypedDict):
    new_columns: dict[str, str]
    modified_columns: dict[str, str]
    missing_columns: dict[str, str]


def _determine_differences(
    df: pd.DataFrame,
    database: str,
    table: str,
    index: bool,
    partition_cols: list[str] | None,
    boto3_session: boto3.Session | None,
    dtype: dict[str, str] | None,
    catalog_id: str | None,
    duckdb: bool = False,
) -> tuple[_SchemaChanges, list[str]]:
    if partition_cols:
        # Remove columns using partition transform function,
        # as they won't be found in the DataFrame or the Glue catalog.
        # Examples include day(column_name) and truncate(10, column_name).
        pattern = r"[A-Za-z0-9_]+\(.+\)"
        partition_cols = [col for col in partition_cols if re.match(pattern, col) is None]

    frame_columns_types, frame_partitions_types = _data_types.athena_types_from_pandas_partitioned(
        df=df, index=index, partition_cols=partition_cols, dtype=dtype
    )
    frame_columns_types.update(frame_partitions_types)

    # lowercase DataFrame columns, as all the column names from Athena will be lowercased
    frame_columns_types = {k.lower(): v for k, v in frame_columns_types.items()}

    catalog_column_types = typing.cast(
        Dict[str, str],
        catalog.get_table_types(
            database=database,
            table=table,
            catalog_id=catalog_id,
            filter_iceberg_current=True,
            boto3_session=boto3_session,
        ),
    )

    original_column_names = set(catalog_column_types)
    new_column_names = set(frame_columns_types)

    def comparable(type_str: str) -> str:
        return _data_types.normalize_duckdb_glue_type(type_str) if duckdb else type_str

    catalog_column_types = {col: comparable(type_str) for col, type_str in catalog_column_types.items()}

    new_columns = {col: frame_columns_types[col] for col in new_column_names - original_column_names}
    missing_columns = {col: catalog_column_types[col] for col in original_column_names - new_column_names}

    columns_to_change = [
        col
        for col in original_column_names.intersection(new_column_names)
        if comparable(frame_columns_types[col]) != catalog_column_types[col]
    ]
    modified_columns = {col: frame_columns_types[col] for col in columns_to_change}

    return (
        _SchemaChanges(new_columns=new_columns, modified_columns=modified_columns, missing_columns=missing_columns),
        [key for key in catalog_column_types],
    )


def _alter_iceberg_table(
    database: str,
    table: str,
    schema_changes: _SchemaChanges,
    fill_missing_columns_in_df: bool,
    wg_config: _WorkGroupConfig,
    data_source: str | None = None,
    workgroup: str | None = None,
    s3_output: str | None = None,
    encryption: str | None = None,
    kms_key: str | None = None,
    boto3_session: boto3.Session | None = None,
) -> None:
    sql_statements: list[str] = []

    if schema_changes["new_columns"]:
        add_columns_sql = (
            _alter_duckdb_iceberg_table_add_columns_sql if wg_config.duckdb else _alter_iceberg_table_add_columns_sql
        )
        sql_statements += add_columns_sql(
            table=table,
            columns_to_add=schema_changes["new_columns"],
        )

    if schema_changes["modified_columns"]:
        change_columns_sql = (
            _alter_duckdb_iceberg_table_change_columns_sql
            if wg_config.duckdb
            else _alter_iceberg_table_change_columns_sql
        )
        sql_statements += change_columns_sql(
            table=table,
            columns_to_change=schema_changes["modified_columns"],
        )

    if schema_changes["missing_columns"] and not fill_missing_columns_in_df:
        raise exceptions.InvalidArgumentCombination(
            f"Dropping columns of Iceberg tables is not supported: {schema_changes['missing_columns']}. "
            "Please use `fill_missing_columns_in_df=True` to fill missing columns with N/A."
        )

    for statement in sql_statements:
        query_execution_id: str = _start_query_execution(
            sql=statement,
            workgroup=workgroup,
            wg_config=wg_config,
            database=database,
            data_source=data_source,
            s3_output=s3_output,
            encryption=encryption,
            kms_key=kms_key,
            boto3_session=boto3_session,
        )
        wait_query(query_execution_id=query_execution_id, boto3_session=boto3_session)


def _alter_iceberg_table_add_columns_sql(
    table: str,
    columns_to_add: dict[str, str],
) -> list[str]:
    add_cols_str = ", ".join(
        [
            f"`{_escape_athena_ddl_identifier(col_name)}` "
            f"{_validate_athena_ddl_type(col_name, columns_to_add[col_name])}"
            for col_name in columns_to_add
        ]
    )

    return [f"ALTER TABLE `{_escape_athena_ddl_identifier(table)}` ADD COLUMNS ({add_cols_str})"]


def _alter_iceberg_table_change_columns_sql(
    table: str,
    columns_to_change: dict[str, str],
) -> list[str]:
    sql_statements = []

    for col_name, col_type in columns_to_change.items():
        escaped_table = _escape_athena_ddl_identifier(table)
        escaped_col = _escape_athena_ddl_identifier(col_name)
        validated_type = _validate_athena_ddl_type(col_name, col_type)
        sql_statements.append(
            f"ALTER TABLE `{escaped_table}` CHANGE COLUMN `{escaped_col}` `{escaped_col}` {validated_type}"
        )

    return sql_statements


def _alter_duckdb_iceberg_table_add_columns_sql(
    table: str,
    columns_to_add: dict[str, str],
) -> list[str]:
    escaped_table = _escape_athena_dml_identifier(table)
    return [
        f'ALTER TABLE "{escaped_table}" ADD COLUMN "{_escape_athena_dml_identifier(name)}" '
        f"{_athena_type_to_duckdb(name, type_str)}"
        for name, type_str in columns_to_add.items()
    ]


def _alter_duckdb_iceberg_table_change_columns_sql(
    table: str,
    columns_to_change: dict[str, str],
) -> list[str]:
    escaped_table = _escape_athena_dml_identifier(table)
    return [
        f'ALTER TABLE "{escaped_table}" ALTER COLUMN "{_escape_athena_dml_identifier(name)}" '
        f"TYPE {_athena_type_to_duckdb(name, type_str)}"
        for name, type_str in columns_to_change.items()
    ]


def _validate_args(
    df: pd.DataFrame,
    temp_path: str | None,
    wg_config: _WorkGroupConfig,
    mode: Literal["append", "overwrite", "overwrite_partitions"],
    partition_cols: list[str] | None,
    merge_cols: list[str] | None,
    merge_condition: Literal["update", "ignore"],
) -> None:
    if df.empty is True:
        raise exceptions.EmptyDataFrame("DataFrame cannot be empty.")

    if not temp_path and not wg_config.s3_output:
        raise exceptions.InvalidArgumentCombination(
            "Either path or workgroup path must be specified to store the temporary results."
        )

    if mode == "overwrite_partitions":
        if not partition_cols:
            raise exceptions.InvalidArgumentCombination(
                "When mode is 'overwrite_partitions' partition_cols must be specified."
            )
        if merge_cols:
            raise exceptions.InvalidArgumentCombination(
                "When mode is 'overwrite_partitions' merge_cols must not be specified."
            )

    if merge_cols and merge_condition not in ["update", "ignore"]:
        raise exceptions.InvalidArgumentValue(
            f"Invalid merge_condition: {merge_condition}. Valid values: ['update', 'ignore']"
        )


def _extract_column_from_partition_transform(col: str) -> str:
    """Extract the raw column name from a partition transform expression.

    For example, 'day(ts)' returns 'ts', 'truncate(10, col_name)' returns 'col_name',
    and 'name' returns 'name'.
    """
    pattern = r"[A-Za-z0-9_]+\((.+)\)"
    match = re.match(pattern, col)
    if match:
        # For transforms like truncate(10, col_name), take the last argument
        args = match.group(1).split(",")
        return args[-1].strip()
    return col


_ICEBERG_TIME_TRANSFORMS = {"year", "month", "day", "hour"}
_INTEGER_TYPES = {"tinyint", "smallint", "int", "integer", "bigint"}


def _parse_partition_transform(col: str) -> tuple[str | None, list[str], str]:
    """Split a partition column into (transform, literal args, source column).

    'ts' returns (None, [], 'ts'), 'day(ts)' returns ('day', [], 'ts') and
    'truncate(10, name)' returns ('truncate', ['10'], 'name').
    """
    match = re.match(r"^\s*([A-Za-z_]+)\s*\((.*)\)\s*$", col)
    if not match:
        return None, [], col
    args = [arg.strip() for arg in match.group(2).split(",")]
    return match.group(1).lower(), args[:-1], args[-1]


def _partition_transform_to_sql(col: str, alias: str | None, column_types: dict[str, str] | None = None) -> str:
    """Render an Iceberg partition transform as an Athena SQL expression with the same value.

    Iceberg transforms are not the SQL functions of the same name: Iceberg ``day(ts)`` is the
    whole date, while SQL ``day(ts)`` is the day of the month. Comparing SQL ``day()`` values would
    match 2020-01-03 with 2020-02-03, so each transform is mapped to an expression that keeps
    Iceberg's meaning.
    """
    transform, args, source_col = _parse_partition_transform(col)
    ref = f'"{_escape_athena_dml_identifier(source_col)}"'
    if alias:
        ref = f"{alias}.{ref}"
    if transform is None:
        return ref
    if transform in _ICEBERG_TIME_TRANSFORMS and not args:
        return f"date_trunc('{transform}', {ref})"
    if transform == "truncate" and len(args) == 1 and args[0].isdigit() and int(args[0]) > 0:
        width = int(args[0])
        col_type = ((column_types or {}).get(source_col) or "").lower()
        if col_type in _INTEGER_TYPES:
            # Iceberg truncates integers toward negative infinity: v - (((v % W) + W) % W)
            return f"({ref} - ((({ref} % {width}) + {width}) % {width}))"
        if col_type == "string" or col_type.startswith(("varchar", "char")):
            return f"substr({ref}, 1, {width})"
        raise exceptions.InvalidArgumentValue(
            f"Partition transform '{col}' is not supported with mode='overwrite_partitions' "
            f"for column type '{col_type or 'unknown'}'. Supported types: integer and string."
        )
    raise exceptions.InvalidArgumentValue(
        f"Partition transform '{col}' is not supported with mode='overwrite_partitions'. "
        "Supported transforms: year, month, day, hour and truncate (integer and string columns)."
    )


def _build_order_by_clause(partition_cols: list[str] | None) -> str:
    """Build an ORDER BY clause from partition columns.

    Sorting by partition columns allows Iceberg to close partition writers
    sequentially, preventing ICEBERG_TOO_MANY_OPEN_PARTITIONS errors.
    """
    if not partition_cols:
        return ""

    order_cols = [
        f'"{_escape_athena_dml_identifier(_extract_column_from_partition_transform(col))}"' for col in partition_cols
    ]
    return f"ORDER BY {', '.join(order_cols)}"


def _merge_iceberg(
    df: pd.DataFrame,
    database: str,
    table: str,
    source_table: str,
    wg_config: _WorkGroupConfig,
    merge_cols: list[str] | None = None,
    merge_condition: Literal["update", "ignore"] = "update",
    merge_match_nulls: bool = False,
    partition_cols: list[str] | None = None,
    kms_key: str | None = None,
    boto3_session: boto3.Session | None = None,
    s3_output: str | None = None,
    workgroup: str = "primary",
    encryption: str | None = None,
    data_source: str | None = None,
) -> None:
    """
    Merge iceberg.

    Merge data from source_table and write it to an Athena iceberg table.

    Parameters
    ----------
    df : pd.DataFrame
        Pandas DataFrame.
    database : str
        AWS Glue/Athena database name - It is only the origin database from where the query will be launched.
        You can still using and mixing several databases writing the full table name within the sql
        (e.g. `database.table`).
    table : str
        AWS Glue/Athena destination table name.
    source_table: str
        AWS Glue/Athena source table name.
    merge_cols: List[str], optional
        List of column names that will be used for conditional inserts and updates.

        https://docs.aws.amazon.com/athena/latest/ug/merge-into-statement.html
    merge_condition: str, optional
        The condition to be used in the MERGE INTO statement. Valid values: ['update', 'ignore'].
    merge_match_nulls: bool, optional
        Instruct whether to have nulls in the merge condition match other nulls
    partition_cols: List[str], optional
        List of partition column names. When provided, the INSERT query will ORDER BY
        these columns so that Iceberg can close partition writers sequentially, avoiding
        ICEBERG_TOO_MANY_OPEN_PARTITIONS errors.
    kms_key : str, optional
        For SSE-KMS, this is the KMS key ARN or ID.
    boto3_session : boto3.Session(), optional
        Boto3 Session. The default boto3 session will be used if boto3_session receive None.
    s3_output : str, optional
        Amazon S3 path used for query execution.
    workgroup : str
        Athena workgroup. Primary by default.
    encryption : str, optional
        Valid values: [None, 'SSE_S3', 'SSE_KMS']. Notice: 'CSE_KMS' is not supported.
    data_source : str, optional
        Data Source / Catalog name. If None, 'AwsDataCatalog' will be used by default.

    Returns
    -------
    None

    """
    esc_database = _escape_athena_dml_identifier(database)
    esc_table = _escape_athena_dml_identifier(table)
    esc_source_table = _escape_athena_dml_identifier(source_table)
    esc_columns = [_escape_athena_dml_identifier(x) for x in df.columns]

    sql_statement: str
    if merge_cols:
        esc_merge_cols = [_escape_athena_dml_identifier(x) for x in merge_cols]
        if merge_condition == "update":
            match_condition = f"""WHEN MATCHED THEN
                UPDATE SET {", ".join([f'"{x}" = source."{x}"' for x in esc_columns])}"""
        else:
            match_condition = ""

        if merge_match_nulls:
            merge_conditions = [f'(target."{x}" IS NOT DISTINCT FROM source."{x}")' for x in esc_merge_cols]
        else:
            merge_conditions = [f'(target."{x}" = source."{x}")' for x in esc_merge_cols]

        sql_statement = f"""
            MERGE INTO "{esc_database}"."{esc_table}" target
            USING "{esc_database}"."{esc_source_table}" source
            ON {" AND ".join(merge_conditions)}
            {match_condition}
            WHEN NOT MATCHED THEN
                INSERT ({", ".join([f'"{x}"' for x in esc_columns])})
                VALUES ({", ".join([f'source."{x}"' for x in esc_columns])})
        """
    else:
        order_by_clause = _build_order_by_clause(partition_cols)
        sql_statement = f"""
        INSERT INTO "{esc_database}"."{esc_table}" ({", ".join([f'"{x}"' for x in esc_columns])})
        SELECT {", ".join([f'"{x}"' for x in esc_columns])}
          FROM "{esc_database}"."{esc_source_table}"
          {order_by_clause}
        """

    query_execution_id: str = _start_query_execution(
        sql=sql_statement,
        workgroup=workgroup,
        wg_config=wg_config,
        database=database,
        data_source=data_source,
        s3_output=s3_output,
        encryption=encryption,
        kms_key=kms_key,
        boto3_session=boto3_session,
    )
    wait_query(query_execution_id=query_execution_id, boto3_session=boto3_session)


@apply_configs
@_utils.validate_distributed_kwargs(
    unsupported_kwargs=["boto3_session", "s3_additional_kwargs"],
)
def to_iceberg(  # noqa: PLR0913, PLR0917
    df: pd.DataFrame,
    database: str,
    table: str,
    temp_path: str | None = None,
    index: bool = False,
    table_location: str | None = None,
    partition_cols: list[str] | None = None,
    merge_cols: list[str] | None = None,
    merge_condition: Literal["update", "ignore"] = "update",
    merge_match_nulls: bool = False,
    keep_files: bool = True,
    data_source: str | None = None,
    s3_output: str | None = None,
    workgroup: str = "primary",
    mode: Literal["append", "overwrite", "overwrite_partitions"] = "append",
    encryption: str | None = None,
    kms_key: str | None = None,
    boto3_session: boto3.Session | None = None,
    s3_additional_kwargs: dict[str, Any] | None = None,
    pyarrow_additional_kwargs: dict[str, Any] | None = None,
    additional_table_properties: dict[str, Any] | None = None,
    dtype: dict[str, str] | None = None,
    catalog_id: str | None = None,
    schema_evolution: bool = False,
    fill_missing_columns_in_df: bool = True,
    glue_table_settings: GlueTableSettings | None = None,
) -> None:
    """
    Insert into Athena Iceberg table using INSERT INTO ... SELECT. Will create Iceberg table if it does not exist.

    Creates temporary external table, writes staged files and inserts via INSERT INTO ... SELECT.

    Parameters
    ----------
    df
        Pandas DataFrame.
    database
        AWS Glue/Athena database name - It is only the origin database from where the query will be launched.
        You can still using and mixing several databases writing the full table name within the sql
        (e.g. `database.table`).
    table
        AWS Glue/Athena table name.
    temp_path
        Amazon S3 location to store temporary results. Workgroup config will be used if not provided.
    index
        Should consider the DataFrame index as a column?.
    table_location
        Amazon S3 location for the table. Will only be used to create a new table if it does not exist.
    partition_cols
        List of column names that will be used to create partitions, including support for transform
        functions (e.g. "day(ts)").

        https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg-creating-tables.html#querying-iceberg-partitioning
    merge_cols
        List of column names that will be used for conditional inserts and updates.

        https://docs.aws.amazon.com/athena/latest/ug/merge-into-statement.html
    merge_condition
        The condition to be used in the MERGE INTO statement. Valid values: ['update', 'ignore'].
        Default is ``update``.
    merge_match_nulls
        Instruct whether to have nulls in the merge condition match other nulls.
    keep_files
        Whether staging files produced by Athena are retained. Default is ``True``.
    data_source
        Data Source / Catalog name. If None, 'AwsDataCatalog' will be used by default.
    s3_output
        Amazon S3 path used for query execution.
    workgroup
        Athena workgroup. Primary by default.
    mode
        ``append`` (default), ``overwrite``, ``overwrite_partitions``.
    encryption
        Valid values: [None, 'SSE_S3', 'SSE_KMS']. Notice: 'CSE_KMS' is not supported.
    kms_key
        For SSE-KMS, this is the KMS key ARN or ID.
    boto3_session
        The default boto3 session will be used if **boto3_session** receive ``None``.
    pyarrow_additional_kwargs
        Additional parameters forwarded to pyarrow.
        e.g. pyarrow_additional_kwargs={'coerce_timestamps': 'ns', 'use_deprecated_int96_timestamps': False,
        'allow_truncated_timestamps'=False}
    s3_additional_kwargs
        Forwarded to botocore requests.
        e.g. s3_additional_kwargs={'RequestPayer': 'requester'}
    additional_table_properties
        Additional table properties.
        e.g. additional_table_properties={'write_target_data_file_size_bytes': '536870912'}

        https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg-creating-tables.html#querying-iceberg-table-properties
    dtype
        Dictionary of columns names and Athena/Glue types to be casted.
        Useful when you have columns with undetermined or mixed data types.
        e.g. {'col name': 'bigint', 'col2 name': 'int'}
    catalog_id
        The ID of the Data Catalog from which to retrieve Databases.
        If none is provided, the AWS account ID is used by default.
    schema_evolution
        If ``True`` allows schema evolution for new columns or changes in column types.
        Columns missing from the DataFrame that are present in the Iceberg schema
        will throw an error unless ``fill_missing_columns_in_df`` is set to ``True``.
        Default is ``False``.
    fill_missing_columns_in_df
        If ``True``, fill columns that was missing in the DataFrame with ``NULL`` values.
        Default is ``True``.
    columns_comments
        Glue/Athena catalog: Settings for writing to the Glue table.
        Currently only the 'columns_comments' attribute is supported for this function.
        Columns comments can only be added with this function when creating a new table.

    Examples
    --------
    Insert into an existing Iceberg table

    >>> import awswrangler as wr
    >>> import pandas as pd
    >>> wr.athena.to_iceberg(
    ...     df=pd.DataFrame({'col': [1, 2, 3]}),
    ...     database='my_database',
    ...     table='my_table',
    ...     temp_path='s3://bucket/temp/',
    ... )

    Create Iceberg table and insert data (table doesn't exist, requires table_location)

    >>> import awswrangler as wr
    >>> import pandas as pd
    >>> wr.athena.to_iceberg(
    ...     df=pd.DataFrame({'col': [1, 2, 3]}),
    ...     database='my_database',
    ...     table='my_table2',
    ...     table_location='s3://bucket/my_table2/',
    ...     temp_path='s3://bucket/temp/',
    ... )

    """
    wg_config: _WorkGroupConfig = _get_workgroup_config(session=boto3_session, workgroup=workgroup)
    temp_table: str = f"temp_table_{uuid.uuid4().hex}"

    _validate_args(
        df=df,
        temp_path=temp_path,
        wg_config=wg_config,
        mode=mode,
        partition_cols=partition_cols,
        merge_cols=merge_cols,
        merge_condition=merge_condition,
    )

    glue_table_settings = glue_table_settings if glue_table_settings else {}

    try:
        # Create Iceberg table if it doesn't exist
        if not catalog.does_table_exist(
            database=database, table=table, boto3_session=boto3_session, catalog_id=catalog_id
        ):
            _create_iceberg_table(
                df=df,
                database=database,
                table=table,
                path=table_location,
                wg_config=wg_config,
                partition_cols=partition_cols,
                additional_table_properties=additional_table_properties,
                index=index,
                data_source=data_source,
                workgroup=workgroup,
                s3_output=s3_output,
                encryption=encryption,
                kms_key=kms_key,
                boto3_session=boto3_session,
                dtype=dtype,
                columns_comments=glue_table_settings.get("columns_comments"),
            )
        else:
            schema_differences, catalog_cols = _determine_differences(
                df=df,
                database=database,
                table=table,
                index=index,
                partition_cols=partition_cols,
                boto3_session=boto3_session,
                dtype=dtype,
                catalog_id=catalog_id,
                duckdb=wg_config.duckdb,
            )

            # Add missing columns to the DataFrame
            if fill_missing_columns_in_df and schema_differences["missing_columns"]:
                for col_name, col_type in schema_differences["missing_columns"].items():
                    pandas_type = _data_types.athena2pandas(col_type)
                    # astype(bytes) would turn the nulls into b"None"
                    df[col_name] = pd.Series(
                        None, index=df.index, dtype="object" if pandas_type == "bytes" else pandas_type
                    )
                # The filled columns only hold nulls, so their types can't be inferred from the data
                dtype = {**schema_differences["missing_columns"], **(dtype or {})}

                schema_differences["missing_columns"] = {}

                # Ensure that the ordering of the DF is the same as in the catalog.
                # This is required for the INSERT command to work.
                df = df[catalog_cols + [col_name for col_name, _ in schema_differences["new_columns"].items()]]

            if schema_evolution is False and any([schema_differences[x] for x in schema_differences]):  # type: ignore[literal-required]
                raise exceptions.InvalidArgumentValue(f"Schema change detected: {schema_differences}")

            _alter_iceberg_table(
                database=database,
                table=table,
                schema_changes=schema_differences,
                fill_missing_columns_in_df=fill_missing_columns_in_df,
                wg_config=wg_config,
                data_source=data_source,
                workgroup=workgroup,
                s3_output=s3_output,
                encryption=encryption,
                kms_key=kms_key,
                boto3_session=boto3_session,
            )

        # if mode == "overwrite_partitions", drop matched partitions
        if mode == "overwrite_partitions":
            delete_from_iceberg_table(
                df=df,
                database=database,
                table=table,
                merge_cols=partition_cols,  # type: ignore[arg-type]
                temp_path=temp_path,
                keep_files=False,
                data_source=data_source,
                workgroup=workgroup,
                s3_output=s3_output,
                encryption=encryption,
                kms_key=kms_key,
                boto3_session=boto3_session,
                s3_additional_kwargs=s3_additional_kwargs,
                catalog_id=catalog_id,
            )
        # if mode == "overwrite", delete whole data from table (but not table itself)
        elif mode == "overwrite":
            delete_sql_statement = f'DELETE FROM "{_escape_athena_dml_identifier(table)}"'
            delete_query_execution_id: str = _start_query_execution(
                sql=delete_sql_statement,
                workgroup=workgroup,
                wg_config=wg_config,
                database=database,
                data_source=data_source,
                s3_output=s3_output,
                encryption=encryption,
                kms_key=kms_key,
                boto3_session=boto3_session,
            )
            wait_query(query_execution_id=delete_query_execution_id, boto3_session=boto3_session)

        # Create temporary external table, write the results
        s3.to_parquet(
            df=df,
            path=temp_path or wg_config.s3_output,
            index=index,
            dataset=True,
            database=database,
            table=temp_table,
            boto3_session=boto3_session,
            s3_additional_kwargs=s3_additional_kwargs,
            pyarrow_additional_kwargs=pyarrow_additional_kwargs,
            dtype=dtype,
            catalog_id=catalog_id,
            glue_table_settings=glue_table_settings,
        )

        _merge_iceberg(
            df=df,
            database=database,
            table=table,
            source_table=temp_table,
            wg_config=wg_config,
            merge_cols=merge_cols,
            merge_condition=merge_condition,
            merge_match_nulls=merge_match_nulls,
            partition_cols=partition_cols,
            kms_key=kms_key,
            boto3_session=boto3_session,
            s3_output=s3_output,
            workgroup=workgroup,
            encryption=encryption,
            data_source=data_source,
        )

    except Exception as ex:
        _logger.error(ex)

        raise
    finally:
        catalog.delete_table_if_exists(
            database=database, table=temp_table, boto3_session=boto3_session, catalog_id=catalog_id
        )

        if keep_files is False:
            s3.delete_objects(
                path=temp_path or wg_config.s3_output,  # type: ignore[arg-type]
                boto3_session=boto3_session,
                s3_additional_kwargs=s3_additional_kwargs,
            )


@apply_configs
@_utils.validate_distributed_kwargs(
    unsupported_kwargs=["boto3_session", "s3_additional_kwargs"],
)
def delete_from_iceberg_table(
    df: pd.DataFrame,
    database: str,
    table: str,
    merge_cols: list[str],
    temp_path: str | None = None,
    keep_files: bool = True,
    data_source: str | None = None,
    s3_output: str | None = None,
    workgroup: str = "primary",
    encryption: str | None = None,
    kms_key: str | None = None,
    dtype: dict[str, str] | None = None,
    boto3_session: boto3.Session | None = None,
    s3_additional_kwargs: dict[str, Any] | None = None,
    catalog_id: str | None = None,
) -> None:
    """
    Delete rows from an Iceberg table.

    Creates temporary external table, writes staged files and then deletes any rows which match the contents of the temporary table.

    Parameters
    ----------
    df
        Pandas DataFrame containing the IDs of rows that are to be deleted from the Iceberg table.
    database
        Database name.
    table
        Table name.
    merge_cols
        List of columns to be used to determine which rows of the Iceberg table should be deleted.
        Iceberg partition transforms ``year``, ``month``, ``day``, ``hour`` and ``truncate``
        (e.g. ``day(ts)``) are also accepted and are compared using Iceberg's transform semantics.

        `MERGE INTO <https://docs.aws.amazon.com/athena/latest/ug/merge-into-statement.html>`_
    temp_path
        S3 path to temporarily store the DataFrame.
    keep_files
        Whether staging files produced by Athena are retained. ``True`` by default.
    data_source
        The AWS KMS key ID or alias used to encrypt the data.
    s3_output
        Amazon S3 path used for query execution.
    workgroup
        Athena workgroup name.
    encryption
        Valid values: [``None``, ``"SSE_S3"``, ``"SSE_KMS"``]. Notice: ``"CSE_KMS"`` is not supported.
    kms_key
        For SSE-KMS, this is the KMS key ARN or ID.
    dtype
        Dictionary of columns names and Athena/Glue types to be casted.
        Useful when you have columns with undetermined or mixed data types.
        (e.g. {'col name': 'bigint', 'col2 name': 'int'})
    boto3_session
        The default boto3 session will be used if **boto3_session** receive ``None``.
    s3_additional_kwargs
        Forwarded to botocore requests.
        e.g. ```s3_additional_kwargs={"RequestPayer": "requester"}```
    catalog_id
        The ID of the Data Catalog which contains the database and table.
        If none is provided, the AWS account ID is used by default.

    Examples
    --------
    >>> import awswrangler as wr
    >>> import pandas as pd
    >>> df = pd.DataFrame({"id": [1, 2, 3], "col": ["foo", "bar", "baz"]})
    >>> wr.athena.to_iceberg(
    ...     df=df,
    ...     database="my_database",
    ...     table="my_table",
    ...     temp_path="s3://bucket/temp/",
    ... )
    >>> df_delete = pd.DataFrame({"id": [1, 3]})
    >>> wr.athena.delete_from_iceberg_table(
    ...     df=df_delete,
    ...     database="my_database",
    ...     table="my_table",
    ...     merge_cols=["id"],
    ... )
    >>> wr.athena.read_sql_table(table="my_table", database="my_database")
        id  col
    0   2   bar
    """
    if df.empty is True:
        raise exceptions.EmptyDataFrame("DataFrame cannot be empty.")

    if not merge_cols:
        raise exceptions.InvalidArgumentValue("Merge columns must be specified.")

    wg_config: _WorkGroupConfig = _get_workgroup_config(session=boto3_session, workgroup=workgroup)
    temp_table: str = f"temp_table_{uuid.uuid4().hex}"

    if not temp_path and not wg_config.s3_output:
        raise exceptions.InvalidArgumentCombination(
            "Either path or workgroup path must be specified to store the temporary results."
        )

    if not catalog.does_table_exist(database=database, table=table, boto3_session=boto3_session, catalog_id=catalog_id):
        raise exceptions.InvalidTable(f"Table {table} does not exist in database {database}.")

    parsed_cols = [_parse_partition_transform(col) for col in merge_cols]
    has_transforms = any(transform is not None for transform, _, _ in parsed_cols)
    column_types: dict[str, str] | None = None
    if any(transform == "truncate" for transform, _, _ in parsed_cols):
        column_types = catalog.get_table_types(
            database=database, table=table, boto3_session=boto3_session, catalog_id=catalog_id
        )
    if has_transforms:
        # Fail on unsupported transforms before anything is written to S3
        for col in merge_cols:
            _partition_transform_to_sql(col, alias="target", column_types=column_types)

    source_cols = list(dict.fromkeys(source_col for _, _, source_col in parsed_cols))
    missing_cols = [col for col in source_cols if col not in df.columns]
    if missing_cols:
        raise exceptions.InvalidArgumentValue(
            f"Columns {missing_cols} referenced by merge_cols are not in the DataFrame."
        )
    df = df[source_cols].drop_duplicates(ignore_index=True)

    try:
        # Create temporary external table, write the results
        s3.to_parquet(
            df=df,
            path=temp_path or wg_config.s3_output,
            dataset=True,
            database=database,
            table=temp_table,
            boto3_session=boto3_session,
            s3_additional_kwargs=s3_additional_kwargs,
            catalog_id=catalog_id,
            dtype=dtype,
            index=False,
        )

        esc_database = _escape_athena_dml_identifier(database)
        esc_table = _escape_athena_dml_identifier(table)
        esc_temp_table = _escape_athena_dml_identifier(temp_table)
        if has_transforms:
            # Compare transformed values, and deduplicate them so each target row matches one source row
            source_exprs = [
                f'{_partition_transform_to_sql(col, alias=None, column_types=column_types)} AS "p{i}"'
                for i, col in enumerate(merge_cols)
            ]
            source_sql = f'(SELECT DISTINCT {", ".join(source_exprs)} FROM "{esc_database}"."{esc_temp_table}")'
            on_clause = " AND ".join(
                f'{_partition_transform_to_sql(col, alias="target", column_types=column_types)} = source."p{i}"'
                for i, col in enumerate(merge_cols)
            )
        else:
            esc_merge_cols = [_escape_athena_dml_identifier(x) for x in merge_cols]
            source_sql = f'"{esc_database}"."{esc_temp_table}"'
            on_clause = " AND ".join([f'target."{x}" = source."{x}"' for x in esc_merge_cols])
        sql_statement = f"""
            MERGE INTO "{esc_database}"."{esc_table}" target
            USING {source_sql} source
            ON {on_clause}
            WHEN MATCHED THEN
                DELETE
        """

        query_execution_id: str = _start_query_execution(
            sql=sql_statement,
            workgroup=workgroup,
            wg_config=wg_config,
            database=database,
            data_source=data_source,
            s3_output=s3_output,
            encryption=encryption,
            kms_key=kms_key,
            boto3_session=boto3_session,
        )
        wait_query(query_execution_id=query_execution_id, boto3_session=boto3_session)

    except Exception as ex:
        _logger.error(ex)

        raise

    finally:
        catalog.delete_table_if_exists(
            database=database, table=temp_table, boto3_session=boto3_session, catalog_id=catalog_id
        )

        if keep_files is False:
            s3.delete_objects(
                path=temp_path or wg_config.s3_output,  # type: ignore[arg-type]
                boto3_session=boto3_session,
                s3_additional_kwargs=s3_additional_kwargs,
            )
