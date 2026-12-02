"""Read Athena DuckDB query results with the ``GetQueryResultStream`` API."""

from __future__ import annotations

import contextlib
import json
import logging
import uuid
from typing import Any, Iterator

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
from typing_extensions import Literal

from awswrangler import _data_types, _utils, exceptions
from awswrangler._arrow import _table_to_df
from awswrangler.athena._utils import _apply_query_metadata, _QueryMetadata

_logger: logging.Logger = logging.getLogger(__name__)

_ARROW_STREAM_CONTENT_TYPE = "application/vnd.apache.arrow.stream"
_EXTENSION_NAME_KEY = b"ARROW:extension:name"
_EXTENSION_METADATA_KEY = b"ARROW:extension:metadata"

# When iterating with chunksize=True, record batches (2048 rows each from Athena DuckDB) are coalesced
# into DataFrames of roughly this size to avoid producing a very large number of tiny DataFrames.
_CHUNK_TARGET_BYTES = 128 * 1024 * 1024


def _child_types(data_type: pa.DataType) -> list[pa.DataType]:
    if pa.types.is_list(data_type) or pa.types.is_large_list(data_type) or pa.types.is_fixed_size_list(data_type):
        return [data_type.value_type]
    if pa.types.is_map(data_type):
        return [data_type.key_type, data_type.item_type]
    if pa.types.is_struct(data_type):
        return [data_type.field(i).type for i in range(data_type.num_fields)]
    return []


def _needs_normalization(data_type: pa.DataType) -> bool:
    if isinstance(data_type, pa.BaseExtensionType):
        return True
    return any(_needs_normalization(child_type) for child_type in _child_types(data_type))


def _hugeint_to_decimal(storage: pa.Array) -> pa.Array:
    # DuckDB HUGEINT is a 128-bit little-endian two's complement integer, the same layout as decimal128,
    # so the buffers can be reinterpreted without copying.
    return pa.Array.from_buffers(
        pa.decimal128(38, 0), len(storage), storage.buffers(), null_count=storage.null_count, offset=storage.offset
    )


def _normalize_extension(arr: pa.Array, extension_name: str, opaque_type_name: str | None) -> pa.Array:
    storage: pa.Array = arr.storage if isinstance(arr.type, pa.BaseExtensionType) else arr
    if extension_name == "arrow.bool8":
        return pc.not_equal(storage, 0)
    if extension_name == "arrow.uuid":
        return pa.array([None if b is None else str(uuid.UUID(bytes=b)) for b in storage.to_pylist()], type=pa.string())
    if extension_name == "arrow.opaque" and opaque_type_name == "hugeint":
        return _hugeint_to_decimal(storage)
    # arrow.json is backed by strings, other opaque DuckDB types (e.g. UHUGEINT, BIGNUM, BIT,
    # TIME WITH TIME ZONE) are returned with their raw storage
    return storage


def _normalize_array(arr: pa.Array) -> pa.Array:
    """Convert Arrow extension types produced by Athena DuckDB into types that convert cleanly to pandas."""
    data_type = arr.type
    if not _needs_normalization(data_type):
        return arr
    if isinstance(data_type, pa.BaseExtensionType):
        return _normalize_extension(arr, data_type.extension_name, getattr(data_type, "type_name", None))
    if pa.types.is_struct(data_type):
        children = [_normalize_array(arr.field(i)) for i in range(data_type.num_fields)]
        fields = [
            pa.field(data_type.field(i).name, child.type, nullable=data_type.field(i).nullable)
            for i, child in enumerate(children)
        ]
        return pa.StructArray.from_arrays(children, fields=fields, mask=arr.is_null())
    return _normalize_list_like_array(arr)


def _normalize_list_like_array(arr: pa.Array) -> pa.Array:
    data_type = arr.type
    values = _normalize_array(arr.values)
    if pa.types.is_map(data_type):
        new_type: pa.DataType = pa.map_(values.type.field(0).type, values.type.field(1).type)
    else:
        value_field = pa.field(data_type.value_field.name, values.type, nullable=data_type.value_field.nullable)
        if pa.types.is_fixed_size_list(data_type):
            new_type = pa.list_(value_field, data_type.list_size)
        elif pa.types.is_large_list(data_type):
            new_type = pa.large_list(value_field)
        else:
            new_type = pa.list_(value_field)
    validity_and_offsets_buffers = arr.buffers()[: 1 if pa.types.is_fixed_size_list(data_type) else 2]
    return pa.Array.from_buffers(new_type, len(arr), validity_and_offsets_buffers, offset=arr.offset, children=[values])


def _unregistered_extension(field: pa.Field) -> tuple[str, str | None] | None:
    """Detect extension types that the installed pyarrow does not know about and returned as storage."""
    metadata = field.metadata or {}
    if _EXTENSION_NAME_KEY not in metadata:
        return None
    extension_name = metadata[_EXTENSION_NAME_KEY].decode()
    opaque_type_name: str | None = None
    if extension_name == "arrow.opaque" and _EXTENSION_METADATA_KEY in metadata:
        try:
            opaque_type_name = json.loads(metadata[_EXTENSION_METADATA_KEY]).get("type_name")
        except ValueError:
            opaque_type_name = None
    return extension_name, opaque_type_name


def _normalize_batch(batch: pa.RecordBatch) -> pa.RecordBatch:
    columns: list[pa.Array] = []
    fields: list[pa.Field] = []
    changed = False
    for field, column in zip(batch.schema, batch.columns):
        unregistered = _unregistered_extension(field)
        if unregistered is not None:
            new_column = _normalize_extension(column, *unregistered)
        else:
            new_column = _normalize_array(column)
        new_field = field
        if new_column is not column:
            changed = True
            new_field = pa.field(field.name, new_column.type, nullable=field.nullable)
        columns.append(new_column)
        fields.append(new_field)
    if not changed:
        return batch
    return pa.RecordBatch.from_arrays(columns, schema=pa.schema(fields, metadata=batch.schema.metadata))


def _normalize_schema(schema: pa.Schema) -> pa.Schema:
    empty = pa.RecordBatch.from_arrays([pa.nulls(0, type=f.type) for f in schema], schema=schema)
    return _normalize_batch(empty).schema


def _to_df(
    batches: list[pa.RecordBatch],
    schema: pa.Schema,
    query_metadata: _QueryMetadata,
    to_pandas_kwargs: dict[str, Any],
    categories: list[str] | None,
) -> pd.DataFrame:
    table = pa.Table.from_batches(batches, schema=schema)
    for column_name in categories or []:
        if column_name in table.column_names:
            column_index = table.column_names.index(column_name)
            table = table.set_column(column_index, column_name, table[column_name].dictionary_encode())
    df = _table_to_df(table, kwargs=to_pandas_kwargs)
    return _apply_query_metadata(df=df, query_metadata=query_metadata)


@contextlib.contextmanager
def _open_result_stream(
    query_execution_id: str, boto3_session: boto3.Session | None
) -> Iterator[pa.RecordBatchStreamReader]:
    client_athena: Any = _utils.client(service_name="athena", session=boto3_session)
    response = client_athena.get_query_result_stream(QueryExecutionId=query_execution_id)
    body = response["Body"]
    try:
        content_type: str | None = response.get("ContentType")
        if content_type and not content_type.startswith(_ARROW_STREAM_CONTENT_TYPE):
            raise exceptions.UnsupportedType(
                f"Unexpected content type {content_type!r} returned by GetQueryResultStream, "
                f"expected {_ARROW_STREAM_CONTENT_TYPE!r}."
            )
        yield pa.ipc.open_stream(body)
    finally:
        body.close()


def _iter_dataframes(
    reader: pa.RecordBatchStreamReader,
    schema: pa.Schema,
    query_metadata: _QueryMetadata,
    to_pandas_kwargs: dict[str, Any],
    categories: list[str] | None,
    chunksize: int | None,
) -> Iterator[pd.DataFrame]:
    pending: list[pa.RecordBatch] = []
    pending_rows = 0
    pending_bytes = 0
    yielded = False
    for raw_batch in reader:
        batch = _normalize_batch(raw_batch)
        if chunksize is None:
            pending.append(batch)
            pending_bytes += batch.nbytes
            if pending_bytes >= _CHUNK_TARGET_BYTES:
                yield _to_df(pending, schema, query_metadata, to_pandas_kwargs, categories)
                yielded = True
                pending, pending_bytes = [], 0
            continue
        offset = 0
        while offset < batch.num_rows:
            take = min(chunksize - pending_rows, batch.num_rows - offset)
            pending.append(batch.slice(offset, take))
            pending_rows += take
            offset += take
            if pending_rows == chunksize:
                yield _to_df(pending, schema, query_metadata, to_pandas_kwargs, categories)
                yielded = True
                pending, pending_rows = [], 0
    if pending or not yielded:
        # Always produce at least one (possibly empty, but typed) DataFrame
        yield _to_df(pending, schema, query_metadata, to_pandas_kwargs, categories)


def _fetch_stream_result(
    query_metadata: _QueryMetadata,
    chunksize: int | bool | None,
    use_threads: bool | int,
    boto3_session: boto3.Session | None,
    categories: list[str] | None = None,
    pyarrow_additional_kwargs: dict[str, Any] | None = None,
    dtype_backend: Literal["numpy_nullable", "pyarrow"] = "numpy_nullable",
) -> pd.DataFrame | Iterator[pd.DataFrame]:
    """Fetch Athena DuckDB query results as Arrow IPC with ``GetQueryResultStream``.

    If ``chunksize`` is an integer, DataFrames of exactly that many rows are yielded (except the last one).
    If ``chunksize`` is ``True``, record batches are coalesced into DataFrames of a size chosen for efficiency.
    """
    to_pandas_kwargs = _data_types.pyarrow2pandas_defaults(
        use_threads=use_threads, kwargs=pyarrow_additional_kwargs, dtype_backend=dtype_backend
    )
    _logger.debug("Reading results of %s with GetQueryResultStream", query_metadata.execution_id)

    if chunksize is None or chunksize is False:
        with _open_result_stream(query_metadata.execution_id, boto3_session) as reader:
            schema = _normalize_schema(reader.schema)
            batches = [_normalize_batch(b) for b in reader]
        return _to_df(batches, schema, query_metadata, to_pandas_kwargs, categories)

    rows_per_chunk: int | None = None if chunksize is True else int(chunksize)
    if rows_per_chunk is not None and rows_per_chunk < 1:
        raise exceptions.InvalidArgumentValue("chunksize must be a positive integer.")

    def _generator() -> Iterator[pd.DataFrame]:
        with _open_result_stream(query_metadata.execution_id, boto3_session) as reader:
            schema = _normalize_schema(reader.schema)
            yield from _iter_dataframes(reader, schema, query_metadata, to_pandas_kwargs, categories, rows_per_chunk)

    return _generator()
