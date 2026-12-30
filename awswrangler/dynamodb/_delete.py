"""Amazon DynamoDB Delete Module (PRIVATE)."""

from __future__ import annotations

import logging
from typing import Any

import boto3
from boto3.dynamodb.types import TypeSerializer

from awswrangler import _utils
from awswrangler._config import apply_configs

from ._utils import _TableBatchWriter, _validate_items

_logger: logging.Logger = logging.getLogger(__name__)


@apply_configs
def delete_items(
    items: list[dict[str, Any]],
    table_name: str,
    boto3_session: boto3.Session | None = None,
) -> None:
    """Delete specific items from a DynamoDB table by primary key.

    Parameters
    ----------
    items
        Dictionaries identifying the items to delete. Each dictionary must include
        the table's partition key and, if the table has one, its sort key.
        Non-key attributes are ignored.
    table_name
        Name of the Amazon DynamoDB table.
    boto3_session
        The default boto3 session will be used if **boto3_session** is ``None``.

    Examples
    --------
    Delete two orders from a table with ``customer_id`` as its partition key
    and ``order_id`` as its sort key. Other orders for the same customer remain.

    >>> import awswrangler as wr
    >>> wr.dynamodb.delete_items(
    ...     items=[
    ...         {"customer_id": "C1", "order_id": "O1"},
    ...         {"customer_id": "C1", "order_id": "O2"},
    ...     ],
    ...     table_name="orders",
    ... )
    """
    _logger.debug("Deleting items from DynamoDB table %s", table_name)

    dynamodb_client = _utils.client(service_name="dynamodb", session=boto3_session)
    serializer = TypeSerializer()

    key_schema = dynamodb_client.describe_table(TableName=table_name)["Table"]["KeySchema"]
    _validate_items(items=items, key_schema=key_schema)

    table_keys = [schema["AttributeName"] for schema in key_schema]

    with _TableBatchWriter(table_name, dynamodb_client) as writer:
        for item in items:
            writer.delete_item(
                key={key: serializer.serialize(item[key]) for key in table_keys},
            )
