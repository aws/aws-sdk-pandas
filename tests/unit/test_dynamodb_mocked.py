from __future__ import annotations

import boto3
import pytest
from boto3.dynamodb.conditions import Attr, Key
from moto import mock_aws

import awswrangler as wr


@pytest.mark.parametrize("use_key_object", [False, True])
@mock_aws
def test_read_items_preserves_caller_placeholders(use_key_object: bool) -> None:
    session = boto3.Session(region_name="us-east-1")
    table = session.resource("dynamodb").create_table(
        TableName="items",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    table.put_item(Item={"pk": "first", "sk": "a", "state": "ready"})
    table.put_item(Item={"pk": "first", "sk": "b", "state": "pending"})

    # The string expression uses the same aliases that the other expression
    # would normally generate for its first attribute and value.
    items = wr.dynamodb.read_items(
        table_name="items",
        key_condition_expression=Key("pk").eq("first") if use_key_object else "#n0 = :v0",
        filter_expression="#kn0 = :kv0" if use_key_object else Attr("state").eq("ready"),
        expression_attribute_names={"#kn0": "state"} if use_key_object else {"#n0": "pk"},
        expression_attribute_values={":kv0": "ready"} if use_key_object else {":v0": "first"},
        as_dataframe=False,
        boto3_session=session,
    )

    assert items == [{"pk": "first", "sk": "a", "state": "ready"}]
