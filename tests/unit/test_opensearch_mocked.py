from __future__ import annotations

import json
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

import awswrangler as wr
from awswrangler.opensearch import _utils

ENCRYPTION_POLICY = {
    "Rules": [{"ResourceType": "collection", "Resource": ["collection/my-*"]}],
    "AWSOwnedKey": True,
}
NETWORK_POLICY = [
    {
        "Rules": [{"ResourceType": "collection", "Resource": ["collection/my-*"]}],
        "SourceVPCEs": ["vpce-0123456789abcdef0"],
    }
]


@pytest.mark.parametrize(
    "custom",
    [
        {},
        {"encryption_policy": ENCRYPTION_POLICY},
        {"network_policy": NETWORK_POLICY},
        {"encryption_policy": ENCRYPTION_POLICY, "network_policy": NETWORK_POLICY},
    ],
)
def test_create_collection_security_policies(custom: dict[str, Any]) -> None:
    client = MagicMock()
    client.batch_get_collection.return_value = {"collectionDetails": [{"id": "abc", "status": "ACTIVE"}]}

    with patch("awswrangler._utils.client", return_value=client), patch.object(
        _utils, "_CREATE_COLLECTION_WAIT_POLLING_DELAY", 0
    ):
        collection = wr.opensearch.create_collection(name="my-collection", **custom)

    assert collection["id"] == "abc"
    created = {
        call.kwargs["type"]: json.loads(call.kwargs["policy"]) for call in client.create_security_policy.call_args_list
    }
    assert created == {
        "encryption": custom.get(
            "encryption_policy", _utils._get_default_encryption_policy("my-collection", kms_key_arn=None)
        ),
        "network": custom.get(
            "network_policy", _utils._get_default_network_policy("my-collection", vpc_endpoints=None)
        ),
    }
