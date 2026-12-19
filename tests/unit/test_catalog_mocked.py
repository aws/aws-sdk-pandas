from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

import awswrangler as wr


@pytest.fixture
def glue_client() -> MagicMock:
    client = MagicMock()
    client.get_paginator.return_value.paginate.return_value = iter([{"TableList": [{"Name": "t1"}]}])
    with patch("awswrangler.catalog._get._utils.client", return_value=client):
        yield client


@pytest.mark.parametrize(
    "kwargs",
    [
        {"name_contains": "a", "name_prefix": "b"},
        {"name_contains": "a", "name_suffix": "c"},
        {"name_contains": "a", "name_prefix": "b", "name_suffix": "c"},
    ],
)
def test_get_tables_contains_with_prefix_or_suffix_raises(glue_client: MagicMock, kwargs: dict[str, str]) -> None:
    with pytest.raises(wr.exceptions.InvalidArgumentCombination):
        list(wr.catalog.get_tables(database="db", **kwargs))


def test_get_tables_prefix_and_suffix(glue_client: MagicMock) -> None:
    tables = list(wr.catalog.get_tables(database="db", name_prefix="y", name_suffix="z"))
    assert tables == [{"Name": "t1"}]
    glue_client.get_paginator.return_value.paginate.assert_called_once_with(DatabaseName="db", Expression="y*z")
