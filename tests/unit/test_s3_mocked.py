import ntpath
from unittest.mock import patch

import awswrangler as wr


def test_list_objects_matches_s3_keys_on_windows() -> None:
    # Exercise Windows path normalization on every CI platform.
    with patch("fnmatch.os", path=ntpath), patch("awswrangler.s3._list._utils.client") as client:
        client.return_value.get_paginator.return_value.paginate.return_value = [
            {"Contents": [{"Key": "data/a/part.CSV"}, {"Key": r"data/b\part.csv"}]},
            {"Contents": [{"Key": "data/c/part.csv"}]},
        ]
        assert wr.s3.list_objects("s3://bucket/data/*/part.csv") == ["s3://bucket/data/c/part.csv"]


def test_list_directories_preserves_case_in_character_ranges() -> None:
    with patch("fnmatch.os", path=ntpath), patch("awswrangler.s3._list._utils.client") as client:
        client.return_value.get_paginator.return_value.paginate.return_value = [
            {"CommonPrefixes": [{"Prefix": "data/Run/"}, {"Prefix": "data/run/"}]}
        ]
        assert wr.s3.list_directories("s3://bucket/data/[A-Z]*/") == ["s3://bucket/data/Run/"]
