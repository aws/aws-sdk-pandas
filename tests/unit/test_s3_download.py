from __future__ import annotations

import io
from typing import Any
from unittest.mock import Mock, patch

import pytest

import awswrangler as wr


class ShortWriter(io.RawIOBase):
    def __init__(self) -> None:
        self.data = bytearray()

    def write(self, data: Any) -> int:
        accepted = data[:3]
        self.data.extend(accepted)
        return len(accepted)


@pytest.mark.parametrize("content", [b"abcdefghijk", b"abc", b""])
def test_download_finishes_short_writes(content: bytes) -> None:
    destination = ShortWriter()
    source = io.BytesIO(content)
    with patch("awswrangler.s3._download.open_s3_object", return_value=source):
        wr.s3.download("s3://bucket/key", destination)
    assert destination.data == content
    assert source.closed
    assert not destination.closed


@pytest.mark.parametrize("count", [0, -1, 10, None])
def test_download_rejects_invalid_write_counts(count: int | None) -> None:
    destination = Mock(spec=io.RawIOBase)
    destination.write.side_effect = [2, count]
    source = io.BytesIO(b"abcde")
    with patch("awswrangler.s3._download.open_s3_object", return_value=source), pytest.raises(OSError):
        wr.s3.download("s3://bucket/key", destination)
    assert source.closed
    destination.close.assert_not_called()


def test_download_propagates_a_later_write_failure() -> None:
    destination = Mock()
    destination.write.side_effect = [2, OSError("disk full")]
    with patch("awswrangler.s3._download.open_s3_object", return_value=io.BytesIO(b"abcd")):
        with pytest.raises(OSError, match="disk full"):
            wr.s3.download("s3://bucket/key", destination)
    assert destination.write.call_args.args[0] == b"cd"


def test_download_reports_a_blocked_raw_stream() -> None:
    destination = Mock(spec=io.RawIOBase)
    destination.write.return_value = None
    with patch("awswrangler.s3._download.open_s3_object", return_value=io.BytesIO(b"abc")):
        with pytest.raises(BlockingIOError):
            wr.s3.download("s3://bucket/key", destination)
    destination.write.assert_called_once_with(b"abc")


def test_download_supports_a_sink_without_a_byte_count() -> None:
    destination = Mock()
    destination.write.return_value = None
    with patch("awswrangler.s3._download.open_s3_object", return_value=io.BytesIO(b"abc")):
        wr.s3.download("s3://bucket/key", destination)
    destination.write.assert_called_once_with(b"abc")
