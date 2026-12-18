"""Offline tests for S3 binary line reads through the SDK's file abstraction."""

from io import BytesIO
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from awswrangler.s3._fs import open_s3_object


class MemoryS3:
    exceptions = SimpleNamespace(NoSuchKey=KeyError)

    def __init__(self, data):
        self.data = data
        self.requests = 0
        self.bytes = 0

    def head_object(self, **kwargs):
        return {"ContentLength": len(self.data)}

    def get_object(self, **kwargs):
        start, end = map(int, kwargs["Range"].removeprefix("bytes=").split("-"))
        body = self.data[start : end + 1]
        self.requests += 1
        self.bytes += len(body)
        return {"Body": BytesIO(body)}


def reader(client, block, newline="\n"):
    return open_s3_object("s3://demo/data", mode="rb", s3_client=client, s3_block_size=block, newline=newline)


@pytest.mark.parametrize("data", [b"1234567\n" * 16384, b"X" * 65536 + b"\nlast"])
def test_download_once(data):
    client = MemoryS3(data)
    with reader(client, 16384) as f:
        assert list(f) == data.splitlines(keepends=True)
    print("size", len(data), "GETs", client.requests, "bytes", client.bytes)
    assert client.bytes == len(data)
    assert client.requests == (len(data) + 16383) // 16384


@pytest.mark.parametrize("block", [-1, 0])
def test_one_shot(block):
    client = MemoryS3(b"abc\nxyz")
    with reader(client, block) as f:
        fetch = f._fetch
        calls = 0

        def guarded(*args):
            nonlocal calls
            calls += 1
            assert calls < 8, "No progress after 7 fetches"
            return fetch(*args)

        with patch.object(f, "_fetch", side_effect=guarded):
            assert f.readline() == b"abc\n"
            assert f.readline() == b"xyz"
            assert f.readline() == b""
    assert client.requests == 1


@pytest.mark.parametrize("block", [3, 4, 13])
def test_limit_seek_and_eof(block):
    client = MemoryS3(b"alpha\nbeta\nxy")
    ref = BytesIO(client.data)
    with reader(client, block) as f:
        for pos in range(len(client.data) + 2):
            for limit in [0, 1, 3, 5, -1]:
                f.seek(pos)
                ref.seek(pos)
                assert f.readline(limit) == ref.readline(limit)
                assert f.tell() == ref.tell()


def test_split_crlf():
    client = MemoryS3(b"abc\r\ndef\nxyz")
    with reader(client, 4, "\r\n") as f:
        assert f.readline() == b"abc\r\n"
        assert f.readline() == b"def\nxyz"


@pytest.mark.parametrize("data", [b"", b"0123456789\nlast"])
def test_mixed_read_and_readline(data):
    ref = BytesIO(data)
    client = MemoryS3(data)
    with reader(client, 5) as f:
        assert f.read(3) == ref.read(3)
        assert f.readline() == ref.readline()
        assert f.read(1) == ref.read(1)
        assert f.readline() == ref.readline()
        assert f.readline() == b""


def test_failed_refill_preserves_read_position():
    client = MemoryS3(b"abcdefghijk\nnext\n")
    get = client.get_object

    def fail_second_range(**kwargs):
        if client.requests == 1:
            raise RuntimeError("failed range")
        return get(**kwargs)

    with reader(client, 4) as f:
        with patch.object(client, "get_object", side_effect=fail_second_range), pytest.raises(RuntimeError):
            f.readline()
        assert f.tell() == 0
        assert f.readline() == b"abcdefghijk\n"
        assert f.readline() == b"next\n"


def test_failed_one_shot_does_not_publish_empty_cache():
    client = MemoryS3(b"abc\nxyz")
    with reader(client, -1) as f:
        with patch.object(client, "get_object", side_effect=RuntimeError("failed range")), pytest.raises(RuntimeError):
            f.read(3)
        assert f.tell() == 0
        assert f.readline() == b"abc\n"
        assert f.readline() == b"xyz"
