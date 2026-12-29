"""Amazon S3 Download Module (PRIVATE)."""

from __future__ import annotations

import io
import logging
from pathlib import Path
from typing import Any, cast

import boto3

from awswrangler.s3._fs import open_s3_object

_logger: logging.Logger = logging.getLogger(__name__)


def _write_all(destination: Any, data: bytes) -> None:
    offset = 0
    view = memoryview(data)
    while offset < len(data):
        written = destination.write(data if offset == 0 else view[offset:])
        if written is None:
            # Some custom sinks accept the full payload without returning a count.
            # For raw streams None instead means the write would block.
            if offset == 0 and not isinstance(destination, io.RawIOBase):
                return
            raise BlockingIOError("Download destination would block")
        if type(written) is not int or not 0 < written <= len(data) - offset:
            raise OSError(f"Invalid write count from download destination: {written!r}")
        offset += written


def download(
    path: str,
    local_file: str | Path | Any,
    version_id: str | None = None,
    use_threads: bool | int = True,
    boto3_session: boto3.Session | None = None,
    s3_additional_kwargs: dict[str, Any] | None = None,
) -> None:
    """Download file from a received S3 path to local file.

    Note
    ----
    In case of `use_threads=True` the number of threads
    that will be spawned will be gotten from os.cpu_count().

    Parameters
    ----------
    path
        S3 path (e.g. ``s3://bucket/key0``).
    local_file
        A file-like object in binary mode or a path to local file (e.g. ``./local/path/to/key0``).
    version_id
        Version id of the object.
    use_threads
        True to enable concurrent requests, False to disable multiple threads.
        If enabled os.cpu_count() will be used as the max number of threads.
        If integer is provided, specified number is used.
    boto3_session
        Boto3 Session. The default boto3 session will be used if boto3_session receive None.
    s3_additional_kwargs
        Forward to botocore requests, only "SSECustomerAlgorithm", "SSECustomerKey" and "RequestPayer"
        arguments will be considered.

    Returns
    -------
        None

    Examples
    --------
    Downloading a file using a path to local file

    >>> import awswrangler as wr
    >>> wr.s3.download(path='s3://bucket/key', local_file='./key')

    Downloading a file using a file-like object

    >>> import awswrangler as wr
    >>> with open(file='./key', mode='wb') as local_f:
    >>>     wr.s3.download(path='s3://bucket/key', local_file=local_f)

    """
    _logger.debug("path: %s", path)
    with open_s3_object(
        path=path,
        mode="rb",
        use_threads=use_threads,
        version_id=version_id,
        s3_block_size=-1,  # One shot download
        s3_additional_kwargs=s3_additional_kwargs,
        boto3_session=boto3_session,
    ) as s3_f:
        if isinstance(local_file, str):
            _logger.debug("Downloading local_file: %s", local_file)
            with open(file=local_file, mode="wb") as local_f:
                local_f.write(cast(bytes, s3_f.read()))
        elif isinstance(local_file, Path):
            _logger.debug("Downloading local_file: %s", local_file)
            local_file.write_bytes(cast(bytes, s3_f.read()))
        else:
            _logger.debug("Downloading file-like object.")
            _write_all(local_file, cast(bytes, s3_f.read()))
