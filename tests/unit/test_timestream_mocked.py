"""Mocked unit tests for awswrangler.timestream."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

import awswrangler as wr
from awswrangler import exceptions


def test_wait_batch_load_task_failed_raises_with_error_message() -> None:
    # ErrorMessage is a member of BatchLoadTaskDescription, not of the top-level response.
    client = MagicMock()
    client.describe_batch_load_task.return_value = {
        "BatchLoadTaskDescription": {
            "TaskId": "task-id",
            "TaskStatus": "FAILED",
            "ErrorMessage": "Data source bucket not found",
        }
    }
    with patch("awswrangler._utils.client", return_value=client):
        with pytest.raises(exceptions.TimestreamLoadError, match="Data source bucket not found"):
            wr.timestream.wait_batch_load_task(task_id="task-id", timestream_batch_load_wait_polling_delay=0)


def test_wait_batch_load_task_failed_without_error_message_still_raises() -> None:
    # ErrorMessage is optional in the response, so a failure without it must still raise TimestreamLoadError.
    client = MagicMock()
    client.describe_batch_load_task.return_value = {
        "BatchLoadTaskDescription": {
            "TaskId": "task-id",
            "TaskStatus": "FAILED",
        }
    }
    with patch("awswrangler._utils.client", return_value=client):
        with pytest.raises(exceptions.TimestreamLoadError):
            wr.timestream.wait_batch_load_task(task_id="task-id", timestream_batch_load_wait_polling_delay=0)


@pytest.mark.parametrize("chunked", [True, 2])
def test_unload_deletes_staged_files_after_iteration(chunked: bool | int) -> None:
    path = "s3://bucket/stage/"
    files = [f"{path}results/part.parquet", f"{path}metadata.json"]
    with patch("awswrangler.timestream._read.unload_to_files"), patch("awswrangler.timestream._read.s3") as s3:
        s3.list_objects.return_value = files
        s3.read_parquet.return_value = iter(["first", "second"])
        chunks = wr.timestream.unload(sql="SELECT 1", path=path, chunked=chunked, keep_files=False)
        s3.delete_objects.assert_not_called()
        iterator = iter(chunks)
        assert next(iterator) == "first"
        s3.delete_objects.assert_not_called()
        assert list(iterator) == ["second"]
        s3.delete_objects.assert_called_once()
        assert s3.delete_objects.call_args.kwargs["path"] == files


@pytest.mark.parametrize("keep_files", [True, False])
def test_unload_chunk_read_failure_respects_keep_files(keep_files: bool) -> None:
    with patch("awswrangler.timestream._read.unload_to_files"), patch("awswrangler.timestream._read.s3") as s3:
        s3.read_parquet.return_value = map(int, ["1", "invalid"])
        chunks = wr.timestream.unload(sql="SELECT 1", path="s3://bucket/stage/", chunked=True, keep_files=keep_files)
        s3.delete_objects.assert_not_called()
        with pytest.raises(ValueError, match="invalid literal"):
            list(chunks)
        if keep_files:
            s3.list_objects.assert_not_called()
            s3.delete_objects.assert_not_called()
        else:
            s3.delete_objects.assert_called_once()


@pytest.mark.parametrize("read_fails", [True, False])
def test_unload_chunk_cleanup_failure(read_fails: bool, caplog: pytest.LogCaptureFixture) -> None:
    with patch("awswrangler.timestream._read.unload_to_files"), patch("awswrangler.timestream._read.s3") as s3:
        s3.read_parquet.return_value = map(int, ["1", "invalid"] if read_fails else ["1"])
        s3.delete_objects.side_effect = OSError("cleanup failed")
        chunks = wr.timestream.unload(sql="SELECT 1", path="s3://bucket/stage/", chunked=True, keep_files=False)
        iterator = iter(chunks)
        assert next(iterator) == 1
        if read_fails:
            with pytest.raises(ValueError, match="invalid literal"):
                next(iterator)
            assert "OSError: cleanup failed" in caplog.text
        else:
            with pytest.raises(OSError, match="cleanup failed"):
                next(iterator)
        s3.delete_objects.assert_called_once()
