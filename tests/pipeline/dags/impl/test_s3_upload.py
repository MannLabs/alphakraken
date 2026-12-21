"""Unit tests for s3_upload.py."""

from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from airflow.sdk.exceptions import AirflowFailException
from botocore.exceptions import BotoCoreError, ClientError

from pipeline.dags.impl.s3_uploader_impl import (
    _get_key_prefix,
    _prepare_upload,
    _upload_files,
    upload_raw_file_to_s3,
)
from pipeline.lib.common.exceptions import S3UploadFailedException
from pipeline.lib.common.keys import DagContext, DagParams
from shared.domain.raw_files import BackupStatus
from tests.shared.factories import raw_file


def test_s3_upload_failed_exception_is_airflow_fail_exception() -> None:
    """Test S3UploadFailedException inherits from AirflowFailException."""
    exception = S3UploadFailedException("test error")

    assert isinstance(exception, AirflowFailException)


@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_upload_config")
def test_upload_raw_file_to_s3_should_raise_when_region_not_configured(
    mock_get_s3_config: MagicMock,
) -> None:
    """Test upload_raw_file_to_s3 raises when region is not configured."""
    mock_get_s3_config.return_value = {"region": None, "bucket_prefix": "test-prefix"}
    ti = MagicMock()
    kwargs = {DagContext.PARAMS: {DagParams.RAW_FILE_ID: "test.raw"}}

    with pytest.raises(
        S3UploadFailedException,
        match="S3 backup enabled but region or bucket_prefix not configured",
    ):
        upload_raw_file_to_s3(ti, **kwargs)


@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_upload_config")
def test_upload_raw_file_to_s3_should_raise_when_bucket_prefix_not_configured(
    mock_get_s3_config: MagicMock,
) -> None:
    """Test upload_raw_file_to_s3 raises when bucket_prefix is not configured."""
    mock_get_s3_config.return_value = {"region": "us-west-2", "bucket_prefix": None}
    ti = MagicMock()
    kwargs = {DagContext.PARAMS: {DagParams.RAW_FILE_ID: "test.raw"}}

    with pytest.raises(
        S3UploadFailedException,
        match="S3 backup enabled but region or bucket_prefix not configured",
    ):
        upload_raw_file_to_s3(ti, **kwargs)


@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_upload_config")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.s3_uploader_impl.normalize_bucket_name")
@patch("pipeline.dags.impl.s3_uploader_impl.get_transfer_config")
@patch("shared.db.raw_files.update")
@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_client")
@patch("pipeline.dags.impl.s3_uploader_impl.bucket_exists")
@patch("pipeline.dags.impl.s3_uploader_impl._prepare_upload")
@patch("pipeline.dags.impl.s3_uploader_impl._upload_files")
def test_upload_raw_file_to_s3_should_complete_successfully(  # noqa: PLR0913
    mock_upload_all: MagicMock,
    mock_prepare: MagicMock,
    mock_bucket_exists: MagicMock,
    _mock_get_s3_client: MagicMock,  # noqa: PT019
    mock_update: MagicMock,
    _mock_get_transfer_config: MagicMock,  # noqa: PT019
    mock_normalize_bucket: MagicMock,
    mock_get_raw_file: MagicMock,
    mock_get_s3_config: MagicMock,
) -> None:
    """Test upload_raw_file_to_s3 completes successfully with valid configuration."""
    mock_get_s3_config.return_value = {
        "region": "us-west-2",
        "bucket_prefix": "test-prefix",
    }
    mock_raw_file = MagicMock(project_id="PID1", instrument_id="instrument1", size=1000)
    mock_get_raw_file.return_value = mock_raw_file
    mock_normalize_bucket.return_value = "test-prefix-pid1"
    mock_bucket_exists.return_value = (True, "", "")
    mock_prepare.return_value = (
        {Path("/dst/file.raw"): ("file.raw", "etag123")},
        "",
    )

    ti = MagicMock()
    kwargs = {
        DagContext.PARAMS: {
            DagParams.RAW_FILE_ID: "test.raw",
            DagParams.INTERNAL_TARGET_FOLDER_PATH: "/dst",
        }
    }

    upload_raw_file_to_s3(ti, **kwargs)

    mock_get_raw_file.assert_called_once_with("test.raw", include_file_info=True)
    mock_update.assert_any_call(
        "test.raw", backup_status=BackupStatus.UPLOAD_IN_PROGRESS
    )
    mock_update.assert_any_call(
        "test.raw",
        backup_status=BackupStatus.UPLOAD_DONE,
        s3_upload_path="s3://test-prefix-pid1",
    )
    mock_upload_all.assert_called_once()


@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_upload_config")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.s3_uploader_impl.normalize_bucket_name")
@patch("pipeline.dags.impl.s3_uploader_impl.get_transfer_config")
@patch("shared.db.raw_files.update")
@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_client")
@patch("pipeline.dags.impl.s3_uploader_impl.bucket_exists")
@patch("pipeline.dags.impl.s3_uploader_impl._prepare_upload")
@patch("pipeline.dags.impl.s3_uploader_impl._upload_files")
def test_upload_raw_file_to_s3_should_include_key_prefix_in_s3_path(  # noqa: PLR0913
    _mock_upload_all: MagicMock,  # noqa: PT019
    mock_prepare: MagicMock,
    mock_bucket_exists: MagicMock,
    _mock_get_s3_client: MagicMock,  # noqa: PT019
    mock_update: MagicMock,
    _mock_get_transfer_config: MagicMock,  # noqa: PT019
    mock_normalize_bucket: MagicMock,
    mock_get_raw_file: MagicMock,
    mock_get_s3_config: MagicMock,
) -> None:
    """Test upload_raw_file_to_s3 includes key prefix in s3_upload_path."""
    mock_get_s3_config.return_value = {
        "region": "us-west-2",
        "bucket_prefix": "test-prefix",
    }
    mock_raw_file = MagicMock(
        project_id="_FALLBACK", instrument_id="instrument1", size=1000
    )
    mock_get_raw_file.return_value = mock_raw_file
    mock_normalize_bucket.return_value = "test-prefix-fallback"
    mock_bucket_exists.return_value = (True, "", "")
    mock_prepare.return_value = (
        {Path("/dst/file.raw"): ("instrument1/2025_01/file.raw", "etag123")},
        "instrument1/2025_01/",
    )

    ti = MagicMock()
    kwargs = {
        DagContext.PARAMS: {
            DagParams.RAW_FILE_ID: "test.raw",
            DagParams.INTERNAL_TARGET_FOLDER_PATH: "/dst",
        }
    }

    upload_raw_file_to_s3(ti, **kwargs)

    mock_update.assert_any_call(
        "test.raw",
        backup_status=BackupStatus.UPLOAD_DONE,
        s3_upload_path="s3://test-prefix-fallback/instrument1/2025_01/",
    )


@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_upload_config")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.s3_uploader_impl.normalize_bucket_name")
@patch("pipeline.dags.impl.s3_uploader_impl.get_transfer_config")
@patch("shared.db.raw_files.update")
@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_client")
@patch("pipeline.dags.impl.s3_uploader_impl.bucket_exists")
def test_upload_raw_file_to_s3_should_raise_when_bucket_not_accessible(
    mock_bucket_exists: MagicMock,
    _mock_get_s3_client: MagicMock,  # noqa: PT019
    mock_update: MagicMock,
    _mock_get_transfer_config: MagicMock,  # noqa: PT019
    mock_normalize_bucket: MagicMock,
    mock_get_raw_file: MagicMock,
    mock_get_s3_config: MagicMock,
) -> None:
    """Test upload_raw_file_to_s3 raises when bucket is not accessible (non-404 error)."""
    mock_get_s3_config.return_value = {
        "region": "us-west-2",
        "bucket_prefix": "test-prefix",
        "auto_create_buckets": True,
    }
    mock_raw_file = MagicMock(project_id="PID1", instrument_id="instrument1")
    mock_get_raw_file.return_value = mock_raw_file
    mock_normalize_bucket.return_value = "test-prefix-pid1"
    mock_bucket_exists.return_value = (False, "Cannot access bucket", "403")

    ti = MagicMock()
    kwargs = {
        DagContext.PARAMS: {
            DagParams.RAW_FILE_ID: "test.raw",
            DagParams.INTERNAL_TARGET_FOLDER_PATH: "/dst",
        }
    }

    with pytest.raises(S3UploadFailedException, match="Cannot access bucket"):
        upload_raw_file_to_s3(ti, **kwargs)

    mock_update.assert_called_once_with(
        "test.raw", backup_status=BackupStatus.UPLOAD_IN_PROGRESS
    )


@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_upload_config")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.s3_uploader_impl.normalize_bucket_name")
@patch("pipeline.dags.impl.s3_uploader_impl.get_transfer_config")
@patch("shared.db.raw_files.update")
@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_client")
@patch("pipeline.dags.impl.s3_uploader_impl.bucket_exists")
@patch("pipeline.dags.impl.s3_uploader_impl._prepare_upload")
@patch("pipeline.dags.impl.s3_uploader_impl._upload_files")
def test_upload_raw_file_to_s3_should_raise_on_boto_error(  # noqa: PLR0913
    mock_upload_all: MagicMock,
    mock_prepare: MagicMock,
    mock_bucket_exists: MagicMock,
    _mock_get_s3_client: MagicMock,  # noqa: PT019
    _mock_update: MagicMock,  # noqa: PT019
    _mock_get_transfer_config: MagicMock,  # noqa: PT019
    mock_normalize_bucket: MagicMock,
    mock_get_raw_file: MagicMock,
    mock_get_s3_config: MagicMock,
) -> None:
    """Test upload_raw_file_to_s3 raises S3UploadFailedException on BotoCoreError."""
    mock_get_s3_config.return_value = {
        "region": "us-west-2",
        "bucket_prefix": "test-prefix",
    }
    mock_raw_file = MagicMock(project_id="PID1", instrument_id="instrument1")
    mock_get_raw_file.return_value = mock_raw_file
    mock_normalize_bucket.return_value = "test-prefix-pid1"
    mock_bucket_exists.return_value = (True, "", "")
    mock_prepare.return_value = (
        {Path("/dst/file.raw"): ("file.raw", "etag123")},
        "",
    )
    mock_upload_all.side_effect = BotoCoreError()

    ti = MagicMock()
    kwargs = {
        DagContext.PARAMS: {
            DagParams.RAW_FILE_ID: "test.raw",
            DagParams.INTERNAL_TARGET_FOLDER_PATH: "/dst",
        }
    }

    with pytest.raises(
        S3UploadFailedException, match="S3 upload failed for test.raw: BotoCoreError"
    ):
        upload_raw_file_to_s3(ti, **kwargs)


@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_upload_config")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.s3_uploader_impl.normalize_bucket_name")
@patch("pipeline.dags.impl.s3_uploader_impl.get_transfer_config")
@patch("shared.db.raw_files.update")
@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_client")
@patch("pipeline.dags.impl.s3_uploader_impl.bucket_exists")
@patch("pipeline.dags.impl.s3_uploader_impl._prepare_upload")
@patch("pipeline.dags.impl.s3_uploader_impl._upload_files")
def test_upload_raw_file_to_s3_should_raise_on_client_error(  # noqa: PLR0913
    mock_upload_all: MagicMock,
    mock_prepare: MagicMock,
    mock_bucket_exists: MagicMock,
    _mock_get_s3_client: MagicMock,  # noqa: PT019
    _mock_update: MagicMock,  # noqa: PT019
    _mock_get_transfer_config: MagicMock,  # noqa: PT019
    mock_normalize_bucket: MagicMock,
    mock_get_raw_file: MagicMock,
    mock_get_s3_config: MagicMock,
) -> None:
    """Test upload_raw_file_to_s3 raises S3UploadFailedException on ClientError."""
    mock_get_s3_config.return_value = {
        "region": "us-west-2",
        "bucket_prefix": "test-prefix",
    }
    mock_raw_file = MagicMock(project_id="PID1", instrument_id="instrument1")
    mock_get_raw_file.return_value = mock_raw_file
    mock_normalize_bucket.return_value = "test-prefix-pid1"
    mock_bucket_exists.return_value = (True, "", "")
    mock_prepare.return_value = (
        {Path("/dst/file.raw"): ("file.raw", "etag123")},
        "",
    )
    mock_upload_all.side_effect = ClientError(
        {"Error": {"Code": "500"}}, "upload_fileobj"
    )

    ti = MagicMock()
    kwargs = {
        DagContext.PARAMS: {
            DagParams.RAW_FILE_ID: "test.raw",
            DagParams.INTERNAL_TARGET_FOLDER_PATH: "/dst",
        }
    }

    with pytest.raises(
        S3UploadFailedException, match="S3 upload failed for test.raw: ClientError"
    ):
        upload_raw_file_to_s3(ti, **kwargs)


@patch("pipeline.dags.impl.s3_uploader_impl._get_key_prefix")
def test_prepare_upload_should_create_correct_mapping(
    mock_get_key_prefix: MagicMock,
) -> None:
    """Test _prepare_upload creates correct file paths to S3 key mapping."""
    mock_get_key_prefix.return_value = "prefix/"

    mock_raw_file = raw_file(
        file_info={
            "file1.d/analysis.tdf": ("hash1", 123, "etag1"),
            "file1.d/1234.m/file.txt": ("hash2", 1234, "etag2"),
        }
    )
    target_folder_path = Path("/dst/backup")

    result, key_prefix = _prepare_upload(mock_raw_file, target_folder_path)

    assert key_prefix == "prefix/"
    assert result == {
        Path("/dst/backup/file1.d/analysis.tdf"): (
            "prefix/file1.d/analysis.tdf",
            "etag1",
        ),
        Path("/dst/backup/file1.d/1234.m/file.txt"): (
            "prefix/file1.d/1234.m/file.txt",
            "etag2",
        ),
    }


@pytest.mark.parametrize(
    "file_info_item",
    [(123.0, "hash1"), (123.0, "hash1", None)],
    ids=["no_etag", "etag_none"],
)
@patch("pipeline.dags.impl.s3_uploader_impl._get_key_prefix")
def test_prepare_upload_should_raise_when_etag_is_missing(
    mock_get_key_prefix: MagicMock,
    file_info_item: tuple,
) -> None:
    """Test _prepare_upload raises for a file without etag."""
    mock_get_key_prefix.return_value = "prefix/"
    mock_raw_file = raw_file(file_info={"file1.raw": file_info_item})

    with pytest.raises(ValueError, match="No etag in file_info of file1.raw"):
        _prepare_upload(mock_raw_file, Path("/dst/backup"))


def test_get_key_prefix_should_return_empty_for_project_file() -> None:
    """Test _get_key_prefix returns empty string for file with project."""
    mock_raw_file = MagicMock()
    mock_raw_file.project_id = "PID1"
    mock_raw_file.instrument_id = "instrument1"
    mock_raw_file.id = "test.raw"

    result = _get_key_prefix(mock_raw_file)

    assert result == ""


@patch("pipeline.dags.impl.s3_uploader_impl.get_created_at_year_month")
def test_get_key_prefix_should_include_instrument_and_date_for_fallback(
    mock_get_year_month: MagicMock,
) -> None:
    """Test _get_key_prefix includes instrument and date for files without project."""
    mock_get_year_month.return_value = "2025_01"
    mock_raw_file = MagicMock()
    mock_raw_file.project_id = "_FALLBACK"
    mock_raw_file.has_project = False
    mock_raw_file.instrument_id = "instrument1"
    mock_raw_file.id = "test.raw"

    result = _get_key_prefix(mock_raw_file)

    assert result == "instrument1/2025_01/"


@patch("pipeline.dags.impl.s3_uploader_impl.get_created_at_year_month")
def test_get_key_prefix_should_include_file_id_for_wiff_file(
    mock_get_year_month: MagicMock,
) -> None:
    """Test _get_key_prefix includes file ID for .wiff files."""
    mock_get_year_month.return_value = "2025_01"
    mock_raw_file = MagicMock()
    mock_raw_file.project_id = "_FALLBACK"
    mock_raw_file.has_project = False
    mock_raw_file.instrument_id = "instrument1"
    mock_raw_file.id = "test.wiff"

    result = _get_key_prefix(mock_raw_file)

    assert result == "instrument1/2025_01/test.wiff/"


def test_get_key_prefix_should_include_file_id_for_wiff_with_project() -> None:
    """Test _get_key_prefix includes file ID for .wiff files even with project."""
    mock_raw_file = MagicMock()
    mock_raw_file.project_id = "PID1"
    mock_raw_file.instrument_id = "instrument1"
    mock_raw_file.id = "test.wiff"

    result = _get_key_prefix(mock_raw_file)

    assert result == "test.wiff/"


@patch("pipeline.dags.impl.s3_uploader_impl.is_upload_needed")
@patch("pipeline.dags.impl.s3_uploader_impl.upload_file_to_s3")
@patch("pipeline.dags.impl.s3_uploader_impl.get_etag")
def test_upload_files_should_upload_files(
    mock_get_etag: MagicMock,
    mock_upload_file: MagicMock,
    mock_is_upload_needed: MagicMock,
) -> None:
    """Test _upload_files uploads all files with ETag verification."""
    mock_is_upload_needed.return_value = True
    mock_get_etag.return_value = ("etag123", 1024)
    mock_s3_client = MagicMock()
    mock_transfer_config = MagicMock()

    file_mapping = {
        Path("/dst/file1.raw"): ("key1.raw", "etag123"),
        Path("/dst/file2.raw"): ("key2.raw", "etag456"),
    }

    mock_get_etag.side_effect = [("etag123", 1024), ("etag456", 2048)]

    _upload_files(file_mapping, "test-bucket", mock_transfer_config, mock_s3_client)

    assert mock_upload_file.call_count == 2


@patch("pipeline.dags.impl.s3_uploader_impl.is_upload_needed")
@patch("pipeline.dags.impl.s3_uploader_impl.upload_file_to_s3")
@patch("pipeline.dags.impl.s3_uploader_impl.get_etag")
def test_upload_files_should_skip_when_upload_not_needed(
    mock_get_etag: MagicMock,
    mock_upload_file: MagicMock,
    mock_is_upload_needed: MagicMock,
) -> None:
    """Test _upload_files skips upload when file already exists with matching ETag."""
    mock_is_upload_needed.return_value = False
    mock_s3_client = MagicMock()
    mock_transfer_config = MagicMock()

    file_mapping = {Path("/dst/file1.raw"): ("key1.raw", "etag123")}

    _upload_files(file_mapping, "test-bucket", mock_transfer_config, mock_s3_client)

    mock_upload_file.assert_not_called()
    mock_get_etag.assert_not_called()


@patch("pipeline.dags.impl.s3_uploader_impl.is_upload_needed")
def test_upload_files_should_raise_on_is_upload_needed_error(
    mock_is_upload_needed: MagicMock,
) -> None:
    """Test _upload_files raises S3UploadFailedException when is_upload_needed raises ValueError."""
    mock_is_upload_needed.side_effect = ValueError("ETag mismatch")
    mock_s3_client = MagicMock()
    mock_transfer_config = MagicMock()

    file_mapping = {Path("/dst/file1.raw"): ("key1.raw", "etag123")}

    with pytest.raises(S3UploadFailedException, match="ETag mismatch"):
        _upload_files(file_mapping, "test-bucket", mock_transfer_config, mock_s3_client)


@patch("pipeline.dags.impl.s3_uploader_impl.is_upload_needed")
@patch("pipeline.dags.impl.s3_uploader_impl.upload_file_to_s3")
@patch("pipeline.dags.impl.s3_uploader_impl.get_etag")
def test_upload_files_should_raise_on_etag_mismatch(
    mock_get_etag: MagicMock,
    _mock_upload_file: MagicMock,  # noqa: PT019
    mock_is_upload_needed: MagicMock,
) -> None:
    """Test _upload_files raises S3UploadFailedException on ETag mismatch after upload."""
    mock_is_upload_needed.return_value = True
    mock_get_etag.return_value = ("different_etag", 1024)
    mock_s3_client = MagicMock()
    mock_transfer_config = MagicMock()

    file_mapping = {Path("/dst/file1.raw"): ("key1.raw", "etag123")}

    with pytest.raises(
        S3UploadFailedException,
        match="ETag mismatch for key1.raw: local etag123 != remote different_etag",
    ):
        _upload_files(file_mapping, "test-bucket", mock_transfer_config, mock_s3_client)


@patch("pipeline.dags.impl.s3_uploader_impl.is_upload_needed")
@patch("pipeline.dags.impl.s3_uploader_impl.upload_file_to_s3")
@patch("pipeline.dags.impl.s3_uploader_impl.get_etag")
@patch("pipeline.dags.impl.s3_uploader_impl.S3_FILE_NOT_FOUND_ETAG")
def test_upload_files_should_raise_when_file_not_found_after_upload(
    mock_file_not_found: MagicMock,
    mock_get_etag: MagicMock,
    _mock_upload_file: MagicMock,  # noqa: PT019
    mock_is_upload_needed: MagicMock,
) -> None:
    """Test _upload_files raises when file not found on S3 after upload."""
    mock_is_upload_needed.return_value = True
    mock_get_etag.return_value = (mock_file_not_found, -1)
    mock_s3_client = MagicMock()
    mock_transfer_config = MagicMock()

    file_mapping = {Path("/dst/file1.raw"): ("key1.raw", "etag123")}

    with pytest.raises(S3UploadFailedException, match="ETag mismatch for key1.raw"):
        _upload_files(file_mapping, "test-bucket", mock_transfer_config, mock_s3_client)


@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_upload_config")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.s3_uploader_impl.normalize_bucket_name")
@patch("pipeline.dags.impl.s3_uploader_impl.get_transfer_config")
@patch("shared.db.raw_files.update")
@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_client")
@patch("pipeline.dags.impl.s3_uploader_impl.bucket_exists")
@patch("pipeline.dags.impl.s3_uploader_impl._prepare_upload")
@patch("pipeline.dags.impl.s3_uploader_impl._upload_files")
def test_upload_raw_file_to_s3_should_handle_multiple_files(  # noqa: PLR0913
    mock_upload_all: MagicMock,
    mock_prepare: MagicMock,
    mock_bucket_exists: MagicMock,
    _mock_get_s3_client: MagicMock,  # noqa: PT019
    _mock_update: MagicMock,  # noqa: PT019
    _mock_get_transfer_config: MagicMock,  # noqa: PT019
    mock_normalize_bucket: MagicMock,
    mock_get_raw_file: MagicMock,
    mock_get_s3_config: MagicMock,
) -> None:
    """Test upload_raw_file_to_s3 handles multiple files correctly."""
    mock_get_s3_config.return_value = {
        "region": "us-west-2",
        "bucket_prefix": "test-prefix",
    }
    mock_raw_file = MagicMock(project_id="PID1", instrument_id="instrument1", size=1000)
    mock_get_raw_file.return_value = mock_raw_file
    mock_normalize_bucket.return_value = "test-prefix-pid1"
    mock_bucket_exists.return_value = (True, "", "")
    mock_prepare.return_value = (
        {
            Path("/dst/file1.raw"): ("file1.raw", "etag1"),
            Path("/dst/file2.wiff"): ("file2.wiff", "etag2"),
            Path("/dst/file3.wiff.scan"): ("file3.wiff.scan", "etag3"),
        },
        "",
    )

    ti = MagicMock()
    kwargs = {
        DagContext.PARAMS: {
            DagParams.RAW_FILE_ID: "test.raw",
            DagParams.INTERNAL_TARGET_FOLDER_PATH: "/dst",
        }
    }

    upload_raw_file_to_s3(ti, **kwargs)

    mock_upload_all.assert_called_once()
    call_args = mock_upload_all.call_args[0]
    assert len(call_args[0]) == 3


@patch("pipeline.dags.impl.s3_uploader_impl.is_upload_needed")
@patch("pipeline.dags.impl.s3_uploader_impl.upload_file_to_s3")
@patch("pipeline.dags.impl.s3_uploader_impl.get_etag")
def test_upload_files_should_handle_mixed_upload_needs(
    mock_get_etag: MagicMock,
    mock_upload_file: MagicMock,
    mock_is_upload_needed: MagicMock,
) -> None:
    """Test _upload_files handles mix of files that need/don't need upload."""
    mock_is_upload_needed.side_effect = [True, False, True]
    mock_get_etag.side_effect = [("etag123", 1024), ("etag789", 2048)]
    mock_s3_client = MagicMock()
    mock_transfer_config = MagicMock()

    file_mapping = {
        Path("/dst/file1.raw"): ("key1.raw", "etag123"),
        Path("/dst/file2.raw"): ("key2.raw", "etag456"),
        Path("/dst/file3.raw"): ("key3.raw", "etag789"),
    }

    _upload_files(file_mapping, "test-bucket", mock_transfer_config, mock_s3_client)

    assert mock_upload_file.call_count == 2
    assert mock_get_etag.call_count == 2


@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_upload_config")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.s3_uploader_impl.normalize_bucket_name")
@patch("pipeline.dags.impl.s3_uploader_impl.get_transfer_config")
@patch("shared.db.raw_files.update")
@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_client")
@patch("pipeline.dags.impl.s3_uploader_impl.bucket_exists")
@patch("pipeline.dags.impl.s3_uploader_impl.create_bucket")
@patch("pipeline.dags.impl.s3_uploader_impl._prepare_upload")
@patch("pipeline.dags.impl.s3_uploader_impl._upload_files")
def test_upload_raw_file_to_s3_should_create_bucket_when_not_found_and_auto_create_enabled(  # noqa: PLR0913
    mock_upload_all: MagicMock,
    mock_prepare: MagicMock,
    mock_create_bucket: MagicMock,
    mock_bucket_exists: MagicMock,
    mock_get_s3_client: MagicMock,
    mock_update: MagicMock,
    _mock_get_transfer_config: MagicMock,  # noqa: PT019
    mock_normalize_bucket: MagicMock,
    mock_get_raw_file: MagicMock,
    mock_get_s3_config: MagicMock,
) -> None:
    """Test upload creates bucket when not found and auto_create_buckets is enabled."""
    mock_get_s3_config.return_value = {
        "region": "eu-central-1",
        "bucket_prefix": "test-prefix",
        "auto_create_buckets": True,
    }
    mock_raw_file = MagicMock(project_id="PID1", instrument_id="instrument1", size=1000)
    mock_get_raw_file.return_value = mock_raw_file
    mock_normalize_bucket.return_value = "test-prefix-pid1"
    mock_bucket_exists.return_value = (False, "Bucket does not exist.", "404")
    mock_s3_client = MagicMock()
    mock_get_s3_client.return_value = mock_s3_client
    mock_prepare.return_value = (
        {Path("/dst/file.raw"): ("file.raw", "etag123")},
        "",
    )

    ti = MagicMock()
    kwargs = {
        DagContext.PARAMS: {
            DagParams.RAW_FILE_ID: "test.raw",
            DagParams.INTERNAL_TARGET_FOLDER_PATH: "/dst",
        }
    }

    upload_raw_file_to_s3(ti, **kwargs)

    mock_create_bucket.assert_called_once_with(
        "test-prefix-pid1", "eu-central-1", mock_s3_client
    )
    mock_upload_all.assert_called_once()
    mock_update.assert_any_call(
        "test.raw",
        backup_status=BackupStatus.UPLOAD_DONE,
        s3_upload_path="s3://test-prefix-pid1",
    )


@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_upload_config")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.s3_uploader_impl.normalize_bucket_name")
@patch("pipeline.dags.impl.s3_uploader_impl.get_transfer_config")
@patch("shared.db.raw_files.update")
@patch("pipeline.dags.impl.s3_uploader_impl.get_s3_client")
@patch("pipeline.dags.impl.s3_uploader_impl.bucket_exists")
def test_upload_raw_file_to_s3_should_raise_when_bucket_not_found_and_auto_create_disabled(
    mock_bucket_exists: MagicMock,
    _mock_get_s3_client: MagicMock,  # noqa: PT019
    mock_update: MagicMock,
    _mock_get_transfer_config: MagicMock,  # noqa: PT019
    mock_normalize_bucket: MagicMock,
    mock_get_raw_file: MagicMock,
    mock_get_s3_config: MagicMock,
) -> None:
    """Test upload raises when bucket not found and auto_create_buckets is disabled."""
    mock_get_s3_config.return_value = {
        "region": "us-west-2",
        "bucket_prefix": "test-prefix",
        "auto_create_buckets": False,
    }
    mock_raw_file = MagicMock(project_id="PID1", instrument_id="instrument1")
    mock_get_raw_file.return_value = mock_raw_file
    mock_normalize_bucket.return_value = "test-prefix-pid1"
    mock_bucket_exists.return_value = (False, "Bucket does not exist.", "404")

    ti = MagicMock()
    kwargs = {
        DagContext.PARAMS: {
            DagParams.RAW_FILE_ID: "test.raw",
            DagParams.INTERNAL_TARGET_FOLDER_PATH: "/dst",
        }
    }

    with pytest.raises(S3UploadFailedException, match="Bucket does not exist"):
        upload_raw_file_to_s3(ti, **kwargs)

    mock_update.assert_called_once_with(
        "test.raw", backup_status=BackupStatus.UPLOAD_IN_PROGRESS
    )
