"""Unit tests for handler_impl.py."""

from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, Mock, call, patch

import pytest
import pytz
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

from pipeline.dags.impl.handler_impl import (
    _count_special_characters,
    _decide_processing,
    _handle_file_copying,
    _is_raw_file_listed,
    _is_settings_configured,
    _verify_copied_files,
    compute_checksum,
    copy_raw_file,
    start_acquisition_processor,
    start_file_mover,
    start_s3_uploader,
)
from pipeline.lib.common.keys import (
    AcquisitionMonitorErrors,
    DagContext,
    DagParams,
    OpArgs,
)
from pipeline.lib.common.settings import _INSTRUMENTS
from shared.domain.raw_files import BackupStatus, InstrumentFileStatus, RawFileStatus
from tests.shared.factories import raw_file

FINALIZED_TS = 1786954471.0
FINALIZED_AT = datetime.fromtimestamp(FINALIZED_TS, tz=pytz.utc)
CREATION_TS = 1786953571.5998368
CREATED_AT = datetime.fromtimestamp(CREATION_TS, tz=pytz.utc)


@pytest.mark.parametrize(
    "file_info",
    [
        {"test_file.raw": (1000, "some_hash")},
        {},
    ],
)
@patch(
    "pipeline.dags.impl.handler_impl.get_file_creation_timestamp",
    return_value=CREATION_TS,
)
@patch("pipeline.dags.impl.handler_impl.get_file_mtime", return_value=FINALIZED_TS)
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.handler_impl.RawFileWrapperFactory")
@patch("pipeline.dags.impl.handler_impl.get_file_hash_with_etag")
@patch("shared.db.raw_files.update")
@patch("pipeline.dags.impl.handler_impl.put_xcom")
def test_compute_checksum_one_file(  # noqa: PLR0913
    mock_put_xcom: MagicMock,
    mock_update_raw_file: MagicMock,
    mock_get_file_hash_with_etag: MagicMock,
    mock_raw_file_wrapper_factory: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
    mock_get_file_mtime: MagicMock,
    mock_get_file_creation_timestamp: MagicMock,
    file_info: dict[str, tuple[float, str]],
) -> None:
    """Test compute_checksum calls update with correct arguments for one file (e.g. Thermo)."""
    ti = MagicMock()
    kwargs = {
        "params": {"raw_file_id": "test_file.raw"},
    }
    mock_raw_file = raw_file(
        id="test_file.raw", instrument_id="instrument1", file_info=file_info
    )
    mock_get_raw_file_by_id.return_value = mock_raw_file

    mock_get_file_hash_with_etag.return_value = ("some_hash", "", 1000)
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.get_files_to_copy.return_value = {
        Path("/path/to/instrument/test_file.raw"): Path("/path/to/backup/test_file.raw")
    }
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.target_folder_path = Path(
        "/path/to/backup/"
    )

    mock_main_file_path = MagicMock()
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.main_file_path.return_value = mock_main_file_path

    # when
    continue_downstream_tasks = compute_checksum(ti, **kwargs)

    # then
    assert continue_downstream_tasks
    mock_update_raw_file.assert_has_calls(
        [
            call("test_file.raw", new_status=RawFileStatus.CHECKSUMMING),
            call(
                "test_file.raw",
                new_status=RawFileStatus.CHECKSUMMING_DONE,
                finalized_at=FINALIZED_AT,
                created_at=CREATED_AT,
                size=1000,
                file_info={
                    "test_file.raw": (
                        1000,
                        "some_hash",
                    )
                },
            ),
        ]
    )
    mock_get_file_mtime.assert_called_once_with(mock_main_file_path)
    mock_get_file_creation_timestamp.assert_called_once_with(
        mock_raw_file.original_name, mock_raw_file.instrument_id
    )
    # the wrapper gets the raw file with the creation time re-read from the final file
    wrapped_raw_file = (
        mock_raw_file_wrapper_factory.create_write_wrapper.call_args.kwargs["raw_file"]
    )
    assert wrapped_raw_file.created_at == CREATED_AT
    mock_get_raw_file_by_id.assert_called_once_with(
        "test_file.raw", include_file_info=True
    )
    mock_put_xcom.assert_has_calls(
        [
            call(ti, "target_folder_path", "/path/to/backup"),
            call(
                ti,
                "files_size_and_hashsum",
                {"/path/to/instrument/test_file.raw": (1000, "some_hash")},
            ),
            call(
                ti,
                "files_dst_paths",
                {"/path/to/instrument/test_file.raw": "/path/to/backup/test_file.raw"},
            ),
        ]
    )


@pytest.mark.parametrize(
    "file_info",
    [
        {"test_file.raw": (1000, "some_hash", "some_etag")},
        {},
    ],
)
@patch(
    "pipeline.dags.impl.handler_impl.get_file_creation_timestamp",
    return_value=CREATION_TS,
)
@patch("pipeline.dags.impl.handler_impl.get_file_mtime", return_value=FINALIZED_TS)
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.handler_impl.RawFileWrapperFactory")
@patch("pipeline.dags.impl.handler_impl.is_s3_upload_enabled")
@patch("pipeline.dags.impl.handler_impl.get_file_hash_with_etag")
@patch("shared.db.raw_files.update")
@patch("pipeline.dags.impl.handler_impl.put_xcom")
def test_compute_checksum_one_file_s3_upload(  # noqa: PLR0913
    mock_put_xcom: MagicMock,
    mock_update_raw_file: MagicMock,
    mock_get_file_hash_with_etag: MagicMock,
    mock_is_s3_upload_enabled: MagicMock,  # noqa: ARG001
    mock_raw_file_wrapper_factory: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
    mock_get_file_mtime: MagicMock,  # noqa: ARG001
    mock_get_file_creation_timestamp: MagicMock,  # noqa: ARG001
    file_info: dict[str, tuple[float, str]],
) -> None:
    """Test compute_checksum calls update with correct arguments for one file (e.g. Thermo)."""
    ti = MagicMock()
    kwargs = {
        "params": {"raw_file_id": "test_file.raw"},
    }
    mock_raw_file = raw_file(
        id="test_file.raw", instrument_id="instrument1", file_info=file_info
    )
    mock_get_raw_file_by_id.return_value = mock_raw_file

    mock_get_file_hash_with_etag.return_value = ("some_hash", "some_etag", 1000)
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.get_files_to_copy.return_value = {
        Path("/path/to/instrument/test_file.raw"): Path("/path/to/backup/test_file.raw")
    }
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.target_folder_path = Path(
        "/path/to/backup/"
    )

    mock_main_file_path = MagicMock()
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.main_file_path.return_value = mock_main_file_path

    # when
    continue_downstream_tasks = compute_checksum(ti, **kwargs)

    # then
    assert continue_downstream_tasks
    mock_update_raw_file.assert_has_calls(
        [
            call("test_file.raw", new_status=RawFileStatus.CHECKSUMMING),
            call(
                "test_file.raw",
                new_status=RawFileStatus.CHECKSUMMING_DONE,
                finalized_at=FINALIZED_AT,
                created_at=CREATED_AT,
                size=1000,
                file_info={"test_file.raw": (1000, "some_hash", "some_etag")},
            ),
        ]
    )
    mock_put_xcom.assert_has_calls(
        [
            call(ti, "target_folder_path", "/path/to/backup"),
            call(
                ti,
                "files_size_and_hashsum",
                {"/path/to/instrument/test_file.raw": (1000, "some_hash", "some_etag")},
            ),
            call(
                ti,
                "files_dst_paths",
                {"/path/to/instrument/test_file.raw": "/path/to/backup/test_file.raw"},
            ),
        ]
    )


@pytest.mark.parametrize(
    "file_info",
    [
        {
            "test_file.wiff": (1000, "some_hash"),
            "test_file.wiff2": (
                2000,
                "some_other_hash",
            ),
        },
        {},
    ],
)
@patch(
    "pipeline.dags.impl.handler_impl.get_file_creation_timestamp",
    return_value=CREATION_TS,
)
@patch("pipeline.dags.impl.handler_impl.get_file_mtime", return_value=FINALIZED_TS)
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.handler_impl.RawFileWrapperFactory")
@patch("pipeline.dags.impl.handler_impl.get_file_hash_with_etag")
@patch("shared.db.raw_files.update")
@patch("pipeline.dags.impl.handler_impl.put_xcom")
def test_compute_checksum_multiple_files(  # noqa: PLR0913
    mock_put_xcom: MagicMock,
    mock_update_raw_file: MagicMock,
    mock_get_file_hash_with_etag: MagicMock,
    mock_raw_file_wrapper_factory: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
    mock_get_file_mtime: MagicMock,  # noqa: ARG001
    mock_get_file_creation_timestamp: MagicMock,  # noqa: ARG001
    file_info: dict[str, tuple[float, str]],
) -> None:
    """Test compute_checksum calls update with correct arguments for multiple files (e.g. Sciex)."""
    ti = MagicMock()
    kwargs = {
        "params": {"raw_file_id": "test_file.wiff"},
    }
    mock_raw_file = raw_file(
        id="test_file.raw", instrument_id="instrument1", file_info=file_info
    )
    mock_get_raw_file_by_id.return_value = mock_raw_file

    mock_get_file_hash_with_etag.side_effect = [
        ("some_hash", "", 1000),
        ("some_other_hash", "", 2000),
    ]
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.get_files_to_copy.return_value = {
        Path("/path/to/instrument/test_file.wiff"): Path(
            "/path/to/backup/test_file.wiff"
        ),
        Path("/path/to/instrument/test_file.wiff2"): Path(
            "/path/to/backup/test_file.wiff2"
        ),
    }
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.target_folder_path = Path(
        "/path/to/backup/"
    )

    mock_main_file_path = MagicMock()
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.main_file_path.return_value = mock_main_file_path

    # when
    continue_downstream_tasks = compute_checksum(ti, **kwargs)

    # then
    assert continue_downstream_tasks
    mock_update_raw_file.assert_has_calls(
        [
            call("test_file.wiff", new_status=RawFileStatus.CHECKSUMMING),
            call(
                "test_file.wiff",
                new_status=RawFileStatus.CHECKSUMMING_DONE,
                finalized_at=FINALIZED_AT,
                created_at=CREATED_AT,
                size=3000,
                file_info={
                    "test_file.wiff": (
                        1000,
                        "some_hash",
                    ),
                    "test_file.wiff2": (
                        2000,
                        "some_other_hash",
                    ),
                },
            ),
        ]
    )
    mock_put_xcom.assert_has_calls(
        [
            call(
                ti,
                "files_size_and_hashsum",
                {
                    "/path/to/instrument/test_file.wiff": (1000, "some_hash"),
                    "/path/to/instrument/test_file.wiff2": (2000, "some_other_hash"),
                },
            ),
            call(
                ti,
                "files_dst_paths",
                {
                    "/path/to/instrument/test_file.wiff": "/path/to/backup/test_file.wiff",
                    "/path/to/instrument/test_file.wiff2": "/path/to/backup/test_file.wiff2",
                },
            ),
        ]
    )


@patch(
    "pipeline.dags.impl.handler_impl.get_file_creation_timestamp",
    return_value=CREATION_TS,
)
@patch("pipeline.dags.impl.handler_impl.get_file_mtime")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.handler_impl.RawFileWrapperFactory")
@patch("pipeline.dags.impl.handler_impl.get_file_hash_with_etag")
@patch("shared.db.raw_files.update")
@patch("pipeline.dags.impl.handler_impl.put_xcom")
def test_compute_checksum_main_file_missing(  # noqa: PLR0913
    mock_put_xcom: MagicMock,  # noqa: ARG001
    mock_update_raw_file: MagicMock,
    mock_get_file_hash_with_etag: MagicMock,
    mock_raw_file_wrapper_factory: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
    mock_get_file_mtime: MagicMock,
    mock_get_file_creation_timestamp: MagicMock,  # noqa: ARG001
) -> None:
    """Test compute_checksum sets finalized_at to None if the main file is missing (e.g. Bruker)."""
    ti = MagicMock()
    kwargs = {
        "params": {"raw_file_id": "test_file.d"},
    }
    mock_raw_file = raw_file(
        id="test_file.raw", instrument_id="instrument1", file_info={}
    )
    mock_get_raw_file_by_id.return_value = mock_raw_file

    mock_get_file_hash_with_etag.return_value = ("some_hash", "", 1000)
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.get_files_to_copy.return_value = {
        Path("/path/to/instrument/test_file.d/analysis.tdf"): Path(
            "/path/to/backup/test_file.d/analysis.tdf"
        )
    }
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.target_folder_path = Path(
        "/path/to/backup/"
    )
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.main_file_path.return_value.exists.return_value = False

    # when
    continue_downstream_tasks = compute_checksum(ti, **kwargs)

    # then
    assert continue_downstream_tasks
    mock_get_file_mtime.assert_not_called()
    mock_update_raw_file.assert_called_with(
        "test_file.d",
        new_status=RawFileStatus.CHECKSUMMING_DONE,
        size=1000,
        file_info={"test_file.d/analysis.tdf": (1000, "some_hash")},
        finalized_at=None,
        created_at=CREATED_AT,
    )


@patch(
    "pipeline.dags.impl.handler_impl.get_file_creation_timestamp",
    return_value=CREATION_TS,
)
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.handler_impl.RawFileWrapperFactory")
@patch("pipeline.dags.impl.handler_impl.get_file_hash_with_etag")
@patch("shared.db.raw_files.update")
def test_compute_checksum_different_file_info(
    mock_update_raw_file: MagicMock,  # noqa: ARG001
    mock_get_file_hash_with_etag: MagicMock,
    mock_raw_file_wrapper_factory: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
    mock_get_file_creation_timestamp: MagicMock,  # noqa: ARG001
) -> None:
    """Test compute_checksum raises if file_info mismatch."""
    ti = MagicMock()
    kwargs = {
        "params": {"raw_file_id": "test_file.raw"},
    }
    mock_raw_file = raw_file(
        id="test_file.raw",
        instrument_id="instrument1",
        file_info={"test_file.raw": (1001, "some_other_hash")},
    )
    mock_get_raw_file_by_id.return_value = mock_raw_file

    mock_get_file_hash_with_etag.return_value = ("some_hash", "", 1000)
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.get_files_to_copy.return_value = {
        Path("/path/to/instrument/test_file.raw"): Path("/path/to/backup/test_file.raw")
    }
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.target_folder_path = Path(
        "/path/to/backup/"
    )

    mock_main_file_path = MagicMock()
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.main_file_path.return_value = mock_main_file_path

    # when
    with pytest.raises(
        AirflowFailException, match="File info mismatch for test_file.raw"
    ):
        compute_checksum(ti, **kwargs)


@pytest.mark.parametrize(
    "airflow_variable_value", ["test_file.raw", "INSTRUMENT_instrument1"]
)
@patch(
    "pipeline.dags.impl.handler_impl.get_file_creation_timestamp",
    return_value=CREATION_TS,
)
@patch("pipeline.dags.impl.handler_impl.get_file_mtime", return_value=FINALIZED_TS)
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.handler_impl.RawFileWrapperFactory")
@patch("pipeline.dags.impl.handler_impl.get_file_hash_with_etag")
@patch("shared.db.raw_files.update")
@patch("pipeline.dags.impl.handler_impl.get_airflow_variable")
@patch("pipeline.dags.impl.handler_impl.put_xcom")
def test_compute_checksum_different_file_info_overwrite(  # noqa: PLR0913
    mock_put_xcom: MagicMock,
    mock_get_airflow_variable: MagicMock,
    mock_update_raw_file: MagicMock,
    mock_get_file_hash_with_etag: MagicMock,
    mock_raw_file_wrapper_factory: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
    mock_get_file_mtime: MagicMock,  # noqa: ARG001
    mock_get_file_creation_timestamp: MagicMock,  # noqa: ARG001
    airflow_variable_value: str,
) -> None:
    """Test compute_checksum continues on file_info mismatch if airflow variable is set."""
    ti = MagicMock()
    kwargs = {
        "params": {"raw_file_id": "test_file.raw"},
    }
    mock_get_airflow_variable.return_value = airflow_variable_value
    mock_raw_file = raw_file(
        id="test_file.raw",
        instrument_id="instrument1",
        file_info={"test_file.raw": (1000, "some_other_hash")},
    )
    mock_get_raw_file_by_id.return_value = mock_raw_file

    mock_get_file_hash_with_etag.return_value = ("some_hash", "", 1000)
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.get_files_to_copy.return_value = {
        Path("/path/to/instrument/test_file.raw"): Path("/path/to/backup/test_file.raw")
    }
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.target_folder_path = Path(
        "/path/to/backup/"
    )

    mock_main_file_path = MagicMock()
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.main_file_path.return_value = mock_main_file_path

    # when
    continue_downstream_tasks = compute_checksum(ti, **kwargs)

    # then
    assert continue_downstream_tasks

    mock_get_airflow_variable.assert_called_once_with(
        "force_overwrite_for_raw_file_id", ""
    )

    mock_update_raw_file.assert_has_calls(
        [
            call("test_file.raw", new_status=RawFileStatus.CHECKSUMMING),
            call(
                "test_file.raw",
                new_status=RawFileStatus.CHECKSUMMING_DONE,
                finalized_at=FINALIZED_AT,
                created_at=CREATED_AT,
                size=1000,
                file_info={
                    "test_file.raw": (
                        1000,
                        "some_hash",
                    )
                },
            ),
        ]
    )
    mock_put_xcom.assert_has_calls(
        [
            call(
                ti,
                "files_size_and_hashsum",
                {"/path/to/instrument/test_file.raw": (1000, "some_hash")},
            ),
            call(
                ti,
                "files_dst_paths",
                {"/path/to/instrument/test_file.raw": "/path/to/backup/test_file.raw"},
            ),
        ]
    )


@patch("pipeline.dags.impl.handler_impl.get_xcom")
@patch("shared.db.raw_files.get")
@patch("shared.db.raw_files.update")
def test_compute_checksum_file_got_renamed(
    mock_update_raw_file: MagicMock,
    mock_get_raw_file_by_id: MagicMock,  # noqa: ARG001
    mock_get_xcom: MagicMock,
) -> None:
    """Test compute_checksum calls correctly handles failed acquisitions due to file renaming."""
    ti = MagicMock()
    kwargs = {
        "params": {"raw_file_id": "test_file.raw"},
    }

    mock_get_xcom.return_value = [AcquisitionMonitorErrors.FILE_GOT_RENAMED]

    # when
    continue_downstream_tasks = compute_checksum(ti, **kwargs)

    # then
    assert not continue_downstream_tasks
    mock_update_raw_file.assert_has_calls(
        [
            call(
                "test_file.raw",
                new_status=RawFileStatus.ACQUISITION_FAILED,
                status_details=AcquisitionMonitorErrors.FILE_GOT_RENAMED,
                backup_status="skipped",
                instrument_file_status=InstrumentFileStatus.RENAMED,
            )
        ]
    )


@patch(
    "pipeline.dags.impl.handler_impl.get_file_creation_timestamp",
    return_value=CREATION_TS,
)
@patch("pipeline.dags.impl.handler_impl.get_airflow_variable", return_value="")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.handler_impl.RawFileWrapperFactory")
@patch("shared.db.raw_files.update")
def test_compute_checksum_no_files_found(
    mock_update_raw_file: MagicMock,
    mock_raw_file_wrapper_factory: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
    mock_get_airflow_variable: MagicMock,  # noqa: ARG001
    mock_get_file_creation_timestamp: MagicMock,  # noqa: ARG001
) -> None:
    """Test compute_checksum fails when no files are found."""
    ti = MagicMock()
    kwargs = {
        "params": {"raw_file_id": "test_file.raw"},
    }
    mock_raw_file = raw_file(
        id="test_file.raw", instrument_id="instrument1", file_info={}
    )
    mock_get_raw_file_by_id.return_value = mock_raw_file

    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.get_files_to_copy.return_value = {}

    # when
    with pytest.raises(
        AirflowFailException, match="Files missing on instrument: No files were found."
    ):
        compute_checksum(ti, **kwargs)

    # then
    mock_update_raw_file.assert_called_once_with(
        "test_file.raw", new_status=RawFileStatus.CHECKSUMMING
    )


@patch(
    "pipeline.dags.impl.handler_impl.get_file_creation_timestamp",
    return_value=CREATION_TS,
)
@patch(
    "pipeline.dags.impl.handler_impl.get_airflow_variable", return_value="test_file.raw"
)
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.handler_impl.RawFileWrapperFactory")
@patch("shared.db.raw_files.update")
def test_compute_checksum_no_files_found_accepted(
    mock_update_raw_file: MagicMock,
    mock_raw_file_wrapper_factory: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
    mock_get_airflow_variable: MagicMock,  # noqa: ARG001
    mock_get_file_creation_timestamp: MagicMock,  # noqa: ARG001
) -> None:
    """Test compute_checksum marks the raw file as disappeared and skips if missing files are accepted."""
    ti = MagicMock()
    kwargs = {
        "params": {"raw_file_id": "test_file.raw"},
    }
    mock_raw_file = raw_file(
        id="test_file.raw", instrument_id="instrument1", file_info={}
    )
    mock_get_raw_file_by_id.return_value = mock_raw_file

    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.get_files_to_copy.return_value = {}

    # when
    with pytest.raises(AirflowSkipException):
        compute_checksum(ti, **kwargs)

    # then
    mock_update_raw_file.assert_has_calls(
        [
            call("test_file.raw", new_status=RawFileStatus.CHECKSUMMING),
            call(
                "test_file.raw",
                new_status=RawFileStatus.DISAPPEARED,
                status_details="Files missing on instrument: No files were found.",
                backup_status=BackupStatus.SKIPPED,
                instrument_file_status=InstrumentFileStatus.DISAPPEARED,
            ),
        ]
    )


@pytest.mark.parametrize(
    ("airflow_variable_value", "expected_exception"),
    [
        ("", AirflowFailException),
        ("test_file.raw", AirflowSkipException),
    ],
)
@patch(
    "pipeline.dags.impl.handler_impl.get_file_creation_timestamp",
    return_value=CREATION_TS,
)
@patch("pipeline.dags.impl.handler_impl.get_airflow_variable")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.handler_impl.RawFileWrapperFactory")
@patch("pipeline.dags.impl.handler_impl.get_file_hash_with_etag")
@patch("shared.db.raw_files.update")
def test_compute_checksum_source_missing(  # noqa: PLR0913
    mock_update_raw_file: MagicMock,
    mock_get_file_hash_with_etag: MagicMock,
    mock_raw_file_wrapper_factory: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
    mock_get_airflow_variable: MagicMock,
    mock_get_file_creation_timestamp: MagicMock,  # noqa: ARG001
    airflow_variable_value: str,
    expected_exception: type[Exception],
) -> None:
    """Test compute_checksum fails if the single file (e.g. Thermo) vanished, or marks the raw file as disappeared if accepted."""
    ti = MagicMock()
    kwargs = {
        "params": {"raw_file_id": "test_file.raw"},
    }
    mock_raw_file = raw_file(
        id="test_file.raw", instrument_id="instrument1", file_info={}
    )
    mock_get_raw_file_by_id.return_value = mock_raw_file
    mock_get_airflow_variable.return_value = airflow_variable_value

    src_path = "/path/to/instrument/test_file.raw"
    mock_raw_file_wrapper_factory.create_write_wrapper.return_value.get_files_to_copy.return_value = {
        Path(src_path): Path("/path/to/backup/test_file.raw")
    }
    mock_get_file_hash_with_etag.side_effect = FileNotFoundError(
        f"File {src_path} not found."
    )

    # when
    with pytest.raises(expected_exception, match="Files missing on instrument"):
        compute_checksum(ti, **kwargs)

    # then
    disappeared_call = call(
        "test_file.raw",
        new_status=RawFileStatus.DISAPPEARED,
        status_details=f"Files missing on instrument: File {src_path} not found.",
        backup_status=BackupStatus.SKIPPED,
        instrument_file_status=InstrumentFileStatus.DISAPPEARED,
    )
    if expected_exception is AirflowSkipException:
        assert mock_update_raw_file.call_args == disappeared_call
    else:
        assert disappeared_call not in mock_update_raw_file.call_args_list


@pytest.mark.parametrize(
    ("airflow_variable_value", "expected_exception"),
    [
        ("", AirflowFailException),
        ("test_file.raw", AirflowSkipException),
    ],
)
@patch("pipeline.dags.impl.handler_impl.get_airflow_variable")
@patch("pipeline.dags.impl.handler_impl.get_xcom")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.handler_impl._handle_file_copying")
@patch("shared.db.raw_files.update")
def test_copy_raw_file_source_missing(  # noqa: PLR0913
    mock_update_raw_file: MagicMock,
    mock_handle_file_copying: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
    mock_get_xcom: MagicMock,
    mock_get_airflow_variable: MagicMock,
    airflow_variable_value: str,
    expected_exception: type[Exception],
) -> None:
    """Test copy_raw_file fails on a missing source file, or marks the raw file as disappeared if accepted."""
    ti = MagicMock()
    kwargs = {
        "params": {"raw_file_id": "test_file.raw"},
    }
    src_path = "/path/to/instrument/test_file.raw"
    mock_get_xcom.side_effect = [
        {src_path: "/opt/airflow/mounts/backup/test_file.raw"},
        {src_path: (1000, "some_hash")},
    ]
    mock_raw_file = MagicMock()
    mock_raw_file.id = "test_file.raw"
    mock_get_raw_file_by_id.return_value = mock_raw_file
    mock_get_airflow_variable.return_value = airflow_variable_value
    mock_handle_file_copying.side_effect = FileNotFoundError(
        f"File {src_path} not found."
    )

    # when
    with pytest.raises(expected_exception, match="Files missing on instrument"):
        copy_raw_file(ti, **kwargs)

    # then
    disappeared_call = call(
        "test_file.raw",
        new_status=RawFileStatus.DISAPPEARED,
        status_details=f"Files missing on instrument: File {src_path} not found.",
        backup_status=BackupStatus.SKIPPED,
        instrument_file_status=InstrumentFileStatus.DISAPPEARED,
    )
    if expected_exception is AirflowSkipException:
        assert mock_update_raw_file.call_args == disappeared_call
    else:
        assert disappeared_call not in mock_update_raw_file.call_args_list


@patch("pipeline.dags.impl.handler_impl.get_xcom")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.handler_impl._handle_file_copying")
@patch("pipeline.dags.impl.handler_impl._verify_copied_files")
@patch("shared.db.raw_files.update")
def test_copy_raw_file_calls_update_with_correct_args(
    mock_update_raw_file: MagicMock,
    mock_verify_copied_files: MagicMock,
    mock_handle_file_copying: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
    mock_get_xcom: MagicMock,
) -> None:
    """Test copy_raw_file calls update with correct arguments."""
    ti = MagicMock()
    kwargs = {
        "params": {"raw_file_id": "test_file.raw"},
    }
    src_path = "/path/to/instrument/test_file.raw"
    dst_path = "/opt/airflow/mounts/backup/test_file.raw"

    mock_get_xcom.side_effect = [
        {src_path: dst_path},
        {src_path: (1000, "some_hash")},
    ]

    mock_raw_file = MagicMock(
        instrument_id="test1", created_at=datetime(2025, 7, 1, tzinfo=pytz.utc)
    )
    mock_get_raw_file_by_id.return_value = mock_raw_file

    mock_handle_file_copying.return_value = {Path(src_path): (1000, "some_hash")}

    # when
    copy_raw_file(ti, **kwargs)

    # then
    mock_handle_file_copying.assert_called_once_with(
        {Path(src_path): Path(dst_path)},
        {Path(src_path): (1000, "some_hash")},
        overwrite=False,
    )
    mock_update_raw_file.assert_has_calls(
        [
            call(
                "test_file.raw",
                new_status=RawFileStatus.COPYING,
                backup_status="copying_in_progress",
            ),
            call(
                "test_file.raw",
                new_status=RawFileStatus.COPYING_DONE,
                backup_status="copying_done",
                backup_display_base_path="./tmp/test/backup",
            ),
        ]
    )
    mock_verify_copied_files.assert_called_once_with(
        {Path(src_path): (1000, "some_hash")},
        {Path(src_path): Path(dst_path)},
        {Path(src_path): (1000, "some_hash")},
    )


@patch("pipeline.dags.impl.handler_impl.get_xcom")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.handler_impl._handle_file_copying")
@patch("pipeline.dags.impl.handler_impl._verify_copied_files")
@patch("shared.db.raw_files.update")
def test_copy_raw_file_verify_fails(
    mock_update_raw_file: MagicMock,
    mock_verify_copied_files: MagicMock,
    mock_handle_file_copying: MagicMock,  # noqa: ARG001
    mock_get_raw_file_by_id: MagicMock,
    mock_get_xcom: MagicMock,
) -> None:
    """Test copy_raw_file calls update with correct arguments in case verification fails."""
    ti = MagicMock()
    kwargs = {
        "params": {"raw_file_id": "test_file.raw"},
    }
    src_path = "/path/to/instrument/test_file.raw"
    dst_path = "/opt/airflow/mounts/backup/test_file.raw"

    mock_get_xcom.side_effect = [
        {src_path: dst_path},
        {src_path: (1000, "some_hash")},
    ]

    mock_raw_file = MagicMock(
        instrument_id="test1", created_at=datetime(2025, 7, 1, tzinfo=pytz.utc)
    )
    mock_get_raw_file_by_id.return_value = mock_raw_file

    mock_verify_copied_files.side_effect = ValueError("File copy failed with errors")

    # when
    with pytest.raises(AirflowFailException, match="File copy failed with errors"):
        copy_raw_file(ti, **kwargs)

    # then
    mock_update_raw_file.assert_has_calls(
        [
            call(
                "test_file.raw",
                new_status=RawFileStatus.COPYING,
                backup_status="copying_in_progress",
            ),
            call(
                "test_file.raw",
                backup_status="copying_failed",
            ),
        ]
    )


@pytest.mark.parametrize(
    "airflow_variable_value", ["test_file.raw", "INSTRUMENT_instrument1"]
)
@patch("pipeline.dags.impl.handler_impl.get_xcom")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.handler_impl.get_airflow_variable")
@patch("pipeline.dags.impl.handler_impl._handle_file_copying")
@patch("shared.db.raw_files.update")
def test_copy_raw_file_calls_update_with_correct_args_overwrite(  # noqa: PLR0913
    mock_update_raw_file: MagicMock,  # noqa: ARG001
    mock_handle_file_copying: MagicMock,
    mock_get_airflow_variable: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
    mock_get_xcom: MagicMock,
    airflow_variable_value: str,
) -> None:
    """Test copy_raw_file calls update with correct arguments in case overwrite is requested."""
    ti = MagicMock()
    kwargs = {
        "params": {"raw_file_id": "test_file.raw"},
    }
    mock_get_airflow_variable.return_value = airflow_variable_value
    mock_get_xcom.side_effect = [
        {
            "/path/to/instrument/test_file.raw": "/opt/airflow/mounts/backup/test_file.raw"
        },
        {"/path/to/instrument/test_file.raw": (1000, "some_hash")},
    ]

    mock_raw_file = MagicMock(created_at=datetime(2025, 7, 1, tzinfo=pytz.utc))
    mock_raw_file.id = "test_file.raw"
    mock_raw_file.instrument_id = "instrument1"
    mock_get_raw_file_by_id.return_value = mock_raw_file

    mock_handle_file_copying.return_value = {
        Path("/path/to/instrument/test_file.raw"): (1000, "some_hash")
    }

    # when
    copy_raw_file(ti, **kwargs)

    # then
    mock_handle_file_copying.assert_called_once_with(
        {
            Path("/path/to/instrument/test_file.raw"): Path(
                "/opt/airflow/mounts/backup/test_file.raw"
            )
        },
        {Path("/path/to/instrument/test_file.raw"): (1000, "some_hash")},
        overwrite=True,
    )
    mock_get_airflow_variable.assert_called_once_with(
        "force_overwrite_for_raw_file_id", ""
    )

    # not repeating the checks of test_copy_raw_file_calls_update_with_correct_args


@pytest.mark.parametrize(
    ("airflow_variable_value", "expected"),
    [
        ("", False),
        ("test_file.raw", True),
        ("other_file.raw", False),
        ("INSTRUMENT_instrument1", True),
        ("INSTRUMENT_instrument2", False),
        ("instrument1", False),
        ("other_file.raw,test_file.raw", True),
        ("other_file.raw, INSTRUMENT_instrument1", True),
        ("other_file.raw,INSTRUMENT_instrument2", False),
    ],
)
@patch("pipeline.dags.impl.handler_impl.get_airflow_variable")
def test_is_raw_file_listed(
    mock_get_airflow_variable: MagicMock,
    airflow_variable_value: str,
    expected: bool,  # noqa: FBT001
) -> None:
    """Test _is_raw_file_listed matches on file id and on instrument, also in comma-separated lists."""
    mock_get_airflow_variable.return_value = airflow_variable_value
    raw_file = MagicMock()
    raw_file.id = "test_file.raw"
    raw_file.instrument_id = "instrument1"

    # when
    assert _is_raw_file_listed("some_variable", raw_file) == expected

    mock_get_airflow_variable.assert_called_once_with("some_variable", "")


def test_verify_copied_files_raises_exception_on_size_mismatch() -> None:
    """Test _verify_copied_files raises exception on size mismatch."""
    copied_files = {Path("file1"): (100, "hash1")}
    files_dst_paths = {Path("file1"): Path("dest1")}
    files_size_and_hashsum = {Path("file1"): (200, "hash1")}
    with pytest.raises(ValueError, match="File copy failed with errors"):
        # when
        _verify_copied_files(copied_files, files_dst_paths, files_size_and_hashsum)


def test_verify_copied_files_raises_exception_on_hash_mismatch() -> None:
    """Test _verify_copied_files raises exception on hash mismatch."""
    copied_files = {Path("file1"): (100, "hash1")}
    files_dst_paths = {Path("file1"): Path("dest1")}
    files_size_and_hashsum = {Path("file1"): (100, "hash2")}
    with pytest.raises(ValueError, match="File copy failed with errors"):
        # when
        _verify_copied_files(copied_files, files_dst_paths, files_size_and_hashsum)


def test_verify_copied_files_raises_exception_on_length_mismatch() -> None:
    """Test _verify_copied_files raises exception on length mismatch."""
    copied_files = {Path("file1"): (100, "hash1")}
    files_dst_paths = {Path("file1"): Path("dest1")}
    files_size_and_hashsum = {
        Path("file1"): (100, "hash1"),
        Path("file2"): (200, "hash2"),
    }
    with pytest.raises(ValueError, match="File copy failed with errors"):
        # when
        _verify_copied_files(copied_files, files_dst_paths, files_size_and_hashsum)


def test_verify_copied_files_succeeds_when_all_files_match() -> None:
    """Test _verify_copied_files succeeds when all files match."""
    copied_files = {Path("file1"): (100, "hash1"), Path("file2"): (200, "hash2")}
    files_dst_paths = {Path("file1"): Path("dest1"), Path("file2"): Path("dest2")}
    files_size_and_hashsum = {
        Path("file1"): (100, "hash1"),
        Path("file2"): (200, "hash2"),
    }
    # when
    _verify_copied_files(copied_files, files_dst_paths, files_size_and_hashsum)
    # no exception => ok


@patch.dict(_INSTRUMENTS, {"instrument1": {"file_move_delay_m": 1}})
@patch("pipeline.dags.impl.handler_impl.trigger_dag_run")
def test_start_file_mover(mock_trigger_dag_run: MagicMock) -> None:
    """Test start_file_mover."""
    ti = Mock()

    # when
    start_file_mover(
        ti,
        **{
            DagContext.PARAMS: {
                DagParams.RAW_FILE_ID: "file1.raw",
            },
        },
        **{OpArgs.INSTRUMENT_ID: "instrument1"},
    )

    mock_trigger_dag_run.assert_called_once_with(
        "file_mover.instrument1",
        {
            DagParams.RAW_FILE_ID: "file1.raw",
        },
        time_delay_minutes=1,
    )


@patch.dict(_INSTRUMENTS, {"instrument1": {"file_move_delay_m": -1}})
@patch("pipeline.dags.impl.handler_impl.trigger_dag_run")
def test_start_file_mover_skipped(mock_trigger_dag_run: MagicMock) -> None:
    """Test start_file_mover skips moving if time delay < 1."""
    ti = Mock()

    # when
    start_file_mover(
        ti,
        **{
            DagContext.PARAMS: {
                DagParams.RAW_FILE_ID: "file1.raw",
            },
        },
        **{OpArgs.INSTRUMENT_ID: "instrument1"},
    )

    mock_trigger_dag_run.assert_not_called()


@patch("pipeline.dags.impl.handler_impl.get_xcom")
@patch("pipeline.dags.impl.handler_impl.trigger_dag_run")
def test_start_s3_uploader(
    mock_trigger_dag_run: MagicMock, mock_get_xcom: MagicMock
) -> None:
    """Test start_s3_uploader triggers s3_uploader DAG with correct parameters."""
    ti = Mock()
    mock_get_xcom.side_effect = [
        "/path/to/backup",
        {"/src/file1.raw": "/dst/file1.raw"},
    ]

    # when
    start_s3_uploader(
        ti,
        **{
            DagContext.PARAMS: {
                DagParams.RAW_FILE_ID: "file1.raw",
            },
        },
    )

    # then
    mock_trigger_dag_run.assert_called_once_with(
        "s3_uploader",
        {
            DagParams.RAW_FILE_ID: "file1.raw",
            DagParams.INTERNAL_TARGET_FOLDER_PATH: "/path/to/backup",
        },
    )
    assert mock_get_xcom.call_count == 1


@patch("pipeline.dags.impl.handler_impl.get_xcom", return_value=[])
@patch(
    "shared.db.raw_files.get",
    return_value=MagicMock(original_name="some_file.raw", size=1000),
)
@patch("pipeline.dags.impl.handler_impl.get_instrument_settings", return_value=False)
@patch("pipeline.dags.impl.handler_impl._is_settings_configured", return_value=True)
def test__decide_processing_returns_true_if_no_errors(
    mock_is_settings_configured: MagicMock,  # noqa:ARG001
    mock_get_instrument_settings: MagicMock,  # noqa:ARG001
    mock_get_raw_file_by_id: MagicMock,  # noqa:ARG001
    mock_get_xcom: MagicMock,  # noqa:ARG001
) -> None:
    """Test _decide_processing returns True if no errors are present."""
    ti = MagicMock()

    # when
    assert _decide_processing(ti, "some_file.raw") is True


@patch(
    "pipeline.dags.impl.handler_impl.get_xcom",
    return_value=[AcquisitionMonitorErrors.MAIN_FILE_MISSING],
)
@patch("shared.db.raw_files.get", return_value=MagicMock())
@patch("shared.db.raw_files.update")
@patch("pipeline.dags.impl.handler_impl.get_instrument_settings", return_value=False)
def test__decide_processing_returns_false_if_acquisition_errors_present(
    mock_get_instrument_settings: MagicMock,  # noqa:ARG001
    mock_update_raw_file: MagicMock,
    mock_get_raw_file_by_id: MagicMock,  # noqa:ARG001
    mock_get_xcom: MagicMock,  # noqa:ARG001
) -> None:
    """Test _decide_processing returns False if acquisition errors are present."""
    ti = MagicMock()

    # when
    assert _decide_processing(ti, "some_file.raw") is False

    mock_update_raw_file.assert_called_once_with(
        "some_file.raw",
        new_status=RawFileStatus.ACQUISITION_FAILED,
        status_details=AcquisitionMonitorErrors.MAIN_FILE_MISSING,
    )


@patch("pipeline.dags.impl.handler_impl.get_xcom", return_value=[])
@patch("shared.db.raw_files.get", return_value=MagicMock(size=0))
@patch("pipeline.dags.impl.handler_impl.get_instrument_settings", return_value=False)
@patch("shared.db.raw_files.update")
def test__decide_processing_returns_false_if_file_size_zero(
    mock_update_raw_file: MagicMock,
    mock_get_instrument_settings: MagicMock,  # noqa:ARG001
    mock_get_raw_file_by_id: MagicMock,  # noqa:ARG001
    mock_get_xcom: MagicMock,  # noqa:ARG001
) -> None:
    """Test _decide_processing returns False if file has size 0."""
    ti = MagicMock()

    # when
    assert _decide_processing(ti, "some_file.raw") is False
    mock_update_raw_file.assert_called_once_with(
        "some_file.raw",
        new_status=RawFileStatus.ACQUISITION_FAILED,
        status_details="File size is zero.",
    )


@patch("pipeline.dags.impl.handler_impl.get_xcom", return_value=[])
@patch(
    "shared.db.raw_files.get",
    return_value=MagicMock(instrument_id="instrument1"),
)
@patch("pipeline.dags.impl.handler_impl.get_instrument_settings", return_value=True)
@patch("shared.db.raw_files.update")
def test__decide_processing_returns_false_if_skip_processing_is_set(
    mock_update_raw_file: MagicMock,
    mock_get_instrument_settings: MagicMock,
    mock_get_raw_file_by_id: MagicMock,  # noqa:ARG001
    mock_get_xcom: MagicMock,  # noqa:ARG001
) -> None:
    """Test _decide_processing returns False if instrument settings has skip_processing set."""
    ti = MagicMock()

    # when
    assert _decide_processing(ti, "some_file.raw") is False
    mock_get_instrument_settings.assert_called_once_with(
        "instrument1", "skip_processing"
    )
    mock_update_raw_file.assert_called_once_with(
        "some_file.raw",
        new_status=RawFileStatus.DONE_NOT_QUANTED,
        status_details="Processing disabled for this instrument.",
    )


@patch("pipeline.dags.impl.handler_impl.get_xcom", return_value=[])
@patch(
    "shared.db.raw_files.get",
    return_value=MagicMock(instrument_id="instrument1"),
)
@patch("pipeline.dags.impl.handler_impl.get_instrument_settings", return_value=False)
@patch("pipeline.dags.impl.handler_impl._count_special_characters", return_value=1)
@patch("shared.db.raw_files.update")
def test__decide_processing_returns_false_if_special_characters(
    mock_update_raw_file: MagicMock,
    mock_count_special_characters: MagicMock,  # noqa:ARG001
    mock_get_instrument_settings: MagicMock,  # noqa:ARG001
    mock_get_raw_file_by_id: MagicMock,  # noqa:ARG001
    mock_get_xcom: MagicMock,  # noqa:ARG001
) -> None:
    """Test _decide_processing returns False if file name contains special characters."""
    ti = MagicMock()

    # when
    assert _decide_processing(ti, "some_file.raw") is False
    mock_update_raw_file.assert_called_once_with(
        "some_file.raw",
        new_status=RawFileStatus.DONE_NOT_QUANTED,
        status_details="Filename contains special characters.",
    )


@patch("pipeline.dags.impl.handler_impl.get_xcom", return_value=[])
@patch("shared.db.raw_files.get", return_value=MagicMock())
@patch("pipeline.dags.impl.handler_impl.get_instrument_settings", return_value=False)
@patch("pipeline.dags.impl.handler_impl._count_special_characters", return_value=0)
@patch(
    "pipeline.dags.impl.handler_impl.ThermoRawFileMonitorWrapper",
    return_value=MagicMock(),
)
@patch("shared.db.raw_files.update")
def test__decide_processing_returns_false_if_corrupted_file(  # noqa: PLR0913
    mock_update_raw_file: MagicMock,
    mock_raw_file_monitor_wrapper: MagicMock,
    mock_count_special_characters: MagicMock,  # noqa:ARG001
    mock_get_instrument_settings: MagicMock,  # noqa:ARG001
    mock_get_raw_file_by_id: MagicMock,  # noqa:ARG001
    mock_get_xcom: MagicMock,  # noqa:ARG001
) -> None:
    """Test _decide_processing returns False if the raw file name indicates a failed acquisition."""
    ti = MagicMock()

    mock_raw_file_monitor_wrapper.return_value.is_corrupted_file_name.return_value = (
        True
    )

    # when
    assert _decide_processing(ti, "some_file.raw") is False
    mock_update_raw_file.assert_called_once_with(
        "some_file.raw",
        new_status=RawFileStatus.ACQUISITION_FAILED,
        status_details="File name indicates failed acquisition.",
    )


@patch("pipeline.dags.impl.handler_impl.get_xcom", return_value=[])
@patch(
    "shared.db.raw_files.get",
    return_value=MagicMock(original_name="some_file.raw", size=1000),
)
@patch("pipeline.dags.impl.handler_impl.get_instrument_settings", return_value=False)
@patch("pipeline.dags.impl.handler_impl._count_special_characters", return_value=0)
@patch("pipeline.dags.impl.handler_impl.ThermoRawFileMonitorWrapper")
@patch("pipeline.dags.impl.handler_impl._is_settings_configured", return_value=False)
@patch("shared.db.raw_files.update")
def test__decide_processing_returns_false_if_settings_not_configured(  # noqa: PLR0913
    mock_update_raw_file: MagicMock,
    mock_is_settings_configured: MagicMock,  # noqa:ARG001
    mock_raw_file_monitor_wrapper: MagicMock,
    mock_count_special_characters: MagicMock,  # noqa:ARG001
    mock_get_instrument_settings: MagicMock,  # noqa:ARG001
    mock_get_raw_file_by_id: MagicMock,  # noqa:ARG001
    mock_get_xcom: MagicMock,  # noqa:ARG001
) -> None:
    """Test _decide_processing returns False if settings are not configured for the project."""
    ti = MagicMock()

    mock_raw_file_monitor_wrapper.is_corrupted_file_name.return_value = False

    # when
    assert _decide_processing(ti, "some_file.raw") is False
    mock_update_raw_file.assert_called_once_with(
        "some_file.raw",
        new_status=RawFileStatus.DONE_NOT_QUANTED,
        status_details="No settings configured.",
    )


@pytest.mark.parametrize(
    ("raw_file_name", "has_special_chars"),
    [
        ("0123456789_abcedfghijklmnopqrstuvwxyz+-.raw", False),
        ("0123456789_ABCEDFGHIJKLMNOPQRSTUVWXYZ+-.raw", False),
        ('"\\/`~!@#$%^&*()={}[]:;?<>, µ', True),  # all bad characters here
    ],
)
def test_count_special_characters(
    raw_file_name: str,
    has_special_chars: bool,  # noqa: FBT001
) -> None:
    """Test _count_special_characters returns correctly for several conditions."""
    if not has_special_chars:
        assert _count_special_characters(raw_file_name) == 0
    else:
        assert _count_special_characters(raw_file_name) == len(raw_file_name)


@patch("pipeline.dags.impl.handler_impl._decide_if_copy_required")
@patch("pipeline.dags.impl.handler_impl.copy_file")
@patch("pipeline.dags.impl.handler_impl.get_file_size")
def test_handle_file_copying_success(
    mock_get_file_size: MagicMock,
    mock_copy_file: MagicMock,
    mock_decide_if_copy_required: MagicMock,
) -> None:
    """Test _handle_file_copying successfully copies files when copy is required."""
    # given
    src_path = Path("/src/file1.raw")
    dst_path = Path("/dst/file1.raw")
    files_dst_paths = {src_path: dst_path}
    files_size_and_hashsum = {src_path: (1000.0, "src_hash")}

    mock_decide_if_copy_required.return_value = True
    mock_copy_file.return_value = (1000.0, "dst_hash")

    # when
    result = _handle_file_copying(
        files_dst_paths, files_size_and_hashsum, overwrite=False
    )

    # then
    assert result == {src_path: (1000.0, "dst_hash")}
    mock_decide_if_copy_required.assert_called_once_with(
        src_path, dst_path, "src_hash", overwrite=False
    )
    mock_copy_file.assert_called_once_with(src_path, dst_path, "src_hash")
    mock_get_file_size.assert_not_called()


@patch("pipeline.dags.impl.handler_impl._decide_if_copy_required")
@patch("pipeline.dags.impl.handler_impl.copy_file")
@patch("pipeline.dags.impl.handler_impl.get_file_size")
def test_handle_file_copying_copy_not_required(
    mock_get_file_size: MagicMock,
    mock_copy_file: MagicMock,
    mock_decide_if_copy_required: MagicMock,
) -> None:
    """Test _handle_file_copying when copy is not required (file already exists and is identical)."""
    # given
    src_path = Path("/src/file1.raw")
    dst_path = Path("/dst/file1.raw")
    files_dst_paths = {src_path: dst_path}
    files_size_and_hashsum = {src_path: (1000.0, "src_hash")}

    mock_decide_if_copy_required.return_value = False
    mock_get_file_size.return_value = 1000.0

    # when
    result = _handle_file_copying(
        files_dst_paths, files_size_and_hashsum, overwrite=False
    )

    # then
    assert result == {src_path: (1000.0, "src_hash")}
    mock_decide_if_copy_required.assert_called_once_with(
        src_path, dst_path, "src_hash", overwrite=False
    )
    mock_copy_file.assert_not_called()
    mock_get_file_size.assert_called_once_with(dst_path)


@patch("pipeline.dags.impl.handler_impl._decide_if_copy_required")
@patch("pipeline.dags.impl.handler_impl.move_existing_file")
@patch("pipeline.dags.impl.handler_impl.copy_file")
def test_handle_file_copying_overwrite_move(
    mock_copy_file: MagicMock,
    mock_move_existing_file: MagicMock,
    mock_decide_if_copy_required: MagicMock,
) -> None:
    """Test _handle_file_copying moves file before overwriting."""
    # given
    src_path = Path("/src/file1.raw")
    dst_path = MagicMock()
    dst_path.exists.return_value = True

    files_dst_paths = {src_path: dst_path}
    files_size_and_hashsum = {src_path: (1000.0, "src_hash")}

    mock_decide_if_copy_required.return_value = True
    mock_copy_file.return_value = (1000.0, "dst_hash")

    # when
    result = _handle_file_copying(
        files_dst_paths, files_size_and_hashsum, overwrite=True
    )

    # then
    assert result == {src_path: (1000.0, "dst_hash")}

    mock_decide_if_copy_required.assert_called_once_with(
        src_path, dst_path, "src_hash", overwrite=True
    )

    mock_move_existing_file.assert_called_once_with(dst_path)


@patch("pipeline.dags.impl.handler_impl._decide_if_copy_required")
@patch("pipeline.dags.impl.handler_impl.copy_file")
@patch("pipeline.dags.impl.handler_impl.get_file_size")
def test_handle_file_copying_multiple_files(
    mock_get_file_size: MagicMock,
    mock_copy_file: MagicMock,
    mock_decide_if_copy_required: MagicMock,
) -> None:
    """Test _handle_file_copying with multiple files having different copy requirements."""
    # given
    src_path1 = Path("/src/file1.raw")
    dst_path1 = Path("/dst/file1.raw")
    src_path2 = Path("/src/file2.wiff")
    dst_path2 = Path("/dst/file2.wiff")

    files_dst_paths = {src_path1: dst_path1, src_path2: dst_path2}
    files_size_and_hashsum = {
        src_path1: (1000.0, "hash1"),
        src_path2: (2000.0, "hash2"),
    }

    # file1 needs copying, file2 doesn't
    mock_decide_if_copy_required.side_effect = [True, False]
    mock_copy_file.return_value = (1000.0, "copied_hash1")
    mock_get_file_size.return_value = 2000.0

    # when
    result = _handle_file_copying(
        files_dst_paths, files_size_and_hashsum, overwrite=False
    )

    # then
    assert result == {src_path1: (1000.0, "copied_hash1"), src_path2: (2000.0, "hash2")}
    mock_decide_if_copy_required.assert_has_calls(
        [
            call(src_path1, dst_path1, "hash1", overwrite=False),
            call(src_path2, dst_path2, "hash2", overwrite=False),
        ]
    )
    mock_copy_file.assert_called_once_with(src_path1, dst_path1, "hash1")
    mock_get_file_size.assert_called_once_with(dst_path2)


@patch("pipeline.dags.impl.handler_impl._decide_processing", return_value=True)
@patch("pipeline.dags.impl.handler_impl.trigger_dag_run")
@patch("shared.db.raw_files.update")
def test_start_acquisition_processor_with_single_file(
    mock_update_raw_file: MagicMock,
    mock_trigger_dag_run: MagicMock,
    mock_decide_processing: MagicMock,  # noqa: ARG001
) -> None:
    """Test start_acquisition_processor with a single file."""
    # given
    raw_file_names = {"file1.raw": ("PID1", True)}
    ti = Mock(run_id="some_run_id")
    ti.get_dr_count.return_value = 0

    # when
    start_acquisition_processor(
        ti,
        **{
            OpArgs.INSTRUMENT_ID: "instrument1",
            DagContext.PARAMS: {DagParams.RAW_FILE_ID: "file1.raw"},
        },
    )

    # then
    assert mock_trigger_dag_run.call_count == 1  # no magic numbers
    for n, call_ in enumerate(mock_trigger_dag_run.call_args_list):
        assert call_.args[0] == ("acquisition_processor.instrument1")
        assert call_.args[1] == {
            "raw_file_id": list(raw_file_names.keys())[n],
        }
        assert call_.kwargs == {"run_id": "some_run_id"}
    ti.get_dr_count.assert_called_once_with(
        dag_id="acquisition_processor.instrument1", run_ids=["some_run_id"]
    )
    mock_update_raw_file.assert_called_once_with(
        "file1.raw", new_status=RawFileStatus.QUEUED_FOR_QUANTING
    )


@patch("pipeline.dags.impl.handler_impl._decide_processing")
@patch("pipeline.dags.impl.handler_impl.trigger_dag_run")
@patch("shared.db.raw_files.update")
def test_start_acquisition_processor_skipped_if_already_triggered(
    mock_update_raw_file: MagicMock,
    mock_trigger_dag_run: MagicMock,
    mock_decide_processing: MagicMock,
) -> None:
    """Test start_acquisition_processor neither triggers nor updates the status if the run exists."""
    ti = Mock(run_id="some_run_id")
    ti.get_dr_count.return_value = 1

    # when
    start_acquisition_processor(
        ti,
        **{
            OpArgs.INSTRUMENT_ID: "instrument1",
            DagContext.PARAMS: {DagParams.RAW_FILE_ID: "file1.raw"},
        },
    )

    # then
    mock_decide_processing.assert_not_called()
    mock_trigger_dag_run.assert_not_called()
    mock_update_raw_file.assert_not_called()


@patch("pipeline.dags.impl.handler_impl._decide_processing", return_value=False)
@patch("pipeline.dags.impl.handler_impl.trigger_dag_run")
@patch("shared.db.raw_files.update")
def test_start_acquisition_processor_skipped_if_not_suitable(
    mock_update_raw_file: MagicMock,
    mock_trigger_dag_run: MagicMock,
    mock_decide_processing: MagicMock,
) -> None:
    """Test start_acquisition_processor does not trigger if raw file is not suitable for processing."""
    ti = Mock()
    ti.get_dr_count.return_value = 0

    # when
    start_acquisition_processor(
        ti,
        **{
            OpArgs.INSTRUMENT_ID: "instrument1",
            DagContext.PARAMS: {DagParams.RAW_FILE_ID: "file1.raw"},
        },
    )

    # then
    mock_decide_processing.assert_called_once_with(ti, "file1.raw")
    mock_trigger_dag_run.assert_not_called()
    mock_update_raw_file.assert_not_called()


@patch(
    "pipeline.dags.impl.handler_impl.resolve_scoped_settings",
    return_value=[MagicMock()],
)
@patch("shared.db.project_settings.find", return_value=[MagicMock()])
@patch("pipeline.dags.impl.handler_impl.get_instrument_settings", return_value="thermo")
def test_is_settings_configured_returns_true_when_settings_exist(
    mock_get_instrument_settings: MagicMock,  # noqa: ARG001
    mock_get_settings: MagicMock,
    mock_resolve_scoped: MagicMock,
) -> None:
    """Test _is_settings_configured returns True when settings exist for the project."""
    # given
    raw_file = MagicMock()
    raw_file.project_id = "project1"
    raw_file.instrument_id = "instrument1"

    # when
    result = _is_settings_configured(raw_file)

    # then
    assert result is True
    mock_get_settings.assert_called_once_with(["project1"])
    mock_resolve_scoped.assert_called_once()


@patch("pipeline.dags.impl.handler_impl.resolve_scoped_settings", return_value=[])
@patch("shared.db.project_settings.find", return_value=[])
@patch("pipeline.dags.impl.handler_impl.get_instrument_settings", return_value="thermo")
def test_is_settings_configured_returns_false_when_settings_do_not_exist(
    mock_get_instrument_settings: MagicMock,  # noqa: ARG001
    mock_get_settings: MagicMock,
    mock_resolve_scoped: MagicMock,
) -> None:
    """Test _is_settings_configured returns False when settings do not exist for the project."""
    # given
    raw_file = MagicMock()
    raw_file.project_id = "project1"
    raw_file.instrument_id = "instrument1"

    # when
    result = _is_settings_configured(raw_file)

    # then
    assert result is False
    mock_get_settings.assert_called_once_with(["project1"])
    mock_resolve_scoped.assert_called_once()
