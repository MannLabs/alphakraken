"""Business logic for the "acquisition_handler" DAG."""

import dataclasses
import functools
import logging
import re
from collections.abc import Callable, Mapping
from datetime import datetime
from pathlib import Path
from typing import TypeVar

import pytz
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance as TaskInstance

from pipeline.lib.common.constants import S3_UPLOAD_CHUNK_SIZE_MB
from pipeline.lib.common.keys import (
    DAG_DELIMITER,
    INSTRUMENT_MATCH_PREFIX,
    RAW_FILE_IDS_SEPARATOR,
    AcquisitionHandlerErrors,
    AcquisitionMonitorErrors,
    AirflowVars,
    DagContext,
    DagParams,
    Dags,
    InstrumentKeys,
    OpArgs,
    Tasks,
    XComKeys,
)
from pipeline.lib.common.settings import (
    get_instrument_settings,
)
from pipeline.lib.common.utils import (
    get_airflow_variable,
    get_xcom,
    put_xcom,
    trigger_dag_run,
)
from pipeline.lib.file_handling.file_operations import (
    _decide_if_copy_required,
    copy_file,
    get_file_creation_timestamp,
    get_file_hash_with_etag,
    get_file_mtime,
    get_file_size,
    move_existing_file,
)
from pipeline.lib.file_handling.raw_file_wrapper_factory import (
    CopyPathProvider,
    RawFileWrapperFactory,
    ThermoRawFileMonitorWrapper,
)
from shared.config.yamlsettings import is_s3_upload_enabled
from shared.db import project_settings as project_settings_store
from shared.db import raw_files as raw_file_store
from shared.domain.raw_files import (
    BackupStatus,
    FileInfoItem,
    InstrumentFileStatus,
    RawFile,
    RawFileStatus,
    parse_file_info_item,
)
from shared.paths.display_paths import get_current_backup_display_base_path
from shared.settings.scope_resolver import resolve_scoped_settings
from shared.validation import FORBIDDEN_RAW_FILE_NAME_CHARACTERS_PATTERN

# special mode that does not copy (e.g. because another instance handles it)
# point the `backup` location of the runner views to the folder where the files can be picked up for quanting # TODO: check is this is still true
SKIP_COPYING = False

T = TypeVar("T")


def handle_missing_files(task: Callable[..., T]) -> Callable[..., T]:
    """Turn a `FileNotFoundError` in `task` into a failure, or into a skip if accepted via Airflow variable.

    On acceptance, the raw file is marked as disappeared from the instrument.
    """

    @functools.wraps(task)
    def wrapper(ti: TaskInstance, **kwargs) -> T:
        try:
            return task(ti, **kwargs)
        except FileNotFoundError as e:
            raw_file_id = kwargs[DagContext.PARAMS][DagParams.RAW_FILE_ID]
            raw_file = raw_file_store.get(raw_file_id)
            msg = f"{AcquisitionHandlerErrors.FILES_MISSING}: {e}"

            if not _is_raw_file_listed(
                AirflowVars.ACCEPT_MISSING_FILES_FOR_RAW_FILE_ID, raw_file
            ):
                raise AirflowFailException(
                    f"{msg}\n"
                    "To resolve this issue, after checking the root cause: \n"
                    f"Set the Airflow Variable {AirflowVars.ACCEPT_MISSING_FILES_FOR_RAW_FILE_ID} to the ID of the raw file "
                    "and restart this task. The raw file will then be marked as disappeared and downstream tasks skipped."
                ) from e

            logging.warning(
                f"{msg}. Marking raw file as disappeared as requested by Airflow variable {AirflowVars.ACCEPT_MISSING_FILES_FOR_RAW_FILE_ID}."
            )
            raw_file_store.update(
                raw_file_id,
                new_status=RawFileStatus.DISAPPEARED,
                status_details=msg,
                backup_status=BackupStatus.SKIPPED,
                instrument_file_status=InstrumentFileStatus.DISAPPEARED,
            )
            raise AirflowSkipException(msg) from e

    return wrapper


@handle_missing_files
def compute_checksum(ti: TaskInstance, **kwargs) -> bool:
    """Compute checksums for files in a raw file and store them in DB and XCom."""
    raw_file_id = kwargs[DagContext.PARAMS][DagParams.RAW_FILE_ID]

    raw_file = raw_file_store.get(raw_file_id, include_file_info=True)

    # TODO: this could be moved to an upfront task
    acquisition_monitor_errors = get_xcom(
        ti,
        XComKeys.ACQUISITION_MONITOR_ERRORS,
        task_ids=Tasks.MONITOR_ACQUISITION,
        default=[],
    )
    if any(
        AcquisitionMonitorErrors.FILE_GOT_RENAMED in error
        for error in acquisition_monitor_errors
    ):
        logging.warning(
            f"Skipping copy for raw file {raw_file_id}: {acquisition_monitor_errors}"
        )

        # Note: the "new" file `x_CORRUPTED.raw` will be treated as any other raw file.
        raw_file_store.update(
            raw_file_id,
            new_status=RawFileStatus.ACQUISITION_FAILED,
            status_details=AcquisitionMonitorErrors.FILE_GOT_RENAMED,
            backup_status=BackupStatus.SKIPPED,
            instrument_file_status=InstrumentFileStatus.RENAMED,
        )
        return False  # skip downstream tasks

    raw_file_store.update(raw_file_id, new_status=RawFileStatus.CHECKSUMMING)

    # The creation time read by the watcher during acquisition can still change afterwards (e.g. copy tools
    # restoring the source's creation time), so re-read it from the final file to unambiguously identify it.
    # Must be set before any path is derived from created_at.
    # Updating created_at in the DB is not super-clean, but should be fine in practise.
    raw_file = dataclasses.replace(
        raw_file,
        created_at=datetime.fromtimestamp(
            get_file_creation_timestamp(raw_file.original_name, raw_file.instrument_id),
            tz=pytz.utc,
        ),
    )

    copy_wrapper = RawFileWrapperFactory.create_write_wrapper(
        raw_file=raw_file,
        path_provider=CopyPathProvider,
    )

    files_size_and_hashsum: dict[Path, tuple[float, str] | tuple[float, str, str]] = {}
    files_dst_paths: dict[Path, Path] = {}
    file_info: dict[str, FileInfoItem] = {}
    total_file_size = 0
    for src_path, dst_path in copy_wrapper.get_files_to_copy().items():
        s3_upload_enabled = is_s3_upload_enabled()
        md5sum, etag, file_size = get_file_hash_with_etag(
            src_path,
            chunk_size_mb=S3_UPLOAD_CHUNK_SIZE_MB,
            calculate_etag=s3_upload_enabled,
        )
        total_file_size += file_size

        size_and_hashsum = (
            (file_size, md5sum, etag) if s3_upload_enabled else (file_size, md5sum)
        )

        files_dst_paths[src_path] = dst_path
        files_size_and_hashsum[src_path] = size_and_hashsum

        # file_info needs dst_path-related keys to correctly account for collisions
        file_info[str(dst_path.relative_to(copy_wrapper.target_folder_path))] = (
            size_and_hashsum
        )

    if not files_size_and_hashsum:
        raise FileNotFoundError("No files were found.")

    if existing_file_info := raw_file.get_file_info():
        logging.warning(
            f"Raw file {raw_file_id} already has file_info, checking for equality."
        )

        if errors := _compare_file_info(existing_file_info, file_info):
            logging.warning(
                "File info mismatch detected:\n"
                f"{', '.join(errors)}\n"
                f"{existing_file_info=}\n"
                f"{file_info=}\n"
            )

            if _is_raw_file_listed(
                AirflowVars.FORCE_OVERWRITE_FOR_RAW_FILE_ID, raw_file
            ):
                logging.warning(
                    f"Will overwrite existing file_info as requested by Airflow variable {AirflowVars.FORCE_OVERWRITE_FOR_RAW_FILE_ID}."
                )
            else:
                logging.warning(
                    "This might be due to a previous checksumming operation being interrupted. \n"
                    "To resolve this issue: \n"
                    f"Set the Airflow Variable {AirflowVars.FORCE_OVERWRITE_FOR_RAW_FILE_ID} to the ID of the raw file to force overwrite."
                )

                raise AirflowFailException(f"File info mismatch for {raw_file_id}")

    main_file_path = copy_wrapper.main_file_path()
    # main file can be missing (cf. AcquisitionMonitorErrors.MAIN_FILE_MISSING)
    finalized_at = (
        datetime.fromtimestamp(get_file_mtime(main_file_path), tz=pytz.utc)
        if main_file_path.exists()
        else None
    )

    raw_file_store.update(
        raw_file_id,
        new_status=RawFileStatus.CHECKSUMMING_DONE,
        size=total_file_size,
        file_info=file_info,
        finalized_at=finalized_at,
        created_at=raw_file.created_at,
    )
    put_xcom(ti, XComKeys.TARGET_FOLDER_PATH, str(copy_wrapper.target_folder_path))
    put_xcom(
        ti,
        XComKeys.FILES_SIZE_AND_HASHSUM,
        {str(k): v for k, v in files_size_and_hashsum.items()},
    )
    put_xcom(
        ti,
        XComKeys.FILES_DST_PATHS,
        {str(k): str(v) for k, v in files_dst_paths.items()},
    )

    return True  # continue with downstream tasks


def _compare_file_info(
    existing_file_info: dict[str, FileInfoItem],
    file_info: dict[str, FileInfoItem],
) -> list[str]:
    """Compare existing file info with new file info and return a list of errors."""
    errors = []
    for file_name, size_and_hash in existing_file_info.items():
        if list(file_info.get(file_name, [])) != list(
            size_and_hash
        ):  # the existing file_info gets stored as a list
            errors.append(
                f"File info mismatch for {file_name}: existing {size_and_hash}, new {file_info.get(file_name)}"
            )
    if len(file_info) != len(existing_file_info):
        errors.append(
            f"File info length mismatch: existing {len(existing_file_info)}, new {len(file_info)}"
        )
    return errors


def _is_raw_file_listed(airflow_variable: str, raw_file: RawFile) -> bool:
    """Check if the Airflow variable `airflow_variable` lists `raw_file`.

    The variable holds a comma-separated list of raw file ids and/or `INSTRUMENT_<instrument_id>`
    entries, the latter matching all raw files of that instrument.
    """
    value = get_airflow_variable(airflow_variable, "")
    listed_ids = {v.strip() for v in value.split(RAW_FILE_IDS_SEPARATOR)}

    return bool(
        listed_ids & {raw_file.id, f"{INSTRUMENT_MATCH_PREFIX}{raw_file.instrument_id}"}
    )


@handle_missing_files
def copy_raw_file(ti: TaskInstance, **kwargs) -> None:
    """Copy all data associated with a raw file to the target location."""
    raw_file_id = kwargs[DagContext.PARAMS][DagParams.RAW_FILE_ID]

    files_dst_paths = {
        Path(k): Path(v)
        for k, v in get_xcom(
            ti, XComKeys.FILES_DST_PATHS, task_ids=Tasks.COMPUTE_CHECKSUM
        ).items()
    }
    files_size_and_hashsum = {
        Path(k): v
        for k, v in get_xcom(
            ti, XComKeys.FILES_SIZE_AND_HASHSUM, task_ids=Tasks.COMPUTE_CHECKSUM
        ).items()
    }

    raw_file = raw_file_store.get(raw_file_id)

    if SKIP_COPYING:
        raw_file_store.update(
            raw_file_id,
            new_status=RawFileStatus.COPYING_DONE,
            backup_status=BackupStatus.SKIPPED,
        )
        logging.warning("SKIP_COPYING is enabled, skipping file copy.")
        return

    raw_file_store.update(
        raw_file_id,
        new_status=RawFileStatus.COPYING,
        backup_status=BackupStatus.COPYING_IN_PROGRESS,
    )

    if overwrite := _is_raw_file_listed(
        AirflowVars.FORCE_OVERWRITE_FOR_RAW_FILE_ID, raw_file
    ):
        logging.warning(
            f"Will overwrite files as requested by Airflow variable {AirflowVars.FORCE_OVERWRITE_FOR_RAW_FILE_ID}."
        )

    copied_files = _handle_file_copying(
        files_dst_paths, files_size_and_hashsum, overwrite=overwrite
    )

    try:
        _verify_copied_files(copied_files, files_dst_paths, files_size_and_hashsum)
    except ValueError as e:
        raw_file_store.update(
            raw_file_id,
            backup_status=BackupStatus.COPYING_FAILED,
        )
        raise AirflowFailException(e) from e

    raw_file_store.update(
        raw_file_id,
        new_status=RawFileStatus.COPYING_DONE,
        backup_status=BackupStatus.COPYING_DONE,
        backup_display_base_path=get_current_backup_display_base_path(),
    )


def _handle_file_copying(
    files_dst_paths: Mapping[Path, Path],
    files_size_and_hashsum: dict[Path, tuple[float, str]],
    *,
    overwrite: bool,  # TODO: rename to move_if_existing ?
) -> dict[Path, tuple[float, str]]:
    """Copy one or more files from source to destination paths, deciding for each file if copying is required.

    If an identical copy of the file already exists, no copy operation is performed.
    If a non-identical copy exists, the behaviour depends on the `overwrite` parameter.

    :param files_dst_paths: A dictionary mapping source file paths to destination file paths.
    :param files_size_and_hashsum: A dictionary mapping source file paths to a tuple of (file size, file hash).

    :param overwrite: Whether to move the current file if it already exists with a different hash in the destination.
        Defaults to False, which will raise an AirflowFailException if the file already exists with a different hash.

    :raises:
        - AirflowFailException: If the hash of the copied file does not match the source hash
        - AirflowFailException: If a file already exists at the destination with a different hash and `overwrite` is False.

    :return: A dictionary mapping source file paths to a tuple of (destination file size, destination file hash).
    """
    copied_files: dict[Path, tuple[float, str]] = {}
    for src_path, dst_path in files_dst_paths.items():
        src_size, src_hash = parse_file_info_item(files_size_and_hashsum[src_path])
        assert src_hash is not None

        copy_required = _decide_if_copy_required(
            src_path, dst_path, src_hash, overwrite=overwrite
        )

        if copy_required:
            if dst_path.exists() and overwrite:
                move_existing_file(dst_path)

            dst_size, dst_hash = copy_file(src_path, dst_path, src_hash)
        else:
            # as _decide_if_copy_required() returned False, these are equal:
            dst_hash = src_hash
            dst_size = get_file_size(dst_path)

        copied_files[src_path] = (dst_size, dst_hash)  # type:  ignore[invalid-assignment]
    return copied_files


def _verify_copied_files(
    copied_files: Mapping[Path, tuple[float, str]],
    files_dst_paths: dict[Path, Path],
    files_size_and_hashsum: Mapping[Path, tuple[float, str]],
) -> None:
    """Verify that the copied files match the original files in size and hash."""
    errors = []
    for src_path, (dst_size, dst_hash) in copied_files.items():
        src_size, src_hash = parse_file_info_item(
            files_size_and_hashsum.get(src_path, (None, None))
        )
        dst_path = files_dst_paths.get(src_path)
        if dst_size != src_size or dst_hash != src_hash:
            errors.append(
                f"Mismatch after copy: {src_path} {dst_path} {src_size} {dst_size} {src_hash} {dst_hash}"
            )
    if len(copied_files) != len(files_size_and_hashsum):
        errors.append(
            f"Length mismatch: {len(copied_files)=} != {len(files_size_and_hashsum)=}"
        )
    if errors:
        raise ValueError(f"File copy failed with errors: {','.join(errors)}")


def start_file_mover(ti: TaskInstance, **kwargs) -> None:
    """Trigger the file_mover DAG for a specific raw file."""
    del ti  # unused
    raw_file_id = kwargs[DagContext.PARAMS][DagParams.RAW_FILE_ID]
    instrument_id = kwargs[OpArgs.INSTRUMENT_ID]

    time_delay_minutes = get_instrument_settings(
        instrument_id, InstrumentKeys.FILE_MOVE_DELAY_M
    )

    if time_delay_minutes < 0:
        logging.info(f"Skipping file mover for {raw_file_id=}: {time_delay_minutes=}")
        return

    trigger_dag_run(
        f"{Dags.FILE_MOVER}{DAG_DELIMITER}{instrument_id}",
        {
            DagParams.RAW_FILE_ID: raw_file_id,
        },
        time_delay_minutes=time_delay_minutes,
    )


def start_s3_uploader(ti: TaskInstance, **kwargs) -> None:
    """Trigger the s3_uploader DAG for a specific raw file."""
    trigger_dag_run(
        Dags.S3_UPLOADER,
        {
            DagParams.RAW_FILE_ID: kwargs[DagContext.PARAMS][DagParams.RAW_FILE_ID],
            DagParams.INTERNAL_TARGET_FOLDER_PATH: get_xcom(
                ti, XComKeys.TARGET_FOLDER_PATH, task_ids=Tasks.COMPUTE_CHECKSUM
            ),
        },
    )


def _count_special_characters(raw_file_id: str) -> int:
    """Check if the raw file name contains special characters."""
    pattern = re.compile(FORBIDDEN_RAW_FILE_NAME_CHARACTERS_PATTERN)
    return len(pattern.findall(raw_file_id))


def _is_settings_configured(raw_file: RawFile) -> bool:
    """Return True if settings are configured for the project associated with the raw file."""
    instrument_type = get_instrument_settings(
        raw_file.instrument_id, InstrumentKeys.TYPE
    )
    project_settings = project_settings_store.find([raw_file.project_id])
    resolved_settings = resolve_scoped_settings(
        project_settings,
        instrument_id=raw_file.instrument_id,
        instrument_type=instrument_type,
        raw_file_id=raw_file.id,
    )
    logging.info(
        f"Found settings: {', '.join([f'{s.name} version {s.version} ({s.software_type})' for s in resolved_settings])}"
    )
    return len(resolved_settings) > 0


def _decide_processing(ti: TaskInstance, raw_file_id: str) -> bool:
    """Return True if the raw file is suitable for processing, otherwise update its status and return False."""
    acquisition_monitor_errors = get_xcom(
        ti,
        XComKeys.ACQUISITION_MONITOR_ERRORS,
        task_ids=Tasks.MONITOR_ACQUISITION,
        default=[],
    )
    raw_file = raw_file_store.get(raw_file_id)

    if any(
        AcquisitionMonitorErrors.MAIN_FILE_MISSING in err
        for err in acquisition_monitor_errors
    ):
        new_status = RawFileStatus.ACQUISITION_FAILED
        status_details = ";".join(acquisition_monitor_errors)
    elif get_instrument_settings(
        raw_file.instrument_id, InstrumentKeys.SKIP_PROCESSING
    ):
        new_status = RawFileStatus.DONE_NOT_QUANTED
        status_details = "Processing disabled for this instrument."
    elif _count_special_characters(raw_file_id):
        new_status = RawFileStatus.DONE_NOT_QUANTED
        status_details = "Filename contains special characters."
    elif raw_file.size == 0:
        new_status = RawFileStatus.ACQUISITION_FAILED
        status_details = "File size is zero."
    elif ThermoRawFileMonitorWrapper.is_corrupted_file_name(raw_file.original_name):
        new_status = RawFileStatus.ACQUISITION_FAILED
        status_details = "File name indicates failed acquisition."
    elif not _is_settings_configured(raw_file):
        new_status = RawFileStatus.DONE_NOT_QUANTED
        status_details = "No settings configured."
    else:
        return True

    logging.info(f"Skipping processing: {status_details=}")

    raw_file_store.update(
        raw_file_id,
        new_status=new_status,
        status_details=status_details,
    )

    return False


def start_acquisition_processor(ti: TaskInstance, **kwargs) -> None:
    """Trigger an acquisition_processor DAG run for a raw file, at most once per run of this DAG.

    Raw files not suitable for processing are skipped.
    """
    instrument_id = kwargs[OpArgs.INSTRUMENT_ID]
    raw_file_id = kwargs[DagContext.PARAMS][DagParams.RAW_FILE_ID]

    dag_id_to_trigger = f"{Dags.ACQUISITION_PROCESSOR}{DAG_DELIMITER}{instrument_id}"

    # The triggered run shares the run id of this run, which makes a restart of this task detectable.
    # Checked before any status update to not overwrite the status set by the processor.
    if ti.get_dr_count(dag_id=dag_id_to_trigger, run_ids=[ti.run_id]):
        logging.warning(
            f"Run {ti.run_id} of {dag_id_to_trigger} already exists, not triggering again. "
            "To process the raw file again, clear that run."
        )
        return

    if not _decide_processing(ti, raw_file_id):
        return

    raw_file_store.update(raw_file_id, new_status=RawFileStatus.QUEUED_FOR_QUANTING)

    trigger_dag_run(
        dag_id_to_trigger,
        {
            DagParams.RAW_FILE_ID: raw_file_id,
        },
        run_id=ti.run_id,
    )
