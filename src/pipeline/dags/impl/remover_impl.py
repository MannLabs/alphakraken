"""Implementation of tasks for file_remover."""

import logging
import traceback
from collections import defaultdict
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.providers.amazon.aws.hooks.base_aws import BaseAwsConnection
from airflow.sdk.exceptions import AirflowFailException
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance as TaskInstance

from pipeline.lib.common.constants import (
    BYTES_TO_GB,
    DEFAULT_MIN_FREE_SPACE_GB,
)
from pipeline.lib.common.keys import AirflowVars, Dags, InstrumentKeys, Tasks, XComKeys
from pipeline.lib.common.paths import (
    get_internal_instrument_data_path,
)
from pipeline.lib.common.settings import (
    DEFAULT_MIN_FILE_AGE_TO_REMOVE_D,
    MAX_TOLERATED_REMOVAL_ERRORS_PER_INSTRUMENT,
    get_instrument_ids,
    get_instrument_settings,
)
from pipeline.lib.common.utils import get_airflow_variable, get_xcom, put_xcom
from pipeline.lib.file_handling.file_checks import create_file_identifier
from pipeline.lib.file_handling.file_operations import get_disk_usage, get_file_size
from pipeline.lib.file_handling.raw_file_wrapper_factory import (
    RawFileStemEmptyError,
    RawFileWrapperFactory,
    RemovePathProvider,
)
from pipeline.lib.s3.client import get_s3_client
from shared.config.yamlsettings import (
    S3_SWITCH,
    get_purging_verification_type,
    get_s3_upload_config,
)
from shared.db import raw_files as raw_file_store
from shared.db import status as status_store
from shared.domain.raw_files import InstrumentFileStatus, RawFile
from shared.domain.status import KrakenStatusEntities, KrakenStatusValues

# Note: the parent DAG does not have callbacks configured yet


class FileRemovalError(Exception):
    """Custom exception for file check and removal errors."""


def _create_s3_client() -> BaseAwsConnection:
    """Create and return an S3 client."""
    s3_config = get_s3_upload_config()
    return get_s3_client(s3_config.get("region"))


def _update_file_remover_status(status: str, status_details: str = "") -> None:
    """Update the status of the file_remover job."""
    status_store.update(
        Dags.FILE_REMOVER,
        status=status,
        status_details=status_details,
        free_space_gb=-1,  # Not applicable for job status
        entity_type=KrakenStatusEntities.JOB,
    )


def get_raw_files_to_remove(ti: TaskInstance, **kwargs) -> None:
    """Get files to remove from the instrument backup folder."""
    del kwargs  # unused

    global_min_file_age_days = float(
        get_airflow_variable(
            AirflowVars.MIN_FILE_AGE_TO_REMOVE_IN_DAYS, DEFAULT_MIN_FILE_AGE_TO_REMOVE_D
        )
    )

    global_min_free_space_gb = int(
        get_airflow_variable(AirflowVars.MIN_FREE_SPACE_GB, DEFAULT_MIN_FREE_SPACE_GB)
    )

    verify_against_s3 = get_purging_verification_type() == S3_SWITCH
    s3_client = _create_s3_client() if verify_against_s3 else None

    raw_file_ids_to_remove: dict[str, list[str]] = {}
    instruments_with_errors: list[str] = []

    for instrument_id in get_instrument_ids():
        instrument_min_free_space_gb = get_instrument_settings(
            instrument_id, InstrumentKeys.MIN_FREE_SPACE_GB
        )
        min_free_space_gb = (
            instrument_min_free_space_gb
            if instrument_min_free_space_gb is not None
            else global_min_free_space_gb
        )
        if min_free_space_gb <= 0:
            logging.info(
                f"Skipping: neither {AirflowVars.MIN_FREE_SPACE_GB} nor instrument-specific 'min_free_space_gb' set."
            )
            continue

        instrument_min_file_age_days = get_instrument_settings(
            instrument_id, InstrumentKeys.MIN_FILE_AGE_DAYS
        )
        min_file_age_days = (
            instrument_min_file_age_days
            if instrument_min_file_age_days is not None
            else global_min_file_age_days
        )

        try:
            raw_file_ids_to_remove[instrument_id] = _decide_on_raw_files_to_remove(
                instrument_id,
                min_free_gb=min_free_space_gb,
                min_file_age=min_file_age_days,
                verify_against_s3=verify_against_s3,
                s3_client=s3_client,
            )
            logging.info(
                f"Removing for {instrument_id} {len(raw_file_ids_to_remove[instrument_id])} files: {raw_file_ids_to_remove[instrument_id]}"
            )
        except Exception:
            # catch all errors to avoid one instrument blocking all others
            logging.exception(f"Error for {instrument_id}.")
            instruments_with_errors.append(instrument_id)

    put_xcom(
        ti,
        XComKeys.FILES_TO_REMOVE,
        raw_file_ids_to_remove,
    )

    put_xcom(
        ti,
        XComKeys.INSTRUMENTS_WITH_ERRORS,
        instruments_with_errors,
    )


def _decide_on_raw_files_to_remove(
    instrument_id: str,
    *,
    min_free_gb: int,
    min_file_age: float,
    verify_against_s3: bool,
    s3_client: BaseAwsConnection | None = None,
) -> list[str]:
    """Get from the DB the raw files to remove from the instrument backup folder and select as many as needed.

    :param instrument_id: ID of the instrument
    :param min_free_gb: minimum free space in GB to keep on the instrument
    :param min_file_age: minimum age of files to remove in days

    :return: list with instrument_id as key and list of raw file ids to remove as value

    For the given instrument, get as many files (oldest first) as are required to free up the desired disk space.
    """
    raw_file_ids_to_remove = []

    instrument_path = get_internal_instrument_data_path(instrument_id)

    if not instrument_path.exists():
        logging.warning(f"Skipping {instrument_id}: path does not exist.")
        return raw_file_ids_to_remove

    total_gb, used_gb, free_gb = get_disk_usage(instrument_path)
    logging.info(f"{instrument_id=} {total_gb=} {used_gb=} {free_gb=}")

    min_space_to_free_gb = min_free_gb - free_gb
    if min_space_to_free_gb <= 0:
        logging.info(
            f"Skipping {instrument_id}: free space {free_gb} GB is already above minimum ({min_free_gb} GB)."
        )
        return raw_file_ids_to_remove

    youngest_created_at = datetime.now(tz=UTC) - timedelta(hours=min_file_age * 24)
    logging.info(f"Getting from DB: {instrument_id=} {youngest_created_at=}")
    # not purged, renamed or disappeared, oldest first
    raw_files = raw_file_store.find(
        raw_file_store.RawFileFilter(
            instrument_id=instrument_id,
            created_before=youngest_created_at,
            instrument_file_statuses_not=[
                InstrumentFileStatus.PURGED,
                InstrumentFileStatus.RENAMED,
                InstrumentFileStatus.DISAPPEARED,
            ],
        ),
        order="created_at",
        include_file_info=True,
    )

    sum_size_gb = 0
    for raw_file in raw_files:
        logging.debug(
            f"Checking {raw_file.id=} created_at={raw_file.created_at.strftime('%Y-%m-%d %H-%M-%S:%f')}"
        )

        try:
            total_size, num_files = _get_total_size(
                raw_file, verify_against_s3=verify_against_s3, s3_client=s3_client
            )
        except FileRemovalError as e:
            logging.debug(f"Skipping {raw_file.id}: {e}")
            continue
        except Exception:
            # prevent one foul file from blocking all others
            logging.exception(f"Unknown Error getting size for {raw_file.id}.")
            continue

        if not num_files:
            logging.debug(f"Skipping {raw_file.id}: no files found to remove")
            continue

        logging.debug(f"Adding {raw_file.id=} {total_size=} bytes {sum_size_gb=}")
        raw_file_ids_to_remove.append(raw_file.id)
        sum_size_gb += total_size * BYTES_TO_GB
        if sum_size_gb >= min_space_to_free_gb:
            logging.info("Got enough files.")
            break
    else:
        logging.warning(f"Not enough files to remove, got only {sum_size_gb=}")

    return raw_file_ids_to_remove


def _get_total_size(
    raw_file: RawFile,
    *,
    verify_against_s3: bool,
    s3_client: BaseAwsConnection | None = None,
) -> tuple[float, int]:
    """Return total size of all files associated with a raw_file that are actually on the disk.

    This calculates the total size of all files associated with a raw file that are actually on the disk.
    This is important, as there could be cases where some files for a raw file have been already removed from the disk,
    which would overestimate the total size gain if this data was removed.

    :raises: FileRemovalError if the file stem is empty
    :raises: FileRemovalError, Exception if one of the checks or check_file() itself fails
    """
    try:
        remove_wrapper = RawFileWrapperFactory.create_write_wrapper(
            raw_file, path_provider=RemovePathProvider
        )
    except RawFileStemEmptyError as e:
        raise FileRemovalError from e

    files_to_remove = remove_wrapper.get_files_to_remove()

    total_size_bytes = 0.0
    num_files = 0

    for (
        file_path_to_remove,
        rel_file_path,
    ) in files_to_remove.items():
        if not file_path_to_remove.exists():
            continue  # file was already removed

        if not _is_file_on_backup(
            raw_file,
            file_path_to_remove,
            rel_file_path,
            verify_against_s3=verify_against_s3,
            s3_client=s3_client,
            hash_check=False,  # we only use this to calculate the sizes, so we can tolerate possible hash mismatches here
        ):
            raise FileRemovalError(
                f"File {file_path_to_remove} failed check_file() during size calculation."
            )

        total_size_bytes += get_file_size(file_path_to_remove, verbose=False)
        num_files += 1

    return total_size_bytes, num_files


def _is_file_on_backup(  # noqa: PLR0913
    raw_file: RawFile,
    file_path_to_remove: Path,
    rel_file_path: Path,
    *,
    verify_against_s3: bool,
    s3_client: BaseAwsConnection | None,
    hash_check: bool = True,
) -> bool:
    """Check the file against the backup."""
    file_identifier = create_file_identifier(
        raw_file, verify_against_s3=verify_against_s3, s3_client=s3_client
    )
    return file_identifier.check_file(
        file_path_to_remove, rel_file_path, hash_check=hash_check
    )

    # uncomment this in case the backup filesystem has changed
    # optional mount for a backup file system cutover, cf. docs/deployment.md
    # from shared.keys import InternalPaths
    # from shared.paths.path_layout import get_raw_file_folder_rel_path
    # internal_backup_previous_path = Path(InternalPaths.MOUNTS_PATH) / "backup_previous"
    # logging.info(f"Retrying check of {file_path_to_remove} against previous backup ..")
    # file_identifier.internal_backup_path = (
    #     internal_backup_previous_path / get_raw_file_folder_rel_path(raw_file)
    # )
    # return file_identifier.check_file(
    #     file_path_to_remove, rel_file_path, hash_check=hash_check
    # )


def _safe_remove_files(
    raw_file_id: str,
    *,
    verify_against_s3: bool,
    s3_client: BaseAwsConnection | None = None,
) -> None:
    """Delete raw data from instrument Backup folder.

    :param raw_file_id: ID of the raw file to delete

    :raises: FileRemovalError if one of the checks or deletions fails

    To avoid mistakes in deletion, this method works very defensively:
    - takes as ground truth the contents of the instrument Backup folder (i.e. the files that will be actually deleted)
        to account for files that have been added to it manually
    - for each single file to delete
        - compares it to the corresponding file in the DB (to verify that it is actually the file that should be deleted)
        - compares it to the corresponding file in the pool backup folder (to verify that the backup was successful)
    - only if all checks pass for all files associated with a raw file, those files are deleted.
    """
    raw_file = raw_file_store.get(raw_file_id, include_file_info=True)

    remove_wrapper = RawFileWrapperFactory.create_write_wrapper(
        raw_file, path_provider=RemovePathProvider
    )

    file_paths_to_remove: list[Path] = []
    for (
        file_path_to_remove,
        rel_file_path,
    ) in remove_wrapper.get_files_to_remove().items():
        if not file_path_to_remove.exists():
            logging.info(
                f"File {file_path_to_remove} does not exist. Presuming it was already removed."
            )
            continue

        if not _is_file_on_backup(
            raw_file,
            file_path_to_remove,
            rel_file_path,
            verify_against_s3=verify_against_s3,
            s3_client=s3_client,
        ):
            raise FileRemovalError(
                f"File {file_path_to_remove} failed check_file() before removal."
            )

        logging.info(f"Marking file {file_path_to_remove} for removal .. ")

        file_paths_to_remove.append(file_path_to_remove)

    base_raw_file_path_to_remove = remove_wrapper.get_folder_to_remove()

    if file_paths_to_remove:
        if base_raw_file_path_to_remove is not None:  # Bruker case
            _change_folder_permissions(base_raw_file_path_to_remove)

        _remove_files(file_paths_to_remove)

    if base_raw_file_path_to_remove is not None:  # Bruker case
        _remove_folder(base_raw_file_path_to_remove)

    raw_file_store.update(
        raw_file_id, instrument_file_status=InstrumentFileStatus.PURGED
    )


def _change_folder_permissions(base_raw_file_path_to_remove: Path) -> None:
    """Make all subfolders in base_raw_file_path_to_remove writeable.

    For reasons known only to Bruker, the .m subfolder carrying the methods is not writeable by default (permissions dr-xr-xr-x)
    """
    for sub_path in base_raw_file_path_to_remove.rglob("*"):
        if sub_path.is_dir():
            logging.info(f"Making {sub_path} writeable..")
            sub_path.chmod(0o775)


def _remove_files(file_paths_to_remove: Sequence[Path]) -> None:
    """Remove files.

    :param file_paths_to_remove: list of absolute file paths to remove

    :raises: FileRemovalError if removing a file fails.
    """
    logging.info(f"removing files {file_paths_to_remove}")
    try:
        for file_path_to_remove in file_paths_to_remove:
            logging.info(f"Removing file {file_path_to_remove} ..")
            file_path_to_remove.unlink()
    except Exception as e:
        raise FileRemovalError(f"Error removing {file_path_to_remove}: {e}") from e


def _remove_folder(folder_path_to_remove: Path) -> None:
    """Remove folder.

    :param folder_path_to_remove: absolute path to raw data folder to remove

    :raises: FileRemovalError if removing a file fails.
    """
    if folder_path_to_remove.exists() and folder_path_to_remove.is_dir():
        try:
            _delete_empty_directory(folder_path_to_remove)
        except Exception as e:
            raise FileRemovalError(
                f"Error removing {folder_path_to_remove}: {e}"
            ) from e


def _delete_empty_directory(directory_path: Path) -> None:
    """Recursively delete directory if it is empty or only contains empty directories."""
    logging.info(f"Deleting directory {directory_path} ..")
    for sub_path in directory_path.glob("*"):
        if sub_path.is_dir():
            _delete_empty_directory(sub_path)
    directory_path.rmdir()  # rmdir only removes empty directories


def remove_raw_files(ti: TaskInstance, **kwargs) -> None:
    """Remove files/folders from the instrument backup folder."""
    del kwargs  # unused

    verify_against_s3 = get_purging_verification_type() == S3_SWITCH
    s3_client = _create_s3_client() if verify_against_s3 else None

    raw_file_ids_to_remove = get_xcom(
        ti, XComKeys.FILES_TO_REMOVE, task_ids=Tasks.GET_RAW_FILES_TO_REMOVE
    )

    errors = defaultdict(list)
    for (
        instrument_id,
        raw_file_ids,
    ) in raw_file_ids_to_remove.items():
        logging.info(
            f"Removing for {instrument_id} {len(raw_file_ids)} files: {raw_file_ids}"
        )
        for raw_file_id in raw_file_ids:
            error = None
            try:
                _safe_remove_files(
                    raw_file_id,
                    verify_against_s3=verify_against_s3,
                    s3_client=s3_client,
                )
            except FileRemovalError as e:
                error = f"Error: {e}"
            except Exception as e:  # noqa: BLE001
                error = f"Unknown error: {e} {traceback.format_exc()}"
            finally:
                if error:
                    msg = f"Error for {raw_file_id}: {error}"
                    errors[instrument_id].append(msg)
                    logging.error(error)

    if errors:
        _raise_on_too_many_errors(errors)

    logging.info("File removal finished successfully!")

    # Fail in case raw file selection failed in the upstream task to make these errors transparent in Airflow UI:
    if instruments_with_errors := get_xcom(
        ti, XComKeys.INSTRUMENTS_WITH_ERRORS, task_ids=Tasks.GET_RAW_FILES_TO_REMOVE
    ):
        logging.warning(
            "There were errors in the `get_raw_files_to_remove` task, i.e. while gathering the files to remove:"
        )
        error_details = f"Error in previous task {Tasks.GET_RAW_FILES_TO_REMOVE} for {instruments_with_errors}"
        _update_file_remover_status(KrakenStatusValues.ERROR, error_details)
        raise AirflowFailException(
            f"Error in previous task {Tasks.GET_RAW_FILES_TO_REMOVE} for {instruments_with_errors=}. Check the logs there."
        )

    _update_file_remover_status(KrakenStatusValues.OK)


def _raise_on_too_many_errors(
    errors: defaultdict[Any, list],
    max_tolerated_removal_errors_per_instrument: int = MAX_TOLERATED_REMOVAL_ERRORS_PER_INSTRUMENT,
) -> None:
    """Raise if too many errors have been gathered."""
    logging.warning(
        "There were errors in the `remove_raw_files` task, i.e. while actually removing them:"
    )
    all_errors = []
    too_many_errors = False
    for instrument_id, error_list in errors.items():
        errors_pretty = "\n  - ".join(error_list)
        logging.error(
            f"Errors removing files for {instrument_id}:\n{errors_pretty}\n\n"
        )
        all_errors.extend(error_list)
        if len(error_list) > max_tolerated_removal_errors_per_instrument:
            too_many_errors = True

    error_details = "; ".join(all_errors)
    if too_many_errors:
        _update_file_remover_status(KrakenStatusValues.ERROR, error_details)
        raise AirflowFailException("Errors removing files.")
    errors_pretty = "\n  - ".join(all_errors)
    logging.warning(
        f"There were errors but too few to consider the task failed: \n  - {errors_pretty}"
    )
