"""Business logic for S3 backup operations."""

import logging
import time
from pathlib import Path

from airflow.providers.amazon.aws.hooks.base_aws import BaseAwsConnection
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance as TaskInstance
from boto3.s3.transfer import TransferConfig
from botocore.exceptions import BotoCoreError, ClientError

from pipeline.lib.common.constants import S3_UPLOAD_CHUNK_SIZE_MB
from pipeline.lib.common.exceptions import S3UploadFailedException
from pipeline.lib.common.keys import DagContext, DagParams
from pipeline.lib.file_handling.file_operations import ETAG_SEPARATOR
from pipeline.lib.s3.client import (
    S3_BUCKET_NOT_FOUND_ERROR_CODE,
    bucket_exists,
    create_bucket,
    get_etag,
    get_s3_client,
    get_transfer_config,
    upload_file_to_s3,
)
from pipeline.lib.s3.s3_utils import (
    S3_FILE_NOT_FOUND_ETAG,
    S3_KEY_SEPARATOR,
    S3_PROTOCOL_PREFIX,
    is_upload_needed,
    normalize_bucket_name,
)
from shared.config.yamlsettings import get_s3_upload_config
from shared.db import raw_files as raw_file_store
from shared.domain.raw_files import BackupStatus, RawFile, get_created_at_year_month


def upload_raw_file_to_s3(ti: TaskInstance, **kwargs) -> None:
    """Upload raw file to S3 bucket.

    This function:
    1. Checks if S3 backup is enabled in config
    2. Pre-validates bucket exists
    4. Sets backup status to IN_PROGRESS
    5. For each file in file_info:
       - Calculate local ETag
       - Skip if already uploaded with matching ETag
       - Upload to S3 using multipart upload
       - Verify remote ETag matches
    6. On success: set backup_status = DONE, save s3_upload_path and s3_etag
    7. On failure: set backup_status = FAILED, log error (non-blocking)

    Args:
        ti: TaskInstance from Airflow
        **kwargs: Contains raw_file_id in params

    """
    del ti  #    unused
    s3_config = get_s3_upload_config()
    region = s3_config["region"]
    bucket_prefix = s3_config["bucket_prefix"]
    auto_create_buckets = s3_config.get("auto_create_buckets", False)
    if not region or not bucket_prefix:
        raise S3UploadFailedException(
            "S3 backup enabled but region or bucket_prefix not configured in yaml"
        )

    raw_file_id = kwargs[DagContext.PARAMS][DagParams.RAW_FILE_ID]
    raw_file = raw_file_store.get(raw_file_id, include_file_info=True)

    internal_target_folder_path = Path(
        kwargs[DagContext.PARAMS][DagParams.INTERNAL_TARGET_FOLDER_PATH]
    )

    bucket_name = normalize_bucket_name(
        raw_file.project_id,
        bucket_prefix,
    )
    transfer_config = get_transfer_config(S3_UPLOAD_CHUNK_SIZE_MB)

    logging.info(f"Starting S3 upload for {raw_file_id} to {bucket_name=} {region=}")

    raw_file_store.update(raw_file_id, backup_status=BackupStatus.UPLOAD_IN_PROGRESS)

    try:
        s3_client = get_s3_client(region)

        bucket_exists_, error_msg, error_code = bucket_exists(bucket_name, s3_client)
        if not bucket_exists_:
            if error_code == S3_BUCKET_NOT_FOUND_ERROR_CODE and auto_create_buckets:
                create_bucket(bucket_name, region, s3_client)
            else:
                raise S3UploadFailedException(error_msg)  # noqa: TRY301

        file_path_to_target_path_and_etag, key_prefix = _prepare_upload(
            raw_file, internal_target_folder_path
        )

        start_time = time.time()
        _upload_files(
            file_path_to_target_path_and_etag,
            bucket_name,
            transfer_config,
            s3_client,
        )

        upload_duration = time.time() - start_time
        file_size_mb = (raw_file.size or 0) / (1024 * 1024)
        upload_rate = file_size_mb / max(upload_duration, 0.00001)
        logging.info(
            f"S3 backup completed for {raw_file_id} ({file_size_mb:.1f} MB in {upload_duration:.1f}s, {upload_rate:.1f} MB/s)"
        )

    except (BotoCoreError, ClientError, Exception) as e:
        msg = f"S3 upload failed for {raw_file_id}: {type(e).__name__} - {e}"
        raise S3UploadFailedException(msg) from e
    else:
        raw_file_store.update(
            raw_file_id,
            backup_status=BackupStatus.UPLOAD_DONE,
            s3_upload_path=f"{S3_PROTOCOL_PREFIX}{bucket_name}"
            if not key_prefix
            else f"{S3_PROTOCOL_PREFIX}{bucket_name}/{key_prefix}",
        )


def _prepare_upload(
    raw_file: RawFile,
    target_folder_path: Path,
) -> tuple[dict[Path, tuple[str, str]], str]:
    """Prepare mapping of local file paths to S3 keys and local ETags."""
    file_path_to_target_path_and_etag: dict[Path, tuple[str, str]] = {}

    key_prefix = _get_key_prefix(raw_file)

    for rel_file_path, size_and_hashes in raw_file.get_file_info().items():
        logging.info(
            f"Preparing file info for upload: {rel_file_path=} {size_and_hashes=}"
        )

        etag = next(iter(size_and_hashes[2:]), None)
        if etag is None:
            raise ValueError(f"No etag in file_info of {rel_file_path}.")
        local_etag = etag.split(ETAG_SEPARATOR)[0]

        s3_key = key_prefix + rel_file_path
        file_path_to_target_path_and_etag[target_folder_path / rel_file_path] = (
            s3_key,
            local_etag,
        )

    return file_path_to_target_path_and_etag, key_prefix


def _get_key_prefix(raw_file: RawFile) -> str:
    """Get S3 key prefix based on raw file metadata.

    If raw file is not part of a project, use instrument ID and creation date.
    If raw file is a .wiff file, use the raw file ID as prefix.

    """
    key_prefixes = []
    if not raw_file.has_project:
        # fallback buckets get organized by instrument and date
        key_prefixes.append(
            f"{raw_file.instrument_id}{S3_KEY_SEPARATOR}{get_created_at_year_month(raw_file)}"
        )

    if raw_file.id.endswith(".wiff"):  # TODO: use instrument_type here
        key_prefixes.append(raw_file.id)

    if key_prefixes:
        key_prefixes.append("")

    return S3_KEY_SEPARATOR.join(key_prefixes)


def _upload_files(
    file_path_to_target_path_and_etag: dict[Path, tuple[str, str]],
    bucket_name: str,
    transfer_config: TransferConfig,
    s3_client: BaseAwsConnection,
) -> None:
    """Upload all files belonging to a raw file to S3 with ETag verification."""
    for local_file_path, (
        s3_key,
        local_etag,
    ) in file_path_to_target_path_and_etag.items():
        logging.info(
            f"Checking if upload required: {local_file_path} to s3://{bucket_name}/{s3_key} {local_etag=}"
        )

        try:
            if not is_upload_needed(bucket_name, s3_key, local_etag, s3_client):
                continue
        except ValueError as e:
            raise S3UploadFailedException(e) from e

        upload_file_to_s3(
            local_file_path, bucket_name, s3_key, transfer_config, s3_client
        )

        remote_etag, _ = get_etag(bucket_name, s3_key, s3_client)

        if local_etag != remote_etag or remote_etag is S3_FILE_NOT_FOUND_ETAG:
            msg = f"ETag mismatch for {s3_key}: local {local_etag} != remote {remote_etag}"
            raise S3UploadFailedException(msg)

        logging.info(f"Successfully uploaded {s3_key}, ETag verified: {remote_etag}")
