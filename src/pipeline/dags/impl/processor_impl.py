"""Business logic for the acquisition_processor."""

import json
import logging
import re
from collections import defaultdict
from pathlib import Path, PurePath

from airflow.sdk.exceptions import AirflowFailException
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance as TaskInstance
from airflow.utils.state import TaskInstanceState

from pipeline.lib.common.constants import (
    ALPHADIA_RUN_SCRIPT_PATH,
    AlphaDiaConstants,
)
from pipeline.lib.common.exceptions import (
    QuantingFailedException,
    QuantingFailedKnownErrorException,
    QuantingFailedNewErrorException,
    QuantingFailedUnknownErrorException,
)
from pipeline.lib.common.keys import (
    TIME_ELAPSED_METRIC,
    AirflowVars,
    CustomAlphaDiaStates,
    InstrumentKeys,
    JobStates,
    TaskGroups,
    Tasks,
    XComKeys,
)
from pipeline.lib.common.paths import (
    get_internal_output_path,
    get_internal_output_path_for_raw_file,
)
from pipeline.lib.common.quanting_env import QuantingEnv
from pipeline.lib.common.settings import get_instrument_settings
from pipeline.lib.common.utils import (
    get_airflow_variable,
    get_xcom,
    put_xcom,
)
from pipeline.lib.jobs.job_handler import (
    get_job_result,
    start_job,
)
from shared.config.runners import get_runner
from shared.config.software import SOFTWARE
from shared.db import metrics as metrics_store
from shared.db import project_settings as project_settings_store
from shared.db import raw_files as raw_file_store
from shared.db import settings as settings_store
from shared.domain.raw_files import RawFile, RawFileStatus
from shared.domain.settings import Settings
from shared.keys import SoftwareTypes
from shared.paths.display_paths import get_current_output_display_base_path
from shared.paths.path_layout import get_output_folder_rel_path, get_raw_file_rel_path
from shared.paths.path_views import Locations, View
from shared.settings.config_params import (
    ConfigParamPlaceholders,
    check_config_params,
    substitute_placeholders,
)
from shared.settings.scope_resolver import resolve_scoped_settings
from shared.validation import check_for_malicious_content


def resolve_settings(raw_file_id: str) -> list[str]:
    """Resolve which settings apply to a raw file."""
    raw_file = raw_file_store.get(raw_file_id)
    instrument_id = raw_file.instrument_id

    instrument_type = get_instrument_settings(instrument_id, InstrumentKeys.TYPE)
    project_settings = project_settings_store.find([raw_file.project_id])
    settings_list = resolve_scoped_settings(
        project_settings,
        instrument_id=instrument_id,
        instrument_type=instrument_type,
        raw_file_id=raw_file_id,
    )

    if not settings_list:
        # this should not happen as this DAG should not be triggered if there are no settings
        raise AirflowFailException(
            f"No settings assigned to project '{raw_file.project_id}'."
        )

    # Create the base output folder (once per raw file).
    # Settings-specific subfolders are created later
    base_output_path = get_internal_output_path_for_raw_file(raw_file)
    base_output_path.mkdir(parents=True, exist_ok=True)

    return [s.id for s in settings_list]


def prepare_job(raw_file_id: str, settings_id: str) -> dict[str, str | int | None]:
    """Prepare the environmental variables for the job.

    :return: The quanting environment as a dict, to be passed on via XCom.
    """
    raw_file = raw_file_store.get(raw_file_id)
    settings = settings_store.get(settings_id)

    try:
        runner = get_runner(settings.runner_name)
    except KeyError as e:
        raise AirflowFailException(
            f"Settings '{settings.name}' v{settings.version}: {e.args[0]}"
        ) from e

    output_path_suffix = _get_output_path_suffix(
        get_internal_output_path_for_raw_file(raw_file, settings=settings)
    )

    quanting_env = _create_quanting_env(
        settings,
        raw_file,
        runner.view,
        output_path_suffix,
    )

    if errors := _check_content(quanting_env, settings):
        raise AirflowFailException(
            f"Quanting env validation failed for '{settings.name}': {errors}"
        )

    return quanting_env.to_dict()


def _get_output_path_suffix(internal_output_path: Path) -> str:
    """Get the suffix to disambiguate an already existing output path, empty string if none is required."""
    if not internal_output_path.exists():
        return ""

    if get_airflow_variable(AirflowVars.OUTPUT_EXISTS_MODE, "raise") != "add":
        return ""

    suffix = _find_next_free_run_suffix(internal_output_path)
    logging.info(f"Output path {internal_output_path} exists. Using suffix '{suffix}'.")
    return suffix


def _find_next_free_run_suffix(base_path: Path) -> str:
    """Find the next free `.runN` suffix for the given base path."""
    run_number = 2
    while (base_path.parent / f"{base_path.name}.run{run_number}").exists():
        run_number += 1
    return f".run{run_number}"


def _create_quanting_env(
    settings: Settings,
    raw_file: RawFile,
    view: View[PurePath],
    output_path_suffix: str = "",
) -> QuantingEnv:
    """Create a quanting environment from settings, with absolute paths as seen in `view`."""
    relative_raw_file_path = get_raw_file_rel_path(raw_file)
    raw_file_path = view.resolve(Locations.BACKUP, relative_raw_file_path)
    settings_path = view.resolve(Locations.SETTINGS, settings.name)

    relative_output_path = get_output_folder_rel_path(raw_file, settings=settings)
    if output_path_suffix:
        relative_output_path = relative_output_path.with_name(
            relative_output_path.name + output_path_suffix
        )

    output_path = view.resolve(Locations.OUTPUT, relative_output_path)

    substituted_params = _substitute_config_params(
        raw_file.id,
        relative_output_path,
        output_path,
        relative_raw_file_path,
        raw_file_path,
        settings,
        settings_path,
        settings.num_threads,
        raw_file.project_id,
    )

    custom_command = (
        _prepare_custom_command(settings, substituted_params, view)
        if settings.software_type != SoftwareTypes.ALPHADIA
        # takes its parameters from the environment, `software` being the conda environment
        else str(view.resolve(Locations.SOFTWARE, ALPHADIA_RUN_SCRIPT_PATH))
    )

    return QuantingEnv(
        raw_file_path=str(raw_file_path),
        settings_path=str(settings_path),
        output_path=str(output_path),
        relative_output_path=str(relative_output_path),
        speclib_file_name=settings.speclib_file_name,  # TODO: construct path here ?
        fasta_file_name=settings.fasta_file_name,  # TODO: construct path here ?
        config_file_name=settings.config_file_name,  # TODO: construct path here ?
        software=settings.software,
        software_type=settings.software_type,
        metrics_type=settings.metrics_type,
        custom_command=custom_command,
        # job parameters
        slurm_cpus_per_task=settings.slurm_cpus_per_task,
        slurm_mem=settings.slurm_mem,
        slurm_time=settings.slurm_time,
        slurm_partition=settings.slurm_partition,
        slurm_nodelist=settings.slurm_nodelist,
        slurm_exclude=settings.slurm_exclude,
        num_threads=settings.num_threads,
        # not required for slurm script:
        raw_file_id=raw_file.id,
        project_id=raw_file.project_id,
        settings_name=settings.name,
        settings_version=settings.version,
        relative_raw_file_path=str(relative_raw_file_path),
        config_params=substituted_params,
        runner_name=settings.runner_name,
    )


def _substitute_config_params(  # noqa: PLR0913 Too many arguments
    raw_file_id: str,
    relative_output_path: Path,
    output_path: PurePath,
    relative_raw_file_path: Path,
    raw_file_path: PurePath,
    settings: Settings,
    settings_path: PurePath,
    num_threads: int,
    project_id: str,
) -> str:
    """Resolve the placeholders in the configuration parameters of the settings."""
    if settings.config_params is None:
        return ""

    return substitute_placeholders(
        settings.config_params,
        {
            ConfigParamPlaceholders.PROJECT_ID: project_id,
            ConfigParamPlaceholders.RAW_FILE_ID: raw_file_id,
            ConfigParamPlaceholders.RAW_FILE_PATH: str(raw_file_path),
            ConfigParamPlaceholders.RELATIVE_RAW_FILE_PATH: str(relative_raw_file_path),
            ConfigParamPlaceholders.SETTINGS_PATH: str(settings_path),
            ConfigParamPlaceholders.OUTPUT_PATH: str(output_path),
            ConfigParamPlaceholders.RELATIVE_OUTPUT_PATH: str(relative_output_path),
            ConfigParamPlaceholders.NUM_THREADS: str(num_threads),
        },
    )


def _prepare_custom_command(
    settings: Settings, substituted_params: str, view: View[PurePath]
) -> str:
    """Prepare the custom command for the quanting job."""
    software_path = str(view.resolve(Locations.SOFTWARE, settings.software))

    custom_command = f"{software_path} {substituted_params}"
    logging.info(f"Custom command for quanting: {custom_command}")
    return custom_command


# TODO: revisit validation: which fields need which check, and where (webapp vs. here)
# user-controlled fields, checked strictly (no spaces, no absolute paths)
_STRICTLY_CHECKED_FIELDS = (
    "relative_raw_file_path",
    "relative_output_path",
    "speclib_file_name",
    "fasta_file_name",
    "config_file_name",
    "software",
    "software_type",
    "metrics_type",
    "raw_file_id",
    "project_id",
    "settings_name",
    "slurm_mem",
    "runner_name",
)

# composed of a yaml base path (admin configuration) and fields checked above, e.g.
# `output_path` = output base + `relative_output_path`
_UNCHECKED_FIELDS = (
    "raw_file_path",
    "settings_path",
    "output_path",
    "custom_command",
    "config_params",
    "slurm_time",  # contains ":", validated at creation, cf. `NewSettings`
    # contain "," and "[]", validated at creation and quoted by the slurm job handler
    "slurm_partition",
    "slurm_nodelist",
    "slurm_exclude",
)


def _check_content(quanting_env: QuantingEnv, settings: Settings) -> list[str]:
    """Validate the user-controlled fields of the quanting environment don't contain malicious content."""
    errors = []
    for field in _STRICTLY_CHECKED_FIELDS:
        value = getattr(quanting_env, field)
        if value and (errors_ := check_for_malicious_content(value)):
            errors.append(f"Validation error in '{value}': {errors_}")

    if settings.config_params:
        errors.extend(check_config_params(settings.config_params))

    return errors


def _get_slurm_job_id_from_log(output_path: Path) -> str | None:
    """Extract the Slurm job id from the log file, return None if file or id not existing."""
    log_file = output_path / AlphaDiaConstants.LOG_FILE_NAME
    if not log_file.exists():
        return None

    with log_file.open() as file:
        for line in file:
            if "SLURM_JOB_ID:" in line or "slurm_job_id:" in line:
                return str(int(line.split()[-1]))

    return None


def _is_automatic_retry(ti: TaskInstance) -> bool:
    """Return whether the current attempt is a retry by Airflow, i.e. not the first one since the task was created or cleared."""
    # when a task is cleared, Airflow sets `max_tries` to the last try number plus the retries
    first_try_number = ti.max_tries - (ti.task.retries or 0) + 1
    return ti.try_number > first_try_number


def submit_job(*, quanting_env_dict: dict, ti: TaskInstance) -> str:
    """Run a job on the cluster.

    :param quanting_env_dict: The quanting environment as a dict, as received via XCom.
    :param ti: The Airflow TaskInstance, used to tell an automatic retry from a manual restart.
    :return: The Slurm job ID as a string.
    """
    quanting_env = QuantingEnv.from_dict(quanting_env_dict)

    logging.info(f"Starting quanting with environment: {quanting_env}")

    # upfront check 2
    output_path = get_internal_output_path() / quanting_env.relative_output_path
    # An empty folder on an automatic retry is the leftover of an attempt that failed before submitting the job.
    # Not accepted after a manual restart: the job of the previous attempt could be pending, i.e. not have written anything yet.
    is_empty = output_path.exists() and not any(output_path.iterdir())
    if output_path.exists() and not (_is_automatic_retry(ti) and is_empty):
        msg = (
            f"Output path {output_path} already exists and is empty: the job of an earlier attempt could still be pending."
            if is_empty
            else f"Output path {output_path} already exists with different content."
        )
        output_exists_mode = get_airflow_variable(
            AirflowVars.OUTPUT_EXISTS_MODE, "raise"
        )
        if output_exists_mode == "associate":
            logging.warning(f"{msg} Trying to associate job.")

            if (extracted_job_id := _get_slurm_job_id_from_log(output_path)) is None:
                logging.exception("Could not read off job id from log file.")
                raise AirflowFailException("Job submission failed.")

            logging.warning(f"Assuming job id {extracted_job_id}...")
            return str(extracted_job_id)
        if output_exists_mode == "add":
            # prepare_job suffixes the path to a non-existent name, so this task was restarted on its own
            raise AirflowFailException(
                f"{msg} With Airflow variable output_exists_mode='add', restart the task '{Tasks.PREPARE_JOB}' instead of this one."
            )
        raise AirflowFailException(
            f"{msg} Remove it and restart this task, or set Airflow variable 'output_exists_mode' to 'associate', "
            f"or to 'add' and restart the task '{Tasks.PREPARE_JOB}' (got '{output_exists_mode}')"
        )

    output_path.mkdir(parents=True, exist_ok=True)

    job_id = start_job(quanting_env, runner_name=quanting_env.runner_name)

    # Nothing may fail the task after the submission: a retry would find the output folder
    # still empty (job pending) and submit a second job. So a failed status update is only logged.
    try:
        raw_file_store.update(
            quanting_env.raw_file_id, new_status=RawFileStatus.QUANTING
        )
    except Exception:
        logging.exception(
            f"Could not set status of {quanting_env.raw_file_id} to '{RawFileStatus.QUANTING}'."
        )

    return str(job_id)


def _get_custom_error_codes(events_jsonl_file_path: Path) -> list[str]:
    """Extract the error codes from the events.jsonl file."""
    error_codes = []
    with events_jsonl_file_path.open() as file:
        for line in file:
            try:
                data = json.loads(line.strip())
                if data.get("name") == "exception" and data.get("error_code", "") != "":
                    error_codes.append(data["error_code"])
            except json.JSONDecodeError:  # noqa: PERF203
                logging.warning(f"Skipping invalid JSON: {line.strip()}")
    return error_codes


def _get_other_error_codes(
    output_path: Path, log_file: str, error_mapping: dict[str, re.Pattern[str]]
) -> str:
    """Extract the error code from the log files of the software."""
    log_file_paths = sorted(output_path.glob(log_file))
    if not log_file_paths:
        logging.warning(f"Could not find {log_file=} in {output_path=}")
        return CustomAlphaDiaStates.NO_LOG_FILE

    lines = []
    for log_file_path in log_file_paths:
        with log_file_path.open() as file:
            lines.extend(file)

    # the decisive line is not necessarily the last one (e.g. alphaDIA logs a detail message after the error code)
    for line in reversed(lines):
        for error_code, pattern in error_mapping.items():
            if pattern.search(line):
                logging.info(f"Found error line: {line.strip()}")
                return error_code
    return CustomAlphaDiaStates.UNKNOWN_ERROR


def get_business_errors(
    raw_file: RawFile, output_path: Path, software_type: str
) -> list[str]:
    """Extract business errors from the output of the software."""
    error_codes = []
    if software_type == SoftwareTypes.ALPHADIA:
        raw_file_progress_subfolder = Path(raw_file.id).stem
        events_jsonl_path = (
            output_path
            / AlphaDiaConstants.PROGRESS_FOLDER_NAME
            / raw_file_progress_subfolder
            / AlphaDiaConstants.EVENTS_FILE_NAME
        )
        try:
            error_codes = _get_custom_error_codes(events_jsonl_path)
        except FileNotFoundError:
            logging.warning(f"Could not find {events_jsonl_path=}")

    if not error_codes:
        software_config = SOFTWARE.get(software_type)
        if software_config is None or software_config.log_file is None:
            return ["FAILED"]
        error_codes.append(
            _get_other_error_codes(
                output_path, software_config.log_file, software_config.error_mapping
            )
        )

    return error_codes


def check_job_result(*, quanting_env_dict: dict, job_id: str, ti: TaskInstance) -> dict:
    """Get info (slurm log, alphaDIA log) about a job from the cluster.

    :param quanting_env_dict: The quanting environment as a dict, as received via XCom.
    :param job_id: The Slurm job ID to check.
    :param ti: The Airflow TaskInstance, used to push error details to XCom.
    :return: Dict with ``time_elapsed`` on success.
    :raises AirflowSkipException: On known job failures (skips downstream tasks).
    :raises AirflowFailException: On unknown job failures.
    """
    quanting_env = QuantingEnv.from_dict(quanting_env_dict)

    job_status, time_elapsed = get_job_result(
        job_id, runner_name=quanting_env.runner_name
    )

    logging.info(f"Job {job_id} exited with status {job_status}.")

    # treat UNKNOWN (for slurm: neither scontrol nor sacct could determine the state) as a successful
    # completion: if the guess is wrong, downstream tasks fail anyway on the missing outputs
    if job_status in (JobStates.COMPLETED, JobStates.UNKNOWN):
        return {"time_elapsed": time_elapsed}

    if job_status in [JobStates.FAILED, JobStates.TIMEOUT] or job_status.startswith(
        JobStates.OUT_OF_MEMORY
    ):
        raw_file = raw_file_store.get(quanting_env.raw_file_id)
        output_path = get_internal_output_path() / quanting_env.relative_output_path

        if job_status == JobStates.FAILED:
            errors = get_business_errors(
                raw_file, output_path, quanting_env.software_type
            )
        elif job_status == JobStates.TIMEOUT:
            errors = ["TIMEOUT"]
        else:
            # TODO: this seems not quite right
            errors = ["OUT_OF_MEMORY"]

        metrics_store.add(
            raw_file.id,
            values={TIME_ELAPSED_METRIC: time_elapsed},
            settings_name=quanting_env.settings_name,
            settings_version=quanting_env.settings_version,
            metrics_type=quanting_env.metrics_type,
            relative_output_path=quanting_env.relative_output_path,
            output_display_base_path=get_current_output_display_base_path(),
        )

        # fail the DAG without retry on new errors to make them transparent in Airflow UI
        states_to_fail_task = [
            CustomAlphaDiaStates.UNKNOWN_ERROR,
            CustomAlphaDiaStates.NO_LOG_FILE,
        ]
        if any(state in errors for state in states_to_fail_task):
            put_xcom(ti, key=XComKeys.BRANCH_ERRORS, value=";".join(errors))
            raise QuantingFailedNewErrorException(f"new error: {errors=}")

        put_xcom(ti, key=XComKeys.BRANCH_ERRORS, value=";".join(errors))
        raise QuantingFailedKnownErrorException(f"known error: {errors=}")

    # unknown state: fail the DAG without retry
    put_xcom(ti, key=XComKeys.BRANCH_ERRORS, value=f"unknown_job_status: {job_status}")
    raise QuantingFailedUnknownErrorException(f"unknown_job_status: {job_status}")


def compute_metrics(
    *,
    quanting_env_dict: dict,
    time_elapsed: int | None = None,
) -> None:
    """Compute metrics from the quanting results and store them in the database.

    :param quanting_env_dict: The quanting environment as a dict, as received via XCom.
    :param time_elapsed: Elapsed time from the quanting job, added to metrics if provided.
    """
    # imported here as it pulls in pandas (~1s), which would otherwise slow down every task of this DAG
    from pipeline.lib.metrics.metrics_calculator import calc_metrics  # noqa: PLC0415

    quanting_env = QuantingEnv.from_dict(quanting_env_dict)

    metrics_type = quanting_env.metrics_type
    output_path = get_internal_output_path() / quanting_env.relative_output_path

    metrics = calc_metrics(output_path, metrics_type=metrics_type)

    if time_elapsed is not None:  # TODO: find a better way to handle this also for msqc
        metrics[TIME_ELAPSED_METRIC] = time_elapsed

    metrics_store.add(
        quanting_env.raw_file_id,
        metrics_type=quanting_env.metrics_type,
        values=metrics,
        settings_name=quanting_env.settings_name,
        settings_version=quanting_env.settings_version,
        relative_output_path=quanting_env.relative_output_path,
        output_display_base_path=get_current_output_display_base_path(),
    )


_TASK_GROUP_PREFIX = f"{TaskGroups.PROCESSING}."
_PREPARE_JOB_TASK_ID = f"{_TASK_GROUP_PREFIX}{Tasks.PREPARE_JOB}"
_CHECK_RESULT_TASK_ID = f"{_TASK_GROUP_PREFIX}{Tasks.CHECK_JOB_RESULT}"


def finalize_raw_file_status(ti: TaskInstance, raw_file_id: str) -> None:
    """Set the final status for the raw file based on all pipeline branch outcomes.

    Inspects all parallel branch outcomes and sets the final status:
    - DONE if all branches succeeded
    - QUANTING_FAILED if some branches had known business errors (no Airflow failures)
    - ERROR if any branch had an Airflow failure
    """
    branch_states = _get_branch_states(ti)

    if not branch_states:
        raise AirflowFailException(
            "No branch task instances found in DAG run. Did any of the branches run?"
        )

    airflow_errors, business_errors = _extract_errors(branch_states, ti)

    if airflow_errors:
        all_errors = airflow_errors + business_errors
        details = _build_status_details(all_errors)
        logging.info(
            f"{len(airflow_errors)} branch(es) failed for {raw_file_id}: {details}"
        )
        raw_file_store.update(
            raw_file_id, new_status=RawFileStatus.ERROR, status_details=details
        )
        raise QuantingFailedException(details)

    if business_errors:
        details = _build_status_details(business_errors)
        logging.info(
            f"{len(business_errors)} branch(es) with business errors for {raw_file_id}: {details}"
        )
        raw_file_store.update(
            raw_file_id,
            new_status=RawFileStatus.QUANTING_FAILED,
            status_details=details,
        )
        # this is just to find such tasks in the UI more easily
        raise QuantingFailedKnownErrorException(details)

    raw_file_store.update(
        raw_file_id, new_status=RawFileStatus.DONE, status_details=None
    )


def _get_branch_states(ti: TaskInstance) -> dict[int, dict[str, str | None]]:
    """Return the state of every processing-branch task, keyed by map index and task id.

    Non-mapped tasks (map_index=-1) and removed tasks (stale map indexes from a
    previous attempt with more settings) are excluded.
    """
    # undocumented return shape (cf. execution_api/routes/task_instances.py):
    # {run_id: {"<task_id>": state, "<task_id>_<map_index>": state}}, no escaping,
    # so task ids must not end in "_<digits>"
    states = ti.get_task_states(
        dag_id=ti.dag_id,
        task_group_id=TaskGroups.PROCESSING,
        run_ids=[ti.run_id],
    ).get(ti.run_id, {})

    branch_states: dict[int, dict[str, str | None]] = defaultdict(dict)
    for key, state in states.items():
        if state == TaskInstanceState.REMOVED:
            # removal can happen if the DAG is re-run after a setting was removed
            continue
        task_id, _, map_index = key.rpartition("_")
        if map_index.isdigit():
            branch_states[int(map_index)][task_id] = state
    return branch_states


def _extract_errors(
    branch_states: dict[int, dict[str, str | None]],
    ti: TaskInstance,
) -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
    """Extract errors from previous tasks of all branches."""
    airflow_errors: list[tuple[str, str]] = []
    business_errors: list[tuple[str, str]] = []

    for idx in sorted(branch_states):
        task_states = branch_states[idx]
        quanting_env_dict = get_xcom(
            ti,
            key=XComKeys.RETURN_VALUE,
            task_ids=_PREPARE_JOB_TASK_ID,
            map_indexes=idx,
            default=None,
        )
        settings_name = (
            QuantingEnv.from_dict(quanting_env_dict).settings_name
            if quanting_env_dict
            else "n/a"
        )

        # these could be business or airflow errors
        check_job_result_error_details = get_xcom(
            ti,
            key=XComKeys.BRANCH_ERRORS,
            task_ids=_CHECK_RESULT_TASK_ID,
            map_indexes=idx,
            default=None,
        )

        failed_task_ids = [
            task_id
            for task_id, state in task_states.items()
            if state == TaskInstanceState.FAILED
        ]

        if failed_task_ids:
            if not check_job_result_error_details:
                failed_task_names = ", ".join(
                    task_id.removeprefix(_TASK_GROUP_PREFIX)
                    for task_id in failed_task_ids
                )
                check_job_result_error_details = f"failed at {failed_task_names}"
            airflow_errors.append((settings_name, check_job_result_error_details))
        elif check_job_result_error_details:
            business_errors.append((settings_name, check_job_result_error_details))

    return airflow_errors, business_errors


def _build_status_details(errors: list[tuple[str, str]]) -> str:
    """Join per-branch error tuples into a single status_details string; `raw_files.update` truncates it."""
    details = "; ".join(f"[{name}] {err}" for name, err in errors)
    return f"error while processing: {details}"
