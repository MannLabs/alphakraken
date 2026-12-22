"""Module to access constant and dynamic settings (given by the alphakraken.yaml file)."""

import os
from pathlib import Path
from typing import Any

import yaml

from pipeline.lib.common.keys import InstrumentKeys
from shared.config.yamlsettings import YAMLSETTINGS, YamlKeys
from shared.keys import EnvVars, InternalPaths


class TimingsYamlKeys:
    """Keys for accessing the timings.yaml settings."""

    FILE_REMOVER_SCHEDULE = "file_remover_schedule"
    FILE_SENSOR_POKE_INTERVAL_S = "file_sensor_poke_interval_s"
    ACQUISITION_MONITOR_POKE_INTERVAL_S = "acquisition_monitor_poke_interval_s"
    JOB_MONITOR_POKE_INTERVAL_S = "job_monitor_poke_interval_s"
    CLUSTER_POLLER_INTERVAL_S = "cluster_poller_interval_s"
    CLUSTER_POLLER_RECONNECT_DELAY_S = "cluster_poller_reconnect_delay_s"
    CLUSTER_POLLER_LOOP_DURATION_M = "cluster_poller_loop_duration_m"
    CLUSTER_POLLER_MAX_STALENESS_S = "cluster_poller_max_staleness_s"
    RAW_DATA_COPY_TASK_TIMEOUT_M = "raw_data_copy_task_timeout_m"
    DEFAULT_FILE_MOVE_DELAY_M = "default_file_move_delay_m"


TIMINGS_YAML_PATH = Path(InternalPaths.CONFIG_PATH) / "timings.yaml"
if os.getenv(EnvVars.ENV_NAME) == "_test_":
    # tests run outside the container: read the repository's file
    TIMINGS_YAML_PATH = Path(__file__).parents[4] / "config" / "timings.yaml"

with TIMINGS_YAML_PATH.open() as _file:
    _TIMINGS_YAML: dict[str, Any] = yaml.safe_load(_file)


class Timings:
    """Timing constants and settings (given by the timings.yaml file)."""

    FILE_REMOVER_SCHEDULE: str = _TIMINGS_YAML[TimingsYamlKeys.FILE_REMOVER_SCHEDULE]

    FILE_SENSOR_POKE_INTERVAL_S: int = _TIMINGS_YAML[
        TimingsYamlKeys.FILE_SENSOR_POKE_INTERVAL_S
    ]
    ACQUISITION_MONITOR_POKE_INTERVAL_S: int = _TIMINGS_YAML[
        TimingsYamlKeys.ACQUISITION_MONITOR_POKE_INTERVAL_S
    ]
    JOB_MONITOR_POKE_INTERVAL_S: int = _TIMINGS_YAML[
        TimingsYamlKeys.JOB_MONITOR_POKE_INTERVAL_S
    ]

    RAW_DATA_COPY_TASK_TIMEOUT_M: int = _TIMINGS_YAML[
        TimingsYamlKeys.RAW_DATA_COPY_TASK_TIMEOUT_M
    ]

    DEFAULT_FILE_MOVE_DELAY_M: int = _TIMINGS_YAML[
        TimingsYamlKeys.DEFAULT_FILE_MOVE_DELAY_M
    ]

    CLUSTER_POLLER_INTERVAL_S: int = _TIMINGS_YAML[
        TimingsYamlKeys.CLUSTER_POLLER_INTERVAL_S
    ]
    CLUSTER_POLLER_RECONNECT_DELAY_S: int = _TIMINGS_YAML[
        TimingsYamlKeys.CLUSTER_POLLER_RECONNECT_DELAY_S
    ]
    CLUSTER_POLLER_LOOP_DURATION_M: int = _TIMINGS_YAML[
        TimingsYamlKeys.CLUSTER_POLLER_LOOP_DURATION_M
    ]
    CLUSTER_POLLER_MAX_STALENESS_S: int = _TIMINGS_YAML[
        TimingsYamlKeys.CLUSTER_POLLER_MAX_STALENESS_S
    ]

    # TODO: check if those can be moved to yaml
    # must exceed FINALIZATION_TIMEOUT_M in AcquisitionMonitor + max length of acquisition, otherwise that fallback can never fire
    ACQUISITION_MONITOR_TIMEOUT_M: int = (24 + 2) * 60

    MOVE_RAW_FILE_TASK_TIMEOUT_M: int = 5

    GET_FILES_TO_REMOVE_TIMEOUT_M: int = 60

    REMOVE_RAW_FILE_TASK_TIMEOUT_M: int = (
        6 * 60
    )  # may run long due to hashsum calculation

    FILE_MOVE_RETRY_DELAY_M: int = 30

    # with the default retry delay of 1 minute, doubling up to the maximum: bridges a cluster outage of about 8 hours
    SUBMIT_JOB_RETRIES: int = 20
    SUBMIT_JOB_RETRY_BACKOFF_MULTIPLIER: int = 2
    SUBMIT_JOB_MAX_RETRY_DELAY_M: int = 30


class Concurrency:
    """Concurrency constants."""

    # limit to a number smaller than maximum number of runs per DAG (16) to have free slots for other tasks
    # like starting quanting or metrics calculation
    MAXNO_JOB_MONITOR_TASKS_PER_DAG: int = 14

    # limit the number of concurrent copies to not over-stress the network.
    # Note that this is a potential bottleneck, so a timeout is important here.
    MAXNO_COPY_RAW_FILE_TASKS_PER_DAG: int = 2

    # limit the number of concurrent monitors to not over-stress the network (relevant only during a catchup)
    MAXNO_MONITOR_ACQUISITION_TASKS_PER_DAG: int = 30

    MAXNO_MOVE_RAW_FILE_TASKS_PER_DAG: int = 1

    # limit the worker slots that waiting submissions can occupy while the cluster is not reachable
    MAXNO_SUBMIT_JOB_TASKS_PER_DAG: int = 4

    # backup comes before processing: needs to be larger than the time-based weights of the
    # acquisition_processor tasks (about 1.6e6 in 2026, growing by 0.5e6 per year)
    ACQUISITION_HANDLER_PRIORITY_WEIGHT: int = 5_000_000


INSTRUMENT_SETTINGS_DEFAULTS = {
    InstrumentKeys.SKIP_PROCESSING: False,
    InstrumentKeys.MIN_FREE_SPACE_GB: None,  # None -> use value from Airflow variable MIN_FREE_SPACE_GB
    InstrumentKeys.MIN_FILE_AGE_DAYS: None,  # None -> use value from Airflow variable MIN_FILE_AGE_TO_REMOVE_IN_DAYS
    InstrumentKeys.FILE_MOVE_DELAY_M: Timings.DEFAULT_FILE_MOVE_DELAY_M,
}

# local folder on the instruments to move files to after copying to pool-backup
INSTRUMENT_BACKUP_FOLDER_NAME = "Backup"  # TODO: rename this folder to "handled" or similar to avoid confusion with pool backup

DEFAULT_MIN_FILE_AGE_TO_REMOVE_D = 14  # days

MAX_TOLERATED_REMOVAL_ERRORS_PER_INSTRUMENT = 5


# TODO: move to shared?
_INSTRUMENTS = YAMLSETTINGS[YamlKeys.INSTRUMENTS].copy()


def get_instrument_ids() -> list[str]:
    """Get all IDs for all instruments."""
    return list(_INSTRUMENTS.keys())


def get_instrument_ids_with_value(key: str) -> list[tuple[str, str]]:
    """Get all IDs for all instruments together with an additional value."""
    instrument_ids = get_instrument_ids()

    return [(id_, _INSTRUMENTS[id_][key]) for id_ in instrument_ids]


def get_instrument_settings(instrument_id: str, key: str) -> Any:
    """Get a certain setting for an instrument."""
    settings_with_defaults = INSTRUMENT_SETTINGS_DEFAULTS | _INSTRUMENTS[instrument_id]
    if key not in settings_with_defaults:
        raise KeyError(
            f"Setting {key} not found for instrument {instrument_id}. {INSTRUMENT_SETTINGS_DEFAULTS=} {_INSTRUMENTS[instrument_id]=} "
        )
    return settings_with_defaults[key]
