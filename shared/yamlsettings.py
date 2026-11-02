"""Module to load and access the alphakraken.yaml settings."""

import logging
import os
from pathlib import Path
from typing import Any, cast

import pytz
import yaml
from pytz.tzinfo import BaseTzInfo

from shared.keys import EnvVars, InternalPaths


class YamlKeys:
    """Keys for accessing the alphakraken.yaml settings."""

    GENERAL = "general"
    INSTRUMENTS = "instruments"

    TIMEZONE = "timezone"

    TYPE = "type"

    MOUNTS = "mounts"

    BACKUP = "backup"

    DISPLAY_PATHS = "display_paths"

    RUNNERS = "runners"

    NOTIFICATIONS = "notifications"
    OPS_ALERTS_URL = "ops_alerts_url"
    BUSINESS_ALERTS_URL = "business_alerts_url"
    USER_ALERTS_URL = "user_alerts_url"
    DEBUG_MESSENGER_ID = "debug_messenger_id"
    WEBAPP_URL = "webapp_url"
    INSTRUMENT_STALL_INSTRUMENT_IDS = "instrument_stall_instrument_ids"
    FREE_SPACE_THRESHOLD_GB = "free_space_threshold_gb"
    FILE_SYSTEM_FREE_SPACE_THRESHOLDS_GB = "file_system_free_space_thresholds_gb"
    LOCAL_FREE_SPACE_THRESHOLD_GB = "local_free_space_threshold_gb"
    PUMP_PRESSURE_THRESHOLD_BAR = "pump_pressure_threshold_bar"
    PUMP_PRESSURE_ABSOLUTE_THRESHOLD_BAR = "pump_pressure_absolute_threshold_bar"
    ALERT_DESTINATIONS = "alert_destinations"

    class Backup:
        """Keys for accessing backup configuration in the yaml config."""

        # TODO: incorporate

        TYPE = "backup.backup_type"
        S3_REGION = "backup.s3.region"
        S3_BUCKET_PREFIX = "backup.s3.bucket_prefix"


class YamlSettings:
    """Class to load and access the alphakraken.yaml settings as a singleton."""

    _instance: dict[str, Any] | None = None

    def __new__(cls) -> dict[str, Any]:
        """Get a new or existing instance of the YamlSettings class."""
        if cls._instance is None:
            cls._instance = cls.load_alphakraken_yaml()
        return cls._instance.copy()

    @classmethod
    def load_alphakraken_yaml(cls) -> dict[str, Any]:
        """Load alphakraken settings from a YAML file."""
        env_name = os.getenv(EnvVars.ENV_NAME)

        file_name = f"alphakraken.{env_name}.yaml"
        file_path = Path(InternalPaths.ENVS_PATH) / file_name
        if env_name == "_test_":
            # TODO: this is to make the tests happy, but it should be handled differently
            logging.warning("Using 'test' environment, this is an error in production!")
            return {
                "instruments": {"_test1_": {"type": "thermo"}},
                "general": {
                    "notifications": {
                        "ops_alerts_url": "json://test-webhook.example.com",
                        "business_alerts_url": "json://test-webhook.example.com",
                        "webapp_url": "http://localhost:8501",
                        "free_space_threshold_gb": 200,
                        "file_system_free_space_thresholds_gb": {
                            "backup": 500,
                            "output": 300,
                        },
                        "local_free_space_threshold_gb": 10,
                        "pump_pressure_threshold_bar": 20,
                        "pump_pressure_absolute_threshold_bar": 480,
                        "alert_destinations": {
                            "StaleStatusAlert": ["ops"],
                            "DiskSpaceAlert": ["ops"],
                            "HealthCheckFailedAlert": ["ops"],
                            "StatusPileUpAlert": ["ops"],
                            "InstrumentFilePileUpAlert": ["ops"],
                            "InstrumentStallAlert": ["ops"],
                            "RawFileErrorAlert": ["ops"],
                            "S3UploadFailureAlert": ["ops"],
                            "PumpPressureIncreaseAlert": ["business", "user"],
                            "PumpPressureHighAlert": ["business", "user"],
                            "QueueStopAlert": ["user"],
                        },
                    }
                },
                "display_paths": {
                    "backup": "./tmp/test/backup",
                    "output": "./tmp/test/output",
                    "settings": "./tmp/test/settings",
                    "software": "./tmp/test/software",
                },
                "runners": [
                    {
                        "name": "slurm",
                        "engine": "slurm",
                        "os": "linux",
                        "ssh_connection_id_prefix": "cluster_ssh_connection",
                        "view": {
                            "backup": "./tmp/test/backup",
                            "output": "./tmp/test/output",
                            "settings": "./tmp/test/settings",
                            "software": "./tmp/test/software",
                        },
                    },
                    {
                        "name": "docker",
                        "engine": "docker",
                        "os": "linux",
                        "view": {
                            "backup": "./tmp/test/backup",
                            "output": "./tmp/test/output",
                            "settings": "./tmp/test/settings",
                            "software": "./tmp/test/software",
                        },
                    },
                    {
                        "name": "file_based",
                        "engine": "file_based",
                        "os": "linux",
                        "view": {
                            "backup": "./tmp/test/backup",
                            "output": "./tmp/test/output",
                            "settings": "./tmp/test/settings",
                            "software": "./tmp/test/software",
                        },
                    },
                ],
            }

        if not file_path.exists():
            raise FileNotFoundError(
                f"Settings file {file_name} not found at {file_path}"
            )

        with file_path.open() as file:
            logging.info(f"Loading settings from {file_path}")
            return yaml.safe_load(file)


YAMLSETTINGS: dict[str, Any] = cast(dict[str, Any], YamlSettings())


_REQUIRED = object()


def get_notification_setting(setting_key: str, default: Any = _REQUIRED) -> Any:
    """Get a notification setting from the yaml settings, or the default if given and not set."""
    setting_value = (
        YAMLSETTINGS.get(YamlKeys.GENERAL, {})
        .get(YamlKeys.NOTIFICATIONS, {})
        .get(setting_key)
    )

    if setting_value is None:
        if default is not _REQUIRED:
            return default
        raise KeyError(
            f"Key `{YamlKeys.GENERAL}.{YamlKeys.NOTIFICATIONS}.{setting_key}` not found in alphakraken.yaml."
        )

    return setting_value


def get_instruments() -> dict[str, str]:
    """Return the type of each instrument of the yaml settings, keyed by instrument id."""
    return {
        instrument_id: config.get(YamlKeys.TYPE, "")
        for instrument_id, config in YAMLSETTINGS.get(YamlKeys.INSTRUMENTS, {}).items()
    }


DEFAULT_TIMEZONE = "UTC"


def get_timezone() -> BaseTzInfo:
    """Get the timezone that the webapp displays timestamps in."""
    timezone_name = YAMLSETTINGS.get(YamlKeys.GENERAL, {}).get(  # type: ignore[possibly-unbound-attribute]
        YamlKeys.TIMEZONE, DEFAULT_TIMEZONE
    )
    return pytz.timezone(timezone_name)


S3_SWITCH = "s3"


def is_s3_upload_enabled() -> bool:
    """Return whether S3 backup is enabled in the yaml settings."""
    return YAMLSETTINGS.get("backup", {}).get("backup_type", "local") == S3_SWITCH  # type: ignore[possibly-unbound-attribute]


def get_purging_verification_type() -> str:
    """Return the purging verification type from the yaml settings."""
    backup_config = YAMLSETTINGS.get("backup", {})  # type: ignore[possibly-unbound-attribute]

    backup_type = backup_config["backup_type"]
    purging_verification_type = backup_config["purging_verification_type"]

    if backup_type == S3_SWITCH and purging_verification_type not in [
        "s3",
        "force_local",
    ]:
        raise ValueError(
            f"purging_verification_type='{purging_verification_type}' is not allowed when backup_type='{backup_type}'. "
            "Use purging_verification_type='force_local' to explicitly verify against local backup, or 's3' to verify against S3."
        )

    return purging_verification_type


def get_s3_upload_config() -> dict[str, Any]:
    """Get the S3 backup configuration from the yaml settings."""
    return YAMLSETTINGS.get("backup", {}).get("s3", {})  # type: ignore[possibly-unbound-attribute]
