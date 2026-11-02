"""Tests for the YamlSettings class."""

import os
from collections.abc import Generator
from unittest.mock import MagicMock, mock_open, patch

import pytest
from pytz.exceptions import UnknownTimeZoneError


@pytest.fixture(autouse=True)
def mock_env_for_import() -> Generator[None, None, None]:
    """Set ENV_NAME to test before any imports to prevent initialization issues."""
    with patch.dict(os.environ, {"ENV_NAME": "_test_"}):
        yield


@patch("shared.yamlsettings.os.getenv")
@patch("shared.yamlsettings.Path")
def test_loads_alphakraken_yaml_successfully(
    mock_path: MagicMock,
    mock_get_env_variable: MagicMock,
) -> None:
    """Test that the settings are loaded successfully from a YAML file."""
    # Clear any existing instance to ensure fresh test
    from shared.yamlsettings import YamlSettings

    mock_get_env_variable.return_value = "sandbox"

    yaml_content = """
    instruments:
      instrument1:
        type: thermo
        skip_processing: true
        min_free_space_gb: 123
    """

    mock_path.return_value.__truediv__.return_value.exists.return_value = True
    mock_path.return_value.__truediv__.return_value.open = mock_open(
        read_data=yaml_content
    )

    # when
    settings = YamlSettings.load_alphakraken_yaml()

    assert settings == {
        "instruments": {
            "instrument1": {
                "type": "thermo",
                "skip_processing": True,
                "min_free_space_gb": 123,
            }
        }
    }


@patch("shared.yamlsettings.os.getenv")
@patch("shared.yamlsettings.Path")
def test_raises_file_not_found_error_if_file_does_not_exist(
    mock_path: MagicMock,
    mock_get_env_variable: MagicMock,
) -> None:
    """Test that a FileNotFoundError is raised if the settings file does not exist."""
    from shared.yamlsettings import YamlSettings

    mock_get_env_variable.return_value = "sandbox"
    mock_path.return_value.__truediv__.return_value.exists.return_value = False

    with pytest.raises(FileNotFoundError):
        YamlSettings.load_alphakraken_yaml()


@patch("shared.yamlsettings.os.getenv")
def test_returns_test_settings_for_test_environment(
    mock_get_env_variable: MagicMock,
) -> None:
    """Test that test settings are returned when the environment is set to test."""
    from shared.yamlsettings import YamlSettings

    mock_get_env_variable.return_value = "_test_"

    # when
    settings = YamlSettings.load_alphakraken_yaml()

    assert settings == {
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


class TestGetPurgingVerificationType:
    """Tests for get_purging_verification_type cross-validation."""

    @patch(
        "shared.yamlsettings.YAMLSETTINGS",
        {"backup": {"backup_type": "s3", "purging_verification_type": "local"}},
    )
    def test_raises_on_local_with_s3_backup(self) -> None:
        """Test that local purging verification with s3 backup raises ValueError."""
        from shared.yamlsettings import get_purging_verification_type

        with pytest.raises(
            ValueError, match="purging_verification_type='local' is not allowed"
        ):
            get_purging_verification_type()

    @patch(
        "shared.yamlsettings.YAMLSETTINGS",
        {"backup": {"backup_type": "s3", "purging_verification_type": "force_local"}},
    )
    def test_force_local_with_s3_backup(self) -> None:
        """Test that force_local is allowed with s3 backup."""
        from shared.yamlsettings import get_purging_verification_type

        assert get_purging_verification_type() == "force_local"

    @patch(
        "shared.yamlsettings.YAMLSETTINGS",
        {"backup": {"backup_type": "s3", "purging_verification_type": "s3"}},
    )
    def test_s3_with_s3_backup(self) -> None:
        """Test that s3 purging verification with s3 backup is allowed."""
        from shared.yamlsettings import get_purging_verification_type

        assert get_purging_verification_type() == "s3"


class TestGetTimezone:
    """Tests for the get_timezone function."""

    @patch(
        "shared.yamlsettings.YAMLSETTINGS", {"general": {"timezone": "Europe/Berlin"}}
    )
    def test_returns_configured_timezone(self) -> None:
        """Test that the configured timezone is returned."""
        from shared.yamlsettings import get_timezone

        assert str(get_timezone()) == "Europe/Berlin"

    @patch("shared.yamlsettings.YAMLSETTINGS", {"general": {}})
    def test_defaults_to_utc(self) -> None:
        """Test that UTC is returned if no timezone is configured."""
        from shared.yamlsettings import get_timezone

        assert str(get_timezone()) == "UTC"

    @patch(
        "shared.yamlsettings.YAMLSETTINGS", {"general": {"timezone": "Mars/Olympus"}}
    )
    def test_raises_on_unknown_timezone(self) -> None:
        """Test that an unknown timezone name raises."""
        from shared.yamlsettings import get_timezone

        with pytest.raises(UnknownTimeZoneError):
            get_timezone()


class TestGetInstruments:
    """Tests for the get_instruments function."""

    @patch(
        "shared.yamlsettings.YAMLSETTINGS",
        {"instruments": {"test1": {"type": "thermo"}, "test2": {}}},
    )
    def test_returns_type_by_instrument_id(self) -> None:
        """Test that each instrument is returned with its type, empty if none is configured."""
        from shared.yamlsettings import get_instruments

        assert get_instruments() == {"test1": "thermo", "test2": ""}

    @patch("shared.yamlsettings.YAMLSETTINGS", {})
    def test_returns_nothing_without_instruments(self) -> None:
        """Test that a yaml without instruments yields no instrument."""
        from shared.yamlsettings import get_instruments

        assert get_instruments() == {}


class TestGetNotificationSetting:
    """Tests for the get_notification_setting function."""

    @patch(
        "shared.yamlsettings.YAMLSETTINGS",
        {"general": {"notifications": {"pump_pressure_threshold_bar": 30}}},
    )
    def test_returns_configured_value_over_default(self) -> None:
        """Test that a configured value wins over the default."""
        from shared.yamlsettings import get_notification_setting

        assert get_notification_setting("pump_pressure_threshold_bar", 20) == 30

    @patch("shared.yamlsettings.YAMLSETTINGS", {"general": {"notifications": {}}})
    def test_returns_default_if_not_configured(self) -> None:
        """Test that the default is returned for a missing optional setting."""
        from shared.yamlsettings import get_notification_setting

        assert get_notification_setting("pump_pressure_threshold_bar", 20) == 20

    @patch("shared.yamlsettings.YAMLSETTINGS", {"general": {"notifications": {}}})
    def test_raises_if_required_setting_missing(self) -> None:
        """Test that a missing setting without default raises."""
        from shared.yamlsettings import get_notification_setting

        with pytest.raises(KeyError):
            get_notification_setting("ops_alerts_url")
