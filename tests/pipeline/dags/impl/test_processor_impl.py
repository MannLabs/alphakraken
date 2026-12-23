"""Tests for the processor_impl module."""

from collections.abc import Callable
from datetime import datetime
from pathlib import Path, PurePosixPath, PureWindowsPath
from unittest.mock import MagicMock, mock_open, patch

import pytest
import pytz
from airflow.sdk.exceptions import AirflowFailException

from pipeline.dags.impl.processor_impl import (
    _PREPARE_JOB_TASK_ID,
    _STRICTLY_CHECKED_FIELDS,
    _TASK_GROUP_PREFIX,
    _UNCHECKED_FIELDS,
    QuantingFailedKnownErrorException,
    QuantingFailedNewErrorException,
    _check_content,
    _create_quanting_env,
    _extract_errors,
    _find_next_free_run_suffix,
    _get_branch_states,
    _get_slurm_job_id_from_log,
    _is_automatic_retry,
    check_job_result,
    compute_metrics,
    finalize_raw_file_status,
    get_business_errors,
    prepare_job,
    resolve_settings,
    submit_job,
)
from pipeline.lib.common.keys import (
    JobStates,
    Tasks,
    XComKeys,
)
from pipeline.lib.common.quanting_env import QuantingEnv
from pipeline.lib.common.settings import _INSTRUMENTS
from shared.config.runners import RUNNERS, OperatingSystems, Runner, get_runner
from shared.config.software import load_software
from shared.domain.raw_files import RawFileStatus
from shared.keys import JobEngines
from shared.paths.path_views import Locations, View
from tests.pipeline.helpers import container_locations, runner_view
from tests.shared import factories

_POSIX_VIEW = View(
    "test",
    {
        Locations.BACKUP: "/some_backup_base_path",
        Locations.SETTINGS: "/some_settings_path",
        Locations.OUTPUT: "/some_output_path",
        Locations.SOFTWARE: "/some_software_base_path",
    },
    PurePosixPath,
)


@patch("pipeline.dags.impl.processor_impl.get_output_folder_rel_path")
@patch("pipeline.dags.impl.processor_impl.get_internal_output_path")
def test_create_quanting_env(
    mock_internal_output_path: MagicMock,
    mock_output_rel_path: MagicMock,
) -> None:
    """Test that _create_quanting_env builds the expected environment dict."""
    mock_output_rel_path.return_value = Path(
        "some_project_id/out_test_file.raw/test_settings_v1"
    )
    mock_internal_output_path.return_value = Path("/opt/airflow/mounts/output")

    mock_raw_file = factories.raw_file(
        id="test_file.raw",
        project_id="some_project_id",
        created_at=datetime.fromtimestamp(0, tz=pytz.utc),
        instrument_id="instrument1",
    )
    mock_settings = MagicMock()
    mock_settings.name = "test_settings"
    mock_settings.speclib_file_name = "some_speclib_file_name"
    mock_settings.fasta_file_name = "some_fasta_file_name"
    mock_settings.config_file_name = "some_config_file_name"
    mock_settings.software = "some_software"
    mock_settings.software_type = "alphadia"
    mock_settings.config_params = None
    mock_settings.metrics_type = "alphadia"
    mock_settings.version = 1
    mock_settings.slurm_cpus_per_task = 8
    mock_settings.slurm_mem = "62G"
    mock_settings.slurm_time = "02:00:00"
    mock_settings.slurm_partition = None
    mock_settings.slurm_nodelist = None
    mock_settings.slurm_exclude = None
    mock_settings.num_threads = 8
    mock_settings.runner_name = "slurm"

    result = _create_quanting_env(
        settings=mock_settings,
        raw_file=mock_raw_file,
        view=_POSIX_VIEW,
    )

    # when you adapt something here, don't forget to adapt also the submit_slurm_job.sh script
    expected = {
        "RAW_FILE_PATH": "/some_backup_base_path/instrument1/1970_01/test_file.raw",
        "SETTINGS_PATH": "/some_settings_path/test_settings",
        "OUTPUT_PATH": "/some_output_path/some_project_id/out_test_file.raw/test_settings_v1",
        "RELATIVE_OUTPUT_PATH": "some_project_id/out_test_file.raw/test_settings_v1",
        "SPECLIB_FILE_NAME": "some_speclib_file_name",
        "FASTA_FILE_NAME": "some_fasta_file_name",
        "CONFIG_FILE_NAME": "some_config_file_name",
        "SOFTWARE": "some_software",
        "SOFTWARE_TYPE": "alphadia",
        "METRICS_TYPE": "alphadia",
        "CUSTOM_COMMAND": "/some_software_base_path/alphadia/run_alphadia.sh",
        "_SLURM_CPUS_PER_TASK": 8,
        "_SLURM_MEM": "62G",
        "_SLURM_TIME": "02:00:00",
        "_SLURM_PARTITION": None,
        "_SLURM_NODELIST": None,
        "_SLURM_EXCLUDE": None,
        "NUM_THREADS": 8,
        "RAW_FILE_ID": "test_file.raw",
        "PROJECT_ID": "some_project_id",
        "SETTINGS_NAME": "test_settings",
        "SETTINGS_VERSION": 1,
        "_RUNNER_NAME": "slurm",
        "_RELATIVE_RAW_FILE_PATH": "instrument1/1970_01/test_file.raw",
        "_CONFIG_PARAMS": "",
    }
    assert result.to_dict() == expected


@patch("pipeline.dags.impl.processor_impl.get_output_folder_rel_path")
@patch("pipeline.dags.impl.processor_impl.get_internal_output_path")
def test_create_quanting_env_custom_software(
    mock_internal_output_path: MagicMock,
    mock_output_rel_path: MagicMock,
) -> None:
    """Test that _create_quanting_env handles custom software settings with parameter substitution."""
    mock_output_rel_path.return_value = Path(
        "some_project_id/out_test_file.raw/test_custom_settings_v1"
    )
    mock_internal_output_path.return_value = Path("/opt/airflow/mounts/output")

    mock_raw_file = factories.raw_file(
        id="test_file.raw",
        project_id="some_project_id",
        created_at=datetime.fromtimestamp(0, tz=pytz.utc),
        instrument_id="instrument1",
    )
    mock_settings = MagicMock()
    mock_settings.name = "test_custom_settings"
    mock_settings.speclib_file_name = "some_speclib_file_name"
    mock_settings.fasta_file_name = "some_fasta_file_name"
    mock_settings.config_file_name = ""
    mock_settings.config_params = "--qvalue 0.01 --f {{RAW_FILE_PATH}} --lib {{SETTINGS_PATH}}/some_speclib_file_name --out {{OUTPUT_PATH}} --fasta {{SETTINGS_PATH}}/some_fasta_file_name --threads {{NUM_THREADS}} --some_param {{RELATIVE_RAW_FILE_PATH}} --some_param2 {{RELATIVE_OUTPUT_PATH}}"
    mock_settings.software = "custom1.2.3"
    mock_settings.software_type = "custom"
    mock_settings.metrics_type = "custom"
    mock_settings.version = 1
    mock_settings.slurm_cpus_per_task = 8
    mock_settings.slurm_mem = "62G"
    mock_settings.slurm_time = "02:00:00"
    mock_settings.slurm_partition = None
    mock_settings.slurm_nodelist = None
    mock_settings.slurm_exclude = None
    mock_settings.num_threads = 8
    mock_settings.runner_name = "slurm"

    result = _create_quanting_env(
        settings=mock_settings,
        raw_file=mock_raw_file,
        view=_POSIX_VIEW,
    )

    expected_config_params = (
        "--qvalue 0.01 --f /some_backup_base_path/instrument1/1970_01/test_file.raw "
        "--lib /some_settings_path/test_custom_settings/some_speclib_file_name "
        "--out /some_output_path/some_project_id/out_test_file.raw/test_custom_settings_v1 "
        "--fasta /some_settings_path/test_custom_settings/some_fasta_file_name --threads 8 "
        "--some_param instrument1/1970_01/test_file.raw --some_param2 some_project_id/out_test_file.raw/test_custom_settings_v1"
    )
    expected_custom_command = (
        f"/some_software_base_path/custom1.2.3 {expected_config_params}"
    )

    expected = {
        "RAW_FILE_PATH": "/some_backup_base_path/instrument1/1970_01/test_file.raw",
        "SETTINGS_PATH": "/some_settings_path/test_custom_settings",
        "OUTPUT_PATH": "/some_output_path/some_project_id/out_test_file.raw/test_custom_settings_v1",
        "RELATIVE_OUTPUT_PATH": "some_project_id/out_test_file.raw/test_custom_settings_v1",
        "SPECLIB_FILE_NAME": "some_speclib_file_name",
        "FASTA_FILE_NAME": "some_fasta_file_name",
        "CONFIG_FILE_NAME": "",
        "SOFTWARE": "custom1.2.3",
        "SOFTWARE_TYPE": "custom",
        "METRICS_TYPE": "custom",
        "CUSTOM_COMMAND": expected_custom_command,
        "_SLURM_CPUS_PER_TASK": 8,
        "_SLURM_MEM": "62G",
        "_SLURM_TIME": "02:00:00",
        "_SLURM_PARTITION": None,
        "_SLURM_NODELIST": None,
        "_SLURM_EXCLUDE": None,
        "NUM_THREADS": 8,
        "RAW_FILE_ID": "test_file.raw",
        "PROJECT_ID": "some_project_id",
        "SETTINGS_NAME": "test_custom_settings",
        "SETTINGS_VERSION": 1,
        "_RUNNER_NAME": "slurm",
        "_RELATIVE_RAW_FILE_PATH": "instrument1/1970_01/test_file.raw",
        "_CONFIG_PARAMS": expected_config_params,
    }
    assert result.to_dict() == expected


@patch.dict(_INSTRUMENTS, {"instrument1": {"type": "thermo"}})
@patch("shared.db.raw_files.get")
@patch("shared.db.project_settings.find")
@patch("pipeline.dags.impl.processor_impl.resolve_scoped_settings")
@patch("pipeline.dags.impl.processor_impl.get_internal_output_path_for_raw_file")
def test_resolve_settings(
    mock_get_internal_output_path: MagicMock,
    mock_resolve_scoped: MagicMock,
    mock_get_settings: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
) -> None:
    """Test that resolve_settings returns settings info dicts."""
    mock_raw_file = factories.raw_file(
        id="test_file.raw",
        created_at=datetime.fromtimestamp(0, tz=pytz.utc),
        project_id="some_project_id",
        instrument_id="instrument1",
    )
    mock_get_raw_file_by_id.return_value = mock_raw_file

    mock_settings_1 = MagicMock()
    mock_settings_1.id = "sid1"
    mock_settings_1.name = "settings_A"
    mock_settings_2 = MagicMock()
    mock_settings_2.id = "sid2"
    mock_settings_2.name = "settings_B"
    mock_get_settings.return_value = [mock_settings_1, mock_settings_2]
    mock_resolve_scoped.return_value = [mock_settings_1, mock_settings_2]

    result = resolve_settings(raw_file_id="test_file.raw")

    mock_get_raw_file_by_id.assert_called_once_with("test_file.raw")
    mock_get_settings.assert_called_once_with(["some_project_id"])
    mock_resolve_scoped.assert_called_once()
    mock_get_internal_output_path.assert_called_once_with(mock_raw_file)
    mock_get_internal_output_path.return_value.mkdir.assert_called_once_with(
        parents=True, exist_ok=True
    )
    assert result == ["sid1", "sid2"]


@patch("shared.db.raw_files.get")
@patch("shared.db.project_settings.find")
@patch("pipeline.dags.impl.processor_impl.resolve_scoped_settings")
@patch("pipeline.dags.impl.processor_impl.get_instrument_settings")
def test_resolve_settings_no_settings_raise(
    mock_get_instrument_settings: MagicMock,
    mock_resolve_scoped: MagicMock,
    mock_get_settings: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
) -> None:
    """Test that resolve_settings raises an exception if no settings are found."""
    mock_raw_file = factories.raw_file(
        id="test_file.raw",
        created_at=datetime.fromtimestamp(0, tz=pytz.utc),
        project_id="some_project_id",
    )
    mock_get_raw_file_by_id.return_value = mock_raw_file

    mock_get_instrument_settings.return_value = "thermo"

    mock_get_settings.return_value = [MagicMock()]
    mock_resolve_scoped.return_value = []

    with pytest.raises(AirflowFailException):
        resolve_settings(raw_file_id="test_file.raw")


@patch("pipeline.dags.impl.processor_impl._create_quanting_env")
@patch("shared.db.settings.get")
@patch("shared.db.raw_files.get")
@runner_view("slurm", backup="/some_backup_base_path")
def test_prepare_job(
    mock_get_raw_file_by_id: MagicMock,
    mock_get_settings_by_id: MagicMock,
    mock_create_env: MagicMock,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that prepare_job orchestrates the expected calls for a single settings entry."""
    mock_raw_file = factories.raw_file(
        id="test_file.raw",
        created_at=datetime.fromtimestamp(0, tz=pytz.utc),
        project_id="some_project_id",
        instrument_id="instrument1",
    )
    mock_get_raw_file_by_id.return_value = mock_raw_file
    mock_settings = MagicMock(config_params=[])
    mock_settings.runner_name = "slurm"
    mock_get_settings_by_id.return_value = mock_settings
    mock_env = make_quanting_env()
    mock_create_env.return_value = mock_env

    result = prepare_job(raw_file_id="test_file.raw", settings_id="sid1")

    mock_get_raw_file_by_id.assert_called_once_with("test_file.raw")
    mock_get_settings_by_id.assert_called_once_with("sid1")
    mock_create_env.assert_called_once_with(
        mock_settings,
        mock_raw_file,
        get_runner("slurm").view,
        "",
    )
    assert result == mock_env.to_dict()


_WINDOWS_RUNNER = Runner(
    name="win_box",
    engine=JobEngines.SLURM,
    os=OperatingSystems.WINDOWS,
    view=View(
        "win_box",
        {
            Locations.BACKUP: r"\\server\share\backup",
            Locations.SETTINGS: r"Z:\alphakraken\settings",
            Locations.OUTPUT: r"Z:\alphakraken\output",
            Locations.SOFTWARE: r"C:\alphakraken\software",
        },
        PureWindowsPath,
    ),
    ssh_connection_id_prefix="win_box_ssh",
)


@patch.dict(RUNNERS, {"win_box": _WINDOWS_RUNNER})
@patch("shared.db.settings.get")
@patch("shared.db.raw_files.get")
def test_prepare_job_windows_runner_yields_windows_paths(
    mock_get_raw_file_by_id: MagicMock,
    mock_get_settings_by_id: MagicMock,
) -> None:
    """Test that the absolute paths follow the runner's OS while the relative ones stay posix."""
    mock_get_raw_file_by_id.return_value = factories.raw_file(
        id="test_file.raw",
        created_at=datetime.fromtimestamp(0, tz=pytz.utc),
        project_id="some_project_id",
        instrument_id="instrument1",
    )
    mock_settings = MagicMock(
        software_type="custom",
        software="tool.exe",
        config_params="--f {{RAW_FILE_PATH}} --out {{OUTPUT_PATH}}",
        num_threads=8,
        speclib_file_name=None,
        fasta_file_name=None,
        config_file_name=None,
        metrics_type="custom",
        version=1,
        slurm_cpus_per_task=8,
        slurm_mem="62G",
        slurm_time="02:00:00",
        slurm_partition=None,
        slurm_nodelist=None,
        slurm_exclude=None,
        runner_name="win_box",
    )
    mock_settings.name = "test_settings"
    mock_settings.id = "test_settings_v1"
    mock_get_settings_by_id.return_value = mock_settings

    # when
    result = prepare_job(raw_file_id="test_file.raw", settings_id="sid1")

    raw_file_path = r"\\server\share\backup\instrument1\1970_01\test_file.raw"
    output_path = (
        r"Z:\alphakraken\output\some_project_id\out_test_file.raw\test_settings_v1"
    )
    assert result["RAW_FILE_PATH"] == raw_file_path
    assert result["SETTINGS_PATH"] == r"Z:\alphakraken\settings\test_settings"
    assert result["OUTPUT_PATH"] == output_path
    assert result["_CONFIG_PARAMS"] == f"--f {raw_file_path} --out {output_path}"
    assert (
        result["CUSTOM_COMMAND"]
        == rf"C:\alphakraken\software\tool.exe --f {raw_file_path} --out {output_path}"
    )
    assert result["_RELATIVE_RAW_FILE_PATH"] == "instrument1/1970_01/test_file.raw"
    assert (
        result["RELATIVE_OUTPUT_PATH"]
        == "some_project_id/out_test_file.raw/test_settings_v1"
    )


def test_check_content_allows_resolved_config_params(
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that resolved config params pass despite their spaces and absolute paths."""
    quanting_env = make_quanting_env(
        config_params="--f /pool/backup/f.raw --out /pool/output/out_f.raw --threads 8"
    )

    errors = _check_content(quanting_env, MagicMock(config_params=None))

    assert errors == []


def test_check_content_rejects_malicious_unresolved_config_params(
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that malicious content in the config params template is rejected once."""
    quanting_env = make_quanting_env(config_params="--f /pool/backup/f.raw; rm -rf /")

    errors = _check_content(
        quanting_env, MagicMock(config_params="--f {{RAW_FILE_PATH}}; rm -rf /")
    )

    assert len(errors) == 1


def test_check_content_allows_placeholders_in_unresolved_config_params(
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that the placeholder braces of the unresolved config params pass validation."""
    quanting_env = make_quanting_env(config_params="--f /pool/backup/f.raw --threads 8")

    errors = _check_content(
        quanting_env,
        MagicMock(config_params="--f {{RAW_FILE_PATH}} --threads {{NUM_THREADS}}"),
    )

    assert errors == []


def test_check_content_rejects_unknown_placeholder(
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that a misspelled placeholder in the unresolved config params is rejected."""
    quanting_env = make_quanting_env(config_params="--f /pool/backup/f.raw")

    errors = _check_content(
        quanting_env, MagicMock(config_params="--f {{RAW_FILE_PAHT}}")
    )

    assert errors == ["Unknown placeholder: {{RAW_FILE_PAHT}}"]


def test_check_content_allows_image_name_in_software_field(
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that a docker image name in the software field is accepted."""
    quanting_env = make_quanting_env(software="alphakraken-msqc")

    errors = _check_content(quanting_env, MagicMock(config_params=None))

    assert errors == []


def test_check_content_rejects_an_absolute_software(
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that `software` must stay relative to the runner's software location, as in the webapp."""
    quanting_env = make_quanting_env(software="/usr/bin/diann")

    errors = _check_content(quanting_env, MagicMock(config_params=None))

    assert len(errors) == 1


def test_check_content_sorts_every_string_field() -> None:
    """Test that each string field of the quanting env is either checked or explicitly unchecked."""
    str_fields = {
        name
        for name, field in QuantingEnv.model_fields.items()
        if field.annotation in (str, str | None)
    }

    assert set(_STRICTLY_CHECKED_FIELDS) | set(_UNCHECKED_FIELDS) == str_fields


def test_check_content_ignores_resolved_paths(
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that windows-style resolved paths pass: their base is admin configuration, their parts are checked."""
    quanting_env = make_quanting_env(
        raw_file_path=r"\\server\share\backup\instrument1\1970_01\test_file.raw",
        settings_path=r"Z:\settings\test_settings",
        output_path=r"Z:\output\PID1\out_test_file.raw\alphadia",
        custom_command=r"run.exe Z:\output\PID1\out_test_file.raw\alphadia",
        config_params=r"--f \\server\share\backup\instrument1\1970_01\test_file.raw --threads 8",
    )

    errors = _check_content(quanting_env, MagicMock(config_params=None))

    assert errors == []


def test_check_content_skips_unset_file_names(
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that optional file names that are not set do not yield errors."""
    quanting_env = make_quanting_env(
        speclib_file_name=None, fasta_file_name=None, config_file_name=None
    )

    errors = _check_content(quanting_env, MagicMock(config_params=None))

    assert errors == []


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("relative_raw_file_path", "../instrument1/1970_01/test_file.raw"),
        ("relative_output_path", "/PID1/out_test_file.raw/test_settings_v1"),
        ("fasta_file_name", "$(rm -rf /).fasta"),
        ("project_id", "PID1;rm"),
        ("software", "alphadia; rm -rf /"),
        ("slurm_mem", "62G$X"),
    ],
)
def test_check_content_rejects_malicious_field(
    field: str, value: str, make_quanting_env: Callable[..., QuantingEnv]
) -> None:
    """Test that a malicious value in a user-controlled field yields one error."""
    quanting_env = make_quanting_env(**{field: value})

    errors = _check_content(quanting_env, MagicMock(config_params=None))

    assert len(errors) == 1


@patch("pipeline.dags.impl.processor_impl._check_content")
@patch("pipeline.dags.impl.processor_impl._create_quanting_env")
@patch("shared.db.settings.get")
@patch("shared.db.raw_files.get")
@runner_view("slurm", backup="/some_backup_base_path")
def test_prepare_job_validation_error_raises(
    mock_get_raw_file_by_id: MagicMock,
    mock_get_settings_by_id: MagicMock,
    mock_create_env: MagicMock,
    mock_check_content: MagicMock,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that prepare_job raises on validation errors in the quanting env."""
    mock_raw_file = factories.raw_file(
        id="test_file.raw",
        created_at=datetime.fromtimestamp(0, tz=pytz.utc),
        project_id="some_project_id",
        instrument_id="instrument1",
    )
    mock_get_raw_file_by_id.return_value = mock_raw_file
    mock_settings = MagicMock()
    mock_settings.runner_name = "slurm"
    mock_get_settings_by_id.return_value = mock_settings
    mock_env = make_quanting_env(software_type="custom")
    mock_create_env.return_value = mock_env
    mock_check_content.return_value = ["some_error"]

    with pytest.raises(AirflowFailException, match="some_error"):
        prepare_job(raw_file_id="test_file.raw", settings_id="sid1")

    mock_create_env.assert_called_once_with(
        mock_settings,
        mock_raw_file,
        get_runner("slurm").view,
        "",
    )
    mock_check_content.assert_called_once_with(mock_env, mock_settings)


@patch("shared.db.settings.get")
@patch("shared.db.raw_files.get")
def test_prepare_job_unknown_runner_raises(
    mock_get_raw_file_by_id: MagicMock,
    mock_get_settings_by_id: MagicMock,
) -> None:
    """Test that a settings entry naming an undeclared runner fails the task without a retry."""
    mock_get_raw_file_by_id.return_value = factories.raw_file(id="test_file.raw")
    mock_settings = MagicMock()
    mock_settings.runner_name = "no_such_runner"
    mock_get_settings_by_id.return_value = mock_settings

    with pytest.raises(AirflowFailException, match="Unknown runner 'no_such_runner'"):
        prepare_job(raw_file_id="test_file.raw", settings_id="sid1")


def test_get_slurm_job_id_from_log_returns_slurm_job_id_if_present_in_log() -> None:
    """Test that _get_slurm_job_id_from_log returns the job ID if it is present in the log."""
    log_content = "Some log content\nslurm_job_id: 12345\nMore log content"

    with (
        patch("pathlib.Path.open", mock_open(read_data=log_content)),
        patch("pathlib.Path.exists", return_value=True),
    ):
        assert _get_slurm_job_id_from_log(Path("/mock/path")) == "12345"


def test_get_slurm_job_id_from_log_returns_none_if_slurm_job_id_not_present_in_log() -> (
    None
):
    """Test that _get_slurm_job_id_from_log returns None if the job ID is not present in the log."""
    log_content = "Some log content\nNo job id here\nMore log content"
    with patch("pathlib.Path.open", mock_open(read_data=log_content)):
        # when
        assert _get_slurm_job_id_from_log(Path("/mock/path")) is None


def test_get_slurm_job_id_from_log_returns_none_if_file_not_exists() -> None:
    """Test that _get_slurm_job_id_from_log returns None if the job ID is not present in the log."""
    with patch("pathlib.Path.open") as mock_path:
        mock_path.exists.return_value = False
        # when
        assert _get_slurm_job_id_from_log(Path("/mock/path")) is None


def _submit_ti(try_number: int = 1, max_tries: int = 4) -> MagicMock:
    """Task instance of submit_job with 4 retries, by default in its very first attempt."""
    ti = MagicMock(try_number=try_number, max_tries=max_tries)
    ti.task.retries = 4
    return ti


@pytest.mark.parametrize(
    ("try_number", "max_tries", "expected"),
    [
        (1, 4, False),  # very first attempt
        (2, 4, True),  # automatic retry
        (3, 6, False),  # first attempt after a clear following 2 attempts
        (4, 6, True),  # automatic retry after a clear
    ],
)
def test_is_automatic_retry(try_number: int, max_tries: int, expected: bool) -> None:  # noqa: FBT001
    """Test that automatic retries are told apart from first attempts and manual restarts."""
    assert _is_automatic_retry(_submit_ti(try_number, max_tries)) == expected


@patch("pipeline.dags.impl.processor_impl.start_job")
@patch("shared.db.raw_files.update")
def test_submit_job_executes_ssh_command_and_stores_job_id(
    mock_update: MagicMock,
    mock_start_job: MagicMock,
    tmp_path: Path,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that the submit_job function executes the SSH command and stores the job ID."""
    # given
    relative_output_path = "PID123/out_test_file.raw/alphadia"
    output_dir = tmp_path / relative_output_path
    quanting_env = make_quanting_env(relative_output_path=relative_output_path)

    mock_start_job.return_value = "12345"
    calls = MagicMock()
    calls.attach_mock(mock_update, "update")
    calls.attach_mock(mock_start_job, "start_job")

    # when
    with container_locations(output=str(tmp_path)):
        result = submit_job(quanting_env_dict=quanting_env.to_dict(), ti=_submit_ti())

    assert result == "12345"
    assert output_dir.exists()
    # the status must be updated only once the job is submitted
    assert [c[0] for c in calls.mock_calls] == ["start_job", "update"]
    mock_start_job.assert_called_once_with(
        quanting_env,
        runner_name="slurm",
    )
    mock_update.assert_called_once_with(
        "test_file.raw", new_status=RawFileStatus.QUANTING
    )


@patch("pipeline.dags.impl.processor_impl.start_job")
@patch("shared.db.raw_files.update")
def test_submit_job_returns_job_id_if_status_update_fails(
    mock_update: MagicMock,
    mock_start_job: MagicMock,
    tmp_path: Path,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that a failed status update does not fail the task, as a retry would submit a second job."""
    # given
    quanting_env = make_quanting_env(
        relative_output_path="PID123/out_test_file.raw/alphadia"
    )
    mock_start_job.return_value = "12345"
    mock_update.side_effect = RuntimeError("db down")

    # when
    with container_locations(output=str(tmp_path)):
        result = submit_job(quanting_env_dict=quanting_env.to_dict(), ti=_submit_ti())

    assert result == "12345"


@patch("pipeline.dags.impl.processor_impl.start_job")
@patch("shared.db.raw_files.update")
def test_submit_job_keeps_status_if_submission_fails(
    mock_update: MagicMock,
    mock_start_job: MagicMock,
    tmp_path: Path,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that the status is not set to quanting if no job was submitted."""
    # given
    quanting_env = make_quanting_env(
        relative_output_path="PID123/out_test_file.raw/alphadia"
    )
    mock_start_job.side_effect = AirflowFailException("cluster down")

    # when
    with (
        container_locations(output=str(tmp_path)),
        pytest.raises(AirflowFailException),
    ):
        submit_job(quanting_env_dict=quanting_env.to_dict(), ti=_submit_ti())

    mock_update.assert_not_called()


@patch("pipeline.dags.impl.processor_impl.get_airflow_variable")
@patch("pipeline.dags.impl.processor_impl.start_job")
@patch("shared.db.raw_files.update")
def test_submit_job_empty_output_folder_exists_on_retry(
    mock_update: MagicMock,  # noqa: ARG001
    mock_start_job: MagicMock,
    mock_get_airflow_variable: MagicMock,
    tmp_path: Path,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """submit_job starts the job on an automatic retry if the output path exists but is empty."""
    # given
    (tmp_path / "output").mkdir()
    quanting_env = make_quanting_env(relative_output_path="output")
    mock_start_job.return_value = "12345"

    # when
    with container_locations(output=str(tmp_path)):
        result = submit_job(
            quanting_env_dict=quanting_env.to_dict(), ti=_submit_ti(try_number=2)
        )

    assert result == "12345"
    mock_get_airflow_variable.assert_not_called()


@patch("pipeline.dags.impl.processor_impl.get_airflow_variable", return_value="raise")
@patch("pipeline.dags.impl.processor_impl.start_job")
def test_submit_job_empty_output_folder_exists_on_manual_restart(
    mock_start_job: MagicMock,
    mock_get_airflow_variable: MagicMock,  # noqa: ARG001
    tmp_path: Path,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """submit_job does not start a job after a manual restart if the output path exists, even if empty."""
    # given
    (tmp_path / "output").mkdir()
    quanting_env = make_quanting_env(relative_output_path="output")

    # when
    with (
        container_locations(output=str(tmp_path)),
        pytest.raises(
            AirflowFailException, match="is empty: the job .* pending.*prepare_job"
        ),
    ):
        submit_job(
            quanting_env_dict=quanting_env.to_dict(),
            ti=_submit_ti(try_number=3, max_tries=6),
        )

    mock_start_job.assert_not_called()


@pytest.mark.parametrize("output_exists_mode", ["raise", "overwrite"])
@patch("pipeline.dags.impl.processor_impl.get_airflow_variable")
def test_submit_job_output_folder_exists(
    mock_get_airflow_variable: MagicMock,
    tmp_path: Path,
    make_quanting_env: Callable[..., QuantingEnv],
    output_exists_mode: str,
) -> None:
    """submit_job function raises an exception if the output path already exists, also for the removed 'overwrite'."""
    # given
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    (output_dir / "some_file").touch()
    quanting_env = make_quanting_env(relative_output_path="output")

    mock_get_airflow_variable.return_value = output_exists_mode

    # when
    with (
        container_locations(output=str(tmp_path)),
        pytest.raises(AirflowFailException),
    ):
        submit_job(quanting_env_dict=quanting_env.to_dict(), ti=_submit_ti())

    mock_get_airflow_variable.assert_called_once_with("output_exists_mode", "raise")


@patch("pipeline.dags.impl.processor_impl.get_airflow_variable")
@patch("pipeline.dags.impl.processor_impl._get_slurm_job_id_from_log")
def test_submit_job_output_folder_exists_associate(
    mock_get_slurm_job_id_from_log: MagicMock,
    mock_get_airflow_variable: MagicMock,
    tmp_path: Path,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """submit_job function returns extracted job_id if the output path already exists and mode is 'associate'."""
    # given
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    (output_dir / "some_file").touch()
    quanting_env = make_quanting_env(relative_output_path="output")

    mock_get_airflow_variable.return_value = "associate"
    mock_get_slurm_job_id_from_log.return_value = "54321"

    # when
    with container_locations(output=str(tmp_path)):
        result = submit_job(quanting_env_dict=quanting_env.to_dict(), ti=_submit_ti())

    assert result == "54321"


@patch("pipeline.dags.impl.processor_impl.get_airflow_variable")
@patch("pipeline.dags.impl.processor_impl._get_slurm_job_id_from_log")
def test_submit_job_output_folder_exists_associate_raise(
    mock_get_slurm_job_id_from_log: MagicMock,
    mock_get_airflow_variable: MagicMock,
    tmp_path: Path,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """submit_job function correctly raises if the output path already exists and mode is 'associate' and no job id."""
    # given
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    (output_dir / "some_file").touch()
    quanting_env = make_quanting_env(relative_output_path="output")

    mock_get_airflow_variable.return_value = "associate"
    mock_get_slurm_job_id_from_log.return_value = None

    # when
    with (
        container_locations(output=str(tmp_path)),
        pytest.raises(AirflowFailException),
    ):
        submit_job(quanting_env_dict=quanting_env.to_dict(), ti=_submit_ti())


def test_find_next_free_run_suffix(tmp_path: Path) -> None:
    """Test that _find_next_free_run_suffix finds the next available .runN suffix."""
    base = tmp_path / "output"
    base.mkdir()

    # base exists -> .run2
    assert _find_next_free_run_suffix(base) == ".run2"

    # base + .run2 exist -> .run3
    (tmp_path / "output.run2").mkdir()
    assert _find_next_free_run_suffix(base) == ".run3"

    # base + .run2 + .run3 exist -> .run4
    (tmp_path / "output.run3").mkdir()
    assert _find_next_free_run_suffix(base) == ".run4"


def test_find_next_free_run_suffix_base_not_exists(tmp_path: Path) -> None:
    """Test that _find_next_free_run_suffix returns .run2 when base does not exist."""
    base = tmp_path / "output"
    assert _find_next_free_run_suffix(base) == ".run2"


@patch("pipeline.dags.impl.processor_impl.get_airflow_variable")
@patch("pipeline.dags.impl.processor_impl.get_internal_output_path_for_raw_file")
@patch("pipeline.dags.impl.processor_impl._check_content")
@patch("pipeline.dags.impl.processor_impl._create_quanting_env")
@patch("shared.db.settings.get")
@patch("shared.db.raw_files.get")
@runner_view("slurm", backup="/some_backup_base_path")
def test_prepare_job_add_mode(  # noqa: PLR0913
    mock_get_raw_file_by_id: MagicMock,
    mock_get_settings_by_id: MagicMock,
    mock_create_env: MagicMock,
    mock_check_content: MagicMock,
    mock_get_internal_output_path_for_raw_file: MagicMock,
    mock_get_airflow_variable: MagicMock,
    tmp_path: Path,
) -> None:
    """Test that prepare_job passes a suffix when output_exists_mode is 'add' and output exists."""
    mock_raw_file = factories.raw_file(
        id="test_file.raw",
        created_at=datetime.fromtimestamp(0, tz=pytz.utc),
        project_id="some_project_id",
        instrument_id="instrument1",
    )
    mock_get_raw_file_by_id.return_value = mock_raw_file
    mock_settings = MagicMock(config_params=[])
    mock_settings.runner_name = "slurm"
    mock_get_settings_by_id.return_value = mock_settings
    mock_check_content.return_value = []

    # create the internal output path so the "add" logic triggers
    internal_output = tmp_path / "internal_output"
    internal_output.mkdir()
    mock_get_internal_output_path_for_raw_file.return_value = internal_output

    mock_get_airflow_variable.return_value = "add"

    prepare_job(raw_file_id="test_file.raw", settings_id="sid1")

    mock_create_env.assert_called_once_with(
        mock_settings,
        mock_raw_file,
        get_runner("slurm").view,
        ".run2",
    )


@patch("pipeline.dags.impl.processor_impl.get_output_folder_rel_path")
def test_create_quanting_env_with_suffix(
    mock_output_rel_path: MagicMock,
) -> None:
    """Test that _create_quanting_env applies the suffix to all output paths, incl. the config params."""
    mock_output_rel_path.return_value = Path(
        "some_project_id/out_test_file.raw/test_settings_v1"
    )

    mock_settings = MagicMock(
        software_type="custom",
        config_params="--out {{OUTPUT_PATH}}",
        num_threads=8,
        speclib_file_name="some_speclib_file_name",
        fasta_file_name="some_fasta_file_name",
        config_file_name="some_config_file_name",
        software="custom1.2.3",
        metrics_type="custom",
        version=1,
        slurm_cpus_per_task=8,
        slurm_mem="62G",
        slurm_time="02:00:00",
        slurm_partition=None,
        slurm_nodelist=None,
        slurm_exclude=None,
        runner_name="slurm",
    )
    mock_settings.name = "test_settings"
    mock_settings.id = "test_settings_v1"

    result = _create_quanting_env(
        settings=mock_settings,
        raw_file=factories.raw_file(
            id="test_file.raw",
            project_id="some_project_id",
            created_at=datetime.fromtimestamp(0, tz=pytz.utc),
            instrument_id="instrument1",
        ),
        view=_POSIX_VIEW,
        output_path_suffix=".run2",
    )

    assert (
        result.relative_output_path
        == "some_project_id/out_test_file.raw/test_settings_v1.run2"
    )
    assert (
        result.output_path
        == "/some_output_path/some_project_id/out_test_file.raw/test_settings_v1.run2"
    )
    assert (
        result.config_params
        == "--out /some_output_path/some_project_id/out_test_file.raw/test_settings_v1.run2"
    )


@patch("pipeline.dags.impl.processor_impl.get_airflow_variable")
@patch("pipeline.dags.impl.processor_impl.start_job")
@patch("shared.db.raw_files.update")
def test_submit_job_output_folder_exists_add(
    mock_update: MagicMock,  # noqa: ARG001
    mock_start_job: MagicMock,  # noqa: ARG001
    mock_get_airflow_variable: MagicMock,
    tmp_path: Path,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """submit_job raises when output_exists_mode is 'add' but the output path already exists."""
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    (output_dir / "some_file").touch()
    quanting_env = make_quanting_env(relative_output_path="output")
    mock_get_airflow_variable.return_value = "add"

    with (
        container_locations(output=str(tmp_path)),
        pytest.raises(
            AirflowFailException, match="restart the task 'prepare_job' instead"
        ),
    ):
        submit_job(quanting_env_dict=quanting_env.to_dict(), ti=_submit_ti())


@patch("pipeline.dags.impl.processor_impl.put_xcom")
@patch("pipeline.dags.impl.processor_impl.get_job_result")
def test_check_job_result_happy_path(
    mock_get_job_result: MagicMock,
    mock_put_xcom: MagicMock,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that check_job_result makes the expected calls."""
    quanting_env = make_quanting_env()

    mock_get_job_result.return_value = (JobStates.COMPLETED, 522)
    mock_ti = MagicMock()

    # when
    result = check_job_result(
        quanting_env_dict=quanting_env.to_dict(), job_id="12345", ti=mock_ti
    )

    assert result == {"time_elapsed": 522}
    mock_put_xcom.assert_not_called()


@patch("pipeline.dags.impl.processor_impl.put_xcom")
@patch("pipeline.dags.impl.processor_impl.get_job_result")
def test_check_job_result_unknown_state_treated_as_success(
    mock_get_job_result: MagicMock,
    mock_put_xcom: MagicMock,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that an UNKNOWN job state is treated as a successful completion."""
    quanting_env = make_quanting_env()

    mock_get_job_result.return_value = (JobStates.UNKNOWN, 522)
    mock_ti = MagicMock()

    # when
    result = check_job_result(
        quanting_env_dict=quanting_env.to_dict(), job_id="12345", ti=mock_ti
    )

    assert result == {"time_elapsed": 522}
    mock_put_xcom.assert_not_called()


@patch("pipeline.dags.impl.processor_impl.put_xcom")
@patch("pipeline.dags.impl.processor_impl.get_job_result")
def test_check_job_result_unknown_job_status(
    mock_get_job_result: MagicMock,
    mock_put_xcom: MagicMock,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that check_job_result raises on unknown quanting job status."""
    quanting_env = make_quanting_env()
    mock_get_job_result.return_value = ("SOME_JOB_STATE", 522)
    mock_ti = MagicMock()

    # when
    with pytest.raises(AirflowFailException):
        check_job_result(
            quanting_env_dict=quanting_env.to_dict(), job_id="12345", ti=mock_ti
        )

    mock_put_xcom.assert_called_once_with(
        mock_ti, key=XComKeys.BRANCH_ERRORS, value="unknown_job_status: SOME_JOB_STATE"
    )


@patch("pipeline.dags.impl.processor_impl.put_xcom")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.processor_impl.get_job_result")
@patch("pipeline.dags.impl.processor_impl.get_business_errors")
@patch("shared.db.metrics.add")
def test_check_job_result_business_error(  # noqa: PLR0913
    mock_add_metrics: MagicMock,
    mock_get_business_errors: MagicMock,
    mock_get_job_result: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
    mock_put_xcom: MagicMock,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that check_job_result behaves correctly on business errors."""
    quanting_env = make_quanting_env(
        output_path="/data/output/PID1/out_test_file.raw/test_settings_v1"
    )
    mock_raw_file = factories.raw_file(id="test_file.raw")
    mock_get_raw_file_by_id.return_value = mock_raw_file
    mock_get_job_result.return_value = ("FAILED", 522)
    mock_get_business_errors.return_value = ["error1", "error2"]
    mock_ti = MagicMock()

    # when
    with pytest.raises(QuantingFailedKnownErrorException):
        check_job_result(
            quanting_env_dict=quanting_env.to_dict(), job_id="12345", ti=mock_ti
        )

    mock_get_raw_file_by_id.assert_called_once_with("test_file.raw")
    mock_get_business_errors.assert_called_once_with(
        mock_raw_file,
        Path("/opt/airflow/mounts/output/PID1/out_test_file.raw/test_settings_v1"),
        "alphadia",
    )
    mock_add_metrics.assert_called_once_with(
        "test_file.raw",
        values={"time_elapsed": 522},
        settings_name="test_settings",
        settings_version=1,
        metrics_type="alphadia",
        relative_output_path="PID1/out_test_file.raw/test_settings_v1",
        output_display_base_path="./tmp/test/output",
    )
    mock_put_xcom.assert_called_once_with(
        mock_ti, key=XComKeys.BRANCH_ERRORS, value="error1;error2"
    )


@patch("pipeline.dags.impl.processor_impl.put_xcom")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.processor_impl.get_job_result")
@patch("pipeline.dags.impl.processor_impl.get_business_errors")
@patch("shared.db.metrics.add")
def test_check_job_result_business_error_raises(  # noqa: PLR0913
    mock_add_metrics: MagicMock,
    mock_get_business_errors: MagicMock,
    mock_get_job_result: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
    mock_put_xcom: MagicMock,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that check_job_result behaves correctly if business error is unknown."""
    quanting_env = make_quanting_env(
        output_path="/data/output/PID1/out_test_file.raw/test_settings_v1"
    )
    mock_raw_file = factories.raw_file(id="test_file.raw")
    mock_get_raw_file_by_id.return_value = mock_raw_file
    mock_get_job_result.return_value = "FAILED", 522
    mock_get_business_errors.return_value = ["error1", "__UNKNOWN_ERROR"]
    mock_ti = MagicMock()

    # when
    with pytest.raises(QuantingFailedNewErrorException):
        check_job_result(
            quanting_env_dict=quanting_env.to_dict(), job_id="12345", ti=mock_ti
        )

    mock_get_raw_file_by_id.assert_called_once_with("test_file.raw")
    mock_get_business_errors.assert_called_once_with(
        mock_raw_file,
        Path("/opt/airflow/mounts/output/PID1/out_test_file.raw/test_settings_v1"),
        "alphadia",
    )
    mock_add_metrics.assert_called_once_with(
        "test_file.raw",
        values={"time_elapsed": 522},
        settings_name="test_settings",
        settings_version=1,
        metrics_type="alphadia",
        relative_output_path="PID1/out_test_file.raw/test_settings_v1",
        output_display_base_path="./tmp/test/output",
    )
    mock_put_xcom.assert_called_once_with(
        mock_ti, key=XComKeys.BRANCH_ERRORS, value="error1;__UNKNOWN_ERROR"
    )


@patch("pipeline.dags.impl.processor_impl.put_xcom")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.processor_impl.get_job_result")
@patch("shared.db.metrics.add")
def test_check_job_result_timeout(
    mock_add_metrics: MagicMock,
    mock_get_job_result: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
    mock_put_xcom: MagicMock,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that check_job_result behaves correctly on timeout."""
    quanting_env = make_quanting_env(
        output_path="/data/output/PID1/out_test_file.raw/test_settings_v1"
    )
    mock_raw_file = factories.raw_file(id="test_file.raw")
    mock_get_raw_file_by_id.return_value = mock_raw_file
    mock_get_job_result.return_value = "TIMEOUT", 522
    mock_ti = MagicMock()

    # when
    with pytest.raises(QuantingFailedKnownErrorException):
        check_job_result(
            quanting_env_dict=quanting_env.to_dict(), job_id="12345", ti=mock_ti
        )

    mock_get_raw_file_by_id.assert_called_once_with("test_file.raw")
    mock_add_metrics.assert_called_once_with(
        "test_file.raw",
        values={"time_elapsed": 522},
        settings_name="test_settings",
        settings_version=1,
        metrics_type="alphadia",
        relative_output_path="PID1/out_test_file.raw/test_settings_v1",
        output_display_base_path="./tmp/test/output",
    )
    mock_put_xcom.assert_called_once_with(
        mock_ti, key=XComKeys.BRANCH_ERRORS, value="TIMEOUT"
    )


@patch("pipeline.dags.impl.processor_impl.put_xcom")
@patch("shared.db.raw_files.get")
@patch("pipeline.dags.impl.processor_impl.get_job_result")
@patch("shared.db.metrics.add")
def test_check_job_result_oom(
    mock_add_metrics: MagicMock,
    mock_get_job_result: MagicMock,
    mock_get_raw_file_by_id: MagicMock,
    mock_put_xcom: MagicMock,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that check_job_result behaves correctly on out of memory."""
    quanting_env = make_quanting_env(
        output_path="/data/output/PID1/out_test_file.raw/test_settings_v1"
    )
    mock_raw_file = factories.raw_file(id="test_file.raw")
    mock_get_raw_file_by_id.return_value = mock_raw_file
    mock_get_job_result.return_value = "OUT_OF_ME+", 522
    mock_ti = MagicMock()

    # when
    with pytest.raises(QuantingFailedKnownErrorException):
        check_job_result(
            quanting_env_dict=quanting_env.to_dict(), job_id="12345", ti=mock_ti
        )

    mock_get_raw_file_by_id.assert_called_once_with("test_file.raw")
    mock_add_metrics.assert_called_once_with(
        "test_file.raw",
        values={"time_elapsed": 522},
        settings_name="test_settings",
        settings_version=1,
        metrics_type="alphadia",
        relative_output_path="PID1/out_test_file.raw/test_settings_v1",
        output_display_base_path="./tmp/test/output",
    )
    mock_put_xcom.assert_called_once_with(
        mock_ti, key=XComKeys.BRANCH_ERRORS, value="OUT_OF_MEMORY"
    )


def test_get_business_errors_with_valid_errors(tmp_path: Path) -> None:
    """Test that get_business_errors returns the expected business errors."""
    raw_file = MagicMock()
    raw_file.id = "test_file.raw"

    progress_dir = tmp_path / "quant" / "test_file"
    progress_dir.mkdir(parents=True)
    events_file = progress_dir / "events.jsonl"
    events_file.write_text(
        '{"name": "exception", "error_code": "ERROR1"}\n'
        '{"name": "exception", "error_code": "ERROR2"}\n'
        '{"name": "other", "error_code": "ERROR3"}\n'
    )

    result = get_business_errors(raw_file, tmp_path, "alphadia")

    assert result == ["ERROR1", "ERROR2"]


def test_get_business_errors_with_no_errors(tmp_path: Path) -> None:
    """Test that get_business_errors returns no-log-file error when events have no valid errors."""
    raw_file = MagicMock()
    raw_file.id = "test_file.raw"

    progress_dir = tmp_path / "quant" / "test_file"
    progress_dir.mkdir(parents=True)
    events_file = progress_dir / "events.jsonl"
    events_file.write_text(
        '{"name": "other", "error_code": "ERROR3"}\n'
        '{"name": "exception", "error_code": ""}\n'
        "invalid json\n"
        '{"name": "exception"}\n'
    )

    result = get_business_errors(raw_file, tmp_path, "alphadia")

    assert result == ["__NO_LOG_FILE"]


def test_get_business_errors_file_not_found(tmp_path: Path) -> None:
    """Test that get_business_errors returns no-log-file error when events file is not found."""
    raw_file = MagicMock()
    raw_file.id = "test_file.raw"

    result = get_business_errors(raw_file, tmp_path, "alphadia")

    assert result == ["__NO_LOG_FILE"]


def test_get_business_errors_with_unknown_error(tmp_path: Path) -> None:
    """Test that get_business_errors returns unknown error from log file."""
    raw_file = MagicMock()
    raw_file.id = "test_file.raw"

    progress_dir = tmp_path / "quant" / "test_file"
    progress_dir.mkdir(parents=True)
    events_file = progress_dir / "events.jsonl"
    events_file.write_text('{"name": "other", "error_code": "ERROR3"}\n')

    log_file = tmp_path / "log.txt"
    log_file.write_text("ERROR: bla\n")

    result = get_business_errors(raw_file, tmp_path, "alphadia")

    assert result == ["__UNKNOWN_ERROR"]


def test_get_business_errors_known_error_before_last_error_line(tmp_path: Path) -> None:
    """Test that get_business_errors finds a known error code when a later ERROR line does not match."""
    raw_file = MagicMock()
    raw_file.id = "test_file.raw"

    log_file = tmp_path / "log.txt"
    log_file.write_text(
        "INFO: something\n"
        "ERROR: Search failed with error: NO_PSM_FOUND No PSMs found.\n"
        "ERROR: No PSMs were found during search. Please check the input parameters.\n"
    )

    result = get_business_errors(raw_file, tmp_path, "alphadia")

    assert result == ["NO_PSM_FOUND"]


def test_get_business_errors_matches_line_without_error_marker(tmp_path: Path) -> None:
    """Test that get_business_errors matches lines regardless of their log level."""
    raw_file = MagicMock()
    raw_file.id = "test_file.raw"

    (tmp_path / "log.txt").write_text("INFO: NO_PSM_FOUND\nINFO: done\n")

    result = get_business_errors(raw_file, tmp_path, "alphadia")

    assert result == ["NO_PSM_FOUND"]


def test_get_business_errors_log_without_match(tmp_path: Path) -> None:
    """Test that get_business_errors returns unknown error if no line of the log file matches."""
    raw_file = MagicMock()
    raw_file.id = "test_file.raw"

    (tmp_path / "log.txt").write_text("INFO: something\n")

    result = get_business_errors(raw_file, tmp_path, "alphadia")

    assert result == ["__UNKNOWN_ERROR"]


_OTHER_SOFTWARE = load_software(
    [
        {
            "software": "other",
            "log_file": "**/run*.log",
            "error_mapping": {
                "LICENSE": r"license (expired|missing)",
                "EXIT_CODE": r"exit code \d+",
            },
        },
        {"software": "no_log"},
    ]
)


@patch.dict("pipeline.dags.impl.processor_impl.SOFTWARE", _OTHER_SOFTWARE)
def test_get_business_errors_other_software_with_wildcard_and_regexp(
    tmp_path: Path,
) -> None:
    """Test that get_business_errors finds a log file by wildcard and matches regular expressions."""
    raw_file = MagicMock()
    raw_file.id = "test_file.raw"

    # would yield an alphaDIA error code, but is read for alphadia only
    progress_dir = tmp_path / "quant" / "test_file"
    progress_dir.mkdir(parents=True)
    (progress_dir / "events.jsonl").write_text(
        '{"name": "exception", "error_code": "ERROR1"}\n'
    )
    log_dir = tmp_path / "logs" / "sub"
    log_dir.mkdir(parents=True)
    (log_dir / "run_1.log").write_text("the license missing\nstopped\n")

    result = get_business_errors(raw_file, tmp_path, "other")

    assert result == ["LICENSE"]


@patch.dict("pipeline.dags.impl.processor_impl.SOFTWARE", _OTHER_SOFTWARE)
def test_get_business_errors_other_software_last_matching_line_wins(
    tmp_path: Path,
) -> None:
    """Test that get_business_errors returns the error code of the last matching line."""
    raw_file = MagicMock()
    raw_file.id = "test_file.raw"

    (tmp_path / "run.log").write_text("license expired\nexit code 12\nbye\n")

    result = get_business_errors(raw_file, tmp_path, "other")

    assert result == ["EXIT_CODE"]


@patch.dict("pipeline.dags.impl.processor_impl.SOFTWARE", _OTHER_SOFTWARE)
def test_get_business_errors_other_software_no_log_file(tmp_path: Path) -> None:
    """Test that get_business_errors returns no-log-file error if the wildcard matches nothing."""
    raw_file = MagicMock()
    raw_file.id = "test_file.raw"

    result = get_business_errors(raw_file, tmp_path, "other")

    assert result == ["__NO_LOG_FILE"]


@pytest.mark.parametrize("software_type", ["no_log", "not_in_yaml"])
@patch.dict("pipeline.dags.impl.processor_impl.SOFTWARE", _OTHER_SOFTWARE)
def test_get_business_errors_software_without_log_file_config(
    software_type: str, tmp_path: Path
) -> None:
    """Test that get_business_errors returns a plain failure for software without a configured log file."""
    raw_file = MagicMock()
    raw_file.id = "test_file.raw"
    (tmp_path / "log.txt").write_text("NO_PSM_FOUND\n")

    result = get_business_errors(raw_file, tmp_path, software_type)

    assert result == ["FAILED"]


@patch("shared.db.metrics.add")
@patch("pipeline.lib.metrics.metrics_calculator.calc_metrics")
def test_compute_metrics(
    mock_calc_metrics: MagicMock,
    mock_add: MagicMock,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that compute_metrics makes the expected calls."""
    quanting_env = make_quanting_env(
        raw_file_id="some_file.raw",
        relative_output_path="P1/out_some_file.raw/alphadia",
    )

    mock_calc_metrics.return_value = {"metric1": "value1"}

    # when
    compute_metrics(quanting_env_dict=quanting_env.to_dict(), time_elapsed=123)

    mock_calc_metrics.assert_called_once_with(
        Path("/opt/airflow/mounts/output/P1/out_some_file.raw/alphadia"),
        metrics_type="alphadia",
    )
    mock_add.assert_called_once_with(
        "some_file.raw",
        metrics_type="alphadia",
        values={"metric1": "value1", "time_elapsed": 123},
        settings_name="test_settings",
        settings_version=1,
        relative_output_path="P1/out_some_file.raw/alphadia",
        output_display_base_path="./tmp/test/output",
    )


@patch("shared.db.metrics.add")
@patch("pipeline.lib.metrics.metrics_calculator.calc_metrics")
def test_compute_metrics_msqc_software_type(
    mock_calc_metrics: MagicMock,
    mock_add: MagicMock,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that compute_metrics correctly maps MSQC software type to MSQC metrics type."""
    quanting_env = make_quanting_env(
        software_type="msqc",
        metrics_type="msqc",
        relative_output_path="P1/out_test_file.raw/msqc",
    )
    mock_calc_metrics.return_value = {"qc_metric": 42}

    compute_metrics(quanting_env_dict=quanting_env.to_dict())

    mock_calc_metrics.assert_called_once_with(
        Path("/opt/airflow/mounts/output/P1/out_test_file.raw/msqc"),
        metrics_type="msqc",
    )
    assert mock_add.call_args.kwargs["metrics_type"] == "msqc"
    assert mock_add.call_args.kwargs["values"] == {"qc_metric": 42}


# --- helpers for finalize / _extract_errors tests ---


def _mock_task_states(ti: MagicMock, *tasks: tuple[str, int, str]) -> None:
    """Mock ti.get_task_states() with (task_name, map_index, state) tuples of the processing group."""
    ti.get_task_states.return_value = {
        ti.run_id: {
            f"{_TASK_GROUP_PREFIX}{name}" + (f"_{idx}" if idx >= 0 else ""): state
            for name, idx, state in tasks
        }
    }


def _make_get_xcom(quanting_envs, branch_errors=None):  # noqa: ANN001, ANN202
    """Create a side_effect for get_xcom that returns the right values."""
    if branch_errors is None:
        branch_errors = {}

    def side_effect(_ti, *, key, **kwargs):  # noqa: ANN001, ANN202
        if key == XComKeys.BRANCH_ERRORS:
            return branch_errors.get(kwargs.get("map_indexes"))
        if kwargs.get("task_ids") == _PREPARE_JOB_TASK_ID:
            return quanting_envs[kwargs.get("map_indexes")]
        return quanting_envs

    return side_effect


# --- finalize_raw_file_status tests (mock _extract_errors) ---


@patch("pipeline.dags.impl.processor_impl._extract_errors")
@patch("shared.db.raw_files.update")
def test_finalize_sets_done_when_no_errors(
    mock_update: MagicMock, mock_extract: MagicMock
) -> None:
    """All branches succeeded → DONE."""
    ti = MagicMock()
    _mock_task_states(
        ti,
        ("submit_job", 0, "success"),
    )
    mock_extract.return_value = ([], [])

    finalize_raw_file_status(ti=ti, raw_file_id="test.raw")

    mock_update.assert_called_once_with(
        "test.raw", new_status=RawFileStatus.DONE, status_details=None
    )


@patch("pipeline.dags.impl.processor_impl._extract_errors")
@patch("shared.db.raw_files.update")
def test_finalize_sets_error_on_airflow_failures(
    mock_update: MagicMock, mock_extract: MagicMock
) -> None:
    """Airflow failure in any branch → ERROR with details, raises AirflowFailException."""
    ti = MagicMock()
    _mock_task_states(
        ti,
        ("submit_job", 0, "success"),
        ("submit_job", 1, "failed"),
    )
    mock_extract.return_value = (
        [("settings_B", "UNKNOWN_ERROR")],
        [],
    )

    with pytest.raises(AirflowFailException):
        finalize_raw_file_status(ti=ti, raw_file_id="test.raw")

    mock_update.assert_called_once_with(
        "test.raw",
        new_status=RawFileStatus.ERROR,
        status_details="error while processing: [settings_B] UNKNOWN_ERROR",
    )


@patch("pipeline.dags.impl.processor_impl._extract_errors")
@patch("shared.db.raw_files.update")
def test_finalize_sets_quanting_failed_on_business_errors(
    mock_update: MagicMock, mock_extract: MagicMock
) -> None:
    """Only business errors → QUANTING_FAILED with details, does not raise."""
    ti = MagicMock()
    _mock_task_states(
        ti,
        ("check_job_result", 0, "skipped"),
    )
    mock_extract.return_value = (
        [],
        [("settings_A", "OUT_OF_MEMORY")],
    )
    with pytest.raises(QuantingFailedKnownErrorException):
        finalize_raw_file_status(ti=ti, raw_file_id="test.raw")

    mock_update.assert_called_once_with(
        "test.raw",
        new_status=RawFileStatus.QUANTING_FAILED,
        status_details="error while processing: [settings_A] OUT_OF_MEMORY",
    )


@patch("pipeline.dags.impl.processor_impl._extract_errors")
@patch("shared.db.raw_files.update")
def test_finalize_error_takes_priority_over_business_errors(
    mock_update: MagicMock, mock_extract: MagicMock
) -> None:
    """Mix of airflow + business errors → ERROR with all details combined."""
    ti = MagicMock()
    _mock_task_states(
        ti,
        ("submit_job", 0, "failed"),
        ("check_job_result", 1, "skipped"),
    )
    mock_extract.return_value = (
        [("settings_A", "failed at submit_job")],
        [("settings_B", "TIMEOUT")],
    )

    with pytest.raises(AirflowFailException):
        finalize_raw_file_status(ti=ti, raw_file_id="test.raw")

    mock_update.assert_called_once_with(
        "test.raw",
        new_status=RawFileStatus.ERROR,
        status_details="error while processing: [settings_A] failed at submit_job; [settings_B] TIMEOUT",
    )


def test_finalize_raises_when_no_branch_tasks() -> None:
    """No branch task instances → AirflowFailException."""
    ti = MagicMock()
    _mock_task_states(ti, ("prepare_job", -1, "success"))

    with pytest.raises(AirflowFailException):
        finalize_raw_file_status(ti=ti, raw_file_id="test.raw")


# --- _get_branch_states tests ---


def test_get_branch_states_groups_by_map_index_with_full_task_ids() -> None:
    """Mapped tasks are grouped by map index, keyed by the full task id."""
    ti = MagicMock()
    _mock_task_states(
        ti,
        ("submit_job", 0, "success"),
        ("check_job_result", 0, "failed"),
        ("submit_job", 1, "success"),
    )

    # when
    result = _get_branch_states(ti)

    assert result == {
        0: {
            f"{_TASK_GROUP_PREFIX}submit_job": "success",
            f"{_TASK_GROUP_PREFIX}check_job_result": "failed",
        },
        1: {f"{_TASK_GROUP_PREFIX}submit_job": "success"},
    }
    ti.get_task_states.assert_called_once_with(
        dag_id=ti.dag_id, task_group_id="processing", run_ids=[ti.run_id]
    )


def test_get_branch_states_excludes_non_mapped_tasks() -> None:
    """Tasks without a map index are not part of any branch."""
    ti = MagicMock()
    _mock_task_states(ti, ("prepare_job", -1, "success"), ("submit_job", 2, "failed"))

    # when
    result = _get_branch_states(ti)

    assert result == {2: {f"{_TASK_GROUP_PREFIX}submit_job": "failed"}}


def test_get_branch_states_excludes_removed_tasks() -> None:
    """Stale map indexes from a previous attempt (state 'removed') are not part of any branch."""
    ti = MagicMock()
    _mock_task_states(
        ti,
        ("submit_job", 0, "success"),
        ("submit_job", 1, "removed"),
        ("check_job_result", 1, "removed"),
    )

    # when
    result = _get_branch_states(ti)

    assert result == {0: {f"{_TASK_GROUP_PREFIX}submit_job": "success"}}


def test_get_branch_states_empty_when_run_unknown() -> None:
    """No entry for the current run yields no branches."""
    ti = MagicMock()
    ti.get_task_states.return_value = {}

    # when
    assert _get_branch_states(ti) == {}


def test_task_ids_are_unambiguous_for_map_index() -> None:
    """get_task_states() keys mapped tasks as '<task_id>_<map_index>' without escaping."""
    task_ids = [v for k, v in vars(Tasks).items() if k.isupper()]
    assert task_ids
    assert not [t for t in task_ids if t.rpartition("_")[2].isdigit()]


# --- _extract_errors tests ---


def _make_branch_tis_by_index(branches):  # noqa: ANN001, ANN202
    """Build the branch_states dict from a compact spec.

    branches: list of (map_index, [(task_name, state), ...])
    """
    result: dict[int, dict[str, str | None]] = {}
    for idx, tasks in branches:
        result[idx] = {f"{_TASK_GROUP_PREFIX}{name}": state for name, state in tasks}
    return result


@patch("pipeline.dags.impl.processor_impl.get_xcom")
def test_extract_errors_all_success(
    mock_get_xcom: MagicMock, make_quanting_env: Callable[..., QuantingEnv]
) -> None:
    """All branches succeed → no errors."""
    branch_tis = _make_branch_tis_by_index(
        [
            (0, [("submit_job", "success"), ("check_job_result", "success")]),
        ]
    )
    envs = [make_quanting_env(settings_name="s_A").to_dict()]
    mock_get_xcom.side_effect = _make_get_xcom(envs)

    airflow_errors, business_errors = _extract_errors(branch_tis, MagicMock())

    assert airflow_errors == []
    assert business_errors == []


@patch("pipeline.dags.impl.processor_impl.get_xcom")
def test_extract_errors_business_error(
    mock_get_xcom: MagicMock, make_quanting_env: Callable[..., QuantingEnv]
) -> None:
    """check_job_result skipped with XCom → business error."""
    branch_tis = _make_branch_tis_by_index(
        [
            (
                0,
                [
                    ("submit_job", "success"),
                    ("check_job_result", "skipped"),
                    ("compute_metrics", "skipped"),
                ],
            ),
        ]
    )
    envs = [make_quanting_env(settings_name="s_A").to_dict()]
    mock_get_xcom.side_effect = _make_get_xcom(envs, branch_errors={0: "OUT_OF_MEMORY"})

    airflow_errors, business_errors = _extract_errors(branch_tis, MagicMock())

    assert airflow_errors == []
    assert business_errors == [("s_A", "OUT_OF_MEMORY")]


@patch("pipeline.dags.impl.processor_impl.get_xcom")
def test_extract_errors_airflow_failure_with_xcom(
    mock_get_xcom: MagicMock, make_quanting_env: Callable[..., QuantingEnv]
) -> None:
    """check_job_result failed with XCom → airflow error with XCom details."""
    branch_tis = _make_branch_tis_by_index(
        [
            (
                0,
                [
                    ("submit_job", "success"),
                    ("check_job_result", "failed"),
                    ("compute_metrics", "upstream_failed"),
                ],
            ),
        ]
    )
    envs = [make_quanting_env(settings_name="s_A").to_dict()]
    mock_get_xcom.side_effect = _make_get_xcom(envs, branch_errors={0: "UNKNOWN_ERROR"})

    airflow_errors, business_errors = _extract_errors(branch_tis, MagicMock())

    assert airflow_errors == [("s_A", "UNKNOWN_ERROR")]
    assert business_errors == []


@patch("pipeline.dags.impl.processor_impl.get_xcom")
def test_extract_errors_early_task_failed_no_xcom(
    mock_get_xcom: MagicMock, make_quanting_env: Callable[..., QuantingEnv]
) -> None:
    """Early task failed, no XCom available → fallback to task name."""
    branch_tis = _make_branch_tis_by_index(
        [
            (
                0,
                [
                    ("submit_job", "failed"),
                    ("check_job_result", "upstream_failed"),
                    ("compute_metrics", "upstream_failed"),
                ],
            ),
        ]
    )
    envs = [make_quanting_env(settings_name="s_A").to_dict()]
    mock_get_xcom.side_effect = _make_get_xcom(envs)

    airflow_errors, business_errors = _extract_errors(branch_tis, MagicMock())

    assert airflow_errors == [("s_A", "failed at submit_job")]
    assert business_errors == []


@patch("pipeline.dags.impl.processor_impl.get_xcom")
def test_extract_errors_intentional_skip(
    mock_get_xcom: MagicMock, make_quanting_env: Callable[..., QuantingEnv]
) -> None:
    """All tasks skipped without XCom → no error."""
    branch_tis = _make_branch_tis_by_index(
        [
            (
                0,
                [
                    ("submit_job", "skipped"),
                    ("check_job_result", "skipped"),
                    ("compute_metrics", "skipped"),
                ],
            ),
        ]
    )
    envs = [make_quanting_env(settings_name="s_A").to_dict()]
    mock_get_xcom.side_effect = _make_get_xcom(envs)

    airflow_errors, business_errors = _extract_errors(branch_tis, MagicMock())

    assert airflow_errors == []
    assert business_errors == []


@patch("pipeline.dags.impl.processor_impl.get_xcom")
def test_extract_errors_multiple_branches_mixed(
    mock_get_xcom: MagicMock, make_quanting_env: Callable[..., QuantingEnv]
) -> None:
    """Multiple branches: one airflow failure, one business error, one success."""
    branch_tis = _make_branch_tis_by_index(
        [
            (0, [("submit_job", "success"), ("compute_metrics", "success")]),
            (1, [("submit_job", "failed"), ("compute_metrics", "upstream_failed")]),
            (2, [("check_job_result", "skipped"), ("compute_metrics", "skipped")]),
        ]
    )
    envs = [
        make_quanting_env(settings_name=name).to_dict()
        for name in ("s_A", "s_B", "s_C")
    ]
    mock_get_xcom.side_effect = _make_get_xcom(
        envs, branch_errors={1: None, 2: "TIMEOUT"}
    )

    airflow_errors, business_errors = _extract_errors(branch_tis, MagicMock())

    assert airflow_errors == [("s_B", "failed at submit_job")]
    assert business_errors == [("s_C", "TIMEOUT")]
