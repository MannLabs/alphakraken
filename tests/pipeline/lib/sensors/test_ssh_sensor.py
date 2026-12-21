"""Tests for the SSH sensor."""

from collections.abc import Callable
from unittest.mock import MagicMock, call, patch

import pytest

from pipeline.lib.common.keys import JobStates, XComKeys
from pipeline.lib.common.quanting_env import QuantingEnv
from pipeline.lib.sensors.ssh_sensor import WaitForJobFinishSensor

JOB_ID_SOURCE_TASK_ID = "processing.submit_job"
QUANTING_ENV_SOURCE_TASK_ID = "processing.prepare_job"
RUNNER_NAME = "file_based"


@patch("pipeline.lib.sensors.ssh_sensor.get_xcom")
@patch("pipeline.lib.sensors.ssh_sensor.get_job_status")
def test_poke_executes_ssh_command_and_checks_returned_state(
    mock_get_job_status: MagicMock,
    mock_get_xcom: MagicMock,
    make_quanting_env: Callable[..., QuantingEnv],
) -> None:
    """Test that the poke function returns False when the returned state is in the running states."""
    # given
    mock_ti = MagicMock()
    mock_ti.map_index = 0
    mock_get_xcom.side_effect = [
        "12345",
        make_quanting_env(runner_name=RUNNER_NAME).to_dict(),
    ]
    mock_get_job_status.return_value = JobStates.RUNNING
    context = {"ti": mock_ti}
    operator = WaitForJobFinishSensor(
        task_id="my_task",
        xcom_source_task_id=JOB_ID_SOURCE_TASK_ID,
        quanting_env_source_task_id=QUANTING_ENV_SOURCE_TASK_ID,
    )

    operator.pre_execute(context)

    # then
    mock_get_xcom.assert_has_calls(
        [
            call(
                mock_ti,
                XComKeys.RETURN_VALUE,
                task_ids=JOB_ID_SOURCE_TASK_ID,
                map_indexes=0,
            ),
            call(
                mock_ti,
                XComKeys.RETURN_VALUE,
                task_ids=QUANTING_ENV_SOURCE_TASK_ID,
                map_indexes=0,
            ),
        ]
    )
    assert not operator.poke(context)  # ty: ignore[invalid-argument-type]
    mock_get_job_status.assert_called_once_with("12345", RUNNER_NAME)


@pytest.mark.parametrize(
    ("job_status", "expected_poke"),
    [
        (JobStates.COMPLETED, True),
        (JobStates.FAILED, True),
        (JobStates.TIMEOUT, True),
        (JobStates.OUT_OF_MEMORY, True),
        ("some_other_state", True),
        (JobStates.PENDING, False),
        (JobStates.RUNNING, False),
        (JobStates.COMPLETING, False),
    ],
)
@patch("pipeline.lib.sensors.ssh_sensor.get_xcom")
@patch("pipeline.lib.sensors.ssh_sensor.get_job_status")
def test_poke_returns_true_when_state_not_in_running_states(
    mock_get_job_status: MagicMock,
    mock_get_xcom: MagicMock,
    make_quanting_env: Callable[..., QuantingEnv],
    job_status: str,
    *,
    expected_poke: bool,
) -> None:
    """Test that the poke function stops only on terminal states, not on transient COMPLETING."""
    # given
    mock_ti = MagicMock()
    mock_ti.map_index = 2
    mock_get_xcom.side_effect = [
        "12345",
        make_quanting_env(runner_name=RUNNER_NAME).to_dict(),
    ]
    mock_get_job_status.return_value = job_status
    context = {"ti": mock_ti}
    operator = WaitForJobFinishSensor(
        task_id="my_task",
        xcom_source_task_id=JOB_ID_SOURCE_TASK_ID,
        quanting_env_source_task_id=QUANTING_ENV_SOURCE_TASK_ID,
    )

    operator.pre_execute(context)

    # then
    mock_get_xcom.assert_has_calls(
        [
            call(
                mock_ti,
                XComKeys.RETURN_VALUE,
                task_ids=JOB_ID_SOURCE_TASK_ID,
                map_indexes=2,
            ),
            call(
                mock_ti,
                XComKeys.RETURN_VALUE,
                task_ids=QUANTING_ENV_SOURCE_TASK_ID,
                map_indexes=2,
            ),
        ]
    )
    assert operator.poke(context) is expected_poke  # ty: ignore[invalid-argument-type]
    mock_get_job_status.assert_called_once_with("12345", RUNNER_NAME)
