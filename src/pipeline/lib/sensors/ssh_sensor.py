"""SSH sensor operator."""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from typing import Any, cast

from airflow.sdk import BaseSensorOperator, Context

from pipeline.lib.common.keys import JobStates, XComKeys
from pipeline.lib.common.quanting_env import QuantingEnv
from pipeline.lib.common.utils import get_xcom
from pipeline.lib.jobs.job_handler import get_job_status


class JobStatusSensorOperator(BaseSensorOperator, ABC):
    """Base class for sensor operators that watch over certain statuses of a job."""

    @property
    @abstractmethod
    def states(self) -> list[str]:
        """Job states that are considered 'running'."""

    def __init__(
        self,
        xcom_source_task_id: str,
        quanting_env_source_task_id: str,
        *args,
        **kwargs,
    ) -> None:
        """Initialize the operator.

        :param xcom_source_task_id: The task id of the task that pushes the job id to XCom.
        :param quanting_env_source_task_id: The task id of the task that pushes the quanting env
            (carrying the runner name) to XCom.
        """
        super().__init__(*args, **kwargs)
        self.xcom_source_task_id: str = xcom_source_task_id
        self.quanting_env_source_task_id: str = quanting_env_source_task_id
        self._job_id: str | None = None
        self._runner_name: str | None = None

    def pre_execute(self, context: dict[str, Any]) -> None:
        """Persist the job id and runner name from XCom."""
        ti = context["ti"]
        self._job_id = str(
            get_xcom(
                ti,
                XComKeys.RETURN_VALUE,
                task_ids=self.xcom_source_task_id,
                map_indexes=ti.map_index,
            )
        )
        quanting_env_dict = cast(
            "dict[str, Any]",
            get_xcom(
                ti,
                XComKeys.RETURN_VALUE,
                task_ids=self.quanting_env_source_task_id,
                map_indexes=ti.map_index,
            ),
        )
        self._runner_name = QuantingEnv.from_dict(quanting_env_dict).runner_name

    def poke(self, context: Context) -> bool:
        """Check the output of the ssh command."""
        del context  # unused

        job_status = get_job_status(self._job_id, self._runner_name)  # type: ignore[ty:invalid-argument-type]
        logging.info(f"job_status: '{job_status}'")

        return job_status not in self.states


class WaitForJobStartSensor(JobStatusSensorOperator):
    """Wait until a job leaves status 'PENDING'."""

    @property
    def states(self) -> list[str]:
        """List of states that keep the sensor waiting."""
        return [JobStates.PENDING]


class WaitForJobFinishSensor(JobStatusSensorOperator):
    """Wait until a job leaves status 'RUNNING'."""

    @property
    def states(self) -> list[str]:
        """List of states that keep the sensor waiting."""
        return [
            JobStates.PENDING,  # on the edge of hacky: in case we don't use a WaitForJobStartSensor, we need to wait for the job to start here
            JobStates.RUNNING,
            JobStates.COMPLETING,
        ]
