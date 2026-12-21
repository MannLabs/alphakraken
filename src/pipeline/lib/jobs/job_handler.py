"""Module containing the commands to interact with job clusters.

This module provides the abstract interface for job execution on different engines
and the factory dispatching to the concrete implementations.
"""

import abc
import logging

from airflow.sdk.exceptions import AirflowFailException

from pipeline.lib.common.quanting_env import QuantingEnv
from shared.keys import EnvVars, JobEngines
from shared.paths.path_views import DOCKER_HOST_VIEW, Locations
from shared.settings.runners import Runner, get_runner


def posix_export_lines(environment: dict[str, str]) -> list[str]:
    """Get the shell lines exporting the given variables, for a POSIX shell."""
    return [f'export {key}="{value}"' for key, value in environment.items()]


def _get_job_handler(runner: Runner) -> "JobHandler":
    """Factory function to get the job handler for the engine of the given runner."""
    engine = runner.engine
    if engine == JobEngines.SLURM:
        from pipeline.lib.jobs.slurm_ssh_job_handler import SlurmSSHJobHandler

        assert runner.ssh_connection_id_prefix is not None

        logging.info("Using SlurmSSHJobHandler")
        return SlurmSSHJobHandler(
            runner.view.resolve(Locations.SOFTWARE), runner.ssh_connection_id_prefix
        )

    if engine == JobEngines.DOCKER:
        try:
            from pipeline.lib.jobs.docker_job_handler import DockerJobHandler
        except ImportError as e:
            raise AirflowFailException(
                f"The '{JobEngines.DOCKER}' job engine requires the optional requirements in "
                f"src/pipeline/requirements_docker_job_engine.txt to be installed."
            ) from e

        if not DOCKER_HOST_VIEW.has(Locations.OUTPUT):
            raise AirflowFailException(
                f"The '{JobEngines.DOCKER}' job engine requires the environment variable "
                f"`{EnvVars.MOUNTS_PATH}`, cf. config/<env>.env."
            )

        logging.info("Using DockerJobHandler")
        return DockerJobHandler(DOCKER_HOST_VIEW)

    if engine == JobEngines.SIMPLE_SSH:
        from pipeline.lib.jobs.simple_ssh_job_handler import SimpleSSHJobHandler

        assert runner.ssh_connection_id_prefix is not None

        logging.info("Using SimpleSSHJobHandler")
        return SimpleSSHJobHandler(
            runner.view.resolve(Locations.OUTPUT),
            runner.os,
            runner.ssh_connection_id_prefix,
        )

    if engine == JobEngines.PUEUE_SSH:
        from pipeline.lib.jobs.pueue_ssh_job_handler import PueueSSHJobHandler

        assert runner.ssh_connection_id_prefix is not None

        logging.info("Using PueueSSHJobHandler")
        return PueueSSHJobHandler(
            runner.view.resolve(Locations.OUTPUT),
            runner.os,
            runner.ssh_connection_id_prefix,
        )

    if engine == JobEngines.FILE_BASED:
        from pipeline.lib.jobs._experimental.file_based_job_handler import (
            FileBasedJobHandler,
        )

        logging.info("Using FileBasedJobHandler")
        return FileBasedJobHandler()

    raise ValueError(f"Unsupported job engine: {engine}")


class JobHandler(abc.ABC):
    """Abstract base class for job handling."""

    @abc.abstractmethod
    def start_job(self, quanting_env: QuantingEnv) -> str:
        """Start a job and return the job ID.

        Args:
            quanting_env: Environment of the job to submit

        Returns:
            Job ID as a string

        """

    @abc.abstractmethod
    def get_job_status(self, job_id: str) -> str:
        """Get the status of a job."""

    @abc.abstractmethod
    def get_job_result(self, job_id: str) -> tuple[str, int]:
        """Get the job status and execution time from a running or completed job.

        Args:
            job_id: job ID to query

        Returns:
            Tuple of (job_status, time_elapsed_seconds)

        """


def start_job(quanting_env: QuantingEnv, runner_name: str) -> str:
    """Start a job on the given runner.

    Delegates to JobHandler.start_job(), see docs there.
    """
    handler = _get_job_handler(get_runner(runner_name))
    return handler.start_job(quanting_env)


def get_job_status(job_id: str, runner_name: str) -> str:
    """Get the job status from the given runner.

    Delegates to JobHandler.get_job_status(), see docs there.
    """
    handler = _get_job_handler(get_runner(runner_name))
    return handler.get_job_status(job_id)


def get_job_result(job_id: str, runner_name: str) -> tuple[str, int]:
    """Get the job status and time elapsed from the given runner."""
    handler = _get_job_handler(get_runner(runner_name))
    return handler.get_job_result(job_id)
