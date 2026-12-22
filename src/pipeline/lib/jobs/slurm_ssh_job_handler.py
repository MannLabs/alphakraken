"""Implementation of a job handler that runs jobs on a Slurm cluster via SSH."""

import logging
import shlex
from datetime import datetime
from pathlib import PurePath

import pytz
from airflow.sdk.exceptions import AirflowFailException

from pipeline.lib.common.constants import DUMMY_TIME_ELAPSED, SLURM_JOB_SCRIPT_NAME
from pipeline.lib.common.keys import JobStates
from pipeline.lib.common.quanting_env import QuantingEnv
from pipeline.lib.common.settings import Timings
from pipeline.lib.jobs.job_handler import JobHandler, posix_export_lines
from pipeline.lib.sensors.ssh_utils import ssh_execute
from shared.db import slurm_jobs as slurm_job_store
from shared.domain.slurm_jobs import SlurmJobQueueStates


class SlurmSSHJobHandler(JobHandler):
    """Implementation of JobHandler that executes commands on a Slurm cluster via SSH."""

    def __init__(self, job_script_dir: PurePath, ssh_connection_id_prefix: str):
        """Initialize the Slurm job handler.

        Args:
            job_script_dir: Directory on the cluster holding the submit script
            ssh_connection_id_prefix: Prefix of the Airflow connections to the cluster

        """
        super().__init__()
        self._job_script_dir = job_script_dir
        self._ssh_connection_id_prefix = ssh_connection_id_prefix

    def start_job(self, quanting_env: QuantingEnv) -> str:
        """Start a job on the Slurm cluster via SSH."""
        command = "\n".join(
            [
                *posix_export_lines(quanting_env.to_exportable_dict()),
                self._get_submit_job_cmd(SLURM_JOB_SCRIPT_NAME, quanting_env),
            ]
        )
        logging.info(f"Running command: >>>>\n{command}\n<<<< end of command")
        ssh_return = ssh_execute(
            command, self._ssh_connection_id_prefix, fail_fast=True
        )

        try:
            job_id = str(int(ssh_return.split("\n")[-1]))
        except Exception as e:
            logging.exception("Did not get a valid job id from the cluster.")
            # TODO: only DAG impl should raise AirflowFailException
            raise AirflowFailException("Job submission failed.") from e

        return job_id

    def get_job_status(self, job_id: str) -> str:
        """Get the status of a job on the Slurm cluster.

        Taken from the DB, written by the cluster_job_poller DAG, if the job is there and its state is final or fresh.
        Otherwise queried via SSH (e.g. job not yet polled, poller not running).
        A job that left the queue gets the state `LEFT_QUEUE`, its final state is up to `get_job_result`.
        """
        job = slurm_job_store.get(self._ssh_connection_id_prefix, job_id)
        if job is not None:
            if job.state == SlurmJobQueueStates.LEFT_QUEUE:
                return job.state

            age_s = (datetime.now(tz=pytz.utc) - job.updated_at_).total_seconds()
            if age_s < Timings.CLUSTER_POLLER_MAX_STALENESS_S:
                logging.info(f"Got job status from DB, age {age_s:.0f}s")
                return job.state
            logging.warning(f"Ignoring stale job status from DB, age {age_s:.0f}s")

        cmd = self._get_job_state_cmd(job_id)
        return ssh_execute(cmd, self._ssh_connection_id_prefix)

    def get_job_result(self, job_id: str) -> tuple[str, int]:
        """Get the job status and time elapsed from the Slurm cluster via SSH."""
        cmd = (
            self._check_job_result_cmd(job_id) + "\n" + self._get_job_state_cmd(job_id)
        )
        ssh_return = ssh_execute(cmd, self._ssh_connection_id_prefix)
        time_elapsed = self._get_time_elapsed(ssh_return)
        job_status = ssh_return.split("\n")[-1]
        return job_status, time_elapsed

    def _get_submit_job_cmd(
        self, job_script_name: str, quanting_env: QuantingEnv
    ) -> str:
        """Get the command to run the job on the cluster.

        The job is submitted from the output directory, so slurm writes its log there.
        Its last line of output to stdout must be the job id of the submitted job.
        ${JID##* } is removing everything up to the last space.

        :param job_script_name: the name of the slurm job script, e.g. "submit_slurm_job.sh"
        """
        cluster_job_script_path = self._job_script_dir / job_script_name
        output_path = quanting_env.output_path

        params = [
            f"--cpus-per-task={quanting_env.slurm_cpus_per_task}",
            f"--mem={quanting_env.slurm_mem}",
            f"--time={quanting_env.slurm_time}",
            "--export=ALL",  # required on some clusters to pass the environment variables to the job script
        ]
        # quoted: a node list may contain brackets, which the shell would expand
        if quanting_env.slurm_partition:
            params.append(f"--partition={shlex.quote(quanting_env.slurm_partition)}")
        if quanting_env.slurm_nodelist:
            params.append(f"--nodelist={shlex.quote(quanting_env.slurm_nodelist)}")
        if quanting_env.slurm_exclude:
            params.append(f"--exclude={shlex.quote(quanting_env.slurm_exclude)}")

        return "\n".join(
            [
                f"mkdir -p {output_path}",
                f"cd {output_path}",
                f"cat {cluster_job_script_path}",
                f"JID=$(sbatch {' '.join(params)} {cluster_job_script_path})",
                "echo ${JID##* }",
            ]
        )

    @staticmethod
    def _check_job_result_cmd(job_id: str) -> str:
        """Shell command to print the elapsed time, sacct information and the contents of the slurm log file for a given job id.

        To reduce the number of ssh calls, we combine multiple commands into one
        In order to be able to extract the run time, we expect the first line to contain only that, e.g. "00:08:42"
        """
        return "\n".join(
            [
                f"SACCT_OUT=$(sacct -l --parsable2 -j {job_id} 2>/dev/null)",
                "if [ $? -eq 0 ]; then",
                f'echo "$SACCT_OUT" | awk -F\'|\' \'NR==1{{for(i=1;i<=NF;i++)if($i=="Elapsed")c=i}}END{{print (c && NR>1) ? $c : "{DUMMY_TIME_ELAPSED}"}}\'',
                'echo "$SACCT_OUT"',
                "else",
                f'echo "{DUMMY_TIME_ELAPSED}"',
                "fi",
                # f"cat {slurm_output_file_path}", # TODO: do this elsewhere
            ]
        )

    @staticmethod
    def _get_job_state_cmd(job_id: str) -> str:
        """Shell command to print the status of a job with a given job id.

        Uses `scontrol` to get the state and falls back to `sacct` (more expensive) only if
        `scontrol` returns an error (e.g. the job has been purged from the queue).
        If both fail to determine the state, "UNKNOWN" is returned.

        Its only output must be the job status.
        """
        return "\n".join(
            [
                f"JOB_INFO=$(scontrol show job {job_id} 2>/dev/null)",
                "if [ $? -eq 0 ]; then",
                "ST=$(echo \"$JOB_INFO\" | grep JobState | awk -F 'JobState=' '{print $2}' | awk -F ' ' '{print $1}')",
                "else",
                f"ST=$(sacct -j {job_id} -o State 2>/dev/null | awk 'FNR == 3 {{print $1}}')",
                "fi",
                f'echo "${{ST:-{JobStates.UNKNOWN}}}"',
            ]
        )

    @staticmethod
    def _get_time_elapsed(ssh_return: str) -> int:
        """Extract the time in seconds from a string "hours:minutes:seconds" in the first line of a string.

        Returns 0 if the first line is not a timestamp, e.g. because `sacct` is not available.
        """
        time_stamp = ssh_return.split("\n")[0]
        logging.info(f"extracted {time_stamp=}")
        try:
            t = datetime.strptime(time_stamp, "%H:%M:%S")  # noqa: DTZ007
        except ValueError:
            logging.warning(f"Could not parse time elapsed from {time_stamp=}")
            return 0
        return (t.hour * 3600) + (t.minute * 60) + t.second
