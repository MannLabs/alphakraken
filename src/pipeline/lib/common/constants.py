"""Constants."""

# prefix for the queues the DAGs are assigned to (cf. docker-compose.yaml)
AIRFLOW_QUEUE_PREFIX = "kraken_queue_"

CLUSTER_SSH_CONNECTION_TIMEOUT = 60
CLUSTER_SSH_COMMAND_TIMEOUT = 60
# upper bound when probing for connections `<prefix>_1`, `<prefix>_2`, ...
CLUSTER_SSH_MAX_CONNECTIONS = 50
CLUSTER_SSH_RETRY_DELAY_S = 60
CLUSTER_SSH_MAX_TRIES = 30
# enough for the known flaky cases; a longer outage is bridged by the retries of the task
CLUSTER_SSH_MAX_TRIES_FAIL_FAST = 3
# returned with empty output right after a successful login; the next connection usually works
CLUSTER_SSH_EXIT_STATUSES_RETRY_IMMEDIATELY = [254]

# lists all queued jobs of the SSH user as lines "<job id> <state>"
SLURM_QUEUE_STATES_CMD = 'squeue --me --noheader --format="%i %T"'

# relative to the `software` location of the runner's view
SLURM_JOB_SCRIPT_NAME = "submit_slurm_job.sh"
# the command of settings with the alphadia software type
ALPHADIA_RUN_SCRIPT_PATH = "alphadia/run_alphadia.sh"

# returned as the elapsed time when it cannot be determined (e.g. sacct unavailable)
DUMMY_TIME_ELAPSED = "00:00:00"

# written by all engines into the job's output folder: stdout and stderr of the software
# not `log.txt`, which alphaDIA writes itself; for slurm, the name is given by submit_slurm_job.sh
LOG_FILE_NAME = "job_log.txt"
# written by the simple_ssh engine only
LAUNCHER_SCRIPT_STEM = "_alphakraken_job"
EXIT_CODE_FILE_NAME = ".alphakraken_exit_code"


# separator between the timestamp and the raw file id in case of collisions
COLLISION_FLAG_SEP = "-"


# kept here rather than in s3 module so importing it does not load boto3
S3_UPLOAD_CHUNK_SIZE_MB = 100

BYTES_TO_GB = 1 / 1024**3
BYTES_TO_MB = 1 / 1024**2

# extended attribute exposed by the Linux CIFS client holding the Windows file creation time (FILETIME)
CIFS_CREATION_TIME_XATTR = "user.cifs.creationtime"
# FILETIME: 100 ns ticks since 1601-01-01 UTC
FILETIME_TICKS_PER_SECOND = 10**7
FILETIME_TICKS_TO_UNIX_EPOCH = 116444736000000000

# relevant for Bruker only
DEFAULT_RAW_FILE_SIZE_IF_MAIN_FILE_MISSING = -1

DEFAULT_MIN_FREE_SPACE_GB = -1  # will skip file removal


class Pools:
    """Pool names.

    cf. https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/pools.html
    """

    # pool to limit file copying across all instruments
    FILE_COPY_POOL = "file_copy_pool"  # suggested default: 3

    # pool to limit S3 uploads across all instruments
    S3_UPLOAD_POOL = "s3_upload_pool"  # suggested default: 2


class AlphaDiaConstants:
    """Constants for accessing AlphaDia output."""

    LOG_FILE_NAME = "log.txt"
    EVENTS_FILE_NAME = "events.jsonl"
    PROGRESS_FOLDER_NAME = "quant"
