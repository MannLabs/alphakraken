"""Keys for accessing environmental variables."""

from collections import defaultdict
from dataclasses import dataclass


class ConstantsClass(type):
    """A metaclass for classes that should only contain string constants."""

    def __setattr__(cls, name: str, value: str) -> None:
        """Prevent modification of class attributes after they are set."""
        raise TypeError("Constants class cannot be modified")

    def get_values(cls) -> list[str]:
        """Get all user-defined string values of the class."""
        return [
            value
            for key, value in cls.__dict__.items()
            if not key.startswith("__") and isinstance(value, str)
        ]


class EnvVars(metaclass=ConstantsClass):
    """Keys for accessing docker environmental variables."""

    # the logic that depends on the environment should be as little as possible
    ENV_NAME = "ENV_NAME"

    KRAKEN_HOSTNAME = "KRAKEN_HOSTNAME"

    MOUNTS_PATH = "MOUNTS_PATH"

    MONGO_HOST = "MONGO_HOST"
    MONGO_PORT = "MONGO_PORT"
    MONGO_USER = "MONGO_USER"
    MONGO_PASSWORD = "MONGO_PASSWORD"  # noqa: S105  #Possible hardcoded password

    ADMIN_PASSWORD = "ADMIN_PASSWORD"  # noqa: S105  #Possible hardcoded password


class InstrumentTypes(metaclass=ConstantsClass):
    """Types of instruments."""

    THERMO: str = "thermo"
    BRUKER: str = "bruker"
    SCIEX: str = "sciex"


KNOWN_INSTRUMENT_TYPES: tuple[str, ...] = tuple(InstrumentTypes.get_values())


class InternalPaths(metaclass=ConstantsClass):
    """Paths to directories within the Docker containers."""

    MOUNTS_PATH = "/opt/airflow/mounts/"
    CONFIG_PATH = "/opt/airflow/alphakraken_config/"

    # created by `mount.sh prepare` in the host directory a share gets mounted onto: visible only if the share is not mounted
    LOCAL_DIR_SENTINEL_FILE = "alphakraken_local_dir_sentinel"


class SoftwareTypes(metaclass=ConstantsClass):
    """Types of software that can be used for quanting."""

    ALPHADIA: str = "alphadia"
    MSQC: str = "msqc"
    SKYLINE: str = "skyline"
    CUSTOM: str = "custom"


class JobEngines(metaclass=ConstantsClass):
    """Execution engines that can run quanting jobs."""

    SLURM: str = "slurm"
    DOCKER: str = "docker"
    FILE_BASED: str = "file_based"
    SIMPLE_SSH: str = "simple_ssh"
    PUEUE_SSH: str = "pueue_ssh"


class MetricsTypes(metaclass=ConstantsClass):
    """Types of metrics that can be calculated from quanting results."""

    CUSTOM: str = "custom"
    ALPHADIA: str = "alphadia"
    MSQC: str = "msqc"
    SKYLINE: str = "skyline"
    DIANN: str = "diann"
    PEAKS: str = "peaks"
    # EXAMPLE_METRICS: str = "example_metrics" # dummy code for adding new metrics


# The metrics types that can be selected for a software type, the first one being the default.
SOFTWARE_TYPE_TO_METRICS_TYPES: dict[str, list[str]] = {
    SoftwareTypes.ALPHADIA: [MetricsTypes.ALPHADIA],
    SoftwareTypes.MSQC: [MetricsTypes.MSQC],
    SoftwareTypes.SKYLINE: [MetricsTypes.SKYLINE],
    # SoftwareTypes.EXAMPLE: [MetricsTypes.EXAMPLE_METRICS],  # dummy code for adding new metrics
    # a custom software is not tied to any metrics, so all of them can be selected
    SoftwareTypes.CUSTOM: MetricsTypes.get_values(),
}


DEFAULT_SCOPE = "*"

# This a catch-all project ID assigned to raw files that can't be matched to any real project. It ensures every file has some project assignment so it can be stored
# and processed with default settings, rather than being rejected.
FALLBACK_PROJECT_ID = "_FALLBACK"

# matches any value in an alert suppression field
# of raw files and status records; longer ones are truncated
STATUS_DETAILS_MAX_LENGTH = 1024

ALERT_SUPPRESSION_WILDCARD = "*"


@dataclass(frozen=True)
class ResourceParams:
    """Resource parameters, e.g. for a slurm jobs."""

    # slurm-specific
    slurm_cpus_per_task: int
    slurm_mem: str
    slurm_time: str
    # universal
    num_threads: int


DEFAULT_RESOURCE_PARAMS = ResourceParams(
    slurm_cpus_per_task=8, slurm_mem="62G", slurm_time="02:00:00", num_threads=8
)

# TODO: these should become configurable per yaml
SOFTWARE_TYPE_TO_DEFAULT_RESOURCE_PARAMS: dict[str, ResourceParams] = defaultdict(
    lambda: DEFAULT_RESOURCE_PARAMS,
    {
        SoftwareTypes.ALPHADIA: ResourceParams(
            slurm_cpus_per_task=8, slurm_mem="62G", slurm_time="02:00:00", num_threads=8
        ),
        SoftwareTypes.MSQC: ResourceParams(
            slurm_cpus_per_task=2, slurm_mem="31G", slurm_time="00:10:00", num_threads=2
        ),
        SoftwareTypes.SKYLINE: ResourceParams(
            slurm_cpus_per_task=2, slurm_mem="31G", slurm_time="00:10:00", num_threads=2
        ),
        SoftwareTypes.CUSTOM: ResourceParams(
            slurm_cpus_per_task=8, slurm_mem="62G", slurm_time="02:00:00", num_threads=8
        ),
    },
)

# KrakenStatus id of the file remover job: its DAG name (`common.keys.Dags.FILE_REMOVER`, which the
# monitoring cannot import)
FILE_REMOVER_STATUS_ID = "file_remover"
