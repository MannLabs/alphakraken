"""Seed the demo database with the project and the quanting settings the demo needs.

Meant to be piped into the running webapp container, which has the Mongo credentials and the write
rights for exactly these three collections:

    misc/demo/compose_demo.sh --profile demo exec -T webapp python - < misc/demo/seed_db.py

Idempotent: anything that already exists is left alone.
"""

from shared.db import project_settings as project_settings_store
from shared.db import projects as project_store
from shared.db import settings as settings_store
from shared.domain.projects import NewAssignment, NewProject
from shared.domain.settings import NewSettings
from shared.keys import DEFAULT_SCOPE, MetricsTypes, SoftwareTypes

# must appear as an underscore-separated token in the raw file names, cf. download_raw_files.py
PROJECT_ID = "ADIAMA"
SETTINGS_NAME = "demo_msqc"

# a runner with the `docker` engine, cf. templates/alphakraken.demo.yaml.template
RUNNER_NAME = "docker"
# The `docker` job engine takes a container image instead of an executable, built by setup_demo.sh.
MSQC_IMAGE = "alphakraken-msqc"
MSQC_CONFIG_PARAMS = "{{RAW_FILE_PATH}} {{OUTPUT_PATH}} {{NUM_THREADS}}"

# 1: alpharaw then loads the raw file without its process pool, which stalls on some
# Docker Desktop hosts
NUM_THREADS = 1
MEMORY = "8G"
# ignored by the `docker` job engine, which has no wall clock limit
TIME_LIMIT = "01:00:00"


def _seed_project() -> None:
    if project_store.find(ids=[PROJECT_ID]):
        print(f"Project {PROJECT_ID} already exists.")  # noqa: T201
        return

    project_store.add(
        NewProject(
            project_id=PROJECT_ID,
            name="AlphaKraken demo",
            description="Self-contained demo, cf. misc/demo/README.md",
        ),
        allow_fallback=False,
    )
    print(f"Created project {PROJECT_ID}.")  # noqa: T201


def _seed_settings() -> str:
    if (settings := settings_store.latest_active(SETTINGS_NAME)) is not None:
        print(f"Settings {SETTINGS_NAME} already exist.")  # noqa: T201
        return settings.id

    settings = settings_store.create(
        NewSettings(
            name=SETTINGS_NAME,
            description="msqc-extractor in a container on the demo host",
            # the `docker` job engine is only supported for the 'custom' software type
            software_type=SoftwareTypes.CUSTOM,
            software=MSQC_IMAGE,
            runner_name=RUNNER_NAME,
            metrics_type=MetricsTypes.MSQC,
            config_params=MSQC_CONFIG_PARAMS,
            # the docker engine turns these into the container's cpu and memory limits
            slurm_cpus_per_task=NUM_THREADS,
            slurm_mem=MEMORY,
            slurm_time=TIME_LIMIT,
            num_threads=NUM_THREADS,
        )
    )
    print(f"Created settings {SETTINGS_NAME}.")  # noqa: T201
    return settings.id


def _seed_assignment(settings_id: str) -> None:
    if any(
        ps.settings.name == SETTINGS_NAME
        for ps in project_settings_store.find([PROJECT_ID])
    ):
        print(f"Settings {SETTINGS_NAME} already assigned to {PROJECT_ID}.")  # noqa: T201
        return

    project_settings_store.assign(
        NewAssignment(
            project_id=PROJECT_ID,
            settings_id=settings_id,
            scopes=[DEFAULT_SCOPE],
            excluded_scopes=[],
            raw_file_id_filter=[],
            raw_file_id_exclude_filter=[],
        ),
        allow_fallback=False,
    )
    print(f"Assigned settings {SETTINGS_NAME} to project {PROJECT_ID}.")  # noqa: T201


if __name__ == "__main__":
    _seed_project()
    _seed_assignment(_seed_settings())
