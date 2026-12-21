"""Software types: the entries of the software.yaml file."""

import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from shared.keys import EnvVars, InternalPaths


class SoftwareYamlKeys:
    """Keys for accessing the entries of the software.yaml file."""

    SOFTWARE = "software"
    LOG_FILE = "log_file"
    ERROR_MAPPING = "error_mapping"


@dataclass(frozen=True)
class SoftwareConfig:
    """A software type and how to find the error of a failed job in its log file."""

    software: str
    # relative to the output path, may contain wildcards
    log_file: str | None
    # error code -> pattern searched in the lines of the log file
    error_mapping: dict[str, re.Pattern[str]]


SOFTWARE_YAML_PATH = Path(InternalPaths.CONFIG_PATH) / "software.yaml"
if os.getenv(EnvVars.ENV_NAME) == "_test_":
    # tests run outside the container: read the repository's file
    SOFTWARE_YAML_PATH = Path(__file__).parents[3] / "config" / "software.yaml"


def load_software(entries: list[dict[str, Any]]) -> dict[str, SoftwareConfig]:
    """Build the software configs from the entries of a software.yaml file, keyed by software type."""
    return {
        entry[SoftwareYamlKeys.SOFTWARE]: SoftwareConfig(
            software=entry[SoftwareYamlKeys.SOFTWARE],
            log_file=entry.get(SoftwareYamlKeys.LOG_FILE),
            # compiled here to have an invalid pattern fail at start, not at the first failed job
            error_mapping={
                error_code: re.compile(pattern)
                for error_code, pattern in (
                    entry.get(SoftwareYamlKeys.ERROR_MAPPING) or {}
                ).items()
            },
        )
        for entry in entries
    }


with SOFTWARE_YAML_PATH.open() as _file:
    SOFTWARE: dict[str, SoftwareConfig] = load_software(yaml.safe_load(_file))
