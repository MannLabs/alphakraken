"""Tools of the MCP server that read.

Needs `alphakraken.<ENV_NAME>.yaml` at import time, for the display paths of the output folders
and the rules of `shared.db`.
"""

import logging
import math

# ruff: noqa: ANN401  #  Dynamically typed expressions (typing.Any) are disallowed
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any

from pydantic import BaseModel, Field

from shared import queries
from shared.api_responses import (
    METRICS_TYPE_KEY,
    Page,
    ProjectResponse,
    RawFileResponse,
    SettingsResponse,
    StatusResponse,
    UserResponse,
)
from shared.db import raw_files as raw_file_store
from shared.db import status as status_store
from shared.db import users as user_store
from shared.domain.metrics import GRADIENT_LENGTH_KEY
from shared.domain.raw_files import RawFile
from shared.domain.settings import selectable_metrics_types
from shared.keys import SOFTWARE_TYPE_TO_DEFAULT_RESOURCE_PARAMS, SoftwareTypes
from shared.runner_checks import check_runner_supports_software_type
from shared.runners import RUNNERS
from shared.settings_scope_resolver import known_scopes

logger = logging.getLogger(__name__)

MAX_LIMIT = 100
DEFAULT_LIMIT = 20

Limit = Annotated[
    int, Field(ge=1, le=MAX_LIMIT, description="Number of entries per page")
]
Offset = Annotated[int, Field(ge=0, description="Number of entries to skip")]


def _format(x: Any, n_digits: int = 5) -> Any:
    """Reduce information content of numbers and date fields for LLMs.

    Round a number to a specified number of digits, handling edge cases.
    Format datetime objects to a string representation.
    Leave strings and other types unchanged.
    """
    if isinstance(x, str):
        return x
    if isinstance(x, datetime):
        return x.replace(microsecond=0).isoformat()
    if not isinstance(x, (int, float)):
        return x

    if x == 0:
        return 0
    try:
        ret_val = round(x, n_digits - int(math.floor(math.log10(abs(x)))) - 1)
    except Exception:  # noqa: BLE001
        ret_val = x
    return int(ret_val) if isinstance(ret_val, int) else ret_val


# some thoughts for future improvements:
# TODO: offer combined queries, like multiple instruments etc
# TODO: offer a dict of metrics with its description, plus a filter to retrieve only certain metrics
# TODO: offer regexps
# TODO: think about pagination, if the number of files is large
# TODO: make this a rest API?
# TODO: add raw file location -> to allow other tools to pick up the raw files


raw_file_keys_whitelist = [
    "instrument_id",
    "status",
    "status_details",
    "size",
    "created_at",
]
basic_metrics_keys = ["proteins", GRADIENT_LENGTH_KEY]
# relative tolerance of the gradient length filter
GRADIENT_LENGTH_TOLERANCE = 0.05


def get_available_instruments() -> list[dict[str, Any]]:
    """Retrieve a list of all available instruments.

    Returns:
        list[dict[str, Any]]: A list of dictionaries containing instrument information.
                             Each dictionary has keys:
                             - "instrument_id": The ID of the instrument

    """
    return [
        {"instrument_id": instrument_id}
        for instrument_id in status_store.instrument_ids()
    ]


def get_raw_files_by_names(
    raw_file_names: list[str],
) -> list[dict[str, Any]]:
    """Retrieve raw files by their names and their latest metrics from the database.

    Args:
        raw_file_names (list[str]): A list of raw file names to search for in the database. Case sensitive, needs to match exactly.

    Returns:
        list[dict[str, Any]]: A list of dictionaries containing raw file information and their latest metrics.
                              Each dictionary has the keys:
                              - "raw_file": A dictionary with raw file details.
                              - "metrics": A list with the latest metrics of each type, one dictionary per type with its
                                "type" key, or an empty list if none exist.

    """
    found = raw_file_store.find(raw_file_store.RawFileFilter(ids=raw_file_names))
    return _with_latest_metrics(
        found, gradient_length_filter=None, only_basic_metrics=False
    )


def get_raw_files_for_instrument(
    instrument_id: str,
    name_search_string: str = "",
    max_age_in_days: int = 30,
    gradient_length_filter: float | None = None,
    *,
    only_basic_metrics: bool = True,
) -> list[dict[str, Any]]:
    """Retrieve raw files for a specific instrument and their latest metrics from the database.

    Args:
        instrument_id (str): The ID of the instrument to filter raw files.
        name_search_string (str): A substring to search for in raw file IDs, case insensitive. Default is an empty string.
        max_age_in_days (int): The maximum age of raw files in days. Default is 30.
        gradient_length_filter (float | None): If not None, filters raw_files by gradient length (minutes).
            Raw files without metrics or outside this range are excluded. Filter has a tolerance of 5% around the provided value.
            Default is None.
        only_basic_metrics (bool): If True, only basic metrics (gradient_length, number of proteins) are returned, for a quick overview.
            Default is True.

    Returns:
        list[dict[str, Any]]: A list of dictionaries containing raw file information and their latest metrics.
                              Each dictionary has the keys:
                              - "raw_file": A dictionary with raw file details.
                              - "metrics": A list with the latest metrics of each type, one dictionary per type with its
                                "type" key, or an empty list if none exist.

    """
    # Note: the docstring is used by the MCP server to generate the API documentation for the LLM!

    cutoff = datetime.now(tz=UTC) - timedelta(days=max_age_in_days)
    found = raw_file_store.find(
        raw_file_store.RawFileFilter(
            instrument_id=instrument_id,
            name_contains=name_search_string or None,
            created_after=cutoff,
        )
    )
    return _with_latest_metrics(
        found,
        gradient_length_filter=gradient_length_filter,
        only_basic_metrics=only_basic_metrics,
    )


def _matches_gradient_length(gradient_length: Any, target: float) -> bool:
    """Return whether the gradient length is within the tolerance of the target; a missing one never is."""
    if gradient_length is None:
        return False
    return (
        float(gradient_length) * (1 - GRADIENT_LENGTH_TOLERANCE)
        <= target
        <= float(gradient_length) * (1 + GRADIENT_LENGTH_TOLERANCE)
    )


def _with_latest_metrics(
    found: list[RawFile],
    *,
    gradient_length_filter: float | None,
    only_basic_metrics: bool,
) -> list[dict[str, Any]]:
    """Combine raw files with their latest metrics.

    Args:
        found (list[RawFile]): The raw files to combine with their metrics.
        gradient_length_filter (float | None): If not None, filters raw_files by gradient length (minutes).
            Raw files without metrics or outside this range are excluded. Filter has a tolerance of +/- 5% around the provided value.
        only_basic_metrics (bool): If True, only basic metrics (gradient_length, number of proteins) are returned, for a quick overview.

    Returns:
        list[dict[str, Any]]: A list of dictionaries containing raw file information and their latest metrics.
                              Each dictionary has the keys:
                              - "raw_file": A dictionary with raw file details.
                              - "metrics": A list with the latest metrics of each type, one dictionary per type with its
                                "type" key, or an empty list if none exist.

    """
    latest_metrics = queries.get_latest_metrics([raw_file.id for raw_file in found])

    results = []
    for raw_file in found:
        metrics = latest_metrics.get(raw_file.id, [])

        if gradient_length_filter and not any(
            _matches_gradient_length(
                type_metrics.get(GRADIENT_LENGTH_KEY), gradient_length_filter
            )
            for type_metrics in metrics
        ):
            continue

        results.append(
            {
                "raw_file": {
                    k: _format(v)
                    for k, v in vars(raw_file).items()
                    if k in raw_file_keys_whitelist and v is not None
                }
                | {"name": raw_file.id},
                "metrics": [
                    {
                        k: _format(v)
                        for k, v in type_metrics.items()
                        if k in (METRICS_TYPE_KEY, *basic_metrics_keys)
                        or not only_basic_metrics
                    }
                    for type_metrics in metrics
                ],
            }
        )
    return results


def get_projects(
    project_id: str | None = None, limit: Limit = DEFAULT_LIMIT, offset: Offset = 0
) -> Page[ProjectResponse]:
    """List the projects that are not deleted, newest first, each with its settings assignments.

    An assignment says which settings process the raw files of the project, for which scopes
    (instrument types or instrument IDs, "*" for all) and file name filters. Its `id` identifies
    the assignment, its `settings_id` the settings.

    The `status` of a project is `active` or `inactive`; `inactive` means archived.
    `created_at_` (with the underscore) is set by the database when it stores an entry.

    `total` is the number of projects matching the filter; request further pages with `offset`.
    An unknown project ID gives an empty page, not an error.

    Args:
        project_id: Only the project with this ID (exact match).
        limit: Number of projects per page.
        offset: Number of projects to skip.

    """
    data, total = queries.get_projects(
        project_id=project_id, limit=limit, offset=offset
    )
    return Page(
        total=total,
        offset=offset,
        limit=limit,
        data=[ProjectResponse.of_item(item) for item in data],
    )


def get_settings(
    name: str | None = None, limit: Limit = DEFAULT_LIMIT, offset: Offset = 0
) -> Page[SettingsResponse]:
    """List the settings that are not deleted, newest first.

    Settings describe how raw files are processed. Each change of settings is a new version
    with the same name; the `id` of settings is `<name>_v<version>`.

    The `status` of settings is `active` or `inactive`; `inactive` means archived.
    `number` counts all settings in the order they were created, whatever their name; `version`
    counts within a name. `created_at_` (with the underscore) is set by the database when it
    stores an entry.

    `total` is the number of settings matching the filter; request further pages with `offset`.
    An unknown name gives an empty page, not an error.

    Args:
        name: Only the versions of the settings with this name (exact match).
        limit: Number of settings per page.
        offset: Number of settings to skip.

    """
    data, total = queries.get_settings(name=name, limit=limit, offset=offset)
    return Page(
        total=total,
        offset=offset,
        limit=limit,
        data=[SettingsResponse.of(settings) for settings in data],
    )


def get_settings_by_id(settings_id: str) -> SettingsResponse:
    """Get the settings with the given ID, if they are not deleted.

    Args:
        settings_id: The ID of the settings, i.e. `<name>_v<version>`, e.g. `fallback_v7`.

    """
    return SettingsResponse.of(queries.get_settings_by_unique_name(settings_id))


def get_status() -> Page[StatusResponse]:
    """List the health of all entities (instruments, file systems, jobs) as last reported, on one page.

    `updated_at_` says when an entity last reported; `free_space_gb` is its free disk space.
    """
    return Page.of_all([StatusResponse.of(status) for status in status_store.find()])


def get_raw_files(  # noqa: PLR0913
    created_after: datetime | None = None,
    created_before: datetime | None = None,
    instrument_ids: list[str] | None = None,
    project_id: str | None = None,
    name_contains: str | None = None,
    statuses: list[str] | None = None,
    limit: Limit = DEFAULT_LIMIT,
    offset: Offset = 0,
    *,
    include_metrics: bool = False,
) -> Page[RawFileResponse]:
    """List raw files, newest first, with all their fields and exact values.

    `total` is the number of raw files matching the filters; request further pages with `offset`.
    Filters that match nothing give an empty page, not an error: also an unknown instrument ID,
    project ID or status, and a `created_after` later than `created_before`.

    `created_at` is when the instrument created the file; `updated_at_` (with the underscore) is
    set by the database whenever it changes the entry.

    To watch for new raw files, pass the `created_at` of the newest raw file already seen as
    `created_after`: the bound is inclusive, so that raw file is returned again, together with
    all newer ones.

    Args:
        created_after: Only raw files created at or after this time (ISO 8601, e.g. `2026-01-05T09:00:00Z`).
        created_before: Only raw files created at or before this time (ISO 8601).
        instrument_ids: Only raw files of these instruments; all instruments if left out.
        project_id: Only raw files of this project (exact match).
        name_contains: Only raw files whose name contains this text, case insensitive.
        statuses: Only raw files with one of these statuses (exact match), e.g. `error`,
            `quanting_failed` and `acquisition_failed` for the failed ones.
        limit: Number of raw files per page.
        offset: Number of raw files to skip.
        include_metrics: Whether to add the latest metrics of each type to every raw file, each
            with the `settings_id` it was calculated with and the time it was stored (`created_at`).

    """
    data, total = queries.get_raw_files_with_metrics(
        raw_file_store.RawFileFilter(
            instrument_ids=instrument_ids,
            project_id=project_id,
            name_contains=name_contains,
            statuses=statuses,
            created_after=created_after,
            created_before=created_before,
        ),
        limit=limit,
        offset=offset,
        include_metrics=include_metrics,
    )
    return Page(
        total=total,
        offset=offset,
        limit=limit,
        data=[RawFileResponse.of_item(item) for item in data],
    )


class SoftwareTypeOption(BaseModel):
    """A software type settings can have, with what depends on it."""

    software_type: str
    # the default one first
    metrics_types: list[str]
    slurm_cpus_per_task: int
    slurm_mem: str
    slurm_time: str
    num_threads: int


class RunnerOption(BaseModel):
    """A runner settings can have, with the software types it can run."""

    runner_name: str
    software_types: list[str]


class Options(BaseModel):
    """The values that the fields of new settings and assignments can have."""

    software_types: list[SoftwareTypeOption]
    runners: list[RunnerOption]
    scopes: list[str]


def get_options() -> Options:
    """List the values that the fields of new settings and of new assignments can have.

    `software_types`: each software type with the metrics types it can be combined with (the
    first one is the usual choice) and the resource parameters used if they are left out.
    `runners`: each runner with the software types it can run. `scopes`: the scopes of an
    assignment, i.e. `*` for all instruments, the instrument types and the instrument IDs.
    """
    software_types = SoftwareTypes.get_values()
    return Options(
        software_types=[
            SoftwareTypeOption(
                software_type=software_type,
                metrics_types=selectable_metrics_types(software_type),
                **vars(SOFTWARE_TYPE_TO_DEFAULT_RESOURCE_PARAMS[software_type]),
            )
            for software_type in software_types
        ],
        runners=[
            RunnerOption(
                runner_name=runner_name,
                software_types=[
                    software_type
                    for software_type in software_types
                    if not check_runner_supports_software_type(
                        runner_name, software_type
                    )
                ],
            )
            for runner_name in RUNNERS
        ],
        scopes=known_scopes(),
    )


def get_users() -> Page[UserResponse]:
    """List the active users, i.e. the possible owners of projects and settings, on one page.

    Needs the API key.
    """
    return Page.of_all(
        [UserResponse.of(user) for user in user_store.find(include_inactive=False)]
    )
