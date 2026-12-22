"""Tools of the MCP server that read.

Needs `alphakraken.<ENV_NAME>.yaml` at import time, for the display paths of the output folders
and the rules of `shared.db`.
"""

import logging
from dataclasses import replace

# ruff: noqa: ANN401  #  Dynamically typed expressions (typing.Any) are disallowed
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any

from pydantic import BaseModel, Field

from mcp_server.results import compact
from shared.api import queries
from shared.api.api_responses import (
    CREATED_AT_KEY,
    METRICS_TYPE_KEY,
    SETTINGS_ID_KEY,
    Page,
    ProjectResponse,
    RawFileResponse,
    SettingsResponse,
    StatusResponse,
    UserResponse,
)
from shared.config.runners import RUNNERS
from shared.config.software import SOFTWARE
from shared.db import raw_files as raw_file_store
from shared.db import status as status_store
from shared.domain.errors import InvalidInputError
from shared.domain.metrics import GRADIENT_LENGTH_KEY
from shared.domain.settings import selectable_metrics_types
from shared.keys import SOFTWARE_TYPE_TO_DEFAULT_RESOURCE_PARAMS
from shared.paths.display_paths import get_display_backup_path
from shared.settings.runner_checks import check_runner_supports_software_type
from shared.settings.scope_resolver import known_scopes

logger = logging.getLogger(__name__)

MAX_LIMIT = 100
DEFAULT_LIMIT = 20

Limit = Annotated[
    int, Field(ge=1, le=MAX_LIMIT, description="Number of entries per page")
]
Offset = Annotated[int, Field(ge=0, description="Number of entries to skip")]


# TODO: some thoughts for future improvements:
# offer regexps ?


# relative tolerance of the gradient length filter
GRADIENT_LENGTH_TOLERANCE = 0.05
# the gradient length filter reads all raw files matching the other filters, so their age is bounded
GRADIENT_LENGTH_DEFAULT_MAX_AGE = timedelta(days=30)

METRICS_FIELD = "metrics"
ID_FIELD = "id"
# the fields of a raw file that `get_raw_files` can return; `file_info` is never loaded
RAW_FILE_FIELDS = tuple(
    field
    for field in RawFileResponse.model_fields
    if field not in (METRICS_FIELD, "file_info")
)
DEFAULT_RAW_FILE_FIELDS = (ID_FIELD, "instrument_id", "status", "created_at")
ALL_FIELDS = "*"
# what a metrics entry is identified by, returned whatever is requested
METRICS_ID_FIELDS = (METRICS_TYPE_KEY, SETTINGS_ID_KEY, CREATED_AT_KEY)
# enough for an overview; the other values and the output path are long
DEFAULT_METRICS_FIELDS = ("proteins", "precursors", GRADIENT_LENGTH_KEY)


def _matches_gradient_length(gradient_length: Any, target: float) -> bool:
    """Return whether the gradient length is within the tolerance of the target; a missing one never is."""
    if gradient_length is None:
        return False
    return (
        float(gradient_length) * (1 - GRADIENT_LENGTH_TOLERANCE)
        <= target
        <= float(gradient_length) * (1 + GRADIENT_LENGTH_TOLERANCE)
    )


def _raw_files_with_gradient_length(
    where: raw_file_store.RawFileFilter,
    gradient_length: float,
    *,
    limit: int,
    offset: int,
    include_metrics: bool,
) -> tuple[list[queries.RawFileWithMetrics], int]:
    """Return the page of the raw files matching `where` whose metrics have the gradient length, and their number."""
    # the gradient length is a metric, so the database cannot filter and page by it: all matches are read
    found = raw_file_store.find(where)
    latest_metrics = queries.get_latest_metrics([raw_file.id for raw_file in found])
    matching = [
        raw_file
        for raw_file in found
        if any(
            _matches_gradient_length(
                type_metrics.get(GRADIENT_LENGTH_KEY), gradient_length
            )
            for type_metrics in latest_metrics.get(raw_file.id, [])
        )
    ]
    page = [
        queries.RawFileWithMetrics(
            raw_file=raw_file,
            metrics=latest_metrics[raw_file.id] if include_metrics else None,
            backup_path=get_display_backup_path(raw_file),
        )
        for raw_file in matching[offset : offset + limit]
    ]
    return page, len(matching)


def _returned_raw_file_fields(fields: list[str] | None) -> set[str]:
    """Return the raw file fields that a request for `fields` selects, always with the ID.

    Raises:
        InvalidInputError: if a field is unknown.

    """
    if not fields:
        return set(DEFAULT_RAW_FILE_FIELDS)
    if unknown := [
        field for field in fields if field not in (*RAW_FILE_FIELDS, ALL_FIELDS)
    ]:
        raise InvalidInputError(
            [f"Unknown fields {unknown}, known are: {list(RAW_FILE_FIELDS)}."]
        )
    if ALL_FIELDS in fields:
        return set(RAW_FILE_FIELDS)
    return {ID_FIELD, *fields}


def _with_metrics_fields(
    item: queries.RawFileWithMetrics, metrics_fields: list[str] | None
) -> queries.RawFileWithMetrics:
    """Return the item with only the requested fields in each of its metrics, always with the identifying ones."""
    if item.metrics is None or (metrics_fields and ALL_FIELDS in metrics_fields):
        return item
    returned = {*METRICS_ID_FIELDS, *(metrics_fields or DEFAULT_METRICS_FIELDS)}
    return replace(
        item,
        metrics=[
            {key: value for key, value in type_metrics.items() if key in returned}
            for type_metrics in item.metrics
        ],
    )


def get_projects(
    project_id: str | None = None, limit: Limit = DEFAULT_LIMIT, offset: Offset = 0
) -> dict[str, Any]:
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
    return compact(
        Page(
            total=total,
            offset=offset,
            limit=limit,
            data=[ProjectResponse.of_item(item) for item in data],
        )
    )


def get_settings(
    name: str | None = None, limit: Limit = DEFAULT_LIMIT, offset: Offset = 0
) -> dict[str, Any]:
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
    return compact(
        Page(
            total=total,
            offset=offset,
            limit=limit,
            data=[SettingsResponse.of(settings) for settings in data],
        )
    )


def get_settings_by_id(settings_id: str) -> dict[str, Any]:
    """Get the settings with the given ID, if they are not deleted.

    Args:
        settings_id: The ID of the settings, i.e. `<name>_v<version>`, e.g. `fallback_v7`.

    """
    return compact(
        SettingsResponse.of(queries.get_settings_by_unique_name(settings_id))
    )


def get_status() -> dict[str, Any]:
    """List the health of all entities (instruments, file systems, jobs) as last reported, on one page.

    `updated_at_` says when an entity last reported; `free_space_gb` is its free disk space.
    """
    return compact(
        Page.of_all([StatusResponse.of(status) for status in status_store.find()])
    )


def get_raw_files(  # noqa: PLR0913
    created_after: datetime | None = None,
    created_before: datetime | None = None,
    instrument_ids: list[str] | None = None,
    project_id: str | None = None,
    name_contains: str | None = None,
    statuses: list[str] | None = None,
    ids: list[str] | None = None,
    gradient_length: float | None = None,
    fields: list[str] | None = None,
    metrics_fields: list[str] | None = None,
    limit: Limit = DEFAULT_LIMIT,
    offset: Offset = 0,
    *,
    include_metrics: bool = False,
) -> dict[str, Any]:
    """List raw files, newest first, with the requested fields.

    `total` is the number of raw files matching the filters; request further pages with `offset`.
    Filters that match nothing give an empty page, not an error: also an unknown instrument ID,
    project ID or status, and a `created_after` later than `created_before`.

    `created_at` is when the instrument created the file; `updated_at_` (with the underscore) is
    set by the database whenever it changes the entry.

    To watch for new raw files, pass the `created_at` of the newest raw file already seen as
    `created_after`: the bound is inclusive, so that raw file is returned again, together with
    all newer ones. This can miss raw files: `created_at` is not the time an entry was stored,
    so an entry can appear later with an earlier `created_at`, e.g. of another instrument, and
    the `created_at` of an entry can still change after the acquisition. To miss none, let
    `created_after` reach back further than the newest raw file seen.

    Args:
        created_after: Only raw files created at or after this time (ISO 8601, e.g.
            `2026-01-05T09:00:00Z`). A time without offset is taken as UTC, also for `created_before`.
        created_before: Only raw files created at or before this time (ISO 8601).
        instrument_ids: Only raw files of these instruments; all instruments if left out or
            empty. An empty list is no filter for `statuses` and `ids` either.
        project_id: Only raw files of this project (exact match).
        name_contains: Only raw files whose name contains this text, case insensitive.
        statuses: Only raw files with one of these statuses (exact match), e.g. `error`,
            `quanting_failed` and `acquisition_failed` for the failed ones.
        ids: Only the raw files with these IDs (exact match, case sensitive). An ID without a
            raw file is left out without a hint.
        gradient_length: Only raw files whose latest metrics have this gradient length in
            minutes, within 5 %; raw files without metrics are left out. All raw files matching
            the other filters are read for this, so without `created_after` only the raw files
            of the 30 days before `created_before` are searched, or of the last 30 days if that
            is left out too.
        fields: The fields to return of each raw file, next to `id`, which is always returned;
            `id`, `instrument_id`, `status` and `created_at` if left out or empty, `["*"]` for
            all. A field without a value is left out of a raw file: a very new raw file does
            not have all fields yet. The fields are `id`, `collision_flag`,
            `original_name`, `instrument_id`, `project_id`, `status`, `status_details`, `size`,
            `backup_status`, `backup_display_base_path`, `s3_upload_path`,
            `instrument_file_status`, `created_at`, `finalized_at`, `updated_at_` and
            `backup_path`: the folder holding the backup of the raw file, as users see it on
            the shared file system; `backup_status` says whether the backup is there yet. The
            raw file is `<backup_path>/<id>`: a file, or a folder if the `id` ends with `.d`;
            next to a `.wiff` file are further files with the same stem, e.g. `.wiff.scan`.
        limit: Number of raw files per page.
        offset: Number of raw files to skip.
        metrics_fields: The fields to return of each metrics entry, next to `type`, `settings_id`
            and `created_at`, which are always returned; `proteins`, `precursors` and
            `gradient_length` if left out or empty, `["*"]` for all, including `output_path`.
            Which fields exist depends on the metrics type; a field that metrics do not have is
            left out without a hint. Only used with `include_metrics`.
        include_metrics: Whether to add the latest metrics of each type to every raw file, each
            with the `settings_id` it was calculated with and the time it was stored (`created_at`).

    """
    returned = _returned_raw_file_fields(fields)
    if gradient_length is not None and created_after is None:
        created_after = (
            created_before or datetime.now(tz=UTC)
        ) - GRADIENT_LENGTH_DEFAULT_MAX_AGE
    where = raw_file_store.RawFileFilter(
        # an empty list would match nothing, where a client means "no filter"
        ids=ids or None,
        instrument_ids=instrument_ids or None,
        project_id=project_id,
        name_contains=name_contains,
        statuses=statuses or None,
        created_after=created_after,
        created_before=created_before,
    )
    if gradient_length is None:
        data, total = queries.get_raw_files_with_metrics(
            where, limit=limit, offset=offset, include_metrics=include_metrics
        )
    else:
        data, total = _raw_files_with_gradient_length(
            where,
            gradient_length,
            limit=limit,
            offset=offset,
            include_metrics=include_metrics,
        )
    page = Page(
        total=total,
        offset=offset,
        limit=limit,
        data=[
            RawFileResponse.of_item(_with_metrics_fields(item, metrics_fields))
            for item in data
        ],
    )
    return compact(
        page,
        include={
            **dict.fromkeys(("total", "offset", "limit"), True),
            "data": {"__all__": {*returned, METRICS_FIELD}},
        },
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
    software_types = list(SOFTWARE)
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


def get_users() -> dict[str, Any]:
    """List the active users, i.e. the possible owners of projects and settings, on one page.

    Needs the API key.
    Note: The tools without a key return the `owner_email` of each
        project and settings entry, so anyone who can reach the MCP port can read the emails of the owners.
    """
    return compact(
        Page.of_all([UserResponse.of(user) for user in queries.get_possible_owners()])
    )
