"""Reads composed of several `shared.db` queries, for the read APIs (REST API, MCP server)."""

from dataclasses import dataclass
from typing import Any

from shared.api_responses import to_metrics_dict
from shared.db import metrics as metrics_store
from shared.db import project_settings as project_settings_store
from shared.db import projects as project_store
from shared.db import raw_files as raw_file_store
from shared.db import settings as settings_store
from shared.db import users as user_store
from shared.display_paths import get_display_backup_path
from shared.domain.errors import NotFoundError
from shared.domain.projects import Project, ProjectSettings
from shared.domain.raw_files import RawFile
from shared.domain.settings import Settings, SettingsStatus
from shared.domain.users import User


@dataclass(frozen=True)
class RawFileWithMetrics:
    """A raw file with the data joined to it; what was not requested is None."""

    raw_file: RawFile
    metrics: list[dict[str, Any]] | None
    # file_info paths are relative to this folder, so the two are returned together
    backup_path: str | None


@dataclass(frozen=True)
class ProjectWithAssignments:
    """A project with its settings assignments."""

    project: Project
    assignments: list[ProjectSettings]


def get_latest_metrics(raw_file_ids: list[str]) -> dict[str, list[dict[str, Any]]]:
    """Return the latest metrics of each type per raw file, as response dicts.

    Raw files without metrics have no entry.
    """
    return {
        raw_file_id: [
            to_metrics_dict(type_metrics) for type_metrics in by_type.values()
        ]
        for raw_file_id, by_type in metrics_store.latest_by_raw_file(
            raw_file_ids
        ).items()
    }


def get_raw_files_with_metrics(
    where: raw_file_store.RawFileFilter,
    *,
    limit: int | None,
    offset: int,
    include_metrics: bool = True,
    include_file_info: bool = False,
) -> tuple[list[RawFileWithMetrics], int]:
    """Query raw files and return them, optionally with metrics.

    :param limit: the size of the page, None for all raw files from `offset` on

    Returns:
        Tuple of (raw files of the page, total count matching the filter). `metrics` is
        None unless include_metrics is True. The `file_info` of the raw file and
        `backup_path`, the folder its paths are relative to, are None unless
        include_file_info is True.

    """
    found = raw_file_store.find(
        where,
        limit=limit,
        offset=offset,
        include_file_info=include_file_info,
    )
    total = raw_file_store.count(where)

    latest_metrics = (
        get_latest_metrics([raw_file.id for raw_file in found])
        if include_metrics
        else {}
    )
    results = [
        RawFileWithMetrics(
            raw_file=raw_file,
            metrics=latest_metrics.get(raw_file.id, []) if include_metrics else None,
            backup_path=get_display_backup_path(raw_file)
            if include_file_info
            else None,
        )
        for raw_file in found
    ]

    return results, total


def get_projects(
    *, project_id: str | None = None, limit: int = 100, offset: int = 0
) -> tuple[list[ProjectWithAssignments], int]:
    """Query non-deleted projects with their settings assignments.

    Returns:
        Tuple of (projects, total count matching the filters).

    """
    ids = None if project_id is None else [project_id]
    found = project_store.find(ids=ids, limit=limit, offset=offset)
    total = project_store.count(ids=ids)

    assignments: dict[str, list[ProjectSettings]] = {p.id: [] for p in found}
    for ps in project_settings_store.find(list(assignments)):
        assignments[ps.project_id].append(ps)

    return [ProjectWithAssignments(p, assignments[p.id]) for p in found], total


def get_project(project_id: str) -> ProjectWithAssignments:
    """Get a non-deleted project by ID.

    Raises:
        NotFoundError: if there is none.

    """
    found, _ = get_projects(project_id=project_id, limit=1)
    if not found:
        raise NotFoundError(f"No project {project_id}")
    return found[0]


def get_settings(
    *, name: str | None = None, limit: int = 100, offset: int = 0
) -> tuple[list[Settings], int]:
    """Query non-deleted settings.

    Returns:
        Tuple of (settings, total count matching the filters).

    """
    found = settings_store.find(name=name, limit=limit, offset=offset)
    return found, settings_store.count(name=name)


def get_settings_by_unique_name(unique_name: str) -> Settings:
    """Get non-deleted settings by unique name (e.g. `fallback_v7`).

    Raises:
        NotFoundError: if there are none, also if `unique_name` is not of that form.

    """
    found = settings_store.get(unique_name)
    if found.status == SettingsStatus.DELETED:
        raise NotFoundError(f"No settings {unique_name}")
    return found


def get_possible_owners() -> list[User]:
    """Return the users that can own projects and settings: the active ones."""
    return user_store.find(include_inactive=False)
