"""Tools of the MCP server that write: projects, settings and their assignments.

The rules of the data are those of `shared.db`. The fallback project and its assignments cannot be
changed through the MCP server.
"""

import os
from typing import Any

from mcp.server.mcpserver.exceptions import ToolError

from mcp_server.results import compact
from shared.api import queries
from shared.api.api_responses import (
    ProjectResponse,
    SettingsAssignmentResponse,
    SettingsResponse,
)
from shared.db import project_settings as project_settings_store
from shared.db import projects as project_store
from shared.db import settings as settings_store
from shared.domain.projects import NewAssignment, NewProject
from shared.domain.settings import NewSettings

DESTRUCTIVE_TOOLS_ENV_VAR = "MCP_ENABLE_DESTRUCTIVE_TOOLS"
ENABLED = "true"


def destructive_tools_enabled() -> bool:
    """Return whether the environment enables what is final: archiving and deleting."""
    return os.environ.get(DESTRUCTIVE_TOOLS_ENV_VAR, "").lower() == ENABLED


def create_project(new: NewProject) -> dict[str, Any]:
    """Add an active project and return it as stored.

    Fails if the project ID is in use or was used by a deleted project, or if the owner is no
    active user (cf. the tool listing the users).

    Args:
        new: The project. `project_id`: 4 to 16 upper-case letters and digits, not only digits.
            `owner_email`: the email of an active user, optional.

    """
    project_store.add(new, allow_fallback=False)
    return compact(ProjectResponse.of_item(queries.get_project(new.project_id)))


def archive_project(project_id: str) -> str:
    """Archive an active project. This is final: an archived project cannot be made active again.

    New raw files of an archived project are no longer processed with its settings.
    Fails if the project does not exist or is not active.

    Args:
        project_id: The ID of the project.

    """
    project_store.archive(project_id)
    return f"Archived project {project_id}."


def delete_project(project_id: str) -> str:
    """Delete an active project. This is final: it is no longer returned and its ID stays blocked.

    Fails if the project does not exist or is not active; an archived project cannot be deleted.

    Args:
        project_id: The ID of the project.

    """
    project_store.delete(project_id)
    return f"Deleted project {project_id}."


def create_settings(
    new: NewSettings, *, archive_previous: bool = False
) -> dict[str, Any]:
    """Create settings, as the next version of the settings with the same name, and return them as stored.

    Every call creates a version: repeating a call that succeeded creates yet another one. To
    change settings, create a new version; existing versions cannot be edited.

    The tool listing the options says which software types, metrics types and runners can be
    combined. Fails if the runner is unknown or cannot run the software type, if the owner is no active
    user, or if the software type differs from that of the latest version of the name.

    Args:
        new: The settings. `software` is not checked: it must be available to the runner, ask an
            administrator if in doubt; the tool listing the settings shows the software in use.
            Resource parameters left out (`slurm_cpus_per_task`, `slurm_mem`,
            `slurm_time`, `num_threads`) get the defaults of the software type.
            Without `slurm_partition`, `slurm_nodelist` or `slurm_exclude`, the cluster setup decides.
        archive_previous: Archive the latest active version of the name after creating the new
            one, which is final. Refused unless the server offers the tool archiving settings.
            If only that archiving fails, the call fails although the new version exists; the
            error says so, unless the database failed: then check with the tool listing the
            settings before repeating the call.

    """
    if archive_previous and not destructive_tools_enabled():
        raise ToolError(
            "Archiving settings is not enabled on this server, so `archive_previous` cannot be used."
        )
    return compact(
        SettingsResponse.of(
            settings_store.create(new, archive_previous=archive_previous)
        )
    )


def archive_settings(settings_id: str) -> str:
    """Archive active settings. This is final: archived settings cannot be made active again.

    Archived settings can no longer be assigned to a project; existing assignments keep them.
    Fails if the settings do not exist or are not active.

    Args:
        settings_id: The ID of the settings, i.e. `<name>_v<version>`.

    """
    settings_store.archive(settings_id)
    return f"Archived settings {settings_id}."


def delete_settings(settings_id: str) -> str:
    """Delete active settings. This is final: they are no longer returned.

    Fails if the settings do not exist, are not active (archived settings cannot be deleted) or
    are still assigned to an active project.

    Args:
        settings_id: The ID of the settings, i.e. `<name>_v<version>`.

    """
    settings_store.delete(settings_id)
    return f"Deleted settings {settings_id}."


def create_assignment(new: NewAssignment) -> dict[str, Any]:
    """Assign settings to a project, for the given scopes and file name filters, and return the assignment.

    The raw files of the project that match are then processed with these settings. The `id` of
    the returned assignment is what the other assignment tools take.

    The tool listing the options says which scopes exist. Fails if the project or the settings
    do not exist or are not active, if a scope is unknown or would never apply, or if the
    settings are already assigned to the project with the same file name filters.

    Args:
        new: The assignment. All four lists are required. `scopes`: instrument types or instrument
            IDs, at least one, `["*"]` for all instruments. `excluded_scopes`: scopes it does not
            apply to, may be empty. `raw_file_id_filter`: it applies only to raw files whose name
            contains one of these texts; empty for all files. `raw_file_id_exclude_filter`: it does
            not apply to raw files whose name contains one of these texts, may be empty.

    """
    return compact(
        SettingsAssignmentResponse.of_assignment(
            project_settings_store.assign(new, allow_fallback=False)
        )
    )


def update_assignment_to_latest(assignment_id: str) -> dict[str, Any]:
    """Point an assignment to the latest active version of its settings and return it; scopes and filters are kept.

    Fails if there is no such assignment, if there is no newer active version, or if its project
    is not active.

    Args:
        assignment_id: The `id` of the assignment, as listed with its project.

    """
    return compact(
        SettingsAssignmentResponse.of_assignment(
            project_settings_store.update_to_latest(assignment_id, allow_fallback=False)
        )
    )


def delete_assignment(assignment_id: str) -> str:
    """Remove an assignment of settings to a project. The settings themselves stay.

    Fails if there is no such assignment or if its project is not active.

    Args:
        assignment_id: The `id` of the assignment, as listed with its project.

    """
    project_settings_store.unassign(assignment_id, allow_fallback=False)
    return f"Deleted assignment {assignment_id}."
