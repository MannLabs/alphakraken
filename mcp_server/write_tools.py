"""Tools of the MCP server that write: projects, settings and their assignments.

The rules of the data are those of `shared.db`. The fallback project and its assignments cannot be
changed through the MCP server.
"""

from shared import queries
from shared.api_responses import ProjectResponse, SettingsResponse
from shared.db import projects as project_store
from shared.db import settings as settings_store
from shared.domain.projects import NewProject
from shared.domain.settings import NewSettings


def create_project(new: NewProject) -> ProjectResponse:
    """Add an active project and return it as stored.

    Fails if the project ID is in use or was used by a deleted project, or if the owner is no
    active user (cf. the tool listing the users).

    Args:
        new: The project. `project_id`: 4 to 16 upper-case letters and digits, not only digits.
            `owner_email`: the email of an active user, optional.

    """
    project_store.add(new, allow_fallback=False)
    return ProjectResponse.of_item(queries.get_project(new.project_id))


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
) -> SettingsResponse:
    """Create settings, as the next version of the settings with the same name, and return them as stored.

    Every call creates a version: repeating a call that succeeded creates yet another one. To
    change settings, create a new version; existing versions cannot be edited.

    Fails if the runner is unknown or cannot run the software type, or if the owner is no active
    user.

    Args:
        new: The settings. Resource parameters left out (`slurm_cpus_per_task`, `slurm_mem`,
            `slurm_time`, `num_threads`) get the defaults of the software type.
        archive_previous: Archive the latest active version of the name after creating the new
            one. If only that archiving fails, the call fails although the new version exists:
            check with the tool listing the settings before repeating it.

    """
    return SettingsResponse.of(
        settings_store.create(new, archive_previous=archive_previous)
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
