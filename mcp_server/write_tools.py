"""Tools of the MCP server that write: projects, settings and their assignments.

The rules of the data are those of `shared.db`. The fallback project and its assignments cannot be
changed through the MCP server.
"""

from shared import queries
from shared.api_responses import ProjectResponse
from shared.db import projects as project_store
from shared.domain.projects import NewProject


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
