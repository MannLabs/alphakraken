"""Endpoints of the assignments of settings to projects."""

from fastapi import APIRouter, Depends, status

from rest_api.auth import require_api_key
from rest_api.schemas import NOT_FOUND, UNAUTHORIZED
from shared.api.api_responses import SettingsAssignmentResponse
from shared.db import project_settings as project_settings_store
from shared.domain.projects import NewAssignment

router = APIRouter(prefix="/assignments")


@router.post(
    "/",
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_api_key)],
    responses=UNAUTHORIZED,
)
def create_assignment(new: NewAssignment) -> SettingsAssignmentResponse:
    """Assign settings to a project, for the given scopes and file name filters.

    All four lists are required: `scopes` needs at least one entry (`["*"]` for all
    instruments), the others may be empty.
    """
    assignment = project_settings_store.assign(new, allow_fallback=False)
    return SettingsAssignmentResponse.of_assignment(assignment)


@router.delete(
    "/{assignment_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    dependencies=[Depends(require_api_key)],
    responses={**UNAUTHORIZED, **NOT_FOUND},
)
def delete_assignment(assignment_id: str) -> None:
    """Remove an assignment of settings to a project."""
    project_settings_store.unassign(assignment_id, allow_fallback=False)


@router.post(
    "/{assignment_id}/update_to_latest",
    dependencies=[Depends(require_api_key)],
    responses={**UNAUTHORIZED, **NOT_FOUND},
)
def update_assignment_to_latest(assignment_id: str) -> SettingsAssignmentResponse:
    """Point an assignment to the latest active version of its settings, keeping scopes and filters."""
    updated = project_settings_store.update_to_latest(
        assignment_id, allow_fallback=False
    )
    return SettingsAssignmentResponse.of_assignment(updated)
