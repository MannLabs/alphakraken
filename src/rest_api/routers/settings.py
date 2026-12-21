"""Settings endpoints."""

from typing import Annotated

from fastapi import APIRouter, Depends, Query, status

from rest_api.auth import require_api_key
from rest_api.query_params import Pagination
from rest_api.schemas import CONFLICT, NOT_FOUND, UNAUTHORIZED
from shared.api.api_responses import Page, SettingsResponse
from shared.api.queries import get_settings, get_settings_by_unique_name
from shared.db import settings as settings_store
from shared.domain.settings import NewSettings

router = APIRouter(prefix="/settings")


@router.get("/")
def list_settings(
    page: Annotated[Pagination, Depends()],
    name: Annotated[
        str | None, Query(description="Filter by settings name (exact match)")
    ] = None,
) -> Page[SettingsResponse]:
    """List non-deleted settings."""
    data, total = get_settings(name=name, limit=page.limit, offset=page.offset)
    return Page[SettingsResponse](
        total=total,
        offset=page.offset,
        limit=page.limit,
        data=[SettingsResponse.of(s) for s in data],
    )


@router.get("/{settings_id}", responses=NOT_FOUND)
def read_settings(settings_id: str) -> SettingsResponse:
    """Get settings by ID, i.e. `<name>_v<version>`."""
    return SettingsResponse.of(get_settings_by_unique_name(settings_id))


@router.post(
    "/",
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_api_key)],
    responses={**UNAUTHORIZED, **CONFLICT},
)
def create_settings(
    new: NewSettings,
    *,
    archive_previous: Annotated[
        bool,
        Query(
            description="Archive the latest active version of the name after creating the new one"
        ),
    ] = False,
) -> SettingsResponse:
    """Create settings, as the next version of the settings with the same name.

    Missing resource parameters (`slurm_*`, `num_threads`) get the defaults of the software type.
    `archive_previous` archives the latest *active* version of the name; a newer version that
    is already archived stays as it is.
    """
    created = settings_store.create(new, archive_previous=archive_previous)
    return SettingsResponse.of(created)


@router.post(
    "/{settings_id}/archive",
    status_code=status.HTTP_204_NO_CONTENT,
    dependencies=[Depends(require_api_key)],
    responses={**UNAUTHORIZED, **NOT_FOUND},
)
def archive_settings(settings_id: str) -> None:
    """Archive active settings."""
    settings_store.archive(settings_id)


@router.delete(
    "/{settings_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    dependencies=[Depends(require_api_key)],
    responses={**UNAUTHORIZED, **NOT_FOUND},
)
def delete_settings(settings_id: str) -> None:
    """Delete settings that are not assigned to an active project: they are kept in the database, but no longer returned."""
    settings_store.delete(settings_id)
