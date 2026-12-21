"""Settings queries."""

import logging

from shared.db import projects, users
from shared.db._mongo import settings as _backend
from shared.domain.errors import (
    AlreadyExistsError,
    DatabaseError,
    InvalidInputError,
    NotFoundError,
)
from shared.domain.projects import ProjectStatus
from shared.domain.settings import NewSettings, Settings, SettingsStatus
from shared.settings.runner_checks import check_runner_supports_software_type


def find(
    *,
    name: str | None = None,
    statuses: list[str] | None = None,
    include_deleted: bool = False,
    limit: int | None = None,
    offset: int = 0,
) -> list[Settings]:
    """Return the settings, newest first.

    :param name: only the versions of the settings with this name
    :param statuses: only the settings with one of these statuses; deleted ones also need `include_deleted`
    """
    return _backend.find(
        name=name,
        statuses=statuses,
        include_deleted=include_deleted,
        limit=limit,
        offset=offset,
    )


def count(
    *,
    name: str | None = None,
    statuses: list[str] | None = None,
    include_deleted: bool = False,
) -> int:
    """Return the number of settings that `find` returns without limit and offset."""
    return _backend.count(name=name, statuses=statuses, include_deleted=include_deleted)


def get(unique_name: str) -> Settings:
    """Return the settings with the given unique name, e.g. `fallback_v7`, whatever their status.

    Raises:
        NotFoundError: if there are none, also if `unique_name` is not of that form.

    """
    return _backend.get(unique_name)


def latest_active(name: str) -> Settings | None:
    """Return the latest active version of the settings with the given name, None if there is none."""
    active = find(name=name, statuses=[SettingsStatus.ACTIVE])
    return max(active, key=lambda s: s.version, default=None)


def create(new: NewSettings, *, archive_previous: bool = False) -> Settings:
    """Create new settings, as the next version of the settings with the same name.

    :param archive_previous: archive the latest active version of the name afterwards; if that
        fails, e.g. as it was archived concurrently, an error naming the new version is raised
        although it exists, and a retry creates yet another version

    Raises:
        AlreadyExistsError: if a concurrent create took the same version or number.
        InvalidInputError: if the runner is unknown or cannot run the software type, the owner
            does not exist or is not active, or the software type differs from that of the
            latest version of the name.

    """
    existing = find(name=new.name, include_deleted=True)
    errors = check_runner_supports_software_type(new.runner_name, new.software_type)
    errors += users.owner_errors(new.owner_email)
    errors += _software_type_errors(new, existing)
    if errors:
        raise InvalidInputError(errors)

    version = max((s.version for s in existing), default=0) + 1
    active = [s for s in existing if s.status == SettingsStatus.ACTIVE]
    previous = max(active, key=lambda s: s.version, default=None)
    # deliberately ignoring potential race condition
    number = count(include_deleted=True) + 1

    try:
        settings = _backend.create(new, number=number, version=version)
    except AlreadyExistsError as e:
        raise AlreadyExistsError(
            f"Settings '{new.name}' were created concurrently. Please retry."
        ) from e
    logging.info(f"Created settings: {new.name=} {version=}")

    if archive_previous and previous:
        try:
            archive(previous.id)
        except (NotFoundError, InvalidInputError, DatabaseError) as e:
            # the new version exists, which a caller must learn: a retry creates yet another one
            partly = f"Created settings '{settings.id}', but archiving '{previous.id}' failed: {e}"
            if isinstance(e, DatabaseError):
                raise type(e)(partly) from e
            raise InvalidInputError([partly]) from e
    return settings


def _software_type_errors(new: NewSettings, existing: list[Settings]) -> list[str]:
    """Return an error if the new version would change the software type of its name."""
    # deleted settings are gone for every client, so they are not revealed by an error
    visible = [s for s in existing if s.status != SettingsStatus.DELETED]
    latest = max(visible, key=lambda s: s.version, default=None)
    # legacy settings have no software type
    if latest is None or latest.software_type in (None, new.software_type):
        return []
    return [
        f"Settings '{new.name}' have software type '{latest.software_type}', which a new "
        "version cannot change. Use another name."
    ]


def archive(unique_name: str) -> None:
    """Archive settings by setting their status to INACTIVE.

    Raises:
        NotFoundError: if there are no such settings, or they are deleted.
        InvalidInputError: if the settings are archived.

    """
    _check_active(get(unique_name))
    _backend.set_status(unique_name, SettingsStatus.INACTIVE)
    logging.info(f"Archived settings: {unique_name=}")


def delete(unique_name: str) -> None:
    """Soft-delete settings by setting their status to DELETED.

    Raises:
        NotFoundError: if there are no such settings, or they are deleted.
        InvalidInputError: if the settings are archived or still assigned to an active project.

    """
    settings = get(unique_name)
    _check_active(settings)
    # check and write are separate steps; a race between concurrent writes is accepted: an assignment made meanwhile points to deleted settings
    project_ids = _backend.assigned_project_ids(unique_name)
    # archiving and deleting a project are final, so its assignments never apply again
    active_ids = sorted(
        p.id for p in projects.find(ids=project_ids, statuses=[ProjectStatus.ACTIVE])
    )
    if active_ids:
        raise InvalidInputError(
            [
                f"Cannot delete settings '{settings.name}' version {settings.version}: "
                f"still assigned to projects {', '.join(active_ids)}"
            ]
        )

    _backend.set_status(unique_name, SettingsStatus.DELETED)
    logging.info(f"Deleted settings: {unique_name=}")


def _check_active(settings: Settings) -> None:
    """Raise unless the settings are active."""
    # deleted settings are gone for every client, so they are not revealed by a different error
    if settings.status == SettingsStatus.DELETED:
        raise NotFoundError(f"No settings {settings.id}")
    # archiving and deleting are final; check and write are separate steps; a race between concurrent writes is accepted
    if settings.status != SettingsStatus.ACTIVE:
        raise InvalidInputError(
            [
                f"Settings '{settings.name}' version {settings.version} are archived, which is final."
            ]
        )
