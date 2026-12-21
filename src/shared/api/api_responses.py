"""Response shapes shared by the APIs (REST API, MCP server)."""

from datetime import datetime
from typing import TYPE_CHECKING, Any, Generic, Self, TypeVar

from pydantic import BaseModel

from shared.domain.metrics import Metrics
from shared.domain.projects import ProjectSettings
from shared.domain.settings import unique_settings_name
from shared.paths.display_paths import get_display_output_path

if TYPE_CHECKING:
    # `shared.api.queries` imports this module
    from shared.api.queries import ProjectWithAssignments, RawFileWithMetrics

OUTPUT_PATH_KEY = "output_path"
SETTINGS_ID_KEY = "settings_id"
CREATED_AT_KEY = "created_at"

# what a client is told about a database failure: the driver's message is not for clients
DATABASE_UNAVAILABLE_DETAIL = "The database is not available."
DATABASE_ERROR_DETAIL = "The database request failed."
METRICS_TYPE_KEY = "type"


def to_metrics_dict(metrics: Metrics) -> dict[str, Any]:
    """Build a metrics response dict.

    It holds the type, the id of the settings the metrics were calculated with, the time they
    were stored, the values, and the output folder as users see it.
    """
    data = {
        METRICS_TYPE_KEY: metrics.type,
        SETTINGS_ID_KEY: unique_settings_name(
            metrics.settings_name, metrics.settings_version
        ),
        CREATED_AT_KEY: metrics.created_at,
        **metrics.values,
    }
    if (output_path := get_display_output_path(metrics)) is not None:
        data[OUTPUT_PATH_KEY] = output_path
    return data


T = TypeVar("T")


class Page(BaseModel, Generic[T]):
    """One page of a list."""

    # number of entries matching the filters, on all pages
    total: int
    offset: int
    limit: int
    data: list[T]

    @classmethod
    def of_all(cls, data: list[T]) -> Self:
        """Build the one page of a list that has no paging: it holds all entries."""
        return cls(total=len(data), offset=0, limit=len(data), data=data)


class DomainResponse(BaseModel):
    """A response built from a domain object."""

    @classmethod
    def of(cls, entity: object, **joined: Any) -> Self:
        """Build and validate the response from the fields of a domain object and the data joined to it.

        Fields of the domain object that the response does not declare are left out.
        """
        return cls.model_validate({**vars(entity), **joined})


class RawFileResponse(DomainResponse):
    """A raw file with its metrics."""

    id: str
    collision_flag: str | None = None
    original_name: str
    instrument_id: str | None = None
    project_id: str | None = None
    status: str | None = None
    status_details: str | None = None
    size: int | None = None
    backup_status: str | None = None
    backup_display_base_path: str | None = None
    s3_upload_path: str | None = None
    instrument_file_status: str | None = None
    created_at: datetime | None = None
    finalized_at: datetime | None = None
    updated_at_: datetime | None = None
    metrics: list[dict[str, Any]] | None = None
    file_info: dict[str, Any] | None = None
    backup_path: str | None = None

    @classmethod
    def of_item(cls, item: "RawFileWithMetrics") -> Self:
        """Build the response of a raw file with the data joined to it."""
        return cls.of(item.raw_file, metrics=item.metrics, backup_path=item.backup_path)


class SettingsAssignmentResponse(DomainResponse):
    """A settings assigned to a project, with the scopes and filters it applies to."""

    id: str
    project_id: str
    settings_id: str  # `<name>_v<version>`
    name: str
    version: int
    scopes: list[str]
    excluded_scopes: list[str]
    raw_file_id_filter: list[str]
    raw_file_id_exclude_filter: list[str]

    @classmethod
    def of_assignment(cls, assignment: ProjectSettings) -> Self:
        """Build the response of an assignment, with its settings as their id, name and version."""
        return cls.of(
            assignment,
            settings_id=assignment.settings.id,
            name=assignment.settings.name,
            version=assignment.settings.version,
        )


class ProjectResponse(DomainResponse):
    """A project with its settings assignments."""

    id: str
    name: str
    description: str | None = None
    status: str
    owner_email: str | None = None
    created_at_: datetime | None = None
    settings: list[SettingsAssignmentResponse]

    @classmethod
    def of_item(cls, item: "ProjectWithAssignments") -> Self:
        """Build the response of a project with its assignments."""
        return cls.of(
            item.project,
            settings=[
                SettingsAssignmentResponse.of_assignment(a) for a in item.assignments
            ],
        )


class SettingsResponse(DomainResponse):
    """A settings entry."""

    id: str  # `<name>_v<version>`
    number: int
    name: str
    version: int
    description: str | None = None
    fasta_file_name: str | None = None
    speclib_file_name: str | None = None
    config_file_name: str | None = None
    config_params: str | None = None
    # optional although the domain requires them: legacy entries have null here
    software_type: str | None = None
    software: str | None = None
    runner_name: str | None = None
    metrics_type: str | None = None
    slurm_cpus_per_task: int | None = None
    slurm_mem: str | None = None
    slurm_time: str | None = None
    slurm_partition: str | None = None
    slurm_nodelist: str | None = None
    slurm_exclude: str | None = None
    num_threads: int | None = None
    status: str
    owner_email: str | None = None
    created_at_: datetime | None = None


class StatusResponse(DomainResponse):
    """Health of an entity (instrument, file system, job) as last reported."""

    id: str
    status: str
    status_details: str | None = None
    free_space_gb: int
    entity_type: str
    updated_at_: datetime


class UserResponse(DomainResponse):
    """A user who can own projects and settings."""

    email: str
    initials: str
