"""Tests for the routes of the REST API."""

import logging
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest
from fastapi import status
from fastapi.testclient import TestClient

from rest_api.main import app
from shared.api.api_responses import DATABASE_ERROR_DETAIL, DATABASE_UNAVAILABLE_DETAIL
from shared.api.queries import ProjectWithAssignments, RawFileWithMetrics
from shared.db.raw_files import RawFileFilter
from shared.domain.errors import DatabaseError, DatabaseUnavailableError, NotFoundError
from tests.shared.factories import project, project_settings, raw_file, settings

client = TestClient(app)

SOME_TIME_JSON = "2024-01-01T12:00:00Z"

PROJECT = ProjectWithAssignments(project(), [project_settings()])
PROJECT_JSON = {
    "id": "P1",
    "name": "Project 1",
    "description": "desc",
    "status": "active",
    "owner_email": None,
    "created_at_": SOME_TIME_JSON,
    "settings": [
        {
            "id": "assignment1",
            "project_id": "P1",
            "settings_id": "fallback_v7",
            "name": "fallback",
            "version": 7,
            "scopes": ["*"],
            "excluded_scopes": [],
            "raw_file_id_filter": [],
            "raw_file_id_exclude_filter": [],
        }
    ],
}

SETTINGS = settings(fasta_file_name="human.fasta", owner_email="masc@example.org")
SETTINGS_JSON = {
    "id": "fallback_v7",
    "number": 1,
    "name": "fallback",
    "version": 7,
    "description": None,
    "fasta_file_name": "human.fasta",
    "speclib_file_name": None,
    "config_file_name": None,
    "config_params": None,
    "software_type": "alphadia",
    "software": "alphadia-1.0",
    "runner_name": "slurm",
    "metrics_type": "alphadia",
    "slurm_cpus_per_task": 1,
    "slurm_mem": "",
    "slurm_time": "",
    "slurm_partition": None,
    "slurm_nodelist": None,
    "slurm_exclude": None,
    "num_threads": 1,
    "status": "active",
    "owner_email": "masc@example.org",
    "created_at_": SOME_TIME_JSON,
}

RAW_FILE_JSON = {
    "id": "file.raw",
    "collision_flag": None,
    "original_name": "file.raw",
    "instrument_id": "inst1",
    "project_id": "_FALLBACK",
    "status": "done",
    "status_details": None,
    "size": 1024,
    "backup_status": None,
    "backup_display_base_path": None,
    "s3_upload_path": None,
    "instrument_file_status": "n/a",
    "created_at": SOME_TIME_JSON,
    "finalized_at": None,
    "updated_at_": SOME_TIME_JSON,
    "metrics": None,
    "file_info": None,
    "backup_path": "/backup/f1",
}


@patch("rest_api.routers.raw_files.get_raw_files_with_metrics", return_value=([], 0))
def test_list_raw_files_with_empty_status_is_not_filtered(
    mock_get_raw_files: MagicMock,
) -> None:
    """An empty status is no filter, where it would match no raw file."""
    response = client.get("/raw_files/?status=")

    assert response.status_code == status.HTTP_200_OK
    assert mock_get_raw_files.call_args.args[0] == RawFileFilter()


@patch("rest_api.routers.raw_files.get_raw_files_with_metrics")
def test_list_raw_files_without_joined_data(mock_get_raw_files: MagicMock) -> None:
    """The query parameters become filter and page; every declared field is present, null when unset or not requested."""
    mock_get_raw_files.return_value = (
        [RawFileWithMetrics(raw_file(), metrics=None, backup_path="/backup/f1")],
        1,
    )

    response = client.get(
        "/raw_files/",
        params={
            "instrument_id": "inst1",
            "name_contains": "F",
            "project_id": "P1",
            "status": ["error", "quanting_failed"],
            "date_from": "2025-01-02T03:04:05Z",
            "date_to": "2025-01-03T03:04:05Z",
            "limit": 10,
            "offset": 20,
            "include_metrics": False,
        },
    )

    assert response.status_code == status.HTTP_200_OK
    assert response.json() == {
        "total": 1,
        "offset": 20,
        "limit": 10,
        "data": [RAW_FILE_JSON],
    }
    mock_get_raw_files.assert_called_once_with(
        RawFileFilter(
            instrument_id="inst1",
            name_contains="F",
            project_id="P1",
            statuses=["error", "quanting_failed"],
            created_after=datetime(2025, 1, 2, 3, 4, 5, tzinfo=UTC),
            created_before=datetime(2025, 1, 3, 3, 4, 5, tzinfo=UTC),
        ),
        limit=10,
        offset=20,
        include_metrics=False,
        include_file_info=False,
    )


@patch("rest_api.routers.raw_files.get_raw_files_with_metrics")
def test_list_raw_files_with_joined_data(mock_get_raw_files: MagicMock) -> None:
    """Metrics, file info and backup path are returned with the raw file."""
    mock_get_raw_files.return_value = (
        [
            RawFileWithMetrics(
                raw_file(file_info={"a.raw": (1.0, "hash")}),
                metrics=[{"type": "alphadia", "proteins": 5000}],
                backup_path="/backup/f1",
            )
        ],
        1,
    )

    response = client.get("/raw_files/", params={"include_file_info": True})

    assert response.json()["data"] == [
        {
            **RAW_FILE_JSON,
            "metrics": [{"type": "alphadia", "proteins": 5000}],
            "file_info": {"a.raw": [1.0, "hash"]},
            "backup_path": "/backup/f1",
        }
    ]


@patch("rest_api.routers.projects.get_projects")
def test_list_projects(mock_get_projects: MagicMock) -> None:
    """The list is wrapped in the pagination envelope and filters are passed on."""
    mock_get_projects.return_value = ([PROJECT], 1)

    response = client.get("/projects/", params={"project_id": "P1", "limit": 5})

    assert response.status_code == status.HTTP_200_OK
    assert response.json() == {
        "total": 1,
        "offset": 0,
        "limit": 5,
        "data": [PROJECT_JSON],
    }
    mock_get_projects.assert_called_once_with(project_id="P1", limit=5, offset=0)


@pytest.mark.parametrize("path", ["/raw_files/", "/projects/", "/settings/"])
@pytest.mark.parametrize("params", [{"limit": 0}, {"limit": 1001}, {"offset": -1}])
def test_lists_reject_invalid_pagination(path: str, params: dict[str, int]) -> None:
    """Pagination bounds are validated."""
    response = client.get(path, params=params)

    assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT


@patch("rest_api.routers.projects.get_project")
def test_read_project(mock_get_project: MagicMock) -> None:
    """A single project is returned by ID."""
    mock_get_project.return_value = PROJECT

    response = client.get("/projects/P1")

    assert response.status_code == status.HTTP_200_OK
    assert response.json() == PROJECT_JSON
    mock_get_project.assert_called_once_with("P1")


@pytest.mark.parametrize(
    ("error", "expected_status", "expected_detail"),
    [
        (
            DatabaseUnavailableError("mongodb-service:27017: timed out"),
            status.HTTP_503_SERVICE_UNAVAILABLE,
            DATABASE_UNAVAILABLE_DETAIL,
        ),
        (
            DatabaseError("not authorized on krakendb"),
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            DATABASE_ERROR_DETAIL,
        ),
    ],
)
@patch("rest_api.routers.projects.get_project")
def test_database_failure_is_json_without_the_driver_message(
    mock_get_project: MagicMock,
    error: DatabaseError,
    expected_status: int,
    expected_detail: str,
) -> None:
    """A database failure gives a JSON error that does not carry the driver's message."""
    mock_get_project.side_effect = error

    response = client.get("/projects/P1")

    assert response.status_code == expected_status
    assert response.json() == {"detail": expected_detail}


@patch(
    "rest_api.routers.projects.get_project",
    side_effect=NotFoundError("No project nope"),
)
def test_read_project_not_found(mock_get_project: MagicMock) -> None:
    """Unknown project IDs yield 404 with the message of the error."""
    response = client.get("/projects/nope")

    assert response.status_code == status.HTTP_404_NOT_FOUND
    assert response.json() == {"detail": "No project nope"}
    mock_get_project.assert_called_once_with("nope")


@patch("rest_api.routers.settings.get_settings")
def test_list_settings(mock_get_settings: MagicMock) -> None:
    """The list is wrapped in the pagination envelope and filters are passed on."""
    mock_get_settings.return_value = ([SETTINGS], 1)

    response = client.get("/settings/", params={"name": "fallback", "offset": 2})

    assert response.status_code == status.HTTP_200_OK
    assert response.json() == {
        "total": 1,
        "offset": 2,
        "limit": 100,
        "data": [SETTINGS_JSON],
    }
    mock_get_settings.assert_called_once_with(name="fallback", limit=100, offset=2)


@patch("rest_api.routers.settings.get_settings_by_unique_name")
def test_read_settings(mock_get_settings_by_unique_name: MagicMock) -> None:
    """A single settings entry is returned by ID."""
    mock_get_settings_by_unique_name.return_value = SETTINGS

    response = client.get("/settings/fallback_v7")

    assert response.status_code == status.HTTP_200_OK
    assert response.json() == SETTINGS_JSON


@patch(
    "rest_api.routers.settings.get_settings_by_unique_name",
    side_effect=NotFoundError("No settings nope"),
)
def test_read_settings_not_found(mock_get_settings_by_unique_name: MagicMock) -> None:
    """Unknown settings IDs yield 404 with the message of the error."""
    response = client.get("/settings/nope")

    assert response.status_code == status.HTTP_404_NOT_FOUND
    assert response.json() == {"detail": "No settings nope"}
    mock_get_settings_by_unique_name.assert_called_once_with("nope")


def test_app_logs_from_info_level_once_started(monkeypatch: pytest.MonkeyPatch) -> None:
    """The write log lines of the database layer, logged at INFO, are not dropped by the served app."""
    root = logging.getLogger()
    monkeypatch.setattr(root, "handlers", list(root.handlers))
    monkeypatch.setattr(root, "level", logging.WARNING)

    with TestClient(app):
        assert root.getEffectiveLevel() == logging.INFO
