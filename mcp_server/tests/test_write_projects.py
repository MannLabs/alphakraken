"""Tests of the tools writing projects, over the MCP protocol."""

from collections.abc import Iterator
from unittest.mock import MagicMock, patch

import pytest
from mcp.server.mcpserver import MCPServer

from mcp_server.tests.conftest import BEARER
from mcp_server.tests.protocol_client import call_tool_over_http
from shared.api_keys import INVALID_API_KEY_MESSAGE
from shared.domain.errors import AlreadyExistsError, InvalidInputError, NotFoundError
from shared.domain.projects import NewProject
from shared.queries import ProjectWithAssignments
from shared.tests.factories import project

NEW_PROJECT = {
    "project_id": "P123",
    "name": "Project 1",
    "description": "desc",
    "owner_email": "masc@example.org",
}


@pytest.fixture
def mock_add() -> Iterator[MagicMock]:
    """The write function, and the read of the project it stored."""
    stored = ProjectWithAssignments(
        project(id="P123", name="stored name", owner_email="stored@example.org"), []
    )
    with (
        patch("shared.db.projects.add") as add,
        patch("shared.queries.get_project", return_value=stored),
    ):
        yield add


def test_create_project(write_server: MCPServer, mock_add: MagicMock) -> None:
    """A project is added as the validated argument, never the fallback, and returned as stored."""
    failed, result = call_tool_over_http(
        "create_project", {"new": NEW_PROJECT}, BEARER, write_server
    )

    assert not failed, result
    assert result == {
        "id": "P123",
        "name": "stored name",
        "description": "desc",
        "status": "active",
        "owner_email": "stored@example.org",
        "created_at_": "2024-01-01T12:00:00Z",
        "settings": [],
    }
    mock_add.assert_called_once_with(NewProject(**NEW_PROJECT), allow_fallback=False)


def test_create_project_misspelled_key(
    write_server: MCPServer, mock_add: MagicMock
) -> None:
    """A misspelled key is rejected with its name, not dropped."""
    failed, error = call_tool_over_http(
        "create_project",
        {"new": {**NEW_PROJECT, "descriptio": "x"}},
        BEARER,
        write_server,
    )

    assert failed
    assert "new.descriptio" in error
    assert "Extra inputs are not permitted" in error
    mock_add.assert_not_called()


def test_create_project_invalid_fields(
    write_server: MCPServer, mock_add: MagicMock
) -> None:
    """Every invalid field is named with its message, so the caller can correct the call."""
    failed, error = call_tool_over_http(
        "create_project",
        {"new": {"project_id": "p1", "name": " "}},
        BEARER,
        write_server,
    )

    assert failed
    assert "new.project_id" in error
    assert "String should have at least 4 characters" in error
    assert "new.name" in error
    assert "is required." in error
    mock_add.assert_not_called()


@pytest.mark.parametrize(
    ("raised", "message"),
    [
        (
            AlreadyExistsError("Project 'P123' already exists."),
            "Project 'P123' already exists.",
        ),
        (
            InvalidInputError(["User 'a@b.de' does not exist.", "second"]),
            "User 'a@b.de' does not exist.; second",
        ),
    ],
)
def test_create_project_reports_the_errors_of_the_write(
    write_server: MCPServer, mock_add: MagicMock, raised: Exception, message: str
) -> None:
    """The errors of the write function reach the caller with their message."""
    mock_add.side_effect = raised

    failed, error = call_tool_over_http(
        "create_project", {"new": NEW_PROJECT}, BEARER, write_server
    )

    assert failed
    assert error == f"Error executing tool create_project: {message}"


@pytest.mark.parametrize(
    ("tool", "write", "confirmation"),
    [
        ("archive_project", "shared.db.projects.archive", "Archived project P123."),
        ("delete_project", "shared.db.projects.delete", "Deleted project P123."),
    ],
)
def test_archive_and_delete_project(
    write_server: MCPServer, tool: str, write: str, confirmation: str
) -> None:
    """The project is passed to the write function, which is confirmed."""
    with patch(write) as mock_write:
        failed, result = call_tool_over_http(
            tool, {"project_id": "P123"}, BEARER, write_server
        )

    assert not failed, result
    assert result == confirmation
    mock_write.assert_called_once_with("P123")


@pytest.mark.parametrize(
    ("tool", "write"),
    [
        ("archive_project", "shared.db.projects.archive"),
        ("delete_project", "shared.db.projects.delete"),
    ],
)
@pytest.mark.parametrize(
    ("raised", "message"),
    [
        (NotFoundError("No project P123"), "No project P123"),
        (
            InvalidInputError(
                ["Cannot set project 'P123' from 'inactive' to 'deleted'."]
            ),
            "Cannot set project 'P123' from 'inactive' to 'deleted'.",
        ),
    ],
)
def test_archive_and_delete_project_report_errors(
    write_server: MCPServer, tool: str, write: str, raised: Exception, message: str
) -> None:
    """A missing project and a refused status change are reported with their message."""
    with patch(write, side_effect=raised):
        failed, error = call_tool_over_http(
            tool, {"project_id": "P123"}, BEARER, write_server
        )

    assert failed
    assert error == f"Error executing tool {tool}: {message}"


@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        ("create_project", {"new": NEW_PROJECT}),
        # refused before the arguments are looked at
        ("create_project", {"new": {"nonsense": True}}),
        ("archive_project", {"project_id": "P123"}),
        ("delete_project", {"project_id": "P123"}),
    ],
)
@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong-key"}])
def test_project_writes_need_the_key(
    write_server: MCPServer,
    tool: str,
    arguments: dict,
    headers: dict[str, str],
) -> None:
    """Without the key no project write runs."""
    # the database is not patched: a call that got past the check would fail differently
    failed, error = call_tool_over_http(tool, arguments, headers, write_server)

    assert failed
    assert error == INVALID_API_KEY_MESSAGE
