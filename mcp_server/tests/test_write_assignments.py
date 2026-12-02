"""Tests of the tools writing assignments of settings to projects, over the MCP protocol."""

from collections.abc import Iterator
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from mcp.server.mcpserver import MCPServer

from mcp_server.tests.conftest import BEARER
from mcp_server.tests.protocol_client import call_tool_over_http
from shared.api_keys import INVALID_API_KEY_MESSAGE
from shared.domain.errors import InvalidInputError, NotFoundError
from shared.domain.projects import NewAssignment
from shared.tests.factories import project_settings

NEW_ASSIGNMENT: dict[str, Any] = {
    "project_id": "P1",
    "settings_id": "fallback_v7",
    "scopes": ["astral1"],
    "excluded_scopes": [],
    "raw_file_id_filter": ["hela"],
    "raw_file_id_exclude_filter": ["blank"],
}
STORED = {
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


@pytest.fixture
def mock_assign() -> Iterator[MagicMock]:
    """The write function, returning the assignment as stored."""
    with patch(
        "shared.db.project_settings.assign", return_value=project_settings()
    ) as assign:
        yield assign


def test_create_assignment(write_server: MCPServer, mock_assign: MagicMock) -> None:
    """An assignment is created from the validated argument, never for the fallback project, and returned as stored."""
    failed, result = call_tool_over_http(
        "create_assignment", {"new": NEW_ASSIGNMENT}, BEARER, write_server
    )

    assert not failed, result
    assert result == STORED
    mock_assign.assert_called_once_with(
        NewAssignment(**NEW_ASSIGNMENT), allow_fallback=False
    )


@pytest.mark.parametrize(
    ("new", "named"),
    [
        # a misspelled optional-looking key must not fall back to "nothing excluded"
        (
            {**NEW_ASSIGNMENT, "excluded_scope": ["astral2"]},
            ["new.excluded_scope", "Extra inputs are not permitted"],
        ),
        # no list has a default
        (
            {k: v for k, v in NEW_ASSIGNMENT.items() if k != "excluded_scopes"},
            ["new.excluded_scopes", "Field required"],
        ),
        (
            {**NEW_ASSIGNMENT, "scopes": []},
            ["new.scopes", "At least one scope is required"],
        ),
        (
            {**NEW_ASSIGNMENT, "raw_file_id_filter": ["a_blank_b"]},
            ["always match an exclude filter"],
        ),
    ],
)
def test_create_assignment_invalid_argument(
    write_server: MCPServer,
    mock_assign: MagicMock,
    new: dict[str, Any],
    named: list[str],
) -> None:
    """A misspelled key, a missing list and every invalid field are named; nothing is assigned."""
    failed, error = call_tool_over_http(
        "create_assignment", {"new": new}, BEARER, write_server
    )

    assert failed
    for text in named:
        assert text in error
    mock_assign.assert_not_called()


def test_create_assignment_reports_all_violations_of_the_write(
    write_server: MCPServer, mock_assign: MagicMock
) -> None:
    """All violations found by the write function reach the caller."""
    mock_assign.side_effect = InvalidInputError(["unknown scope", "unknown settings"])

    failed, error = call_tool_over_http(
        "create_assignment", {"new": NEW_ASSIGNMENT}, BEARER, write_server
    )

    assert failed
    assert error == (
        "Error executing tool create_assignment: unknown scope; unknown settings"
    )


def test_update_assignment_to_latest(write_server: MCPServer) -> None:
    """The assignment is updated, never one of the fallback project, and returned as stored."""
    with patch(
        "shared.db.project_settings.update_to_latest", return_value=project_settings()
    ) as mock_update:
        failed, result = call_tool_over_http(
            "update_assignment_to_latest",
            {"assignment_id": "assignment1"},
            BEARER,
            write_server,
        )

    assert not failed, result
    assert result == STORED
    mock_update.assert_called_once_with("assignment1", allow_fallback=False)


def test_delete_assignment(write_server: MCPServer) -> None:
    """The assignment is removed, never one of the fallback project, and the removal confirmed."""
    with patch("shared.db.project_settings.unassign") as mock_unassign:
        failed, result = call_tool_over_http(
            "delete_assignment", {"assignment_id": "assignment1"}, BEARER, write_server
        )

    assert not failed, result
    assert result == "Deleted assignment assignment1."
    mock_unassign.assert_called_once_with("assignment1", allow_fallback=False)


@pytest.mark.parametrize(
    ("tool", "write"),
    [
        ("update_assignment_to_latest", "shared.db.project_settings.update_to_latest"),
        ("delete_assignment", "shared.db.project_settings.unassign"),
    ],
)
@pytest.mark.parametrize(
    ("raised", "message"),
    [
        (NotFoundError("No assignment assignment1"), "No assignment assignment1"),
        (
            InvalidInputError(["Project 'P1' is not active (status 'inactive')."]),
            "Project 'P1' is not active (status 'inactive').",
        ),
    ],
)
def test_assignment_writes_by_id_report_errors(
    write_server: MCPServer, tool: str, write: str, raised: Exception, message: str
) -> None:
    """A missing assignment and a refused change are reported with their message."""
    with patch(write, side_effect=raised):
        failed, error = call_tool_over_http(
            tool, {"assignment_id": "assignment1"}, BEARER, write_server
        )

    assert failed
    assert error == f"Error executing tool {tool}: {message}"


@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        ("create_assignment", {"new": NEW_ASSIGNMENT}),
        ("update_assignment_to_latest", {"assignment_id": "assignment1"}),
        ("delete_assignment", {"assignment_id": "assignment1"}),
    ],
)
def test_assignment_writes_need_the_key(
    write_server: MCPServer, tool: str, arguments: dict[str, Any]
) -> None:
    """Without the key no assignment write runs."""
    # the database is not patched: a call that got past the check would fail differently
    failed, error = call_tool_over_http(tool, arguments, {}, write_server)

    assert failed
    assert error == INVALID_API_KEY_MESSAGE
