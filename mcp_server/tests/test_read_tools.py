"""Tests of the tools reading projects and settings, over the MCP protocol."""

from collections.abc import Iterator
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from mcp_server.read_tools import DEFAULT_LIMIT, MAX_LIMIT
from mcp_server.tests.protocol_client import call_tool
from shared.domain.errors import NotFoundError
from shared.domain.settings import SettingsStatus
from shared.tests.factories import project, project_settings, settings

TOTAL = 7


@pytest.fixture
def mock_projects() -> Iterator[dict[str, MagicMock]]:
    """The queries of the project tool: project `P1` with one assignment, of several projects in all."""
    with (
        patch("shared.db.projects.find", return_value=[project()]) as find,
        patch("shared.db.projects.count", return_value=TOTAL) as count,
        patch(
            "shared.db.project_settings.find", return_value=[project_settings()]
        ) as find_assignments,
    ):
        yield {"find": find, "count": count, "find_assignments": find_assignments}


@pytest.fixture
def mock_settings() -> Iterator[dict[str, MagicMock]]:
    """The queries of the settings tools: `fallback_v7`, of several settings in all."""
    with (
        patch("shared.db.settings.find", return_value=[settings()]) as find,
        patch("shared.db.settings.count", return_value=TOTAL) as count,
        patch("shared.db.settings.get", return_value=settings()) as get,
    ):
        yield {"find": find, "count": count, "get": get}


def test_get_projects_returns_a_page_with_assignments(
    mock_projects: dict[str, MagicMock],
) -> None:
    """Test that a call without arguments returns the first page, each project with its assignments and their ids."""
    failed, result = call_tool("get_projects", {})

    assert not failed, result
    assert (result["total"], result["offset"], result["limit"]) == (
        TOTAL,
        0,
        DEFAULT_LIMIT,
    )
    assert result["data"] == [
        {
            "id": "P1",
            "name": "Project 1",
            "description": "desc",
            "status": "active",
            "owner_email": None,
            "created_at_": "2024-01-01T12:00:00Z",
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
    ]
    mock_projects["find"].assert_called_once_with(
        ids=None, limit=DEFAULT_LIMIT, offset=0
    )
    mock_projects["find_assignments"].assert_called_once_with(["P1"])


def test_get_projects_passes_filter_and_page(
    mock_projects: dict[str, MagicMock],
) -> None:
    """Test that the project id and the page reach the queries."""
    failed, result = call_tool(
        "get_projects", {"project_id": "P1", "limit": MAX_LIMIT, "offset": 40}
    )

    assert not failed, result
    assert (result["offset"], result["limit"]) == (40, MAX_LIMIT)
    mock_projects["find"].assert_called_once_with(
        ids=["P1"], limit=MAX_LIMIT, offset=40
    )
    mock_projects["count"].assert_called_once_with(ids=["P1"])


@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        ("get_projects", {"limit": MAX_LIMIT + 1}),
        ("get_projects", {"limit": 0}),
        ("get_projects", {"offset": -1}),
        ("get_settings", {"limit": MAX_LIMIT + 1}),
        ("get_settings", {"limit": 0}),
    ],
)
def test_page_out_of_bounds_is_a_tool_error(
    mock_projects: dict[str, MagicMock],
    mock_settings: dict[str, MagicMock],
    tool: str,
    arguments: dict[str, Any],
) -> None:
    """Test that no list tool returns more than the maximum page, or accepts a senseless page."""
    failed, error = call_tool(tool, arguments)

    assert failed
    assert next(iter(arguments)) in error
    mock_projects["find"].assert_not_called()
    mock_settings["find"].assert_not_called()


def test_get_settings_returns_a_page(mock_settings: dict[str, MagicMock]) -> None:
    """Test that the versions of a name are returned as a page of settings."""
    failed, result = call_tool("get_settings", {"name": "fallback", "limit": 5})

    assert not failed, result
    assert (result["total"], result["offset"], result["limit"]) == (TOTAL, 0, 5)
    assert [(s["id"], s["name"], s["version"]) for s in result["data"]] == [
        ("fallback_v7", "fallback", 7)
    ]
    assert result["data"][0]["created_at_"] == "2024-01-01T12:00:00Z"
    mock_settings["find"].assert_called_once_with(name="fallback", limit=5, offset=0)
    mock_settings["count"].assert_called_once_with(name="fallback")


def test_get_settings_by_id(mock_settings: dict[str, MagicMock]) -> None:
    """Test that settings are returned by their unique name."""
    failed, result = call_tool("get_settings_by_id", {"settings_id": "fallback_v7"})

    assert not failed, result
    assert (result["id"], result["software_type"]) == ("fallback_v7", "alphadia")
    mock_settings["get"].assert_called_once_with("fallback_v7")


@pytest.mark.parametrize(
    ("stored", "message"),
    [
        (NotFoundError("No settings nosuch_v1"), "No settings nosuch_v1"),
        # deleted settings are not revealed
        (settings(status=SettingsStatus.DELETED), "No settings fallback_v7"),
    ],
)
def test_get_settings_by_unknown_id_is_a_tool_error(
    mock_settings: dict[str, MagicMock], stored: Any, message: str
) -> None:
    """Test that missing and deleted settings are reported alike, with the message of the query."""
    if isinstance(stored, Exception):
        mock_settings["get"].side_effect = stored
    else:
        mock_settings["get"].return_value = stored

    failed, error = call_tool("get_settings_by_id", {"settings_id": "fallback_v7"})

    assert failed
    assert error == f"Error executing tool get_settings_by_id: {message}"
