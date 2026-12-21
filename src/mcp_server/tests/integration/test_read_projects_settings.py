"""Integration tests of the tools reading projects and settings, with the REST API as reference."""

from collections.abc import Callable
from typing import Any

import httpx
import pytest

from mcp_server.tests.reference import without_nulls

ToolCall = Callable[[str, dict[str, Any]], tuple[bool, Any]]

# of shared/tests/integration_seed.py
SEED_PROJECT_ID = "SEEDACTIVE"
MCP_DEFAULT_LIMIT = 20
MCP_MAX_LIMIT = 100


def _rest_page(rest: httpx.Client, path: str, **params: Any) -> dict[str, Any]:
    response = rest.get(path, params=params)
    response.raise_for_status()
    # a tool leaves out the fields without a value
    return without_nulls(response.json())


@pytest.mark.parametrize(
    ("tool", "path"), [("get_projects", "/projects/"), ("get_settings", "/settings/")]
)
def test_default_page_equals_rest(
    rest: httpx.Client, call_tool: ToolCall, tool: str, path: str
) -> None:
    """Without arguments a tool returns what REST returns for the first 20 entries."""
    failed, result = call_tool(tool, {})

    assert not failed, result
    assert result == _rest_page(rest, path, limit=MCP_DEFAULT_LIMIT)
    assert result["data"]


@pytest.mark.parametrize(
    ("tool", "path"), [("get_projects", "/projects/"), ("get_settings", "/settings/")]
)
def test_second_page_equals_rest(
    rest: httpx.Client, call_tool: ToolCall, tool: str, path: str
) -> None:
    """Limit and offset select the same entries as in REST."""
    failed, result = call_tool(tool, {"limit": 1, "offset": 1})

    assert not failed, result
    assert result == _rest_page(rest, path, limit=1, offset=1)
    assert len(result["data"]) == 1


def test_project_by_id_equals_rest(rest: httpx.Client, call_tool: ToolCall) -> None:
    """The project filter returns the one project, with its assignments and their ids."""
    failed, result = call_tool("get_projects", {"project_id": SEED_PROJECT_ID})

    assert not failed, result
    assert result["data"] == [_rest_page(rest, f"/projects/{SEED_PROJECT_ID}")]
    assert all(assignment["id"] for assignment in result["data"][0]["settings"])
    assert result["data"][0]["settings"]


def test_settings_by_name_and_by_id_equal_rest(
    rest: httpx.Client, call_tool: ToolCall
) -> None:
    """The name filter lists the versions of a name; each is also found by its id."""
    some_settings = _rest_page(rest, "/settings/", limit=1)["data"][0]

    failed, by_name = call_tool("get_settings", {"name": some_settings["name"]})

    assert not failed, by_name
    assert by_name == _rest_page(
        rest, "/settings/", name=some_settings["name"], limit=MCP_DEFAULT_LIMIT
    )

    failed, by_id = call_tool(
        "get_settings_by_id", {"settings_id": some_settings["id"]}
    )

    assert not failed, by_id
    assert by_id == _rest_page(rest, f"/settings/{some_settings['id']}")


@pytest.mark.parametrize("settings_id", ["no_such_settings_v1", "not-a-settings-id"])
def test_unknown_settings_id_fails_with_the_message_of_rest(
    rest: httpx.Client, call_tool: ToolCall, settings_id: str
) -> None:
    """Where REST answers 404, the tool fails with the same message."""
    failed, error = call_tool("get_settings_by_id", {"settings_id": settings_id})

    response = rest.get(f"/settings/{settings_id}")
    assert response.status_code == httpx.codes.NOT_FOUND
    assert failed
    assert (
        error == f"Error executing tool get_settings_by_id: {response.json()['detail']}"
    )


@pytest.mark.parametrize("tool", ["get_projects", "get_settings"])
def test_page_larger_than_the_maximum_is_refused(
    call_tool: ToolCall, tool: str
) -> None:
    """No list tool returns more than 100 entries."""
    failed, error = call_tool(tool, {"limit": MCP_MAX_LIMIT + 1})

    assert failed
    assert "limit" in error
