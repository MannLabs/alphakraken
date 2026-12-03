"""Integration tests of the project writes of the MCP server: effects and errors are compared with the REST API."""

from collections.abc import Callable
from typing import Any

import httpx
import pytest

from mcp_server.tests.reference import without_nulls
from shared.domain.projects import ProjectStatus

ToolCallWithHeaders = Callable[[str, dict[str, Any], dict[str, str]], tuple[bool, Any]]

FALLBACK_PROJECT_ID = "_FALLBACK"
INVALID_API_KEY_MESSAGE = "Invalid or missing API key"


def _new_project(project_id: str, **fields: Any) -> dict[str, Any]:
    return {"project_id": project_id, "name": f"integration {project_id}", **fields}


def _tool_error(tool: str, rest_response: httpx.Response) -> str:
    """Return the tool error that corresponds to an error response of REST."""
    detail = rest_response.json()["detail"]
    message = "; ".join(detail) if isinstance(detail, list) else detail
    return f"Error executing tool {tool}: {message}"


def test_create_project_is_readable_over_rest(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    unique_id: str,
) -> None:
    """A created project is returned as REST returns it afterwards."""
    failed, created = call_tool_with_headers(
        "create_project",
        {"new": _new_project(unique_id, description="created by a test")},
        mcp_key_headers,
    )

    assert not failed, created
    assert created == without_nulls(rest.get(f"/projects/{unique_id}").json())
    assert (created["id"], created["status"], created["settings"]) == (
        unique_id,
        "active",
        [],
    )


def test_create_project_twice_fails_as_in_rest(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    unique_id: str,
) -> None:
    """A project id in use is refused with the message of the REST conflict."""
    new = _new_project(unique_id)
    call_tool_with_headers("create_project", {"new": new}, mcp_key_headers)

    failed, error = call_tool_with_headers(
        "create_project", {"new": new}, mcp_key_headers
    )

    conflict = rest.post("/projects/", json=new, headers=rest_key_headers)
    assert conflict.status_code == httpx.codes.CONFLICT
    assert failed
    assert error == _tool_error("create_project", conflict)


@pytest.mark.parametrize(
    "new",
    [
        # refused by the rules of the database layer
        _new_project(FALLBACK_PROJECT_ID),
        _new_project("ITOWNER", owner_email="nobody@example.org"),
    ],
)
def test_create_project_refused_by_a_rule_fails_as_in_rest(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    new: dict[str, Any],
) -> None:
    """What REST refuses with 422 fails with the same messages, and nothing is written."""
    failed, error = call_tool_with_headers(
        "create_project", {"new": new}, mcp_key_headers
    )

    refused = rest.post("/projects/", json=new, headers=rest_key_headers)
    assert refused.status_code == httpx.codes.UNPROCESSABLE_ENTITY
    assert failed
    assert error == _tool_error("create_project", refused)
    if new["project_id"] != FALLBACK_PROJECT_ID:
        assert (
            rest.get(f"/projects/{new['project_id']}").status_code
            == httpx.codes.NOT_FOUND
        )


@pytest.mark.parametrize(
    "fields",
    [
        {"project_id": "it"},
        {"name": ""},
        {"descriptio": "misspelled"},
        {"project_id": "1234", "name": " "},
    ],
)
def test_create_project_with_invalid_fields_names_what_rest_names(  # noqa: PLR0913
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    unique_id: str,
    fields: dict[str, Any],
) -> None:
    """Every field and message of the REST 422 is in the tool error; nothing is written."""
    new = {**_new_project(unique_id), **fields}

    failed, error = call_tool_with_headers(
        "create_project", {"new": new}, mcp_key_headers
    )

    refused = rest.post("/projects/", json=new, headers=rest_key_headers)
    assert refused.status_code == httpx.codes.UNPROCESSABLE_ENTITY
    assert failed
    for entry in refused.json()["detail"]:
        field, message = entry.split(": ", 1)
        assert f"new.{field}" in error
        assert message in error
    assert (
        rest.get(f"/projects/{new['project_id']}").status_code == httpx.codes.NOT_FOUND
    )


def test_archive_project(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    unique_id: str,
) -> None:
    """An archived project has the status archived in REST; archiving it again fails as in REST."""
    call_tool_with_headers(
        "create_project", {"new": _new_project(unique_id)}, mcp_key_headers
    )

    failed, result = call_tool_with_headers(
        "archive_project", {"project_id": unique_id}, mcp_key_headers
    )

    assert not failed, result
    assert rest.get(f"/projects/{unique_id}").json()["status"] == ProjectStatus.INACTIVE

    failed, error = call_tool_with_headers(
        "archive_project", {"project_id": unique_id}, mcp_key_headers
    )

    refused = rest.post(f"/projects/{unique_id}/archive", headers=rest_key_headers)
    assert refused.status_code == httpx.codes.UNPROCESSABLE_ENTITY
    assert failed
    assert error == _tool_error("archive_project", refused)


def test_delete_project(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    unique_id: str,
) -> None:
    """A deleted project is gone in REST; deleting it again fails as in REST, like an unknown one."""
    call_tool_with_headers(
        "create_project", {"new": _new_project(unique_id)}, mcp_key_headers
    )

    failed, result = call_tool_with_headers(
        "delete_project", {"project_id": unique_id}, mcp_key_headers
    )

    assert not failed, result
    assert rest.get(f"/projects/{unique_id}").status_code == httpx.codes.NOT_FOUND

    failed, error = call_tool_with_headers(
        "delete_project", {"project_id": unique_id}, mcp_key_headers
    )

    missing = rest.delete(f"/projects/{unique_id}", headers=rest_key_headers)
    assert missing.status_code == httpx.codes.NOT_FOUND
    assert failed
    assert error == _tool_error("delete_project", missing)


@pytest.mark.parametrize("tool", ["archive_project", "delete_project"])
def test_fallback_project_cannot_be_archived_or_deleted(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    tool: str,
) -> None:
    """The fallback project stays as it is."""
    failed, error = call_tool_with_headers(
        tool, {"project_id": FALLBACK_PROJECT_ID}, mcp_key_headers
    )

    assert failed
    assert FALLBACK_PROJECT_ID in error
    assert rest.get(f"/projects/{FALLBACK_PROJECT_ID}").json()["status"] == "active"


@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong-key"}])
def test_project_writes_without_key_write_nothing(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    unique_id: str,
    headers: dict[str, str],
) -> None:
    """Without the key a project is neither created nor changed."""
    failed, error = call_tool_with_headers(
        "create_project", {"new": _new_project(unique_id)}, headers
    )

    assert failed
    assert error == INVALID_API_KEY_MESSAGE
    assert rest.get(f"/projects/{unique_id}").status_code == httpx.codes.NOT_FOUND
