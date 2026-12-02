"""Integration tests of the assignment writes of the MCP server: effects and errors are compared with the REST API.

The whole chain runs over MCP: create a project and settings, assign, update to the latest version, unassign.
"""

from collections.abc import Callable
from typing import Any

import httpx
import pytest

ToolCallWithHeaders = Callable[[str, dict[str, Any], dict[str, str]], tuple[bool, Any]]
KeyedToolCall = Callable[[str, dict[str, Any]], Any]

FALLBACK_PROJECT_ID = "_FALLBACK"
# well-formed, but of no assignment
UNKNOWN_ASSIGNMENT_ID = "0123456789abcdef01234567"
INVALID_API_KEY_MESSAGE = "Invalid or missing API key"


def _tool_error(tool: str, rest_response: httpx.Response) -> str:
    """Return the tool error that corresponds to an error response of REST."""
    detail = rest_response.json()["detail"]
    message = "; ".join(detail) if isinstance(detail, list) else detail
    return f"Error executing tool {tool}: {message}"


def _new_settings(name: str) -> dict[str, Any]:
    return {
        "name": name,
        "software_type": "msqc",
        "software": "msqc-1.0",
        "runner_name": "slurm",
        "metrics_type": "msqc",
    }


def _new_assignment(project_id: str, settings_id: str, **fields: Any) -> dict[str, Any]:
    return {
        "project_id": project_id,
        "settings_id": settings_id,
        "scopes": ["*"],
        "excluded_scopes": [],
        "raw_file_id_filter": [],
        "raw_file_id_exclude_filter": [],
        **fields,
    }


def _assignments(rest: httpx.Client, project_id: str) -> list[dict[str, Any]]:
    return rest.get(f"/projects/{project_id}").json()["settings"]


@pytest.fixture
def write(
    call_tool_with_headers: ToolCallWithHeaders, mcp_key_headers: dict[str, str]
) -> KeyedToolCall:
    """Call a write tool with the key; return its result, failing the test if the tool fails."""

    def call(name: str, arguments: dict[str, Any]) -> Any:
        failed, result = call_tool_with_headers(name, arguments, mcp_key_headers)
        assert not failed, result
        return result

    return call


@pytest.fixture
def settings_name(unique_id: str) -> str:
    """A settings name no other test uses."""
    return f"it_mcp_{unique_id.lower()}"


@pytest.fixture
def project_id(write: KeyedToolCall, unique_id: str) -> str:
    """A new active project without assignments, created over MCP."""
    write(
        "create_project",
        {"new": {"project_id": unique_id, "name": f"integration {unique_id}"}},
    )
    return unique_id


@pytest.fixture
def settings_id(write: KeyedToolCall, settings_name: str) -> str:
    """New active settings, version 1 of `settings_name`, created over MCP."""
    return write("create_settings", {"new": _new_settings(settings_name)})["id"]


@pytest.fixture
def assignment(
    write: KeyedToolCall, project_id: str, settings_id: str
) -> dict[str, Any]:
    """An assignment of the settings to the project, with a scope and filters, created over MCP."""
    return write(
        "create_assignment",
        {
            "new": _new_assignment(
                project_id,
                settings_id,
                scopes=["_test1_"],
                raw_file_id_filter=["hela"],
                raw_file_id_exclude_filter=["blank"],
            )
        },
    )


def test_create_assignment_is_readable_over_rest(
    rest: httpx.Client, assignment: dict[str, Any], project_id: str, settings_id: str
) -> None:
    """A created assignment is what REST lists for its project."""
    assert _assignments(rest, project_id) == [assignment]
    assert (
        assignment["project_id"],
        assignment["settings_id"],
        assignment["scopes"],
    ) == (
        project_id,
        settings_id,
        ["_test1_"],
    )
    assert assignment["id"]


def test_assigned_settings_cannot_be_deleted(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    assignment: dict[str, Any],
) -> None:
    """Settings assigned to an active project are kept, with the message of REST."""
    settings_id = assignment["settings_id"]

    failed, error = call_tool_with_headers(
        "delete_settings", {"settings_id": settings_id}, mcp_key_headers
    )

    refused = rest.delete(f"/settings/{settings_id}", headers=rest_key_headers)
    assert refused.status_code == httpx.codes.UNPROCESSABLE_ENTITY
    assert failed
    assert error == _tool_error("delete_settings", refused)
    assert rest.get(f"/settings/{settings_id}").status_code == httpx.codes.OK


def test_create_assignment_twice_fails_as_in_rest(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    assignment: dict[str, Any],
) -> None:
    """The same settings with the same filters are a duplicate, as in REST."""
    duplicate = _new_assignment(
        assignment["project_id"],
        assignment["settings_id"],
        raw_file_id_filter=["hela"],
        raw_file_id_exclude_filter=["blank"],
    )

    failed, error = call_tool_with_headers(
        "create_assignment", {"new": duplicate}, mcp_key_headers
    )

    refused = rest.post("/assignments/", json=duplicate, headers=rest_key_headers)
    assert refused.status_code == httpx.codes.UNPROCESSABLE_ENTITY
    assert failed
    assert error == _tool_error("create_assignment", refused)
    assert _assignments(rest, assignment["project_id"]) == [assignment]


@pytest.mark.parametrize(
    "new",
    [
        # every violation of the rules is listed: unknown project, scope and settings
        _new_assignment("ITNOSUCH", "it_no_such_settings_v1", scopes=["no_such_scope"]),
        _new_assignment(FALLBACK_PROJECT_ID, "it_no_such_settings_v1"),
    ],
)
def test_create_assignment_refused_by_rules_fails_as_in_rest(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    new: dict[str, Any],
) -> None:
    """What REST refuses with 422 fails with the same messages, all of them."""
    before = _assignments(rest, FALLBACK_PROJECT_ID)

    failed, error = call_tool_with_headers(
        "create_assignment", {"new": new}, mcp_key_headers
    )

    refused = rest.post("/assignments/", json=new, headers=rest_key_headers)
    assert refused.status_code == httpx.codes.UNPROCESSABLE_ENTITY
    assert failed
    assert error == _tool_error("create_assignment", refused)
    assert _assignments(rest, FALLBACK_PROJECT_ID) == before


@pytest.mark.parametrize(
    "fields",
    [
        {"excluded_scope": ["_test1_"]},
        {"scopes": []},
        {"scopes": [""]},
        {"raw_file_id_filter": "hela"},
    ],
)
def test_create_assignment_with_invalid_fields_names_what_rest_names(  # noqa: PLR0913
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    project_id: str,
    settings_id: str,
    fields: dict[str, Any],
) -> None:
    """Every field and message of the REST 422 is in the tool error; nothing is assigned."""
    new = {**_new_assignment(project_id, settings_id), **fields}

    failed, error = call_tool_with_headers(
        "create_assignment", {"new": new}, mcp_key_headers
    )

    refused = rest.post("/assignments/", json=new, headers=rest_key_headers)
    assert refused.status_code == httpx.codes.UNPROCESSABLE_ENTITY
    assert failed
    for entry in refused.json()["detail"]:
        field, message = entry.split(": ", 1)
        assert f"new.{field}" in error
        assert message in error
    assert _assignments(rest, project_id) == []


def test_missing_list_is_refused(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    project_id: str,
    settings_id: str,
) -> None:
    """A list that is left out is no default: the call fails, naming it."""
    new = _new_assignment(project_id, settings_id)
    del new["excluded_scopes"]

    failed, error = call_tool_with_headers(
        "create_assignment", {"new": new}, mcp_key_headers
    )

    assert failed
    assert "new.excluded_scopes" in error
    assert _assignments(rest, project_id) == []


def test_update_assignment_to_latest(
    rest: httpx.Client,
    write: KeyedToolCall,
    assignment: dict[str, Any],
    settings_name: str,
) -> None:
    """An assignment is moved to the newest active version, keeping scopes and filters."""
    latest_id = write("create_settings", {"new": _new_settings(settings_name)})["id"]

    updated = write("update_assignment_to_latest", {"assignment_id": assignment["id"]})

    assert updated == {
        **assignment,
        "settings_id": latest_id,
        "version": assignment["version"] + 1,
    }
    assert _assignments(rest, assignment["project_id"]) == [updated]


def test_update_assignment_without_newer_version_fails_as_in_rest(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    assignment: dict[str, Any],
) -> None:
    """An assignment of the latest version cannot be updated."""
    failed, error = call_tool_with_headers(
        "update_assignment_to_latest",
        {"assignment_id": assignment["id"]},
        mcp_key_headers,
    )

    refused = rest.post(
        f"/assignments/{assignment['id']}/update_to_latest", headers=rest_key_headers
    )
    assert refused.status_code == httpx.codes.UNPROCESSABLE_ENTITY
    assert failed
    assert error == _tool_error("update_assignment_to_latest", refused)
    assert _assignments(rest, assignment["project_id"]) == [assignment]


def test_delete_assignment(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    assignment: dict[str, Any],
) -> None:
    """A removed assignment is gone in REST, its settings stay; removing it again fails as in REST."""
    arguments = {"assignment_id": assignment["id"]}

    failed, result = call_tool_with_headers(
        "delete_assignment", arguments, mcp_key_headers
    )

    assert not failed, result
    assert _assignments(rest, assignment["project_id"]) == []
    assert (
        rest.get(f"/settings/{assignment['settings_id']}").status_code == httpx.codes.OK
    )

    failed, error = call_tool_with_headers(
        "delete_assignment", arguments, mcp_key_headers
    )

    missing = rest.delete(f"/assignments/{assignment['id']}", headers=rest_key_headers)
    assert missing.status_code == httpx.codes.NOT_FOUND
    assert failed
    assert error == _tool_error("delete_assignment", missing)


@pytest.mark.parametrize("assignment_id", [UNKNOWN_ASSIGNMENT_ID, "not-an-id"])
@pytest.mark.parametrize("tool", ["delete_assignment", "update_assignment_to_latest"])
def test_unknown_and_malformed_assignment_id_fail_as_in_rest(  # noqa: PLR0913
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    tool: str,
    assignment_id: str,
) -> None:
    """An unknown id fails as the REST 404, a malformed one as the REST 422 (a known gap of the database layer)."""
    failed, error = call_tool_with_headers(
        tool, {"assignment_id": assignment_id}, mcp_key_headers
    )

    reference = (
        rest.delete(f"/assignments/{assignment_id}", headers=rest_key_headers)
        if tool == "delete_assignment"
        else rest.post(
            f"/assignments/{assignment_id}/update_to_latest", headers=rest_key_headers
        )
    )
    assert reference.status_code in (
        httpx.codes.NOT_FOUND,
        httpx.codes.UNPROCESSABLE_ENTITY,
    )
    assert failed
    assert error == _tool_error(tool, reference)


@pytest.mark.parametrize("tool", ["delete_assignment", "update_assignment_to_latest"])
def test_assignments_of_the_fallback_project_cannot_be_changed(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    tool: str,
) -> None:
    """The assignments of the fallback project can be neither removed nor updated over MCP."""
    before = _assignments(rest, FALLBACK_PROJECT_ID)

    failed, error = call_tool_with_headers(
        tool, {"assignment_id": before[0]["id"]}, mcp_key_headers
    )

    assert failed
    assert FALLBACK_PROJECT_ID in error
    assert _assignments(rest, FALLBACK_PROJECT_ID) == before


@pytest.mark.parametrize("tool", ["delete_assignment", "update_assignment_to_latest"])
def test_assignment_writes_without_key_change_nothing(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    assignment: dict[str, Any],
    tool: str,
) -> None:
    """Without the key an assignment stays as it is."""
    failed, error = call_tool_with_headers(
        tool, {"assignment_id": assignment["id"]}, {}
    )

    assert failed
    assert error == INVALID_API_KEY_MESSAGE
    assert _assignments(rest, assignment["project_id"]) == [assignment]
