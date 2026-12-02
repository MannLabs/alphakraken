"""Integration tests of the settings writes of the MCP server: effects and errors are compared with the REST API."""

from collections.abc import Callable
from typing import Any

import httpx
import pytest

from mcp_server.tests.reference import without_nulls
from shared.domain.settings import SettingsStatus

ToolCallWithHeaders = Callable[[str, dict[str, Any], dict[str, str]], tuple[bool, Any]]

INVALID_API_KEY_MESSAGE = "Invalid or missing API key"


def _new_settings(name: str, **fields: Any) -> dict[str, Any]:
    # runner and software type of the built-in `_test_` yaml
    return {
        "name": name,
        "software_type": "msqc",
        "software": "msqc-1.0",
        "runner_name": "slurm",
        "metrics_type": "msqc",
        **fields,
    }


def _tool_error(tool: str, rest_response: httpx.Response) -> str:
    """Return the tool error that corresponds to an error response of REST."""
    detail = rest_response.json()["detail"]
    message = "; ".join(detail) if isinstance(detail, list) else detail
    return f"Error executing tool {tool}: {message}"


def _versions(rest: httpx.Client, name: str) -> dict[int, str]:
    """Return the status of every version of the settings REST lists."""
    listed = rest.get("/settings/", params={"name": name}).json()["data"]
    return {entry["version"]: entry["status"] for entry in listed}


@pytest.fixture
def settings_name(unique_id: str) -> str:
    """A settings name no other test uses."""
    return f"it_mcp_{unique_id.lower()}"


def test_create_settings_is_readable_over_rest(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    settings_name: str,
) -> None:
    """Created settings are version 1, with the resource defaults, as REST returns them afterwards."""
    failed, created = call_tool_with_headers(
        "create_settings",
        {"new": _new_settings(settings_name, description="created by a test")},
        mcp_key_headers,
    )

    assert not failed, created
    assert created["id"] == f"{settings_name}_v1"
    assert created["slurm_cpus_per_task"]
    assert created == without_nulls(rest.get(f"/settings/{created['id']}").json())


def test_repeated_create_makes_another_version(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    settings_name: str,
) -> None:
    """Every create is a new version; the previous one stays active unless asked otherwise."""
    new = {"new": _new_settings(settings_name)}
    call_tool_with_headers("create_settings", new, mcp_key_headers)

    call_tool_with_headers("create_settings", new, mcp_key_headers)

    assert _versions(rest, settings_name) == {1: "active", 2: "active"}

    failed, third = call_tool_with_headers(
        "create_settings", {**new, "archive_previous": True}, mcp_key_headers
    )

    assert not failed, third
    assert _versions(rest, settings_name) == {
        1: SettingsStatus.ACTIVE,
        2: SettingsStatus.INACTIVE,
        3: SettingsStatus.ACTIVE,
    }


@pytest.mark.parametrize(
    "fields",
    [
        {"name": "no spaces"},
        {"slurm_mem": "8 GB", "slurm_time": "soon"},
        {"slurm_memory": "8G"},
        {"software_type": "nosuch"},
    ],
)
def test_create_settings_with_invalid_fields_names_what_rest_names(  # noqa: PLR0913
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    settings_name: str,
    fields: dict[str, Any],
) -> None:
    """Every field and message of the REST 422 is in the tool error; nothing is created."""
    new = {**_new_settings(settings_name), **fields}

    failed, error = call_tool_with_headers(
        "create_settings", {"new": new}, mcp_key_headers
    )

    refused = rest.post("/settings/", json=new, headers=rest_key_headers)
    assert refused.status_code == httpx.codes.UNPROCESSABLE_ENTITY
    assert failed
    for entry in refused.json()["detail"]:
        field, message = entry.split(": ", 1)
        assert f"new.{field}" in error
        assert message in error
    assert _versions(rest, new["name"]) == {}


def test_listed_options_are_accepted(
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    settings_name: str,
    unique_id: str,
) -> None:
    """Settings and assignments built from the listed options are created."""
    failed, options = call_tool_with_headers("get_options", {}, {})

    assert not failed, options
    runner = options["runners"][0]
    software_type = next(
        entry
        for entry in options["software_types"]
        if entry["software_type"] == runner["software_types"][0]
    )
    failed, settings = call_tool_with_headers(
        "create_settings",
        {
            "new": _new_settings(
                settings_name,
                software_type=software_type["software_type"],
                metrics_type=software_type["metrics_types"][0],
                runner_name=runner["runner_name"],
                fasta_file_name="some.fasta",
            )
        },
        mcp_key_headers,
    )
    assert not failed, settings
    assert settings["slurm_mem"] == software_type["slurm_mem"]

    call_tool_with_headers(
        "create_project",
        {"new": {"project_id": unique_id, "name": "options"}},
        mcp_key_headers,
    )
    for scope in options["scopes"]:
        failed, assignment = call_tool_with_headers(
            "create_assignment",
            {
                "new": {
                    "project_id": unique_id,
                    "settings_id": settings["id"],
                    "scopes": [scope],
                    "excluded_scopes": [],
                    "raw_file_id_filter": [scope],
                    "raw_file_id_exclude_filter": [],
                }
            },
            mcp_key_headers,
        )
        assert not failed, assignment


def test_new_version_cannot_change_the_software_type(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    settings_name: str,
) -> None:
    """A version with another software type than the latest one fails as in REST, and is not created."""
    call_tool_with_headers(
        "create_settings", {"new": _new_settings(settings_name)}, mcp_key_headers
    )
    new = _new_settings(settings_name, software_type="custom", metrics_type="custom")

    failed, error = call_tool_with_headers(
        "create_settings", {"new": new}, mcp_key_headers
    )

    refused = rest.post("/settings/", json=new, headers=rest_key_headers)
    assert refused.status_code == httpx.codes.UNPROCESSABLE_ENTITY
    assert failed
    assert error == _tool_error("create_settings", refused)
    assert "software type 'msqc'" in error
    assert _versions(rest, settings_name) == {1: SettingsStatus.ACTIVE}


def test_create_settings_refused_by_a_rule_fails_as_in_rest(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    settings_name: str,
) -> None:
    """What REST refuses with 422 fails with the same messages, and nothing is created."""
    new = _new_settings(
        settings_name, runner_name="nosuch", owner_email="nobody@example.org"
    )

    failed, error = call_tool_with_headers(
        "create_settings", {"new": new}, mcp_key_headers
    )

    refused = rest.post("/settings/", json=new, headers=rest_key_headers)
    assert refused.status_code == httpx.codes.UNPROCESSABLE_ENTITY
    assert failed
    assert error == _tool_error("create_settings", refused)
    assert _versions(rest, settings_name) == {}


def test_archive_settings(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    settings_name: str,
) -> None:
    """Archived settings have the status archived in REST; archiving them again fails as in REST."""
    settings_id = f"{settings_name}_v1"
    call_tool_with_headers(
        "create_settings", {"new": _new_settings(settings_name)}, mcp_key_headers
    )

    failed, result = call_tool_with_headers(
        "archive_settings", {"settings_id": settings_id}, mcp_key_headers
    )

    assert not failed, result
    assert _versions(rest, settings_name) == {1: SettingsStatus.INACTIVE}

    failed, error = call_tool_with_headers(
        "archive_settings", {"settings_id": settings_id}, mcp_key_headers
    )

    refused = rest.post(f"/settings/{settings_id}/archive", headers=rest_key_headers)
    assert refused.status_code == httpx.codes.UNPROCESSABLE_ENTITY
    assert failed
    assert error == _tool_error("archive_settings", refused)


def test_delete_settings(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    settings_name: str,
) -> None:
    """Deleted settings are gone in REST; deleting them again fails as in REST."""
    settings_id = f"{settings_name}_v1"
    call_tool_with_headers(
        "create_settings", {"new": _new_settings(settings_name)}, mcp_key_headers
    )

    failed, result = call_tool_with_headers(
        "delete_settings", {"settings_id": settings_id}, mcp_key_headers
    )

    assert not failed, result
    assert rest.get(f"/settings/{settings_id}").status_code == httpx.codes.NOT_FOUND

    failed, error = call_tool_with_headers(
        "delete_settings", {"settings_id": settings_id}, mcp_key_headers
    )

    missing = rest.delete(f"/settings/{settings_id}", headers=rest_key_headers)
    assert missing.status_code == httpx.codes.NOT_FOUND
    assert failed
    assert error == _tool_error("delete_settings", missing)


@pytest.mark.parametrize("settings_id", ["no_such_settings_v1", "not-a-settings-id"])
@pytest.mark.parametrize("tool", ["archive_settings", "delete_settings"])
def test_unknown_settings_fail_as_in_rest(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    tool: str,
    settings_id: str,
) -> None:
    """Settings that do not exist are reported with the message of the REST 404."""
    failed, error = call_tool_with_headers(
        tool, {"settings_id": settings_id}, mcp_key_headers
    )

    missing = rest.get(f"/settings/{settings_id}")
    assert missing.status_code == httpx.codes.NOT_FOUND
    assert failed
    assert error == _tool_error(tool, missing)


def test_settings_writes_without_key_write_nothing(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    settings_name: str,
) -> None:
    """Without the key no settings are created."""
    failed, error = call_tool_with_headers(
        "create_settings", {"new": _new_settings(settings_name)}, {}
    )

    assert failed
    assert error == INVALID_API_KEY_MESSAGE
    assert _versions(rest, settings_name) == {}
