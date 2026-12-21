"""Tests of the tools writing settings, over the MCP protocol."""

from collections.abc import Iterator
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from mcp.server.mcpserver import MCPServer

from mcp_server.write_tools import DESTRUCTIVE_TOOLS_ENV_VAR
from shared.api.api_keys import INVALID_API_KEY_MESSAGE
from shared.domain.errors import AlreadyExistsError, InvalidInputError, NotFoundError
from shared.domain.settings import NewSettings
from tests.mcp_server.conftest import BEARER
from tests.mcp_server.protocol_client import call_tool_over_http
from tests.shared.factories import settings

MINIMAL_SETTINGS: dict[str, Any] = {
    "name": "fallback",
    "software_type": "msqc",
    "software": "msqc-1.0",
    "runner_name": "slurm",
    "metrics_type": "msqc",
}


@pytest.fixture
def mock_create() -> Iterator[MagicMock]:
    """The write function, returning the settings as stored."""
    with patch(
        "shared.db.settings.create", return_value=settings(description="as stored")
    ) as create:
        yield create


def test_create_settings(write_server: MCPServer, mock_create: MagicMock) -> None:
    """Settings are created from the validated argument, with the resource defaults, and returned as stored."""
    failed, result = call_tool_over_http(
        "create_settings", {"new": MINIMAL_SETTINGS}, BEARER, write_server
    )

    assert not failed, result
    assert (result["id"], result["description"]) == ("fallback_v7", "as stored")
    mock_create.assert_called_once_with(
        NewSettings(**MINIMAL_SETTINGS), archive_previous=False
    )
    assert mock_create.call_args.args[0].slurm_cpus_per_task is not None


def test_create_settings_archiving_the_previous_version(
    write_server: MCPServer, mock_create: MagicMock
) -> None:
    """The flag next to the settings is passed on."""
    failed, result = call_tool_over_http(
        "create_settings",
        {"new": MINIMAL_SETTINGS, "archive_previous": True},
        BEARER,
        write_server,
    )

    assert not failed, result
    assert mock_create.call_args.kwargs == {"archive_previous": True}


def test_create_settings_archiving_needs_the_destructive_tools(
    write_server: MCPServer, mock_create: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without the switch of the destructive tools, the flag is refused and nothing is created."""
    monkeypatch.delenv(DESTRUCTIVE_TOOLS_ENV_VAR)

    failed, error = call_tool_over_http(
        "create_settings",
        {"new": MINIMAL_SETTINGS, "archive_previous": True},
        BEARER,
        write_server,
    )

    assert failed
    assert "archive_previous" in error
    mock_create.assert_not_called()

    failed, result = call_tool_over_http(
        "create_settings", {"new": MINIMAL_SETTINGS}, BEARER, write_server
    )

    assert not failed, result


@pytest.mark.parametrize(
    ("new", "named"),
    [
        (
            {**MINIMAL_SETTINGS, "slurm_memory": "8G"},
            ["new.slurm_memory", "Extra inputs"],
        ),
        (
            {**MINIMAL_SETTINGS, "name": "no spaces", "slurm_mem": "8 GB"},
            ["new.name", "may only contain letters", "new.slurm_mem", "Memory must be"],
        ),
        ({"name": "fallback"}, ["new.software_type", "Field required"]),
    ],
)
def test_create_settings_invalid_argument(
    write_server: MCPServer,
    mock_create: MagicMock,
    new: dict[str, Any],
    named: list[str],
) -> None:
    """A misspelled key and every invalid field are named; nothing is created."""
    failed, error = call_tool_over_http(
        "create_settings", {"new": new}, BEARER, write_server
    )

    assert failed
    for text in named:
        assert text in error
    mock_create.assert_not_called()


@pytest.mark.parametrize(
    ("raised", "message"),
    [
        (InvalidInputError(["Unknown runner 'nosuch'."]), "Unknown runner 'nosuch'."),
        (
            AlreadyExistsError(
                "Settings 'fallback' were created concurrently. Please retry."
            ),
            "Settings 'fallback' were created concurrently. Please retry.",
        ),
    ],
)
def test_create_settings_reports_the_errors_of_the_write(
    write_server: MCPServer, mock_create: MagicMock, raised: Exception, message: str
) -> None:
    """The errors of the write function reach the caller with their message."""
    mock_create.side_effect = raised

    failed, error = call_tool_over_http(
        "create_settings", {"new": MINIMAL_SETTINGS}, BEARER, write_server
    )

    assert failed
    assert error == f"Error executing tool create_settings: {message}"


@pytest.mark.parametrize(
    ("tool", "write", "confirmation"),
    [
        (
            "archive_settings",
            "shared.db.settings.archive",
            "Archived settings fallback_v7.",
        ),
        (
            "delete_settings",
            "shared.db.settings.delete",
            "Deleted settings fallback_v7.",
        ),
    ],
)
def test_archive_and_delete_settings(
    write_server: MCPServer, tool: str, write: str, confirmation: str
) -> None:
    """The settings id is passed to the write function, which is confirmed."""
    with patch(write) as mock_write:
        failed, result = call_tool_over_http(
            tool, {"settings_id": "fallback_v7"}, BEARER, write_server
        )

    assert not failed, result
    assert result == confirmation
    mock_write.assert_called_once_with("fallback_v7")


@pytest.mark.parametrize(
    ("tool", "write"),
    [
        ("archive_settings", "shared.db.settings.archive"),
        ("delete_settings", "shared.db.settings.delete"),
    ],
)
@pytest.mark.parametrize(
    ("raised", "message"),
    [
        (NotFoundError("No settings fallback_v7"), "No settings fallback_v7"),
        (
            InvalidInputError(["still assigned to projects P1"]),
            "still assigned to projects P1",
        ),
    ],
)
def test_archive_and_delete_settings_report_errors(
    write_server: MCPServer, tool: str, write: str, raised: Exception, message: str
) -> None:
    """Missing settings and a refused status change are reported with their message."""
    with patch(write, side_effect=raised):
        failed, error = call_tool_over_http(
            tool, {"settings_id": "fallback_v7"}, BEARER, write_server
        )

    assert failed
    assert error == f"Error executing tool {tool}: {message}"


@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        ("create_settings", {"new": MINIMAL_SETTINGS}),
        ("archive_settings", {"settings_id": "fallback_v7"}),
        ("delete_settings", {"settings_id": "fallback_v7"}),
    ],
)
def test_settings_writes_need_the_key(
    write_server: MCPServer, tool: str, arguments: dict[str, Any]
) -> None:
    """Without the key no settings write runs."""
    # the database is not patched: a call that got past the check would fail differently
    failed, error = call_tool_over_http(tool, arguments, {}, write_server)

    assert failed
    assert error == INVALID_API_KEY_MESSAGE
