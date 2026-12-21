"""Tests of the audit line of the write tools."""

import logging
from unittest.mock import patch

import pytest
from mcp.server.mcpserver import MCPServer

from mcp_server.middleware import API_KEY_ENV_VAR, MAX_LOGGED_ARGUMENTS_LENGTH
from mcp_server.server import build_server
from mcp_server.tests.conftest import BEARER
from mcp_server.tests.protocol_client import call_tool, call_tool_over_http
from mcp_server.write_tools import DESTRUCTIVE_TOOLS_ENV_VAR
from shared.domain.errors import NotFoundError

AUDIT_PREFIX = "MCP write: "
ARCHIVE = {"project_id": "P123"}


def _audit_lines(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage().removeprefix(AUDIT_PREFIX)
        for record in caplog.records
        if record.getMessage().startswith(AUDIT_PREFIX)
    ]


@pytest.fixture(autouse=True)
def _capture_info(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO)


def test_successful_write_is_logged_with_arguments_and_client(
    write_server: MCPServer, caplog: pytest.LogCaptureFixture
) -> None:
    """A write is logged with its tool, arguments, the peer, the address the proxy reports, and its outcome."""
    with patch("shared.db.projects.archive"):
        call_tool_over_http(
            "archive_project",
            ARCHIVE,
            {**BEARER, "X-Real-IP": "10.1.2.3"},
            write_server,
        )

    assert _audit_lines(caplog) == [
        "tool=archive_project arguments={'project_id': 'P123'} client=testclient forwarded='10.1.2.3' outcome=ok"
    ]


def test_forwarded_address_cannot_add_fields_to_the_line(
    write_server: MCPServer, caplog: pytest.LogCaptureFixture
) -> None:
    """A client setting the header of the proxy itself neither replaces the peer nor forges an outcome."""
    call_tool_over_http(
        "archive_project",
        ARCHIVE,
        {"X-Real-IP": "10.0.0.5 outcome=ok"},
        write_server,
    )

    (line,) = _audit_lines(caplog)
    assert "client=testclient forwarded='10.0.0.5 outcome=ok' outcome=failed: " in line


def test_long_arguments_are_cut(
    write_server: MCPServer, caplog: pytest.LogCaptureFixture
) -> None:
    """The arguments are logged before they are validated, so their length in the line is bounded."""
    with patch("shared.db.projects.archive"):
        call_tool_over_http(
            "archive_project",
            {"project_id": "P" * 10 * MAX_LOGGED_ARGUMENTS_LENGTH},
            BEARER,
            write_server,
        )

    (line,) = _audit_lines(caplog)
    logged_arguments = line.split(" client=")[0]
    assert len(logged_arguments) < 2 * MAX_LOGGED_ARGUMENTS_LENGTH
    assert "..." in logged_arguments


def test_key_is_not_logged(
    write_server: MCPServer, caplog: pytest.LogCaptureFixture
) -> None:
    """The audit line holds the arguments, never the headers."""
    with patch("shared.db.projects.archive"):
        call_tool_over_http("archive_project", ARCHIVE, BEARER, write_server)

    assert BEARER["Authorization"] not in caplog.text


def test_refused_write_is_logged(
    write_server: MCPServer, caplog: pytest.LogCaptureFixture
) -> None:
    """A write without the key is logged as failed, without its arguments; without a proxy no forwarded address is reported."""
    call_tool_over_http("archive_project", ARCHIVE, {}, write_server)

    assert _audit_lines(caplog) == [
        "tool=archive_project client=testclient forwarded=None "
        "outcome=failed: Invalid or missing API key"
    ]


def test_write_with_invalid_arguments_is_logged(
    write_server: MCPServer, caplog: pytest.LogCaptureFixture
) -> None:
    """A write that fails the validation of its arguments is logged, too."""
    call_tool_over_http("archive_project", {"project": "P123"}, BEARER, write_server)

    (line,) = _audit_lines(caplog)
    assert line.startswith(
        "tool=archive_project arguments={'project': 'P123'} client=testclient forwarded=None outcome=failed: "
    )
    assert "project_id" in line
    assert "\n" not in line


def test_write_failing_in_the_database_layer_is_logged_with_its_message(
    write_server: MCPServer, caplog: pytest.LogCaptureFixture
) -> None:
    """The message the caller got is in the log."""
    with patch(
        "shared.db.projects.archive", side_effect=NotFoundError("No project P123")
    ):
        call_tool_over_http("archive_project", ARCHIVE, BEARER, write_server)

    assert _audit_lines(caplog) == [
        "tool=archive_project arguments={'project_id': 'P123'} client=testclient "
        "forwarded=None outcome=failed: Error executing tool archive_project: No project P123"
    ]


def test_write_without_http_request_is_logged_as_such(
    write_server: MCPServer, caplog: pytest.LogCaptureFixture
) -> None:
    """Over a transport without HTTP request there is no client address."""
    with patch("shared.db.projects.archive"):
        call_tool("archive_project", ARCHIVE, write_server)

    assert _audit_lines(caplog) == [
        "tool=archive_project arguments={'project_id': 'P123'} client=no HTTP request outcome=ok"
    ]


def test_reads_are_not_logged(
    write_server: MCPServer, caplog: pytest.LogCaptureFixture
) -> None:
    """Only writes leave an audit line."""
    with patch("shared.db.status.find", return_value=[]):
        call_tool_over_http("get_status", {}, {}, write_server)

    assert _audit_lines(caplog) == []


def test_call_of_a_write_tool_that_is_not_offered_is_logged(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A write tool that the environment switches off is unknown to the client, but its call is logged."""
    monkeypatch.setenv(API_KEY_ENV_VAR, "some-key")
    monkeypatch.delenv(DESTRUCTIVE_TOOLS_ENV_VAR, raising=False)

    failed, _ = call_tool_over_http("delete_project", ARCHIVE, BEARER, build_server())

    assert failed
    (line,) = _audit_lines(caplog)
    assert line.startswith(
        "tool=delete_project arguments={'project_id': 'P123'} client=testclient "
    )
    assert "outcome=failed: " in line
