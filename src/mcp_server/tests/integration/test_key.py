"""Integration tests of the API key of the MCP server, with the REST API as reference."""

from collections.abc import Callable
from typing import Any

import httpx
import pytest
from mcp.server.mcpserver import MCPServer

from mcp_server.tests.protocol_client import call_tool
from shared.db import users as user_store
from shared.domain.users import NewUser, UserStatus

ToolCallWithHeaders = Callable[[str, dict[str, Any], dict[str, str]], tuple[bool, Any]]

INVALID_API_KEY_MESSAGE = "Invalid or missing API key"


def test_users_with_key_equal_rest(
    rest: httpx.Client,
    call_tool_with_headers: ToolCallWithHeaders,
    mcp_key_headers: dict[str, str],
    rest_key_headers: dict[str, str],
    unique_id: str,
) -> None:
    """With its key the tool returns the users REST returns with its key: the active ones."""
    # initials are letters only
    letters = "".join(chr(ord("a") + int(c, 16)) for c in unique_id[-6:])
    active = user_store.add(NewUser(email=f"{letters}@example.org", initials=letters))
    inactive = user_store.add(
        NewUser(email=f"x{letters}@example.org", initials=f"x{letters}")
    )
    user_store.set_status(inactive.email, UserStatus.INACTIVE)

    failed, result = call_tool_with_headers("get_users", {}, mcp_key_headers)

    assert not failed, result
    assert result == rest.get("/users/", headers=rest_key_headers).json()
    emails = {user["email"] for user in result["data"]}
    assert active.email in emails
    assert inactive.email not in emails


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"Authorization": "Bearer wrong-key"},
        # the header and key of the REST API do not open the MCP server
        "rest",
    ],
)
def test_users_without_valid_key_are_refused(
    call_tool_with_headers: ToolCallWithHeaders,
    rest_key_headers: dict[str, str],
    headers: Any,
) -> None:
    """Without the key of the MCP server the tool is refused, as REST answers 401."""
    sent = rest_key_headers if headers == "rest" else headers

    failed, error = call_tool_with_headers("get_users", {}, sent)

    assert failed
    assert error == INVALID_API_KEY_MESSAGE


def test_users_without_http_request_are_not_refused(server: MCPServer) -> None:
    """Over a transport without HTTP request, as stdio, the key is not asked for: the database user is the guard."""
    failed, result = call_tool("get_users", {}, server)

    assert not failed, result
    assert "data" in result


def test_open_tool_needs_no_key(call_tool_with_headers: ToolCallWithHeaders) -> None:
    """The other reads stay open."""
    failed, result = call_tool_with_headers("get_status", {}, {})

    assert not failed, result
