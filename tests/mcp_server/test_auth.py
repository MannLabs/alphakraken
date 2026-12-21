"""Tests for the API key check, on every tool."""

from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import anyio
import pytest
from starlette.datastructures import Headers

from mcp_server.middleware import API_KEY_ENV_VAR, AuditWrites, RequireApiKey
from mcp_server.server import KEYED_READ_TOOLS, OPEN_TOOLS
from shared.api.api_keys import INVALID_API_KEY_MESSAGE
from tests.mcp_server.protocol_client import (
    call_tool,
    call_tool_over_http,
    over_protocol,
)
from tests.shared.factories import user

API_KEY = "some-key"
BEARER = {"Authorization": f"Bearer {API_KEY}"}
KEYED = sorted(tool.__name__ for tool in KEYED_READ_TOOLS)
OPEN = sorted(tool.__name__ for tool in OPEN_TOOLS)
LISTED = sorted(
    tool.name for tool in over_protocol(lambda client: client.list_tools()).tools
)


@pytest.fixture
def configured_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """The server has a key."""
    monkeypatch.setenv(API_KEY_ENV_VAR, API_KEY)


def test_the_users_need_the_key() -> None:
    """Of the reads, only the one returning personal data is keyed; every tool is either keyed or open."""
    assert KEYED == ["get_users"]
    assert sorted([*KEYED, *OPEN]) == LISTED


@pytest.mark.parametrize(
    ("configured", "headers"),
    [
        (API_KEY, {}),
        (API_KEY, {"Authorization": "Bearer wrong-key"}),
        (API_KEY, {"Authorization": "Bearer "}),
        # the key alone is no bearer authorization
        (API_KEY, {"Authorization": API_KEY}),
        # the header of the REST API is not the one of the MCP server
        (API_KEY, {"X-API-Key": API_KEY}),
        # without a configured key no key is right, also not an empty one
        (None, BEARER),
        (None, {"Authorization": "Bearer "}),
        (None, {}),
        ("", {"Authorization": "Bearer "}),
    ],
)
@pytest.mark.parametrize("tool", KEYED)
def test_keyed_tool_without_valid_key_is_refused(
    monkeypatch: pytest.MonkeyPatch,
    tool: str,
    configured: str | None,
    headers: dict[str, str],
) -> None:
    """A missing or wrong key, or no configured key, fails every keyed tool with the same message."""
    if configured is None:
        monkeypatch.delenv(API_KEY_ENV_VAR, raising=False)
    else:
        monkeypatch.setenv(API_KEY_ENV_VAR, configured)

    failed, error = call_tool_over_http(tool, {}, headers=headers)

    assert failed
    assert error == INVALID_API_KEY_MESSAGE


@patch("shared.db.users.find")
def test_get_users_with_key(
    mock_find: MagicMock,
    configured_key: None,  # noqa: ARG001
) -> None:
    """With the key the active users are returned on one page, without their messenger ids."""
    mock_find.return_value = [user()]

    failed, result = call_tool_over_http("get_users", {}, headers=BEARER)

    assert not failed, result
    assert (result["total"], result["limit"]) == (1, 1)
    assert result["data"] == [
        {
            "email": mock_find.return_value[0].email,
            "initials": mock_find.return_value[0].initials,
        }
    ]
    mock_find.assert_called_once_with(include_inactive=False)


@patch("shared.db.users.find", return_value=[])
def test_keyed_tool_without_http_request_is_not_refused(
    mock_find: MagicMock,
    configured_key: None,  # noqa: ARG001
) -> None:
    """Over a transport without HTTP request, as stdio, the database user is the guard, not the key."""
    failed, result = call_tool("get_users", {})

    assert not failed, result
    mock_find.assert_called_once()


def _message(method: str, tool: Any, headers: dict[str, str]) -> Any:
    """A stand-in for the context of an inbound message over HTTP."""
    return SimpleNamespace(
        method=method,
        params={"name": tool, "arguments": {"not": "validated yet"}},
        request=SimpleNamespace(headers=Headers(headers)),
    )


def test_refusal_does_not_pass_the_message_on(
    configured_key: None,  # noqa: ARG001
) -> None:
    """A refused call never reaches the validation of its arguments or the tool."""
    call_next = AsyncMock()

    result = anyio.run(
        RequireApiKey(["keyed"]), _message("tools/call", "keyed", {}), call_next
    )

    call_next.assert_not_awaited()
    assert result.is_error  # ty: ignore[unresolved-attribute]


@pytest.mark.parametrize("params", [None, ["keyed"], {"name": ["keyed"]}])
@pytest.mark.parametrize("middleware", [RequireApiKey, AuditWrites])
def test_malformed_call_is_passed_on(middleware: Any, params: Any) -> None:
    """A tool call without well-formed parameters does not crash a middleware: the server answers it."""
    call_next = AsyncMock(return_value={"passed": True})
    message = SimpleNamespace(method="tools/call", params=params, request=None)

    result = anyio.run(middleware(["keyed"]), message, call_next)

    call_next.assert_awaited_once_with(message)
    assert result == {"passed": True}


@pytest.mark.parametrize(
    ("method", "tool", "headers"),
    [
        ("tools/call", "keyed", BEARER),
        # the header name is case-insensitive
        ("tools/call", "keyed", {"authorization": f"Bearer {API_KEY}"}),
        # so is the scheme
        ("tools/call", "keyed", {"Authorization": f"bearer {API_KEY}"}),
        # a malformed call is left to the server to answer
        ("tools/call", ["keyed"], {}),
        ("tools/call", "open", {}),
        # only tool calls are checked, e.g. not the listing of the tools
        ("tools/list", "keyed", {}),
    ],
)
def test_other_messages_are_passed_on(
    configured_key: None,  # noqa: ARG001
    method: str,
    tool: Any,
    headers: dict[str, str],
) -> None:
    """A keyed call with the key, a call of an open tool and any other message reach the server."""
    call_next = AsyncMock(return_value={"passed": True})
    message = _message(method, tool, headers)

    result = anyio.run(RequireApiKey(["keyed"]), message, call_next)

    call_next.assert_awaited_once_with(message)
    assert result == {"passed": True}
