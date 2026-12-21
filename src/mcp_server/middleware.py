"""Server middleware of the MCP server: what applies to a tool call before the tool is reached."""

import logging
from collections.abc import Iterable
from typing import Any

from mcp.server.context import CallNext, HandlerResult, ServerRequestContext
from mcp_types import CallToolResult, TextContent

from shared.api.api_keys import INVALID_API_KEY_MESSAGE, is_configured_key
from shared.domain.inputs import truncated

API_KEY_ENV_VAR = "MCP_API_KEY"
AUTHORIZATION_HEADER = "Authorization"
BEARER_SCHEME = "bearer"
# set by nginx, cf. config/nginx/nginx.conf
FORWARDED_ADDRESS_HEADER = "X-Real-IP"
NO_HTTP_REQUEST = "no HTTP request"
UNKNOWN_CLIENT = "unknown"
# of the arguments in an audit line: they are logged before they are validated, also of a refused call
MAX_LOGGED_ARGUMENTS_LENGTH = 2000

_CALL_TOOL_METHOD = "tools/call"


def _bearer_key(request: Any) -> str | None:
    """Return the key of the request's bearer authorization, None if it has none."""
    scheme, _, key = request.headers.get(AUTHORIZATION_HEADER, "").partition(" ")
    # the scheme is case-insensitive (RFC 9110)
    return key if scheme.lower() == BEARER_SCHEME else None


def _called_tool(ctx: ServerRequestContext[Any, Any]) -> str | None:
    """Return the name of the tool that the message calls, None if it is no well-formed tool call."""
    # the message is not validated yet: the server answers a malformed one, e.g. with a list as name
    if ctx.method != _CALL_TOOL_METHOD or not isinstance(ctx.params, dict):
        return None
    name = ctx.params.get("name")
    return name if isinstance(name, str) else None


class RequireApiKey:
    """Refuses a call of a keyed tool without the API key, before its arguments are validated."""

    def __init__(self, keyed_tools: Iterable[str]) -> None:
        """Initialize with the names of the tools that need the key."""
        self._keyed_tools = frozenset(keyed_tools)

    async def __call__(
        self, ctx: ServerRequestContext[Any, Any], call_next: CallNext
    ) -> HandlerResult:
        """Pass on the message, or answer the call of a keyed tool without the key with a tool error."""
        if (
            _called_tool(ctx) in self._keyed_tools
            # only HTTP transports carry a request: over stdio the caller holds the database
            # credentials itself, so the database user is the guard there
            and ctx.request is not None
            and not is_configured_key(_bearer_key(ctx.request), API_KEY_ENV_VAR)
        ):
            return CallToolResult(
                content=[TextContent(type="text", text=INVALID_API_KEY_MESSAGE)],
                is_error=True,
            )
        return await call_next(ctx)


def _client(request: Any) -> str:
    """Return where the request came from, as fields of the audit line."""
    if request is None:
        return f"client={NO_HTTP_REQUEST}"
    peer = request.client.host if request.client else UNKNOWN_CLIENT
    # any client reaching the port directly can set the header, so it is logged next to the
    # peer, never instead of it, and quoted, so that it cannot add fields to the line
    return f"client={peer} forwarded={request.headers.get(FORWARDED_ADDRESS_HEADER)!r}"


def _failure(result: HandlerResult) -> str | None:
    """Return the error text of a tool call result, None if the call succeeded."""
    # a refusal of a middleware is a model, the answer of the server a dict in wire format
    if isinstance(result, CallToolResult):
        failed, content = result.is_error, [c.model_dump() for c in result.content]
    elif isinstance(result, dict):
        failed, content = result.get("isError"), result.get("content", [])
    else:
        return None
    if not failed:
        return None
    # on one line: an argument error of pydantic spans several
    return " ".join(" ".join(str(c.get("text", "")) for c in content).split())


class AuditWrites:
    """Logs every call of a write tool with its outcome, also a refused one and one with invalid arguments."""

    def __init__(self, write_tools: Iterable[str]) -> None:
        """Initialize with the names of the tools that write."""
        self._write_tools = frozenset(write_tools)

    async def __call__(
        self, ctx: ServerRequestContext[Any, Any], call_next: CallNext
    ) -> HandlerResult:
        """Pass on the message; log it with the outcome if it is the call of a write tool."""
        tool = _called_tool(ctx)
        if tool not in self._write_tools:
            return await call_next(ctx)

        assert ctx.params is not None  # checked by _called_tool()
        arguments = truncated(
            repr(ctx.params.get("arguments")), MAX_LOGGED_ARGUMENTS_LENGTH
        )
        client = _client(ctx.request)
        try:
            result = await call_next(ctx)
        except Exception as e:
            logging.info(
                f"MCP write: tool={tool} arguments={arguments} {client} outcome=raised {e!r}"
            )
            raise
        failure = _failure(result)
        if failure == INVALID_API_KEY_MESSAGE:
            # anyone can send such a call, so what it carries is not logged
            logging.info(f"MCP write: tool={tool} {client} outcome=failed: {failure}")
            return result
        outcome = "ok" if failure is None else f"failed: {failure}"
        logging.info(
            f"MCP write: tool={tool} arguments={arguments} {client} outcome={outcome}"
        )
        return result
