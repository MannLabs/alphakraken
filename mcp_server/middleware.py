"""Server middleware of the MCP server: what applies to a tool call before the tool is reached."""

import logging
from collections.abc import Iterable
from typing import Any

from mcp.server.context import CallNext, HandlerResult, ServerRequestContext
from mcp_types import CallToolResult, TextContent

from shared.api_keys import INVALID_API_KEY_MESSAGE, is_configured_key

API_KEY_ENV_VAR = "MCP_API_KEY"
AUTHORIZATION_HEADER = "Authorization"
BEARER_PREFIX = "Bearer "
# set by nginx, cf. misc/nginx.conf
FORWARDED_ADDRESS_HEADER = "X-Real-IP"
NO_HTTP_REQUEST = "no HTTP request"
UNKNOWN_CLIENT = "unknown"

_CALL_TOOL_METHOD = "tools/call"


def _bearer_key(request: Any) -> str | None:
    """Return the key of the request's bearer authorization, None if it has none."""
    authorization = request.headers.get(AUTHORIZATION_HEADER)
    if authorization is None or not authorization.startswith(BEARER_PREFIX):
        return None
    return authorization.removeprefix(BEARER_PREFIX)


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
            ctx.method == _CALL_TOOL_METHOD
            and (ctx.params or {}).get("name") in self._keyed_tools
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
    """Return the address the request came from: the one the proxy reports, else the peer."""
    if request is None:
        return NO_HTTP_REQUEST
    return request.headers.get(FORWARDED_ADDRESS_HEADER) or (
        request.client.host if request.client else UNKNOWN_CLIENT
    )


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
        params = ctx.params or {}
        if (
            ctx.method != _CALL_TOOL_METHOD
            or params.get("name") not in self._write_tools
        ):
            return await call_next(ctx)

        call = f"tool={params['name']} arguments={params.get('arguments')!r} client={_client(ctx.request)}"
        try:
            result = await call_next(ctx)
        except Exception as e:
            logging.info(f"MCP write: {call} outcome=raised {e!r}")
            raise
        failure = _failure(result)
        outcome = "ok" if failure is None else f"failed: {failure}"
        logging.info(f"MCP write: {call} outcome={outcome}")
        return result
