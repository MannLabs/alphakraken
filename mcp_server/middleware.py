"""Server middleware of the MCP server: what applies to a tool call before the tool is reached."""

from collections.abc import Iterable
from typing import Any

from mcp.server.context import CallNext, HandlerResult, ServerRequestContext
from mcp_types import CallToolResult, TextContent

from shared.api_keys import INVALID_API_KEY_MESSAGE, is_configured_key

API_KEY_ENV_VAR = "MCP_API_KEY"
AUTHORIZATION_HEADER = "Authorization"
BEARER_PREFIX = "Bearer "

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
