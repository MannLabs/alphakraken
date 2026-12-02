"""A client connected in-process to the MCP server, for tests over the protocol."""

from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

import anyio
from mcp import Client

from mcp_server.server import mcp

T = TypeVar("T")


def over_protocol(action: Callable[[Client], Awaitable[T]]) -> T:
    """Run the action with a client connected in-process to the server.

    Unlike a call of the tool function, this passes the SDK's handling of arguments and results.
    """

    async def _connected() -> T:
        async with Client(mcp) as client:
            return await action(client)

    return anyio.run(_connected)


def call_tool(name: str, arguments: dict[str, Any]) -> tuple[bool, Any]:
    """Call a tool over the protocol; return whether it failed, and its structured result or error text."""
    result = over_protocol(lambda client: client.call_tool(name, arguments))
    if result.is_error:
        return True, "\n".join(c.text for c in result.content if c.type == "text")
    # a result that is no object is wrapped by the SDK as `{"result": ...}`
    structured = result.structured_content or {}
    return False, structured.get("result", structured)
