"""A client connected in-process to the MCP server, for tests over the protocol."""

from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

import anyio
from mcp import ClientSession
from mcp.shared.memory import create_connected_server_and_client_session

from mcp_server.server import mcp

T = TypeVar("T")


def over_protocol(action: Callable[[ClientSession], Awaitable[T]]) -> T:
    """Run the action with a client connected in-process to the server.

    Unlike a call of the tool function, this passes FastMCP's handling of arguments and results.
    """

    async def _connected() -> T:
        # the SDK offers no public access to the low-level server of a FastMCP instance
        async with create_connected_server_and_client_session(
            mcp._mcp_server  # noqa: SLF001
        ) as session:
            return await action(session)

    return anyio.run(_connected)


def call_tool(name: str, arguments: dict[str, Any]) -> tuple[bool, Any]:
    """Call a tool over the protocol; return whether it failed, and its structured result or error text."""
    result = over_protocol(lambda session: session.call_tool(name, arguments))
    if result.isError:
        return True, "\n".join(c.text for c in result.content if c.type == "text")
    return False, (result.structuredContent or {}).get("result")
