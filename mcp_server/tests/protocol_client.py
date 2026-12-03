"""A client connected in-process to the MCP server, for tests over the protocol."""

import json
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

import anyio
from mcp import Client
from mcp.server.mcpserver import MCPServer
from starlette.testclient import TestClient

from mcp_server.server import mcp

T = TypeVar("T")

# as the server runs in its container: no restriction of the Host header
_ALL_INTERFACES = "0.0.0.0"  # noqa: S104


def over_protocol(
    action: Callable[[Client], Awaitable[T]], server: MCPServer = mcp
) -> T:
    """Run the action with a client connected in-process to the server.

    Unlike a call of the tool function, this passes the SDK's handling of arguments and results.
    """

    async def _connected() -> T:
        async with Client(server) as client:
            return await action(client)

    return anyio.run(_connected)


def call_tool(
    name: str, arguments: dict[str, Any], server: MCPServer = mcp
) -> tuple[bool, Any]:
    """Call a tool over the protocol; return whether it failed, and its structured result or error text."""
    result = over_protocol(lambda client: client.call_tool(name, arguments), server)
    if result.is_error:
        return True, "\n".join(c.text for c in result.content if c.type == "text")
    # a result that is no object is wrapped by the SDK as `{"result": ...}`
    structured = result.structured_content or {}
    return False, structured.get("result", structured)


_JSON_RPC_HEADERS = {
    "Accept": "application/json, text/event-stream",
    "Content-Type": "application/json",
}
_SSE_DATA_PREFIX = "data: "


def call_tool_over_http(
    name: str,
    arguments: dict[str, Any],
    headers: dict[str, str],
    server: MCPServer = mcp,
) -> tuple[bool, Any]:
    """Call a tool with one HTTP request, as the stateless server gets it; return like `call_tool`.

    The in-process client carries no HTTP request, so it cannot send headers.
    """
    app = server.streamable_http_app(stateless_http=True, host=_ALL_INTERFACES)
    with TestClient(app, base_url="http://mcp.test") as client:
        response = client.post(
            "/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": name, "arguments": arguments},
            },
            headers={**_JSON_RPC_HEADERS, **headers},
        )
    response.raise_for_status()
    message = next(
        json.loads(line.removeprefix(_SSE_DATA_PREFIX))
        for line in response.text.splitlines()
        if line.startswith(_SSE_DATA_PREFIX)
    )
    result = message["result"]
    if result.get("isError"):
        return True, "\n".join(
            c["text"] for c in result["content"] if c["type"] == "text"
        )
    structured = result.get("structuredContent") or {}
    return False, structured.get("result", structured)
