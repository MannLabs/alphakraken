"""A MCP server for accessing data in the AlphaKraken database."""

import logging
import os

from mcp.server.mcpserver import MCPServer
from starlette.requests import Request
from starlette.responses import JSONResponse

from mcp_server.middleware import RequireApiKey
from mcp_server.read_tools import (
    get_available_instruments,
    get_projects,
    get_raw_files,
    get_raw_files_by_names,
    get_raw_files_for_instrument,
    get_settings,
    get_settings_by_id,
    get_status,
    get_users,
)
from mcp_server.wrapper import reporting_errors

TRANSPORT_ENV_VAR = "MCP_TRANSPORT"
PORT_ENV_VAR = "MCP_PORT"

HEALTH_PATH = "/health"

OPEN_TOOLS = (
    get_available_instruments,
    get_raw_files_by_names,
    get_raw_files_for_instrument,
    get_projects,
    get_settings,
    get_settings_by_id,
    get_status,
    get_raw_files,
)
# refused without the API key, cf. `RequireApiKey`
KEYED_TOOLS = (get_users,)

mcp = MCPServer(
    name="AlphaKraken",
    instructions="Get information about acquired files on mass spectrometer instruments.",
    middleware=[RequireApiKey(tool.__name__ for tool in KEYED_TOOLS)],
)

for _tool in (*OPEN_TOOLS, *KEYED_TOOLS):
    mcp.add_tool(reporting_errors(_tool))


# only served by the streamable-http transport
@mcp.custom_route(HEALTH_PATH, methods=["GET"])
async def _health(_request: Request) -> JSONResponse:
    return JSONResponse({"status": "ok"})


def main() -> None:
    """Run the server with the transport selected by the environment.

    Raises:
        ValueError: if the transport is not supported.

    """
    mcp_transport = os.getenv(TRANSPORT_ENV_VAR, "stdio")

    if mcp_transport == "stdio":
        mcp.run()
    elif mcp_transport == "streamable-http":
        mcp.run(
            transport="streamable-http",
            # Intentionally binding to all interfaces for container deployment
            host="0.0.0.0",  # noqa: S104
            port=int(os.getenv(PORT_ENV_VAR, None)),
            # Stateless mode: no per-backend session state, so requests can be load-balanced
            # across hosts and survive server restarts without a "Missing session ID" 400.
            stateless_http=True,
        )
    elif mcp_transport == "disabled":
        logging.info("MCP server disabled, not starting.")
    else:
        raise ValueError(
            "Please select a supported MCP transport type: stdio,streamable-http,disabled"
        )


if __name__ == "__main__":
    main()
