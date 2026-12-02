"""A MCP server for accessing data in the AlphaKraken database."""

import logging
import os
from types import FunctionType

from mcp.server.mcpserver import MCPServer
from mcp_types import ToolAnnotations
from starlette.requests import Request
from starlette.responses import JSONResponse

from mcp_server.middleware import API_KEY_ENV_VAR, AuditWrites, RequireApiKey
from mcp_server.read_tools import (
    get_available_instruments,
    get_options,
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
from mcp_server.write_tools import (
    archive_project,
    archive_settings,
    create_assignment,
    create_project,
    create_settings,
    delete_assignment,
    delete_project,
    delete_settings,
    update_assignment_to_latest,
)
from shared.api_logging import log_from_info_level

TRANSPORT_ENV_VAR = "MCP_TRANSPORT"
PORT_ENV_VAR = "MCP_PORT"
DESTRUCTIVE_TOOLS_ENV_VAR = "MCP_ENABLE_DESTRUCTIVE_TOOLS"
ENABLED = "true"

INSTRUCTIONS = (
    "Get information about raw files acquired on mass spectrometer instruments, their metrics, "
    "and the projects and settings they are processed with. If write tools are offered: create "
    "projects and settings and assign settings to projects."
)

HEALTH_PATH = "/health"

# read by pydantic: whether a validation error ends each violation with a link to its documentation
PYDANTIC_ERROR_URLS_ENV_VAR = "PYDANTIC_ERRORS_INCLUDE_URL"
DISABLED = "0"

OPEN_TOOLS = (
    get_available_instruments,
    get_raw_files_by_names,
    get_raw_files_for_instrument,
    get_projects,
    get_settings,
    get_settings_by_id,
    get_status,
    get_raw_files,
    get_options,
)
# refused without the API key, cf. `RequireApiKey`
KEYED_READ_TOOLS = (get_users,)
# keyed, and registered only if a key is configured
WRITE_TOOLS = (
    create_project,
    create_settings,
    create_assignment,
    update_assignment_to_latest,
    delete_assignment,
)
# what they do is final: registered only if the switch is set, too
DESTRUCTIVE_TOOLS = (
    archive_project,
    delete_project,
    archive_settings,
    delete_settings,
)
# what a client is told may destroy data
_HINTED_AS_DESTRUCTIVE = (*DESTRUCTIVE_TOOLS, delete_assignment)


def _enabled_write_tools() -> tuple[FunctionType, ...]:
    """Return the write tools that the environment enables."""
    if not os.environ.get(API_KEY_ENV_VAR):
        return ()
    if os.environ.get(DESTRUCTIVE_TOOLS_ENV_VAR, "").lower() != ENABLED:
        return WRITE_TOOLS
    return (*WRITE_TOOLS, *DESTRUCTIVE_TOOLS)


async def _health(_request: Request) -> JSONResponse:
    return JSONResponse({"status": "ok"})


def build_server() -> MCPServer:
    """Build the server with the tools that the environment enables."""
    # the SDK reports a validation error of the tool arguments to the client as pydantic words it
    os.environ[PYDANTIC_ERROR_URLS_ENV_VAR] = DISABLED

    write_tools = _enabled_write_tools()
    write_tool_names = [tool.__name__ for tool in write_tools]
    server = MCPServer(
        name="AlphaKraken",
        instructions=INSTRUCTIONS,
        # outermost first: the audit sees also the calls that the key check refuses
        middleware=[
            AuditWrites(write_tool_names),
            RequireApiKey(
                [*(tool.__name__ for tool in KEYED_READ_TOOLS), *write_tool_names]
            ),
        ],
    )

    for tool in (*OPEN_TOOLS, *KEYED_READ_TOOLS):
        server.add_tool(reporting_errors(tool))
    for tool in write_tools:
        server.add_tool(
            reporting_errors(tool),
            annotations=ToolAnnotations(
                destructive_hint=tool in _HINTED_AS_DESTRUCTIVE
            ),
        )

    # only served by the streamable-http transport
    server.custom_route(HEALTH_PATH, methods=["GET"])(_health)
    return server


mcp = build_server()


def main() -> None:
    """Run the server with the transport selected by the environment.

    Raises:
        ValueError: if the transport is not supported.

    """
    # without this, the audit lines of the write tools would be dropped
    log_from_info_level()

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
