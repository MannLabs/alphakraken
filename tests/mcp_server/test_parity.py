"""Tests that the MCP server writes what the REST API writes."""

import pytest
from mcp.server.mcpserver import MCPServer
from mcp_types import Tool

from rest_api.main import app
from shared.domain.inputs import InputModel
from shared.domain.projects import NewAssignment, NewProject
from shared.domain.settings import NewSettings
from tests.mcp_server.protocol_client import over_protocol

READ_METHODS = {"GET", "HEAD", "OPTIONS"}

# the tool of every write of the REST API, and the input type both take, if any
TOOL_OF_ROUTE: dict[tuple[str, str], tuple[str, type[InputModel] | None]] = {
    ("POST", "/projects/"): ("create_project", NewProject),
    ("POST", "/projects/{project_id}/archive"): ("archive_project", None),
    ("DELETE", "/projects/{project_id}"): ("delete_project", None),
    ("POST", "/settings/"): ("create_settings", NewSettings),
    ("POST", "/settings/{settings_id}/archive"): ("archive_settings", None),
    ("DELETE", "/settings/{settings_id}"): ("delete_settings", None),
    ("POST", "/assignments/"): ("create_assignment", NewAssignment),
    ("DELETE", "/assignments/{assignment_id}"): ("delete_assignment", None),
    ("POST", "/assignments/{assignment_id}/update_to_latest"): (
        "update_assignment_to_latest",
        None,
    ),
}


def _tools(server: MCPServer) -> dict[str, Tool]:
    listed = over_protocol(lambda client: client.list_tools(), server).tools
    return {tool.name: tool for tool in listed}


def test_every_rest_write_is_mapped() -> None:
    """A write route added to the REST API must be given a tool here."""
    # from the OpenAPI schema: `app.routes` does not list the routes of the included routers
    writes = {
        (method.upper(), path)
        for path, operations in app.openapi()["paths"].items()
        for method in operations
        if method.upper() not in READ_METHODS
    }

    assert writes == set(TOOL_OF_ROUTE)


@pytest.mark.parametrize("tool", [tool for tool, _ in TOOL_OF_ROUTE.values()])
def test_every_rest_write_has_a_tool(write_server: MCPServer, tool: str) -> None:
    """With key and switch configured, the server offers a tool for every write of the REST API."""
    assert tool in _tools(write_server)


@pytest.mark.parametrize(
    ("tool", "input_type"),
    [
        (tool, input_type)
        for tool, input_type in TOOL_OF_ROUTE.values()
        if input_type is not None
    ],
)
def test_tool_takes_the_input_type_of_the_rest_body(
    write_server: MCPServer, tool: str, input_type: type[InputModel]
) -> None:
    """A creating tool takes one argument `new` with the schema of the input type, unknown keys forbidden."""
    schema = _tools(write_server)[tool].input_schema

    assert schema["properties"]["new"] == {"$ref": f"#/$defs/{input_type.__name__}"}
    assert "new" in schema["required"]
    assert schema["$defs"][input_type.__name__] == input_type.model_json_schema()
    assert schema["$defs"][input_type.__name__]["additionalProperties"] is False
