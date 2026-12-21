"""Fixtures of the integration tests: the MCP server in-process against a real MongoDB, cf. README.md.

The REST API runs in the same process against the same database, as the reference of the results.
"""

import uuid
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient
from mcp.server.mcpserver import MCPServer

from mcp_server.middleware import API_KEY_ENV_VAR as MCP_API_KEY_ENV_VAR
from mcp_server.server import build_server
from mcp_server.tests.protocol_client import call_tool_over_http
from mcp_server.write_tools import DESTRUCTIVE_TOOLS_ENV_VAR, ENABLED
from rest_api.auth import API_KEY_ENV_VAR as REST_API_KEY_ENV_VAR
from rest_api.auth import API_KEY_HEADER as REST_API_KEY_HEADER
from rest_api.main import app
from shared.tests.integration_database import seeded_database

MCP_API_KEY = "integration-mcp-key"
REST_API_KEY = "integration-rest-key"


@pytest.fixture(scope="package", autouse=True)
def database() -> Iterator[None]:
    """A freshly seeded database that `shared.db` is connected to."""
    with seeded_database():
        yield


@pytest.fixture(scope="package", autouse=True)
def api_keys() -> Iterator[None]:
    """Configure the keys of both APIs and enable every tool, for the whole package: the server reads them when it is built and at every call."""
    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.setenv(MCP_API_KEY_ENV_VAR, MCP_API_KEY)
        monkeypatch.setenv(DESTRUCTIVE_TOOLS_ENV_VAR, ENABLED)
        monkeypatch.setenv(REST_API_KEY_ENV_VAR, REST_API_KEY)
        yield


@pytest.fixture(scope="package")
def server(api_keys: None) -> MCPServer:  # noqa: ARG001
    """The MCP server with every tool."""
    return build_server()


@pytest.fixture(scope="package")
def rest() -> TestClient:
    """A client for the REST API, the reference of the MCP results."""
    return TestClient(app)


@pytest.fixture(scope="package")
def call_tool_with_headers(
    server: MCPServer,
) -> Callable[[str, dict[str, Any], dict[str, str]], tuple[bool, Any]]:
    """Call a tool with one HTTP request carrying the given headers; get whether it failed, and its structured result or error text."""

    def call(
        name: str, arguments: dict[str, Any], headers: dict[str, str]
    ) -> tuple[bool, Any]:
        return call_tool_over_http(name, arguments, headers, server)

    return call


@pytest.fixture(scope="package")
def call_tool(
    call_tool_with_headers: Callable[
        [str, dict[str, Any], dict[str, str]], tuple[bool, Any]
    ],
) -> Callable[[str, dict[str, Any]], tuple[bool, Any]]:
    """Call a tool without the key."""

    def call(name: str, arguments: dict[str, Any]) -> tuple[bool, Any]:
        return call_tool_with_headers(name, arguments, {})

    return call


@pytest.fixture(scope="package")
def mcp_key_headers() -> dict[str, str]:
    """The header with the API key that the keyed tools need."""
    return {"Authorization": f"Bearer {MCP_API_KEY}"}


@pytest.fixture(scope="package")
def rest_key_headers() -> dict[str, str]:
    """The header with the API key of the REST API."""
    return {REST_API_KEY_HEADER: REST_API_KEY}


@pytest.fixture
def unique_id() -> str:
    """An id no other test uses, valid as a project id (upper-case letters and digits)."""
    return f"IT{uuid.uuid4().hex[:6].upper()}"
