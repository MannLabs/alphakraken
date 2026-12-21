"""Tests of which tools the server offers, depending on its environment."""

import pytest
from mcp.server.mcpserver import MCPServer

from mcp_server.middleware import API_KEY_ENV_VAR
from mcp_server.server import (
    DESTRUCTIVE_TOOLS,
    KEYED_READ_TOOLS,
    OPEN_TOOLS,
    WRITE_TOOLS,
    build_server,
)
from mcp_server.write_tools import DESTRUCTIVE_TOOLS_ENV_VAR
from tests.mcp_server.protocol_client import over_protocol

READS = {tool.__name__ for tool in (*OPEN_TOOLS, *KEYED_READ_TOOLS)}
WRITES = {tool.__name__ for tool in WRITE_TOOLS}
DESTRUCTIVE = {tool.__name__ for tool in DESTRUCTIVE_TOOLS}


def _listed(server: MCPServer) -> dict[str, bool | None]:
    """Return the destructive hint of every listed tool."""
    return {
        tool.name: tool.annotations.destructive_hint  # type: ignore[ty:missing-union-attribute]
        for tool in over_protocol(lambda client: client.list_tools(), server).tools
    }


def test_reads_carry_the_read_only_hint(write_server: MCPServer) -> None:
    """A client can tell the reads from the writes, which would otherwise all count as destructive."""
    listed = over_protocol(lambda client: client.list_tools(), write_server).tools

    assert {tool.name for tool in listed if tool.annotations.read_only_hint} == READS  # type: ignore[ty:missing-union-attribute]


@pytest.mark.parametrize(
    ("key", "switch", "expected_writes"),
    [
        # without a key the server only reads, whatever the switch says
        (None, None, set()),
        ("", "true", set()),
        (None, "true", set()),
        # with a key it writes, but nothing final
        ("some-key", None, WRITES),
        ("some-key", "", WRITES),
        ("some-key", "false", WRITES),
        ("some-key", "yes", WRITES),
        ("some-key", "true", WRITES | DESTRUCTIVE),
        ("some-key", "TRUE", WRITES | DESTRUCTIVE),
    ],
)
def test_write_tools_are_listed_only_if_enabled(
    monkeypatch: pytest.MonkeyPatch,
    key: str | None,
    switch: str | None,
    expected_writes: set[str],
) -> None:
    """Write tools need a configured key, the final ones the switch on top."""
    for name, value in ((API_KEY_ENV_VAR, key), (DESTRUCTIVE_TOOLS_ENV_VAR, switch)):
        if value is None:
            monkeypatch.delenv(name, raising=False)
        else:
            monkeypatch.setenv(name, value)

    listed = _listed(build_server())

    assert set(listed) == READS | expected_writes


def test_destructive_tools_carry_the_hint(write_server: MCPServer) -> None:
    """A client can tell the tools that remove or finalize from the other writes; reads carry no destructive hint."""
    listed = _listed(write_server)

    assert WRITES
    assert DESTRUCTIVE
    # with the destructive tools enabled, creating settings can archive the previous version
    removing = DESTRUCTIVE | {"delete_assignment", "create_settings"}
    assert {name for name, hint in listed.items() if hint is True} == removing
    assert {name for name, hint in listed.items() if hint is False} == WRITES - removing
    assert {name for name, hint in listed.items() if hint is None} == READS


def test_create_settings_is_not_hinted_without_the_destructive_tools(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without the switch, creating settings cannot archive, so it carries no destructive hint."""
    monkeypatch.setenv(API_KEY_ENV_VAR, "some-key")
    monkeypatch.delenv(DESTRUCTIVE_TOOLS_ENV_VAR, raising=False)

    listed = _listed(build_server())

    assert listed["create_settings"] is False
    assert listed["delete_assignment"] is True
