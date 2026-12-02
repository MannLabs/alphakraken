"""Integration test of the tool listing the instruments, with the REST API as reference."""

from collections.abc import Callable
from typing import Any

import httpx

ToolCall = Callable[[str, dict[str, Any]], tuple[bool, Any]]

INSTRUMENT_ENTITY_TYPE = "instrument"


def test_available_instruments_are_those_with_a_status(
    rest: httpx.Client, call_tool: ToolCall
) -> None:
    """The tool lists the instruments that REST reports a status for."""
    failed, result = call_tool("get_available_instruments", {})

    assert not failed, result
    status = rest.get("/status/").json()["data"]
    assert {entry["instrument_id"] for entry in result} == {
        entry["id"]
        for entry in status
        if entry["entity_type"] == INSTRUMENT_ENTITY_TYPE
    }
