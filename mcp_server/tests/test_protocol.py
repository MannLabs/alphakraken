"""Tests of the tools as a client sees them, over the MCP protocol."""

from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from mcp_server.tests.protocol_client import call_tool, over_protocol
from shared.db.raw_files import RawFileFilter


def test_listed_tools() -> None:
    """Test that the tools are listed with their arguments, the required ones marked."""
    listed = over_protocol(lambda session: session.list_tools()).tools

    assert {
        tool.name: (
            set(tool.inputSchema["properties"]),
            set(tool.inputSchema.get("required", [])),
        )
        for tool in listed
    } == {
        "get_available_instruments": (set(), set()),
        "get_raw_files_by_names": ({"raw_file_names"}, {"raw_file_names"}),
        "get_raw_files_for_instrument": (
            {
                "instrument_id",
                "name_search_string",
                "max_age_in_days",
                "gradient_length_filter",
                "only_basic_metrics",
            },
            {"instrument_id"},
        ),
    }


@patch("shared.db.status.instrument_ids", return_value=["inst1", "inst2"])
def test_get_available_instruments(mock_instrument_ids: MagicMock) -> None:  # noqa: ARG001
    """Test that the instruments arrive as a list of dicts."""
    failed, result = call_tool("get_available_instruments", {})

    assert not failed
    assert result == [{"instrument_id": "inst1"}, {"instrument_id": "inst2"}]


def test_get_raw_files_by_names(mock_db: dict[str, MagicMock]) -> None:
    """Test that raw files and metrics arrive as nested dicts, datetimes as text."""
    failed, result = call_tool("get_raw_files_by_names", {"raw_file_names": ["f1"]})

    assert not failed
    assert result[0]["raw_file"] == {
        "instrument_id": "inst1",
        "status": "done",
        "size": 1024,
        "created_at": "2025-01-02T03:04:00+00:00",
        "name": "f1",
    }
    assert [m["type"] for m in result[0]["metrics"]] == ["alphadia", "msqc"]
    mock_db["find"].assert_called_once_with(RawFileFilter(ids=["f1"]))


def test_get_raw_files_for_instrument(mock_db: dict[str, MagicMock]) -> None:
    """Test that the arguments reach the query and the default keeps only the basic metrics."""
    failed, result = call_tool(
        "get_raw_files_for_instrument",
        {"instrument_id": "inst1", "name_search_string": "hela", "max_age_in_days": 7},
    )

    assert not failed
    assert result[0]["metrics"][0] == {
        "type": "alphadia",
        "proteins": 5000,
        "gradient_length": 21.123,
    }
    where = mock_db["find"].call_args.args[0]
    assert (where.instrument_id, where.name_contains) == ("inst1", "hela")


# pinned until the tools report errors as tool errors
@pytest.mark.parametrize(
    ("tool", "arguments", "message"),
    [
        ("get_raw_files_by_names", {"raw_file_names": ["f1"]}, "raw file data"),
        ("get_raw_files_for_instrument", {"instrument_id": "inst1"}, "raw file data"),
    ],
)
def test_failing_query_is_a_successful_call_with_an_error_entry(
    mock_db: dict[str, MagicMock], tool: str, arguments: dict[str, Any], message: str
) -> None:
    """Test that a failing query is no tool error: the client gets its message as the result."""
    mock_db["find"].side_effect = Exception("db down")

    failed, result = call_tool(tool, arguments)

    assert not failed
    assert result == [{"error": f"Failed to retrieve {message}: db down"}]


def test_unknown_argument_of_flat_tool_is_dropped(
    mock_db: dict[str, MagicMock],
) -> None:
    """Test that a misspelled argument is ignored, not rejected: its default applies silently."""
    failed, _ = call_tool(
        "get_raw_files_for_instrument",
        {"instrument_id": "inst1", "name_search_strin": "hela"},
    )

    assert not failed
    assert mock_db["find"].call_args.args[0].name_contains is None


def test_missing_argument_is_a_tool_error(mock_db: dict[str, MagicMock]) -> None:
    """Test that a call without a required argument fails before the tool runs."""
    failed, error = call_tool("get_raw_files_for_instrument", {})

    assert failed
    assert "instrument_id" in error
    mock_db["find"].assert_not_called()
