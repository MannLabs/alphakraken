"""Tests of the tools as a client sees them, over the MCP protocol."""

from unittest.mock import MagicMock, patch

from mcp_server.tests.protocol_client import call_tool, over_protocol
from shared.api_responses import DATABASE_ERROR_DETAIL
from shared.db.raw_files import RawFileFilter
from shared.domain.errors import DatabaseError


def test_listed_tools() -> None:
    """Test that the tools are listed with their arguments, the required ones marked."""
    listed = over_protocol(lambda client: client.list_tools()).tools

    assert {
        tool.name: (
            set(tool.input_schema["properties"]),
            set(tool.input_schema.get("required", [])),
        )
        for tool in listed
    } == {
        "get_available_instruments": (set(), set()),
        "get_projects": ({"project_id", "limit", "offset"}, set()),
        "get_settings": ({"name", "limit", "offset"}, set()),
        "get_settings_by_id": ({"settings_id"}, {"settings_id"}),
        "get_status": (set(), set()),
        "get_options": (set(), set()),
        "get_users": (set(), set()),
        "get_raw_files": (
            {
                "created_after",
                "created_before",
                "instrument_ids",
                "project_id",
                "name_contains",
                "statuses",
                "ids",
                "gradient_length",
                "fields",
                "limit",
                "offset",
                "include_metrics",
            },
            set(),
        ),
    }


@patch("shared.db.status.instrument_ids", return_value=["inst1", "inst2"])
def test_get_available_instruments(mock_instrument_ids: MagicMock) -> None:  # noqa: ARG001
    """Test that the instruments arrive as a list of dicts."""
    failed, result = call_tool("get_available_instruments", {})

    assert not failed
    assert result == [{"instrument_id": "inst1"}, {"instrument_id": "inst2"}]


def test_database_failure_is_a_tool_error_without_the_driver_message(
    mock_db: dict[str, MagicMock],
) -> None:
    """Test that a failing query fails the call, with a fixed text instead of the driver's."""
    mock_db["find"].side_effect = DatabaseError("mongo1:27017: connection refused")

    failed, error = call_tool("get_raw_files", {})

    assert failed
    assert error == f"Error executing tool get_raw_files: {DATABASE_ERROR_DETAIL}"


def test_crash_is_a_tool_error_naming_only_the_tool(
    mock_db: dict[str, MagicMock],
) -> None:
    """Test that an unexpected exception tells the client nothing but the tool name."""
    mock_db["find"].side_effect = RuntimeError("secret detail")

    failed, error = call_tool("get_raw_files", {})

    assert failed
    assert error == "Error executing tool get_raw_files"


@patch("shared.db.raw_files.count", return_value=2)
def test_unknown_argument_of_flat_tool_is_dropped(
    mock_count: MagicMock,  # noqa: ARG001
    mock_db: dict[str, MagicMock],
) -> None:
    """Test that a misspelled argument is ignored, not rejected: its default applies silently."""
    failed, _ = call_tool("get_raw_files", {"name_contain": "hela"})

    assert not failed
    assert mock_db["find"].call_args.args[0] == RawFileFilter()


def test_missing_argument_is_a_tool_error() -> None:
    """Test that a call without a required argument fails before the tool runs."""
    failed, error = call_tool("get_settings_by_id", {})

    assert failed
    assert "settings_id" in error
