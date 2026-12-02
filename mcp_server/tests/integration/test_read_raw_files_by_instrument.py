"""Integration tests of the three read tools of the MCP server, with the REST API as reference."""

from collections.abc import Callable
from datetime import datetime
from typing import Any

import httpx

ToolCall = Callable[[str, dict[str, Any]], tuple[bool, Any]]

# files of shared/tests/integration_seed.py: with two metrics types, with one, without metrics
SEED_FILE_IDS = [
    "20260105_test1_HLA_A1.raw",
    "20260106_tims1_B2.d",
    "20260107_test1_C3.raw",
]
SEED_INSTRUMENT_ID = "_test1_"
INSTRUMENT_ENTITY_TYPE = "instrument"
# the seed files are older than the default of the tool
ANY_AGE_IN_DAYS = 36500
MAX_LIMIT = 1000
BASIC_METRICS_KEYS = {"type", "proteins", "gradient_length"}


def _rest_raw_files(rest: httpx.Client, **params: str) -> dict[str, dict[str, Any]]:
    """Return the raw files REST lists for the filter, by id."""
    response = rest.get("/raw_files/", params={"limit": MAX_LIMIT, **params})
    response.raise_for_status()
    return {raw_file["id"]: raw_file for raw_file in response.json()["data"]}


def _to_minute(timestamp: str) -> datetime:
    return datetime.fromisoformat(timestamp).replace(second=0, microsecond=0)


def _with_time_to_second(metrics: dict[str, Any]) -> dict[str, Any]:
    """Return the metrics with their time cut to the second, as the tool cuts it."""
    created_at = datetime.fromisoformat(metrics["created_at"]).replace(microsecond=0)
    return {**metrics, "created_at": created_at}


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


def test_raw_files_by_names_equal_rest(rest: httpx.Client, call_tool: ToolCall) -> None:
    """Raw file fields and all metrics equal those of REST; the creation time is cut to the minute."""
    failed, result = call_tool(
        "get_raw_files_by_names", {"raw_file_names": SEED_FILE_IDS}
    )

    assert not failed, result
    expected = _rest_raw_files(rest)
    assert {entry["raw_file"]["name"] for entry in result} == set(SEED_FILE_IDS)
    for entry in result:
        raw_file, reference = entry["raw_file"], expected[entry["raw_file"]["name"]]
        # the tool leaves out a field without value, here the size
        assert (
            raw_file["instrument_id"],
            raw_file["status"],
            raw_file.get("size"),
        ) == (
            reference["instrument_id"],
            reference["status"],
            reference["size"],
        )
        assert _to_minute(raw_file["created_at"]) == _to_minute(reference["created_at"])
        # the seed values have at most five significant digits, so the tool does not round them
        assert [_with_time_to_second(metrics) for metrics in entry["metrics"]] == [
            _with_time_to_second(metrics) for metrics in reference["metrics"]
        ]


def test_raw_files_by_unknown_name_is_empty(call_tool: ToolCall) -> None:
    """A name without a raw file gives an empty list, no error."""
    failed, result = call_tool(
        "get_raw_files_by_names", {"raw_file_names": ["no_such_file.raw"]}
    )

    assert not failed, result
    assert result == []


def test_raw_files_for_instrument_equal_rest(
    rest: httpx.Client, call_tool: ToolCall
) -> None:
    """The tool lists the files REST lists for the instrument, with the basic metrics only."""
    failed, result = call_tool(
        "get_raw_files_for_instrument",
        {"instrument_id": SEED_INSTRUMENT_ID, "max_age_in_days": ANY_AGE_IN_DAYS},
    )

    assert not failed, result
    expected = _rest_raw_files(rest, instrument_id=SEED_INSTRUMENT_ID)
    assert {entry["raw_file"]["name"] for entry in result} == set(expected)
    assert SEED_FILE_IDS[0] in expected
    for entry in result:
        for metrics in entry["metrics"]:
            assert metrics.keys() <= BASIC_METRICS_KEYS


def test_raw_files_for_instrument_by_name_equal_rest(
    rest: httpx.Client, call_tool: ToolCall
) -> None:
    """The name search string selects the files that `name_contains` selects in REST."""
    failed, result = call_tool(
        "get_raw_files_for_instrument",
        {
            "instrument_id": SEED_INSTRUMENT_ID,
            "name_search_string": "hla",
            "max_age_in_days": ANY_AGE_IN_DAYS,
        },
    )

    assert not failed, result
    expected = _rest_raw_files(
        rest, instrument_id=SEED_INSTRUMENT_ID, name_contains="hla"
    )
    assert {entry["raw_file"]["name"] for entry in result} == set(expected)
    assert SEED_FILE_IDS[0] in expected


def test_raw_files_of_default_age_leave_out_the_seed(call_tool: ToolCall) -> None:
    """Without a maximum age only the last 30 days are searched."""
    failed, result = call_tool(
        "get_raw_files_for_instrument", {"instrument_id": SEED_INSTRUMENT_ID}
    )

    assert not failed, result
    assert SEED_FILE_IDS[0] not in {entry["raw_file"]["name"] for entry in result}
