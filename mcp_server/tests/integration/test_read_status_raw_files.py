"""Integration tests of the status tool and the paged raw file tool, with the REST API as reference."""

from collections.abc import Callable
from typing import Any

import httpx
import pytest

from shared.domain.raw_files import RawFileStatus

ToolCall = Callable[[str, dict[str, Any]], tuple[bool, Any]]

# of shared/tests/integration_seed.py
SEED_INSTRUMENT_ID = "_test1_"
SEED_FILE_ID = "20260105_test1_HLA_A1.raw"
SEED_FILE_CREATED_AT = "2026-01-05T09:00:00Z"
SEED_PROJECT_ID = "SEEDACTIVE"
MCP_DEFAULT_LIMIT = 20


def _rest_raw_files(rest: httpx.Client, **params: Any) -> dict[str, Any]:
    response = rest.get("/raw_files/", params=params)
    response.raise_for_status()
    return response.json()


def test_status_equals_rest(rest: httpx.Client, call_tool: ToolCall) -> None:
    """The status tool returns the one page REST returns."""
    failed, result = call_tool("get_status", {})

    assert not failed, result
    assert result == rest.get("/status/").json()


@pytest.mark.parametrize("include_metrics", [False, True])
def test_raw_files_default_page_equals_rest(
    rest: httpx.Client, call_tool: ToolCall, *, include_metrics: bool
) -> None:
    """The newest raw files equal those of REST, with and without metrics."""
    failed, result = call_tool("get_raw_files", {"include_metrics": include_metrics})

    assert not failed, result
    assert result == _rest_raw_files(
        rest, limit=MCP_DEFAULT_LIMIT, include_metrics=include_metrics
    )
    assert result["data"]


def test_raw_files_have_no_metrics_by_default(call_tool: ToolCall) -> None:
    """Unlike REST, the tool leaves out the metrics unless asked."""
    failed, result = call_tool("get_raw_files", {"limit": 1})

    assert not failed, result
    assert result["data"][0]["metrics"] is None


def test_raw_files_filters_equal_rest(rest: httpx.Client, call_tool: ToolCall) -> None:
    """Instrument, project, name and time filters select what the filters of REST select."""
    failed, result = call_tool(
        "get_raw_files",
        {
            "instrument_ids": [SEED_INSTRUMENT_ID],
            "project_id": SEED_PROJECT_ID,
            "name_contains": "hla",
            "created_after": SEED_FILE_CREATED_AT,
            "created_before": SEED_FILE_CREATED_AT,
        },
    )

    assert not failed, result
    assert result == _rest_raw_files(
        rest,
        limit=MCP_DEFAULT_LIMIT,
        include_metrics=False,
        instrument_id=SEED_INSTRUMENT_ID,
        project_id=SEED_PROJECT_ID,
        name_contains="hla",
        date_from=SEED_FILE_CREATED_AT,
        date_to=SEED_FILE_CREATED_AT,
    )
    assert [raw_file["id"] for raw_file in result["data"]] == [SEED_FILE_ID]


def test_raw_files_of_several_statuses(rest: httpx.Client, call_tool: ToolCall) -> None:
    """One call covers several statuses, which REST needs one call each for."""
    statuses = [RawFileStatus.QUANTING_FAILED, RawFileStatus.DONE]

    failed, result = call_tool("get_raw_files", {"statuses": statuses, "limit": 100})

    assert not failed, result
    expected_total = sum(
        _rest_raw_files(rest, status=status, limit=1)["total"] for status in statuses
    )
    assert result["total"] == expected_total
    assert {raw_file["status"] for raw_file in result["data"]} == set(statuses)


def test_raw_files_of_several_instruments(
    rest: httpx.Client, call_tool: ToolCall
) -> None:
    """One call covers several instruments, which REST needs one call each for."""
    instrument_ids = [SEED_INSTRUMENT_ID, "tims1"]

    failed, result = call_tool(
        "get_raw_files", {"instrument_ids": instrument_ids, "limit": 100}
    )

    assert not failed, result
    expected_total = sum(
        _rest_raw_files(rest, instrument_id=instrument_id, limit=1)["total"]
        for instrument_id in instrument_ids
    )
    assert result["total"] == expected_total
    assert {raw_file["instrument_id"] for raw_file in result["data"]} == set(
        instrument_ids
    )


def test_raw_files_created_after_is_inclusive_and_newest_first(
    call_tool: ToolCall,
) -> None:
    """A poll with the newest creation time seen returns that raw file again, newest first."""
    failed, result = call_tool(
        "get_raw_files",
        {
            "instrument_ids": [SEED_INSTRUMENT_ID],
            "created_after": SEED_FILE_CREATED_AT,
            "limit": 100,
        },
    )

    assert not failed, result
    created = [raw_file["created_at"] for raw_file in result["data"]]
    assert created == sorted(created, reverse=True)
    assert min(created) >= SEED_FILE_CREATED_AT

    # with newer files of the instrument the seed file may be on a later page, so bound both ends
    failed, at_that_time = call_tool(
        "get_raw_files",
        {
            "instrument_ids": [SEED_INSTRUMENT_ID],
            "created_after": SEED_FILE_CREATED_AT,
            "created_before": SEED_FILE_CREATED_AT,
        },
    )

    assert not failed, at_that_time
    assert SEED_FILE_ID in [raw_file["id"] for raw_file in at_that_time["data"]]


def test_raw_files_page_larger_than_the_maximum_is_refused(call_tool: ToolCall) -> None:
    """The tool never returns more than 100 raw files."""
    failed, error = call_tool("get_raw_files", {"limit": 101})

    assert failed
    assert "limit" in error
