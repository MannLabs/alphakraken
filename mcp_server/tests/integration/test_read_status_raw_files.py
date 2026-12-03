"""Integration tests of the status tool and the paged raw file tool, with the REST API as reference."""

from collections.abc import Callable
from typing import Any

import httpx
import pytest

from mcp_server.tests.reference import without_nulls
from shared.db import status as status_store
from shared.domain.raw_files import RawFileStatus
from shared.domain.status import KrakenStatusEntities

ToolCall = Callable[[str, dict[str, Any]], tuple[bool, Any]]

# of shared/tests/integration_seed.py
SEED_INSTRUMENT_ID = "_test1_"
SEED_FILE_ID = "20260105_test1_HLA_A1.raw"
SEED_FILE_CREATED_AT = "2026-01-05T09:00:00Z"
SEED_PROJECT_ID = "SEEDACTIVE"
SEED_GRADIENT_LENGTH = 21.5
MCP_DEFAULT_LIMIT = 20
REST_MAX_LIMIT = 1000


def _rest_raw_files(rest: httpx.Client, **params: Any) -> dict[str, Any]:
    response = rest.get("/raw_files/", params=params)
    response.raise_for_status()
    # a tool leaves out the fields without a value
    return without_nulls(response.json())


def test_status_equals_rest(
    rest: httpx.Client, call_tool: ToolCall, unique_id: str
) -> None:
    """The status tool returns the one page REST returns, with every kind of entity."""
    # the seed has no status
    file_system = f"{unique_id}_fs"
    status_store.update(unique_id, status="ok", status_details="", free_space_gb=42)
    status_store.update(
        file_system,
        status="ok",
        status_details="",
        free_space_gb=7,
        entity_type=KrakenStatusEntities.FILE_SYSTEM,
    )

    failed, result = call_tool("get_status", {})

    assert not failed, result
    assert result == without_nulls(rest.get("/status/").json())
    entity_types = {entry["id"]: entry["entity_type"] for entry in result["data"]}
    assert entity_types[unique_id] == KrakenStatusEntities.INSTRUMENT
    assert entity_types[file_system] == KrakenStatusEntities.FILE_SYSTEM


@pytest.mark.parametrize("include_metrics", [False, True])
def test_raw_files_default_page_equals_rest(
    rest: httpx.Client, call_tool: ToolCall, *, include_metrics: bool
) -> None:
    """With all fields, the newest raw files equal those of REST, with and without metrics."""
    failed, result = call_tool(
        "get_raw_files",
        {
            "fields": ["*"],
            "metrics_fields": ["*"],
            "include_metrics": include_metrics,
        },
    )

    assert not failed, result
    assert result == _rest_raw_files(
        rest, limit=MCP_DEFAULT_LIMIT, include_metrics=include_metrics
    )
    assert result["data"]


def test_raw_files_have_no_metrics_by_default(call_tool: ToolCall) -> None:
    """Unlike REST, the tool returns four fields and no metrics unless asked."""
    failed, result = call_tool("get_raw_files", {"limit": 1})

    assert not failed, result
    assert set(result["data"][0]) == {"id", "instrument_id", "status", "created_at"}


def test_raw_files_with_requested_fields(
    rest: httpx.Client, call_tool: ToolCall
) -> None:
    """Requested fields have the values of REST; an unknown field is refused, naming the known ones."""
    failed, result = call_tool(
        "get_raw_files", {"fields": ["id", "project_id", "size"], "limit": 100}
    )

    assert not failed, result
    expected = _rest_raw_files(rest, limit=100, include_metrics=False)["data"]
    assert result["data"] == [
        {
            field: raw_file[field]
            for field in ("id", "project_id", "size")
            if field in raw_file
        }
        for raw_file in expected
    ]

    failed, error = call_tool("get_raw_files", {"fields": ["nosuch"]})

    assert failed
    assert "nosuch" in error
    assert "original_name" in error


def test_raw_files_by_ids(call_tool: ToolCall) -> None:
    """The ID filter returns the raw files with exactly these IDs; an unknown ID is left out."""
    failed, result = call_tool(
        "get_raw_files", {"ids": [SEED_FILE_ID, "no_such_file.raw"]}
    )

    assert not failed, result
    assert [raw_file["id"] for raw_file in result["data"]] == [SEED_FILE_ID]
    assert result["total"] == 1


def test_raw_files_by_gradient_length(rest: httpx.Client, call_tool: ToolCall) -> None:
    """The gradient length filter keeps the raw files that REST shows with that gradient length."""
    failed, result = call_tool(
        "get_raw_files",
        {
            "gradient_length": SEED_GRADIENT_LENGTH,
            "created_after": SEED_FILE_CREATED_AT,
            "limit": 100,
        },
    )

    assert not failed, result
    expected = [
        raw_file["id"]
        for raw_file in _rest_raw_files(
            rest, date_from=SEED_FILE_CREATED_AT, limit=REST_MAX_LIMIT
        )["data"]
        if any(
            metrics.get("gradient_length") == SEED_GRADIENT_LENGTH
            for metrics in raw_file["metrics"]
        )
    ]
    assert [raw_file["id"] for raw_file in result["data"]] == expected
    assert result["total"] == len(expected)
    assert SEED_FILE_ID in expected

    # without a time only the last 30 days are searched, and the seed file is older
    failed, recent = call_tool(
        "get_raw_files", {"gradient_length": SEED_GRADIENT_LENGTH, "limit": 100}
    )

    assert not failed, recent
    assert SEED_FILE_ID not in [raw_file["id"] for raw_file in recent["data"]]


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
            "fields": ["*"],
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
