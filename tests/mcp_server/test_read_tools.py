"""Tests of the paged read tools, over the MCP protocol."""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from mcp_server.read_tools import (
    ALL_FIELDS,
    DEFAULT_LIMIT,
    DEFAULT_RAW_FILE_FIELDS,
    GRADIENT_LENGTH_DEFAULT_MAX_AGE,
    MAX_LIMIT,
    METRICS_ID_FIELDS,
    RAW_FILE_FIELDS,
    get_raw_files,
)
from shared.db.raw_files import RawFileFilter
from shared.domain.errors import NotFoundError
from shared.domain.settings import SettingsStatus
from tests.mcp_server.protocol_client import call_tool
from tests.shared.factories import (
    kraken_status,
    project,
    project_settings,
    settings,
)

TOTAL = 7


@pytest.fixture
def mock_projects() -> Iterator[dict[str, MagicMock]]:
    """The queries of the project tool: project `P1` with one assignment, of several projects in all."""
    with (
        patch("shared.db.projects.find", return_value=[project()]) as find,
        patch("shared.db.projects.count", return_value=TOTAL) as count,
        patch(
            "shared.db.project_settings.find", return_value=[project_settings()]
        ) as find_assignments,
    ):
        yield {"find": find, "count": count, "find_assignments": find_assignments}


@pytest.fixture
def mock_settings() -> Iterator[dict[str, MagicMock]]:
    """The queries of the settings tools: `fallback_v7`, of several settings in all."""
    with (
        patch("shared.db.settings.find", return_value=[settings()]) as find,
        patch("shared.db.settings.count", return_value=TOTAL) as count,
        patch("shared.db.settings.get", return_value=settings()) as get,
    ):
        yield {"find": find, "count": count, "get": get}


def test_get_projects_returns_a_page_with_assignments(
    mock_projects: dict[str, MagicMock],
) -> None:
    """Test that a call without arguments returns the first page, each project with its assignments and their ids."""
    failed, result = call_tool("get_projects", {})

    assert not failed, result
    assert (result["total"], result["offset"], result["limit"]) == (
        TOTAL,
        0,
        DEFAULT_LIMIT,
    )
    assert result["data"] == [
        {
            "id": "P1",
            "name": "Project 1",
            "description": "desc",
            "status": "active",
            # without `owner_email`: a field without a value is left out
            "created_at_": "2024-01-01T12:00:00Z",
            "settings": [
                {
                    "id": "assignment1",
                    "project_id": "P1",
                    "settings_id": "fallback_v7",
                    "name": "fallback",
                    "version": 7,
                    "scopes": ["*"],
                    "excluded_scopes": [],
                    "raw_file_id_filter": [],
                    "raw_file_id_exclude_filter": [],
                }
            ],
        }
    ]
    mock_projects["find"].assert_called_once_with(
        ids=None, limit=DEFAULT_LIMIT, offset=0
    )
    mock_projects["find_assignments"].assert_called_once_with(["P1"])


def test_get_projects_passes_filter_and_page(
    mock_projects: dict[str, MagicMock],
) -> None:
    """Test that the project id and the page reach the queries."""
    failed, result = call_tool(
        "get_projects", {"project_id": "P1", "limit": MAX_LIMIT, "offset": 40}
    )

    assert not failed, result
    assert (result["offset"], result["limit"]) == (40, MAX_LIMIT)
    mock_projects["find"].assert_called_once_with(
        ids=["P1"], limit=MAX_LIMIT, offset=40
    )
    mock_projects["count"].assert_called_once_with(ids=["P1"])


@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        ("get_projects", {"limit": MAX_LIMIT + 1}),
        ("get_projects", {"limit": 0}),
        ("get_projects", {"offset": -1}),
        ("get_settings", {"limit": MAX_LIMIT + 1}),
        ("get_settings", {"limit": 0}),
        ("get_raw_files", {"limit": MAX_LIMIT + 1}),
    ],
)
def test_page_out_of_bounds_is_a_tool_error(
    mock_projects: dict[str, MagicMock],
    mock_settings: dict[str, MagicMock],
    tool: str,
    arguments: dict[str, Any],
) -> None:
    """Test that no list tool returns more than the maximum page, or accepts a senseless page."""
    failed, error = call_tool(tool, arguments)

    assert failed
    assert next(iter(arguments)) in error
    # pydantic's link to its documentation is noise for a client
    assert "pydantic.dev" not in error
    mock_projects["find"].assert_not_called()
    mock_settings["find"].assert_not_called()


def test_get_settings_returns_a_page(mock_settings: dict[str, MagicMock]) -> None:
    """Test that the versions of a name are returned as a page of settings."""
    failed, result = call_tool("get_settings", {"name": "fallback", "limit": 5})

    assert not failed, result
    assert (result["total"], result["offset"], result["limit"]) == (TOTAL, 0, 5)
    assert [(s["id"], s["name"], s["version"]) for s in result["data"]] == [
        ("fallback_v7", "fallback", 7)
    ]
    assert result["data"][0]["created_at_"] == "2024-01-01T12:00:00Z"
    mock_settings["find"].assert_called_once_with(name="fallback", limit=5, offset=0)
    mock_settings["count"].assert_called_once_with(name="fallback")


def test_get_settings_by_id(mock_settings: dict[str, MagicMock]) -> None:
    """Test that settings are returned by their unique name."""
    failed, result = call_tool("get_settings_by_id", {"settings_id": "fallback_v7"})

    assert not failed, result
    assert (result["id"], result["software_type"]) == ("fallback_v7", "alphadia")
    mock_settings["get"].assert_called_once_with("fallback_v7")


@pytest.mark.parametrize(
    ("stored", "message"),
    [
        (NotFoundError("No settings nosuch_v1"), "No settings nosuch_v1"),
        # deleted settings are not revealed
        (settings(status=SettingsStatus.DELETED), "No settings fallback_v7"),
    ],
)
def test_get_settings_by_unknown_id_is_a_tool_error(
    mock_settings: dict[str, MagicMock], stored: Any, message: str
) -> None:
    """Test that missing and deleted settings are reported alike, with the message of the query."""
    if isinstance(stored, Exception):
        mock_settings["get"].side_effect = stored
    else:
        mock_settings["get"].return_value = stored

    failed, error = call_tool("get_settings_by_id", {"settings_id": "fallback_v7"})

    assert failed
    assert error == f"Error executing tool get_settings_by_id: {message}"


def test_get_options_lists_what_new_settings_and_assignments_can_have() -> None:
    """Test that the options hold what depends on a software type, what a runner can run, and the scopes."""
    failed, result = call_tool("get_options", {})

    assert not failed, result
    software_types = {
        entry["software_type"]: entry for entry in result["software_types"]
    }
    assert software_types["msqc"] == {
        "software_type": "msqc",
        "metrics_types": ["msqc", "custom"],
        "slurm_cpus_per_task": 2,
        "slurm_mem": "31G",
        "slurm_time": "00:10:00",
        "num_threads": 2,
    }
    # the runners and the instrument of the built-in `_test_` yaml
    runners = {
        entry["runner_name"]: entry["software_types"] for entry in result["runners"]
    }
    assert runners["slurm"] == list(software_types)
    assert "custom" in runners["docker"]
    assert not {"alphadia", "msqc", "skyline"} & set(runners["docker"])
    assert result["scopes"] == ["*", "thermo", "bruker", "sciex", "_test1_"]


@patch("shared.db.status.find")
def test_get_status_returns_all_entities_on_one_page(mock_find: MagicMock) -> None:
    """Test that the status of every entity is returned, the page spanning all of them."""
    mock_find.return_value = [
        kraken_status(),
        kraken_status(id="backup", entity_type="file_system", free_space_gb=5),
    ]

    failed, result = call_tool("get_status", {})

    assert not failed, result
    assert (result["total"], result["offset"], result["limit"]) == (2, 0, 2)
    assert result["data"][1] == {
        "id": "backup",
        "status": "ok",
        "free_space_gb": 5,
        "entity_type": "file_system",
        "updated_at_": "2024-01-01T12:00:00Z",
    }


@pytest.fixture
def mock_count() -> Iterator[MagicMock]:
    """The count query of the raw file tool."""
    with patch("shared.db.raw_files.count", return_value=TOTAL) as count:
        yield count


def test_get_raw_files_returns_a_page_of_the_default_fields(
    mock_db: dict[str, MagicMock],
    mock_count: MagicMock,  # noqa: ARG001
) -> None:
    """Test that the default is the first page with four exact fields per raw file, with no metrics queried."""
    failed, result = call_tool("get_raw_files", {})

    assert not failed, result
    assert (result["total"], result["offset"], result["limit"]) == (
        TOTAL,
        0,
        DEFAULT_LIMIT,
    )
    assert result["data"][0] == {
        "id": "f1",
        "instrument_id": "inst1",
        "status": "done",
        # not cut to the second
        "created_at": "2025-01-02T03:04:05.000678Z",
    }
    mock_db["find"].assert_called_once_with(
        RawFileFilter(), limit=DEFAULT_LIMIT, offset=0, include_file_info=False
    )
    mock_db["latest"].assert_not_called()


def test_get_raw_files_returns_the_requested_fields_that_have_a_value(
    mock_db: dict[str, MagicMock],  # noqa: ARG001
    mock_count: MagicMock,  # noqa: ARG001
) -> None:
    """Test that the ID and the requested fields are returned, and of those only the ones with a value."""
    failed, result = call_tool("get_raw_files", {"fields": ["size", "status_details"]})

    assert not failed, result
    assert result["data"] == [
        {"id": "f1", "size": 1024},
        {"id": "f2", "size": 1024, "status_details": "oops"},
    ]


def test_get_raw_files_returns_the_default_fields_for_no_fields(
    mock_db: dict[str, MagicMock],  # noqa: ARG001
    mock_count: MagicMock,  # noqa: ARG001
) -> None:
    """Test that an empty list of fields selects the default fields."""
    failed, result = call_tool("get_raw_files", {"fields": []})

    assert not failed, result
    assert all(
        set(raw_file) == set(DEFAULT_RAW_FILE_FIELDS) for raw_file in result["data"]
    )


def test_get_raw_files_returns_all_fields_on_request(
    mock_db: dict[str, MagicMock],  # noqa: ARG001
    mock_count: MagicMock,  # noqa: ARG001
) -> None:
    """Test that the wildcard selects every raw file field with a value, and nothing that is not loaded."""
    failed, result = call_tool("get_raw_files", {"fields": [ALL_FIELDS]})

    assert not failed, result
    returned = set(result["data"][1])
    assert {"original_name", "status_details", "updated_at_", "backup_path"} <= returned
    assert returned <= set(RAW_FILE_FIELDS)


# also next to the wildcard
@pytest.mark.parametrize("fields", [["id", "nosuch"], [ALL_FIELDS, "nosuch"]])
def test_get_raw_files_refuses_an_unknown_field(
    mock_db: dict[str, MagicMock], fields: list[str]
) -> None:
    """Test that an unknown field fails the call and names the known ones, before any query."""
    failed, error = call_tool("get_raw_files", {"fields": fields})

    assert failed
    assert "Unknown fields ['nosuch']" in error
    assert "original_name" in error
    mock_db["find"].assert_not_called()


def test_get_raw_files_describes_every_field() -> None:
    """Test that the tool description names every field that can be requested."""
    assert all(
        f"`{field}`" in (get_raw_files.__doc__ or "") for field in RAW_FILE_FIELDS
    )


@pytest.mark.parametrize(
    ("gradient_length", "expected_ids"),
    [
        (21.0, ["f1"]),
        # the gradient length of any metrics type counts
        (44.0, ["f1"]),
        (99.0, []),
    ],
)
def test_get_raw_files_filters_by_gradient_length_before_paging(
    mock_db: dict[str, MagicMock],
    mock_count: MagicMock,
    gradient_length: float,
    expected_ids: list[str],
) -> None:
    """Test that raw files without a matching gradient length are left out, and that the total counts the rest."""
    failed, result = call_tool(
        "get_raw_files",
        {"gradient_length": gradient_length, "instrument_ids": ["inst1"]},
    )

    assert not failed, result
    assert [raw_file["id"] for raw_file in result["data"]] == expected_ids
    assert result["total"] == len(expected_ids)
    # the metrics are read for the filter, but returned only on request
    assert all("metrics" not in raw_file for raw_file in result["data"])
    # all matches of the other filters are read, of the last 30 days, and not counted in the database
    (where,) = mock_db["find"].call_args.args
    assert mock_db["find"].call_args.kwargs == {}
    assert where == RawFileFilter(
        instrument_ids=["inst1"], created_after=where.created_after
    )
    mock_count.assert_not_called()
    # the bound is taken from the clock, so compare with a margin
    age = datetime.now(tz=UTC) - where.created_after
    assert timedelta(0) <= age - GRADIENT_LENGTH_DEFAULT_MAX_AGE < timedelta(minutes=1)


def test_get_raw_files_searches_the_30_days_before_a_given_upper_bound(
    mock_db: dict[str, MagicMock],
    mock_count: MagicMock,  # noqa: ARG001
) -> None:
    """Test that the default time range of the gradient length filter ends at `created_before`."""
    failed, result = call_tool(
        "get_raw_files",
        {"gradient_length": 21.0, "created_before": "2026-02-01T00:00:00Z"},
    )

    assert not failed, result
    created_before = datetime(2026, 2, 1, tzinfo=UTC)
    assert mock_db["find"].call_args.args[0] == RawFileFilter(
        created_after=created_before - GRADIENT_LENGTH_DEFAULT_MAX_AGE,
        created_before=created_before,
    )


def test_get_raw_files_pages_after_the_gradient_length_filter(
    mock_db: dict[str, MagicMock],
    mock_count: MagicMock,  # noqa: ARG001
) -> None:
    """Test that offset and limit apply to the raw files that passed the gradient length filter."""
    failed, result = call_tool(
        "get_raw_files",
        {
            "gradient_length": 21.0,
            "created_after": "2026-01-05T09:00:00Z",
            "offset": 1,
            "include_metrics": True,
        },
    )

    assert not failed, result
    assert (result["total"], result["data"]) == (1, [])
    # a given bound is kept
    assert mock_db["find"].call_args.args[0].created_after == datetime(
        2026, 1, 5, 9, tzinfo=UTC
    )


def test_get_raw_files_takes_an_empty_list_as_no_filter(
    mock_db: dict[str, MagicMock],
    mock_count: MagicMock,  # noqa: ARG001
) -> None:
    """Test that an empty list filters nothing, where the query would match no raw file."""
    failed, result = call_tool(
        "get_raw_files", {"instrument_ids": [], "statuses": [], "ids": []}
    )

    assert not failed, result
    assert mock_db["find"].call_args.args[0] == RawFileFilter()


def test_get_raw_files_passes_filters_and_adds_metrics(
    mock_db: dict[str, MagicMock], mock_count: MagicMock
) -> None:
    """Test that every filter reaches the query, and that the metrics are added on request."""
    failed, result = call_tool(
        "get_raw_files",
        {
            "created_after": "2026-01-05T09:00:00Z",
            "created_before": "2026-01-06T09:00:00Z",
            "instrument_ids": ["inst1", "inst2"],
            "project_id": "P1",
            "name_contains": "hela",
            "statuses": ["error", "quanting_failed"],
            "ids": ["f1", "f2"],
            "limit": 2,
            "offset": 4,
            "include_metrics": True,
        },
    )

    assert not failed, result
    where = RawFileFilter(
        ids=["f1", "f2"],
        instrument_ids=["inst1", "inst2"],
        project_id="P1",
        name_contains="hela",
        statuses=["error", "quanting_failed"],
        created_after=datetime(2026, 1, 5, 9, tzinfo=UTC),
        created_before=datetime(2026, 1, 6, 9, tzinfo=UTC),
    )
    mock_db["find"].assert_called_once_with(
        where, limit=2, offset=4, include_file_info=False
    )
    mock_count.assert_called_once_with(where)
    assert [m["type"] for m in result["data"][0]["metrics"]] == ["alphadia", "msqc"]
    # not rounded
    assert result["data"][0]["metrics"][0]["gradient_length"] == 21.123456
    assert result["data"][1]["metrics"] == []


@pytest.mark.parametrize(
    ("metrics_fields", "expected_fields"),
    [
        # the default fields, of which msqc has one
        (
            None,
            [
                {*METRICS_ID_FIELDS, "proteins", "precursors", "gradient_length"},
                {*METRICS_ID_FIELDS, "gradient_length"},
            ],
        ),
        (
            [],
            [
                {*METRICS_ID_FIELDS, "proteins", "precursors", "gradient_length"},
                {*METRICS_ID_FIELDS, "gradient_length"},
            ],
        ),
        # a field that only one metrics type has
        (["pressure"], [set(METRICS_ID_FIELDS), {*METRICS_ID_FIELDS, "pressure"}]),
        (
            [ALL_FIELDS],
            [
                {
                    *METRICS_ID_FIELDS,
                    "proteins",
                    "precursors",
                    "gradient_length",
                    "output_path",
                },
                {*METRICS_ID_FIELDS, "gradient_length", "pressure"},
            ],
        ),
    ],
)
def test_get_raw_files_returns_the_requested_metrics_fields(
    mock_db: dict[str, MagicMock],  # noqa: ARG001
    mock_count: MagicMock,  # noqa: ARG001
    metrics_fields: list[str] | None,
    expected_fields: list[set[str]],
) -> None:
    """Test that each metrics entry has its identifying fields and the requested ones it has a value for."""
    failed, result = call_tool(
        "get_raw_files", {"include_metrics": True, "metrics_fields": metrics_fields}
    )

    assert not failed, result
    assert [set(m) for m in result["data"][0]["metrics"]] == expected_fields
