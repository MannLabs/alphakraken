"""Tests for the service components."""

from datetime import datetime, timedelta

# ruff: noqa: PD901 #  Avoid using the generic variable name `df` for DataFrames
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
import pytz

from webapp.service.components import (
    _get_color,
    display_status,
    get_full_backup_path,
    highlight_status_cell,
    show_date_select,
    show_filter,
    show_throughput_per_day_plot,
)
from webapp.service.timezone import display_now


@pytest.mark.parametrize(
    ("filter_value"),
    [
        ("SOME_t"),
        ("!other_t"),
        ("so(.*)text"),
        ("column1=[0.5,1]"),
        ("column2=so(.*)text"),
        ("column1 = [0.5,1]"),
        ("column2 = so(.*)text"),
    ],
)
@patch("streamlit.text_input")
def test_input_filter_happy_path(
    mock_text_input: MagicMock,
    filter_value: str,
) -> None:
    """Test that the filter returns the correct DataFrame when a match is found."""
    mock_text_input.return_value = filter_value
    df = pd.DataFrame(
        {
            "column1": [1, 2],
            "column2": ["some_text", "other_text"],
        }
    )

    # when
    filtered_df, returned_filter_value, errors = show_filter(
        df, text_to_display="Some Filter"
    )

    assert len(filtered_df) == 1
    assert "some_text" in filtered_df["column2"].to_numpy()
    assert filter_value == returned_filter_value
    assert errors == []


@patch("streamlit.text_input")
def test_input_filter_happy_path_exclusive(mock_text_input: MagicMock) -> None:
    """Test that the filter returns the correct DataFrame when a match is found."""
    mock_text_input.return_value = "!FILTER_text"
    df = pd.DataFrame(
        {
            "column1": ["filter_text", "other_text"],
            "column2": ["other_text", "other_text"],
        }
    )

    # when
    filtered_df, filter_value, errors = show_filter(df, text_to_display="Some Filter")

    assert len(filtered_df) == 1
    assert "filter_text" not in filtered_df["column1"].to_numpy()
    assert filter_value == "!FILTER_text"
    assert errors == []


@patch("streamlit.text_input")
def test_input_filter_range_with_missing_values(mock_text_input: MagicMock) -> None:
    """Test that a range filter excludes rows with missing values instead of raising."""
    mock_text_input.return_value = "column1=[0,1000]"
    df = pd.DataFrame(
        {
            "column1": [1, None, float("nan")],
            "column2": ["some_text", "other_text", "another_text"],
        }
    )

    # when
    filtered_df, filter_value, errors = show_filter(df, text_to_display="Some Filter")

    assert len(filtered_df) == 1
    assert filtered_df["column2"].to_numpy() == ["some_text"]
    assert filter_value == "column1=[0,1000]"
    assert errors == []


@patch("streamlit.text_input")
def test_input_filter_no_match(mock_text_input: MagicMock) -> None:
    """Test that the filter returns an empty DataFrame when no match is found."""
    mock_text_input.return_value = "no_match"
    df = pd.DataFrame(
        {
            "column1": ["filter_text", "other_text"],
            "column2": ["other_text", "filter_text"],
        }
    )

    # when
    filtered_df, filter_value, errors = show_filter(df, text_to_display="Some Filter")

    assert len(filtered_df) == 0
    assert filter_value == "no_match"
    assert errors == []


@patch("streamlit.text_input")
def test_input_filter_bad_regexp(mock_text_input: MagicMock) -> None:
    """Test that the filter returns the correct DataFrame when a match is found but bad regexpt is ignored."""
    mock_text_input.return_value = "FILTER_text & (bad_regexp"
    df = pd.DataFrame(
        {
            "column1": ["filter_text", "other_text"],
            "column2": ["other_text", "other_text"],
        }
    )

    # when
    filtered_df, filter_value, errors = show_filter(df, text_to_display="Some Filter")

    assert len(filtered_df) == 1
    assert "filter_text" in filtered_df["column1"].to_numpy()
    assert filter_value == "FILTER_text & (bad_regexp"
    assert errors == [
        "Could not parse filter (bad_regexp: ignoring it. <class 'pyarrow.lib.ArrowInvalid'>: 'Invalid regular expression: missing ): (bad_regexp'"
    ]


@patch("streamlit.text_input")
def test_input_filter_empty_input(mock_text_input: MagicMock) -> None:
    """Test that the filter returns the original DataFrame when no input is given."""
    mock_text_input.return_value = None
    df = pd.DataFrame(
        {
            "column1": ["filter_text", "other_text"],
            "column2": ["other_text", "filter_text"],
        }
    )

    # when
    filtered_df, filter_value, errors = show_filter(df, text_to_display="Some Filter")

    pd.testing.assert_frame_equal(filtered_df, df)
    assert filter_value is None
    assert errors == []


@patch("streamlit.text_input")
def test_input_filter_combination(mock_text_input: MagicMock) -> None:
    """Test that the filter returns the original DataFrame when inclusive and exclusive filtering are combined."""
    mock_text_input.return_value = "incl & !excl"
    df = pd.DataFrame(
        {
            "column1": ["incl", "incl", "something"],
            "column2": ["something", "excl", "something"],
        }
    )

    # when
    filtered_df, filter_value, errors = show_filter(df, text_to_display="Some Filter")

    assert len(filtered_df) == 1
    assert "incl" in filtered_df["column1"].to_numpy()
    assert "excl" not in filtered_df["column2"].to_numpy()
    assert filter_value == "incl & !excl"
    assert errors == []


@patch("streamlit.date_input")
def test_date_input_happy_path(mock_date_input: MagicMock) -> None:
    """Test that the date filter returns the correct DataFrame when a match is found."""
    mock_date_input.return_value = datetime(2021, 1, 5).date()  # noqa: DTZ001
    df = pd.DataFrame(
        {
            "created_at": [
                datetime(2021, 1, 1, tzinfo=pytz.utc),
                datetime(2021, 1, 10, tzinfo=pytz.utc),
            ],
            "column2": ["file1", "file2"],
        }
    )

    # when
    filtered_df = show_date_select(df)

    assert len(filtered_df) == 1
    assert "file2" in filtered_df["column2"].to_numpy()


@pytest.mark.parametrize(
    ("grouping", "expected_labels", "expected_totals"),
    [
        (
            "days",
            ["2026-08-31", "2026-09-01", "2026-09-07", "2026-10-01"],
            [1, 2, 4, 8],
        ),
        ("weeks", ["2026-W36", "2026-W37", "2026-W40"], [3, 4, 8]),
        ("months", ["2026-08", "2026-09", "2026-10"], [1, 6, 8]),
    ],
)
@patch("webapp.service.components.display_plotly_chart")
def test_show_throughput_per_day_plot_grouping(
    mock_display_plotly_chart: MagicMock,
    grouping: str,
    expected_labels: list[str],
    expected_totals: list[int],
) -> None:
    """Test that bars are aggregated per selected grouping."""
    df = pd.DataFrame(
        {
            "date": [
                "2026-08-31",
                "2026-09-01",
                "2026-09-07",
                "2026-09-07",
                "2026-10-01",
            ],
            "instrument_id": ["i1", "i1", "i1", "i2", "i2"],
            "count": [1, 2, 3, 1, 8],
        }
    )
    display = MagicMock()
    c1, c2, c3 = MagicMock(), MagicMock(), MagicMock()
    display.columns.return_value = [c1, c2, c3, MagicMock()]
    c1.date_input.return_value = datetime(2026, 8, 1).date()  # noqa: DTZ001
    c2.date_input.return_value = datetime(2026, 12, 31).date()  # noqa: DTZ001
    c3.selectbox.return_value = grouping

    # when
    show_throughput_per_day_plot(df, display, value_column="count", y_label="Samples")

    fig = mock_display_plotly_chart.call_args[0][0]
    assert list(fig.data[0].x) == expected_labels
    totals = [
        sum(trace.y[i] for trace in fig.data) for i in range(len(expected_labels))
    ]
    assert totals == expected_totals
    assert len(fig.layout.shapes) == (1 if grouping == "days" else 0)


@patch("streamlit.dataframe")
def test_display_status_with_multiple_instruments(mock_st_dataframe: MagicMock) -> None:
    """Test that the display_status function works correctly."""
    ts1 = datetime(2022, 1, 1, 11, 0, 0, tzinfo=pytz.utc)
    ts2 = datetime(2022, 1, 1, 10, 0, 0, tzinfo=pytz.utc)
    ts3 = datetime(2022, 1, 1, 9, 0, 0, tzinfo=pytz.utc)
    df = pd.DataFrame(
        {
            "instrument_id": ["inst1", "inst1", "inst2", "inst2"],
            "created_at": [ts1, ts2, ts1, ts2],
            "updated_at_": [ts1, ts2, ts1, ts2],
        }
    )

    status_data_df = pd.DataFrame(
        {
            "id": ["inst1", "inst2", "backup"],
            "updated_at_": [
                ts1,
                ts2,
                ts3,
            ],
            "status": ["ok", "error", ""],
            "free_space_gb": [100, 200, 500],
            "status_details": ["", "", ""],
            "entity_type": ["instrument", "instrument", "file_system"],
        }
    )

    # when
    display_status(df, status_data_df)

    mock_st_dataframe.assert_called_once()
    result_df = mock_st_dataframe.call_args_list[0].args[0].data

    # Check that we have both instruments and the filesystem entry
    assert result_df["instrument_id"].tolist() == [
        "inst1",
        "inst2",
        "backup (file system)",
    ]
    # Instruments have file creation/update times, filesystem has "-"
    assert result_df["last_file_creation"].tolist() == [ts1, ts1, "-"]
    assert result_df["last_status_update"].tolist() == [ts1, ts1, "-"]
    assert result_df["last_health_check"].tolist() == [
        pd.to_datetime(ts1),
        pd.to_datetime(ts2),
        pd.to_datetime(ts3),
    ]

    assert result_df["free_space_gb"].tolist() == [100, 200, 500]
    assert "last_file_creation_text" in result_df.columns
    assert "last_status_update_text" in result_df.columns
    assert "last_health_check_text" in result_df.columns


def test_get_color() -> None:
    """Test that the color is returned correctly."""
    now = display_now()
    row = pd.Series(
        {
            "last_file_creation": now - timedelta(hours=1),
            "last_status_update": now - timedelta(hours=3),
            "ignored": "value",
        }
    )

    # when
    result = _get_color(
        row,
        columns=["last_file_creation", "last_status_update"],
        green_ages_m=[2 * 60, 2 * 60],
        red_ages_m=[8 * 60, 8 * 60],
        colormaps=["summer", "summer"],
    )
    assert result == ["background-color: #008066", "background-color: #2a9466", None]


def test_get_status_cell_style() -> None:
    """Test that the status cell is highlighted correctly."""
    status_to_expected_style = {
        "error": ["background-color: darkred"],
        "done": ["background-color: green"],
        "ignored": ["background-color: lightgray"],
        "disappeared": ["background-color: red"],
        "other": ["background-color: #aed989"],
    }

    for status, expected_style in status_to_expected_style.items():
        # when
        style = highlight_status_cell(pd.Series({"status": status}))
        assert style == expected_style


def test_get_full_backup_path_handles_thermo_files() -> None:
    """Test that the function handles Thermo files correctly."""
    df = pd.DataFrame(
        {
            "backup_path": ["/backup/path"],
            "file_info": [{"file1.raw": [1, "hash1"]}],
        }
    )
    paths, is_multiple_types, errors = get_full_backup_path(df)
    assert paths == ["/backup/path/file1.raw"]
    assert not is_multiple_types
    assert errors == []


def test_get_full_backup_path_handles_sciex_files() -> None:
    """Test that the function handles Sciex files correctly."""
    df = pd.DataFrame(
        {
            "backup_path": ["/backup/path"],
            "file_info": [
                {"file1.wiff": [1, "hash1"], "file2.wiff.scan": [2, "hash2"]}
            ],
        }
    )
    paths, is_multiple_types, errors = get_full_backup_path(df)
    assert paths == ["/backup/path/file1.wiff", "/backup/path/file2.wiff.scan"]
    assert not is_multiple_types
    assert errors == []


def test_get_full_backup_path_handles_bruker_files() -> None:
    """Test that the function handles Bruker files correctly."""
    df = pd.DataFrame(
        {
            "backup_path": ["/backup/path"],
            "file_info": [
                {"folder.d/file1": [1, "hash1"], "folder.d/file2": [1, "hash2"]}
            ],
        }
    )
    paths, is_multiple_types, errors = get_full_backup_path(df)
    assert paths == ["/backup/path/folder.d"]
    assert not is_multiple_types
    assert errors == []


def test_get_full_backup_path_returns_errors_on_missing_data() -> None:
    """Test that the function handles errors correctly."""
    df = pd.DataFrame(
        {
            "id": ["file1.raw", "file3.raw", "file4.raw"],
            "backup_path": ["/backup/path", "/backup/path", "/backup/path"],
            "file_info": [
                {"file1.raw": [1, "hash1"]},
                {},
                None,
            ],
        }
    )
    paths, is_multiple_types, errors = get_full_backup_path(df)
    assert paths == ["/backup/path/file1.raw"]
    assert not is_multiple_types
    assert errors == [
        "file3.raw: missing file_info={}.",
        "file4.raw: missing file_info=None.",
    ]


def test_get_full_backup_path_detects_multiple_instrument_types() -> None:
    """Test that the function detects multiple instrument types."""
    df = pd.DataFrame(
        {
            "backup_path": ["/backup/path", "/backup/path"],
            "file_info": [{"file1.raw": [1, "hash1"]}, {"file1.wiff": [1, "hash1"]}],
        }
    )
    paths, is_multiple_types, errors = get_full_backup_path(df)
    assert is_multiple_types
    assert errors == []
