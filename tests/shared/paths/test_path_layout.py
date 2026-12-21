"""Tests for the path_layout module."""

from datetime import datetime
from pathlib import Path

import pytz

from shared.paths.path_layout import (
    get_output_folder_rel_path,
    get_raw_file_folder_rel_path,
    get_raw_file_rel_path,
)
from tests.shared import factories


def test_get_output_folder_rel_path_no_fallback() -> None:
    """Test that correct output folder is returned if project_id is given."""
    mock_raw_file = factories.raw_file(
        id="some_file.raw",
        created_at=datetime.fromtimestamp(0, tz=pytz.utc),
        project_id="some_project_id",
    )

    # when
    result = get_output_folder_rel_path(mock_raw_file)

    assert result == Path("some_project_id/out_some_file.raw")


def test_get_output_folder_rel_path_fallback() -> None:
    """Test that correct output folder is returned if no project_id is given."""
    mock_raw_file = factories.raw_file(
        id="some_file.raw",
        created_at=datetime.fromtimestamp(0, tz=pytz.utc),
        project_id="_FALLBACK",
    )

    # when
    result = get_output_folder_rel_path(mock_raw_file)

    assert result == Path("_FALLBACK/1970_01/out_some_file.raw")


def test_get_output_folder_rel_path_with_settings() -> None:
    """Test that settings name and version are appended as subfolder."""
    mock_raw_file = factories.raw_file(
        id="some_file.raw",
        created_at=datetime.fromtimestamp(0, tz=pytz.utc),
        project_id="some_project_id",
    )
    settings = factories.settings(id="fallback_v7")

    result = get_output_folder_rel_path(mock_raw_file, settings=settings)

    assert result == Path("some_project_id/out_some_file.raw/fallback_v7")


def test_get_raw_file_folder_rel_path() -> None:
    """Test that the raw file folder is instrument and creation month."""
    mock_raw_file = factories.raw_file(
        id="some_file.raw",
        instrument_id="test1",
        created_at=datetime.fromtimestamp(0, tz=pytz.utc),
    )

    # when
    result = get_raw_file_folder_rel_path(mock_raw_file)

    assert result == Path("test1/1970_01")


def test_get_raw_file_rel_path() -> None:
    """Test that the raw file path is the raw file folder plus the raw file id."""
    mock_raw_file = factories.raw_file(
        id="some_file.raw",
        instrument_id="test1",
        created_at=datetime.fromtimestamp(0, tz=pytz.utc),
    )

    # when
    result = get_raw_file_rel_path(mock_raw_file)

    assert result == Path("test1/1970_01/some_file.raw")
