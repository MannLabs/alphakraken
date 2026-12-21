"""Tests for the display paths."""

from datetime import datetime

import pytest

from shared.paths.display_paths import (
    DISPLAY_PATHS,
    _build_display_paths,
    _display_path,
    get_display_backup_path,
    get_display_output_path,
)
from tests.shared import factories


def test_build_display_paths_returns_all_locations() -> None:
    """Test that the base paths are taken from the `display_paths` block."""
    paths = {
        "backup": "/fs/backup",
        "output": "/fs/output",
        "settings": "/fs/settings",
        "software": "/fs/software",
    }

    assert _build_display_paths({"display_paths": paths}) == paths


@pytest.mark.parametrize(
    "settings",
    [{}, {"display_paths": None}, {"display_paths": {"backup": "/fs/backup"}}],
)
def test_build_display_paths_raises_naming_the_key(settings: dict) -> None:
    """Test that a missing location is reported with the yaml key."""
    with pytest.raises(KeyError, match="display_paths"):
        _build_display_paths(settings)


@pytest.mark.parametrize(
    ("base", "expected"),
    [
        ("/fs/backup", "/fs/backup/test1/2024_07"),
        ("/fs/backup/", "/fs/backup/test1/2024_07"),
        (r"\\server\share\backup", r"\\server\share\backup\test1\2024_07"),
        (r"Z:\alphakraken\backup", r"Z:\alphakraken\backup\test1\2024_07"),
    ],
)
def test_display_path_keeps_the_separator_of_the_base(
    base: str, expected: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a windows base yields a windows path, not a mix of both separators."""
    monkeypatch.setitem(DISPLAY_PATHS, "backup", base)

    assert _display_path("backup", "test1/2024_07") == expected


def test_get_display_backup_path() -> None:
    """Test that the backup folder follows the path layout below the display backup path."""
    raw_file = factories.raw_file(
        id="f.raw",
        instrument_id="test1",
        created_at=datetime(2024, 7, 1),  # noqa: DTZ001
    )

    assert get_display_backup_path(raw_file) == "./tmp/test/backup/test1/2024_07"


def test_get_display_backup_path_uses_stored_base_path() -> None:
    """Test that the backup folder is placed below the base path stored at copy time."""
    raw_file = factories.raw_file(
        id="f.raw",
        instrument_id="test1",
        created_at=datetime(2024, 7, 1),  # noqa: DTZ001
        backup_display_base_path="/fs/old_pool/backup",
    )

    assert get_display_backup_path(raw_file) == "/fs/old_pool/backup/test1/2024_07"


def test_get_display_output_path() -> None:
    """Test that the relative output path is placed below the display output path."""
    metrics = factories.metrics(
        relative_output_path="P1/out_f.raw/alphadia", output_display_base_path=None
    )

    assert get_display_output_path(metrics) == "./tmp/test/output/P1/out_f.raw/alphadia"


def test_get_display_output_path_uses_given_base_path() -> None:
    """Test that the relative output path is placed below the base path stored with the metrics."""
    metrics = factories.metrics(
        relative_output_path="P1/out_f.raw/alphadia",
        output_display_base_path="/fs/old_pool/output",
    )

    assert (
        get_display_output_path(metrics) == "/fs/old_pool/output/P1/out_f.raw/alphadia"
    )


def test_get_display_output_path_without_recorded_path() -> None:
    """Test that metrics written before output paths were recorded have no output folder."""
    assert get_display_output_path(factories.metrics(relative_output_path=None)) is None
