"""Tests for the composed raw file query."""

from collections.abc import Iterator
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest

from shared.db.raw_files import RawFileFilter
from shared.keys import MetricsTypes
from shared.queries import RawFileWithMetrics, get_raw_files_with_metrics
from shared.tests.factories import SOME_TIME, metrics, raw_file

CREATED_AT = datetime(2025, 1, 2, 3, 4, 5, tzinfo=UTC)
RAW_FILE = raw_file(id="f1", file_info={"a.raw": (1.0, "hash")})


@pytest.fixture
def mock_db() -> Iterator[dict[str, MagicMock]]:
    """The three queries the endpoint uses, with one raw file that has two metrics types."""
    with (
        patch("shared.db.raw_files.find") as find,
        patch("shared.db.raw_files.count", return_value=7) as count,
        patch("shared.db.metrics.latest_by_raw_file") as latest,
        patch("shared.queries.get_display_backup_path", return_value="/backup/f1"),
        patch(
            "shared.api_responses.get_display_output_path",
            side_effect=lambda m: m.relative_output_path and "/output/f1",
        ),
    ):
        find.return_value = [RAW_FILE]
        latest.return_value = {
            "f1": {
                MetricsTypes.ALPHADIA: metrics(values={"proteins": 5000}),
                MetricsTypes.MSQC: metrics(
                    type=MetricsTypes.MSQC,
                    relative_output_path=None,
                    values={"pressure": 100.0},
                ),
            }
        }
        yield {"find": find, "count": count, "latest": latest}


def test_get_raw_files_with_metrics(mock_db: dict[str, MagicMock]) -> None:
    """The filter and the page are passed on; each raw file carries its metrics as a list of dicts, and no backup path."""
    where = RawFileFilter(instrument_id="inst1", created_after=CREATED_AT)

    # when
    results, total = get_raw_files_with_metrics(where, limit=10, offset=20)

    # then
    mock_db["find"].assert_called_once_with(
        where, limit=10, offset=20, include_file_info=False
    )
    mock_db["count"].assert_called_once_with(where)
    mock_db["latest"].assert_called_once_with(["f1"])
    assert total == 7
    assert results == [
        RawFileWithMetrics(
            raw_file=RAW_FILE,
            metrics=[
                {
                    "type": "alphadia",
                    "settings_id": "fallback_v1",
                    "created_at": SOME_TIME,
                    "proteins": 5000,
                    "output_path": "/output/f1",
                },
                {
                    "type": "msqc",
                    "settings_id": "fallback_v1",
                    "created_at": SOME_TIME,
                    "pressure": 100.0,
                },
            ],
            backup_path=None,
        )
    ]


def test_get_raw_files_without_metrics(mock_db: dict[str, MagicMock]) -> None:
    """Without metrics, no metrics query is made and the metrics are None."""
    results, _ = get_raw_files_with_metrics(
        RawFileFilter(), limit=100, offset=0, include_metrics=False
    )

    mock_db["latest"].assert_not_called()
    assert results[0].metrics is None


def test_get_raw_files_with_file_info(mock_db: dict[str, MagicMock]) -> None:
    """With file info, it is loaded and the folder its paths are relative to is included."""
    results, _ = get_raw_files_with_metrics(
        RawFileFilter(), limit=100, offset=0, include_file_info=True
    )

    assert mock_db["find"].call_args.kwargs["include_file_info"] is True
    assert results[0].backup_path == "/backup/f1"
