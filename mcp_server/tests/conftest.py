"""Shared code for all tests."""

import os
from collections.abc import Iterator
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest

from shared.keys import MetricsTypes
from shared.tests.factories import metrics, raw_file

os.environ["ENV_NAME"] = "_test_"
# importing the server module must not start the server
os.environ["MCP_TRANSPORT"] = "disabled"

CREATED_AT = datetime(2025, 1, 2, 3, 4, 5, 678, tzinfo=UTC)


@pytest.fixture
def mock_db() -> Iterator[dict[str, MagicMock]]:
    """The two queries the raw file tools use: `f1` with two metrics types, `f2` without metrics."""
    with (
        patch("shared.db.raw_files.find") as find,
        patch("shared.db.metrics.latest_by_raw_file") as latest,
    ):
        find.return_value = [
            raw_file(id="f1", status_details=None, size=1024, created_at=CREATED_AT),
            raw_file(id="f2", status_details="oops", created_at=CREATED_AT),
        ]
        latest.return_value = {
            "f1": {
                MetricsTypes.ALPHADIA: metrics(
                    relative_output_path="P1/out_f1/fallback_v1",
                    output_display_base_path="/output",
                    values={
                        "proteins": 5000,
                        "gradient_length": 21.123456,
                        "precursors": 40000,
                    },
                ),
                MetricsTypes.MSQC: metrics(
                    type=MetricsTypes.MSQC,
                    relative_output_path=None,
                    values={"gradient_length": 44.0, "pressure": 100.0},
                ),
            }
        }
        yield {"find": find, "latest": latest}
