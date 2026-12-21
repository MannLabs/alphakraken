"""Test the status.py file."""

from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
from streamlit.testing.v1 import AppTest

PAGES_FOLDER = Path(__file__).parents[3] / "src/webapp/pages_"


@patch("webapp.service.db.get_raw_files_for_throughput_per_day")
@patch("webapp.service.db.get_raw_files_for_status_df")
@patch("webapp.service.db.df_from_db_data")
@patch("shared.db.status.find")
def test_status(
    mock_find_status: MagicMock,
    mock_df_from_db_data: MagicMock,
    mock_get_raw_files_for_status_df: MagicMock,
    mock_get_raw_files_for_throughput_per_day: MagicMock,
) -> None:
    """Test that status page renders successfully."""
    mock_status_db = MagicMock()

    mock_find_status.return_value = mock_status_db

    ts1 = pd.Timestamp.now(tz="UTC")
    ts2 = pd.Timestamp(5e9 + 0.5, unit="s", tz="UTC")

    combined_df = pd.DataFrame(
        {
            "_id": [1, 2],
            "created_at_": [
                ts1,
                ts2,
            ],
            "updated_at_": [
                ts1,
                ts2,
            ],
            "created_at": [
                ts1,
                ts2,
            ],
            "status": ["not_done", "not_error"],
            "status_details": ["", ""],
            "instrument_id": ["i1", "i1"],
        },
    )

    mock_get_raw_files_for_status_df.return_value = combined_df

    status_df = pd.DataFrame(
        {
            "id": ["i1", "i1"],
            "updated_at_": [
                ts1,
                ts2,
            ],
            "status": ["ok", "error"],
            "status_details": ["", ""],
            "free_space_gb": [100, 200],
            "entity_type": ["instrument", "instrument"],
        }
    )

    mock_df_from_db_data.side_effect = [status_df]

    # Use dates that include today to avoid date_input validation errors
    today = pd.to_datetime(datetime.now())  # noqa: DTZ005
    throughput_df = pd.DataFrame(
        {
            "date": [
                today - pd.Timedelta(days=30),
                today - pd.Timedelta(days=30),
                today,
                today,
            ],
            "instrument_id": ["i1", "i2", "i1", "i2"],
            "count": [5, 3, 10, 8],
            "size_gb": [10.5, 8.2, 15.3, 12.1],
        }
    )
    mock_get_raw_files_for_throughput_per_day.return_value = throughput_df

    # when
    # the default of 3 s is too short for a cold start, e.g. when this test runs first
    at = AppTest.from_file(f"{PAGES_FOLDER}/status.py").run(timeout=30)

    ts1noms = ts1.replace(microsecond=0)
    assert not at.exception

    result = at.dataframe[0].value.to_dict()
    assert result["instrument_id"] == {0: "i1"}

    assert result["last_file_creation"] == {0: ts1}
    assert result["last_status_update"] == {0: ts2}
    assert result["last_health_check"] == {0: ts1noms}
    assert result["status_details"] == {0: ""}

    for col in [
        "last_health_check_text",
        "last_file_creation_text",
        "last_status_update_text",
    ]:
        assert col in result
