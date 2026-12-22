"""Tests for the priority_weight module."""

from datetime import datetime
from unittest.mock import MagicMock, patch

import pytz

from pipeline.lib.common.priority_weight import NewestFirstPriorityWeightStrategy


@patch("pipeline.lib.common.priority_weight.datetime", wraps=datetime)
def test_newest_first_weight_is_the_minute_of_the_year(
    mock_datetime: MagicMock,
) -> None:
    """Test that the weight is the number of minutes since the start of the year, also in a leap year."""
    mock_datetime.now.side_effect = [
        datetime(2027, 1, 1, 0, 0, 59, tzinfo=pytz.utc),
        datetime(2027, 1, 1, 0, 1, 0, tzinfo=pytz.utc),
        datetime(2028, 12, 31, 23, 59, 59, tzinfo=pytz.utc),
    ]
    strategy = NewestFirstPriorityWeightStrategy()

    # when
    weights = [strategy.get_weight(MagicMock()) for _ in range(3)]

    # then
    assert weights == [0, 1, 366 * 24 * 60 - 1]
