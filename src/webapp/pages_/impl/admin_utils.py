"""Logic of the admin page."""

from datetime import date, datetime, time

import pandas as pd

from shared.domain.alerts import AlertSuppression
from webapp.service.timezone import DISPLAY_TIMEZONE, display_now


def end_of_day(day: date) -> datetime:
    """Return the last moment of the given day in the display timezone."""
    # pytz defines localize() only on the subclasses of BaseTzInfo
    last_moment = datetime.combine(day, time.max)
    return DISPLAY_TIMEZONE.localize(last_moment)  # ty: ignore[missing-attribute]


def get_suppressions_df(suppressions: list[AlertSuppression]) -> pd.DataFrame:
    """Get a DataFrame for displaying the suppressions, including whether they are expired."""
    df = pd.DataFrame(
        [
            {
                "alert": s.alert,
                "instrument": s.instrument_id,
                "identifier": s.identifier,
                "details": s.details,
                "comment": s.comment,
                "expires at": s.expires_at,
                "created by": s.created_by,
                "created at": s.created_at_,
            }
            for s in suppressions
        ]
    )
    # all timestamps in the database are UTC
    for column in ("expires at", "created at"):
        df[column] = pd.to_datetime(df[column], utc=True)
    df.insert(
        list(df.columns).index("expires at") + 1,
        "expired",
        df["expires at"] < display_now(),
    )
    return df
