"""Plotting and data-related functionality for the overview page."""

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from shared.domain.raw_files import ERROR_STATUSES
from webapp.pages_.impl.overview_utils import filter_valid_columns
from webapp.service.columns import Column
from webapp.service.utils import METRICS_TYPE_SEPARATOR, Cols, display_plotly_chart

PLOT_HEIGHT = 400
# without a figure title, plotly's default top margin leaves a large gap
PLOT_TOP_MARGIN = 30


def _display_plot_headline(name: str, median: float | None = None) -> None:
    """Display the plot headline as an anchored heading, so that the metric name can be selected and copied."""
    subtitle = f" :gray[:small[(median= {median:.2f})]]" if median is not None else ""
    st.subheader(f"{name}{subtitle}", anchor=name)


def _get_yerror_column_name(y_column_name: str, df: pd.DataFrame) -> str | None:
    """Get the name of the error column for `y_column_name`, if it endwith '_mean' and is available in the `df`."""
    if not y_column_name.endswith("_mean"):
        return None

    if (yerror_column_name := y_column_name.replace("_mean", "_std")) not in df.columns:
        return None

    return yerror_column_name


def _calculate_trendline(
    x_data: pd.Series, y_data: pd.Series
) -> tuple[np.ndarray, np.ndarray] | None:
    """Calculate linear regression trendline for the given x and y data."""
    # Remove NaN values
    mask = ~(pd.isna(x_data) | pd.isna(y_data))
    x_clean = x_data[mask]
    y_clean = y_data[mask]

    if len(x_clean) < 2:  # noqa: PLR2004
        return None

    # Check if y_data is numeric, if not return None
    if not pd.api.types.is_numeric_dtype(y_clean):
        return None

    # Convert x data to numeric
    if pd.api.types.is_numeric_dtype(x_clean):
        x_numeric = x_clean
    elif pd.api.types.is_datetime64_any_dtype(x_clean):
        x_numeric = pd.to_numeric(x_clean)
    else:
        # Try to convert to datetime first, then to numeric
        try:
            x_datetime = pd.to_datetime(x_clean)
            x_numeric = pd.to_numeric(x_datetime)
        except (ValueError, TypeError):
            # If that fails, try direct numeric conversion
            try:
                x_numeric = pd.to_numeric(x_clean)
            except (ValueError, TypeError):
                return None

    # Perform linear regression
    coeffs = np.polyfit(x_numeric, y_clean, 1)

    # Generate trendline points
    x_trend = np.linspace(x_numeric.min(), x_numeric.max(), 100)
    y_trend = coeffs[0] * x_trend + coeffs[1]

    # Convert back to datetime if needed
    if pd.api.types.is_datetime64_any_dtype(x_clean) or (
        not pd.api.types.is_numeric_dtype(x_clean)
        and not pd.api.types.is_datetime64_any_dtype(x_clean)
    ):
        # Convert back to datetime for plotting
        x_trend = pd.to_datetime(x_trend)

    return x_trend, y_trend  # ty: ignore[invalid-explicit-return]


def _draw_plot(  # noqa: PLR0913, C901
    df_with_baseline: pd.DataFrame,
    *,
    x: str,
    column: Column,
    color_by_column: str,
    show_traces: bool,
    show_std: bool,
    show_trendline: bool,
) -> None:
    """Draw a plot of a DataFrame."""
    df_with_baseline = df_with_baseline.sort_values(by=x)

    df = df_with_baseline[~df_with_baseline[Cols.IS_BASELINE]]
    y = column.name
    y_is_numeric = pd.api.types.is_numeric_dtype(df[y])
    # nullable dtypes (e.g. Int64) yield pd.NA rather than nan for all-missing columns
    median_ = df[y].median() if y_is_numeric else 0
    median_is_valid = not pd.isna(median_)
    _display_plot_headline(y, median_ if y_is_numeric and median_is_valid else None)

    # TODO: centralize column names and harmonization
    hover_data = filter_valid_columns(
        ["file_created", "size_gb", "status"]
        + [c for c in df.columns if c.endswith(f"{METRICS_TYPE_SEPARATOR}precursors")],
        df,
    )

    if y == "status" and "status_details" in df:
        df.loc[pd.isna(df["status_details"]), "status_details"] = ""
        hover_data.append("status_details")

    fig = px.scatter(
        df,
        x=x,
        y=y,
        color=color_by_column,
        hover_name="id",
        hover_data=hover_data,
        height=PLOT_HEIGHT,
        error_y=_get_yerror_column_name(y, df) if show_std else None,
        log_y=column.log_scale,
    )
    fig.update_layout(margin={"t": PLOT_TOP_MARGIN})
    if y_is_numeric and show_traces:
        symbol = [
            "x" if x in ERROR_STATUSES else "circle" for x in df["status"].to_numpy()
        ]
        fig.update_traces(mode="lines+markers", marker={"symbol": symbol})
    if median_is_valid:
        fig.add_hline(y=median_, line_dash="dash", line={"color": "lightgrey"})

    # Add baseline if baseline data is available
    if y_is_numeric:
        baseline_df = df_with_baseline[df_with_baseline[Cols.IS_BASELINE]]
        if len(baseline_df) > 0 and y in baseline_df.columns:
            baseline_mean = baseline_df[y].mean()
            baseline_std = baseline_df[y].std()

            if not pd.isna(baseline_mean):
                fig.add_hline(
                    y=baseline_mean,
                    line_dash="dash",
                    line={"color": "green"},
                    annotation_text=f"Baseline Mean: {baseline_mean:.2f} ± {baseline_std:.2f}",
                    annotation_position="bottom right",
                )
                if not pd.isna(baseline_std):
                    for err in [-baseline_std, baseline_std]:
                        fig.add_hline(
                            y=baseline_mean + err,
                            line_dash="dot",
                            line={"color": "green"},
                        )

    # Add trendline if requested and data is numeric
    if show_trendline and y_is_numeric:
        trendline_data = _calculate_trendline(df[x], df[y])
        if trendline_data is not None:
            x_trend, y_trend = trendline_data
            fig.add_scatter(
                x=x_trend,
                y=y_trend,
                mode="lines",
                name="Trendline",
                line={"color": "black"},
                showlegend=True,
            )

    display_plotly_chart(fig)


def _draw_overlay_plot(
    df: pd.DataFrame,
    *,
    x: str,
    column: Column,
) -> None:
    """Draw a single plot with multiple columns overlaid as separate traces.

    If multiple instruments happen to have the same matched columns, they are currently all drawn into one plot.
    """
    df = df.sort_values(by=x)

    _display_plot_headline(column.name)

    fig = go.Figure()
    for col_name in column.matched_columns or []:
        if col_name not in df.columns:
            continue

        df_with_data = df[df[col_name].notna()]
        instruments = df_with_data["instrument_id"].unique()

        for instrument in instruments:
            name = f"{col_name} ({instrument})" if len(instruments) > 1 else col_name
            df_inst = df_with_data[df_with_data["instrument_id"] == instrument]
            fig.add_trace(
                go.Scatter(
                    x=df_inst[x],
                    y=df_inst[col_name],
                    mode="lines+markers",
                    name=name,
                )
            )

    fig.update_layout(
        height=PLOT_HEIGHT,
        margin={"t": PLOT_TOP_MARGIN},
        yaxis_type="log" if column.log_scale else None,
    )
    display_plotly_chart(fig)
