"""
Reusable Plotly chart builders.
Each function takes a Pandas DataFrame and returns a plotly Figure.
Keep all chart logic here — pages just call these functions.
"""
import plotly.express as px
import plotly.graph_objects as go
import pandas as pd

BOROUGH_COLORS = {
    "Manhattan": "#1f77b4",
    "Brooklyn": "#ff7f0e",
    "Queens": "#2ca02c",
    "Bronx": "#d62728",
    "Staten Island": "#9467bd",
    "EWR": "#8c564b",
}


def line_trips_over_time(df: pd.DataFrame, color_col: str = "pu_borough") -> go.Figure:
    """Time-series line chart of daily trips, coloured by borough."""
    fig = px.line(
        df,
        x="pickup_date",
        y="total_trips",
        color=color_col,
        title="Daily Trip Volume by Borough (2023–2025)",
        labels={"pickup_date": "Date", "total_trips": "Trips", "pu_borough": "Borough"},
        color_discrete_map=BOROUGH_COLORS,
    )
    fig.update_layout(hovermode="x unified", legend_title="Borough")
    return fig


def bar_hour_distribution(df: pd.DataFrame, borough: str) -> go.Figure:
    """Bar chart of trips by hour of day for drill-down."""
    fig = px.bar(
        df,
        x="hour_of_day",
        y="trip_count",
        title=f"Hour-of-Day Trip Distribution — {borough}",
        labels={"hour_of_day": "Hour (0–23)", "trip_count": "Trips"},
        color_discrete_sequence=["#1f77b4"],
    )
    return fig


def scatter_fare_vs_tip(df: pd.DataFrame) -> go.Figure:
    """Scatter: avg_fare vs avg_tip_pct per zone, sized by trip count."""
    fig = px.scatter(
        df,
        x="avg_fare",
        y="avg_tip_pct",
        size="trip_count",
        color="pu_borough",
        hover_name="pu_zone_name",
        title="Fare vs Tip Rate by Zone",
        labels={"avg_fare": "Avg Fare ($)", "avg_tip_pct": "Avg Tip %"},
        color_discrete_map=BOROUGH_COLORS,
    )
    return fig


def line_distance_trend(df: pd.DataFrame) -> go.Figure:
    """Dual-axis monthly trend of distance and revenue."""
    monthly = (
        df.groupby(df["pickup_date"].str[:7])
        .agg(avg_distance=("avg_trip_distance", "mean"), avg_fare=("avg_fare", "mean"))
        .reset_index()
        .rename(columns={"pickup_date": "month"})
    )
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=monthly["month"], y=monthly["avg_distance"],
                              name="Avg Distance (miles)", mode="lines+markers"))
    fig.add_trace(go.Scatter(x=monthly["month"], y=monthly["avg_fare"],
                              name="Avg Fare ($)", mode="lines+markers", yaxis="y2"))
    fig.update_layout(
        title="Monthly Avg Trip Distance vs Avg Fare",
        yaxis=dict(title="Distance (miles)"),
        yaxis2=dict(title="Fare ($)", overlaying="y", side="right"),
        hovermode="x unified",
    )
    return fig
