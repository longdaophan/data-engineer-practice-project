"""
Page 1 — Business Insights.

Answers 3 business questions:
  BQ1: When and where does demand peak? (time-series + drill-down)
  BQ2: Which zones generate the most revenue?
  BQ3: How has trip distance and fare evolved 2023–2025?
"""
import streamlit as st
from src.serving.dashboard.components.spark_reader import (
    load_daily_summary, load_trips_by_borough, load_zone_revenue,
)
from src.serving.dashboard.components.charts import (
    line_trips_over_time, bar_hour_distribution, scatter_fare_vs_tip, line_distance_trend,
)

st.set_page_config(page_title="Business Insights", page_icon="📊", layout="wide")
st.title("📊 Business Insights")

# ── BQ1: Demand peaks ─────────────────────────────────────────────────────────
st.header("BQ1 — When and Where Does Demand Peak?")

with st.spinner("Loading daily summary from Delta (Spark)..."):
    daily_df = load_daily_summary()

boroughs = ["All"] + sorted(daily_df["pu_borough"].dropna().unique().tolist())
selected_borough = st.selectbox("Filter by Borough", options=boroughs)

filtered = daily_df if selected_borough == "All" else daily_df[daily_df["pu_borough"] == selected_borough]
st.plotly_chart(line_trips_over_time(filtered), use_container_width=True)

# Drill-down: hour-of-day for selected borough (runs on Spark — satisfies distributed engine req)
if selected_borough != "All":
    st.subheader(f"Hour-of-Day Distribution — {selected_borough}")
    with st.spinner(f"Querying Spark for {selected_borough} hourly breakdown..."):
        hourly_df = load_trips_by_borough(selected_borough)
    st.plotly_chart(bar_hour_distribution(hourly_df, selected_borough), use_container_width=True)

st.divider()

# ── BQ2: Revenue by zone ──────────────────────────────────────────────────────
st.header("BQ2 — Which Zones Generate the Most Revenue?")

with st.spinner("Loading zone revenue from Spark..."):
    zone_df = load_zone_revenue()

col1, col2 = st.columns(2)
with col1:
    top_n = st.slider("Show top N zones", min_value=5, max_value=30, value=15)
    top_zones = zone_df.head(top_n)
    import plotly.express as px
    fig_bar = px.bar(top_zones, x="total_revenue", y="pu_zone_name",
                     orientation="h", color="pu_borough",
                     title=f"Top {top_n} Zones by Total Revenue",
                     labels={"total_revenue": "Revenue ($)", "pu_zone_name": "Zone"})
    fig_bar.update_layout(yaxis={"categoryorder": "total ascending"})
    st.plotly_chart(fig_bar, use_container_width=True)

with col2:
    st.plotly_chart(scatter_fare_vs_tip(zone_df), use_container_width=True)

st.divider()

# ── BQ3: Distance and fare trends ────────────────────────────────────────────
st.header("BQ3 — How Have Trip Distance and Fares Evolved?")
st.plotly_chart(line_distance_trend(daily_df), use_container_width=True)
st.caption("Data source: NYC TLC Yellow Taxi Trip Records | Gold Zone Delta Lake")
