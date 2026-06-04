"""
Page 2 — Pipeline Observability.

Displays the 3 required Nexlab metrics:
  1. Job duration (trend over time)
  2. Records processed (per partition)
  3. Data freshness (hours since last pickup in Gold)
Plus: DQ score trend, recent pipeline runs table.
"""
import pandas as pd
import streamlit as st
from sqlalchemy import text
from src.metadata.models import get_engine

st.set_page_config(page_title="Pipeline Observability", page_icon="🔍", layout="wide")
st.title("🔍 Pipeline Observability")

engine = get_engine()


# @st.cache_data(ttl=10)
# def load_pipeline_runs() -> pd.DataFrame:
#     with engine.connect() as conn:
#         return pd.read_sql("SELECT * FROM pipeline_runs ORDER BY started_at DESC LIMIT 50", conn)


# @st.cache_data(ttl=10)
# def load_job_metrics() -> pd.DataFrame:
#     with engine.connect() as conn:
#         return pd.read_sql("""
#             SELECT jm.*, pr.partition
#             FROM job_metrics jm
#             JOIN pipeline_runs pr ON jm.run_id = pr.id
#             ORDER BY jm.started_at DESC LIMIT 200
#         """, conn)


# @st.cache_data(ttl=10)
# def load_dq_results() -> pd.DataFrame:
#     with engine.connect() as conn:
#         return pd.read_sql("""
#             SELECT dq.*, pr.partition
#             FROM dq_results dq
#             JOIN pipeline_runs pr ON dq.run_id = pr.id
#             ORDER BY dq.checked_at DESC LIMIT 100
#         """, conn)

def query_df(sql: str) -> pd.DataFrame:
    with engine.connect() as conn:
        result = conn.execute(text(sql))
        return pd.DataFrame(result.fetchall(), columns=result.keys())
    
@st.cache_data(ttl=10)
def load_pipeline_runs() -> pd.DataFrame:
    return query_df("""
        SELECT *
        FROM pipeline_runs
        ORDER BY started_at DESC
        LIMIT 50
    """)


@st.cache_data(ttl=10)
def load_job_metrics() -> pd.DataFrame:
    return query_df("""
        SELECT jm.*, pr.partition
        FROM job_metrics jm
        JOIN pipeline_runs pr ON jm.run_id = pr.id
        ORDER BY jm.started_at DESC
        LIMIT 200
    """)


@st.cache_data(ttl=10)
def load_dq_results() -> pd.DataFrame:
    return query_df("""
        SELECT dq.*, pr.partition
        FROM dq_results dq
        JOIN pipeline_runs pr ON dq.run_id = pr.id
        ORDER BY dq.checked_at DESC
        LIMIT 100
    """)

runs_df = load_pipeline_runs()
metrics_df = load_job_metrics()
dq_df = load_dq_results()

# ── KPI Cards ─────────────────────────────────────────────────────────────────
col1, col2, col3, col4 = st.columns(4)

last_success = runs_df[runs_df["status"] == "SUCCESS"]

avg_duration = metrics_df["duration_s"].mean() if not metrics_df.empty else 0

freshness = metrics_df["data_freshness_hours"].dropna()
last_freshness = freshness.iloc[0] if not freshness.empty else None

avg_dq = dq_df["dq_score"].mean() if not dq_df.empty else 0

with col1:
    last_run_status = runs_df.iloc[0]["status"] if not runs_df.empty else "N/A"
    color = "🟢" if last_run_status == "SUCCESS" else "🔴"
    st.metric("Last Pipeline Run", f"{color} {last_run_status}")
with col2:
    st.metric("Avg Job Duration", f"{avg_duration:.1f}s")
with col3:
    freshness_label = f"{last_freshness:.1f}h ago" if last_freshness else "N/A"
    st.metric("Data Freshness", freshness_label,
              delta="⚠️ Stale" if last_freshness and last_freshness > 48 else None)
with col4:
    st.metric("Avg DQ Score", f"{avg_dq:.1f}%",
              delta="⚠️ Below 90%" if avg_dq < 90 else None)

st.divider()

# ── Recent Runs Table ─────────────────────────────────────────────────────────
st.subheader("Recent Pipeline Runs")
if not runs_df.empty:
    st.dataframe(
        runs_df[["id", "partition", "status", "started_at", "duration_s",
                 "records_ingested", "records_silver", "records_gold", "error_message"]],
        use_container_width=True,
    )

# ── Metric Charts ─────────────────────────────────────────────────────────────
import plotly.express as px

col_left, col_right = st.columns(2)
with col_left:
    st.subheader("Job Duration Trend")
    if not metrics_df.empty:
        fig = px.line(metrics_df.sort_values("started_at"),
                      x="started_at", y="duration_s", color="job_name",
                      title="Job Duration Over Time (seconds)")
        st.plotly_chart(fig, use_container_width=True)

with col_right:
    st.subheader("Records Processed per Partition")
    if not metrics_df.empty:
        fig = px.bar(metrics_df[metrics_df["job_name"] == "bronze_to_silver"],
                     x="partition", y="records_out", title="Silver Records per Month")
        st.plotly_chart(fig, use_container_width=True)

st.subheader("DQ Score Trend")
if not dq_df.empty:
    fig = px.line(dq_df.sort_values("checked_at"),
                  x="checked_at", y="dq_score", color="layer",
                  title="Data Quality Score Over Time (%)")
    fig.add_hline(y=90, line_dash="dash", line_color="red", annotation_text="90% threshold")
    st.plotly_chart(fig, use_container_width=True)
