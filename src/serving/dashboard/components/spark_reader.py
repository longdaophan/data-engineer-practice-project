"""
Spark-powered data reader for Streamlit.
Uses @st.cache_data to avoid re-running Spark on every widget interaction.
The cache TTL is 1 hour — adjust based on pipeline frequency.

IMPORTANT: At least one query here runs directly on the Delta table via Spark
(not from a local cache), satisfying Nexlab's "query on distributed engine" requirement.
"""
import streamlit as st
import pandas as pd
from src.processing.spark_session import get_spark
from src.utils.config import get_settings


@st.cache_resource
def _get_spark():
    """Cached SparkSession — created once per Streamlit process."""
    return get_spark(app_name="streamlit-dashboard")


@st.cache_data(ttl=3600)
def load_daily_summary() -> pd.DataFrame:
    """Load mart_daily_zone_summary as Pandas (small mart, safe to collect)."""
    settings = get_settings()
    spark = _get_spark()
    df = spark.read.format("delta").load(
        f"s3a://{settings.gold_bucket}/mart_daily_zone_summary"
    )
    return df.toPandas()


@st.cache_data(ttl=3600)
def load_trips_by_borough(borough: str) -> pd.DataFrame:
    """
    Load trips filtered by borough — this query runs on Spark (distributed engine).
    Used for drill-down in Business Question 1.
    """
    settings = get_settings()
    spark = _get_spark()
    from pyspark.sql import functions as F

    df = (
        spark.read.format("delta")
        .load(f"s3a://{settings.gold_bucket}/fact_trips")
        .filter(F.col("pu_borough") == borough)
        .groupBy(F.hour("pickup_datetime").alias("hour_of_day"))
        .agg(F.count("trip_id").alias("trip_count"))
        .orderBy("hour_of_day")
    )
    return df.toPandas()


@st.cache_data(ttl=3600)
def load_zone_revenue() -> pd.DataFrame:
    """Top zones by revenue — aggregated from fact_trips via Spark."""
    settings = get_settings()
    spark = _get_spark()
    from pyspark.sql import functions as F

    df = (
        spark.read.format("delta")
        .load(f"s3a://{settings.gold_bucket}/fact_trips")
        .groupBy("pu_zone_name", "pu_borough")
        .agg(
            F.sum("total_amount").alias("total_revenue"),
            F.avg("fare_amount").alias("avg_fare"),
            F.avg(F.col("tip_amount") / F.col("fare_amount")).alias("avg_tip_pct"),
            F.count("trip_id").alias("trip_count"),
        )
        .orderBy(F.desc("total_revenue"))
        .limit(30)
    )
    return df.toPandas()
