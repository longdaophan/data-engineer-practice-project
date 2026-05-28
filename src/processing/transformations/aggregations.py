"""
Transformation Job 3 — Windowed aggregations for the Gold mart.

Produces mart_daily_zone_summary: daily metrics per pickup borough.
Also computes a 7-day rolling average used by the time-series chart.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from src.utils.logger import get_logger

logger = get_logger(__name__)


def build_daily_zone_summary(fact_df: DataFrame) -> DataFrame:
    """
    Aggregate fact_trips → mart_daily_zone_summary.
    Grain: (pickup_date, pu_borough).
    """
    summary = (
        fact_df
        .groupBy("pickup_date", "pu_borough")
        .agg(
            F.count("trip_id").alias("total_trips"),
            F.sum("total_amount").alias("total_revenue"),
            F.avg("fare_amount").alias("avg_fare"),
            F.avg("trip_distance_miles").alias("avg_trip_distance"),
            F.avg(
                F.when(F.col("payment_key") == 1, F.col("tip_amount") / F.col("fare_amount"))
            ).alias("avg_tip_pct"),
            F.sum(F.when(F.col("payment_key") == 1, 1).otherwise(0)).alias("credit_card_trips"),
        )
        .withColumn(
            "pct_credit_card",
            F.col("credit_card_trips") / F.col("total_trips"),
        )
        .drop("credit_card_trips")
    )
    logger.info("daily_zone_summary_built", row_count=summary.count())
    return summary


def add_rolling_average(summary_df: DataFrame, days: int = 7) -> DataFrame:
    """
    Add a {days}-day rolling average of total_trips per borough.
    Window is ordered by pickup_date and looks back `days` rows.
    """
    window = (
        Window
        .partitionBy("pu_borough")
        .orderBy(F.col("pickup_date").cast("long"))
        .rowsBetween(-(days - 1), 0)
    )
    return summary_df.withColumn(
        f"rolling_{days}d_avg_trips",
        F.avg("total_trips").over(window),
    )
