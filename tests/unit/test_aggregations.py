"""Unit tests for src/processing/transformations/aggregations.py"""
import pytest
from datetime import date
from pyspark.sql import SparkSession
from src.processing.transformations.aggregations import build_daily_zone_summary, add_rolling_average


@pytest.fixture(scope="module")
def spark():
    spark = (
        SparkSession.builder.master("local[1]").appName("test_agg")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    yield spark
    spark.stop()


def test_daily_zone_summary_groups_correctly(spark):
    """Summary should produce one row per (date, borough) with correct totals."""
    data = [
        {"trip_id": "a", "pickup_date": date(2023,1,1), "pu_borough": "Manhattan",
         "total_amount": 20.0, "fare_amount": 15.0, "trip_distance_miles": 3.0,
         "tip_amount": 3.0, "payment_key": 1},
        {"trip_id": "b", "pickup_date": date(2023,1,1), "pu_borough": "Manhattan",
         "total_amount": 10.0, "fare_amount": 8.0, "trip_distance_miles": 2.0,
         "tip_amount": 1.0, "payment_key": 2},
        {"trip_id": "c", "pickup_date": date(2023,1,1), "pu_borough": "Brooklyn",
         "total_amount": 25.0, "fare_amount": 20.0, "trip_distance_miles": 5.0,
         "tip_amount": 4.0, "payment_key": 1},
    ]
    df = spark.createDataFrame(data)
    summary = build_daily_zone_summary(df)

    assert summary.count() == 2  # Manhattan + Brooklyn
    manhattan = summary.filter(summary.pu_borough == "Manhattan").first()
    assert manhattan["total_trips"] == 2
    assert abs(manhattan["total_revenue"] - 30.0) < 0.01


def test_rolling_average_window(spark):
    """Rolling average should smooth over the specified window."""
    data = [
        {"pickup_date": date(2023,1,d), "pu_borough": "Manhattan",
         "total_trips": float(100 * d), "total_revenue": 1000.0,
         "avg_fare": 10.0, "avg_trip_distance": 3.0, "avg_tip_pct": 0.2,
         "pct_credit_card": 0.6}
        for d in range(1, 8)
    ]
    df = spark.createDataFrame(data)
    result = add_rolling_average(df, days=3)
    assert "rolling_3d_avg_trips" in result.columns
    # Day 3: avg of days 1,2,3 = (100+200+300)/3 = 200
    day3 = result.filter(result.pickup_date == date(2023,1,3)).first()
    assert abs(day3["rolling_3d_avg_trips"] - 200.0) < 0.01
