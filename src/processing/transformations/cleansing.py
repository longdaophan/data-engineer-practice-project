"""
Transformation Job 1 — Business-rule cleansing.

Applied during Bronze → Silver. Returns (clean_df, rejected_df).
All rules are pure functions so they are unit-testable without Spark I/O.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from src.utils.logger import get_logger

logger = get_logger(__name__)


# ── Business rule constants ───────────────────────────────────────────────────
MIN_FARE = 2.50
MAX_FARE = 500.0
MIN_DISTANCE = 0.1
MAX_DISTANCE = 200.0
MIN_PASSENGERS = 1
MAX_PASSENGERS = 6
MIN_DURATION_SECONDS = 60
MAX_DURATION_SECONDS = 14_400   # 4 hours
VALID_PAYMENT_TYPES = {1, 2, 3, 4, 5, 6}


def add_trip_id(df: DataFrame) -> DataFrame:
    """
    Add surrogate primary key: SHA-256 hash of (VendorID, tpep_pickup_datetime, PULocationID).
    Deterministic — same input always produces the same trip_id (idempotency guarantee).
    """
    return df.withColumn(
        "trip_id",
        F.sha2(
            F.concat_ws(
                "|",
                F.col("VendorID").cast(StringType()),
                F.col("tpep_pickup_datetime").cast(StringType()),
                F.col("PULocationID").cast(StringType()),
            ),
            256,
        ),
    )


def add_derived_columns(df: DataFrame) -> DataFrame:
    """Add trip_duration_seconds and speed_mph derived columns."""
    df = df.withColumn(
        "trip_duration_seconds",
        (
            F.unix_timestamp("tpep_dropoff_datetime")
            - F.unix_timestamp("tpep_pickup_datetime")
        ).cast("integer"),
    )
    df = df.withColumn(
        "speed_mph",
        F.when(
            F.col("trip_duration_seconds") > 0,
            F.col("trip_distance") / (F.col("trip_duration_seconds") / 3600.0),
        ).otherwise(None),
    )
    return df


def apply_business_rules(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    Split DataFrame into (valid, rejected) based on business rules.

    Returns:
        clean_df: rows passing all rules.
        rejected_df: rows failing at least one rule (with added 'rejection_reason' column).
    """
    # Build a rejection_reason column (null = valid row)
    reason_expr = (
        F.when(F.col("tpep_pickup_datetime").isNull(), "NULL_PICKUP_DATETIME")
        .when(F.col("tpep_dropoff_datetime").isNull(), "NULL_DROPOFF_DATETIME")
        .when(F.col("tpep_dropoff_datetime") <= F.col("tpep_pickup_datetime"), "DROPOFF_BEFORE_PICKUP")
        .when(F.col("fare_amount") < MIN_FARE, "FARE_TOO_LOW")
        .when(F.col("fare_amount") > MAX_FARE, "FARE_TOO_HIGH")
        .when(F.col("trip_distance") < MIN_DISTANCE, "DISTANCE_TOO_LOW")
        .when(F.col("trip_distance") > MAX_DISTANCE, "DISTANCE_TOO_HIGH")
        .when(F.col("passenger_count") < MIN_PASSENGERS, "PASSENGER_COUNT_LOW")
        .when(F.col("passenger_count") > MAX_PASSENGERS, "PASSENGER_COUNT_HIGH")
        .when(F.col("trip_duration_seconds") < MIN_DURATION_SECONDS, "DURATION_TOO_SHORT")
        .when(F.col("trip_duration_seconds") > MAX_DURATION_SECONDS, "DURATION_TOO_LONG")
        .when(F.col("total_amount") <= 0, "TOTAL_AMOUNT_NON_POSITIVE")
        .otherwise(None)
    )

    df_with_reason = df.withColumn("rejection_reason", reason_expr)
    clean_df = df_with_reason.filter(F.col("rejection_reason").isNull()).drop("rejection_reason")
    rejected_df = df_with_reason.filter(F.col("rejection_reason").isNotNull())

    return clean_df, rejected_df


def cast_columns(df: DataFrame) -> DataFrame:
    """Cast all columns to their canonical Silver types."""
    return (
        df
        .withColumn("VendorID", F.col("VendorID").cast("integer"))
        .withColumn("passenger_count", F.col("passenger_count").cast("integer"))
        .withColumn("trip_distance", F.col("trip_distance").cast("double"))
        .withColumn("fare_amount", F.col("fare_amount").cast("double"))
        .withColumn("tip_amount", F.col("tip_amount").cast("double"))
        .withColumn("total_amount", F.col("total_amount").cast("double"))
        .withColumn("payment_type", F.col("payment_type").cast("integer"))
        .withColumn("PULocationID", F.col("PULocationID").cast("integer"))
        .withColumn("DOLocationID", F.col("DOLocationID").cast("integer"))
        .withColumn("tpep_pickup_datetime", F.col("tpep_pickup_datetime").cast("timestamp"))
        .withColumn("tpep_dropoff_datetime", F.col("tpep_dropoff_datetime").cast("timestamp"))
        .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
    )
