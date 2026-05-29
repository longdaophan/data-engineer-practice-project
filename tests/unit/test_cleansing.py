"""
Unit tests for src/processing/transformations/cleansing.py
Uses a local SparkSession (no MinIO required).
"""
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
from datetime import datetime
from src.processing.transformations.cleansing import (
    apply_business_rules, add_trip_id, add_derived_columns, cast_columns,
)


@pytest.fixture(scope="module")
def spark():
    spark= (
        SparkSession.builder
        .master("local[1]")
        .appName("test_cleansing")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    yield spark
    spark.stop()


def _make_valid_row():
    return {
        "VendorID": 1,
        "tpep_pickup_datetime": datetime(2023, 1, 15, 8, 0, 0),
        "tpep_dropoff_datetime": datetime(2023, 1, 15, 8, 15, 0),
        "passenger_count": 2,
        "trip_distance": 3.5,
        "PULocationID": 161,
        "DOLocationID": 237,
        "payment_type": 1,
        "fare_amount": 15.0,
        "tip_amount": 3.0,
        "total_amount": 20.5,
        "RatecodeID": 1.0,
        "store_and_fwd_flag": "N",
        "extra": 0.5,
        "mta_tax": 0.5,
        "tolls_amount": 0.0,
        "improvement_surcharge": 0.3,
        "congestion_surcharge": 2.5,
    }


def test_valid_row_passes_all_rules(spark):
    """A clean row with correct values should pass all business rules."""
    row = _make_valid_row()
    df = spark.createDataFrame([row])
    df = add_derived_columns(df)
    clean, rejected = apply_business_rules(df)
    assert clean.count() == 1
    assert rejected.count() == 0


def test_negative_fare_is_rejected(spark):
    """Rows with fare_amount below $2.50 must be quarantined."""
    row = {**_make_valid_row(), "fare_amount": -5.0}
    df = spark.createDataFrame([row])
    df = add_derived_columns(df)
    clean, rejected = apply_business_rules(df)
    assert clean.count() == 0
    assert rejected.count() == 1
    assert rejected.first()["rejection_reason"] == "FARE_TOO_LOW"


def test_null_pickup_datetime_is_rejected(spark):
    """Rows with null tpep_pickup_datetime must be rejected."""
    row = {**_make_valid_row(), "tpep_pickup_datetime": None}

    schema = StructType([
        StructField("VendorID", IntegerType(), True),
        StructField("tpep_pickup_datetime", TimestampType(), True),
        StructField("tpep_dropoff_datetime", TimestampType(), True),
        StructField("passenger_count", IntegerType(), True),
        StructField("trip_distance", DoubleType(), True),
        StructField("PULocationID", IntegerType(), True),
        StructField("DOLocationID", IntegerType(), True),
        StructField("payment_type", IntegerType(), True),
        StructField("fare_amount", DoubleType(), True),
        StructField("tip_amount", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("RatecodeID", DoubleType(), True),
        StructField("store_and_fwd_flag", StringType(), True),
        StructField("extra", DoubleType(), True),
        StructField("mta_tax", DoubleType(), True),
        StructField("tolls_amount", DoubleType(), True),
        StructField("improvement_surcharge", DoubleType(), True),
        StructField("congestion_surcharge", DoubleType(), True),
    ])

    df = spark.createDataFrame([row], schema=schema)

    # add_derived_columns will handle None gracefully
    df = add_derived_columns(df)

    clean, rejected = apply_business_rules(df)

    assert rejected.count() == 1
    assert rejected.first()["rejection_reason"] == "NULL_PICKUP_DATETIME"


def test_trip_too_short_rejected(spark):
    """Trips under 60 seconds must be rejected as data errors."""
    row = {
        **_make_valid_row(),
        "tpep_dropoff_datetime": datetime(2023, 1, 15, 8, 0, 30),  # 30 seconds
    }
    df = spark.createDataFrame([row])
    df = add_derived_columns(df)
    clean, rejected = apply_business_rules(df)
    assert rejected.count() == 1
    assert rejected.first()["rejection_reason"] == "DURATION_TOO_SHORT"


def test_trip_id_is_deterministic(spark):
    """Same input row should always produce the same trip_id (idempotency)."""
    row = _make_valid_row()
    df1 = add_trip_id(spark.createDataFrame([row]))
    df2 = add_trip_id(spark.createDataFrame([row]))
    id1 = df1.first()["trip_id"]
    id2 = df2.first()["trip_id"]
    assert id1 == id2
    assert len(id1) == 64  # SHA-256 hex = 64 chars


def test_zero_total_amount_rejected(spark):
    """Rows with non-positive total_amount must be rejected."""
    row = {**_make_valid_row(), "total_amount": 0.0}
    df = spark.createDataFrame([row])
    df = add_derived_columns(df)
    clean, rejected = apply_business_rules(df)
    assert rejected.count() == 1
    assert rejected.first()["rejection_reason"] == "TOTAL_AMOUNT_NON_POSITIVE"


def test_multiple_valid_rows(spark):
    """Multiple valid rows should all pass without rejection."""
    rows = [_make_valid_row() for _ in range(5)]
    df = spark.createDataFrame(rows)
    df = add_derived_columns(df)
    clean, rejected = apply_business_rules(df)
    assert clean.count() == 5
    assert rejected.count() == 0
