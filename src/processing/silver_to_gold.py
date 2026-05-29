"""
Spark job: Silver → Gold (Star Schema).

Builds / refreshes:
  - dim_date       (generated range 2022-2026)
  - dim_zone       (from TLC taxi_zone_lookup.csv in Bronze)
  - dim_payment_type (seeded, 6 rows)
  - fact_trips     (enriched, surrogate-keyed)
  - mart_daily_zone_summary (pre-aggregated OBT)

All writes use MERGE INTO for idempotency.
"""
from datetime import date, timedelta
import pandas as pd
from pyspark.sql import SparkSession, functions as F
from delta.tables import DeltaTable
from src.processing.spark_session import get_spark
from src.processing.transformations.enrichment import load_dim_zone, enrich_with_zones
from src.processing.transformations.aggregations import build_daily_zone_summary, add_rolling_average
from src.metadata.tracker import JobTracker
from src.utils.config import get_settings
from src.utils.logger import get_logger

logger = get_logger(__name__)

US_HOLIDAYS = {
    # A minimal set; extend as needed
    "2023-01-02", "2023-07-04", "2023-11-23", "2023-12-25",
    "2024-01-01", "2024-07-04", "2024-11-28", "2024-12-25",
    "2025-01-01", "2025-07-04", "2025-11-27", "2025-12-25",
}

PAYMENT_TYPES = [
    (1, "Credit card"), (2, "Cash"), (3, "No charge"),
    (4, "Dispute"), (5, "Unknown"), (6, "Voided trip"),
]


def _build_dim_date(spark: SparkSession, gold_bucket: str) -> None:
    """Generate a date dimension spanning 2022-01-01 to 2026-12-31."""
    path = f"s3a://{gold_bucket}/dim_date"
    if DeltaTable.isDeltaTable(spark, path):
        logger.info("dim_date_already_exists", path=path)
        return

    rows = []
    current = date(2022, 1, 1)
    end = date(2026, 12, 31)
    while current <= end:
        rows.append({
            "date_key": int(current.strftime("%Y%m%d")),
            "full_date": current.isoformat(),
            "year": current.year,
            "quarter": (current.month - 1) // 3 + 1,
            "month": current.month,
            "month_name": current.strftime("%B"),
            "week_of_year": current.isocalendar()[1],
            "day_of_week": current.weekday(),
            "day_name": current.strftime("%A"),
            "is_weekend": current.weekday() >= 5,
            "is_holiday": current.isoformat() in US_HOLIDAYS,
        })
        current += timedelta(days=1)

    pdf = pd.DataFrame(rows)
    dim_date_df = spark.createDataFrame(pdf)
    dim_date_df.write.format("delta").mode("overwrite").save(path)
    logger.info("dim_date_created", rows=len(rows))


def _build_dim_zone(spark: SparkSession, bronze_bucket: str, gold_bucket: str) -> None:
    """Build dim_zone from the TLC lookup CSV stored in Bronze."""
    csv_path = f"s3a://{bronze_bucket}/taxi_zones/taxi_zone_lookup.csv"
    gold_path = f"s3a://{gold_bucket}/dim_zone"

    zones_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(csv_path)
        .select(
            F.col("LocationID").alias("zone_key"),
            F.col("Zone").alias("zone_name"),
            F.col("Borough").alias("borough"),
            F.col("service_zone"),
        )
    )

    if DeltaTable.isDeltaTable(spark, gold_path):
        DeltaTable.forPath(spark, gold_path).alias("t").merge(
            zones_df.alias("s"), "t.zone_key = s.zone_key"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    else:
        zones_df.write.format("delta").mode("overwrite").save(gold_path)

    logger.info("dim_zone_built", rows=zones_df.count())


def _build_dim_payment(spark: SparkSession, gold_bucket: str) -> None:
    payment_path = f"s3a://{gold_bucket}/dim_payment_type"
    pdf = pd.DataFrame(PAYMENT_TYPES, columns=["payment_key", "payment_description"])
    df = spark.createDataFrame(pdf)
    df.write.format("delta").mode("overwrite").save(payment_path)
    logger.info("dim_payment_type_built")


def _build_fact_trips(spark: SparkSession, silver_bucket: str, gold_bucket: str,
                      year: int, month: int) -> int:
    """Build/merge fact_trips for a single partition."""
    silver_path = f"s3a://{silver_bucket}/delta_trips"
    fact_path = f"s3a://{gold_bucket}/fact_trips"

    silver_df = (
        spark.read.format("delta").load(silver_path)
        .filter(
            (F.year("tpep_pickup_datetime") == year)
            & (F.month("tpep_pickup_datetime") == month)
        )
    )

    zones_df = load_dim_zone(spark)
    enriched = enrich_with_zones(silver_df, zones_df)

    fact_df = (
        enriched
        .withColumnRenamed("VendorID", "vendor_id")
        .withColumnRenamed("passenger_count", "passenger_count")
        .withColumnRenamed("trip_distance", "trip_distance_miles")
        .withColumnRenamed("payment_type", "payment_key")
        .withColumn("date_key", F.date_format("tpep_pickup_datetime", "yyyyMMdd").cast("integer"))
        .withColumn("pickup_datetime", F.col("tpep_pickup_datetime"))
        .withColumn("dropoff_datetime", F.col("tpep_dropoff_datetime"))
        .withColumn("ingested_at", F.current_timestamp())
        .select(
            "trip_id", "date_key", "pu_zone_key", "do_zone_key", "payment_key",
            "vendor_id", "passenger_count", "trip_distance_miles",
            "fare_amount", "tip_amount", "total_amount",
            "trip_duration_seconds", "speed_mph",
            "pu_borough", "do_borough", "pu_zone_name", "do_zone_name",
            "pickup_datetime", "dropoff_datetime", "pickup_date", "ingested_at",
        )
    )

    count = fact_df.count()

    if DeltaTable.isDeltaTable(spark, fact_path):
        DeltaTable.forPath(spark, fact_path).alias("t").merge(
            fact_df.alias("s"), "t.trip_id = s.trip_id"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    else:
        fact_df.write.format("delta").partitionBy("pickup_date").mode("overwrite").save(fact_path)

    logger.info("fact_trips_built", partition=f"{year}-{month:02d}", count=count)
    return count


def run(year: int, month: int, run_id: int) -> dict:
    settings = get_settings()
    partition = f"{year}-{month:02d}"
    spark = get_spark(app_name=f"silver_to_gold_{partition}")

    with JobTracker(run_id=run_id, job_name="silver_to_gold", partition=partition) as tracker:
        _build_dim_date(spark, settings.gold_bucket)
        _build_dim_zone(spark, settings.bronze_bucket, settings.gold_bucket)
        _build_dim_payment(spark, settings.gold_bucket)

        count = _build_fact_trips(spark, settings.silver_bucket, settings.gold_bucket, year, month)
        tracker.set_records_out(count)

        # ── Rebuild mart (full overwrite — it's cheap, it's small) ────────────
        fact_all = spark.read.format("delta").load(f"s3a://{settings.gold_bucket}/fact_trips")
        mart = build_daily_zone_summary(fact_all)
        mart = add_rolling_average(mart, days=7)
        mart.write.format("delta").mode("overwrite").save(
            f"s3a://{settings.gold_bucket}/mart_daily_zone_summary"
        )
        logger.info("mart_rebuilt", mart_rows=mart.count())

        # ── Compute data freshness ────────────────────────────────────────────
        max_ts = fact_all.agg(F.max("pickup_datetime")).collect()[0][0]
        if max_ts:
            from datetime import datetime, timezone
            now = datetime.now(timezone.utc).replace(tzinfo=None)
            freshness_hours = (now - max_ts).total_seconds() / 3600
            tracker.set_freshness(round(freshness_hours, 2))

    return {"records_out": count}
