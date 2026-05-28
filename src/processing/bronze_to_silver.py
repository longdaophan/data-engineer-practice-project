"""
Spark job: Bronze → Silver.

Reads raw Parquet from Bronze MinIO, applies Data Firewall (row-level cleansing),
writes clean rows to Silver Delta Lake using MERGE INTO (idempotent).
Quarantines rejected rows. Emits metrics to metadata_db.
"""
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from src.processing.spark_session import get_spark
from src.processing.transformations.cleansing import (
    add_trip_id, add_derived_columns, apply_business_rules, cast_columns,
)
from src.ingestion.quarantine import quarantine_rows
from src.metadata.tracker import JobTracker
from src.utils.config import get_settings
from src.utils.logger import get_logger

logger = get_logger(__name__)


def run(year: int, month: int, run_id: int) -> dict:
    """
    Execute the Bronze → Silver job for one partition.

    Args:
        year, month: The partition to process (idempotent: re-running is safe).
        run_id: PipelineRun.id for metadata linkage.

    Returns:
        dict with records_in, records_out, records_rejected.
    """
    settings = get_settings()
    partition = f"{year}-{month:02d}"
    bronze_path = (
        f"s3a://{settings.bronze_bucket}/yellow_taxi"
        f"/year={year}/month={month:02d}/"
    )
    silver_path = f"s3a://{settings.silver_bucket}/delta_trips"

    spark = get_spark(app_name=f"bronze_to_silver_{partition}")

    with JobTracker(run_id=run_id, job_name="bronze_to_silver", partition=partition) as tracker:
        # ── Read Bronze ───────────────────────────────────────────────────────
        raw_df = spark.read.parquet(bronze_path)
        records_in = raw_df.count()
        tracker.set_records_in(records_in)
        logger.info("bronze_read", partition=partition, records=records_in)

        # ── Transform ─────────────────────────────────────────────────────────
        typed_df = cast_columns(raw_df)
        with_derived = add_derived_columns(typed_df)
        with_id = add_trip_id(with_derived)

        # Filter to the target partition only (guard against mixed data)
        with_id = with_id.filter(
            (F.year("tpep_pickup_datetime") == year)
            & (F.month("tpep_pickup_datetime") == month)
        )

        clean_df, rejected_df = apply_business_rules(with_id)

        # ── Quarantine rejects ────────────────────────────────────────────────
        quarantine_count = quarantine_rows(
            rejected_df, partition=partition, layer="silver",
            reason="business_rule_violation", run_id=run_id,
        )
        tracker.set_records_rejected(quarantine_count)

        # ── Add audit column ──────────────────────────────────────────────────
        clean_df = clean_df.withColumn("silver_processed_at", F.current_timestamp())

        records_out = clean_df.count()
        tracker.set_records_out(records_out)

        # ── MERGE INTO Silver Delta (idempotent upsert) ───────────────────────
        if DeltaTable.isDeltaTable(spark, silver_path):
            delta_table = DeltaTable.forPath(spark, silver_path)
            delta_table.alias("target").merge(
                clean_df.alias("source"),
                "target.trip_id = source.trip_id",
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        else:
            # First run: create the Delta table partitioned by pickup_date
            (
                clean_df.write
                .format("delta")
                .mode("overwrite")
                .partitionBy("pickup_date")
                .save(silver_path)
            )

        logger.info(
            "silver_written",
            partition=partition,
            records_in=records_in,
            records_out=records_out,
            records_rejected=quarantine_count,
        )

    return {
        "records_in": records_in,
        "records_out": records_out,
        "records_rejected": quarantine_count,
    }
