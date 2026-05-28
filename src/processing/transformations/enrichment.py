"""
Transformation Job 2 — Enrich trips with zone metadata.

Joins cleaned trips with dim_zone twice (pickup and dropoff).
This is the meaningful multi-entity join required by Nexlab req 2.3.
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from src.utils.config import get_settings
from src.utils.logger import get_logger

logger = get_logger(__name__)


def load_dim_zone(spark: SparkSession) -> DataFrame:
    """Load taxi zone lookup from Gold dim_zone Delta table."""
    settings = get_settings()
    return spark.read.format("delta").load(
        f"s3a://{settings.gold_bucket}/dim_zone"
    )


def enrich_with_zones(trips_df: DataFrame, zones_df: DataFrame) -> DataFrame:
    """
    Left-join trips with zone dimension for both pickup and dropoff.

    Adds columns:
        pu_zone_name, pu_borough, pu_service_zone
        do_zone_name, do_borough, do_service_zone
    """
    pu_zones = zones_df.select(
        F.col("zone_key").alias("pu_zone_key"),
        F.col("zone_name").alias("pu_zone_name"),
        F.col("borough").alias("pu_borough"),
        F.col("service_zone").alias("pu_service_zone"),
    )
    do_zones = zones_df.select(
        F.col("zone_key").alias("do_zone_key"),
        F.col("zone_name").alias("do_zone_name"),
        F.col("borough").alias("do_borough"),
        F.col("service_zone").alias("do_service_zone"),
    )

    enriched = (
        trips_df
        .withColumnRenamed("PULocationID", "pu_zone_key")
        .withColumnRenamed("DOLocationID", "do_zone_key")
        .join(pu_zones, on="pu_zone_key", how="left")
        .join(do_zones, on="do_zone_key", how="left")
    )

    logger.info("enrichment_complete", input_cols=len(trips_df.columns), output_cols=len(enriched.columns))
    return enriched
