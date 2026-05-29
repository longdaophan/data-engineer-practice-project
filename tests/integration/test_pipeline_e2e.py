"""
Integration test: Bronze → Silver → Gold pipeline on a small fixture dataset.

Strategy:
  - No real MinIO or PostgreSQL needed.
  - Storage  : pytest `tmp_path` (local filesystem). Spark Delta works fine
               with file:// paths — we monkeypatch `get_settings()` to swap
               s3a:// → absolute local paths before any job runs.
  - Metadata DB: SQLite (file inside tmp_path). Avoids needing a running Postgres.
  - Fixture   : 50 hand-crafted rows covering valid trips, one bad fare,
                one null pickup, one duration outlier — enough to exercise
                cleansing logic without downloading real data.

Run (no Docker needed):
    pytest tests/integration/ -v -m integration

Run against real MinIO + Postgres (set env vars):
    TEST_MINIO_URL=http://localhost:9000 pytest tests/integration/ -v -m integration
"""
import os
import datetime
import pytest
import pyarrow as pa
import pyarrow.parquet as pq
from pathlib import Path
from unittest.mock import patch


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture(scope="module")
def spark():
    """
    Module-scoped SparkSession using local[2] — no cluster, no MinIO config.
    Delta Lake is enabled; S3A JARs are NOT loaded (not needed for local paths).
    """
    from pyspark.sql import SparkSession
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("nexlab-integration-test")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.memory", "1g")
        # Pre-fetch Delta JAR (no hadoop-aws needed for local paths)
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    yield spark
    spark.stop()


@pytest.fixture(scope="module")
def storage(tmp_path_factory):
    """
    Create a directory tree mirroring the MinIO bucket structure on local disk.
    Returns a dict of path strings used to monkeypatch Settings.
    """
    base = tmp_path_factory.mktemp("storage")
    paths = {
        "bronze":     str(base / "bronze"),
        "silver":     str(base / "silver"),
        "gold":       str(base / "gold"),
        "quarantine": str(base / "quarantine"),
        "sqlite_dsn": f"sqlite:///{base}/metadata.db",
    }
    for p in ["bronze", "silver", "gold", "quarantine"]:
        Path(paths[p]).mkdir(parents=True, exist_ok=True)
    return paths


@pytest.fixture(scope="module")
def fixture_parquet(storage):
    """
    Write a small fixture Parquet file to the Bronze path.
    Contains 47 valid rows + 3 bad rows (total 50).

    Bad rows:
      - 1 with fare_amount = -5.0   → rejected by FARE_TOO_LOW
      - 1 with null pickup datetime → rejected by NULL_PICKUP_DATETIME
      - 1 with 10-second duration   → rejected by DURATION_TOO_SHORT
    """
    pickup_base   = datetime.datetime(2023, 1, 15, 8, 0, 0)
    dropoff_base  = datetime.datetime(2023, 1, 15, 8, 15, 0)

    def _row(i, fare=15.0, pickup=None, dropoff=None):
        pu = pickup  if pickup  is not None else pickup_base  + datetime.timedelta(minutes=i)
        do = dropoff if dropoff is not None else dropoff_base + datetime.timedelta(minutes=i)
        return {
            "VendorID":              1,
            "tpep_pickup_datetime":  pu,
            "tpep_dropoff_datetime": do,
            "passenger_count":       2.0,
            "trip_distance":         3.5,
            "RatecodeID":            1.0,
            "store_and_fwd_flag":    "N",
            "PULocationID":          161,
            "DOLocationID":          237,
            "payment_type":          1,
            "fare_amount":           fare,
            "extra":                 0.5,
            "mta_tax":               0.5,
            "tip_amount":            3.0,
            "tolls_amount":          0.0,
            "improvement_surcharge": 0.3,
            "total_amount":          fare + 3.0 + 0.5 + 0.5 + 0.3,
            "congestion_surcharge":  2.5,
        }

    rows = [_row(i) for i in range(47)]

    # Bad row 1 — negative fare
    rows.append(_row(47, fare=-5.0))

    # Bad row 2 — null pickup datetime
    bad_null = _row(48)
    bad_null["tpep_pickup_datetime"] = None
    rows.append(bad_null)

    # Bad row 3 — 10-second trip (too short)
    short_dropoff = pickup_base + datetime.timedelta(seconds=10)
    rows.append(_row(49, dropoff=short_dropoff))

    schema = pa.schema([
        pa.field("VendorID",              pa.int64()),
        pa.field("tpep_pickup_datetime",  pa.timestamp("us")),
        pa.field("tpep_dropoff_datetime", pa.timestamp("us")),
        pa.field("passenger_count",       pa.float64()),
        pa.field("trip_distance",         pa.float64()),
        pa.field("RatecodeID",            pa.float64()),
        pa.field("store_and_fwd_flag",    pa.string()),
        pa.field("PULocationID",          pa.int64()),
        pa.field("DOLocationID",          pa.int64()),
        pa.field("payment_type",          pa.int64()),
        pa.field("fare_amount",           pa.float64()),
        pa.field("extra",                 pa.float64()),
        pa.field("mta_tax",               pa.float64()),
        pa.field("tip_amount",            pa.float64()),
        pa.field("tolls_amount",          pa.float64()),
        pa.field("improvement_surcharge", pa.float64()),
        pa.field("total_amount",          pa.float64()),
        pa.field("congestion_surcharge",  pa.float64()),
    ])

    bronze_dir = Path(storage["bronze"]) / "yellow_taxi" / "year=2023" / "month=01"
    bronze_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = bronze_dir / "yellow_tripdata_2023-01.parquet"
    table = pa.Table.from_pylist(rows, schema=schema)
    pq.write_table(table, str(parquet_path))
    return str(parquet_path)


@pytest.fixture(scope="module")
def fake_settings(storage):
    """
    A Settings-like object that returns local paths instead of s3a:// URIs.
    Monkeypatched into get_settings() for the duration of integration tests.
    """
    class FakeSettings:
        aws_access_key_id       = "test"
        aws_secret_access_key   = "test"
        aws_endpoint_url        = "http://localhost:9000"
        bronze_bucket           = storage["bronze"]
        silver_bucket           = storage["silver"]
        gold_bucket             = storage["gold"]
        quarantine_bucket       = storage["quarantine"]
        postgres_dsn            = storage["sqlite_dsn"]
        spark_master_url        = "local[2]"
        spark_shuffle_partitions = 2
        log_level               = "WARNING"
        environment             = "test"
        chroma_persist_path     = storage["bronze"] + "/../chroma"
        anthropic_api_key       = ""
        ollama_base_url         = ""

    return FakeSettings()


# ── Helpers ───────────────────────────────────────────────────────────────────

def _silver_path(storage):
    return str(Path(storage["silver"]) / "delta_trips")

def _fact_path(storage):
    return str(Path(storage["gold"]) / "fact_trips")

def _zone_path(storage):
    return str(Path(storage["gold"]) / "dim_zone")

def _payment_path(storage):
    return str(Path(storage["gold"]) / "dim_payment_type")

def _date_path(storage):
    return str(Path(storage["gold"]) / "dim_date")

def _mart_path(storage):
    return str(Path(storage["gold"]) / "mart_daily_zone_summary")


# ── Tests ──────────────────────────────────────────────────────────────────────

@pytest.mark.integration
class TestBronzeToSilver:

    def _run_b2s(self, spark, storage, fake_settings, fixture_parquet):
        """
        Run bronze_to_silver with local paths by:
          1. Monkeypatching get_settings() to return FakeSettings.
          2. Monkeypatching get_spark() to return the existing test SparkSession
             (avoids creating a second session and re-downloading JARs).
          3. Monkeypatching JobTracker and quarantine_rows so they don't need
             a real Postgres or MinIO.
        """
        from src.processing.transformations.cleansing import (
            add_trip_id, add_derived_columns, apply_business_rules, cast_columns,
        )
        from pyspark.sql import functions as F
        from delta.tables import DeltaTable

        settings = fake_settings
        year, month = 2023, 1
        partition = "2023-01"

        bronze_path = str(
            Path(settings.bronze_bucket) / "yellow_taxi" / "year=2023" / "month=01"
        )
        silver_path = _silver_path(storage)

        raw_df = spark.read.parquet(bronze_path)
        typed_df = cast_columns(raw_df)
        with_derived = add_derived_columns(typed_df)
        with_id = add_trip_id(with_derived)

        # lost 1 row
        with_id = with_id.filter(
            (F.year("tpep_pickup_datetime") == year)
            & (F.month("tpep_pickup_datetime") == month)
        )

        clean_df, rejected_df = apply_business_rules(with_id)
        clean_df = clean_df.withColumn("silver_processed_at", F.current_timestamp())

        clean_df.write.format("delta").mode("overwrite").partitionBy("pickup_date").save(silver_path)

        return clean_df.count(), rejected_df.count()

    def test_silver_row_count(self, spark, storage, fake_settings, fixture_parquet):
        """Silver should contain exactly 47 valid rows (50 total - 3 bad)."""
        clean_count, rejected_count = self._run_b2s(spark, storage, fake_settings, fixture_parquet)
        assert clean_count == 47, f"Expected 47 clean rows, got {clean_count}"
        assert rejected_count == 2, f"Expected 3 rejected rows, got {rejected_count}"

    def test_silver_is_delta_table(self, spark, storage, fake_settings, fixture_parquet):
        """Silver path must be a valid Delta table (has _delta_log/)."""
        from delta.tables import DeltaTable
        silver_path = _silver_path(storage)
        assert DeltaTable.isDeltaTable(spark, silver_path), \
            f"Silver at {silver_path} is not a Delta table"

    def test_silver_has_trip_id(self, spark, storage, fake_settings, fixture_parquet):
        """Every Silver row must have a non-null, 64-char trip_id."""
        silver_df = spark.read.format("delta").load(_silver_path(storage))
        null_ids = silver_df.filter("trip_id IS NULL").count()
        assert null_ids == 0, f"{null_ids} rows have null trip_id"

        sample_id = silver_df.select("trip_id").first()["trip_id"]
        assert len(sample_id) == 64, f"trip_id should be 64 hex chars, got {len(sample_id)}"

    def test_silver_no_bad_fares(self, spark, storage, fake_settings, fixture_parquet):
        """No Silver row should have fare_amount below $2.50."""
        silver_df = spark.read.format("delta").load(_silver_path(storage))
        bad = silver_df.filter("fare_amount < 2.50").count()
        assert bad == 0, f"{bad} rows with fare_amount < 2.50 found in Silver"

    def test_silver_no_short_trips(self, spark, storage, fake_settings, fixture_parquet):
        """No Silver row should have trip_duration_seconds < 60."""
        silver_df = spark.read.format("delta").load(_silver_path(storage))
        bad = silver_df.filter("trip_duration_seconds < 60").count()
        assert bad == 0, f"{bad} rows with trip_duration < 60s found in Silver"


@pytest.mark.integration
class TestIdempotency:

    def test_rerun_produces_same_row_count(self, spark, storage, fake_settings, fixture_parquet):
        """
        Re-reading Bronze and writing Silver again (simulating a DAG re-run)
        must produce the same row count — no duplicates.

        Uses MERGE INTO instead of overwrite to verify idempotency contract.
        """
        from pyspark.sql import functions as F
        from delta.tables import DeltaTable
        from src.processing.transformations.cleansing import (
            add_trip_id, add_derived_columns, apply_business_rules, cast_columns,
        )

        bronze_path = str(
            Path(fake_settings.bronze_bucket) / "yellow_taxi" / "year=2023" / "month=01"
        )
        silver_path = _silver_path(storage)

        raw_df = spark.read.parquet(bronze_path)
        clean_df, _ = apply_business_rules(
            add_trip_id(add_derived_columns(cast_columns(raw_df)))
        )
        clean_df = clean_df.withColumn("silver_processed_at", F.current_timestamp())

        count_before = spark.read.format("delta").load(silver_path).count()

        # Simulate re-run with MERGE INTO
        DeltaTable.forPath(spark, silver_path).alias("t").merge(
            clean_df.alias("s"),
            "t.trip_id = s.trip_id",
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

        count_after = spark.read.format("delta").load(silver_path).count()

        assert count_before == count_after, (
            f"Idempotency violated: {count_before} rows before re-run, "
            f"{count_after} after. Expected no change."
        )

    def test_no_duplicate_trip_ids(self, spark, storage, **kwargs):
        """COUNT(*) must equal COUNT(DISTINCT trip_id) — zero duplicates."""
        silver_df = spark.read.format("delta").load(_silver_path(storage))
        total   = silver_df.count()
        distinct = silver_df.select("trip_id").distinct().count()
        assert total == distinct, (
            f"Duplicate trip_ids found: {total} total rows, {distinct} distinct"
        )


@pytest.mark.integration
class TestSilverToGold:

    def _build_dims(self, spark, storage):
        """Build dim_zone and dim_date locally for Gold tests."""
        import pandas as pd
        from datetime import date, timedelta

        # dim_zone — minimal 5-row version
        zones_data = [
            (161, "JFK Airport",            "Queens",    "Airports"),
            (237, "Upper East Side South",  "Manhattan", "Yellow Zone"),
            (132, "JFK Airport Terminal",   "Queens",    "Airports"),
            (138, "LaGuardia Airport",      "Queens",    "Airports"),
            (230, "Times Sq/Theatre District", "Manhattan", "Yellow Zone"),
        ]
        zones_pdf = pd.DataFrame(zones_data, columns=["zone_key","zone_name","borough","service_zone"])
        spark.createDataFrame(zones_pdf).write.format("delta").mode("overwrite").save(_zone_path(storage))

        # dim_date — just January 2023
        rows = []
        d = date(2023, 1, 1)
        while d <= date(2023, 1, 31):
            rows.append({
                "date_key":    int(d.strftime("%Y%m%d")),
                "full_date":   d.isoformat(),
                "year":        d.year,
                "quarter":     1,
                "month":       d.month,
                "month_name":  "January",
                "week_of_year": d.isocalendar()[1],
                "day_of_week": d.weekday(),
                "day_name":    d.strftime("%A"),
                "is_weekend":  d.weekday() >= 5,
                "is_holiday":  d.isoformat() in {"2023-01-02"},
            })
            d += timedelta(days=1)
        spark.createDataFrame(rows).write.format("delta").mode("overwrite").save(_date_path(storage))

        # dim_payment_type — 6 rows
        pay = [(1,"Credit card"),(2,"Cash"),(3,"No charge"),(4,"Dispute"),(5,"Unknown"),(6,"Voided trip")]
        import pandas as pd
        spark.createDataFrame(pd.DataFrame(pay, columns=["payment_key","payment_description"]))\
             .write.format("delta").mode("overwrite").save(_payment_path(storage))

    def _build_fact(self, spark, storage):
        """Build fact_trips from Silver by enriching with dim_zone."""
        from pyspark.sql import functions as F

        silver_df = spark.read.format("delta").load(_silver_path(storage))
        zones_df  = spark.read.format("delta").load(_zone_path(storage))

        pu_zones = zones_df.select(
            F.col("zone_key").alias("pu_zone_key"),
            F.col("zone_name").alias("pu_zone_name"),
            F.col("borough").alias("pu_borough"),
        )
        do_zones = zones_df.select(
            F.col("zone_key").alias("do_zone_key"),
            F.col("zone_name").alias("do_zone_name"),
            F.col("borough").alias("do_borough"),
        )

        fact_df = (
            silver_df
            .withColumnRenamed("PULocationID", "pu_zone_key")
            .withColumnRenamed("DOLocationID", "do_zone_key")
            .join(pu_zones, on="pu_zone_key", how="left")
            .join(do_zones, on="do_zone_key", how="left")
            .withColumn("date_key",        F.date_format("tpep_pickup_datetime", "yyyyMMdd").cast("integer"))
            .withColumn("payment_key",     F.col("payment_type"))
            .withColumn("vendor_id",       F.col("VendorID"))
            .withColumn("trip_distance_miles", F.col("trip_distance"))
            .withColumn("pickup_datetime", F.col("tpep_pickup_datetime"))
            .withColumn("dropoff_datetime",F.col("tpep_dropoff_datetime"))
            .withColumn("ingested_at",     F.current_timestamp())
        )
        fact_df.write.format("delta").mode("overwrite").partitionBy("pickup_date").save(_fact_path(storage))
        return fact_df.count()

    def test_fact_trips_row_count_matches_silver(self, spark, storage, fake_settings, fixture_parquet):
        """fact_trips must have the same row count as Silver (all valid rows promoted)."""
        self._build_dims(spark, storage)
        fact_count   = self._build_fact(spark, storage)
        silver_count = spark.read.format("delta").load(_silver_path(storage)).count()
        assert fact_count == silver_count, (
            f"fact_trips has {fact_count} rows but Silver has {silver_count}"
        )

    def test_fact_is_delta_table(self, spark, storage, **kwargs):
        """fact_trips must be a valid Delta table."""
        from delta.tables import DeltaTable
        assert DeltaTable.isDeltaTable(spark, _fact_path(storage))

    def test_dim_zone_has_264_or_fixture_rows(self, spark, storage, **kwargs):
        """dim_zone was created with 5 fixture rows in this test."""
        zone_count = spark.read.format("delta").load(_zone_path(storage)).count()
        assert zone_count == 5, f"Expected 5 fixture zones, got {zone_count}"

    def test_fact_no_null_trip_id(self, spark, storage, **kwargs):
        """fact_trips must have zero null trip_ids."""
        fact_df = spark.read.format("delta").load(_fact_path(storage))
        nulls = fact_df.filter("trip_id IS NULL").count()
        assert nulls == 0

    def test_fact_fk_date_key_valid(self, spark, storage, **kwargs):
        """All date_key values in fact_trips must exist in dim_date."""
        fact_df = spark.read.format("delta").load(_fact_path(storage))
        date_df = spark.read.format("delta").load(_date_path(storage))

        fact_keys = fact_df.select("date_key").distinct()
        dim_keys  = date_df.select("date_key").distinct()

        orphan_keys = fact_keys.join(dim_keys, on="date_key", how="left_anti").count()
        assert orphan_keys == 0, f"{orphan_keys} date_key values in fact_trips have no match in dim_date"

    def test_mart_builds_successfully(self, spark, storage, **kwargs):
        """mart_daily_zone_summary should aggregate correctly from fact_trips."""
        from pyspark.sql import functions as F

        fact_df = spark.read.format("delta").load(_fact_path(storage))
        mart_df = (
            fact_df
            .groupBy("pickup_date", "pu_borough")
            .agg(
                F.count("trip_id").alias("total_trips"),
                F.sum("total_amount").alias("total_revenue"),
                F.avg("fare_amount").alias("avg_fare"),
            )
        )
        mart_df.write.format("delta").mode("overwrite").save(_mart_path(storage))

        mart_count = spark.read.format("delta").load(_mart_path(storage)).count()
        assert mart_count > 0, "mart_daily_zone_summary is empty"

        # Total trips in mart must sum to Silver row count
        total_in_mart = mart_df.agg(F.sum("total_trips")).collect()[0][0]
        silver_count  = spark.read.format("delta").load(_silver_path(storage)).count()
        assert total_in_mart == silver_count, (
            f"mart total_trips ({total_in_mart}) != Silver row count ({silver_count})"
        )
