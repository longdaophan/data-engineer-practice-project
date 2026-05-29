import os
import tempfile
from datetime import datetime
from pathlib import Path
from typing import Optional

import httpx
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    before_sleep_log,
    retry_if_exception_type,
)
import logging

from src.utils.config import get_settings
from src.utils.logger import get_logger
from src.utils.minio_client import upload_file, sha256_of_file, get_object_metadata, object_exists
from src.ingestion.schema_validator import validate_parquet_schema
from src.metadata.tracker import JobTracker
from src.ingestion.quarantine import quarantine_file

logger = get_logger(__name__)

# TLC CDN base URLs
TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
TLC_ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

# Bronze key for the zones lookup file (stable reference — never partitioned)
ZONES_BRONZE_KEY = "taxi_zones/taxi_zone_lookup.csv"


def build_remote_url(year: int, month: int) -> str:
    return f"{TLC_BASE_URL}/yellow_tripdata_{year}-{month:02d}.parquet"


def build_bronze_key(year: int, month: int) -> str:
    return f"yellow_taxi/year={year}/month={month:02d}/yellow_tripdata_{year}-{month:02d}.parquet"

def download_taxi_zones(force: bool = False) -> str:
    """
    Download taxi_zone_lookup.csv from TLC and upload to Bronze MinIO.

    This is reference/dimension data — 264 rows, ~10KB, rarely changes.
    Idempotent: skips download if the file already exists in Bronze,
    unless force=True.

    Args:
        force: Re-download even if the file already exists in Bronze.

    Returns:
        The MinIO Bronze key of the uploaded file.

    Raises:
        httpx.HTTPError: if download fails after all retries.
    """
    settings = get_settings()

    # ── Idempotency: skip if already uploaded ─────────────────────────────────
    if not force and object_exists(settings.bronze_bucket, ZONES_BRONZE_KEY):
        logger.info(
            "zones_skipped_already_in_bronze",
            key=ZONES_BRONZE_KEY,
            hint="Pass force=True to re-download",
        )
        return ZONES_BRONZE_KEY

    with tempfile.TemporaryDirectory() as tmpdir:
        local_path = os.path.join(tmpdir, "taxi_zone_lookup.csv")
        _download_with_retry(TLC_ZONES_URL, local_path)

        size_bytes = Path(local_path).stat().st_size
        if size_bytes == 0:
            raise ValueError(f"Downloaded taxi_zone_lookup.csv is empty: {TLC_ZONES_URL}")

        checksum = sha256_of_file(local_path)
        logger.info(
            "zones_download_complete",
            size_bytes=size_bytes,
            sha256=checksum[:16] + "...",
            key=ZONES_BRONZE_KEY,
        )

        success = upload_file(local_path, settings.bronze_bucket, ZONES_BRONZE_KEY)
        if not success:
            raise RuntimeError(f"Failed to upload taxi_zone_lookup.csv to Bronze MinIO")

    logger.info("zones_ingested_to_bronze", key=ZONES_BRONZE_KEY, size_bytes=size_bytes)
    return ZONES_BRONZE_KEY

@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=30),
    before_sleep=before_sleep_log(logging.getLogger(__name__), logging.WARNING),
    retry=retry_if_exception_type((ConnectionError, TimeoutError)),
    reraise=True,
)
def _download_with_retry(url: str, dest_path: str) -> None:
    logger.info("downloading", url=url, dest=dest_path)
    with httpx.stream("GET", url, timeout=120, follow_redirects=True) as response:
        response.raise_for_status()
        with open(dest_path, "wb") as f:
            for chunk in response.iter_bytes(chunk_size=65536):
                f.write(chunk)


def download_partition(year: int, month: int, run_id: Optional[int] = None) -> Optional[str]:
    settings = get_settings()
    bronze_key = build_bronze_key(year, month)
    partition = f"{year}-{month:02d}"
    url = build_remote_url(year, month)

    with JobTracker(run_id=run_id, job_name="download_partition", partition=partition) as tracker:
        with tempfile.TemporaryDirectory() as tmpdir:
            local_path = os.path.join(tmpdir, f"yellow_tripdata_{year}-{month:02d}.parquet")

            _download_with_retry(url, local_path)

            size_bytes = Path(local_path).stat().st_size
            if size_bytes == 0:
                raise ValueError(f"Downloaded file is empty: {url}")

            checksum = sha256_of_file(local_path)

            # ── Idempotency ───────────────────────────────────────────────
            metadata = get_object_metadata(settings.bronze_bucket, bronze_key)
            if metadata and metadata.get("sha256") == checksum:
                logger.info("skipped_already_in_bronze", partition=partition, key=bronze_key)
                return bronze_key

            # ── Schema validation ─────────────────────────────────────────
            validation = validate_parquet_schema(local_path, year=year)
            tracker.set_records_in(validation.row_count)
            if not validation.is_valid:
                quarantine_file(
                    local_path=local_path,
                    partition=partition,
                    violations=validation.violations,
                    run_id=run_id,
                )
                raise ValueError(f"Schema validation failed for {partition}: {validation.violations}")

            # ── Upload ────────────────────────────────────────────────────
            success = upload_file(
                local_path, settings.bronze_bucket, bronze_key,
                metadata={"sha256": checksum, "partition": partition, "source": "nyc_tlc"},
            )
            if not success:
                raise RuntimeError(f"MinIO upload failed for {bronze_key}.")

            tracker.set_records_out(validation.row_count)
            tracker.add_note("size_bytes", size_bytes)
            tracker.add_note("sha256", checksum)
            tracker.add_note("source_url", url)

    logger.info("ingested_to_bronze", partition=partition, key=bronze_key, size_bytes=size_bytes)
    return bronze_key