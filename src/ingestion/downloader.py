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
from sqlalchemy.orm import Session

from src.utils.config import get_settings
from src.utils.logger import get_logger
from src.utils.minio_client import upload_file, sha256_of_file, get_object_metadata
from src.ingestion.schema_validator import validate_parquet_schema
from src.metadata.models import get_engine, JobMetric
from src.ingestion.quarantine import quarantine_file

logger = get_logger(__name__)

TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"


def build_remote_url(year: int, month: int) -> str:
    return f"{TLC_BASE_URL}/yellow_tripdata_{year}-{month:02d}.parquet"


def build_bronze_key(year: int, month: int) -> str:
    return f"yellow_taxi/year={year}/month={month:02d}/yellow_tripdata_{year}-{month:02d}.parquet"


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


def download_partition(
    year: int,
    month: int,
    run_id: Optional[int] = None,
) -> Optional[str]:
    """
    Download one month's Parquet file, validate schema, then upload to Bronze.

    Returns:
        MinIO key nếu thành công, None nếu skip (đã tồn tại).
    Raises:
        httpx.HTTPError: download thất bại sau tất cả retry.
        RuntimeError: upload MinIO thất bại (infra error).
        ValueError: schema không hợp lệ → file đã được quarantine.
    """
    settings = get_settings()
    bronze_key = build_bronze_key(year, month)
    partition = f"{year}-{month:02d}"
    started_at = datetime.now()

    url = build_remote_url(year, month)

    with tempfile.TemporaryDirectory() as tmpdir:
        local_path = os.path.join(tmpdir, f"yellow_tripdata_{year}-{month:02d}.parquet")

        # ── Download ──────────────────────────────────────────────────────────
        _download_with_retry(url, local_path)

        size_bytes = Path(local_path).stat().st_size
        if size_bytes == 0:
            raise ValueError(f"Downloaded file is empty: {url}")

        # ── Checksum (lưu để dùng sau, không chỉ log) ────────────────────────
        checksum = sha256_of_file(local_path)
        logger.info(
            "download_complete",
            partition=partition,
            size_bytes=size_bytes,
            sha256=checksum,  # lưu full, truncate chỉ để log là ổn
        )

        # ── Idempotency ───────────────────────────────────────────────────────────
        metadata = get_object_metadata(
            settings.bronze_bucket,
            bronze_key,
        )
        if metadata:
            bronze_checksum = metadata.get("sha256")

            if bronze_checksum == checksum:
                logger.info(
                    "skipped_already_in_bronze",
                    partition=partition,
                    key=bronze_key,
                )

                return bronze_key

        # ── Schema validation (Data Firewall Tier 1) ──────────────────────────
        validation = validate_parquet_schema(local_path)
        if not validation.is_valid:
            quarantine_file(
                local_path=local_path,
                partition=partition,
                violations=validation.violations,
                run_id=run_id,
            )
            raise ValueError(f"Schema validation failed for {partition}: {validation.violations}")

        # ── Upload lên Bronze (infra operation) ───────────────────────────────
        success = upload_file(
            local_path,
            settings.bronze_bucket,
            bronze_key,
            metadata={
                "sha256": checksum,
                "partition": partition,
                "source": "nyc_tlc",
            },
        )
        if not success:
            # Infra error → raise thẳng để Airflow retry/fail
            # KHÔNG quarantine vì đây không phải lỗi data
            raise RuntimeError(
                f"MinIO upload failed for {bronze_key}. "
                "Check MinIO connectivity — this is an infrastructure error, not a data issue."
            )

        # ── Ghi JobMetric ─────────────────────────────────────────────────────
        finished_at = datetime.now()
        if run_id is not None:
            _write_job_metric(
                run_id=run_id,
                partition=partition,
                started_at=started_at,
                finished_at=finished_at,
                size_bytes=size_bytes,
                row_count=validation.row_count,
                checksum=checksum,
            )

    logger.info("ingested_to_bronze", partition=partition, key=bronze_key, size_bytes=size_bytes)
    return bronze_key


def _write_job_metric(
    run_id: int,
    partition: str,
    started_at: datetime,
    finished_at: datetime,
    size_bytes: int,
    row_count: int,
    checksum: str,
) -> None:
    engine = get_engine()
    with Session(engine) as session:
        metric = JobMetric(
            run_id=run_id,
            job_name="download_partition",
            started_at=started_at,
            finished_at=finished_at,
            duration_s=(finished_at - started_at).total_seconds(),
            records_in=row_count,
            records_out=row_count,
            records_rejected=0,
            notes={
                "partition": partition,
                "size_bytes": size_bytes,
                "sha256": checksum,
            },
        )
        session.add(metric)
        session.commit()
