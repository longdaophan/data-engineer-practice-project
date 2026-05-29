#!/usr/bin/env python3
"""
Bootstrap script: create MinIO buckets + initialise metadata DB tables.
Safe to run multiple times (idempotent).

Usage:
    python scripts/bootstrap_minio.py
    # or via Make:
    make bootstrap
"""
from src.utils.minio_client import ensure_bucket
from src.utils.config import get_settings
from src.metadata.models import init_db
from src.ingestion.downloader import download_taxi_zones
from src.utils.logger import get_logger

logger = get_logger(__name__)


def main():
    settings = get_settings()
    buckets = [
        settings.bronze_bucket,
        settings.silver_bucket,
        settings.gold_bucket,
        settings.quarantine_bucket,
    ]
    logger.info("bootstrap_start", buckets=buckets)
    for bucket in buckets:
        ensure_bucket(bucket)

    init_db()
       
    # Download taxi zones lookup (reference data — needed before first pipeline run)
    print("\n📥 Downloading taxi_zone_lookup.csv to Bronze...")
    key = download_taxi_zones(force=False)
    print(f"   ✅ s3://bronze/{key}")
    
    logger.info("bootstrap_complete", message="All buckets created, DB tables initialised")
    print("\n✅ Bootstrap complete:")
    for b in buckets:
        print(f"   s3://{b}/  ← ready")
    print("   PostgreSQL tables ← created")


if __name__ == "__main__":
    main()
