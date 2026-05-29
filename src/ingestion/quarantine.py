"""
Quarantine handler — moves invalid files/records to the quarantine zone
and writes an audit record to the metadata database.
"""
from datetime import datetime
from sqlalchemy.orm import Session
from src.metadata.models import QuarantineLog, get_engine
from src.utils.config import get_settings
from src.utils.logger import get_logger
from src.utils.minio_client import upload_file

logger = get_logger(__name__)


def quarantine_file(
    local_path: str,
    partition: str,
    violations: list[str],
    run_id: int | None = None,
) -> str:
    """
    Upload an invalid raw file to the quarantine bucket.

    Args:
        local_path: Path to the local file.
        partition: YYYY-MM string (used to organise quarantine path).
        violations: List of violation messages from schema_validator.
        run_id: Optional pipeline run ID for metadata linkage.

    Returns:
        The quarantine MinIO key.
    """
    settings = get_settings()
    filename = local_path.split("/")[-1]
    quarantine_key = f"schema_rejects/{partition}/{filename}"

    upload_file(local_path, settings.quarantine_bucket, quarantine_key)

    engine = get_engine()
    with Session(engine) as session:
        log = QuarantineLog(
            run_id=run_id,
            layer="ingestion",
            source_partition=partition,
            quarantine_path=f"s3://{settings.quarantine_bucket}/{quarantine_key}",
            record_count=0,   # file-level quarantine: unknown row count
            violations=violations,
            quarantined_at=datetime.now(),
        )
        session.add(log)
        session.commit()

    logger.warning(
        "file_quarantined",
        partition=partition,
        quarantine_key=quarantine_key,
        violation_count=len(violations),
        violations=violations,
    )
    return quarantine_key


def quarantine_rows(
    spark_df,                 # pyspark.sql.DataFrame — typed loosely to avoid import at module load
    partition: str,
    layer: str,
    reason: str,
    run_id: int | None = None,
) -> int:
    """
    Write a Spark DataFrame of invalid rows to the quarantine zone as Parquet.

    Args:
        spark_df: DataFrame containing the invalid rows.
        partition: YYYY-MM label.
        layer: "silver" or "gold".
        reason: Short label for why rows were quarantined.
        run_id: Optional pipeline run ID.

    Returns:
        Number of quarantined rows.
    """
    settings = get_settings()
    quarantine_path = (
        f"s3a://{settings.quarantine_bucket}/dq_rejects/{layer}"
        f"/partition={partition}/{reason}"
    )
    count = spark_df.count()
    if count == 0:
        return 0

    spark_df.write.mode("overwrite").parquet(quarantine_path)

    engine = get_engine()
    with Session(engine) as session:
        log = QuarantineLog(
            run_id=run_id,
            layer=layer,
            source_partition=partition,
            quarantine_path=quarantine_path,
            record_count=count,
            violations=[reason],
            quarantined_at=datetime.utcnow(),
        )
        session.add(log)
        session.commit()

    logger.warning(
        "rows_quarantined",
        partition=partition,
        layer=layer,
        reason=reason,
        count=count,
        path=quarantine_path,
    )
    return count
