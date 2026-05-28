"""
Data Firewall — Tier 1 (file-level schema validation).

Validates a local Parquet file against the expected TLC schema BEFORE
it is uploaded to Bronze. This catches upstream schema changes early.

Returns (is_valid: bool, violations: list[str]).
"""
import pyarrow.parquet as pq
import pyarrow.types as patypes
from dataclasses import dataclass, field
from src.utils.logger import get_logger

logger = get_logger(__name__)

# ── Canonical TLC Yellow Taxi schema ─────────────────────────────────────────
# dtype categories: "int" matches int8/16/32/64, "float" matches float32/64/double
REQUIRED_COLUMNS: dict[str, str] = {
    "VendorID": "int",
    "tpep_pickup_datetime": "timestamp",
    "tpep_dropoff_datetime": "timestamp",
    "passenger_count": "float",       # nullable in source
    "trip_distance": "float",
    "RatecodeID": "float",
    "store_and_fwd_flag": "object",
    "PULocationID": "int",
    "DOLocationID": "int",
    "payment_type": "int",
    "fare_amount": "float",
    "extra": "float",
    "mta_tax": "float",
    "tip_amount": "float",
    "tolls_amount": "float",
    "improvement_surcharge": "float",
    "total_amount": "float",
    "congestion_surcharge": "float",
}


@dataclass
class ValidationResult:
    is_valid: bool
    violations: list[str] = field(default_factory=list)
    row_count: int = 0
    columns_found: list[str] = field(default_factory=list)


def _dtype_matches(actual_type, expected_category):
    if expected_category == "int":
        return patypes.is_integer(actual_type)

    if expected_category == "float":
        return patypes.is_floating(actual_type)

    if expected_category == "timestamp":
        return patypes.is_timestamp(actual_type)

    if expected_category == "object":
        return (
            patypes.is_string(actual_type)
            or patypes.is_large_string(actual_type)
        )

    return False

def validate_parquet_schema(local_path: str) -> ValidationResult:
    """
    Read schema + first `sample_rows` of a Parquet file and check against REQUIRED_COLUMNS.

    Args:
        local_path: Path to the local Parquet file.

    Returns:
        ValidationResult with is_valid flag and list of human-readable violations.
    """
    try:
        pf = pq.ParquetFile(local_path)
        schema = pf.schema_arrow
    except Exception as e:
        return ValidationResult(is_valid=False, violations=[f"Cannot open Parquet file: {e}"])

    actual_columns = {field.name: field.type for field in schema}
    violations = []

    # ── Check 1: Required columns present ────────────────────────────────────
    for col in REQUIRED_COLUMNS:
        if col not in actual_columns:
            violations.append(f"MISSING_COLUMN: '{col}' not found in file")

    # ── Check 2: Dtype compatibility ──────────────────────────────────────────
    for col, expected_cat in REQUIRED_COLUMNS.items():
        if col in actual_columns:
            actual_dtype = actual_columns[col]
            if not _dtype_matches(actual_dtype, expected_cat):
                violations.append(
                    f"DTYPE_MISMATCH: '{col}' expected category '{expected_cat}', "
                    f"got '{actual_dtype}'"
                )

    # ── Check 3: Row count > 0 ────────────────────────────────────────────────
    try:
        row_count = pf.metadata.num_rows
        if row_count == 0:
            violations.append("EMPTY_FILE: file contains 0 rows")
    except Exception:
        row_count = 0
        violations.append(f"ROW_COUNT_READ_FAILED: {e}")

    is_valid = len(violations) == 0
    result = ValidationResult(
        is_valid=is_valid,
        violations=violations,
        row_count=row_count,
        columns_found=list(actual_columns.keys()),
    )

    if is_valid:
        logger.info("schema_valid", path=local_path, row_count=row_count)
    else:
        logger.warning(
            "schema_invalid",
            path=local_path,
            violation_count=len(violations),
            violations=violations,
        )
    return result
