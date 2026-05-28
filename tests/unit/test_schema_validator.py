"""Unit tests for src/ingestion/schema_validator.py"""
import os
import tempfile
import pytest
import pyarrow as pa
import pyarrow.parquet as pq
from src.ingestion.schema_validator import validate_parquet_schema


def _write_parquet(path: str, schema: pa.Schema, data: dict) -> None:
    table = pa.table(data, schema=schema)
    pq.write_table(table, path)


VALID_SCHEMA = pa.schema([
    pa.field("VendorID", pa.int64()),
    pa.field("tpep_pickup_datetime", pa.timestamp("us")),
    pa.field("tpep_dropoff_datetime", pa.timestamp("us")),
    pa.field("passenger_count", pa.float64()),
    pa.field("trip_distance", pa.float64()),
    pa.field("RatecodeID", pa.float64()),
    pa.field("store_and_fwd_flag", pa.string()),
    pa.field("PULocationID", pa.int64()),
    pa.field("DOLocationID", pa.int64()),
    pa.field("payment_type", pa.int64()),
    pa.field("fare_amount", pa.float64()),
    pa.field("extra", pa.float64()),
    pa.field("mta_tax", pa.float64()),
    pa.field("tip_amount", pa.float64()),
    pa.field("tolls_amount", pa.float64()),
    pa.field("improvement_surcharge", pa.float64()),
    pa.field("total_amount", pa.float64()),
    pa.field("congestion_surcharge", pa.float64()),
])


def _valid_data() -> dict:
    import datetime
    return {
        "VendorID": [1],
        "tpep_pickup_datetime": [datetime.datetime(2023, 1, 15, 8, 0)],
        "tpep_dropoff_datetime": [datetime.datetime(2023, 1, 15, 8, 15)],
        "passenger_count": [2.0],
        "trip_distance": [3.5],
        "RatecodeID": [1.0],
        "store_and_fwd_flag": ["N"],
        "PULocationID": [161],
        "DOLocationID": [237],
        "payment_type": [1],
        "fare_amount": [15.0],
        "extra": [0.5],
        "mta_tax": [0.5],
        "tip_amount": [3.0],
        "tolls_amount": [0.0],
        "improvement_surcharge": [0.3],
        "total_amount": [20.5],
        "congestion_surcharge": [2.5],
    }


def test_valid_schema_passes():
    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as f:
        path = f.name
    try:
        _write_parquet(path, VALID_SCHEMA, _valid_data())
        result = validate_parquet_schema(path)
        assert result.is_valid
        assert len(result.violations) == 0
    finally:
        os.unlink(path)


def test_missing_column_fails():
    """A file missing 'fare_amount' should fail validation."""
    reduced_schema = pa.schema([f for f in VALID_SCHEMA if f.name != "fare_amount"])
    reduced_data = {k: v for k, v in _valid_data().items() if k != "fare_amount"}
    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as f:
        path = f.name
    try:
        _write_parquet(path, reduced_schema, reduced_data)
        result = validate_parquet_schema(path)
        assert not result.is_valid
        assert any("fare_amount" in v for v in result.violations)
    finally:
        os.unlink(path)


def test_row_count_is_reported():
    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as f:
        path = f.name
    try:
        _write_parquet(path, VALID_SCHEMA, _valid_data())
        result = validate_parquet_schema(path)
        assert result.row_count == 1
    finally:
        os.unlink(path)
