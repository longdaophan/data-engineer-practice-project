# Design Document — Nexlab NYC Taxi Data Platform

**Author:** Phan Long Dao | **Date:** 2026 | **Version:** 1.0

---

## 1. Problem Statement & Dataset Choice

**Goal:** Build a compact but production-grade end-to-end data platform that ingests, transforms, validates, and serves NYC Yellow Taxi trip data to answer business questions and power an AI Q&A interface.

**Why NYC TLC Yellow Taxi (2023–2025)?**
- **Size:** Each monthly file is ~45MB compressed (~400MB uncompressed), 8–10M rows. Three years = ~36 files, ~1.6B rows total. Large enough to require distributed processing; small enough to run on a laptop.
- **Time dimension:** All analysis is naturally time-series (daily/monthly trip volumes, trend analysis).
- **Joinable reference data:** The `taxi_zone_lookup.csv` (264 rows) enables a meaningful multi-entity join that demonstrates dimension modelling.
- **Real-world complexity:** The dataset has real data quality issues — null passenger counts, zero-distance trips, meter malfunctions — making it an honest DQ testing ground.

---

## 2. Architecture Overview

The platform follows the **Medallion Architecture** with three data zones:

```
TLC CDN → [Ingestion + Data Firewall] → Bronze (raw Parquet on MinIO)
                                          ↓ Spark Job 1: Cleansing
                                        Silver (Delta Lake, partitioned by pickup_date)
                                          ↓ Spark Job 2: Enrichment Join
                                          ↓ Spark Job 3: Aggregation
                                        Gold (Star Schema + Mart, Delta Lake)
                                          ↓
                          ┌─────────────────────────────────┐
                          │  Streamlit Dashboard (port 8501) │
                          │  FastAPI RAG API (port 8000)     │
                          └─────────────────────────────────┘
```

**Orchestration:** Apache Airflow (monthly DAG, `catchup=True`).
**Observability:** Every job writes structured JSON logs + metrics to `metadata_db` (PostgreSQL).
**Data Quality:** Great Expectations at Silver and Gold boundaries. Failing rows quarantined to `s3://quarantine/`.

See `docs/architecture_diagram.png` for the full Mermaid diagram.

---

## 3. Key Engineering Decisions & Trade-offs

### 3.1 Delta Lake over Plain Parquet
**Decision:** All Silver and Gold zones use Delta Lake (`.format("delta")`).

**Why:** Delta provides ACID transactions, preventing partial writes from a Spark job crash. The `MERGE INTO` operation enables idempotent upserts — re-running the same monthly partition produces zero duplicate rows. Delta's transaction log also enables time travel for debugging.

**Trade-off:** Adds `_delta_log/` overhead (~1% extra storage) and requires the Delta JAR. Plain Parquet would be simpler but would require custom deduplication logic and has no schema enforcement at the format level.

### 3.2 MinIO over Real S3 or Local Files
**Decision:** Use MinIO (S3-compatible) for object storage.

**Why:** Zero-change migration to AWS S3 — just update `AWS_ENDPOINT_URL` in `.env`. Local files would require rewriting all path handling from `s3a://` to `file://`. Real S3 costs money and requires internet during development.

**Trade-off:** One additional Docker service. The MinIO container uses ~200MB RAM at rest.

### 3.3 Partition Key — `pickup_date`
**Decision:** Both Silver and Gold are partitioned by `pickup_date` (DATE string `YYYY-MM-DD`).

**Why:** All 3 business questions filter by date range (`WHERE pickup_date BETWEEN ...`). Partition pruning means a query for one month scans only ~30 partition directories instead of all files. Alternative: `year`/`month` as separate columns would give fewer, larger partitions — acceptable but produces less granular pruning for weekly queries.

### 3.4 Surrogate Key via SHA-256 Hash
**Decision:** `trip_id = SHA2(concat(VendorID, pickup_datetime, PULocationID), 256)`.

**Why:** The TLC dataset has no natural primary key. A hash of these three fields is deterministic (same input = same key across pipeline re-runs), enabling `MERGE INTO` idempotency. Random UUIDs would break idempotency because a re-run would generate different IDs for the same trips.

**Trade-off:** SHA-256 is computationally heavier than MD5. At 10M rows/month, the overhead is ~2 seconds on a single node — acceptable.

### 3.5 `local[*]` Spark over DuckDB
**Decision:** PySpark with `master("local[*]")`.

**Why:** Satisfies the "distributed engine" requirement. The same PySpark code runs on a real YARN/Kubernetes cluster without changes. DuckDB would be faster locally but doesn't demonstrate distributed competency.

**Trade-off:** Spark startup costs ~15s per job. Mitigated by keeping all transformations within one SparkSession per DAG task rather than creating a new session for each operation.

---

## 4. Data Model

### Star Schema (Gold Zone)

**Fact table:** `fact_trips` — grain: one completed taxi trip.
**Dimensions:** `dim_date` (calendar), `dim_zone` (264 NYC taxi zones), `dim_payment_type` (6 types).
**Pre-aggregated mart:** `mart_daily_zone_summary` — grain: (date, borough) — powers 90% of dashboard queries without hitting the 1.6B-row fact table.

**Surrogate key design:** All dimension keys use natural keys where stable (`zone_key = LocationID`, `payment_key = payment_type`, `date_key = YYYYMMDD`). Only `fact_trips.trip_id` requires a synthetic hash key (no natural PK exists in TLC data).

**Data quality SLAs:**
- `fact_trips.trip_id` — non-null, unique: 100% enforced (pipeline blocks on failure)
- `fact_trips.fare_amount` — in range [2.50, 500.00]: non-critical (quarantine, continue)
- Monthly row count — ≥100,000: enforced (pipeline blocks if month is empty)

---

## 5. What I Would Do Differently With More Time

1. **Incremental Silver writes:** Currently, `bronze_to_silver` reads the entire monthly file. With more time, I'd implement daily micro-batch ingestion within a month using file-level watermarks, reducing latency from monthly to daily.

2. **dbt for Gold transformations:** `silver_to_gold.py` is a 200-line Spark script. dbt would make each transformation a testable, documented SQL model with lineage tracking out of the box. The trade-off is adding another tool to the stack.

3. **Real GX checkpoints:** The current `gx_runner.py` implements GX expectations as custom Python functions. Using GX's native Spark integration with proper checkpoints would produce HTML documentation automatically.

4. **Separate test MinIO with moto:** Integration tests currently require a running Docker stack. Using `moto` to mock S3 calls would enable integration tests in CI without Docker.

5. **Streaming ingestion:** The TLC dataset is batch by nature, but the architecture could extend to Kafka + Spark Streaming for real-time fare tracking — the same Star Schema and Gold mart would work unchanged since the mart is rebuilt by aggregation.
