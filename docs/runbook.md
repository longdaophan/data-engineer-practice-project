# Runbook — Nexlab NYC Taxi Data Platform

**Author:** Phan Long Dao | **Version:** 1.0 | **Last Updated:** 2026

This runbook covers the 5 most likely failure modes and how to recover from each.

---

## Failure Mode 1 — TLC Upstream File Unavailable (HTTP 404 / 503)

**Symptom:**
- Airflow task `ingest_bronze` fails with `httpx.HTTPStatusError: 404` or `httpx.ConnectError`
- Metadata DB: `pipeline_runs.status = FAILED`, `error_message` contains "404"

**Root cause:**
TLC occasionally delays publishing monthly files by 1–2 weeks, or the CDN returns 503 during high traffic.

**Recovery:**
1. Check the [TLC data page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) manually to confirm the file exists.
2. If file not yet published: the `ShortCircuitOperator` (`check_bronze_exists`) will skip downstream tasks automatically. No action needed — Airflow will retry on the next scheduled run.
3. If file exists but download failed (transient 503): clear the failed task in Airflow UI → `ingest_bronze` → Clear → re-run. The task has `retries=3`.
4. If repeated failures: check network from inside Docker — `docker exec nexlab-airflow-web curl -I https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet`

**Prevention:** `tenacity` retry with exponential backoff (3 attempts, 2–30s delay) is already configured.

---

## Failure Mode 2 — DQ Check Fails on Silver (Schema Drift)

**Symptom:**
- Airflow task `validate_silver` fails with `ValueError: Silver DQ failed`
- `dq_results` table shows `dq_score < 100`, `failed_checks` contains `["not_null(trip_id)"]` or similar
- Quarantine records appear in `quarantine_log`

**Root cause:**
TLC changed the upstream schema (e.g., renamed a column, changed a dtype). This is a real-world scenario — TLC updated schemas in 2022 and 2024.

**Recovery:**
1. Check the quarantine path from `quarantine_log.quarantine_path` — download and inspect with `pyarrow.parquet.read_schema(path)`.
2. Identify the schema change: compare with `REQUIRED_COLUMNS` in `src/ingestion/schema_validator.py`.
3. If the change is additive (new column added): update `REQUIRED_COLUMNS` and re-run.
4. If the change is breaking (column removed or renamed): update both `schema_validator.py` AND `src/processing/transformations/cleansing.py`. Add a migration note in `docs/data_dictionary.md`.
5. Clear the failed tasks in Airflow and re-run from `validate_bronze`.

**Monitoring:** The Streamlit Page 2 (Observability) will show a red DQ score alert when score drops below 90%.

---

## Failure Mode 3 — Spark OOM (Out of Memory) on Large Monthly File

**Symptom:**
- Airflow task `bronze_to_silver` or `silver_to_gold` fails with `java.lang.OutOfMemoryError: GC overhead limit exceeded`
- Docker logs: `spark-worker` container exits with code 137 (OOM killed)

**Root cause:**
Large monthly files (Jan 2023 = ~45MB compressed but ~400MB uncompressed in memory). Default driver/executor memory may be insufficient.

**Recovery (ordered by effort):**
1. **Quick fix:** Increase Docker Desktop memory allocation (Settings → Resources → Memory → 8GB+).
2. **Config fix:** Increase `spark.driver.memory` and `spark.executor.memory` in `src/processing/spark_session.py` (change `2g` to `4g`).
3. **Processing fix:** Add `.filter(F.month("tpep_pickup_datetime") == month)` immediately after reading Bronze (before any shuffle) to reduce in-memory data size.
4. **Partitioning fix:** Reduce `spark.sql.shuffle.partitions` to `4` locally (already set to `8`).
5. **Architecture fix (if recurring):** Split monthly processing into weekly chunks by adding a `week` parameter to `bronze_to_silver.run()`.

---

## Failure Mode 4 — MinIO Disk Full (Docker Volume)

**Symptom:**
- MinIO returns `413 Request Entity Too Large` or `NoSpaceLeftOnDevice`
- Airflow `ingest_bronze` fails on upload
- Docker disk usage: `docker system df` shows volume using >90% of available space

**Root cause:**
Accumulated raw Parquet files in Bronze + Delta transaction logs + quarantine files over multiple backfill runs.

**Recovery:**
```bash
# 1. Check disk usage by bucket
make shell-minio
mc du local/bronze
mc du local/quarantine
mc du local/gold

# 2. Clean quarantine (safe to delete — it's just rejected data)
make clean-quarantine

# 3. Run Delta VACUUM to remove old transaction log files (>7 days)
make vacuum-delta

# 4. If still full: remove old Bronze files for months already processed
docker exec nexlab-minio mc rm --recursive --force local/bronze/yellow_taxi/year=2023/month=01/
# WARNING: only remove after verifying Silver Delta has the data
```

**Prevention:** Add a `disk_usage_bytes` metric to `job_metrics` on each run. Alert in Streamlit when Bronze bucket exceeds 20GB.

---

## Failure Mode 5 — Airflow Scheduler Down (Missed DAG Runs)

**Symptom:**
- Airflow web UI loads but no tasks are running
- `docker ps` shows `nexlab-airflow-scheduler` is not running or restarting
- Missed scheduled runs for past months shown in Airflow UI as "dark" (unscheduled)

**Root cause:**
Scheduler crash (Python error in DAG parsing, Postgres connection timeout, or Docker restart).

**Recovery:**
```bash
# 1. Check scheduler logs
docker logs nexlab-airflow-scheduler --tail 100

# 2. Restart only the scheduler (non-destructive)
docker compose restart airflow-sched

# 3. Verify it's healthy
docker compose ps airflow-sched
# Should show: healthy

# 4. Catch up missed runs
# Since catchup=True in the DAG, Airflow will automatically backfill
# any missed monthly runs on next scheduler cycle.
# OR manually trigger:
make backfill   # backfills 2023 full year

# 5. If DAG parsing error: check syntax
docker exec nexlab-airflow-web airflow dags list-import-errors
```

**Configuration:** The DAG has `catchup=True` and `max_active_runs=1` — missed runs will be processed in chronological order, one at a time, without overloading Spark.

---

## Quick Reference

| Issue | First command to run | Expected outcome |
|---|---|---|
| Pipeline not running | `docker compose ps` | Identify stopped service |
| Bronze file missing | `make shell-minio` → `mc ls local/bronze/` | Confirm upload |
| DQ score low | Query `dq_results` table | See which checks failed |
| Spark OOM | `docker stats` | See memory usage |
| Disk full | `docker system df` | See volume sizes |
| Scheduler stopped | `docker logs nexlab-airflow-scheduler` | See error message |
| Metadata DB issues | `make shell-postgres` | Query tables directly |
