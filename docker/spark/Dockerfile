# ─────────────────────────────────────────────────────────────────────────────
# Spark Image — used for both spark-master and spark-worker.
# The role is controlled at runtime by SPARK_MODE env var (set in compose):
#   SPARK_MODE=master  → runs as Spark Master
#   SPARK_MODE=worker  → runs as Spark Worker
#
# No volume mounts at runtime — src/ is baked in at build time.
# PYTHONPATH=/app ensures `from src.xxx import yyy` works inside any Spark job.
# ─────────────────────────────────────────────────────────────────────────────
FROM bitnami/spark:3.5.1

USER root

# ── System deps ───────────────────────────────────────────────────────────────
RUN apt-get update && apt-get install -y --no-install-recommends \
        curl \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# ── Python deps ───────────────────────────────────────────────────────────────
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# ── Pre-fetch Delta + Hadoop-AWS JARs into the local Maven cache ──────────────
# This avoids a 2-3 min download on every first `spark-submit` / SparkSession.
RUN python - << 'PYEOF'
from pyspark.sql import SparkSession
spark = (
    SparkSession.builder
    .master("local[1]")
    .config(
        "spark.jars.packages",
        "io.delta:delta-spark_2.12:3.2.0,"
        "org.apache.hadoop:hadoop-aws:3.3.4,"
        "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    )
    .getOrCreate()
)
spark.stop()
print("JARs pre-fetched OK")
PYEOF

# ── Copy project source (no volume mount at runtime) ─────────────────────────
WORKDIR /app
COPY src/ /app/src/
COPY config/ /app/config/

# PYTHONPATH lets Airflow tasks and Spark jobs do `from src.xxx import yyy`
ENV PYTHONPATH=/app

# ── Spark tuning for the bitnami image ───────────────────────────────────────
# Web UI ports remapped to 8082 (master) / 8083 (worker) to avoid clashing
# with Airflow's 8080. Adjust in docker-compose env if needed.
ENV SPARK_MASTER_WEBUI_PORT=8082
ENV SPARK_WORKER_WEBUI_PORT=8083

# bitnami entrypoint reads SPARK_MODE and starts master or worker automatically
USER 1001
