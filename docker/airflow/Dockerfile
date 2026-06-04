# ─────────────────────────────────────────────────────────────────────────────
# Airflow Image — Webserver + Scheduler (same image, different command).
#
# Design decisions:
#   - dags/, src/, config/ are COPIED in at build time — no volume mounts.
#     To update DAGs: rebuild the image (`make rebuild`).
#     In CI/CD this is always a clean build anyway.
#   - Java 17 is required because Airflow tasks call PySpark directly
#     (LocalExecutor runs tasks in-process, so the JVM must be present).
#   - PYTHONPATH=/opt/airflow so tasks can do `from src.xxx import yyy`.
# ─────────────────────────────────────────────────────────────────────────────
FROM apache/airflow:2.9.1-python3.11

USER root

# ── Java (required for PySpark inside Airflow tasks) ─────────────────────────
RUN apt-get update && apt-get install -y --no-install-recommends \
        openjdk-17-jdk-headless \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# ── Python deps (installed as airflow user to respect Airflow constraints) ────
USER airflow

COPY requirements/airflow.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# ── Project source — baked in, no runtime volume mount ───────────────────────
# All three directories are copied with airflow ownership so the scheduler
# can read DAG files without permission errors.
COPY --chown=airflow:root dags/    /opt/airflow/dags/
COPY --chown=airflow:root src/     /opt/airflow/src/
COPY --chown=airflow:root config/  /opt/airflow/config/
COPY --chown=airflow:root scripts/  /opt/airflow/scripts/

# PYTHONPATH lets DAG task callables resolve `from src.xxx import yyy`
ENV PYTHONPATH=/opt/airflow

WORKDIR /opt/airflow
