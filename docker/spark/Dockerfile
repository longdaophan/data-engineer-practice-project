FROM python:3.11-slim-bookworm

USER root

# ── Java (Spark cần JVM) ──────────────────────────────────────────────────────
RUN apt-get update && apt-get install -y --no-install-recommends \
        openjdk-17-jdk-headless \
        curl \
        procps \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# ── Spark ─────────────────────────────────────────────────────────────────────
ENV SPARK_VERSION=3.5.1
ENV SPARK_HOME=/opt/spark

RUN curl -fsSL https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz \
    | tar -xz -C /opt && \
    ln -s /opt/spark-${SPARK_VERSION}-bin-hadoop3 ${SPARK_HOME}

ENV PATH=$PATH:${SPARK_HOME}/bin:${SPARK_HOME}/sbin
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

# ── Python deps ───────────────────────────────────────────────────────────────
COPY requirements/spark.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# ── Pre-fetch Delta + Hadoop-AWS JARs ─────────────────────────────────────────
RUN spark-submit --packages \
    io.delta:delta-spark_2.12:3.2.0,\
    org.apache.hadoop:hadoop-aws:3.3.4,\
    com.amazonaws:aws-java-sdk-bundle:1.12.262 \
    --master local[1] /dev/null 2>/dev/null || echo "JARs pre-fetched OK"

# ── Project source ────────────────────────────────────────────────────────────
WORKDIR /app
COPY src/ /app/src/
COPY config/ /app/config/

ENV PYTHONPATH=/app
ENV SPARK_MASTER_WEBUI_PORT=8082
ENV SPARK_WORKER_WEBUI_PORT=8083

# Tạo user non-root giống convention của apache/spark
RUN useradd -u 185 -m spark && \
    mkdir -p /opt/spark-${SPARK_VERSION}-bin-hadoop3/work && \
    mkdir -p /opt/spark-${SPARK_VERSION}-bin-hadoop3/logs && \
    chown -R spark:spark /opt/spark-${SPARK_VERSION}-bin-hadoop3 && \
    chown -h spark:spark /opt/spark && \                    
    chown -R spark:spark /app && \
    chmod -R 775 /opt/spark-${SPARK_VERSION}-bin-hadoop3/work && \
    chmod -R 775 /opt/spark-${SPARK_VERSION}-bin-hadoop3/logs

# ép Spark dùng folder này (tránh auto-create root)
ENV SPARK_WORKER_DIR=/opt/spark/work
ENV SPARK_LOG_DIR=/opt/spark/logs

# ─────────────────────────────────────────────
# 7. Switch user
# ─────────────────────────────────────────────
USER spark