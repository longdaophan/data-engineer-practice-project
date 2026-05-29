# ─────────────────────────────────────────────────────────────────────────────
# Streamlit + FastAPI Image — shared by both services (different CMD).
#
# Design decisions:
#   - src/ and config/ are COPIED in at build time — no volume mounts.
#   - Java 17 is present because Streamlit reads Delta tables via PySpark.
#   - The FastAPI service uses this same image with a different `command:`
#     in docker-compose (uvicorn instead of streamlit).
#   - PYTHONPATH=/app so both services resolve `from src.xxx import yyy`.
# ─────────────────────────────────────────────────────────────────────────────
FROM python:3.11-slim-bookworm 

# ── System deps ───────────────────────────────────────────────────────────────
RUN apt-get update && apt-get install -y --no-install-recommends \
        openjdk-17-jdk-headless \
        curl \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

WORKDIR /app

# ── Python deps ───────────────────────────────────────────────────────────────
# Copy requirements first for Docker layer caching:
# if requirements.txt doesn't change, this layer is reused on rebuild.
COPY requirements/streamlit.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# ── Project source — baked in, no runtime volume mount ───────────────────────
COPY src/    /app/src/
COPY config/ /app/config/

# ── Streamlit config ──────────────────────────────────────────────────────────
RUN mkdir -p /root/.streamlit
COPY docker/streamlit/streamlit_config.toml /root/.streamlit/config.toml

# PYTHONPATH lets both streamlit and uvicorn resolve `from src.xxx import yyy`
ENV PYTHONPATH=/app

# ── Default command: Streamlit dashboard ──────────────────────────────────────
# The FastAPI service overrides this with `command: uvicorn ...` in compose.
EXPOSE 8501 8000
CMD ["streamlit", "run", "src/serving/dashboard/app.py", \
     "--server.port=8501", "--server.address=0.0.0.0"]
