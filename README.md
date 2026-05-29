# Nexlab Data Platform — NYC TLC Yellow Taxi

**Candidate:** Phan Long Dao | **Track:** A (Streamlit Dashboard) + B (RAG API)

End-to-end data platform processing NYC Yellow Taxi trip records (2023–2025).
Answers 3 business questions and provides a natural language Q&A interface.

---

## Quickstart (5 steps)

### Prerequisites
- Docker Desktop ≥ 4.25 (8GB RAM allocated)
- Python 3.11 (for local linting/testing)
- Git

### Step 1 — Clone & Configure
```bash
git clone https://github.com/longdaophan/nexlab-data-platform.git
cd nexlab-data-platform
cp .env.example .env
# Edit .env: add your ANTHROPIC_API_KEY and generate AIRFLOW_FERNET_KEY
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
# → paste output as AIRFLOW_FERNET_KEY in .env
```

### Step 2 — Start the Stack
```bash
make up
# Wait ~2 minutes for all services to start
```

| Service | URL | Credentials |
|---------|-----|-------------|
| MinIO Console | http://localhost:9001 | see `.env` |
| Airflow UI | http://localhost:8080 | admin / admin |
| Streamlit Dashboard | http://localhost:8501 | — |

### Step 3 — Bootstrap (create buckets + seed metadata)
```bash
make bootstrap
```

### Step 4 — Load Demo Data
```bash
make demo-data   # Downloads Jan 2023 (~45MB) + triggers pipeline
# Pipeline takes ~10 minutes — monitor at http://localhost:8080
```

### Step 5 — Explore
- **Dashboard:** http://localhost:8501 → Business Insights, Observability, Metadata Catalog
- **RAG API:** `curl -X POST http://localhost:8000/ask -H "Content-Type: application/json" -d '{"question": "Which borough had the most trips?"}'`

---

## Architecture

```
TLC CDN → Ingestion (Data Firewall) → Bronze (MinIO/Parquet)
                                        ↓ Spark Cleansing
                                      Silver (Delta Lake)
                                        ↓ Spark Enrichment + Aggregation
                                      Gold (Star Schema + Mart, Delta Lake)
                                        ↓
                              Streamlit Dashboard  +  FastAPI RAG API
```

Orchestration: **Airflow** | DQ: **Great Expectations** | Observability: **Structured logging + metadata DB**

See [docs/design_doc.md](docs/design_doc.md) for full design rationale.

---

## Development

```bash
make lint         # Ruff + Black (must pass CI)
make format       # Auto-fix lint + format
make test-unit    # Unit tests (no Docker required)
make test-rag     # RAG eval tests (requires ANTHROPIC_API_KEY + running API)
```

### Backfill Full Dataset (2023–2025)
```bash
make backfill     # Triggers Airflow backfill for all of 2023
# Expect ~45 minutes total
```

---

## Repository Structure

```
src/ingestion/      # HTTP download, schema validation (Data Firewall), quarantine
src/processing/     # Spark jobs: Bronze→Silver, Silver→Gold, transformations
src/quality/        # GX expectation suites, DQ runner
src/metadata/       # SQLAlchemy models, job tracker, data dictionary seeding
src/serving/        # Streamlit dashboard + FastAPI RAG API
dags/               # Airflow DAG
tests/              # Unit, integration, RAG eval tests
docker/             # Dockerfiles for each service
docs/               # Design doc, data dictionary, runbook
scripts/            # Bootstrap, seed, download, vacuum utilities
```

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Object Storage | MinIO (S3-compatible) |
| Table Format | Delta Lake |
| Processing | Apache Spark 3.5 (PySpark) |
| Orchestration | Apache Airflow 2.9 |
| Data Quality | Great Expectations 0.18 |
| Metadata DB | PostgreSQL 15 |
| Dashboard | Streamlit + Plotly |
| RAG API | FastAPI + LangChain + ChromaDB |
| LLM | Anthropic Claude |
| CI | GitHub Actions |
| Linting | Ruff + Black |

---

*Nexlab Data Engineer Internship Entrance Project 2026*
