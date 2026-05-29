# ─────────────────────────────────────────────────────────────────────────────
# Nexlab Data Platform — Makefile
# Author: Phan Long Dao
# ─────────────────────────────────────────────────────────────────────────────
.PHONY: help up down logs lint format test test-unit test-int test-rag \
        bootstrap demo-data clean clean-quarantine index-rag fernet-key

COMPOSE = docker compose
SRC     = src dags tests

help:  ## Show this help message
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

# ── Stack ─────────────────────────────────────────────────────────────────────
up:  ## Start the full stack (MinIO, Postgres, Airflow, Streamlit, FastAPI)
	$(COMPOSE) up -d
	@echo ""
	@echo "✅ Services starting..."
	@echo "   MinIO Console : http://localhost:9001  (admin / see .env)"
	@echo "   Airflow       : http://localhost:8080  (admin / admin)"
	@echo "   Dashboard     : http://localhost:8501"

down:  ## Stop all services
	$(COMPOSE) down

logs:  ## Tail logs from all services
	$(COMPOSE) logs -f

ps:  ## Show running service status
	$(COMPOSE) ps

rebuild:  ## Rebuild all custom images (use after Dockerfile changes)
	$(COMPOSE) build --no-cache

# ── Code Quality ──────────────────────────────────────────────────────────────
lint:  ## Run Ruff linter + Black format check (CI mode — no fix)
	ruff check $(SRC)
	black --check $(SRC)

format:  ## Auto-fix lint issues and format code
	ruff check --fix $(SRC)
	black $(SRC)

# ── Tests ─────────────────────────────────────────────────────────────────────
test-unit:  ## Run unit tests only (no Docker required)
	pytest tests/unit/ -v -m "not integration and not rag"

test-int:  ## Run integration tests (uses local tmp_path — no Docker required)
	pytest tests/integration/ -v -m integration

test:  ## Run all non-integration tests (unit + schema)
	pytest tests/unit/ -v

# ── Bootstrap ─────────────────────────────────────────────────────────────────
bootstrap:  ## Create MinIO buckets + init metadata DB tables + seed data dictionary
	$(COMPOSE) run --rm streamlit python scripts/bootstrap_minio.py
	$(COMPOSE) run --rm streamlit python scripts/seed_data_dictionary.py

# ── Pipeline ──────────────────────────────────────────────────────────────────
demo-data:  ## Download Jan 2023 and run pipeline (quick demo — ~10 min)
	@echo "📥 Downloading yellow_tripdata_2023-01.parquet..."
	$(COMPOSE) run --rm streamlit python scripts/download_sample.py --year 2023 --month 1
	@echo "⚙️  Triggering Airflow DAG for 2023-01..."
	$(COMPOSE) exec airflow-web airflow dags trigger nyc_taxi_pipeline \
		--exec-date 2023-01-01T00:00:00+00:00 || true
	@echo "✅ Pipeline triggered — monitor at http://localhost:8080"

backfill:  ## Backfill 2023 full year (run after demo-data works)
	$(COMPOSE) exec airflow-web airflow dags backfill nyc_taxi_pipeline \
		-s 2023-01-01 -e 2023-12-31

# ── Utilities ─────────────────────────────────────────────────────────────────
fernet-key:  ## Generate a new Airflow Fernet key (paste into .env)
	python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

shell-postgres:  ## Open a psql shell to the metadata database
	$(COMPOSE) exec postgres psql -U $${POSTGRES_USER} -d $${POSTGRES_DB}

shell-minio:  ## Open MinIO mc shell
	$(COMPOSE) exec minio-init mc alias set local http://minio:9000 $${MINIO_ROOT_USER} $${MINIO_ROOT_PASSWORD}
	$(COMPOSE) exec minio-init mc ls local/

# ── Cleanup ───────────────────────────────────────────────────────────────────
clean:  ## ⚠️  Remove ALL Docker volumes (complete data reset)
	@echo "⚠️  This deletes ALL data including MinIO and Postgres volumes!"
	@read -p "Type 'yes' to confirm: " confirm && [ "$$confirm" = "yes" ] || exit 1
	$(COMPOSE) down -v
	@echo "✅ All volumes removed"

clean-quarantine:  ## Delete only quarantine zone files (free up disk)
	$(COMPOSE) exec minio-init mc rm --recursive --force local/quarantine/
	@echo "✅ Quarantine zone cleared"

