# =============================================================================
# ERP & Supply Chain Lakehouse - developer shortcuts
# Works on Linux/macOS/WSL/Git Bash (GNU make). On native Windows without make,
# run the commands shown in each target directly.
# =============================================================================
PYTHON         ?= python
COMPOSE_FILE   := docker/docker-compose.yml
ENV_FILE       := .env
COMPOSE        := docker compose -f $(COMPOSE_FILE) --env-file $(ENV_FILE)
REF_DATE       ?= 2025-01-01

.DEFAULT_GOAL := help
.PHONY: help env install inspect inspect-strict replay replay-chaos extract upload \
        bronze silver gold medallion deploy-job \
        lint format test build up down reset restart ps logs psql erp-tables clean

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

# ---------------------------------------------------------------- setup
env: ## Create .env from template (no overwrite)
	@test -f $(ENV_FILE) || cp .env.example $(ENV_FILE)
	@echo ".env ready"

install: ## Install project + dev deps into the active venv
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -e ".[dev]"

# ---------------------------------------------------------------- data inspection (Phase 1)
inspect: ## Profile raw Kaggle CSVs -> docs/data_inspection/
	$(PYTHON) src/replay/inspect_kaggle_schema.py --quiet

inspect-strict: ## Same as inspect, but exit 2 on structural issues
	$(PYTHON) src/replay/inspect_kaggle_schema.py --quiet --strict

# ---------------------------------------------------------------- replay & landing (Phase 2)
replay: ## Replay one day into Postgres ERP + WMS drop (REF_DATE=YYYY-MM-DD)
	$(PYTHON) -m src.replay.load_daily_erp --ref-date $(REF_DATE)

replay-chaos: ## Same as replay, with controlled anomalies (dedup, DQ, SCD2)
	$(PYTHON) -m src.replay.load_daily_erp --ref-date $(REF_DATE) --inject-anomalies

extract: ## Extract ERP watermarks + WMS drops to Landing Parquet
	$(PYTHON) -m src.ingestion.extract_to_landing --ref-date $(REF_DATE)

upload: ## Upload Landing Parquet for REF_DATE to Databricks UC Volume
	$(PYTHON) -m src.ingestion.upload_to_databricks --ref-date $(REF_DATE)

# ---------------------------------------------------------------- medallion jobs (Phase 3 - inside Airflow container)
bronze: ## Run Bronze ingestion for REF_DATE inside airflow-scheduler
	$(COMPOSE) exec -T airflow-scheduler python -m src.jobs.bronze_ingestion --ref-date $(REF_DATE)

silver: ## Run Silver transform (DQ + Quarantine + SCD2) for REF_DATE
	$(COMPOSE) exec -T airflow-scheduler python -m src.jobs.silver_transform --ref-date $(REF_DATE)

gold: ## Build Gold Star Schema + Business Marts
	$(COMPOSE) exec -T airflow-scheduler python -m src.jobs.gold_modeling --ref-date $(REF_DATE)

medallion: bronze silver gold ## Run Bronze -> Silver -> Gold for REF_DATE

# ---------------------------------------------------------------- databricks (Phase 5)
deploy-job: ## Create/update the Serverless Job in Databricks from job_definition.json
	$(PYTHON) -m src.databricks.deploy_job

# ---------------------------------------------------------------- quality
lint: ## Ruff lint + format check
	ruff check src tests airflow
	ruff format --check src tests airflow

format: ## Auto-fix lint and format
	ruff check --fix src tests airflow
	ruff format src tests airflow

test: ## Run pytest suite
	$(PYTHON) -m pytest

# ---------------------------------------------------------------- docker stack
build: env ## Build the custom Airflow image
	$(COMPOSE) build

up: env ## Start Postgres ERP + Airflow (webserver on :8080)
	$(COMPOSE) up -d
	@echo "Airflow UI: http://localhost:8080  |  ERP Postgres: localhost:5433"

down: ## Stop the stack (keeps volumes)
	$(COMPOSE) down

reset: ## Stop the stack AND drop volumes (re-runs init_erp_schema.sql)
	$(COMPOSE) down -v

restart: down up ## Restart the stack

ps: ## Show container status
	$(COMPOSE) ps

logs: ## Tail logs of all services
	$(COMPOSE) logs -f --tail=100

psql: ## Open psql on the ERP database
	$(COMPOSE) exec erp-postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'

erp-tables: ## List ERP tables and row counts
	$(COMPOSE) exec erp-postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -c "\dt+ erp.*"'

# ---------------------------------------------------------------- housekeeping
clean: ## Remove caches and local Spark artefacts
	$(PYTHON) -c "import pathlib, shutil; [shutil.rmtree(p, ignore_errors=True) for pat in ('**/__pycache__', '.pytest_cache', '.ruff_cache', 'spark-warehouse', 'metastore_db') for p in pathlib.Path('.').glob(pat)]"
