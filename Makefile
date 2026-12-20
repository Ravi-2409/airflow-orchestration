# Common tasks. `make help` lists them.
PYTHON   ?= python3
VENV     ?= .venv
PY       := $(VENV)/bin/python
START    ?= 2026-01-01
END      ?= 2026-01-14
COMPOSE  ?= docker compose
DAG      ?= ecom_daily_ingest
export PYTHONPATH := src:plugins
export ECOM_DATA_DIR ?= data

.PHONY: help setup env data run report api test test-dags lint format up down logs \
        backfill trigger clear-failed list-dags clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | \
	  awk 'BEGIN {FS = ":.*?## "}; {printf "  %-14s %s\n", $$1, $$2}'

setup: ## Create .venv and install runtime + dev dependencies (no Airflow)
	$(PYTHON) -m venv $(VENV)
	$(PY) -m pip install --upgrade pip
	$(PY) -m pip install -r requirements-dev.txt

env: ## Create .env from .env.example with your uid (needed for Docker on Linux)
	@test -f .env || (sed "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$$(id -u)/" .env.example > .env \
	  && echo "created .env")

data: ## Generate mock landing files for START..END (default 2026-01-01..14)
	$(PYTHON) scripts/generate_data.py --start $(START) --end $(END)

run: data ## Run the whole pipeline locally without Airflow
	$(PYTHON) scripts/run_local.py --start $(START) --end $(END)

report: ## Print KPIs for one day: make report DAY=2026-01-13
	$(PYTHON) -m ecom_pipeline.cli report --date $(DAY)

api: ## Run the mock FX API on localhost:8000
	$(PYTHON) -m ecom_pipeline.mock_api --port 8000

test: ## Unit + static DAG tests (Airflow-dependent tests auto-skip if not installed)
	$(PYTHON) -m pytest -q

test-dags: ## DAG integrity tests inside the Airflow container
	$(COMPOSE) run --rm --no-deps airflow-scheduler bash -c \
	  "pip install -q pytest && cd /opt/airflow && python -m pytest -q /opt/airflow/tests/dags"

lint: ## Ruff lint + format check
	$(PYTHON) -m ruff check .
	$(PYTHON) -m ruff format --check .

format: ## Auto-format with ruff
	$(PYTHON) -m ruff check --fix .
	$(PYTHON) -m ruff format .

up: env data ## Build and start Airflow (UI: http://localhost:8080)
	$(COMPOSE) up -d --build
	@echo "Airflow UI: http://localhost:8080 (credentials in .env)"

down: ## Stop containers (add -v manually to also drop the metadata DB volume)
	$(COMPOSE) down

logs: ## Tail scheduler logs
	$(COMPOSE) logs -f airflow-scheduler

list-dags: ## List DAGs and import errors as Airflow sees them
	$(COMPOSE) exec airflow-scheduler airflow dags list
	$(COMPOSE) exec airflow-scheduler airflow dags list-import-errors

backfill: ## Backfill DAG for START..END: make backfill START=2026-01-01 END=2026-01-14
	$(COMPOSE) exec airflow-scheduler airflow dags unpause ecom_daily_reporting
	$(COMPOSE) exec airflow-scheduler airflow backfill create --dag-id $(DAG) \
	  --from-date $(START) --to-date $(END)

trigger: ## Trigger one manual run of DAG
	$(COMPOSE) exec airflow-scheduler airflow dags trigger $(DAG)

clear-failed: ## Re-run only failed tasks of DAG in START..END
	$(COMPOSE) exec airflow-scheduler airflow tasks clear --only-failed --yes \
	  --start-date $(START) --end-date $(END) $(DAG)

clean: ## Remove generated data, caches and local warehouse
	rm -rf data/landing data/staging data/reports data/warehouse logs
	find . -type d \( -name __pycache__ -o -name .pytest_cache -o -name .ruff_cache \) \
	  -prune -exec rm -rf {} +
