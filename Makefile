.PHONY: help install build up up-mlops up-prod down logs \
        download-all download-remainders download-month \
        ingest ingest-all sessionize dbt-deps dbt-build dbt-test dbt-docs \
        train-ml eval-oot maintain register-bronze lint format sql-lint test quality \
        tf-init tf-fmt tf-validate tf-plan pipeline

MONTH ?= 2019-Dec
YYYY_MM ?= 2019-10

help:
	@echo "E-Commerce Telemetry Lakehouse - Commands"
	@echo "========================================="
	@echo "  make install       Install dependencies via uv"
	@echo "  make up            Start full local Lakehouse stack (MinIO, Iceberg REST, Trino, Spark, Dagster)"
	@echo "  make up-mlops      Start local stack + optional MLflow server"
	@echo "  make up-prod       Start production container compose stack"
	@echo "  make ingest        Ingest a single month into Iceberg Bronze (MONTH=2019-Dec)"
	@echo "  make sessionize    Run Silver 30-min Window Sessionizer (YYYY_MM=2019-10)"
	@echo "  make dbt-build     Run dbt deps + build + tests on Trino"
	@echo "  make train-ml      Train Spark MLlib GBTClassifier on Gold features"
	@echo "  make eval-oot      Evaluate OOT, detect drift, write Iceberg predictions"
	@echo "  make maintain      Run Iceberg compaction, expire_snapshots, orphan cleanup"
	@echo "  make quality       Run ruff, sqlfluff, pytest, and dbt parse"

install:
	uv sync --dev

# --- Container Infrastructure ------------------------------------------------
build:
	docker compose build

up:
	docker compose up -d --build

up-mlops:
	docker compose --profile mlops up -d --build

up-prod:
	docker compose -f docker-compose.prod.yml up -d --build

down:
	docker compose down

logs:
	docker compose logs -f

# --- Fast Multi-Threaded Dataset Downloader ----------------------------------
download-all:
	uv run python scripts/fast_download.py --all --output-dir ./data/scratch

download-remainders:
	uv run python scripts/fast_download.py --all-remainders --output-dir ./data/scratch

download-month:
	uv run python scripts/fast_download.py --url https://data.rees46.com/datasets/marketplace/$(MONTH).csv.gz --output-dir ./data/scratch

# --- Medallion Pipeline Stages -----------------------------------------------
ingest:
	uv run python -m src.ingestion.ingest_batch \
		--source data/scratch/$(MONTH).csv.gz \
		--enable-dlq

ingest-all:
	for m in 2019-Oct 2019-Nov 2019-Dec 2020-Jan 2020-Feb 2020-Mar 2020-Apr; do \
		$(MAKE) ingest MONTH=$$m; \
	done

sessionize:
	uv run python -m src.processing.sessionizer --month $(YYYY_MM)

sessionize-all:
	uv run python -m src.processing.sessionizer

dbt-deps:
	uv run dbt deps --project-dir dbt_ecommerce --profiles-dir dbt_ecommerce

dbt-build:
	uv run dbt build --project-dir dbt_ecommerce --profiles-dir dbt_ecommerce

dbt-test:
	uv run dbt test --project-dir dbt_ecommerce --profiles-dir dbt_ecommerce

dbt-docs:
	uv run dbt docs generate --project-dir dbt_ecommerce --profiles-dir dbt_ecommerce && \
	uv run dbt docs serve --project-dir dbt_ecommerce --profiles-dir dbt_ecommerce --port 8085

# --- Distributed ML & Table Maintenance --------------------------------------
train-ml:
	uv run python -m src.ml.train

eval-oot:
	uv run python -m src.ml.evaluate_oot

maintain:
	uv run python -m src.maintenance.iceberg_maintenance

register-bronze:
	uv run python -m src.maintenance.register_existing_table \
		--table-name lakehouse.bronze_events \
		--table-location $${MINIO_WAREHOUSE_PATH:-s3a://ecommerce-lakehouse/iceberg}/bronze_events

# --- Code Quality & Testing --------------------------------------------------
lint:
	uv run ruff check src/ scripts/ tests/ orchestration/

format:
	uv run ruff format src/ scripts/ tests/ orchestration/

sql-lint:
	uv run sqlfluff lint dbt_ecommerce/models/ dbt_ecommerce/tests/

test:
	uv run pytest tests/ -v --cov=src

quality:
	uv run ruff check src/ scripts/ tests/ orchestration/
	uv run ruff format --check src/ scripts/ tests/ orchestration/
	uv run sqlfluff lint dbt_ecommerce/models/ dbt_ecommerce/tests/
	uv run pytest tests/ -v --cov=src

pipeline: download-all ingest-all sessionize-all dbt-deps dbt-build train-ml eval-oot maintain

# --- Terraform IaC (Dokploy) -------------------------------------------------
tf-init:
	terraform -chdir=terraform init

tf-fmt:
	terraform -chdir=terraform fmt -recursive

tf-validate:
	terraform -chdir=terraform fmt -check -recursive && \
	terraform -chdir=terraform init -backend=false && \
	terraform -chdir=terraform validate

tf-plan:
	terraform -chdir=terraform plan
