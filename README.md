# End-to-End E-Commerce Telemetry Lakehouse & Distributed ML Engine

Production-grade E-Commerce Telemetry Lakehouse & Conversion Prediction Engine using **PySpark 3.5.1**, **Apache Iceberg (REST Catalog)**, **MinIO (S3A)**, **Trino**, **dbt-trino**, **Dagster**, and **Spark MLlib**, engineered against the **AWS Well-Architected Framework (6 Pillars)** for containerized production deployment.

---

## 1. Architecture Overview

The platform processes 410M+ clickstream telemetry events (REES46, Oct 2019 – Apr 2020) through an ACID Medallion Lakehouse with idempotent writes, Dead Letter Queue quarantine, incremental Gold feature engineering, Out-of-Time (OOT) conversion scoring, and automated Iceberg compaction.

```mermaid
flowchart TD
    subgraph Acquire["0. Fast Parallel Acquisition"]
        CDN["REES46 Clickstream (.csv.gz)\n410M+ Events | 7 Months"]
        DL["scripts/fast_download.py\n16 Parallel HTTP Range Streams"]
        CDN --> DL
    end

    subgraph Control["Control Plane & Governance"]
        CAT["Iceberg REST Catalog\n(PostgreSQL Backend)"]
        DAG["Dagster Orchestrator\n(Monthly Partitioned Assets)"]
    end

    subgraph Storage["MinIO S3A Storage (Least-Privilege Keys + DLQ TTL)"]
        BRONZE[("Iceberg Bronze\nlakehouse.bronze_events\nZSTD | days(event_timestamp)")]
        DLQ[("Quarantine DLQ\ns3a://.../dlq/ (30d TTL)")]
        SILVER[("Iceberg Silver\nlakehouse.silver_events\n30-min Window Sessions")]
        GOLD[("Iceberg Gold\nfct_events & mart_ml_features")]
        PRED[("Iceberg ML Outputs\ngold_session_predictions\ngold_ml_metrics")]
        MODELS[("MinIO Model Store\ns3a://.../models/")]
    end

    subgraph Compute["Distributed Compute & Serving"]
        SPARK["PySpark 3.5.1\nIngest | Sessionizer | MLlib | Maintenance"]
        TRINO["Trino + dbt-trino\nSilver -> Gold SQL & Sub-second Serving"]
    end

    DL --> SPARK
    SPARK -->|overwritePartitions| BRONZE
    SPARK -->|Malformed Rows| DLQ
    BRONZE --> SPARK --> SILVER
    SILVER --> TRINO -->|dbt build| GOLD
    GOLD --> SPARK -->|GBT Train| MODELS
    MODELS --> SPARK -->|OOT Eval & Drift| PRED
    CAT -.->|ACID Metadata| SPARK
    CAT -.->|ACID Metadata| TRINO
    DAG -.->|Schedules & Backfills| SPARK
    DAG -.->|Schedules & Backfills| TRINO
```

---

## 2. AWS Well-Architected Framework Alignment & 1-to-1 AWS Mapping

| AWS WAF Pillar | Implemented Practice (Containerized Open-Source Stack) | 1-to-1 AWS Cloud Equivalent |
| :--- | :--- | :--- |
| **Operational Excellence** | GitOps Docker Compose (`docker-compose.prod.yml`), Dagster Asset Graph, GitHub Actions CI (`ruff`, `sqlfluff`, `pytest`, `dbt parse`), 12-Factor YAML+Env config, JSON structured logging. | AWS CodePipeline / GitHub Actions + MWAA / Step Functions + CloudWatch Logs |
| **Security** | Zero hardcoded credentials, least-privilege MinIO service policy (`lakehouse-rw`), HTTP BasicAuth + WebSocket proxy guarding Dagster UI, internal-only database/catalog/storage/query network (`lakehouse-internal`). | AWS IAM + S3 Bucket Policies + Secrets Manager + Private VPC Subnets |
| **Reliability** | Iceberg REST Catalog (atomic ACID commits shared by Spark & Trino), idempotent `overwritePartitions`, single-pass DLQ quarantine with error reasons, isolated PostgreSQL logical DBs (`iceberg_catalog`, `dagster_meta` via `dagster-postgres`, `mlflow_meta`), container healthchecks. | AWS Glue Data Catalog / S3 Tables + Iceberg Time Travel + RDS Multi-DB |
| **Performance Efficiency** | Pre-baked Iceberg 1.6.1 & S3A JARs in both Spark 3.5.1 worker and driver images, `sortWithinPartitions`, ZSTD Parquet, monthly-partitioned SARGable Trino dbt models, partition-scoped `rewrite_data_files` compaction. | Amazon EMR / Glue Spark + Amazon Athena / EMR Trino |
| **Cost Optimization** | Right-sized VPS memory limits, automatic DLQ 30-day MinIO lifecycle expiration, `--cleanup-source` scratch reclamation, Iceberg `expire_snapshots` & `remove_orphan_files`, optional MLflow via Docker Compose profile (`--profile mlops`). | S3 Lifecycle Policies + Ephemeral EMR + Spot Instances |
| **Sustainability** | Columnar ZSTD compression, partition pruning (`--month YYYY-MM`), incremental Gold updates avoiding daily full scans. | S3 Intelligent-Tiering + Partitioned Iceberg |

---

## 3. Repository Layout

```text
.
|-- .env.example                           # Environment template (zero hardcoded secrets)
|-- .github/workflows/ci.yml               # Ruff, SQLFluff (Trino), Pytest, dbt parse
|-- docker-compose.yml                     # Full local dev Lakehouse stack
|-- docker-compose.prod.yml                # Production containerized stack (PaaS-agnostic)
|-- pyproject.toml & uv.lock               # Single source of truth for dependencies
|-- Makefile                               # Local & pipeline automation targets
|-- configs/
|   |-- lakehouse_config.yaml              # Storage, REST catalog, table names, maintenance
|   |-- spark_config.yaml                  # Spark tuning & Iceberg packages
|   `-- ml_config.yaml                     # Feature columns, OOT cutoff, GBT hyperparameters
|-- docker/
|   |-- app/Dockerfile                     # Self-contained Dagster + dbt + Spark client image
|   |-- spark/Dockerfile                   # Spark 3.5.1 + pre-baked Iceberg 1.6.1 & S3A JARs
|   |-- trino/                             # Trino 451 + Iceberg REST catalog connector
|   |-- minio/init-minio.sh                # Bucket creation, 30d DLQ TTL, least-privilege user
|   `-- postgres/init-databases.sh         # Isolated logical databases
|-- orchestration/dagster_project/         # Monthly partitioned Dagster assets & schedules
|-- dbt_ecommerce/                         # Trino SQL staging, intermediate, incremental marts & tests
|-- scripts/fast_download.py               # 16-thread HTTP Range downloader
|-- src/
|   |-- common/                            # 12-Factor config loader, JSON logger, REST SparkSession
|   |-- ingestion/                         # Explicit schema + idempotent Bronze ingestion + DLQ
|   |-- processing/sessionizer.py          # Silver 30-min PySpark Window sessionizer
|   |-- ml/                                # Feature prep, Spark MLlib GBT training, OOT eval & drift
|   `-- maintenance/iceberg_maintenance.py # Compaction, snapshot expiry, orphan cleanup
`-- tests/                                 # PySpark unit tests (schemas, downloader, ingestion, sessionizer, ML)
```

---

## 4. Quick Start (Local Development)

```bash
# 1. Configure environment variables
cp .env.example .env
cp dbt_ecommerce/profiles.yml.template dbt_ecommerce/profiles.yml

# 2. Start the full Lakehouse stack (MinIO, Postgres, Iceberg REST, Trino, Spark, Dagster)
make up

# Optional: include MLflow Tracking UI (http://localhost:5000)
make up-mlops

# 3. Access UIs
# - Dagster Orchestrator: http://localhost:3001
# - Trino Web UI:         http://localhost:8082
# - MinIO Console:        http://localhost:9001
# - Spark Master UI:      http://localhost:8080
```

### Running Individual Pipeline Stages via CLI

```bash
# Download & ingest a single month into Iceberg Bronze (idempotent)
make download-month MONTH=2019-Oct
make ingest MONTH=2019-Oct

# Sessionize into Iceberg Silver
make sessionize YYYY_MM=2019-10

# Build & test Gold dimensional models + ML Feature Store on Trino
make dbt-deps && make dbt-build

# Train Spark MLlib GBTClassifier & run Out-of-Time scoring + drift evaluation
make train-ml && make eval-oot

# Run Iceberg table maintenance (compaction + expire snapshots + orphan cleanup)
make maintain
```

---

## 5. Production Container Deployment

The stack is packaged as a platform-agnostic production Compose manifest ([docker-compose.prod.yml](docker-compose.prod.yml)) for containerized production deployment:

1. Point your Compose deployment (or container platform) to this repository using `docker-compose.prod.yml`.
2. Configure required secrets via **Environment Variables** (from `.env.example`):
   - `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`
   - `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`
   - `POSTGRES_PASSWORD`
   - `DAGSTER_UI_USERNAME`, `DAGSTER_UI_PASSWORD` (enables built-in Nginx HTTP BasicAuth + WebSocket upgrade protection in front of Dagster UI)
3. Expose ONLY `dagster-webserver` (port `3000`) behind your reverse proxy with TLS (Traefik / Caddy / Nginx) — database, MinIO API, Trino, Iceberg REST, and Spark ports remain strictly isolated on `lakehouse-internal`.
4. Deploy (`make up-prod` or via your container orchestrator) and trigger monthly backfills (`2019-Oct` → `2020-Apr`) directly in the Dagster UI.

---

## 6. Verified Production Run & Out-of-Time ML Benchmark

Full end-to-end execution across all 7 monthly REES46 partitions (`2019-10` → `2020-04`):

- **Medallion Volumes:** `411,709,736` Bronze events → `410,104,956` clean Gold `fct_events` → `73,483,512` monthly-scoped sessions (`41.8M` training `2019-10..2020-01`, `31.67M` Out-of-Time test `2020-02..2020-04`).
- **Target Leakage Audit (`gbt-v1` vs `gbt-v2-leakfree`):** Inspecting `gbt-v1` feature importances revealed algebraic target leakage (`total_events = view_count + cart_count + purchase_count`) inflating OOT PR-AUC to `0.9387`. Removing `total_events` and zero-variance `remove_count` (guarded by `test_feature_columns_exclude_target_leakage`) yielded realistic production performance:

| Model Version | OOT Sessions (`2020-02..04`) | Actual Conversion | ROC-AUC | PR-AUC | Top Features |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `gbt-v1` *(with leakage)* | `31,666,071` | `7.00%` | `0.9955` | `0.9387` | `view_count`, `cart_count`, `total_events` |
| **`gbt-v2-leakfree`** | **`31,666,071`** | **`7.00%`** | **`0.9794`** | **`0.7201`** *(10.3× baseline)* | **`cart_count` (65.0%), `view_count` (10.9%), `session_duration_sec` (10.6%)** |

- **Monthly Concept Drift (`gbt-v2-leakfree`):** Calibration gap stays steady at `+3.77%` (`2020-02`) and `+3.34%` (`2020-03`), then widens to **`+4.58%` in `2020-04`** (COVID-19 lockdown shock where cart browsing rose while actual checkout conversion dropped to `6.63%`).

---

## 7. Code Quality & Testing

```bash
make install   # uv sync --dev
make quality   # ruff check + ruff format --check + sqlfluff lint + pytest --cov=src
```
