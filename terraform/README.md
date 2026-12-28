# Terraform IaC — E-Commerce Telemetry Lakehouse Stack (Dokploy + Shared MinIO)

Declarative Terraform configuration using the official [`dokploy/dokploy`](https://docs.dokploy.com/docs/core/terraform) provider to provision the `ecommerce-telemetry-lakehouse` project, production Compose stack (`./docker-compose.prod.yml`), Iceberg REST Catalog, Trino, Spark, Dagster, and Traefik domains — **reusing your existing `Shared-Services` MinIO instance** without duplicating object storage.

## Prerequisites

1. Terraform `>= 1.6.0` (or OpenTofu)
2. A running Dokploy instance and API key (**Dokploy Settings → Profile → API Keys**)
3. Your existing **Shared-Services MinIO S3 API endpoint** (port `9000` / S3 API domain — note: the S3 API endpoint is separate from the MinIO Console UI port `9001`) and an access key / secret key with R/W permissions on the `ecommerce-lakehouse` bucket.

## Quick Start

```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars
# Fill in minio_endpoint, minio_access_key, minio_secret_key, and optional dagster_domain

export DOKPLOY_URL="https://your-dokploy-host.com"
export DOKPLOY_API_KEY="your-dokploy-api-key"

terraform init
terraform plan
terraform apply
```

## Zero-Copy Registration of Existing Bronze Data (Skip Re-Ingestion!)

If `s3a://ecommerce-lakehouse/iceberg/bronze_events/` already exists on your shared MinIO (e.g. ingested previously with Hadoop Catalog), register it directly into the new Iceberg REST Catalog in ~1 second (zero data copied):

```bash
# Run once inside the deployed dagster-webserver container:
python -m src.maintenance.register_existing_table \
  --table-name lakehouse.bronze_events \
  --table-location s3a://ecommerce-lakehouse/iceberg/bronze_events
```

Verify immediately via Trino:
```sql
SELECT COUNT(*) FROM iceberg.lakehouse.bronze_events;
```

Then proceed directly to **Silver Sessionization → dbt Gold → Spark MLlib Train & OOT**!
