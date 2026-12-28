# Terraform IaC — E-Commerce Telemetry Lakehouse Stack (Dokploy)

Declarative Terraform configuration using the official [`dokploy/dokploy`](https://docs.dokploy.com/docs/core/terraform) provider to provision the `ecommerce-telemetry-lakehouse` project, production Compose stack (`./docker-compose.prod.yml`), environment secrets, Traefik domains (`dagster-webserver`, plus optional `trino` & `minio` console), and automated redeploy triggers.

## Prerequisites

1. Terraform `>= 1.6.0` (or OpenTofu)
2. A running Dokploy instance and API key (**Dokploy Settings → Profile → API Keys**)

## Quick Start

```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars (e.g., set dagster_domain)

export DOKPLOY_URL="https://your-dokploy-host.com"
export DOKPLOY_API_KEY="your-dokploy-api-key"

terraform init
terraform plan
terraform apply
```

### Domain Notes (Custom Domain vs Free `sslip.io`)
- **Custom Domain (HTTPS)**: Point DNS `A` records to your server IP, set `https_enabled = true`, `certificate_type = "letsencrypt"`.
- **Free `sslip.io` Domain (HTTP only)**: Set `https_enabled = false`, `certificate_type = "none"`.
- Because Docker Compose domains are applied via Traefik Docker labels, `dokploy_deployment.stack_deploy` automatically triggers a Compose redeploy whenever domains or environment variables change.

### Importing Existing Dokploy Resources
```bash
terraform import dokploy_project.this <project-id>
terraform import dokploy_compose.stack <compose-id>
```
