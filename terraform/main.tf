# ------------------------------------------------------------------------------
# Auto-generated cryptographically strong secrets when not explicitly supplied
# ------------------------------------------------------------------------------
resource "random_password" "minio_root" {
  length  = 24
  special = false
}

resource "random_password" "minio_app_secret" {
  length  = 32
  special = false
}

resource "random_password" "postgres" {
  length  = 24
  special = false
}

locals {
  compose_env = {
    MINIO_ROOT_USER      = var.minio_root_user
    MINIO_ROOT_PASSWORD  = coalesce(var.minio_root_password, random_password.minio_root.result)
    MINIO_ACCESS_KEY     = var.minio_access_key
    MINIO_SECRET_KEY     = coalesce(var.minio_secret_key, random_password.minio_app_secret.result)
    MINIO_BUCKET         = var.minio_bucket
    MINIO_WAREHOUSE_PATH = "s3a://${var.minio_bucket}/iceberg"
    MINIO_DLQ_PATH       = "s3a://${var.minio_bucket}/dlq"
    MINIO_MODELS_PATH    = "s3a://${var.minio_bucket}/models"
    AWS_REGION           = var.aws_region
    POSTGRES_USER        = var.postgres_user
    POSTGRES_PASSWORD    = coalesce(var.postgres_password, random_password.postgres.result)
    SPARK_WORKER_MEMORY  = var.spark_worker_memory
    SPARK_WORKER_CORES   = var.spark_worker_cores
    TRINO_USER           = var.trino_user
    LOG_FORMAT           = "json"
    LOG_LEVEL            = var.log_level
  }
}

# ------------------------------------------------------------------------------
# Dokploy Project & Production Lakehouse Compose Stack
# ------------------------------------------------------------------------------
resource "dokploy_project" "this" {
  name        = var.project_name
  description = var.project_description
}

resource "dokploy_compose" "stack" {
  name                      = "${var.project_name}-stack"
  description               = var.project_description
  environment_id            = dokploy_project.this.default_environment_id
  server_id                 = var.server_id
  compose_type              = var.compose_type
  compose_path              = var.compose_path
  create_env_file           = true
  auto_deploy               = var.git_auto_deploy
  deploy_on_change          = false # Managed explicitly by dokploy_deployment after domains are attached
  delete_volumes_on_destroy = var.delete_volumes_on_destroy

  git {
    url        = var.git_repository_url
    branch     = var.git_branch
    ssh_key_id = var.git_ssh_key_id
  }

  env = local.compose_env
}

# ------------------------------------------------------------------------------
# Conditional Traefik Domains (Docker Compose routes via internal container ports)
# ------------------------------------------------------------------------------
resource "dokploy_domain" "dagster" {
  count                = var.dagster_domain != "" ? 1 : 0
  compose_id           = dokploy_compose.stack.id
  service_name         = "dagster-webserver"
  host                 = var.dagster_domain
  port                 = 3000
  https                = var.https_enabled
  certificate_type     = var.https_enabled ? var.certificate_type : "none"
  custom_cert_resolver = var.certificate_type == "custom" ? var.custom_cert_resolver : null
  enabled              = true
}

resource "dokploy_domain" "trino" {
  count                = var.trino_domain != "" ? 1 : 0
  compose_id           = dokploy_compose.stack.id
  service_name         = "trino"
  host                 = var.trino_domain
  port                 = 8080
  https                = var.https_enabled
  certificate_type     = var.https_enabled ? var.certificate_type : "none"
  custom_cert_resolver = var.certificate_type == "custom" ? var.custom_cert_resolver : null
  enabled              = true
}

resource "dokploy_domain" "minio_console" {
  count                = var.minio_console_domain != "" ? 1 : 0
  compose_id           = dokploy_compose.stack.id
  service_name         = "minio"
  host                 = var.minio_console_domain
  port                 = 9001
  https                = var.https_enabled
  certificate_type     = var.https_enabled ? var.certificate_type : "none"
  custom_cert_resolver = var.certificate_type == "custom" ? var.custom_cert_resolver : null
  enabled              = true
}

# ------------------------------------------------------------------------------
# Triggered Deployment (Dokploy requires redeploy to apply Compose Traefik labels)
# ------------------------------------------------------------------------------
resource "dokploy_deployment" "stack_deploy" {
  count      = var.trigger_deploy ? 1 : 0
  compose_id = dokploy_compose.stack.id
  timeout    = var.deploy_timeout

  triggers = {
    git_branch           = var.git_branch
    compose_path         = var.compose_path
    env_hash             = sha256(jsonencode(local.compose_env))
    dagster_domain       = var.dagster_domain
    trino_domain         = var.trino_domain
    minio_console_domain = var.minio_console_domain
    https_enabled        = tostring(var.https_enabled)
    cert_type            = var.certificate_type
  }

  depends_on = [
    dokploy_domain.dagster,
    dokploy_domain.trino,
    dokploy_domain.minio_console,
  ]
}
