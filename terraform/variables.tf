variable "project_name" {
  description = "Dokploy project name."
  type        = string
  default     = "ecommerce-telemetry-lakehouse"
}

variable "project_description" {
  description = "Human-readable description for the Dokploy project."
  type        = string
  default     = "Production-grade E-Commerce Telemetry Lakehouse & Conversion Prediction Engine (PySpark, Iceberg REST, MinIO, Trino, dbt, Dagster, Spark MLlib)"
}

variable "git_repository_url" {
  description = "Git repository URL containing the production Docker Compose stack."
  type        = string
  default     = "https://github.com/AIVIETNAM-AIO-TruongHoangThong/ecommerce-telemetry-lakehouse.git"
}

variable "git_branch" {
  description = "Git branch to deploy."
  type        = string
  default     = "main"
}

variable "git_ssh_key_id" {
  description = "Optional Dokploy SSH key ID when deploying from a private Git repository."
  type        = string
  default     = null
}

variable "compose_path" {
  description = "Relative path to the production Docker Compose file inside the repository."
  type        = string
  default     = "./docker-compose.prod.yml"
}

variable "compose_type" {
  description = "Dokploy compose engine type ('docker-compose' or 'stack')."
  type        = string
  default     = "docker-compose"

  validation {
    condition     = contains(["docker-compose", "stack"], var.compose_type)
    error_message = "compose_type must be either 'docker-compose' or 'stack'."
  }
}

variable "server_id" {
  description = "Optional Dokploy remote server ID (null deploys on the primary Dokploy host)."
  type        = string
  default     = null
}

variable "dagster_domain" {
  description = "Optional hostname routed via Traefik to dagster-webserver (port 3000). Leave empty to skip domain creation."
  type        = string
  default     = ""
}

variable "trino_domain" {
  description = "Optional hostname routed via Traefik to trino Web UI (port 8080). Leave empty to keep Trino internal-only."
  type        = string
  default     = ""
}

variable "minio_console_domain" {
  description = "Optional hostname routed via Traefik to MinIO Console (port 9001). Leave empty to keep MinIO internal-only."
  type        = string
  default     = ""
}

variable "https_enabled" {
  description = "Enable HTTPS via Traefik. Set to false when using free *.sslip.io HTTP-only domains."
  type        = bool
  default     = true
}

variable "certificate_type" {
  description = "TLS certificate strategy: 'letsencrypt', 'none' (required for sslip.io), or 'custom'."
  type        = string
  default     = "letsencrypt"

  validation {
    condition     = contains(["letsencrypt", "none", "custom"], var.certificate_type)
    error_message = "certificate_type must be one of: letsencrypt, none, custom."
  }
}

variable "custom_cert_resolver" {
  description = "Traefik certificate resolver name when certificate_type = 'custom'."
  type        = string
  default     = null
}

variable "minio_root_user" {
  description = "MinIO root administrator username (used for initial bucket/policy setup)."
  type        = string
  default     = "minioadmin"
}

variable "minio_root_password" {
  description = "MinIO root administrator password. Auto-generated securely if left null."
  type        = string
  default     = null
  sensitive   = true
}

variable "minio_access_key" {
  description = "Least-privilege MinIO application access key used by Spark, Iceberg REST, and Trino."
  type        = string
  default     = "lakehouse_app"
}

variable "minio_secret_key" {
  description = "Least-privilege MinIO application secret key. Auto-generated securely if left null."
  type        = string
  default     = null
  sensitive   = true
}

variable "minio_bucket" {
  description = "MinIO bucket name for Iceberg warehouse, DLQ, and ML models."
  type        = string
  default     = "ecommerce-lakehouse"
}

variable "aws_region" {
  description = "S3 signing region for MinIO S3A and Iceberg S3FileIO."
  type        = string
  default     = "us-east-1"
}

variable "postgres_user" {
  description = "PostgreSQL metadata database username."
  type        = string
  default     = "postgres"
}

variable "postgres_password" {
  description = "PostgreSQL metadata database password. Auto-generated securely if left null."
  type        = string
  default     = null
  sensitive   = true
}

variable "spark_worker_memory" {
  description = "Spark worker memory allocation."
  type        = string
  default     = "4G"
}

variable "spark_worker_cores" {
  description = "Spark worker CPU core allocation."
  type        = string
  default     = "3"
}

variable "trino_user" {
  description = "Trino username for dbt transformations."
  type        = string
  default     = "dbt_runner"
}

variable "log_level" {
  description = "Application log level (INFO, WARN, DEBUG)."
  type        = string
  default     = "INFO"
}

variable "delete_volumes_on_destroy" {
  description = "Keep false in production to protect MinIO Iceberg warehouse and Postgres metadata volumes."
  type        = bool
  default     = false
}

variable "git_auto_deploy" {
  description = "Enable webhook-based auto-deploy on Git pushes in Dokploy."
  type        = bool
  default     = false
}

variable "trigger_deploy" {
  description = "Automatically trigger a Dokploy compose deployment when env or domains change."
  type        = bool
  default     = true
}

variable "deploy_timeout" {
  description = "Maximum duration to wait for compose deployment completion."
  type        = string
  default     = "15m"
}
