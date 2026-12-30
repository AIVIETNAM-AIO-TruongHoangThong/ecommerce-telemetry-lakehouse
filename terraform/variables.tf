variable "project_name" {
  description = "Dokploy project name."
  type        = string
  default     = "ecommerce-telemetry-lakehouse"
}

variable "project_description" {
  description = "Human-readable description for the Dokploy project."
  type        = string
  default     = "Production-grade E-Commerce Telemetry Lakehouse & Conversion Prediction Engine (PySpark, Iceberg REST, Shared MinIO, Trino, dbt, Dagster, Spark MLlib)"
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

variable "dagster_ui_username" {
  description = "HTTP Basic Authentication username protecting the public Dagster Web UI."
  type        = string
  default     = "admin"
}

variable "dagster_ui_password" {
  description = "HTTP Basic Authentication password protecting the public Dagster Web UI. Auto-generated securely if left null."
  type        = string
  default     = null
  sensitive   = true
}

variable "trino_domain" {
  description = "Optional hostname routed via Traefik to trino Web UI (port 8080). Leave empty to keep Trino internal-only."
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

variable "minio_endpoint" {
  description = "Existing Shared-Services MinIO S3 API endpoint URL (e.g. https://s3.example.com or internal http://minio:9000)."
  type        = string
}

variable "minio_access_key" {
  description = "Access key for the existing Shared-Services MinIO instance (use a scoped lakehouse service account)."
  type        = string
  sensitive   = true
}

variable "minio_secret_key" {
  description = "Secret key for the existing Shared-Services MinIO instance."
  type        = string
  sensitive   = true
}

variable "minio_ssl_enabled" {
  description = "Enable TLS when connecting to MINIO_ENDPOINT (true for https:// endpoints)."
  type        = bool
  default     = true
}

variable "minio_bucket" {
  description = "Existing MinIO bucket name holding Iceberg tables, DLQ, and ML models."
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
  description = "Keep false in production to protect PostgreSQL catalog metadata and Dagster volumes."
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
