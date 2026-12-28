output "project_id" {
  description = "Dokploy project ID."
  value       = dokploy_project.this.id
}

output "environment_id" {
  description = "Dokploy default environment ID."
  value       = dokploy_project.this.default_environment_id
}

output "compose_id" {
  description = "Dokploy Docker Compose stack ID."
  value       = dokploy_compose.stack.id
}

output "dagster_url" {
  description = "Public Dagster Orchestrator URL (if dagster_domain was configured)."
  value = (
    var.dagster_domain != ""
    ? "${var.https_enabled ? "https" : "http"}://${var.dagster_domain}"
    : null
  )
}

output "trino_url" {
  description = "Public Trino Web UI URL (if trino_domain was configured)."
  value = (
    var.trino_domain != ""
    ? "${var.https_enabled ? "https" : "http"}://${var.trino_domain}"
    : null
  )
}

output "minio_console_url" {
  description = "Public MinIO Console URL (if minio_console_domain was configured)."
  value = (
    var.minio_console_domain != ""
    ? "${var.https_enabled ? "https" : "http"}://${var.minio_console_domain}"
    : null
  )
}
