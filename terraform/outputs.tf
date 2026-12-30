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

output "dagster_ui_username" {
  description = "HTTP Basic Authentication username for the Dagster Web UI."
  value       = var.dagster_ui_username
}

output "dagster_ui_password" {
  description = "HTTP Basic Authentication password for the Dagster Web UI (retrieve via `terraform output -raw dagster_ui_password`)."
  value       = coalesce(var.dagster_ui_password, random_password.dagster_ui.result)
  sensitive   = true
}
