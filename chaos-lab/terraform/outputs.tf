# =============================================================================================
# Outputs consumed by scripts/deploy.sh (via `terraform output -raw <name>`) and by humans.
# =============================================================================================

output "project_id" {
  value = var.project_id
}

output "region" {
  value = var.region
}

# ------------------------------------------------------------------ GKE

output "cluster_name" {
  value = google_container_cluster.this.name
}

output "cluster_location" {
  value = google_container_cluster.this.location
}

output "get_credentials_command" {
  description = "Points kubectl at the cluster."
  value       = "gcloud container clusters get-credentials ${google_container_cluster.this.name} --zone ${google_container_cluster.this.location} --project ${var.project_id}"
}

output "app_service_account_email" {
  description = "Google service account the arsenal/agentic-service Kubernetes service account impersonates."
  value       = google_service_account.app.email
}

output "image_repository" {
  description = "Push the agentic-service image here."
  value       = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.images.repository_id}"
}

# ------------------------------------------------------------------ data stores

output "cloud_sql_connection_name" {
  description = "project:region:instance, for the Cloud SQL connector (spring.cloud.gcp.sql.instance-connection-name)."
  value       = google_sql_database_instance.postgres.connection_name
}

output "cloud_sql_instance_name" {
  value = google_sql_database_instance.postgres.name
}

output "cloud_sql_private_ip" {
  value = google_sql_database_instance.postgres.private_ip_address
}

output "db_name" {
  value = google_sql_database.arsenal.name
}

output "db_user" {
  value = google_sql_user.app.name
}

output "db_password" {
  value     = random_password.db.result
  sensitive = true
}

output "redis_instance_name" {
  value = google_redis_instance.cache.name
}

output "redis_host" {
  description = "Primary endpoint (writes). The address survives failover."
  value       = google_redis_instance.cache.host
}

output "redis_port" {
  value = google_redis_instance.cache.port
}

output "redis_read_endpoint" {
  description = "Load-balanced endpoint across read replicas."
  value       = google_redis_instance.cache.read_endpoint
}

output "redis_auth_string" {
  value     = google_redis_instance.cache.auth_string
  sensitive = true
}

output "documents_bucket" {
  value = google_storage_bucket.documents.name
}

# ------------------------------------------------------------------ cost and teardown

output "estimated_hourly_cost_usd" {
  description = "APPROXIMATE burn rate from var.hourly_prices_usd. idle = node pools at minimum; idle_after_deploy = plus the load-generator node the mock LLM keeps up; max = node pools at maximum. Usage-based charges are excluded."
  value = {
    idle              = format("%.2f", local.fixed_hour + var.app_min_nodes * local.app_node_hour + var.loadgen_min_nodes * local.loadgen_node_hour)
    idle_after_deploy = format("%.2f", local.fixed_hour + var.app_min_nodes * local.app_node_hour + max(var.loadgen_min_nodes, 1) * local.loadgen_node_hour)
    max               = format("%.2f", local.fixed_hour + var.app_max_nodes * local.app_node_hour + var.loadgen_max_nodes * local.loadgen_node_hour)
    hours_of_budget   = format("%.0f h at max", var.budget_amount_usd / (local.fixed_hour + var.app_max_nodes * local.app_node_hour + var.loadgen_max_nodes * local.loadgen_node_hour))
    forgotten_48h     = format("%.0f USD if left idle over a weekend after deploy.sh", 48 * (local.fixed_hour + var.app_min_nodes * local.app_node_hour + max(var.loadgen_min_nodes, 1) * local.loadgen_node_hour))
    price_assumption  = "List prices in var.hourly_prices_usd; verify with the Google Cloud pricing calculator."
  }
}

output "teardown_command" {
  description = "Destroys everything. Run scripts/teardown.sh instead: it removes in-cluster resources first and then verifies nothing billable is left."
  value       = "terraform -chdir=chaos-lab/terraform destroy -auto-approve -var-file=terraform.tfvars"
}
