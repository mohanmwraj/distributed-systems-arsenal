# =============================================================================================
# Phase 3: a disposable GCP environment for load and chaos experiments against the Phase 1
# agentic-service.
#
#   VPC (private nodes, Cloud NAT, Private Google Access)
#   ├── GKE Standard, zonal: "app" pool (system under test) + tainted "loadgen" pool (k6, mock LLM)
#   ├── Cloud SQL for PostgreSQL 17, private IP, optional HA
#   └── Memorystore for Redis, STANDARD_HA with read replicas (multi-node), private service access
#
# Built to be destroyed in one command: every resource has deletion protection OFF, buckets
# are force_destroy, APIs stay enabled, and the service networking peering is abandoned
# rather than blocking destroy. See ../README.md#teardown.
# =============================================================================================

terraform {
  required_version = ">= 1.9"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = ">= 8.10, < 9.0"
    }
    random = {
      source  = "hashicorp/random"
      version = ">= 3.6, < 4.0"
    }
  }
  # Local state on purpose: one operator, one short-lived environment. The state file holds the
  # database password and the Redis AUTH string, so it never leaves the operator's machine
  # (it is in .gitignore).
}

provider "google" {
  project = var.project_id
  region  = var.region

  # Billing budgets (and some other APIs) need a quota project when called with user
  # credentials; this makes the project itself the quota project.
  user_project_override = true
  billing_project       = var.project_id

  default_labels = local.labels
}

locals {
  labels = {
    system     = "distributed-system-arsenal"
    component  = "chaos-lab"
    managed_by = "terraform"
    expires_on = var.expires_on
  }

  services = [
    "compute.googleapis.com",
    "container.googleapis.com",
    "sqladmin.googleapis.com",
    "redis.googleapis.com",
    "servicenetworking.googleapis.com",
    "artifactregistry.googleapis.com",
    "storage.googleapis.com",
    "aiplatform.googleapis.com",
    "monitoring.googleapis.com",
    "logging.googleapis.com",
    "billingbudgets.googleapis.com",
    "cloudresourcemanager.googleapis.com",
    "iam.googleapis.com",
  ]

  # Kubernetes identity the app runs as; must match k8s/app/serviceaccount.yaml.
  k8s_namespace       = "arsenal"
  k8s_service_account = "agentic-service"
}

resource "random_id" "suffix" {
  byte_length = 2
}

data "google_project" "this" {
  project_id = var.project_id
}

resource "google_project_service" "apis" {
  for_each = var.enable_apis ? toset(local.services) : toset([])

  service = each.value
  # Never disable on destroy: disabling an API is slow, can cascade to dependent services, and
  # is the most common reason a "one-shot" destroy stalls.
  disable_on_destroy = false
}

# =============================================================================================
# Network
# =============================================================================================

resource "google_compute_network" "vpc" {
  name                    = "${var.name_prefix}-vpc"
  auto_create_subnetworks = false
  routing_mode            = "REGIONAL"

  depends_on = [google_project_service.apis]
}

resource "google_compute_subnetwork" "gke" {
  name          = "${var.name_prefix}-gke"
  region        = var.region
  network       = google_compute_network.vpc.id
  ip_cidr_range = "10.10.0.0/20"
  # Private nodes reach Artifact Registry, Cloud SQL Admin, Vertex AI and Cloud Storage without NAT.
  private_ip_google_access = true

  secondary_ip_range {
    range_name    = "pods"
    ip_cidr_range = "10.20.0.0/16"
  }
  secondary_ip_range {
    range_name    = "services"
    ip_cidr_range = "10.30.0.0/20"
  }
}

# Egress for private nodes to the internet: public container images (k6, WireMock) and,
# only if you opt in, the real Anthropic API.
resource "google_compute_router" "nat" {
  name    = "${var.name_prefix}-router"
  region  = var.region
  network = google_compute_network.vpc.id
}

resource "google_compute_router_nat" "nat" {
  name                               = "${var.name_prefix}-nat"
  router                             = google_compute_router.nat.name
  region                             = var.region
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "ALL_SUBNETWORKS_ALL_IP_RANGES"

  log_config {
    enable = true
    filter = "ERRORS_ONLY"
  }
}

# Private services access: one peering that both Cloud SQL and Memorystore attach to.
resource "google_compute_global_address" "private_services" {
  name          = "${var.name_prefix}-psa"
  purpose       = "VPC_PEERING"
  address_type  = "INTERNAL"
  prefix_length = 16
  network       = google_compute_network.vpc.id
}

resource "google_service_networking_connection" "private_services" {
  network                 = google_compute_network.vpc.id
  service                 = "servicenetworking.googleapis.com"
  reserved_peering_ranges = [google_compute_global_address.private_services.name]
  # Deleting the peering right after Cloud SQL often fails with "producer services are still
  # using this connection". Abandoning it lets destroy finish; the peering disappears with the
  # VPC. This is the difference between a one-shot teardown and a 20-minute retry loop.
  deletion_policy = "ABANDON"
}

# =============================================================================================
# Identity: least-privilege service accounts for nodes and for the workload
# =============================================================================================

resource "google_service_account" "nodes" {
  account_id   = "${var.name_prefix}-nodes"
  display_name = "chaos-lab GKE nodes"
}

resource "google_project_iam_member" "nodes" {
  for_each = toset([
    "roles/logging.logWriter",
    "roles/monitoring.metricWriter",
    "roles/monitoring.viewer",
    "roles/stackdriver.resourceMetadata.writer",
    "roles/autoscaling.metricsWriter",
  ])

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.nodes.email}"
}

resource "google_service_account" "app" {
  account_id   = "${var.name_prefix}-app"
  display_name = "chaos-lab agentic-service workload (Workload Identity)"
}

resource "google_project_iam_member" "app" {
  for_each = toset([
    "roles/cloudsql.client", # Cloud SQL connector: ephemeral certs + instance metadata
    "roles/aiplatform.user", # Vertex AI embeddings (RAG endpoints only)
  ])

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.app.email}"
}

# The Kubernetes service account arsenal/agentic-service acts as the Google service account.
resource "google_service_account_iam_member" "app_workload_identity" {
  service_account_id = google_service_account.app.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project_id}.svc.id.goog[${local.k8s_namespace}/${local.k8s_service_account}]"

  # The workload identity pool exists only once a cluster with Workload Identity does.
  depends_on = [google_container_cluster.this]
}

# =============================================================================================
# Artifact Registry and Cloud Storage
# =============================================================================================

resource "google_artifact_registry_repository" "images" {
  location      = var.region
  repository_id = "${var.name_prefix}-images"
  format        = "DOCKER"
  description   = "agentic-service images for chaos-lab (deleted with the environment)"

  depends_on = [google_project_service.apis]
}

resource "google_artifact_registry_repository_iam_member" "nodes_pull" {
  location   = google_artifact_registry_repository.images.location
  repository = google_artifact_registry_repository.images.name
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${google_service_account.nodes.email}"
}

resource "google_storage_bucket" "documents" {
  name                        = "${var.project_id}-${var.name_prefix}-docs-${random_id.suffix.hex}"
  location                    = var.region
  force_destroy               = true # destroy must not stop at a non-empty bucket
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  lifecycle_rule {
    condition {
      age = 7
    }
    action {
      type = "Delete"
    }
  }
}

resource "google_storage_bucket_iam_member" "app_documents" {
  bucket = google_storage_bucket.documents.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.app.email}"
}

# =============================================================================================
# GKE Standard
# =============================================================================================

resource "google_container_cluster" "this" {
  name     = "${var.name_prefix}-gke"
  location = var.zone # zonal: one control plane, node counts are not multiplied by 3 zones

  network    = google_compute_network.vpc.id
  subnetwork = google_compute_subnetwork.gke.id

  # Node pools are managed separately so they can be resized or replaced without touching the cluster.
  # Provider 8.x marks remove_default_node_pool deprecated in favour of initial_node_count = 0,
  # but that form only works on GKE 1.36.4+; this one works on every version a REGULAR-channel
  # cluster can be created at.
  remove_default_node_pool = true
  initial_node_count       = 1
  node_config {
    # The short-lived default pool still gets the least-privilege account, not the
    # Compute Engine default account.
    service_account = google_service_account.nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
  }

  deletion_protection = false # one-shot teardown

  release_channel {
    channel = "REGULAR"
  }

  ip_allocation_policy {
    cluster_secondary_range_name  = "pods"
    services_secondary_range_name = "services"
  }

  private_cluster_config {
    enable_private_nodes    = true  # nodes have no external IPs (hundreds of IPs, zero exposure)
    enable_private_endpoint = false # the control plane stays reachable from authorized CIDRs
  }

  master_authorized_networks_config {
    dynamic "cidr_blocks" {
      for_each = var.master_authorized_cidrs
      content {
        cidr_block   = cidr_blocks.value
        display_name = "operator-${cidr_blocks.key}"
      }
    }
  }

  workload_identity_config {
    workload_pool = "${var.project_id}.svc.id.goog"
  }

  addons_config {
    horizontal_pod_autoscaling {
      disabled = false
    }
    http_load_balancing {
      disabled = true # traffic is generated in-cluster; no cloud load balancer to orphan on teardown
    }
  }

  logging_config {
    enable_components = ["SYSTEM_COMPONENTS", "WORKLOADS"]
  }

  monitoring_config {
    # Managed kube-state-metrics packages: pod restarts, HPA replicas, deployment status.
    enable_components = ["SYSTEM_COMPONENTS", "POD", "DEPLOYMENT", "HPA"]
    managed_prometheus {
      enabled = true # scrapes /actuator/prometheus via k8s/app/podmonitoring.yaml
    }
  }

  cost_management_config {
    enabled = true # per-namespace cost allocation in the billing export
  }

  resource_labels = local.labels

  depends_on = [
    google_project_service.apis,
    google_project_iam_member.nodes,
  ]
}

resource "google_container_node_pool" "app" {
  name     = "app"
  cluster  = google_container_cluster.this.id
  location = var.zone

  autoscaling {
    min_node_count = var.app_min_nodes
    max_node_count = var.app_max_nodes
  }

  management {
    auto_repair  = true
    auto_upgrade = true
  }

  node_config {
    machine_type    = var.app_machine_type
    disk_type       = "pd-balanced"
    disk_size_gb    = 100
    spot            = var.app_spot
    service_account = google_service_account.nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    labels          = { pool = "app" }

    workload_metadata_config {
      mode = "GKE_METADATA" # Workload Identity: pods get their own identity, never the node's
    }

    gcfs_config {
      enabled = true # image streaming: new pods start before the whole image is pulled (faster HPA scale-out)
    }

    shielded_instance_config {
      enable_secure_boot = true
    }
  }
}

resource "google_container_node_pool" "loadgen" {
  name     = "loadgen"
  cluster  = google_container_cluster.this.id
  location = var.zone

  autoscaling {
    min_node_count = var.loadgen_min_nodes
    max_node_count = var.loadgen_max_nodes
  }

  management {
    auto_repair  = true
    auto_upgrade = true
  }

  node_config {
    machine_type    = var.loadgen_machine_type
    disk_type       = "pd-balanced"
    disk_size_gb    = 50
    spot            = var.loadgen_spot
    service_account = google_service_account.nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    labels          = { pool = "loadgen" }

    # Only pods that tolerate this run here: the load generator never steals CPU from the
    # system under test, and the system under test never lands on a load-generator node.
    taint {
      key    = "dedicated"
      value  = "loadgen"
      effect = "NO_SCHEDULE"
    }

    workload_metadata_config {
      mode = "GKE_METADATA"
    }

    shielded_instance_config {
      enable_secure_boot = true
    }
  }
}

# =============================================================================================
# Cloud SQL for PostgreSQL
# =============================================================================================

resource "random_password" "db" {
  length  = 32
  special = false # avoids quoting issues in env vars and JDBC URLs
}

resource "google_sql_database_instance" "postgres" {
  # Cloud SQL reserves a deleted instance's name for about a week; the suffix lets you rebuild
  # straight after a teardown.
  name             = "${var.name_prefix}-pg-${random_id.suffix.hex}"
  region           = var.region
  database_version = "POSTGRES_17"

  deletion_protection = false # Terraform-level guard OFF: one-shot teardown

  settings {
    # PostgreSQL 16+ defaults to Enterprise Plus, which rejects db-custom tiers; pin Enterprise.
    edition           = "ENTERPRISE"
    tier              = var.sql_tier
    availability_type = var.sql_high_availability ? "REGIONAL" : "ZONAL"
    disk_type         = "PD_SSD"
    disk_size         = var.sql_disk_gb
    disk_autoresize   = true

    deletion_protection_enabled = false # API-level guard OFF as well

    ip_configuration {
      ipv4_enabled    = false # private IP only
      private_network = google_compute_network.vpc.id
      ssl_mode        = "ENCRYPTED_ONLY"
    }

    backup_configuration {
      enabled                        = true
      point_in_time_recovery_enabled = false
    }

    database_flags {
      name  = "max_connections"
      value = tostring(var.sql_max_connections)
    }

    insights_config {
      query_insights_enabled  = true # per-query latency and wait events during the experiment
      record_application_tags = true
      record_client_address   = false
    }

    user_labels = local.labels
  }

  depends_on = [google_service_networking_connection.private_services]
}

resource "google_sql_database" "arsenal" {
  name     = "arsenal"
  instance = google_sql_database_instance.postgres.name
}

# A built-in user (a member of cloudsqlsuperuser), because Flyway's V3 migration runs
# CREATE EXTENSION vector, which an IAM database user cannot do without extra grants.
resource "google_sql_user" "app" {
  name     = "agent_app"
  instance = google_sql_database_instance.postgres.name
  password = random_password.db.result
}

# =============================================================================================
# Memorystore for Redis (multi-node: primary + replicas across two zones)
# =============================================================================================

resource "google_redis_instance" "cache" {
  name                    = "${var.name_prefix}-redis"
  region                  = var.region
  location_id             = var.zone
  alternative_location_id = var.redis_alternative_zone

  tier           = "STANDARD_HA" # automatic failover to a replica
  memory_size_gb = var.redis_memory_gb
  redis_version  = var.redis_version

  replica_count      = var.redis_replica_count
  read_replicas_mode = "READ_REPLICAS_ENABLED" # exposes a read endpoint spread across replicas

  authorized_network = google_compute_network.vpc.id
  connect_mode       = "PRIVATE_SERVICE_ACCESS"

  auth_enabled = true
  # In-transit TLS is off to keep the client simple for a lab; the traffic never leaves the VPC.
  transit_encryption_mode = "DISABLED"

  redis_configs = {
    # Only rate-limit buckets live here and every one has a TTL.
    "maxmemory-policy" = "volatile-lru"
  }

  labels = local.labels

  depends_on = [google_service_networking_connection.private_services]
}

# =============================================================================================
# Budget alerts (optional). Alerts notify; they do not stop spending.
# =============================================================================================

resource "google_monitoring_notification_channel" "budget_email" {
  count = var.billing_account_id != "" && var.budget_alert_email != "" ? 1 : 0

  display_name = "${var.name_prefix} budget alerts"
  type         = "email"
  labels = {
    email_address = var.budget_alert_email
  }

  depends_on = [google_project_service.apis]
}

resource "google_billing_budget" "lab" {
  count = var.billing_account_id != "" ? 1 : 0

  billing_account = var.billing_account_id
  display_name    = "${var.name_prefix} (${var.project_id})"

  budget_filter {
    projects = ["projects/${data.google_project.this.number}"]
  }

  amount {
    specified_amount {
      currency_code = "USD"
      units         = tostring(var.budget_amount_usd)
    }
  }

  dynamic "threshold_rules" {
    for_each = [0.25, 0.5, 0.75, 0.9, 1.0]
    content {
      threshold_percent = threshold_rules.value
      spend_basis       = "CURRENT_SPEND"
    }
  }

  threshold_rules {
    threshold_percent = 1.0
    spend_basis       = "FORECASTED_SPEND"
  }

  all_updates_rule {
    monitoring_notification_channels = google_monitoring_notification_channel.budget_email[*].id
    disable_default_iam_recipients   = false
  }

  depends_on = [google_project_service.apis]
}

# =============================================================================================
# Cost estimate (approximate list prices from var.hourly_prices_usd; usage-based charges such
# as logging, Managed Prometheus samples and egress are excluded)
# =============================================================================================

locals {
  price = var.hourly_prices_usd

  app_node_hour     = lookup(local.price, var.app_machine_type, 0) * (var.app_spot ? local.price["spot_discount_factor"] : 1)
  loadgen_node_hour = lookup(local.price, var.loadgen_machine_type, 0) * (var.loadgen_spot ? local.price["spot_discount_factor"] : 1)

  sql_shape    = regex("^db-custom-(\\d+)-(\\d+)$", var.sql_tier)
  sql_instance = (tonumber(local.sql_shape[0]) * local.price["sql_vcpu"] + tonumber(local.sql_shape[1]) / 1024 * local.price["sql_memory_gb"]) * (var.sql_high_availability ? 2 : 1)

  # Conservative: every node (primary + replicas) billed at the per-GB rate.
  redis_hour = var.redis_memory_gb * local.price["redis_gb_per_node"] * (1 + var.redis_replica_count)

  fixed_hour = local.price["gke_cluster_fee"] + local.sql_instance + local.redis_hour + local.price["nat_gateway"]
}
