# =============================================================================================
# Inputs. Only project_id and master_authorized_cidrs are required; everything else has a
# default sized for a short, aggressive experiment on a ~$500 budget. See the cost estimate
# in `terraform output estimated_hourly_cost_usd` before applying a bigger configuration.
# =============================================================================================

# ------------------------------------------------------------------ project and placement

variable "project_id" {
  description = "A DEDICATED, throwaway project. Teardown's last resort is deleting the whole project."
  type        = string
}

variable "region" {
  description = "Region for the VPC, Cloud SQL, Memorystore, Artifact Registry and the bucket."
  type        = string
  default     = "us-central1"
}

variable "zone" {
  description = "Zone for the (zonal) GKE cluster and the Redis primary. Zonal halves node cost versus regional."
  type        = string
  default     = "us-central1-a"
}

variable "redis_alternative_zone" {
  description = "Zone for the Redis replica, so a failover crosses zones."
  type        = string
  default     = "us-central1-b"
}

variable "name_prefix" {
  description = "Prefix for every resource name."
  type        = string
  default     = "arsenal-chaos"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,20}$", var.name_prefix))
    error_message = "name_prefix must be 3-21 chars: lowercase letters, digits and hyphens, starting with a letter."
  }
}

variable "expires_on" {
  description = "Date the environment must be gone by (YYYY-MM-DD). Written to every resource as a label, so leftovers are easy to find."
  type        = string
  default     = "unset"

  validation {
    condition     = can(regex("^(unset|[0-9]{4}-[0-9]{2}-[0-9]{2})$", var.expires_on))
    error_message = "expires_on must be YYYY-MM-DD."
  }
}

variable "enable_apis" {
  description = "Enable the required Google APIs. APIs are never disabled on destroy (that can break other things in the project)."
  type        = bool
  default     = true
}

# ------------------------------------------------------------------ GKE

variable "master_authorized_cidrs" {
  description = "CIDRs allowed to reach the GKE control plane, e.g. [\"203.0.113.7/32\"] (your IP: curl -s ifconfig.me)."
  type        = list(string)

  validation {
    condition     = length(var.master_authorized_cidrs) > 0 && alltrue([for c in var.master_authorized_cidrs : can(cidrnetmask(c))])
    error_message = "Provide at least one valid IPv4 CIDR. 0.0.0.0/0 works but exposes the control plane endpoint to the internet."
  }
}

variable "app_machine_type" {
  description = "Node type for the system under test. Compute-optimized: JSON, TLS and GC are CPU-bound."
  type        = string
  default     = "c2-standard-8"
}

variable "app_min_nodes" {
  description = "Minimum app nodes. Three fit the HPA minimum of 3 pods with headroom for scale-out."
  type        = number
  default     = 3
}

variable "app_max_nodes" {
  description = "Maximum app nodes. This, more than anything else, caps the hourly burn rate. The HPA maximum (20 pods x 1 CPU request) fits on 3-4 nodes; the rest is headroom for experiments."
  type        = number
  default     = 6

  validation {
    condition     = var.app_max_nodes >= 1 && var.app_max_nodes <= 50
    error_message = "app_max_nodes must be between 1 and 50."
  }
}

variable "app_spot" {
  description = "Use Spot VMs for app nodes (about 60-90% cheaper; preemption becomes an uncontrolled chaos experiment)."
  type        = bool
  default     = false
}

variable "loadgen_machine_type" {
  description = "Node type for k6 and the mock LLM, kept apart so the load generator never competes with the system under test. k6 needs memory per virtual user (each has its own JS runtime), so not highcpu."
  type        = string
  default     = "n2-standard-8"
}

variable "loadgen_min_nodes" {
  description = "Minimum load-generator nodes. 0 means nothing is billed here until the mock LLM or a k6 run is scheduled."
  type        = number
  default     = 0
}

variable "loadgen_max_nodes" {
  # Packing on n2-standard-8 (~7.9 allocatable vCPU): a k6 pod requests 5 vCPU and a mock-LLM
  # pod 1.5, so a node holds one k6 pod plus at most one mock pod, and the three mock pods
  # usually start together on the first node. Keep this >= K6_PARALLELISM + 1, or a generator
  # stays Pending and run-load-test.sh gives up waiting for it.
  description = "Maximum load-generator nodes: one per k6 generator (K6_PARALLELISM, default 4) plus one for the mock LLM."
  type        = number
  default     = 5

  validation {
    condition     = var.loadgen_max_nodes >= 2 && var.loadgen_max_nodes <= 20
    error_message = "loadgen_max_nodes must be between 2 and 20 (the mock LLM needs one node, each k6 generator another)."
  }
}

variable "loadgen_spot" {
  description = "Use Spot VMs for the load generators (a preempted k6 pod invalidates that run)."
  type        = bool
  default     = false
}

# ------------------------------------------------------------------ Cloud SQL

variable "sql_tier" {
  description = "Cloud SQL Enterprise edition custom tier: db-custom-<vCPUs>-<memory MiB>."
  type        = string
  default     = "db-custom-4-16384"

  validation {
    condition     = can(regex("^db-custom-\\d+-\\d+$", var.sql_tier))
    error_message = "sql_tier must be a custom Enterprise tier such as db-custom-4-16384."
  }
}

variable "sql_high_availability" {
  description = "REGIONAL (HA) availability. Doubles the instance price, but enables the failover chaos experiment."
  type        = bool
  default     = true
}

variable "sql_disk_gb" {
  description = "SSD size. Cloud SQL IOPS scale with disk size."
  type        = number
  default     = 50
}

variable "sql_max_connections" {
  description = "max_connections flag. Must exceed (HPA max pods x DB_POOL_SIZE) + headroom; the playbook's connection-exhaustion experiment lowers it on purpose."
  type        = number
  default     = 500
}

# ------------------------------------------------------------------ Memorystore (Redis)

variable "redis_memory_gb" {
  description = "Memorystore capacity. Read replicas require at least 5 GB."
  type        = number
  default     = 5

  validation {
    condition     = var.redis_memory_gb >= 5
    error_message = "Read replicas (multi-node) require redis_memory_gb >= 5."
  }
}

variable "redis_replica_count" {
  description = "Read replicas in addition to the primary (1-5). With STANDARD_HA, one of them is the failover target."
  type        = number
  default     = 2

  validation {
    condition     = var.redis_replica_count >= 1 && var.redis_replica_count <= 5
    error_message = "redis_replica_count must be between 1 and 5."
  }
}

variable "redis_version" {
  description = "Memorystore for Redis version."
  type        = string
  default     = "REDIS_7_2"
}

# ------------------------------------------------------------------ budget guardrail (optional)

variable "billing_account_id" {
  description = "Billing account ID (XXXXXX-XXXXXX-XXXXXX). When set, a budget with alert thresholds is created. Needs billing.budgets.create on the account."
  type        = string
  default     = ""
}

variable "budget_amount_usd" {
  description = "Budget amount for the alert thresholds. Alerts do NOT stop spending; teardown does."
  type        = number
  default     = 500
}

variable "budget_alert_email" {
  description = "Extra email recipient for budget alerts (billing admins are always notified)."
  type        = string
  default     = ""
}

# ------------------------------------------------------------------ cost estimate inputs

variable "hourly_prices_usd" {
  description = "APPROXIMATE on-demand list prices used only for the estimated_hourly_cost_usd output. Check the Google Cloud pricing calculator for your region and date."
  type        = map(number)
  default = {
    "c2-standard-8"        = 0.42
    "c2-standard-16"       = 0.84
    "n2-standard-8"        = 0.39
    "n2-highcpu-8"         = 0.29
    "n2-highcpu-16"        = 0.57
    "gke_cluster_fee"      = 0.10
    "sql_vcpu"             = 0.0413
    "sql_memory_gb"        = 0.0070
    "redis_gb_per_node"    = 0.054
    "nat_gateway"          = 0.045
    "spot_discount_factor" = 0.35
  }
}
