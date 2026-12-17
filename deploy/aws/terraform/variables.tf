# Input variables. Names follow docs/DESIGN.md; defaults build the smallest
# useful demo in us-east-1. Copy terraform.tfvars.example to terraform.tfvars.

# ---------------------------------------------------------------- general

variable "region" {
  description = "AWS region for every resource, including the Redpanda BYOC cluster."
  type        = string
  default     = "us-east-1"
}

variable "zone_ids" {
  description = "Three AWS availability zone IDs (not names) shared by the app VPC subnets and the Redpanda cluster, so peered traffic stays in-zone. Redpanda Cloud lists the zone IDs it supports per region."
  type        = list(string)
  default     = ["use1-az1", "use1-az2", "use1-az4"]

  validation {
    condition     = length(var.zone_ids) == 3 && length(distinct(var.zone_ids)) == 3
    error_message = "zone_ids must list three distinct availability zone IDs, for example use1-az1."
  }
}

variable "name_prefix" {
  description = "Prefix for resource names."
  type        = string
  default     = "tidbcdc"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,19}$", var.name_prefix))
    error_message = "name_prefix must be 3-20 characters: lowercase letters, digits and hyphens, starting with a letter."
  }
}

variable "owner" {
  description = "Value of the owner tag on every resource (a person or team)."
  type        = string

  validation {
    condition     = length(trimspace(var.owner)) > 0
    error_message = "owner must not be empty."
  }
}

variable "ttl" {
  description = "Value of the ttl tag: how long the demo should live, for example 72h or 2026-12-31. A label for people and cleanup tooling; nothing here deletes resources automatically."
  type        = string
  default     = "72h"
}

# ---------------------------------------------------------------- network

variable "app_vpc_cidr" {
  description = "CIDR of the application VPC (databases, TiDB host, MSK). Must not overlap redpanda_cidr, and must not be 172.20.0.0/16 (the Connect firewall treats that EKS service range as the data plane on AWS)."
  type        = string
  default     = "10.40.0.0/16"

  validation {
    condition     = can(cidrhost(var.app_vpc_cidr, 0)) && !startswith(var.app_vpc_cidr, "172.20.")
    error_message = "app_vpc_cidr must be a valid IPv4 CIDR outside 172.20.0.0/16."
  }
}

variable "redpanda_cidr" {
  description = "CIDR for the Redpanda BYOC network (redpanda_network.cidr_block). Redpanda Cloud requires an RFC 1918 block from /16 to /20. Cannot be changed after creation."
  type        = string
  default     = "10.100.0.0/20"

  validation {
    condition = (
      can(cidrhost(var.redpanda_cidr, 0)) &&
      tonumber(split("/", var.redpanda_cidr)[1]) >= 16 &&
      tonumber(split("/", var.redpanda_cidr)[1]) <= 20
    )
    error_message = "redpanda_cidr must be a valid IPv4 CIDR with a prefix length from /16 to /20."
  }
}

# ---------------------------------------------------------------- Aurora PostgreSQL (source)

variable "aurora_postgres_major" {
  description = "Aurora PostgreSQL major version. The newest minor available in the region is selected at plan time."
  type        = string
  default     = "17"
}

variable "aurora_instance_class" {
  description = "Aurora instance class."
  type        = string
  default     = "db.r7g.large"
}

variable "aurora_instance_count" {
  description = "Number of Aurora instances (1 writer, the rest readers)."
  type        = number
  default     = 1
}

variable "seed_customers" {
  description = "Rows seeded into customers (SEED_CUSTOMERS in DESIGN.md)."
  type        = number
  default     = 20000
}

variable "seed_accounts" {
  description = "Rows seeded into accounts (SEED_ACCOUNTS)."
  type        = number
  default     = 50000
}

variable "seed_transactions" {
  description = "Rows seeded into transactions (SEED_TRANSACTIONS)."
  type        = number
  default     = 500000
}

# ---------------------------------------------------------------- reporting PostgreSQL (target)

variable "reporting_postgres_major" {
  description = "RDS for PostgreSQL major version for the reporting database."
  type        = string
  default     = "17"
}

variable "reporting_instance_class" {
  description = "RDS instance class for the reporting database."
  type        = string
  default     = "db.t4g.medium"
}

variable "reporting_storage_gb" {
  description = "Allocated gp3 storage for the reporting database, GiB."
  type        = number
  default     = 50
}

# ---------------------------------------------------------------- Amazon MSK (optional)

variable "enable_msk" {
  description = "Create an Amazon MSK provisioned cluster with mutual TLS through AWS Private CA, plus the msk-ingest (and legacy-producer) pipelines. Off by default: the Private CA alone is 400 USD/month in general-purpose mode."
  type        = bool
  default     = false
}

variable "msk_kafka_version" {
  description = "Apache Kafka version for MSK, exactly as MSK lists it."
  type        = string
  default     = "3.9.x"
}

variable "msk_instance_type" {
  description = "MSK broker instance type."
  type        = string
  default     = "kafka.m7g.large"
}

variable "msk_broker_count" {
  description = "MSK broker count; must be a multiple of the three client subnets."
  type        = number
  default     = 3

  validation {
    condition     = var.msk_broker_count >= 3 && var.msk_broker_count % 3 == 0
    error_message = "msk_broker_count must be a multiple of 3."
  }
}

variable "msk_ebs_volume_gb" {
  description = "EBS storage per MSK broker, GiB."
  type        = number
  default     = 100
}

variable "msk_pca_usage_mode" {
  description = "AWS Private CA mode: GENERAL_PURPOSE (400 USD/month) or SHORT_LIVED_CERTIFICATE (50 USD/month, certificates valid at most 7 days). Whether MSK accepts a short-lived-mode CA is not confirmed; test before relying on it."
  type        = string
  default     = "GENERAL_PURPOSE"

  validation {
    condition     = contains(["GENERAL_PURPOSE", "SHORT_LIVED_CERTIFICATE"], var.msk_pca_usage_mode)
    error_message = "msk_pca_usage_mode must be GENERAL_PURPOSE or SHORT_LIVED_CERTIFICATE."
  }
}

variable "msk_client_cert_cn" {
  description = "Subject CN of the Connect client certificate; MSK sees the principal User:CN=<this>."
  type        = string
  default     = "tidb-cdc-connect"
}

variable "msk_client_cert_validity_days" {
  description = "Validity of the Connect client certificate, days (at most 7 in SHORT_LIVED_CERTIFICATE mode)."
  type        = number
  default     = 30
}

variable "msk_topic" {
  description = "MSK topic carrying card authorizations (DESIGN.md)."
  type        = string
  default     = "payments.card-authorizations"
}

variable "deploy_legacy_producer" {
  description = "Also run legacy-producer (load only: writes card authorizations to MSK) as a Cloud pipeline when enable_msk is true."
  type        = bool
  default     = true
}

# ---------------------------------------------------------------- TiDB

variable "tidb_mode" {
  description = "ec2: self-managed TiDB (PD, TiKV, TiDB, TiCDC, single replica) in Docker on one EC2 host in the app VPC. tidb_cloud: no TiDB resources; point the pipelines at a TiDB Cloud Dedicated endpoint (tidb_host) and create the changefeed in TiDB Cloud."
  type        = string
  default     = "ec2"

  validation {
    condition     = contains(["ec2", "tidb_cloud"], var.tidb_mode)
    error_message = "tidb_mode must be ec2 or tidb_cloud."
  }
}

variable "tidb_version" {
  description = "PingCAP image tag for pd, tikv, tidb and ticdc (ec2 mode)."
  type        = string
  default     = "v8.5.8"
}

variable "tidb_instance_type" {
  description = "EC2 instance type for the TiDB host (ec2 mode)."
  type        = string
  default     = "m7i.2xlarge"
}

variable "tidb_volume_gb" {
  description = "gp3 root volume for the TiDB host, GiB (ec2 mode)."
  type        = number
  default     = 200
}

variable "runner_instance_type" {
  description = "EC2 instance type for the demo host in tidb_cloud mode, where it only loads schemas and seed data."
  type        = string
  default     = "t3.medium"
}

variable "tidb_host" {
  description = "tidb_cloud mode: TiDB Cloud Dedicated SQL host reachable from the app VPC and the Redpanda VPC (for example the private endpoint DNS name)."
  type        = string
  default     = ""
}

variable "tidb_port" {
  description = "TiDB SQL port."
  type        = number
  default     = 4000
}

variable "tidb_cloud_user" {
  description = "tidb_cloud mode: SQL user the pipelines write as."
  type        = string
  default     = ""
}

variable "tidb_cloud_password" {
  description = "tidb_cloud mode: password of tidb_cloud_user."
  type        = string
  default     = ""
  sensitive   = true
}

variable "tidb_cloud_dsn_params" {
  description = "tidb_cloud mode: extra go-sql-driver DSN parameters appended to the DESIGN.md ones, for example tls=true."
  type        = string
  default     = "tls=true"
}

variable "tidb_cloud_endpoint_service_name" {
  description = "tidb_cloud mode, optional: the AWS PrivateLink endpoint service name TiDB Cloud shows for the cluster (com.amazonaws.vpce.<region>.vpce-svc-...). When set, an interface VPC endpoint is created in the app VPC."
  type        = string
  default     = ""
}

# ---------------------------------------------------------------- Redpanda BYOC

variable "throughput_tier" {
  description = "Redpanda BYOC throughput tier ID. Tier 1 (20 MBps ingress, 60 MBps egress) is the smallest. Checked at plan time against the tiers the redpanda_throughput_tiers data source returns."
  type        = string
  default     = "tier-1-aws-v2-arm"
}

variable "redpanda_version" {
  description = "Redpanda major.minor to request at creation (for example 26.3). null lets Redpanda Cloud pick the latest version available to the organization."
  type        = string
  default     = null
}

variable "redpanda_api_gateway_access" {
  description = "Network access for the cluster's Console and Data Plane API on a private cluster. Terraform creates topics, users, ACLs and pipelines through the Data Plane API, so PRIVATE requires running Terraform from inside a network that can reach the Redpanda VPC."
  type        = string
  default     = "NETWORK_ACCESS_MODE_PUBLIC"

  validation {
    condition     = contains(["NETWORK_ACCESS_MODE_PUBLIC", "NETWORK_ACCESS_MODE_PRIVATE"], var.redpanda_api_gateway_access)
    error_message = "redpanda_api_gateway_access must be NETWORK_ACCESS_MODE_PUBLIC or NETWORK_ACCESS_MODE_PRIVATE."
  }
}

variable "redpanda_allow_deletion" {
  description = "Allow terraform destroy to delete the Redpanda cluster, topics, users and pipelines. true suits a demo."
  type        = bool
  default     = true
}

variable "enable_byoc_peering" {
  description = "Peer the Redpanda BYOC VPC (tag Name=network-<network id>) with the app VPC and add routes on both sides. Needs the Redpanda network to exist first: make aws-apply applies in phases."
  type        = bool
  default     = true
}

variable "connect_egress_allowlist" {
  description = "Set redpanda_connect.allowed_destination_cidr_ports for the app VPC CIDR on 5432, 4000 and 9094. Redpanda documents that a peered VPC needs no entry (only a route); the entries are kept explicit for review and are required if the databases move into the data plane VPC (BYOVPC)."
  type        = bool
  default     = true
}

variable "core_partitions" {
  description = "Partitions for core topics (DESIGN.md: 12)."
  type        = number
  default     = 12
}

variable "scale_tables" {
  description = "Extra evt_NNNN tables for the scale act (SCALE_TABLES): creates aurora.ledger.evt_NNNN and tidb.ledger.evt_NNNN topics with 1 partition each."
  type        = number
  default     = 0
}

variable "topic_retention_ms" {
  description = "retention.ms for every demo topic."
  type        = number
  default     = 86400000
}

# ---------------------------------------------------------------- pipelines

variable "deploy_pipelines" {
  description = "Create the redpanda_pipeline resources from deploy/aws/rendered/. Needs the pipeline secrets to exist (../create-secrets.sh) before the pipelines start."
  type        = bool
  default     = true
}

variable "pipeline_state" {
  description = "Desired state of every pipeline: running or stopped."
  type        = string
  default     = "running"

  validation {
    condition     = contains(["running", "stopped"], var.pipeline_state)
    error_message = "pipeline_state must be running or stopped."
  }
}

variable "pipeline_compute_units" {
  description = "Compute units per pipeline. 1 compute unit = 0.1 CPU and 400 MB, sized at about 1 MB/s. Allowed: 1-15, 33, 72."
  type        = map(number)
  default = {
    "cdc-aurora"       = 2
    "apply-tidb"       = 2
    "msk-ingest"       = 1
    "fanout-reporting" = 2
    "legacy-producer"  = 1
  }

  validation {
    condition = alltrue([
      for v in values(var.pipeline_compute_units) : (v >= 1 && v <= 15 && floor(v) == v) || v == 33 || v == 72
    ])
    error_message = "Each compute unit value must be a whole number from 1 to 15, or 33, or 72."
  }
}
