variable "region" {
  type    = string
  default = "us-east-2"
}

variable "name" {
  description = "Prefix for every resource."
  type        = string
  default     = "tidb-cdc-demo"
}

variable "owner" {
  description = "Tag: who to ask before deleting anything."
  type        = string
}

variable "ttl" {
  description = "Tag: when this stack may be torn down (date or hours)."
  type        = string
  default     = "72h"
}

variable "admin_cidr" {
  description = "Only this CIDR may SSH to the host (your public IP /32). Grafana and Console are reached through an SSH tunnel."
  type        = string
}

variable "ssh_public_key_path" {
  type    = string
  default = "~/.ssh/tidb-cdc-demo.pub"
}

variable "vpc_cidr" {
  type    = string
  default = "10.60.0.0/16"
}

variable "host_instance_type" {
  description = "Runs Redpanda (3 brokers), TiDB/TiKV/PD/TiCDC, the Connect pipelines, reporting PostgreSQL and observability."
  type        = string
  default     = "m7g.4xlarge"
}

variable "aurora_engine_version" {
  type    = string
  default = "17.12"
}

variable "aurora_instance_class" {
  type    = string
  default = "db.r7g.large"
}

variable "msk_kafka_version" {
  type    = string
  default = "3.9.x"
}

variable "msk_broker_instance_type" {
  type    = string
  default = "kafka.t3.small"
}

variable "byoc_network_id" {
  description = "Optional. The Redpanda Cloud network ID (deploy/byoc.sh info, or Redpanda Cloud, Networks) of a BYOC cluster in this account and region. When set, its VPC is peered with this one and Aurora, MSK, TiDB and reporting PostgreSQL accept connections from it, so the cluster's managed pipelines can reach them (docs/DEPLOY.md)."
  type        = string
  default     = ""
}

variable "byoc_cluster_id" {
  description = "Optional. The Redpanda Cloud ID of that BYOC cluster (Redpanda Cloud, cluster overview). Not used by any resource: deploy/byoc.sh reads it from the byoc_cluster_id output."
  type        = string
  default     = ""
}
