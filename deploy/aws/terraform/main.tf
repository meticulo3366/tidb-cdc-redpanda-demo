# Providers, shared names, tags and the values several files use.
#
# Credentials (none are stored in this configuration):
#   AWS:      the standard AWS provider chain. The Redpanda provider also
#             runs the BYOC agent with AWS credentials and reads them from
#             AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN;
#             with SSO, export them first (the Makefile does this).
#   Redpanda: REDPANDA_CLIENT_ID and REDPANDA_CLIENT_SECRET of a Redpanda
#             Cloud service account.

provider "aws" {
  region = var.region

  default_tags {
    tags = local.tags
  }
}

provider "redpanda" {}

data "aws_caller_identity" "current" {}

data "aws_partition" "current" {}

locals {
  name = var.name_prefix

  # Every AWS resource carries these through default_tags; the Redpanda
  # cluster passes them to the cloud resources it creates.
  tags = {
    owner   = var.owner
    purpose = "tidb-cdc-demo"
    ttl     = var.ttl
  }

  repo_root    = abspath("${path.module}/../../..")
  rendered_dir = abspath("${path.module}/../rendered")

  # Tables from DESIGN.md. card_authorizations exists in TiDB and reporting
  # only (it arrives from MSK), so it has no aurora.ledger topic.
  aurora_tables = ["customers", "accounts", "transactions", "ledger_entries", "risk_scores"]
  tidb_tables   = concat(local.aurora_tables, ["card_authorizations"])
  scale_tables  = [for i in range(1, var.scale_tables + 1) : format("evt_%04d", i)]

  topics = merge(
    { for t in local.aurora_tables : "aurora.ledger.${t}" => var.core_partitions },
    { for t in local.tidb_tables : "tidb.ledger.${t}" => var.core_partitions },
    { for t in local.scale_tables : "aurora.ledger.${t}" => 1 },
    { for t in local.scale_tables : "tidb.ledger.${t}" => 1 },
    { "tidb.ledger._default" = 1 },
  )

  # Ports the Connect pipelines open towards the app VPC.
  pipeline_ports = {
    postgres = 5432
    tidb     = var.tidb_port
    msk_tls  = 9094
  }
}
