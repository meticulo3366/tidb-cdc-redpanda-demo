# Redpanda Connect pipelines on the BYOC cluster, one per source or target
# (DESIGN.md), never one per table. The YAML comes from deploy/aws/rendered/,
# written by ../render-pipelines.sh from connect/ and connect/generated/.
#
# file() does not interpolate, so ${secrets.NAME}, ${REDPANDA_BROKERS} and
# Bloblang ${! ... } reach Redpanda Connect unchanged. The secrets must
# exist in the cluster's secrets store before a pipeline starts
# (../create-secrets.sh); redpanda_secret is not used because its
# secret_data is write-only, which needs Terraform 1.11+.

locals {
  pipeline_catalog = {
    "cdc-aurora" = {
      enabled     = true
      description = "Aurora PostgreSQL logical replication to aurora.ledger.<table>, keyed by primary key"
    }
    "apply-tidb" = {
      enabled     = true
      description = "aurora.ledger.* to TiDB: ordered, batched upsert and delete by primary key"
    }
    "msk-ingest" = {
      enabled     = var.enable_msk
      description = "Amazon MSK (mutual TLS) payments.card-authorizations to TiDB card_authorizations"
    }
    "fanout-reporting" = {
      enabled     = true
      description = "tidb.ledger.* (TiCDC canal-json) to reporting PostgreSQL with PII masking"
    }
    "legacy-producer" = {
      enabled     = var.enable_msk && var.deploy_legacy_producer
      description = "Load only: card authorization events to Amazon MSK over mutual TLS"
    }
  }

  pipelines = {
    for name, p in local.pipeline_catalog : name => merge(p, {
      path = "${local.rendered_dir}/${name}.yaml"
      cu   = lookup(var.pipeline_compute_units, name, 1)
    }) if var.deploy_pipelines && p.enabled
  }
}

resource "redpanda_pipeline" "this" {
  for_each = local.pipelines

  cluster_api_url = local.cluster_api_url
  display_name    = each.key
  description     = each.value.description
  config_yaml     = fileexists(each.value.path) ? file(each.value.path) : ""
  state           = var.pipeline_state
  allow_deletion  = var.redpanda_allow_deletion

  # 1 compute unit = 0.1 CPU (100m) and 400 MB (400M).
  resources = {
    cpu_shares    = "${each.value.cu * 100}m"
    memory_shares = "${each.value.cu * 400}M"
  }

  tags = local.tags

  depends_on = [
    redpanda_topic.this,
    redpanda_acl.this,
    aws_route.redpanda_to_app,
    aws_route.app_to_redpanda,
  ]

  lifecycle {
    precondition {
      condition     = fileexists(each.value.path)
      error_message = "Missing ${each.value.path}. Run make render (deploy/aws/render-pipelines.sh) first."
    }
  }
}
