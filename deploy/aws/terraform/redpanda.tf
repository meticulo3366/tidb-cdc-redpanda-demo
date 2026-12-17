# Redpanda BYOC: the cluster's data plane (brokers, Connect pipelines) runs
# in this AWS account, in a VPC the Redpanda agent creates from
# redpanda_cidr. Redpanda operates it from the Redpanda Cloud control plane.
#
# Creating the cluster runs the BYOC agent with the AWS credentials in the
# environment (see main.tf). The alternative, redpanda_cloud_provider_access
# with an IAM role Redpanda assumes, needs no local AWS credentials; see
# docs/AWS.md.

data "redpanda_throughput_tiers" "aws" {
  cloud_provider = "aws"
}

resource "redpanda_resource_group" "this" {
  name = "${local.name}-demo"
}

resource "redpanda_network" "this" {
  name              = "${local.name}-network"
  resource_group_id = redpanda_resource_group.this.id
  cloud_provider    = "aws"
  region            = var.region
  cluster_type      = "byoc"
  cidr_block        = var.redpanda_cidr

  timeouts = {
    create = "30m"
    delete = "30m"
  }
}

resource "redpanda_cluster" "this" {
  name              = "${local.name}-byoc"
  resource_group_id = redpanda_resource_group.this.id
  network_id        = redpanda_network.this.id
  cloud_provider    = redpanda_network.this.cloud_provider
  region            = redpanda_network.this.region
  cluster_type      = redpanda_network.this.cluster_type
  zones             = var.zone_ids
  throughput_tier   = var.throughput_tier
  redpanda_version  = var.redpanda_version

  # Brokers listen on private addresses only. The API Gateway (Console and
  # Data Plane API) stays reachable for Terraform unless set to PRIVATE.
  connection_type    = "private"
  api_gateway_access = var.redpanda_api_gateway_access

  # Outbound destinations Connect pipelines may open. A peered VPC needs no
  # entry (only a route); see var.connect_egress_allowlist. At most 16 rules.
  redpanda_connect = var.connect_egress_allowlist ? {
    allowed_destination_cidr_ports = [
      for p in sort(distinct(values(local.pipeline_ports))) : {
        cidr       = var.app_vpc_cidr
        port_start = tonumber(p)
      }
    ]
  } : null

  tags           = local.tags
  allow_deletion = var.redpanda_allow_deletion

  timeouts = {
    create = "120m"
    update = "60m"
    delete = "90m"
  }

  lifecycle {
    precondition {
      condition     = contains([for t in data.redpanda_throughput_tiers.aws.throughput_tiers : t.name], var.throughput_tier)
      error_message = "throughput_tier is not an AWS tier this Redpanda organization offers. Valid names: ${join(", ", [for t in data.redpanda_throughput_tiers.aws.throughput_tiers : t.name])}."
    }
  }
}

locals {
  cluster_api_url = redpanda_cluster.this.cluster_api_url

  # Bootstrap servers for clients outside Redpanda Cloud (TiCDC). Pipelines
  # inside the cluster use the ${REDPANDA_BROKERS} contextual variable.
  redpanda_seed_brokers = join(",", try(redpanda_cluster.this.kafka_api.seed_brokers, []))
}

# ---------------------------------------------------------------- topics

# Every topic is created explicitly (DESIGN.md): TiCDC v8.5.8 cannot create
# topics on Redpanda, and explicit partition counts are how production runs.
resource "redpanda_topic" "this" {
  for_each = local.topics

  name               = each.key
  partition_count    = each.value
  replication_factor = 3
  cluster_api_url    = local.cluster_api_url
  allow_deletion     = var.redpanda_allow_deletion

  configuration = {
    "cleanup.policy"    = "delete"
    "max.message.bytes" = "4194304"
    "retention.ms"      = tostring(var.topic_retention_ms)
  }
}

# ---------------------------------------------------------------- users and ACLs

# One SCRAM user per Kafka client, least privilege. msk-ingest and
# legacy-producer touch MSK only, so they have no Redpanda user.
locals {
  redpanda_principals = {
    "cdc-aurora" = {
      acls = [
        { type = "TOPIC", name = "aurora.ledger.", pattern = "PREFIXED", ops = ["WRITE", "DESCRIBE"] },
        { type = "CLUSTER", name = "kafka-cluster", pattern = "LITERAL", ops = ["IDEMPOTENT_WRITE"] },
      ]
    }
    "apply-tidb" = {
      acls = [
        { type = "TOPIC", name = "aurora.ledger.", pattern = "PREFIXED", ops = ["READ", "DESCRIBE"] },
        { type = "GROUP", name = "apply-tidb", pattern = "PREFIXED", ops = ["READ", "DESCRIBE"] },
      ]
    }
    "fanout-reporting" = {
      acls = [
        { type = "TOPIC", name = "tidb.ledger.", pattern = "PREFIXED", ops = ["READ", "DESCRIBE"] },
        { type = "GROUP", name = "fanout-reporting", pattern = "PREFIXED", ops = ["READ", "DESCRIBE"] },
      ]
    }
    # TiCDC (self-managed on the host, or a TiDB Cloud changefeed).
    "ticdc" = {
      acls = [
        { type = "TOPIC", name = "tidb.ledger.", pattern = "PREFIXED", ops = ["WRITE", "DESCRIBE", "DESCRIBE_CONFIGS", "CREATE"] },
        { type = "CLUSTER", name = "kafka-cluster", pattern = "LITERAL", ops = ["DESCRIBE", "DESCRIBE_CONFIGS"] },
      ]
    }
  }

  redpanda_acls = merge([
    for user, p in local.redpanda_principals : merge([
      for a in p.acls : {
        for op in a.ops : "${user}/${a.type}/${a.name}/${op}" => {
          user    = user
          type    = a.type
          name    = a.name
          pattern = a.pattern
          op      = op
        }
      }
    ]...)
  ]...)
}

resource "random_password" "redpanda" {
  for_each = local.redpanda_principals

  length  = 32
  special = false
}

# password (not password_wo): write-only attributes need Terraform 1.11+.
# The provider warns that password is deprecated; the value is in state.
resource "redpanda_user" "this" {
  for_each = local.redpanda_principals

  name            = each.key
  password        = random_password.redpanda[each.key].result
  mechanism       = "scram-sha-256"
  cluster_api_url = local.cluster_api_url
  allow_deletion  = var.redpanda_allow_deletion
}

resource "redpanda_acl" "this" {
  for_each = local.redpanda_acls

  principal             = "User:${redpanda_user.this[each.value.user].name}"
  resource_type         = each.value.type
  resource_name         = each.value.name
  resource_pattern_type = each.value.pattern
  operation             = each.value.op
  permission_type       = "ALLOW"
  host                  = "*"
  cluster_api_url       = local.cluster_api_url
  allow_deletion        = var.redpanda_allow_deletion
}
