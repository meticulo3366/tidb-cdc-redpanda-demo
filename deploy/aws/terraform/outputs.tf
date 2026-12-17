# Endpoints and identifiers. Sensitive outputs are read by scripts only:
# terraform output -json pipeline_secrets | ../create-secrets.sh

output "app_vpc_id" {
  description = "Application VPC."
  value       = aws_vpc.app.id
}

output "aurora_endpoint" {
  description = "Aurora PostgreSQL writer endpoint (database ledger)."
  value       = "${aws_rds_cluster.aurora.endpoint}:${aws_rds_cluster.aurora.port}"
}

output "aurora_engine_version" {
  description = "Aurora PostgreSQL version selected at plan time."
  value       = aws_rds_cluster.aurora.engine_version_actual
}

output "aurora_master_secret_arn" {
  description = "Secrets Manager secret RDS manages for the Aurora master user."
  value       = aws_rds_cluster.aurora.master_user_secret[0].secret_arn
}

output "reporting_endpoint" {
  description = "Reporting PostgreSQL endpoint (database analytics, schema ledger)."
  value       = "${aws_db_instance.reporting.address}:${aws_db_instance.reporting.port}"
}

output "tidb_endpoint" {
  description = "TiDB SQL endpoint the pipelines write to."
  value       = var.tidb_mode == "ec2" ? "${aws_instance.host.private_ip}:${var.tidb_port}" : "${var.tidb_host}:${var.tidb_port}"
}

output "host_instance_id" {
  description = "Demo host; connect with: aws ssm start-session --target <id>."
  value       = aws_instance.host.id
}

output "msk_bootstrap_brokers_tls" {
  description = "MSK TLS bootstrap brokers (port 9094), when enable_msk is true."
  value       = var.enable_msk ? aws_msk_cluster.msk[0].bootstrap_brokers_tls : null
}

output "redpanda_cluster_id" {
  description = "Redpanda BYOC cluster ID."
  value       = redpanda_cluster.this.id
}

output "redpanda_network_id" {
  description = "Redpanda network ID; its VPC is tagged Name=network-<id>."
  value       = redpanda_network.this.id
}

output "redpanda_vpc_id" {
  description = "Redpanda BYOC VPC, once peering is enabled."
  value       = var.enable_byoc_peering ? data.aws_vpc.redpanda[0].id : null
}

output "vpc_peering_connection_id" {
  description = "Peering between the Redpanda VPC and the app VPC."
  value       = var.enable_byoc_peering ? aws_vpc_peering_connection.redpanda[0].id : null
}

output "redpanda_cluster_api_url" {
  description = "Data Plane API URL (topics, users, ACLs, pipelines, secrets)."
  value       = redpanda_cluster.this.cluster_api_url
}

output "redpanda_console_url" {
  description = "Redpanda Console for the cluster."
  value       = try(redpanda_cluster.this.redpanda_console.url, null)
}

output "redpanda_seed_brokers" {
  description = "Kafka bootstrap servers (private addresses, reachable over the peering)."
  value       = local.redpanda_seed_brokers
}

output "redpanda_connect_version" {
  description = "Redpanda Connect engine version on the cluster."
  value       = try(redpanda_cluster.this.redpanda_connect.version, null)
}

output "pipelines" {
  description = "Pipeline IDs and states."
  value = {
    for k, p in redpanda_pipeline.this : k => {
      id    = p.id
      state = p.state
      error = try(p.status.error, null)
    }
  }
}

output "artifacts_bucket" {
  description = "S3 bucket holding the host scripts and shared demo SQL."
  value       = aws_s3_bucket.artifacts.id
}

# Every ${secrets.NAME} the rendered pipelines reference. Secret names must
# match ^[A-Z][A-Z0-9_]*$.
output "pipeline_secrets" {
  description = "Values for the Redpanda Cloud secrets store, read by ../create-secrets.sh."
  sensitive   = true
  value = merge(
    {
      AURORA_DSN    = local.aurora_dsn
      TIDB_DSN      = local.tidb_dsn
      REPORTING_DSN = local.reporting_dsn
    },
    var.enable_msk ? {
      MSK_BROKERS         = aws_msk_cluster.msk[0].bootstrap_brokers_tls
      MSK_CLIENT_CERT_PEM = "${trimspace(aws_acmpca_certificate.msk_client[0].certificate)}\n${trimspace(aws_acmpca_certificate.msk_client[0].certificate_chain)}\n"
      MSK_CLIENT_KEY_PEM  = tls_private_key.msk_client[0].private_key_pem_pkcs8
    } : {},
    merge([
      for user in keys(local.redpanda_principals) : {
        "RP_USER_${upper(replace(user, "-", "_"))}"     = redpanda_user.this[user].name
        "RP_PASSWORD_${upper(replace(user, "-", "_"))}" = random_password.redpanda[user].result
      } if user != "ticdc"
    ]...),
  )
}

output "ticdc_kafka_credentials" {
  description = "SCRAM user for a TiCDC or TiDB Cloud changefeed sink."
  sensitive   = true
  value = {
    bootstrap_servers = local.redpanda_seed_brokers
    sasl_mechanism    = "SCRAM-SHA-256"
    username          = redpanda_user.this["ticdc"].name
    password          = random_password.redpanda["ticdc"].result
    tls               = true
  }
}
