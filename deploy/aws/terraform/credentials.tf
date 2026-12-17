# Application credentials. Passwords are generated here (letters and digits
# only, so they are safe inside DSNs and URLs), kept in Terraform state, and
# published to two places:
#   - AWS Secrets Manager, where the demo host reads them to create the
#     database users (host/bootstrap-data.sh);
#   - the Redpanda Cloud secrets store, as ${secrets.NAME} for pipelines
#     (../create-secrets.sh reads output.pipeline_secrets).
# Keep the state file private: it holds these values. Use a remote backend
# with encryption for anything beyond a demo.

resource "random_password" "app" {
  for_each = toset(["cdc_reader", "reporting_writer", "tidb_connect", "tidb_root"])

  length  = 32
  special = false
}

resource "aws_secretsmanager_secret" "app" {
  name_prefix             = "${local.name}/app-credentials-"
  description             = "Database users created by the demo host for Redpanda Connect pipelines"
  recovery_window_in_days = 0
}

resource "aws_secretsmanager_secret_version" "app" {
  secret_id = aws_secretsmanager_secret.app.id
  secret_string = jsonencode({
    cdc_reader_password       = random_password.app["cdc_reader"].result
    reporting_writer_password = random_password.app["reporting_writer"].result
    tidb_connect_password     = random_password.app["tidb_connect"].result
    tidb_root_password        = random_password.app["tidb_root"].result
    # tidb_cloud mode: the host loads the TiDB schema with these.
    tidb_cloud_user     = var.tidb_cloud_user
    tidb_cloud_password = var.tidb_cloud_password
  })
}

locals {
  aurora_dsn = format(
    "postgres://cdc_reader:%s@%s:%d/ledger?sslmode=require",
    random_password.app["cdc_reader"].result, aws_rds_cluster.aurora.endpoint, aws_rds_cluster.aurora.port,
  )

  reporting_dsn = format(
    "postgres://reporting_writer:%s@%s:%d/analytics?sslmode=require",
    random_password.app["reporting_writer"].result, aws_db_instance.reporting.address, aws_db_instance.reporting.port,
  )

  # Same driver parameters as the local stack (docker-compose.yml TIDB_DSN).
  # apply-tidb sends each batch as one multi-statement round trip, so
  # multiStatements=true is required; interpolateParams=true makes the
  # driver interpolate every placeholder client-side.
  tidb_dsn_params = "interpolateParams=true&multiStatements=true&time_zone=%27%2B00%3A00%27&maxAllowedPacket=67108864"
  tidb_dsn = (
    var.tidb_mode == "ec2"
    ? format(
      "connect_writer:%s@tcp(%s:%d)/ledger?%s",
      random_password.app["tidb_connect"].result, aws_instance.host.private_ip, var.tidb_port, local.tidb_dsn_params,
    )
    : format(
      "%s:%s@tcp(%s:%d)/ledger?%s%s",
      var.tidb_cloud_user, var.tidb_cloud_password, var.tidb_host, var.tidb_port, local.tidb_dsn_params,
      var.tidb_cloud_dsn_params == "" ? "" : "&${var.tidb_cloud_dsn_params}",
    )
  )
}
