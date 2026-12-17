# TiDB and the demo host.
#
# tidb_mode = "ec2" (default): one EC2 host in the app VPC runs PD, TiKV,
#   TiDB and TiCDC (single replica) with docker compose, loads the demo
#   schemas and seed data, and creates the TiCDC changefeed to the Redpanda
#   BYOC cluster once the cluster is reachable over the VPC peering.
# tidb_mode = "tidb_cloud": TiDB Cloud Dedicated provides TiDB and its
#   changefeed. The same host, smaller, only loads schemas and seed data.
#   Set tidb_host (and optionally tidb_cloud_endpoint_service_name to create
#   the PrivateLink interface endpoint here); create the Kafka changefeed in
#   the TiDB Cloud console (docs/AWS.md).
#
# Access is through SSM Session Manager; the host has no public IP and no
# SSH ingress.

locals {
  host_is_tidb       = var.tidb_mode == "ec2"
  host_instance_type = local.host_is_tidb ? var.tidb_instance_type : var.runner_instance_type

  # Files the host needs: its own scripts (deploy/aws/host) and, read-only,
  # the shared schema, seed, load and TiDB/TiCDC config files of the demo.
  # Missing files are simply not uploaded; the host scripts skip them.
  host_files = {
    for f in fileset("${path.module}/../host", "*") : "host/${f}" => abspath("${path.module}/../host/${f}")
  }
  repo_files = {
    for f in setunion(
      fileset(local.repo_root, "sql/**/*.sql"),
      fileset(local.repo_root, "load/*"),
      fileset(local.repo_root, "config/tidb/*.toml"),
      fileset(local.repo_root, "config/ticdc/*.toml"),
      fileset(local.repo_root, "config/generated/*.sql"),
    ) : "repo/${f}" => "${local.repo_root}/${f}"
  }
  artifact_files = merge(local.host_files, local.repo_files)

  # docker compose v2 plugin for Amazon Linux 2023 (not packaged there).
  compose_version = "v5.8.1"
  compose_sha256  = "cf2713394ca63900da5d00e0be12045634cea93a504e1ab2f2ae24eed7f2d359"
}

data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

# ---------------------------------------------------------------- artifacts

resource "aws_s3_bucket" "artifacts" {
  bucket        = "${local.name}-artifacts-${data.aws_caller_identity.current.account_id}-${var.region}"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "artifacts" {
  bucket                  = aws_s3_bucket.artifacts.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "artifacts" {
  bucket = aws_s3_bucket.artifacts.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_object" "artifacts" {
  for_each = local.artifact_files

  bucket = aws_s3_bucket.artifacts.id
  key    = each.key
  source = each.value
  etag   = filemd5(each.value)
}

# ---------------------------------------------------------------- IAM

resource "aws_iam_role" "host" {
  name_prefix = "${local.name}-host-"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "ec2.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "host_ssm" {
  role       = aws_iam_role.host.name
  policy_arn = "arn:${data.aws_partition.current.partition}:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_role_policy" "host" {
  name = "demo-host"
  role = aws_iam_role.host.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "ReadDemoSecrets"
        Effect = "Allow"
        Action = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
        Resource = [
          aws_secretsmanager_secret.app.arn,
          aws_secretsmanager_secret.ticdc_sink.arn,
          aws_rds_cluster.aurora.master_user_secret[0].secret_arn,
          aws_db_instance.reporting.master_user_secret[0].secret_arn,
        ]
      },
      {
        Sid      = "ListArtifacts"
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = [aws_s3_bucket.artifacts.arn]
      },
      {
        Sid      = "ReadArtifacts"
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = ["${aws_s3_bucket.artifacts.arn}/*"]
      },
    ]
  })
}

resource "aws_iam_instance_profile" "host" {
  name_prefix = "${local.name}-host-"
  role        = aws_iam_role.host.name
}

# ---------------------------------------------------------------- host

resource "aws_security_group" "host" {
  name        = "${local.name}-host"
  description = "Demo host: TiDB SQL from the app VPC and the Redpanda network"
  vpc_id      = aws_vpc.app.id

  dynamic "ingress" {
    for_each = local.host_is_tidb ? [1] : []
    content {
      description = "TiDB SQL from Connect pipelines (apply-tidb, msk-ingest)"
      from_port   = var.tidb_port
      to_port     = var.tidb_port
      protocol    = "tcp"
      cidr_blocks = local.data_client_cidrs
    }
  }

  egress {
    description = "Package and image downloads, AWS APIs, databases, Redpanda brokers"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = { Name = "${local.name}-host" }
}

resource "aws_instance" "host" {
  ami                    = data.aws_ssm_parameter.al2023.value
  instance_type          = local.host_instance_type
  subnet_id              = aws_subnet.private[var.zone_ids[0]].id
  vpc_security_group_ids = [aws_security_group.host.id]
  iam_instance_profile   = aws_iam_instance_profile.host.name

  associate_public_ip_address = false

  metadata_options {
    http_tokens   = "required"
    http_endpoint = "enabled"
  }

  root_block_device {
    volume_type = "gp3"
    volume_size = local.host_is_tidb ? var.tidb_volume_gb : 30
    encrypted   = true
  }

  user_data = templatefile("${path.module}/templates/host-user-data.sh.tftpl", {
    region                      = var.region
    bucket                      = aws_s3_bucket.artifacts.id
    tidb_mode                   = var.tidb_mode
    tidb_version                = var.tidb_version
    tidb_host                   = var.tidb_host
    tidb_port                   = var.tidb_port
    compose_version             = local.compose_version
    compose_sha256              = local.compose_sha256
    app_secret_arn              = aws_secretsmanager_secret.app.arn
    ticdc_sink_secret_arn       = aws_secretsmanager_secret.ticdc_sink.arn
    aurora_endpoint             = aws_rds_cluster.aurora.endpoint
    aurora_master_secret_arn    = aws_rds_cluster.aurora.master_user_secret[0].secret_arn
    reporting_endpoint          = aws_db_instance.reporting.address
    reporting_master_secret_arn = aws_db_instance.reporting.master_user_secret[0].secret_arn
    seed_customers              = var.seed_customers
    seed_accounts               = var.seed_accounts
    seed_transactions           = var.seed_transactions
    scale_tables                = var.scale_tables
  })
  user_data_replace_on_change = false

  tags = { Name = "${local.name}-${local.host_is_tidb ? "tidb" : "runner"}" }

  # The host loads schemas into Aurora and reporting at first boot.
  depends_on = [
    aws_s3_object.artifacts,
    aws_rds_cluster_instance.aurora,
    aws_db_instance.reporting,
    aws_iam_role_policy.host,
    aws_route_table_association.private,
  ]

  lifecycle {
    precondition {
      condition     = local.host_is_tidb || var.tidb_host != ""
      error_message = "tidb_mode = \"tidb_cloud\" needs tidb_host (and tidb_cloud_user / tidb_cloud_password)."
    }
  }
}

# ---------------------------------------------------------------- TiCDC sink (ec2 mode)

# Where the host's changefeed script finds the Redpanda seed brokers and the
# ticdc SCRAM credentials. Written once the cluster exists; the host polls it.
resource "aws_secretsmanager_secret" "ticdc_sink" {
  name_prefix             = "${local.name}/ticdc-sink-"
  description             = "Redpanda BYOC seed brokers and SCRAM user for the TiCDC changefeed"
  recovery_window_in_days = 0
}

resource "aws_secretsmanager_secret_version" "ticdc_sink" {
  secret_id = aws_secretsmanager_secret.ticdc_sink.id
  secret_string = jsonencode({
    seed_brokers   = local.redpanda_seed_brokers
    sasl_mechanism = "scram-sha-256"
    sasl_user      = redpanda_user.this["ticdc"].name
    sasl_password  = random_password.redpanda["ticdc"].result
  })
}

# ---------------------------------------------------------------- TiDB Cloud PrivateLink (tidb_cloud mode)

resource "aws_security_group" "tidb_cloud_endpoint" {
  count = var.tidb_mode == "tidb_cloud" && var.tidb_cloud_endpoint_service_name != "" ? 1 : 0

  name        = "${local.name}-tidb-cloud-endpoint"
  description = "TiDB Cloud Dedicated private endpoint: SQL from the app VPC and the Redpanda network"
  vpc_id      = aws_vpc.app.id

  ingress {
    description = "TiDB SQL"
    from_port   = var.tidb_port
    to_port     = var.tidb_port
    protocol    = "tcp"
    cidr_blocks = local.data_client_cidrs
  }

  tags = { Name = "${local.name}-tidb-cloud-endpoint" }
}

resource "aws_vpc_endpoint" "tidb_cloud" {
  count = length(aws_security_group.tidb_cloud_endpoint)

  vpc_id             = aws_vpc.app.id
  service_name       = var.tidb_cloud_endpoint_service_name
  vpc_endpoint_type  = "Interface"
  subnet_ids         = local.private_subnet_ids
  security_group_ids = [aws_security_group.tidb_cloud_endpoint[0].id]
  # TiDB Cloud's setup asks for private DNS. That name resolves only inside
  # this VPC: pipelines in the peered Redpanda VPC need a Route 53 private
  # hosted zone for the same name associated with that VPC (docs/AWS.md).
  private_dns_enabled = true

  tags = { Name = "${local.name}-tidb-cloud" }
}
