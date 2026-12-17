# Aurora PostgreSQL: the source ledger database (DESIGN.md "aurora").
# Logical replication is on through the cluster parameter group. The master
# password is generated and stored by RDS in AWS Secrets Manager
# (manage_master_user_password), so it never appears in this configuration.

data "aws_rds_engine_version" "aurora" {
  engine  = "aurora-postgresql"
  version = var.aurora_postgres_major
  latest  = true
}

resource "aws_db_subnet_group" "data" {
  name       = "${local.name}-data"
  subnet_ids = local.private_subnet_ids

  tags = { Name = "${local.name}-data" }
}

resource "aws_security_group" "aurora" {
  name        = "${local.name}-aurora"
  description = "Aurora PostgreSQL: 5432 from the app VPC and the Redpanda network"
  vpc_id      = aws_vpc.app.id

  ingress {
    description = "PostgreSQL from the TiDB host and Connect pipelines"
    from_port   = 5432
    to_port     = 5432
    protocol    = "tcp"
    cidr_blocks = local.data_client_cidrs
  }

  egress {
    description = "Responses and AWS APIs"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = { Name = "${local.name}-aurora" }
}

resource "aws_rds_cluster_parameter_group" "aurora" {
  name_prefix = "${local.name}-aurora-"
  family      = data.aws_rds_engine_version.aurora.parameter_group_family
  description = "Logical replication for Redpanda Connect postgres_cdc"

  # Static parameter: applies at first boot of a new cluster, or after a
  # reboot of the writer on an existing one.
  parameter {
    name         = "rds.logical_replication"
    value        = "1"
    apply_method = "pending-reboot"
  }

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_rds_cluster" "aurora" {
  cluster_identifier = "${local.name}-aurora"
  engine             = "aurora-postgresql"
  engine_version     = data.aws_rds_engine_version.aurora.version_actual
  database_name      = "ledger"
  master_username    = "ledger_admin"

  manage_master_user_password = true

  db_subnet_group_name            = aws_db_subnet_group.data.name
  vpc_security_group_ids          = [aws_security_group.aurora.id]
  db_cluster_parameter_group_name = aws_rds_cluster_parameter_group.aurora.name

  storage_encrypted       = true
  backup_retention_period = 1
  deletion_protection     = false
  skip_final_snapshot     = true
  apply_immediately       = true

  tags = { Name = "${local.name}-aurora" }
}

resource "aws_rds_cluster_instance" "aurora" {
  count = var.aurora_instance_count

  identifier           = "${local.name}-aurora-${count.index}"
  cluster_identifier   = aws_rds_cluster.aurora.id
  engine               = aws_rds_cluster.aurora.engine
  engine_version       = aws_rds_cluster.aurora.engine_version
  instance_class       = var.aurora_instance_class
  db_subnet_group_name = aws_db_subnet_group.data.name
  publicly_accessible  = false
  apply_immediately    = true

  tags = { Name = "${local.name}-aurora-${count.index}" }
}
