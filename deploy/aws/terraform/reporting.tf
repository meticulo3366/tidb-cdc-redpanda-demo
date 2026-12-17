# Reporting database: RDS for PostgreSQL, the downstream analytics target
# (DESIGN.md "reporting": database analytics, schema ledger). Stand-in for a
# Redshift or Postgres analytics store.

data "aws_rds_engine_version" "reporting" {
  engine  = "postgres"
  version = var.reporting_postgres_major
  latest  = true
}

resource "aws_security_group" "reporting" {
  name        = "${local.name}-reporting"
  description = "Reporting PostgreSQL: 5432 from the app VPC and the Redpanda network"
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

  tags = { Name = "${local.name}-reporting" }
}

resource "aws_db_instance" "reporting" {
  identifier     = "${local.name}-reporting"
  engine         = "postgres"
  engine_version = data.aws_rds_engine_version.reporting.version_actual
  instance_class = var.reporting_instance_class

  allocated_storage = var.reporting_storage_gb
  storage_type      = "gp3"
  storage_encrypted = true

  db_name                     = "analytics"
  username                    = "reporting_admin"
  manage_master_user_password = true

  db_subnet_group_name   = aws_db_subnet_group.data.name
  vpc_security_group_ids = [aws_security_group.reporting.id]
  publicly_accessible    = false
  multi_az               = false

  backup_retention_period = 1
  deletion_protection     = false
  skip_final_snapshot     = true
  apply_immediately       = true

  tags = { Name = "${local.name}-reporting" }
}
