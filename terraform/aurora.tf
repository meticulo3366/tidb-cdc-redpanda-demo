resource "random_password" "aurora_admin" {
  length  = 32
  special = false
}

resource "random_password" "cdc" {
  length  = 32
  special = false
}

resource "aws_db_subnet_group" "aurora" {
  name       = "${var.name}-aurora"
  subnet_ids = aws_subnet.private[*].id
}

# Logical replication for Redpanda Connect postgres_cdc. Set at creation, so
# no writer reboot is needed.
resource "aws_rds_cluster_parameter_group" "aurora" {
  name   = "${var.name}-aurora-pg17"
  family = "aurora-postgresql17"
  parameter {
    name         = "rds.logical_replication"
    value        = "1"
    apply_method = "pending-reboot"
  }
  parameter {
    name         = "max_replication_slots"
    value        = "20"
    apply_method = "pending-reboot"
  }
  parameter {
    name         = "max_wal_senders"
    value        = "20"
    apply_method = "pending-reboot"
  }
}

resource "aws_rds_cluster" "aurora" {
  cluster_identifier              = "${var.name}-aurora"
  engine                          = "aurora-postgresql"
  engine_version                  = var.aurora_engine_version
  database_name                   = "ledger"
  master_username                 = "ledger_admin"
  master_password                 = random_password.aurora_admin.result
  db_subnet_group_name            = aws_db_subnet_group.aurora.name
  vpc_security_group_ids          = [aws_security_group.aurora.id]
  db_cluster_parameter_group_name = aws_rds_cluster_parameter_group.aurora.name
  storage_encrypted               = true
  skip_final_snapshot             = true
  deletion_protection             = false
  backup_retention_period         = 1
}

resource "aws_rds_cluster_instance" "writer" {
  identifier          = "${var.name}-aurora-writer"
  cluster_identifier  = aws_rds_cluster.aurora.id
  engine              = aws_rds_cluster.aurora.engine
  engine_version      = aws_rds_cluster.aurora.engine_version
  instance_class      = var.aurora_instance_class
  publicly_accessible = false
}
