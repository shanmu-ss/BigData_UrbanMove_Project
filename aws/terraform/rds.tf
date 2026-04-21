# ============================================================
#  Amazon RDS — PostgreSQL 15
# ============================================================

resource "aws_db_subnet_group" "postgres" {
  name       = "${local.name_prefix}-db-subnet"
  subnet_ids = aws_subnet.private[*].id
  tags       = { Name = "${local.name_prefix}-db-subnet-group" }
}

resource "aws_db_parameter_group" "postgres" {
  name   = "${local.name_prefix}-pg15"
  family = "postgres15"

  parameter {
    name  = "shared_preload_libraries"
    value = "pg_stat_statements"
  }
  parameter {
    name  = "log_connections"
    value = "1"
  }
  parameter {
    name  = "log_min_duration_statement"
    value = "1000"
  }

  tags = { Name = "${local.name_prefix}-pg15-params" }
}

resource "aws_db_instance" "postgres" {
  identifier              = "${local.name_prefix}-postgres"
  engine                  = "postgres"
  engine_version          = "15"
  instance_class          = var.db_instance_class
  allocated_storage       = 20
  max_allocated_storage   = 100
  storage_type            = "gp3"
  storage_encrypted       = true

  db_name  = var.db_name
  username = var.db_username
  password = random_password.db.result

  db_subnet_group_name   = aws_db_subnet_group.postgres.name
  vpc_security_group_ids = [aws_security_group.rds.id]
  parameter_group_name   = aws_db_parameter_group.postgres.name

  # ── Disaster Recovery ──────────────────────────────────────────────────────
  # NOTE: Free-tier AWS accounts do not support backup_retention_period > 0.
  # In a paid account, set this to 7 for 7-day automated backup window.
  backup_retention_period = 0                        # free-tier: automated RDS snapshots not available
  backup_window           = "02:00-03:00"            # kept for paid-account upgrade path
  maintenance_window      = "Mon:04:00-Mon:05:00"    # patching after backup window

  skip_final_snapshot         = true                 # free-tier: skip final snapshot on destroy
  deletion_protection         = false                # free-tier: deletion protection requires paid account
  publicly_accessible         = false
  auto_minor_version_upgrade  = true

  # Performance Insights (requires db.t3.small+; disable on db.t3.micro)
  performance_insights_enabled = false

  # Export PostgreSQL logs to CloudWatch for audit + recovery diagnostics
  enabled_cloudwatch_logs_exports = ["postgresql"]

  tags = {
    Name   = "${local.name_prefix}-postgres"
    Backup = "true"   # picked up by AWS Backup selection in disaster_recovery.tf
  }
}
