# ============================================================
#  Secrets Manager - DB password
# ============================================================

resource "random_password" "db" {
  length           = 24
  special          = true
  override_special = "!#$%&-_"
}

resource "aws_secretsmanager_secret" "db" {
  name                    = "${local.name_prefix}/postgres"
  recovery_window_in_days = 0
  tags                    = { Name = "${local.name_prefix}-db-secret" }
}

resource "aws_secretsmanager_secret_version" "db" {
  secret_id = aws_secretsmanager_secret.db.id
  secret_string = jsonencode({
    username = var.db_username
    password = random_password.db.result
    dbname   = var.db_name
    host     = aws_db_instance.postgres.address
    port     = 5432
  })
  depends_on = [aws_db_instance.postgres]
}

# Redis secret stores connection info only (no auth token - VPC-secured)
resource "aws_secretsmanager_secret" "redis" {
  name                    = "${local.name_prefix}/redis"
  recovery_window_in_days = 0
  tags                    = { Name = "${local.name_prefix}-redis-secret" }
}

resource "aws_secretsmanager_secret_version" "redis" {
  secret_id = aws_secretsmanager_secret.redis.id
  secret_string = jsonencode({
    host = aws_elasticache_replication_group.redis.primary_endpoint_address
    port = 6379
  })
  depends_on = [aws_elasticache_replication_group.redis]
}
