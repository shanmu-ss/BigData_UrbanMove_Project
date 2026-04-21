# ============================================================
#  Amazon ElastiCache - Redis 7 (single-shard replication group)
#  Note: auth_token removed - transit encryption is "preferred"
#  which allows unauthenticated connections from within the VPC.
#  For production hardening, re-enable auth_token after MSK subscription.
# ============================================================

resource "aws_elasticache_subnet_group" "redis" {
  name       = "${local.name_prefix}-redis-subnet"
  subnet_ids = aws_subnet.private[*].id
  tags       = { Name = "${local.name_prefix}-redis-subnet-group" }
}

resource "aws_elasticache_parameter_group" "redis" {
  name   = "${local.name_prefix}-redis7"
  family = "redis7"

  parameter {
    name  = "maxmemory-policy"
    value = "allkeys-lru"
  }
  tags = { Name = "${local.name_prefix}-redis7-params" }
}

resource "aws_elasticache_replication_group" "redis" {
  replication_group_id = "${local.name_prefix}-redis"
  description          = "UrbanMove Redis live cache"

  node_type          = var.redis_node_type
  num_cache_clusters = 1
  port               = 6379

  subnet_group_name  = aws_elasticache_subnet_group.redis.name
  security_group_ids = [aws_security_group.redis.id]
  parameter_group_name = aws_elasticache_parameter_group.redis.name

  # No auth_token - connections are secured by VPC security groups.
  # ElastiCache is in private subnets only accessible from within the VPC.
  at_rest_encryption_enabled = true
  transit_encryption_enabled = false

  # ── Disaster Recovery ──────────────────────────────────────────────────────
  # Keep 5 daily Redis snapshots (RDB files stored by ElastiCache)
  snapshot_retention_limit = 5
  snapshot_window          = "03:00-04:00"    # snapshot at 3 AM UTC, before RDS backup

  # Single-shard for now (free-tier); set num_cache_clusters=2 +
  # automatic_failover_enabled=true for production HA
  automatic_failover_enabled = false
  multi_az_enabled           = false

  log_delivery_configuration {
    destination      = aws_cloudwatch_log_group.redis.name
    destination_type = "cloudwatch-logs"
    log_format       = "json"
    log_type         = "slow-log"
  }

  tags = { Name = "${local.name_prefix}-redis" }
}

resource "aws_cloudwatch_log_group" "redis" {
  name              = "/urbanmove/${var.environment}/redis"
  retention_in_days = 7
}
