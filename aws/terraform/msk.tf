# ============================================================
#  Kafka - Self-hosted on ECS Fargate (Bitnami KRaft mode)
#
#  MSK (Amazon Managed Kafka) requires a paid AWS account subscription.
#  For free-tier / student accounts, this self-hosted single-broker
#  Kafka on Fargate provides the same interface at zero extra cost.
#
#  Bootstrap broker: kafka.urbanmove-prod.local:9092
#  (resolved via ECS Service Connect / Cloud Map)
# ============================================================

# ── CloudWatch log group for Kafka ────────────────────────────────────────────
resource "aws_cloudwatch_log_group" "kafka" {
  name              = "/urbanmove/${var.environment}/kafka"
  retention_in_days = 7
}

# ── S3 bucket for Flink checkpoints ──────────────────────────────────────────
resource "aws_s3_bucket" "flink" {
  bucket        = "${local.name_prefix}-flink-${local.account_id}"
  force_destroy = true
  tags          = { Name = "${local.name_prefix}-flink-checkpoints" }
}

resource "aws_s3_bucket_versioning" "flink" {
  bucket = aws_s3_bucket.flink.id
  versioning_configuration { status = "Enabled" }
}

# ── S3 bucket for logs ─────────────────────────────────────────────────────────
resource "aws_s3_bucket" "msk_logs" {
  bucket        = "${local.name_prefix}-kafka-logs-${local.account_id}"
  force_destroy = true
  tags          = { Name = "${local.name_prefix}-kafka-logs" }
}

# ── Kafka ECS Task Definition (custom ECR image, KRaft mode) ─────────────────
resource "aws_ecs_task_definition" "kafka" {
  family                   = "${local.name_prefix}-kafka"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 1024
  memory                   = 2048
  execution_role_arn       = aws_iam_role.ecs_execution.arn
  task_role_arn            = aws_iam_role.ecs_task.arn

  container_definitions = jsonencode([{
    name      = "kafka"
    image     = "${local.account_id}.dkr.ecr.${var.aws_region}.amazonaws.com/${local.name_prefix}/kafka-broker:latest"
    essential = true
    portMappings = [
      { name = "kafka-plaintext",   containerPort = 9092, protocol = "tcp" },
      { name = "kafka-controller",  containerPort = 9093, protocol = "tcp" }
    ]
    environment = [
      { name = "KAFKA_NODE_ID",                           value = "1" },
      { name = "KAFKA_PROCESS_ROLES",                     value = "broker,controller" },
      { name = "KAFKA_CONTROLLER_QUORUM_VOTERS",          value = "1@localhost:9093" },
      { name = "KAFKA_LISTENERS",                         value = "PLAINTEXT://:9092,CONTROLLER://:9093" },
      { name = "KAFKA_ADVERTISED_LISTENERS",              value = "PLAINTEXT://kafka:9092" },
      { name = "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",    value = "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT" },
      { name = "KAFKA_CONTROLLER_LISTENER_NAMES",         value = "CONTROLLER" },
      { name = "KAFKA_AUTO_CREATE_TOPICS",                value = "false" },
      { name = "KAFKA_DEFAULT_REPLICATION_FACTOR",        value = "1" },
      { name = "KAFKA_MIN_INSYNC_REPLICAS",               value = "1" },
      { name = "KAFKA_NUM_PARTITIONS",                    value = "3" },
      { name = "KAFKA_LOG_RETENTION_HOURS",               value = "72" },
      { name = "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR",  value = "1" },
      { name = "KAFKA_CREATE_TOPICS",
        value = "urbanmove.vehicle.telemetry:3:1,urbanmove.alerts:3:1,urbanmove.traffic.events:3:1,urbanmove.congestion:3:1,_connect-configs:1:1,_connect-offsets:25:1,_connect-status:5:1" }
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = "/urbanmove/${var.environment}/kafka"
        "awslogs-region"        = var.aws_region
        "awslogs-stream-prefix" = "kafka"
      }
    }
  }])
}

# ── Kafka ECS Service (with Service Connect for DNS-based discovery) ──────────
resource "aws_ecs_service" "kafka" {
  name            = "${local.name_prefix}-kafka"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.kafka.arn
  desired_count   = 1
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = aws_subnet.private[*].id
    security_groups  = [aws_security_group.ecs.id]
    assign_public_ip = false
  }

  service_connect_configuration {
    enabled   = true
    namespace = aws_service_discovery_private_dns_namespace.main.arn
    service {
      port_name = "kafka-plaintext"
      client_alias {
        port     = 9092
        dns_name = "kafka"
      }
    }
  }

  depends_on = [aws_service_discovery_private_dns_namespace.main]
}

# ── Bootstrap broker local (matches MSK interface used by other resources) ────
locals {
  # All services use this address to connect to Kafka.
  # "kafka:9092" is resolved via ECS Service Connect proxy within the cluster.
  msk_bootstrap = "kafka:9092"
}
