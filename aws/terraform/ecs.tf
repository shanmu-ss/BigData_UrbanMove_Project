# ============================================================
#  Amazon ECS — Fargate cluster + all 6 services
#  Services: simulator, alerts-processor, api,
#            kafka-connect, flink-jobmanager, flink-taskmanager
# ============================================================

resource "aws_ecs_cluster" "main" {
  name = "${local.name_prefix}-cluster"

  setting {
    name  = "containerInsights"
    value = "enabled"
  }
  tags = { Name = "${local.name_prefix}-cluster" }
}

resource "aws_ecs_cluster_capacity_providers" "main" {
  cluster_name       = aws_ecs_cluster.main.name
  capacity_providers = ["FARGATE", "FARGATE_SPOT"]
  default_capacity_provider_strategy {
    capacity_provider = "FARGATE"
    weight            = 1
  }
}

# ── Service Discovery Namespace (must exist before flink_jm service) ──────────
resource "aws_service_discovery_private_dns_namespace" "main" {
  name        = "${local.name_prefix}.local"
  description = "Internal service discovery"
  vpc         = aws_vpc.main.id
}

# ── CloudWatch Log Groups ─────────────────────────────────────────────────────
locals {
  services = ["simulator", "alerts-processor", "api", "kafka-connect", "flink-jm", "flink-tm"]
}

resource "aws_cloudwatch_log_group" "services" {
  for_each          = toset(local.services)
  name              = "/urbanmove/${var.environment}/ecs/${each.key}"
  retention_in_days = 14
}

# ── Helper locals ─────────────────────────────────────────────────────────────
locals {
  ecr_base = "${local.account_id}.dkr.ecr.${var.aws_region}.amazonaws.com/${local.name_prefix}"

  log_config = { for svc in local.services : svc => {
    logDriver = "awslogs"
    options = {
      "awslogs-group"         = "/urbanmove/${var.environment}/ecs/${svc}"
      "awslogs-region"        = var.aws_region
      "awslogs-stream-prefix" = svc
    }
  } }
}

# ============================================================
#  1. SIMULATOR
# ============================================================
resource "aws_ecs_task_definition" "simulator" {
  family                   = "${local.name_prefix}-simulator"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.worker_cpu
  memory                   = var.worker_memory
  execution_role_arn       = aws_iam_role.ecs_execution.arn
  task_role_arn            = aws_iam_role.ecs_task.arn

  container_definitions = jsonencode([{
    name      = "simulator"
    image     = "${local.ecr_base}/simulator:latest"
    essential = true
    environment = [
      { name = "KAFKA_BOOTSTRAP_SERVERS", value = local.msk_bootstrap },
      { name = "VEHICLES_COUNT",          value = tostring(var.simulator_vehicles) },
      { name = "EVENTS_PER_SECOND",       value = tostring(var.simulator_events_per_sec) },
      { name = "CITY_LAT",                value = var.city_lat },
      { name = "CITY_LON",                value = var.city_lon }
    ]
    logConfiguration = local.log_config["simulator"]
  }])
}

resource "aws_ecs_service" "simulator" {
  name            = "${local.name_prefix}-simulator"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.simulator.arn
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
  }

  depends_on = [aws_ecs_service.kafka]
}

# ============================================================
#  2. ALERTS PROCESSOR
# ============================================================
resource "aws_ecs_task_definition" "alerts_processor" {
  family                   = "${local.name_prefix}-alerts-processor"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.worker_cpu
  memory                   = var.worker_memory
  execution_role_arn       = aws_iam_role.ecs_execution.arn
  task_role_arn            = aws_iam_role.ecs_task.arn

  container_definitions = jsonencode([{
    name      = "alerts-processor"
    image     = "${local.ecr_base}/alerts-processor:latest"
    essential = true
    environment = [
      { name = "KAFKA_BOOTSTRAP_SERVERS", value = local.msk_bootstrap },
      { name = "REDIS_HOST",              value = aws_elasticache_replication_group.redis.primary_endpoint_address },
      { name = "REDIS_PORT",              value = "6379" },
      { name = "SPEED_LIMIT_KMH",         value = "80" },
      { name = "TEMP_LIMIT_C",            value = "100" },
      { name = "LOW_BATTERY_PCT",         value = "15" }
    ]
    logConfiguration = local.log_config["alerts-processor"]
  }])
}

resource "aws_ecs_service" "alerts_processor" {
  name            = "${local.name_prefix}-alerts-processor"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.alerts_processor.arn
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
  }

  depends_on = [aws_ecs_service.kafka, aws_elasticache_replication_group.redis]
}

# ============================================================
#  3. FASTAPI REST API
# ============================================================
resource "aws_ecs_task_definition" "api" {
  family                   = "${local.name_prefix}-api"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.api_cpu
  memory                   = var.api_memory
  execution_role_arn       = aws_iam_role.ecs_execution.arn
  task_role_arn            = aws_iam_role.ecs_task.arn

  container_definitions = jsonencode([{
    name      = "api"
    image     = "${local.ecr_base}/api:latest"
    essential = true
    portMappings = [{ containerPort = 8000, protocol = "tcp" }]
    environment = [
      { name = "POSTGRES_HOST",          value = aws_db_instance.postgres.address },
      { name = "POSTGRES_PORT",          value = "5432" },
      { name = "POSTGRES_USER",          value = var.db_username },
      { name = "POSTGRES_DB",            value = var.db_name },
      { name = "REDIS_HOST",             value = aws_elasticache_replication_group.redis.primary_endpoint_address },
      { name = "REDIS_PORT",             value = "6379" },
      { name = "COGNITO_REGION",         value = var.aws_region },
      { name = "COGNITO_USER_POOL_ID",   value = aws_cognito_user_pool.urbanmove.id },
      { name = "COGNITO_APP_CLIENT_ID",  value = aws_cognito_user_pool_client.api.id },
      { name = "ROOT_PATH",              value = "/urbanmove" }
    ]
    secrets = [
      { name = "POSTGRES_PASSWORD", valueFrom = "${aws_secretsmanager_secret.db.arn}:password::" }
    ]
    logConfiguration = local.log_config["api"]
    healthCheck = {
      command     = ["CMD-SHELL", "python -c \"import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://localhost:8000/health').status==200 else 1)\""]
      interval    = 30
      timeout     = 5
      retries     = 3
      startPeriod = 30
    }
  }])
}

resource "aws_ecs_service" "api" {
  name            = "${local.name_prefix}-api"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.api.arn
  desired_count   = 2
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = aws_subnet.private[*].id
    security_groups  = [aws_security_group.ecs.id]
    assign_public_ip = false
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.api.arn
    container_name   = "api"
    container_port   = 8000
  }

  service_connect_configuration {
    enabled   = true
    namespace = aws_service_discovery_private_dns_namespace.main.arn
  }

  depends_on = [aws_lb_listener.http, aws_db_instance.postgres, aws_ecs_service.kafka]
}

# ============================================================
#  4. KAFKA CONNECT (JDBC Sink)
# ============================================================
resource "aws_ecs_task_definition" "kafka_connect" {
  family                   = "${local.name_prefix}-kafka-connect"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.connect_cpu
  memory                   = var.connect_memory
  execution_role_arn       = aws_iam_role.ecs_execution.arn
  task_role_arn            = aws_iam_role.ecs_task.arn

  container_definitions = jsonencode([{
    name      = "kafka-connect"
    image     = "${local.ecr_base}/kafka-connect:latest"
    essential = true
    portMappings = [{ containerPort = 8083, protocol = "tcp" }]
    environment = [
      { name = "KAFKA_BOOTSTRAP_SERVERS",                      value = local.msk_bootstrap },
      { name = "KAFKA_CONNECT_BOOTSTRAP_SERVERS",              value = local.msk_bootstrap },
      { name = "KAFKA_CONNECT_GROUP_ID",                       value = "urbanmove-connect" },
      { name = "KAFKA_CONNECT_CONFIG_STORAGE_TOPIC",           value = "_connect-configs" },
      { name = "KAFKA_CONNECT_OFFSET_STORAGE_TOPIC",           value = "_connect-offsets" },
      { name = "KAFKA_CONNECT_STATUS_STORAGE_TOPIC",           value = "_connect-status" },
      { name = "KAFKA_CONNECT_KEY_CONVERTER",                  value = "org.apache.kafka.connect.storage.StringConverter" },
      { name = "KAFKA_CONNECT_VALUE_CONVERTER",                value = "org.apache.kafka.connect.json.JsonConverter" },
      { name = "KAFKA_CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE", value = "false" },
      { name = "KAFKA_CONNECT_PLUGIN_PATH",                    value = "/opt/kafka/plugins" },
      { name = "KAFKA_CONNECT_REST_PORT",                      value = "8083" },
      { name = "POSTGRES_HOST",                                value = aws_db_instance.postgres.address },
      { name = "POSTGRES_PORT",                                value = "5432" },
      { name = "POSTGRES_USER",                                value = var.db_username },
      { name = "POSTGRES_DB",                                  value = var.db_name }
    ]
    secrets = [
      { name = "POSTGRES_PASSWORD", valueFrom = "${aws_secretsmanager_secret.db.arn}:password::" }
    ]
    logConfiguration = local.log_config["kafka-connect"]
  }])
}

resource "aws_ecs_service" "kafka_connect" {
  name            = "${local.name_prefix}-kafka-connect"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.kafka_connect.arn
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
  }

  depends_on = [aws_ecs_service.kafka, aws_db_instance.postgres]
}

# ============================================================
#  5. FLINK JOB MANAGER
# ============================================================
resource "aws_ecs_task_definition" "flink_jm" {
  family                   = "${local.name_prefix}-flink-jm"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.flink_jm_cpu
  memory                   = var.flink_jm_memory
  execution_role_arn       = aws_iam_role.ecs_execution.arn
  task_role_arn            = aws_iam_role.ecs_task.arn

  container_definitions = jsonencode([{
    name      = "flink-jm"
    image     = "${local.ecr_base}/flink:latest"
    essential = true
    command   = ["jobmanager"]
    portMappings = [
      { name = "jobmanager-rpc", containerPort = 6123, protocol = "tcp" },
      { name = "jobmanager-ui",  containerPort = 8081, protocol = "tcp" },
      { name = "blob-server",    containerPort = 6124, protocol = "tcp" }
    ]
    environment = [
      { name = "FLINK_PROPERTIES", value = join("\n", [
        "jobmanager.rpc.address: flink-jm",
        "jobmanager.memory.process.size: 1600m",
        "taskmanager.memory.process.size: 1728m",
        "parallelism.default: 2",
        "state.backend: rocksdb",
        "state.checkpoints.dir: s3://${aws_s3_bucket.flink.bucket}/checkpoints",
        "state.savepoints.dir: s3://${aws_s3_bucket.flink.bucket}/savepoints",
        "execution.checkpointing.enabled: true",
        "execution.checkpointing.interval: 60000",
        "execution.checkpointing.mode: EXACTLY_ONCE",
        "execution.checkpointing.externalized-checkpoint-retention: RETAIN_ON_CANCELLATION",
        "restart-strategy: fixed-delay",
        "restart-strategy.fixed-delay.attempts: 3",
        "restart-strategy.fixed-delay.delay: 30s"
      ]) }
    ]
    logConfiguration = local.log_config["flink-jm"]
  }])
}

resource "aws_ecs_service" "flink_jm" {
  name            = "${local.name_prefix}-flink-jm"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.flink_jm.arn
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
    # jobmanager-rpc: Pekko RPC and REST UI access from TM and other services
    service {
      port_name = "jobmanager-rpc"
      client_alias {
        port     = 6123
        dns_name = "flink-jm"
      }
    }
    # blob-server: Flink BLOB server — TMs download job JARs via this port.
    # Must be registered in Service Connect so flink-jm:6124 routes correctly;
    # without it the SC proxy drops the connection (port 6124 not registered).
    service {
      port_name = "blob-server"
      client_alias {
        port     = 6124
        dns_name = "flink-jm"
      }
    }
  }

  depends_on = [aws_ecs_service.kafka, aws_service_discovery_private_dns_namespace.main]
}

# ============================================================
#  6. FLINK TASK MANAGER
# ============================================================
resource "aws_ecs_task_definition" "flink_tm" {
  family                   = "${local.name_prefix}-flink-tm"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.flink_tm_cpu
  memory                   = var.flink_tm_memory
  execution_role_arn       = aws_iam_role.ecs_execution.arn
  task_role_arn            = aws_iam_role.ecs_task.arn

  container_definitions = jsonencode([{
    name      = "flink-tm"
    image     = "${local.ecr_base}/flink:latest"
    essential = true
    command   = ["taskmanager"]
    environment = [
      { name = "FLINK_PROPERTIES", value = join("\n", [
        "jobmanager.rpc.address: flink-jm",
        "taskmanager.memory.process.size: 1728m",
        "taskmanager.numberOfTaskSlots: 4",
        "parallelism.default: 2",
        "state.backend: rocksdb",
        "state.checkpoints.dir: s3://${aws_s3_bucket.flink.bucket}/checkpoints",
        "state.savepoints.dir: s3://${aws_s3_bucket.flink.bucket}/savepoints",
        "execution.checkpointing.enabled: true",
        "execution.checkpointing.interval: 60000",
        "execution.checkpointing.mode: EXACTLY_ONCE",
        "execution.checkpointing.externalized-checkpoint-retention: RETAIN_ON_CANCELLATION",
        "restart-strategy: fixed-delay",
        "restart-strategy.fixed-delay.attempts: 3",
        "restart-strategy.fixed-delay.delay: 30s"
      ]) }
    ]
    logConfiguration = local.log_config["flink-tm"]
  }])
}

resource "aws_ecs_service" "flink_tm" {
  name            = "${local.name_prefix}-flink-tm"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.flink_tm.arn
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
  }

  depends_on = [aws_ecs_service.flink_jm]
}
