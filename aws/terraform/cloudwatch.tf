# ============================================================
#  CloudWatch - Dashboards + Alarms for UrbanMove on AWS
# ============================================================

# ── SNS Topic for alarm notifications ─────────────────────────────────────────
resource "aws_sns_topic" "alerts" {
  name = "${local.name_prefix}-alerts"
  tags = { Name = "${local.name_prefix}-alerts" }
}

# ── Kafka ECS Alarms (self-hosted Kafka on Fargate) ───────────────────────────
resource "aws_cloudwatch_metric_alarm" "kafka_cpu" {
  alarm_name          = "${local.name_prefix}-kafka-cpu-high"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  metric_name         = "CPUUtilization"
  namespace           = "AWS/ECS"
  period              = 60
  statistic           = "Average"
  threshold           = 85
  alarm_description   = "Kafka ECS task CPU > 85%"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  ok_actions          = [aws_sns_topic.alerts.arn]

  dimensions = {
    ClusterName = aws_ecs_cluster.main.name
    ServiceName = aws_ecs_service.kafka.name
  }
}

resource "aws_cloudwatch_metric_alarm" "kafka_tasks" {
  alarm_name          = "${local.name_prefix}-kafka-tasks-low"
  comparison_operator = "LessThanThreshold"
  evaluation_periods  = 2
  metric_name         = "RunningTaskCount"
  namespace           = "AWS/ECS"
  period              = 60
  statistic           = "Average"
  threshold           = 1
  alarm_description   = "Kafka ECS running tasks dropped below 1"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    ClusterName = aws_ecs_cluster.main.name
    ServiceName = aws_ecs_service.kafka.name
  }
}

# ── RDS Alarms ────────────────────────────────────────────────────────────────
resource "aws_cloudwatch_metric_alarm" "rds_cpu" {
  alarm_name          = "${local.name_prefix}-rds-cpu-high"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  metric_name         = "CPUUtilization"
  namespace           = "AWS/RDS"
  period              = 60
  statistic           = "Average"
  threshold           = 85
  alarm_description   = "RDS CPU > 85%"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  ok_actions          = [aws_sns_topic.alerts.arn]

  dimensions = {
    DBInstanceIdentifier = aws_db_instance.postgres.id
  }
}

resource "aws_cloudwatch_metric_alarm" "rds_connections" {
  alarm_name          = "${local.name_prefix}-rds-connections-high"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "DatabaseConnections"
  namespace           = "AWS/RDS"
  period              = 60
  statistic           = "Average"
  threshold           = 80
  alarm_description   = "RDS connections > 80"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    DBInstanceIdentifier = aws_db_instance.postgres.id
  }
}

resource "aws_cloudwatch_metric_alarm" "rds_free_storage" {
  alarm_name          = "${local.name_prefix}-rds-storage-low"
  comparison_operator = "LessThanThreshold"
  evaluation_periods  = 2
  metric_name         = "FreeStorageSpace"
  namespace           = "AWS/RDS"
  period              = 300
  statistic           = "Average"
  threshold           = 2000000000
  alarm_description   = "RDS free storage < 2 GB"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    DBInstanceIdentifier = aws_db_instance.postgres.id
  }
}

# ── ElastiCache Alarms ─────────────────────────────────────────────────────────
resource "aws_cloudwatch_metric_alarm" "redis_cpu" {
  alarm_name          = "${local.name_prefix}-redis-cpu-high"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  metric_name         = "EngineCPUUtilization"
  namespace           = "AWS/ElastiCache"
  period              = 60
  statistic           = "Average"
  threshold           = 80
  alarm_description   = "Redis engine CPU > 80%"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    ReplicationGroupId = aws_elasticache_replication_group.redis.id
  }
}

resource "aws_cloudwatch_metric_alarm" "redis_memory" {
  alarm_name          = "${local.name_prefix}-redis-memory-high"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  metric_name         = "DatabaseMemoryUsagePercentage"
  namespace           = "AWS/ElastiCache"
  period              = 60
  statistic           = "Average"
  threshold           = 85
  alarm_description   = "Redis memory usage > 85%"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    ReplicationGroupId = aws_elasticache_replication_group.redis.id
  }
}

# ── ECS Service Alarms ────────────────────────────────────────────────────────
locals {
  ecs_services_to_monitor = {
    "api"             = { desired = 2, cpu_threshold = 80 }
    "simulator"       = { desired = 1, cpu_threshold = 90 }
    "alerts-processor" = { desired = 1, cpu_threshold = 90 }
    "kafka-connect"   = { desired = 1, cpu_threshold = 80 }
  }
}

resource "aws_cloudwatch_metric_alarm" "ecs_cpu" {
  for_each = local.ecs_services_to_monitor

  alarm_name          = "${local.name_prefix}-ecs-${each.key}-cpu-high"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  metric_name         = "CPUUtilization"
  namespace           = "AWS/ECS"
  period              = 60
  statistic           = "Average"
  threshold           = each.value.cpu_threshold
  alarm_description   = "ECS ${each.key} CPU > ${each.value.cpu_threshold}%"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  ok_actions          = [aws_sns_topic.alerts.arn]

  dimensions = {
    ClusterName = aws_ecs_cluster.main.name
    ServiceName = "${local.name_prefix}-${each.key}"
  }
}

resource "aws_cloudwatch_metric_alarm" "ecs_running_tasks" {
  for_each = local.ecs_services_to_monitor

  alarm_name          = "${local.name_prefix}-ecs-${each.key}-tasks-low"
  comparison_operator = "LessThanThreshold"
  evaluation_periods  = 2
  metric_name         = "RunningTaskCount"
  namespace           = "AWS/ECS"
  period              = 60
  statistic           = "Average"
  threshold           = each.value.desired
  alarm_description   = "ECS ${each.key} running tasks below desired (${each.value.desired})"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    ClusterName = aws_ecs_cluster.main.name
    ServiceName = "${local.name_prefix}-${each.key}"
  }
}

# ── ALB Alarms ────────────────────────────────────────────────────────────────
resource "aws_cloudwatch_metric_alarm" "alb_5xx" {
  alarm_name          = "${local.name_prefix}-alb-5xx-high"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  metric_name         = "HTTPCode_Target_5XX_Count"
  namespace           = "AWS/ApplicationELB"
  period              = 60
  statistic           = "Sum"
  threshold           = 10
  alarm_description   = "ALB 5xx errors > 10/min"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  treat_missing_data  = "notBreaching"

  dimensions = {
    LoadBalancer = aws_lb.api.arn_suffix
    TargetGroup  = aws_lb_target_group.api.arn_suffix
  }
}

resource "aws_cloudwatch_metric_alarm" "alb_latency" {
  alarm_name          = "${local.name_prefix}-alb-latency-high"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  metric_name         = "TargetResponseTime"
  namespace           = "AWS/ApplicationELB"
  period              = 60
  extended_statistic  = "p99"
  threshold           = 2
  alarm_description   = "API p99 latency > 2s"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  treat_missing_data  = "notBreaching"

  dimensions = {
    LoadBalancer = aws_lb.api.arn_suffix
    TargetGroup  = aws_lb_target_group.api.arn_suffix
  }
}

resource "aws_cloudwatch_metric_alarm" "alb_unhealthy_hosts" {
  alarm_name          = "${local.name_prefix}-alb-unhealthy-hosts"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "UnHealthyHostCount"
  namespace           = "AWS/ApplicationELB"
  period              = 60
  statistic           = "Average"
  threshold           = 0
  alarm_description   = "ALB has unhealthy targets"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  ok_actions          = [aws_sns_topic.alerts.arn]

  dimensions = {
    LoadBalancer = aws_lb.api.arn_suffix
    TargetGroup  = aws_lb_target_group.api.arn_suffix
  }
}

# ── CloudWatch Dashboard ──────────────────────────────────────────────────────
# Using templatefile-style heredoc so each widget object uses valid JSON commas,
# not HCL semicolons (which Terraform does not support inside jsonencode objects).
resource "aws_cloudwatch_dashboard" "main" {
  dashboard_name = "${local.name_prefix}-overview"

  dashboard_body = <<-JSON
    {
      "widgets": [
        {
          "type": "text",
          "x": 0, "y": 0, "width": 24, "height": 2,
          "properties": {
            "markdown": "# UrbanMove — ${var.environment} Overview\nReal-time vehicle telemetry platform"
          }
        },
        {
          "type": "metric",
          "x": 0, "y": 2, "width": 8, "height": 6,
          "properties": {
            "title": "ECS CPU — API",
            "region": "${var.aws_region}",
            "metrics": [
              ["AWS/ECS","CPUUtilization","ClusterName","${local.name_prefix}-cluster","ServiceName","${local.name_prefix}-api",{"stat":"Average","period":60,"label":"API CPU %"}]
            ],
            "view": "timeSeries",
            "yAxis": {"left":{"min":0,"max":100}}
          }
        },
        {
          "type": "metric",
          "x": 8, "y": 2, "width": 8, "height": 6,
          "properties": {
            "title": "ECS CPU — Simulator + Alerts",
            "region": "${var.aws_region}",
            "metrics": [
              ["AWS/ECS","CPUUtilization","ClusterName","${local.name_prefix}-cluster","ServiceName","${local.name_prefix}-simulator",{"stat":"Average","period":60,"label":"Simulator"}],
              ["AWS/ECS","CPUUtilization","ClusterName","${local.name_prefix}-cluster","ServiceName","${local.name_prefix}-alerts-processor",{"stat":"Average","period":60,"label":"Alerts"}]
            ],
            "view": "timeSeries",
            "yAxis": {"left":{"min":0,"max":100}}
          }
        },
        {
          "type": "metric",
          "x": 16, "y": 2, "width": 8, "height": 6,
          "properties": {
            "title": "ALB — Request Rate + Errors",
            "region": "${var.aws_region}",
            "metrics": [
              ["AWS/ApplicationELB","RequestCount","LoadBalancer","${aws_lb.api.arn_suffix}",{"stat":"Sum","period":60,"label":"Requests/min"}],
              ["AWS/ApplicationELB","HTTPCode_Target_5XX_Count","LoadBalancer","${aws_lb.api.arn_suffix}",{"stat":"Sum","period":60,"label":"5xx Errors"}]
            ],
            "view": "timeSeries",
            "yAxis": {"left":{"min":0}}
          }
        },
        {
          "type": "metric",
          "x": 0, "y": 8, "width": 8, "height": 6,
          "properties": {
            "title": "ALB — Response Latency",
            "region": "${var.aws_region}",
            "metrics": [
              ["AWS/ApplicationELB","TargetResponseTime","LoadBalancer","${aws_lb.api.arn_suffix}",{"stat":"p50","period":60,"label":"p50"}],
              ["AWS/ApplicationELB","TargetResponseTime","LoadBalancer","${aws_lb.api.arn_suffix}",{"stat":"p99","period":60,"label":"p99"}]
            ],
            "view": "timeSeries",
            "yAxis": {"left":{"min":0,"label":"Seconds"}}
          }
        },
        {
          "type": "metric",
          "x": 8, "y": 8, "width": 8, "height": 6,
          "properties": {
            "title": "RDS — CPU and Connections",
            "region": "${var.aws_region}",
            "metrics": [
              ["AWS/RDS","CPUUtilization","DBInstanceIdentifier","${aws_db_instance.postgres.id}",{"stat":"Average","period":60,"label":"CPU %"}],
              ["AWS/RDS","DatabaseConnections","DBInstanceIdentifier","${aws_db_instance.postgres.id}",{"stat":"Average","period":60,"label":"Connections","yAxis":"right"}]
            ],
            "view": "timeSeries",
            "yAxis": {"left":{"min":0,"max":100},"right":{"min":0}}
          }
        },
        {
          "type": "metric",
          "x": 16, "y": 8, "width": 8, "height": 6,
          "properties": {
            "title": "Redis — CPU and Cache Hits",
            "region": "${var.aws_region}",
            "metrics": [
              ["AWS/ElastiCache","EngineCPUUtilization","ReplicationGroupId","${aws_elasticache_replication_group.redis.id}",{"stat":"Average","period":60,"label":"CPU %"}],
              ["AWS/ElastiCache","CacheHits","ReplicationGroupId","${aws_elasticache_replication_group.redis.id}",{"stat":"Sum","period":60,"label":"Cache Hits","yAxis":"right"}]
            ],
            "view": "timeSeries",
            "yAxis": {"left":{"min":0,"max":100},"right":{"min":0}}
          }
        },
        {
          "type": "metric",
          "x": 0, "y": 14, "width": 12, "height": 6,
          "properties": {
            "title": "Kafka ECS — CPU Utilization",
            "region": "${var.aws_region}",
            "metrics": [
              ["AWS/ECS","CPUUtilization","ClusterName","${aws_ecs_cluster.main.name}","ServiceName","${aws_ecs_service.kafka.name}",{"stat":"Average","period":60,"label":"Kafka CPU %"}]
            ],
            "view": "timeSeries",
            "yAxis": {"left":{"min":0,"max":100}}
          }
        },
        {
          "type": "metric",
          "x": 12, "y": 14, "width": 12, "height": 6,
          "properties": {
            "title": "Kafka ECS — Running Tasks",
            "region": "${var.aws_region}",
            "metrics": [
              ["AWS/ECS","RunningTaskCount","ClusterName","${aws_ecs_cluster.main.name}","ServiceName","${aws_ecs_service.kafka.name}",{"stat":"Average","period":60,"label":"Running Tasks"}]
            ],
            "view": "timeSeries",
            "yAxis": {"left":{"min":0}}
          }
        }
      ]
    }
  JSON
}

# ── Log Insights Queries ──────────────────────────────────────────────────────
resource "aws_cloudwatch_query_definition" "api_errors" {
  name = "${local.name_prefix}/api-errors"

  log_group_names = ["/urbanmove/${var.environment}/ecs/api"]

  query_string = <<-QUERY
    fields @timestamp, @message
    | filter @message like /ERROR|Exception|500/
    | sort @timestamp desc
    | limit 100
  QUERY
}

resource "aws_cloudwatch_query_definition" "alerts_generated" {
  name = "${local.name_prefix}/alerts-generated"

  log_group_names = ["/urbanmove/${var.environment}/ecs/alerts-processor"]

  query_string = <<-QUERY
    fields @timestamp, @message
    | filter @message like /ALERT|alert_type/
    | sort @timestamp desc
    | limit 200
  QUERY
}

resource "aws_cloudwatch_query_definition" "connector_errors" {
  name = "${local.name_prefix}/kafka-connect-errors"

  log_group_names = ["/urbanmove/${var.environment}/ecs/kafka-connect"]

  query_string = <<-QUERY
    fields @timestamp, @message
    | filter @message like /ERROR|FAILED/
    | sort @timestamp desc
    | limit 100
  QUERY
}
