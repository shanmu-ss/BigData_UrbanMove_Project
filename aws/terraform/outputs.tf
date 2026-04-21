# ============================================================
#  Terraform Outputs — key endpoints and resource identifiers
# ============================================================

# ── API / ALB ─────────────────────────────────────────────────────────────────
output "api_endpoint" {
  description = "Public HTTPS URL for the UrbanMove REST API (HTTP redirects here)"
  value       = "https://${aws_lb.api.dns_name}"
}

output "api_endpoint_custom" {
  description = "UrbanMove API via custom domain (active after Namecheap CNAME + ACM validation)"
  value       = "https://urbanmove.shanmu.me/urbanmove"
}

output "alb_dns_name" {
  description = "ALB DNS name (without http://)"
  value       = aws_lb.api.dns_name
}

output "alb_zone_id" {
  description = "ALB hosted zone ID (for Route53 alias records)"
  value       = aws_lb.api.zone_id
}

# ── ECS Cluster ───────────────────────────────────────────────────────────────
output "ecs_cluster_name" {
  description = "ECS cluster name"
  value       = aws_ecs_cluster.main.name
}

output "ecs_cluster_arn" {
  description = "ECS cluster ARN"
  value       = aws_ecs_cluster.main.arn
}

# ── Kafka (self-hosted on ECS) ────────────────────────────────────────────────
output "kafka_bootstrap_brokers" {
  description = "Kafka bootstrap broker address (ECS Service Connect)"
  value       = local.msk_bootstrap
}

output "kafka_ecs_service_name" {
  description = "ECS service name for self-hosted Kafka"
  value       = aws_ecs_service.kafka.name
}

# ── RDS / PostgreSQL ──────────────────────────────────────────────────────────
output "rds_endpoint" {
  description = "RDS PostgreSQL endpoint (host:port)"
  value       = "${aws_db_instance.postgres.address}:${aws_db_instance.postgres.port}"
}

output "rds_host" {
  description = "RDS PostgreSQL hostname"
  value       = aws_db_instance.postgres.address
}

output "rds_db_name" {
  description = "RDS database name"
  value       = aws_db_instance.postgres.db_name
}

output "rds_username" {
  description = "RDS master username"
  value       = aws_db_instance.postgres.username
  sensitive   = true
}

# ── ElastiCache / Redis ───────────────────────────────────────────────────────
output "redis_endpoint" {
  description = "ElastiCache Redis primary endpoint"
  value       = "${aws_elasticache_replication_group.redis.primary_endpoint_address}:6379"
}

output "redis_host" {
  description = "ElastiCache Redis primary hostname"
  value       = aws_elasticache_replication_group.redis.primary_endpoint_address
}

# ── ECR Repositories ─────────────────────────────────────────────────────────
output "ecr_registry_url" {
  description = "ECR registry base URL (account.dkr.ecr.region.amazonaws.com)"
  value       = "${local.account_id}.dkr.ecr.${var.aws_region}.amazonaws.com"
}

output "ecr_repository_urls" {
  description = "Map of service name to ECR repository URL"
  value = {
    for name, repo in aws_ecr_repository.services :
    name => repo.repository_url
  }
}

# ── S3 Buckets ───────────────────────────────────────────────────────────────
output "flink_checkpoint_bucket" {
  description = "S3 bucket for Flink checkpoints"
  value       = aws_s3_bucket.flink.bucket
}

output "msk_logs_bucket" {
  description = "S3 bucket for MSK broker logs"
  value       = aws_s3_bucket.msk_logs.bucket
}

# ── Secrets Manager ARNs ─────────────────────────────────────────────────────
output "db_secret_arn" {
  description = "Secrets Manager ARN for RDS credentials"
  value       = aws_secretsmanager_secret.db.arn
  sensitive   = true
}

output "redis_secret_arn" {
  description = "Secrets Manager ARN for Redis auth token"
  value       = aws_secretsmanager_secret.redis.arn
  sensitive   = true
}

# ── VPC / Networking ─────────────────────────────────────────────────────────
output "vpc_id" {
  description = "VPC ID"
  value       = aws_vpc.main.id
}

output "private_subnet_ids" {
  description = "Private subnet IDs (ECS, RDS, MSK, Redis)"
  value       = aws_subnet.private[*].id
}

output "public_subnet_ids" {
  description = "Public subnet IDs (ALB, NAT GW)"
  value       = aws_subnet.public[*].id
}

output "ecs_security_group_id" {
  description = "Security group ID for ECS tasks"
  value       = aws_security_group.ecs.id
}

# ── IAM Roles ────────────────────────────────────────────────────────────────
output "ecs_execution_role_arn" {
  description = "ECS task execution role ARN"
  value       = aws_iam_role.ecs_execution.arn
}

output "ecs_task_role_arn" {
  description = "ECS task role ARN"
  value       = aws_iam_role.ecs_task.arn
}

# ── CloudWatch ────────────────────────────────────────────────────────────────
output "cloudwatch_dashboard_url" {
  description = "CloudWatch dashboard URL"
  value       = "https://${var.aws_region}.console.aws.amazon.com/cloudwatch/home?region=${var.aws_region}#dashboards:name=${aws_cloudwatch_dashboard.main.dashboard_name}"
}

output "sns_alerts_topic_arn" {
  description = "SNS topic ARN for alarm notifications"
  value       = aws_sns_topic.alerts.arn
}

# ── Service Discovery ─────────────────────────────────────────────────────────
output "service_discovery_namespace" {
  description = "Service discovery private DNS namespace"
  value       = aws_service_discovery_private_dns_namespace.main.name
}

# ── Deployment helper commands ────────────────────────────────────────────────
output "ecr_login_command" {
  description = "Command to authenticate Docker to ECR"
  value       = "aws ecr get-login-password --region ${var.aws_region} | docker login --username AWS --password-stdin ${local.account_id}.dkr.ecr.${var.aws_region}.amazonaws.com"
}

# ── Cognito ───────────────────────────────────────────────────────────────────
output "cognito_user_pool_id" {
  description = "Cognito User Pool ID"
  value       = aws_cognito_user_pool.urbanmove.id
}

output "cognito_app_client_id" {
  description = "Cognito App Client ID (use in login requests)"
  value       = aws_cognito_user_pool_client.api.id
}

output "cognito_identity_pool_id" {
  description = "Cognito Identity Pool ID"
  value       = aws_cognito_identity_pool.urbanmove.id
}

output "cognito_login_command" {
  description = "AWS CLI command to get a JWT token (replace values)"
  value       = <<-EOT
    aws cognito-idp initiate-auth \
      --auth-flow USER_PASSWORD_AUTH \
      --client-id ${aws_cognito_user_pool_client.api.id} \
      --auth-parameters USERNAME=admin@urbanmove.com,PASSWORD=YourPassword1 \
      --region ${var.aws_region} \
      --query 'AuthenticationResult.IdToken' --output text
  EOT
}

output "ecs_exec_command_api" {
  description = "Command to exec into a running API container"
  value       = "aws ecs execute-command --cluster ${aws_ecs_cluster.main.name} --task <TASK_ID> --container api --interactive --command /bin/sh"
}
