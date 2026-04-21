# ============================================================
#  IAM — ECS task execution + task roles
#        + Cognito Identity Pool IAM roles (one per user group)
# ============================================================

# ── Shared trust policy for Cognito Identity Pool ─────────────────────────────
data "aws_iam_policy_document" "cognito_assume" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = ["cognito-identity.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "cognito-identity.amazonaws.com:aud"
      values   = [aws_cognito_identity_pool.urbanmove.id]
    }
    condition {
      test     = "ForAnyValue:StringLike"
      variable = "cognito-identity.amazonaws.com:amr"
      values   = ["authenticated"]
    }
  }
}

# ── Admin Role — full API access ──────────────────────────────────────────────
resource "aws_iam_role" "cognito_admin" {
  name               = "${local.name_prefix}-cognito-admin"
  assume_role_policy = data.aws_iam_policy_document.cognito_assume.json
  tags               = { Name = "${local.name_prefix}-cognito-admin" }
}

resource "aws_iam_role_policy" "cognito_admin" {
  name = "urbanmove-admin-policy"
  role = aws_iam_role.cognito_admin.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["execute-api:Invoke"]
      Resource = "arn:aws:execute-api:${var.aws_region}:${local.account_id}:*/*/*"
    }]
  })
}

# ── Operator Role — fleet, alerts, congestion, stats ─────────────────────────
resource "aws_iam_role" "cognito_operator" {
  name               = "${local.name_prefix}-cognito-operator"
  assume_role_policy = data.aws_iam_policy_document.cognito_assume.json
  tags               = { Name = "${local.name_prefix}-cognito-operator" }
}

resource "aws_iam_role_policy" "cognito_operator" {
  name = "urbanmove-operator-policy"
  role = aws_iam_role.cognito_operator.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = ["execute-api:Invoke"]
      Resource = [
        "arn:aws:execute-api:${var.aws_region}:${local.account_id}:*/*/GET/health",
        "arn:aws:execute-api:${var.aws_region}:${local.account_id}:*/*/GET/fleet/*",
        "arn:aws:execute-api:${var.aws_region}:${local.account_id}:*/*/GET/stats/*",
        "arn:aws:execute-api:${var.aws_region}:${local.account_id}:*/*/GET/alerts/*",
        "arn:aws:execute-api:${var.aws_region}:${local.account_id}:*/*/GET/congestion/*",
        "arn:aws:execute-api:${var.aws_region}:${local.account_id}:*/*/POST/route/*"
      ]
    }]
  })
}

# ── Driver Role — own vehicle + history + route ───────────────────────────────
resource "aws_iam_role" "cognito_driver" {
  name               = "${local.name_prefix}-cognito-driver"
  assume_role_policy = data.aws_iam_policy_document.cognito_assume.json
  tags               = { Name = "${local.name_prefix}-cognito-driver" }
}

resource "aws_iam_role_policy" "cognito_driver" {
  name = "urbanmove-driver-policy"
  role = aws_iam_role.cognito_driver.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = ["execute-api:Invoke"]
      Resource = [
        "arn:aws:execute-api:${var.aws_region}:${local.account_id}:*/*/GET/health",
        "arn:aws:execute-api:${var.aws_region}:${local.account_id}:*/*/GET/fleet/live",
        "arn:aws:execute-api:${var.aws_region}:${local.account_id}:*/*/GET/fleet/vehicle/*",
        "arn:aws:execute-api:${var.aws_region}:${local.account_id}:*/*/GET/fleet/history/*",
        "arn:aws:execute-api:${var.aws_region}:${local.account_id}:*/*/POST/route/*"
      ]
    }]
  })
}

# ── Passenger Role — live map + route recommendation ─────────────────────────
resource "aws_iam_role" "cognito_passenger" {
  name               = "${local.name_prefix}-cognito-passenger"
  assume_role_policy = data.aws_iam_policy_document.cognito_assume.json
  tags               = { Name = "${local.name_prefix}-cognito-passenger" }
}

resource "aws_iam_role_policy" "cognito_passenger" {
  name = "urbanmove-passenger-policy"
  role = aws_iam_role.cognito_passenger.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = ["execute-api:Invoke"]
      Resource = [
        "arn:aws:execute-api:${var.aws_region}:${local.account_id}:*/*/GET/health",
        "arn:aws:execute-api:${var.aws_region}:${local.account_id}:*/*/GET/fleet/live",
        "arn:aws:execute-api:${var.aws_region}:${local.account_id}:*/*/GET/congestion/hotspots",
        "arn:aws:execute-api:${var.aws_region}:${local.account_id}:*/*/POST/route/*"
      ]
    }]
  })
}



# ── ECS Task Execution Role (pull images, write logs, get secrets) ────────────
data "aws_iam_policy_document" "ecs_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "ecs_execution" {
  name               = "${local.name_prefix}-ecs-execution"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy_attachment" "ecs_execution_managed" {
  role       = aws_iam_role.ecs_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

# Allow reading Secrets Manager + KMS
resource "aws_iam_role_policy" "ecs_execution_secrets" {
  name = "secrets-access"
  role = aws_iam_role.ecs_execution.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["secretsmanager:GetSecretValue", "kms:Decrypt"]
      Resource = "*"
    }]
  })
}

# ── ECS Task Role (what the running container can do) ─────────────────────────
resource "aws_iam_role" "ecs_task" {
  name               = "${local.name_prefix}-ecs-task"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy" "ecs_task_policy" {
  name = "task-permissions"
  role = aws_iam_role.ecs_task.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      # CloudWatch Logs
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:${var.aws_region}:${local.account_id}:log-group:/urbanmove/*:*"
      },
      # S3 (Flink checkpoints)
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
        Resource = [aws_s3_bucket.flink.arn, "${aws_s3_bucket.flink.arn}/*"]
      },
      # Secrets Manager (read at runtime)
      {
        Effect   = "Allow"
        Action   = ["secretsmanager:GetSecretValue"]
        Resource = [aws_secretsmanager_secret.db.arn, aws_secretsmanager_secret.redis.arn]
      }
    ]
  })
}
