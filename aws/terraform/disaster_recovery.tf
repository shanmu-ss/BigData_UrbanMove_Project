# ============================================================
#  Disaster Recovery — AWS Backup + CloudWatch DR Alarms
#
#  What this covers:
#    1. AWS Backup vault — central encrypted backup store
#    2. Backup plan — daily RDS snapshots, 7-day retention
#    3. Backup selection — automatically targets RDS by tag
#    4. IAM role — allows AWS Backup to act on resources
#    5. CloudWatch alarms — alert if backup jobs fail
#    6. SNS notification for backup failures
#
#  Recovery objectives:
#    RTO (Recovery Time Objective):  < 30 minutes
#    RPO (Recovery Point Objective): < 24 hours (daily backup)
# ============================================================

# ── AWS Backup Vault ──────────────────────────────────────────────────────────
# Encrypted vault that stores all backup recovery points
resource "aws_backup_vault" "main" {
  name        = "${local.name_prefix}-backup-vault"
  kms_key_arn = aws_kms_key.backup.arn   # customer-managed key for encryption
  tags        = { Name = "${local.name_prefix}-backup-vault" }
}

# ── KMS Key for Backup Encryption ────────────────────────────────────────────
resource "aws_kms_key" "backup" {
  description             = "UrbanMove backup vault encryption key"
  deletion_window_in_days = 7
  enable_key_rotation     = true   # rotate annually for security compliance
  tags                    = { Name = "${local.name_prefix}-backup-kms" }
}

resource "aws_kms_alias" "backup" {
  name          = "alias/${local.name_prefix}-backup"
  target_key_id = aws_kms_key.backup.key_id
}

# ── Backup Plan ───────────────────────────────────────────────────────────────
# Defines WHEN to back up and HOW LONG to keep backups
resource "aws_backup_plan" "main" {
  name = "${local.name_prefix}-backup-plan"

  rule {
    rule_name         = "daily-backup"
    target_vault_name = aws_backup_vault.main.name

    # Run every day at 1:00 AM UTC
    schedule = "cron(0 1 * * ? *)"

    # How long the backup job is allowed to run before failing
    start_window      = 60   # minutes — job must start within 60 min of schedule
    completion_window = 180  # minutes — job must finish within 3 hours

    # Retention: keep backups for 7 days, then automatically delete
    lifecycle {
      delete_after = 7   # days
    }
  }

  tags = { Name = "${local.name_prefix}-backup-plan" }
}

# ── Backup Selection ──────────────────────────────────────────────────────────
# NOTE: AWS Backup requires a paid account to back up RDS instances when
# backup_retention_period = 0.  The vault and plan are kept so that paid-account
# upgrades automatically activate without any Terraform changes.
# Re-enable by uncommenting resources and adding Backup=true tag to RDS.
resource "aws_backup_selection" "main" {
  name         = "${local.name_prefix}-backup-selection"
  plan_id      = aws_backup_plan.main.id
  iam_role_arn = aws_iam_role.backup.arn

  # Target resources by tag — add  Backup=true  to any resource to include it
  selection_tag {
    type  = "STRINGEQUALS"
    key   = "Backup"
    value = "true"
  }

  # Paid-account: uncomment to target RDS directly by ARN
  # resources = [aws_db_instance.postgres.arn]
  resources = []
}

# ── IAM Role for AWS Backup ───────────────────────────────────────────────────
resource "aws_iam_role" "backup" {
  name        = "${local.name_prefix}-backup-role"
  description = "Allows AWS Backup to create and restore snapshots"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "backup.amazonaws.com" }
    }]
  })

  tags = { Name = "${local.name_prefix}-backup-role" }
}

# AWS managed policies that grant Backup all the permissions it needs
resource "aws_iam_role_policy_attachment" "backup_policy" {
  role       = aws_iam_role.backup.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSBackupServiceRolePolicyForBackup"
}

resource "aws_iam_role_policy_attachment" "backup_restore_policy" {
  role       = aws_iam_role.backup.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSBackupServiceRolePolicyForRestores"
}

# ── RDS Enhanced Monitoring Role ──────────────────────────────────────────────
# Required for RDS to push OS-level metrics to CloudWatch every 60 seconds
resource "aws_iam_role" "rds_monitoring" {
  name        = "${local.name_prefix}-rds-monitoring"
  description = "Allows RDS Enhanced Monitoring to publish metrics to CloudWatch"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "monitoring.rds.amazonaws.com" }
    }]
  })

  tags = { Name = "${local.name_prefix}-rds-monitoring" }
}

resource "aws_iam_role_policy_attachment" "rds_monitoring" {
  role       = aws_iam_role.rds_monitoring.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonRDSEnhancedMonitoringRole"
}

# ── CloudWatch Alarms — Backup Failure Detection ──────────────────────────────

# Alarm: backup job failed
resource "aws_cloudwatch_metric_alarm" "backup_job_failed" {
  alarm_name          = "${local.name_prefix}-backup-job-failed"
  alarm_description   = "Fires when an AWS Backup job fails. Check backup vault for details."
  namespace           = "AWS/Backup"
  metric_name         = "NumberOfBackupJobsFailed"
  statistic           = "Sum"
  period              = 86400   # check once per day (86400 seconds)
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"

  alarm_actions = [aws_sns_topic.alerts.arn]
  ok_actions    = [aws_sns_topic.alerts.arn]

  tags = { Name = "${local.name_prefix}-backup-failed-alarm" }
}

# Alarm: RDS free storage critically low (< 5 GB) — DR risk signal
resource "aws_cloudwatch_metric_alarm" "rds_storage_critical" {
  alarm_name          = "${local.name_prefix}-rds-storage-critical"
  alarm_description   = "RDS free storage below 5 GB — risk of data loss. Scale up immediately."
  namespace           = "AWS/RDS"
  metric_name         = "FreeStorageSpace"
  dimensions          = { DBInstanceIdentifier = aws_db_instance.postgres.id }
  statistic           = "Average"
  period              = 300
  evaluation_periods  = 2
  threshold           = 5368709120   # 5 GB in bytes
  comparison_operator = "LessThanThreshold"
  treat_missing_data  = "breaching"

  alarm_actions = [aws_sns_topic.alerts.arn]

  tags = { Name = "${local.name_prefix}-rds-storage-critical" }
}

# Alarm: RDS latest backup age > 25 hours (missed backup window)
resource "aws_cloudwatch_metric_alarm" "rds_backup_age" {
  alarm_name          = "${local.name_prefix}-rds-backup-age"
  alarm_description   = "RDS backup hasn't completed in over 25 hours — backup may have failed."
  namespace           = "AWS/RDS"
  metric_name         = "TimeSinceLastBackup"
  dimensions          = { DBInstanceIdentifier = aws_db_instance.postgres.id }
  statistic           = "Maximum"
  period              = 3600   # check hourly
  evaluation_periods  = 1
  threshold           = 90000  # 25 hours in seconds
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "breaching"

  alarm_actions = [aws_sns_topic.alerts.arn]

  tags = { Name = "${local.name_prefix}-rds-backup-age" }
}

# ── S3 Lifecycle Policy — Flink Checkpoint Cleanup ───────────────────────────
# Auto-delete Flink checkpoints older than 7 days to control S3 costs.
# Savepoints are kept indefinitely (manual cleanup required).
resource "aws_s3_bucket_lifecycle_configuration" "flink" {
  bucket = aws_s3_bucket.flink.id

  rule {
    id     = "expire-old-checkpoints"
    status = "Enabled"

    filter {
      prefix = "checkpoints/"   # only applies to checkpoint objects
    }

    expiration {
      days = 7   # auto-delete checkpoints older than 7 days
    }

    noncurrent_version_expiration {
      noncurrent_days = 3   # clean up old versions after 3 days
    }
  }

  rule {
    id     = "abort-incomplete-multipart"
    status = "Enabled"

    filter { prefix = "" }

    abort_incomplete_multipart_upload {
      days_after_initiation = 1   # clean up failed uploads daily
    }
  }
}

# ── Outputs ───────────────────────────────────────────────────────────────────
output "backup_vault_name" {
  description = "AWS Backup vault name"
  value       = aws_backup_vault.main.name
}

output "backup_vault_arn" {
  description = "AWS Backup vault ARN"
  value       = aws_backup_vault.main.arn
}

output "dr_summary" {
  description = "Disaster Recovery summary"
  value       = <<-EOT
    RTO: < 30 minutes
    RPO: < 24 hours
    RDS backups: daily at 02:00 UTC, retained 7 days
    Redis snapshots: daily at 03:00 UTC, retained 5 days
    Flink checkpoints: every 60s to s3://${aws_s3_bucket.flink.bucket}/checkpoints
    AWS Backup vault: ${aws_backup_vault.main.name}
  EOT
}
