# ============================================================
#  ACM — TLS Certificates
#
#  1. Self-signed cert (urbanmove-api.local) — used as the ALB
#     default cert so direct ALB DNS access still works over HTTPS
#     (browser will show "not secure" for the raw ALB hostname).
#
#  2. CA-signed cert (project.shanmu.me) — issued free by ACM via
#     DNS validation. Route 53 auto-creates the validation CNAME.
#     No browser warnings once NS records point to Route 53.
# ============================================================

# ── 1. Self-Signed Certificate (raw ALB DNS fallback) ─────────────────────────
resource "tls_private_key" "api" {
  algorithm = "RSA"
  rsa_bits  = 2048
}

resource "tls_self_signed_cert" "api" {
  private_key_pem = tls_private_key.api.private_key_pem

  subject {
    common_name  = var.domain_name
    organization = "UrbanMove Smart Mobility"
  }

  validity_period_hours = 8760  # 1 year

  allowed_uses = [
    "key_encipherment",
    "digital_signature",
    "server_auth",
  ]

  dns_names = [var.domain_name]
}

resource "aws_acm_certificate" "api" {
  private_key      = tls_private_key.api.private_key_pem
  certificate_body = tls_self_signed_cert.api.cert_pem

  tags = { Name = "${local.name_prefix}-api-cert-selfsigned" }

  lifecycle {
    create_before_destroy = true
  }
}

# ── 2. CA-Signed Certificate: project.shanmu.me ──────────────────────────────
# ACM issues this free of charge; DNS validation is fully automated
# via the aws_route53_record.acm_validation records in route53.tf.
# NOTE: Validation blocks until Route 53 NS records are live at the
#       registrar. Update NS records first, then re-run terraform apply.
resource "aws_acm_certificate" "project_shanmu_me" {
  domain_name       = "project.shanmu.me"
  validation_method = "DNS"

  # Include wildcard to cover future subpaths without a new cert request
  subject_alternative_names = ["*.project.shanmu.me"]

  tags = { Name = "${local.name_prefix}-project-shanmu-me-cert" }

  lifecycle {
    create_before_destroy = true
  }
}

# Waits for ACM to confirm DNS ownership (requires NS propagation first)
resource "aws_acm_certificate_validation" "project_shanmu_me" {
  certificate_arn = aws_acm_certificate.project_shanmu_me.arn

  validation_record_fqdns = [
    for r in aws_route53_record.acm_validation : r.fqdn
  ]

  timeouts {
    create = "30m"  # allow time for NS propagation + ACM polling
  }
}

# ── Outputs ───────────────────────────────────────────────────────────────────
output "api_certificate_arn" {
  description = "Self-signed ACM cert ARN (raw ALB DNS fallback)"
  value       = aws_acm_certificate.api.arn
}

output "project_certificate_arn" {
  description = "CA-signed ACM cert ARN for project.shanmu.me"
  value       = aws_acm_certificate.project_shanmu_me.arn
}

output "api_tls_cert_pem" {
  description = "Self-signed TLS cert PEM — import into Bruno/Postman for raw ALB access"
  value       = tls_self_signed_cert.api.cert_pem
  sensitive   = false
}
