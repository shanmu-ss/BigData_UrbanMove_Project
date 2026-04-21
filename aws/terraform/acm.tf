# ============================================================
#  ACM — Self-Signed TLS Certificate for HTTPS on the ALB
#
#  Why self-signed?
#    The project uses the raw ALB DNS name (no custom domain),
#    so ACM DNS/email validation is not possible. A self-signed
#    cert is imported directly — traffic is still TLS-encrypted
#    end-to-end. API clients (Bruno / Postman) should either:
#      a) Disable SSL certificate verification, or
#      b) Import the cert PEM from the Terraform output:
#             terraform output -raw api_tls_cert_pem
#
#  To use a real domain later:
#    1. Set var.domain_name = "api.yourdomain.com"
#    2. Replace tls_self_signed_cert with aws_acm_certificate
#       (validation_method = "DNS") and add a Route53 alias record.
# ============================================================

# ── RSA Private Key ───────────────────────────────────────────────────────────
resource "tls_private_key" "api" {
  algorithm = "RSA"
  rsa_bits  = 2048
}

# ── Self-Signed Certificate (1 year) ─────────────────────────────────────────
resource "tls_self_signed_cert" "api" {
  private_key_pem = tls_private_key.api.private_key_pem

  subject {
    common_name  = var.domain_name
    organization = "UrbanMove Smart Mobility"
  }

  # Valid for 1 year; re-apply to rotate
  validity_period_hours = 8760

  allowed_uses = [
    "key_encipherment",
    "digital_signature",
    "server_auth",
  ]

  # Include as a SAN so modern clients accept it
  dns_names = [var.domain_name]
}

# ── Import into ACM ───────────────────────────────────────────────────────────
# ACM accepts externally generated (including self-signed) certs via import.
resource "aws_acm_certificate" "api" {
  private_key      = tls_private_key.api.private_key_pem
  certificate_body = tls_self_signed_cert.api.cert_pem

  tags = { Name = "${local.name_prefix}-api-cert" }

  # Replace cert before destroying to avoid listener downtime
  lifecycle {
    create_before_destroy = true
  }
}

# ── Outputs ───────────────────────────────────────────────────────────────────
output "api_certificate_arn" {
  description = "ACM certificate ARN attached to the HTTPS listener"
  value       = aws_acm_certificate.api.arn
}

output "api_tls_cert_pem" {
  description = "Self-signed TLS cert PEM — import into Bruno/Postman to suppress cert warnings"
  value       = tls_self_signed_cert.api.cert_pem
  sensitive   = false
}
