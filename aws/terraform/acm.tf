# ============================================================
#  ACM — TLS Certificates
#
#  1. Self-signed cert (urbanmove-api.local) — ALB default cert,
#     used when accessing via the raw ALB DNS hostname.
#
#  2. CA-signed cert (urbanmove.shanmu.me) — ACM issues this free.
#     Validation method: DNS (EMAIL not available for .me TLDs via ACM).
#     Since DNS is at Namecheap (not Route 53), the validation CNAME
#     must be added MANUALLY at Namecheap.
#
#     Run after apply:
#         terraform output acm_validation_instructions
#     to get the exact record values to enter at Namecheap.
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

  validity_period_hours = 8760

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

# ── 2. CA-Signed Certificate: urbanmove.shanmu.me ────────────────────────────
# DNS validation — ACM will provide a CNAME record that must be manually
# added at Namecheap. Once added, ACM validates automatically (5–10 min).
resource "aws_acm_certificate" "urbanmove_shanmu_me" {
  domain_name       = "urbanmove.shanmu.me"
  validation_method = "DNS"

  tags = { Name = "${local.name_prefix}-urbanmove-shanmu-me-cert" }

  lifecycle {
    create_before_destroy = true
  }
}

# ── Outputs ───────────────────────────────────────────────────────────────────
output "api_certificate_arn" {
  description = "Self-signed ACM cert ARN (raw ALB DNS fallback)"
  value       = aws_acm_certificate.api.arn
}

output "urbanmove_certificate_arn" {
  description = "CA-signed ACM cert ARN for urbanmove.shanmu.me (PENDING until DNS validation CNAME is added at Namecheap)"
  value       = aws_acm_certificate.urbanmove_shanmu_me.arn
}

output "api_tls_cert_pem" {
  description = "Self-signed TLS cert PEM — import into Bruno/Postman for raw ALB access"
  value       = tls_self_signed_cert.api.cert_pem
  sensitive   = false
}

output "acm_validation_instructions" {
  description = "Add these records at Namecheap to validate the urbanmove.shanmu.me ACM certificate"
  value = <<-EOT
    ┌─────────────────────────────────────────────────────────────────┐
    │  Namecheap → Advanced DNS → Add these TWO records               │
    ├──────────┬───────────────────────────────────────────────────────┤
    │ Record 1 │ Type : CNAME                                          │
    │          │ Host : urbanmove                                      │
    │          │ Value: ${aws_lb.api.dns_name}  │
    │          │ TTL  : Automatic                                      │
    ├──────────┼───────────────────────────────────────────────────────┤
    │ Record 2 │ Type : CNAME  (ACM validation)                        │
    │          │ Host : (see aws_acm_certificate.urbanmove_shanmu_me   │
    │          │        domain_validation_options in AWS Console)       │
    │          │ Value: (same — from domain_validation_options)        │
    │          │ TTL  : Automatic                                       │
    └──────────┴───────────────────────────────────────────────────────┘
    After adding both records, run: terraform apply
    to attach the validated cert to the ALB HTTPS listener.
  EOT
}
