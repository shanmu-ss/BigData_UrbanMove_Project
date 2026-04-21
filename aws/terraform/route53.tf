# ============================================================
#  Route 53 — shanmu.me hosted zone + project subdomain
#
#  After first apply, go to your domain registrar and replace the
#  existing nameservers with the 4 values from:
#      terraform output route53_nameservers
#
#  DNS propagation takes 5–30 min after NS update.
#  ACM cert validation (aws_acm_certificate_validation) will
#  block until it sees the DNS CNAME record — that requires NS
#  propagation to be complete first.
# ============================================================

# ── Public hosted zone for shanmu.me ─────────────────────────────────────────
resource "aws_route53_zone" "shanmu_me" {
  name    = "shanmu.me"
  comment = "UrbanMove project domain"
  tags    = { Name = "shanmu.me" }
}

# ── A record (alias): project.shanmu.me → ALB ────────────────────────────────
# Alias records are free (no per-query charge) and auto-follow ALB IP changes.
resource "aws_route53_record" "project_shanmu_me" {
  zone_id = aws_route53_zone.shanmu_me.zone_id
  name    = "project.shanmu.me"
  type    = "A"

  alias {
    name                   = aws_lb.api.dns_name
    zone_id                = aws_lb.api.zone_id
    evaluate_target_health = true
  }
}

# ── ACM DNS validation CNAME records ─────────────────────────────────────────
# ACM generates one CNAME per domain; Route 53 answers it to prove ownership.
resource "aws_route53_record" "acm_validation" {
  for_each = {
    for dvo in aws_acm_certificate.project_shanmu_me.domain_validation_options :
    dvo.domain_name => {
      name   = dvo.resource_record_name
      type   = dvo.resource_record_type
      record = dvo.resource_record_value
    }
  }

  zone_id         = aws_route53_zone.shanmu_me.zone_id
  name            = each.value.name
  type            = each.value.type
  ttl             = 60
  records         = [each.value.record]
  allow_overwrite = true
}

# ── Outputs ───────────────────────────────────────────────────────────────────
output "route53_nameservers" {
  description = "REQUIRED: Set these 4 NS records at your domain registrar to delegate shanmu.me → Route 53"
  value       = aws_route53_zone.shanmu_me.name_servers
}

output "project_url" {
  description = "UrbanMove API base URL via custom domain"
  value       = "https://project.shanmu.me/urbanmove"
}
