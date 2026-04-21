# ============================================================
#  Application Load Balancer — fronts the FastAPI service
#
#  Listeners:
#    port 80  (HTTP)  → 301 permanent redirect to HTTPS
#    port 443 (HTTPS) → default: forward to API target group
#                       rule #10: project.shanmu.me + /urbanmove/* → API TG
#
#  Certificates (SNI):
#    default  : self-signed (urbanmove-api.local) — raw ALB DNS access
#    additional: project.shanmu.me ACM cert       — custom domain
# ============================================================

resource "aws_lb" "api" {
  name               = "${local.name_prefix}-alb"
  internal           = false
  load_balancer_type = "application"
  security_groups    = [aws_security_group.alb.id]
  subnets            = aws_subnet.public[*].id

  enable_deletion_protection = false
  tags = { Name = "${local.name_prefix}-alb" }
}

resource "aws_lb_target_group" "api" {
  name        = "${local.name_prefix}-api-tg"
  port        = 8000
  protocol    = "HTTP"
  vpc_id      = aws_vpc.main.id
  target_type = "ip"

  health_check {
    path                = "/health"
    protocol            = "HTTP"
    matcher             = "200"
    interval            = 30
    timeout             = 10
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }

  tags = { Name = "${local.name_prefix}-api-tg" }
}

# ── HTTP → HTTPS redirect (port 80) ──────────────────────────────────────────
# Preserves host, path, and query string in the redirect.
# http://project.shanmu.me/urbanmove/fleet/live
#   → https://project.shanmu.me/urbanmove/fleet/live
resource "aws_lb_listener" "http" {
  load_balancer_arn = aws_lb.api.arn
  port              = 80
  protocol          = "HTTP"

  default_action {
    type = "redirect"
    redirect {
      port        = "443"
      protocol    = "HTTPS"
      status_code = "HTTP_301"
    }
  }
}

# ── HTTPS listener (port 443) ─────────────────────────────────────────────────
# Default cert = self-signed (served when SNI = raw ALB hostname).
# TLS 1.2/1.3 only — SSLv3 / TLS 1.0 / 1.1 disabled.
resource "aws_lb_listener" "https" {
  load_balancer_arn = aws_lb.api.arn
  port              = 443
  protocol          = "HTTPS"
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  certificate_arn   = aws_acm_certificate.api.arn   # default: self-signed

  # Fallback: forward to API (handles raw ALB DNS access)
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.api.arn
  }
}

# ── SNI: attach project.shanmu.me cert to the HTTPS listener ─────────────────
# ALB selects this cert automatically when the TLS SNI field is "project.shanmu.me".
# Requires ACM validation to complete first.
resource "aws_lb_listener_certificate" "project_shanmu_me" {
  listener_arn    = aws_lb_listener.https.arn
  certificate_arn = aws_acm_certificate_validation.project_shanmu_me.certificate_arn
}

# ── Listener rule: project.shanmu.me + /urbanmove/* ──────────────────────────
# Priority 10 — evaluated before the default action.
# Matches BOTH conditions: host header AND path prefix.
# FastAPI's PathPrefixMiddleware then strips "/urbanmove" before routing.
resource "aws_lb_listener_rule" "urbanmove" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 10

  condition {
    host_header {
      values = ["project.shanmu.me"]
    }
  }

  condition {
    path_pattern {
      values = ["/urbanmove", "/urbanmove/*"]
    }
  }

  action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.api.arn
  }
}
