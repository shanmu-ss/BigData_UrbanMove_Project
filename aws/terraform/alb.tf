# ============================================================
#  Application Load Balancer — fronts the FastAPI service
#
#  Listeners:
#    port 80  (HTTP)  → 301 permanent redirect to HTTPS
#    port 443 (HTTPS) → default cert: self-signed (raw ALB DNS)
#                       SNI cert: urbanmove.shanmu.me (once validated)
#                       rule #10: urbanmove.shanmu.me + /urbanmove/*
#                                 → forward to API target group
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
# Default cert = self-signed (served for raw ALB DNS hostname access).
# TLS 1.2 / 1.3 only.
resource "aws_lb_listener" "https" {
  load_balancer_arn = aws_lb.api.arn
  port              = 443
  protocol          = "HTTPS"
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  certificate_arn   = aws_acm_certificate.api.arn

  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.api.arn
  }
}

# ── SNI: attach urbanmove.shanmu.me cert to the HTTPS listener ───────────────
# Created after ACM cert is ISSUED (status = ISSUED, not PENDING_VALIDATION).
# Add the Namecheap CNAME records first, wait for ACM to issue, then apply.
resource "aws_lb_listener_certificate" "urbanmove_shanmu_me" {
  listener_arn    = aws_lb_listener.https.arn
  certificate_arn = aws_acm_certificate.urbanmove_shanmu_me.arn
}

# ── Listener rule: urbanmove.shanmu.me + /urbanmove/* ────────────────────────
# Priority 10 — matches custom domain + path prefix.
# FastAPI's strip_root_path_prefix middleware removes "/urbanmove"
# before routing, so existing handlers (/health, /fleet/live, etc.)
# continue to work without modification.
resource "aws_lb_listener_rule" "urbanmove" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 10

  condition {
    host_header {
      values = ["urbanmove.shanmu.me"]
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
