# ============================================================
#  Application Load Balancer — fronts the FastAPI service
#
#  Listeners:
#    port 80  (HTTP)  → 301 permanent redirect to HTTPS
#    port 443 (HTTPS) → forward to api target group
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
# All plain-HTTP requests receive a 301 permanent redirect to the HTTPS URL.
# No traffic ever reaches the API over unencrypted HTTP.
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
# Terminates TLS at the ALB using the ACM certificate, then forwards
# plain HTTP to the ECS container on port 8000 (backend-to-ALB path
# stays inside the private VPC and never crosses the internet).
resource "aws_lb_listener" "https" {
  load_balancer_arn = aws_lb.api.arn
  port              = 443
  protocol          = "HTTPS"

  # TLS 1.2 / 1.3 only — disables SSLv3, TLS 1.0, TLS 1.1
  ssl_policy = "ELBSecurityPolicy-TLS13-1-2-2021-06"

  certificate_arn = aws_acm_certificate.api.arn

  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.api.arn
  }
}
