# ============================================================
#  AWS Cognito — User Pool, Groups, Identity Pool
#  Provides JWT-based authentication + IAM role mapping
#  for the UrbanMove REST API.
#
#  Role hierarchy:
#    passenger (lowest) → driver → operator → admin (highest)
# ============================================================

# ── User Pool ─────────────────────────────────────────────────────────────────
resource "aws_cognito_user_pool" "urbanmove" {
  name = "${local.name_prefix}-users"

  # Password requirements
  password_policy {
    minimum_length                   = 8
    require_uppercase                = true
    require_numbers                  = true
    require_symbols                  = false
    temporary_password_validity_days = 7
  }

  # Auto-verify email on sign-up
  auto_verified_attributes = ["email"]

  # Custom attribute for role (mirrors the PostgreSQL users table)
  schema {
    name                     = "role"
    attribute_data_type      = "String"
    developer_only_attribute = false
    mutable                  = true
    required                 = false
    string_attribute_constraints {
      min_length = 1
      max_length = 50
    }
  }

  # Keep ID tokens short-lived for security
  user_token_validity_units {
    access_token  = "hours"
    id_token      = "hours"
    refresh_token = "days"
  }

  tags = { Name = "${local.name_prefix}-user-pool" }
}

# ── App Client ────────────────────────────────────────────────────────────────
# No client secret — used server-side by the FastAPI token verifier
resource "aws_cognito_user_pool_client" "api" {
  name         = "${local.name_prefix}-api-client"
  user_pool_id = aws_cognito_user_pool.urbanmove.id

  # Auth flows supported
  explicit_auth_flows = [
    "ALLOW_USER_PASSWORD_AUTH",   # username + password
    "ALLOW_USER_SRP_AUTH",        # Secure Remote Password (mobile apps)
    "ALLOW_REFRESH_TOKEN_AUTH"    # silent token renewal
  ]

  # Token lifetimes
  access_token_validity  = 1  # 1 hour
  id_token_validity      = 1  # 1 hour
  refresh_token_validity = 7  # 7 days

  token_validity_units {
    access_token  = "hours"
    id_token      = "hours"
    refresh_token = "days"
  }

  # Prevent user-enumeration attacks
  prevent_user_existence_errors = "ENABLED"

  # No OAuth flows needed (direct API key usage)
  allowed_oauth_flows_user_pool_client = false
}

# ── User Groups (map to IAM roles via Identity Pool) ──────────────────────────
resource "aws_cognito_user_group" "admin" {
  name         = "admin"
  user_pool_id = aws_cognito_user_pool.urbanmove.id
  description  = "Platform administrators — full access to all endpoints"
  role_arn     = aws_iam_role.cognito_admin.arn
  precedence   = 1
}

resource "aws_cognito_user_group" "operator" {
  name         = "operator"
  user_pool_id = aws_cognito_user_pool.urbanmove.id
  description  = "Operations staff — fleet, alerts, congestion, stats"
  role_arn     = aws_iam_role.cognito_operator.arn
  precedence   = 2
}

resource "aws_cognito_user_group" "driver" {
  name         = "driver"
  user_pool_id = aws_cognito_user_pool.urbanmove.id
  description  = "Vehicle drivers — own vehicle details and history"
  role_arn     = aws_iam_role.cognito_driver.arn
  precedence   = 3
}

resource "aws_cognito_user_group" "passenger" {
  name         = "passenger"
  user_pool_id = aws_cognito_user_pool.urbanmove.id
  description  = "Passengers — live map and route recommendations"
  role_arn     = aws_iam_role.cognito_passenger.arn
  precedence   = 4
}

# ── Identity Pool ─────────────────────────────────────────────────────────────
# Links the Cognito User Pool to AWS IAM roles.
# Each authenticated user assumes the IAM role for their group.
resource "aws_cognito_identity_pool" "urbanmove" {
  identity_pool_name               = "${local.name_prefix}-identity-pool"
  allow_unauthenticated_identities = false  # No guest access

  cognito_identity_providers {
    client_id               = aws_cognito_user_pool_client.api.id
    provider_name           = aws_cognito_user_pool.urbanmove.endpoint
    server_side_token_check = false
  }

  tags = { Name = "${local.name_prefix}-identity-pool" }
}

# ── Identity Pool Role Attachment ─────────────────────────────────────────────
# "Token" type: Cognito reads the cognito:preferred_role claim from the JWT
# (set automatically based on user group) and assumes that IAM role.
resource "aws_cognito_identity_pool_roles_attachment" "urbanmove" {
  identity_pool_id = aws_cognito_identity_pool.urbanmove.id

  # Default role for any authenticated user with no group
  roles = {
    "authenticated" = aws_iam_role.cognito_passenger.arn
  }

  role_mapping {
    identity_provider         = "${aws_cognito_user_pool.urbanmove.endpoint}:${aws_cognito_user_pool_client.api.id}"
    ambiguous_role_resolution = "AuthenticatedRole"
    type                      = "Token"
  }
}
