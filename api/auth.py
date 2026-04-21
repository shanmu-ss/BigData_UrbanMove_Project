"""
UrbanMove — Cognito JWT Authentication & Role-Based Access Control

Flow:
  1. User logs in via Cognito (username + password)
  2. Cognito returns a JWT ID Token containing:
       - sub (user ID)
       - email
       - cognito:groups  → ["operator"]
       - cognito:preferred_role → IAM role ARN for that group
  3. Client sends every API request with header:
       Authorization: Bearer <id_token>
  4. FastAPI calls verify_token() which:
       a. Fetches Cognito's public JWKS (cached in memory)
       b. Verifies JWT signature + expiry + issuer + audience
       c. Extracts the user's group → maps to internal role
  5. require_role("operator") dependency enforces minimum access level

Role hierarchy (lowest → highest):
    passenger  →  driver  →  operator  →  admin

Local development:
    Set API_AUTH_DISABLED=true to bypass all auth checks.
"""

import json
import logging
import os
import urllib.request
from functools import lru_cache

from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jose import ExpiredSignatureError, JWTError, jwt

logger = logging.getLogger("urbanmove.auth")

# ── Configuration (injected by ECS task definition) ───────────────────────────
COGNITO_REGION       = os.getenv("COGNITO_REGION", "us-east-1")
COGNITO_USER_POOL_ID = os.getenv("COGNITO_USER_POOL_ID", "")
COGNITO_APP_CLIENT_ID = os.getenv("COGNITO_APP_CLIENT_ID", "")
AUTH_DISABLED        = os.getenv("API_AUTH_DISABLED", "false").lower() == "true"

JWKS_URL = (
    f"https://cognito-idp.{COGNITO_REGION}.amazonaws.com"
    f"/{COGNITO_USER_POOL_ID}/.well-known/jwks.json"
)
ISSUER = (
    f"https://cognito-idp.{COGNITO_REGION}.amazonaws.com"
    f"/{COGNITO_USER_POOL_ID}"
)

# ── Role hierarchy ────────────────────────────────────────────────────────────
# Index = permission level. Higher index = more access.
ROLE_HIERARCHY = ["passenger", "driver", "operator", "admin"]

# ── FastAPI security scheme ───────────────────────────────────────────────────
bearer_scheme = HTTPBearer(auto_error=False)


# ── JWKS cache (fetched once at startup, reused for every request) ────────────
@lru_cache(maxsize=1)
def _get_jwks() -> dict:
    """
    Fetches Cognito's JSON Web Key Set from the well-known URL.
    Cached forever — keys rotate rarely; restart container to refresh.
    """
    try:
        with urllib.request.urlopen(JWKS_URL, timeout=5) as resp:
            keys = json.loads(resp.read())
            logger.info("Fetched %d JWKS keys from Cognito", len(keys.get("keys", [])))
            return keys
    except Exception as exc:
        logger.error("Failed to fetch JWKS from %s: %s", JWKS_URL, exc)
        return {"keys": []}


def _decode_token(token: str) -> dict:
    """
    Validates the JWT against Cognito's public keys.
    Returns the decoded payload dict on success.
    Raises HTTPException on any failure.
    """
    jwks = _get_jwks()
    try:
        payload = jwt.decode(
            token,
            jwks,
            algorithms=["RS256"],
            audience=COGNITO_APP_CLIENT_ID,
            issuer=ISSUER,
            options={"verify_at_hash": False},
        )
        return payload
    except ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="Token has expired. Please log in again.")
    except JWTError as exc:
        logger.warning("JWT validation failed: %s", exc)
        raise HTTPException(status_code=401, detail="Invalid token.")


def _extract_role(payload: dict) -> str:
    """
    Reads the cognito:groups claim and returns the highest role found.
    Falls back to 'passenger' if the user has no group assigned.
    """
    groups: list = payload.get("cognito:groups", [])
    # Find the highest-privilege group this user belongs to
    best_role = "passenger"
    for group in groups:
        if group in ROLE_HIERARCHY:
            if ROLE_HIERARCHY.index(group) > ROLE_HIERARCHY.index(best_role):
                best_role = group
    return best_role


# ── FastAPI dependencies ───────────────────────────────────────────────────────

def get_current_user(
    credentials: HTTPAuthorizationCredentials = Depends(bearer_scheme),
) -> dict:
    """
    Dependency: verifies the Bearer token and returns the full JWT payload.
    Use on endpoints that require any authenticated user.

    Returns dict with keys: sub, email, cognito:groups, role (added by us)
    """
    if AUTH_DISABLED:
        # Local development shortcut — return a fake admin user
        return {"sub": "local-dev", "email": "dev@urbanmove.local", "role": "admin"}

    if not credentials:
        raise HTTPException(
            status_code=401,
            detail="Authentication required. Add header: Authorization: Bearer <token>",
            headers={"WWW-Authenticate": "Bearer"},
        )

    payload = _decode_token(credentials.credentials)
    payload["role"] = _extract_role(payload)
    logger.debug(
        "Authenticated user %s with role %s",
        payload.get("email", payload.get("sub")),
        payload["role"],
    )
    return payload


def require_role(minimum_role: str):
    """
    Dependency factory: enforces a minimum role level.

    Usage:
        @app.get("/alerts/recent")
        def alerts(user = Depends(require_role("operator"))):
            ...

    Raises 403 if the authenticated user's role is below the required level.
    """
    if minimum_role not in ROLE_HIERARCHY:
        raise ValueError(f"Unknown role: {minimum_role}")

    def checker(user: dict = Depends(get_current_user)) -> dict:
        user_role = user.get("role", "passenger")
        if ROLE_HIERARCHY.index(user_role) < ROLE_HIERARCHY.index(minimum_role):
            raise HTTPException(
                status_code=403,
                detail=(
                    f"Access denied. "
                    f"Required: {minimum_role}, your role: {user_role}."
                ),
            )
        return user

    return checker
