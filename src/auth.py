import os
import json
import hmac
import time
import logging
from typing import Dict, Any, Optional, Tuple, List
import httpx
import jwt
from fastapi import HTTPException

from .models import TenantConfig

logger = logging.getLogger("simple-event-funnel.auth")

DEFAULT_TUNNUS_ISSUER = os.getenv("TUNNUS_ISSUER", "https://tunnus.riihimaenseurakunta.fi").rstrip("/")
DEFAULT_TUNNUS_AUDIENCE = os.getenv("TUNNUS_AUDIENCE", "simple-event-funnel").strip()
JWKS_CACHE_TTL_SECONDS = 600

# Cache: issuer -> (fetched_at_monotonic, jwks_dict)
_jwks_cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}


def clear_jwks_cache() -> None:
    _jwks_cache.clear()


async def _fetch_jwks(issuer: str) -> Dict[str, Any]:
    issuer = issuer.rstrip("/")
    now = time.monotonic()
    cached = _jwks_cache.get(issuer)
    if cached and (now - cached[0]) < JWKS_CACHE_TTL_SECONDS:
        return cached[1]

    async with httpx.AsyncClient(timeout=5.0) as client:
        jwks_uri = f"{issuer}/.well-known/jwks.json"
        try:
            disc_res = await client.get(f"{issuer}/.well-known/openid-configuration")
            if disc_res.status_code == 200:
                disc_data = disc_res.json()
                if isinstance(disc_data, dict) and disc_data.get("jwks_uri"):
                    jwks_uri = str(disc_data["jwks_uri"])
        except Exception as exc:
            logger.debug("OIDC discovery lookup failed for %s (%s), falling back to %s", issuer, exc, jwks_uri)

        jwks_res = await client.get(jwks_uri)
        jwks_res.raise_for_status()
        jwks_data = jwks_res.json()
        if not isinstance(jwks_data, dict) or "keys" not in jwks_data:
            raise ValueError("Invalid JWKS payload from Tunnus OIDC provider")

    _jwks_cache[issuer] = (now, jwks_data)
    return jwks_data


def _select_signing_key(jwks: Dict[str, Any], token: str) -> Any:
    header = jwt.get_unverified_header(token)
    kid = header.get("kid")
    keys = jwks.get("keys", [])
    for jwk_dict in keys:
        if kid is None or jwk_dict.get("kid") == kid:
            return jwt.PyJWK.from_dict(jwk_dict).key
    if kid is not None and len(keys) == 1:
        return jwt.PyJWK.from_dict(keys[0]).key
    raise jwt.InvalidTokenError("No matching signing key found in JWKS")


async def verify_tunnus_jwt(
    token: str,
    issuer: str,
    audience: Optional[str],
    required_scope: str = "events:read",
) -> Dict[str, Any]:
    """
    Verifies a service-to-service Bearer JWT issued by Tunnus (client_credentials grant).
    Requires the 'events:read' service scope, which Tunnus never issues to personal user tokens.
    """
    jwks = await _fetch_jwks(issuer)
    signing_key = _select_signing_key(jwks, token)

    options = {"verify_aud": bool(audience)}
    decode_kwargs: Dict[str, Any] = {
        "algorithms": ["RS256", "ES256", "PS256"],
        "issuer": issuer.rstrip("/"),
        "options": options,
    }
    if audience:
        decode_kwargs["audience"] = audience

    claims = jwt.decode(token, signing_key, **decode_kwargs)
    if required_scope:
        raw_scope = claims.get("scope", "")
        scopes = raw_scope.split() if isinstance(raw_scope, str) else list(raw_scope or [])
        if required_scope not in scopes:
            raise jwt.InvalidTokenError(f"Missing required service scope '{required_scope}'")
    return claims


def tenant_parish(tenant: TenantConfig) -> str:
    """Parish slug used in Tunnus groups (parish/<parish>/...): source_config.parish, default the tenant id."""
    value = (tenant.source_config or {}).get("parish")
    return str(value).strip().strip("/") if isinstance(value, str) and value.strip() else tenant.id


def groups_allow_parish(groups: List[str], parish: str) -> bool:
    """True when a Tunnus group is `parish/<parish>` or below it (a leading slash is tolerated)."""
    prefix = f"parish/{parish}"
    for g in groups:
        norm = g.strip().lstrip("/")
        if norm == prefix or norm.startswith(prefix + "/"):
            return True
    return False


async def verify_tenant_request_auth(tenant: TenantConfig, bearer_token: Optional[str]) -> None:
    """Enforces per-tenant authentication when tenant.auth_mode is 'bearer' or 'tunnus'."""
    if tenant.auth_mode == "none":
        return

    if not bearer_token:
        raise HTTPException(
            status_code=401,
            detail=f"Authentication required for tenant '{tenant.id}' ({tenant.auth_mode}).",
            headers={"WWW-Authenticate": "Bearer"},
        )

    if tenant.auth_mode == "bearer":
        expected = tenant.api_bearer_key or ""
        if not expected or not hmac.compare_digest(bearer_token, expected):
            raise HTTPException(
                status_code=401,
                detail="Invalid bearer key.",
                headers={"WWW-Authenticate": "Bearer"},
            )
        return

    if tenant.auth_mode == "tunnus":
        issuer = (tenant.tunnus_issuer or DEFAULT_TUNNUS_ISSUER).strip().rstrip("/")
        audience = (tenant.tunnus_audience or DEFAULT_TUNNUS_AUDIENCE).strip() or None
        try:
            claims = await verify_tunnus_jwt(bearer_token, issuer=issuer, audience=audience, required_scope="")
        except Exception as exc:
            logger.warning("Tunnus JWT validation failed for tenant=%s: %s", tenant.id, exc)
            raise HTTPException(
                status_code=401,
                detail="Invalid or expired Tunnus bearer token.",
                headers={"WWW-Authenticate": "Bearer"},
            ) from exc

        # Service tokens (client_credentials) carry the events:read service scope and see every tenant.
        raw_scope = claims.get("scope", "")
        scopes = raw_scope.split() if isinstance(raw_scope, str) else list(raw_scope or [])
        if "events:read" in scopes:
            return
        # User tokens are scoped to the parishes in their Tunnus groups (parish/<parish>/...).
        groups = _extract_groups(claims)
        if not groups:
            raise HTTPException(
                status_code=401,
                detail="Invalid or expired Tunnus bearer token.",
                headers={"WWW-Authenticate": "Bearer"},
            )
        if not groups_allow_parish(groups, tenant_parish(tenant)):
            # 404, not 403: do not reveal tenants the user has no part in.
            raise HTTPException(status_code=404, detail=f"Tenant '{tenant.id}' not found or disabled.")
        return

    raise HTTPException(status_code=500, detail=f"Unsupported auth_mode: {tenant.auth_mode}")


WRITE_SCOPE = "events:write"
WRITE_GROUP_SUFFIX = "sieve-write"


def write_group_for(parish: str) -> str:
    """Tunnus group that allows writing events for a parish, e.g. parish/riihimaki/sieve-write."""
    return f"parish/{parish}/{WRITE_GROUP_SUFFIX}"


async def verify_tenant_write_auth(tenant: TenantConfig, bearer_token: Optional[str]) -> None:
    """
    Writes need Tunnus auth. A service token needs the events:write scope.
    A user token needs the parish's write group (parish/<parish>/sieve-write).
    Users outside the parish get 404, like reads; users inside without the group get 403.
    """
    if tenant.auth_mode != "tunnus":
        raise HTTPException(status_code=403, detail="Writes require Tunnus auth on this tenant.")
    if not bearer_token:
        raise HTTPException(
            status_code=401,
            detail=f"Authentication required to write for tenant '{tenant.id}'.",
            headers={"WWW-Authenticate": "Bearer"},
        )
    issuer = (tenant.tunnus_issuer or DEFAULT_TUNNUS_ISSUER).strip().rstrip("/")
    audience = (tenant.tunnus_audience or DEFAULT_TUNNUS_AUDIENCE).strip() or None
    try:
        claims = await verify_tunnus_jwt(bearer_token, issuer=issuer, audience=audience, required_scope="")
    except Exception as exc:
        logger.warning("Tunnus JWT validation failed for write on tenant=%s: %s", tenant.id, exc)
        raise HTTPException(
            status_code=401,
            detail="Invalid or expired Tunnus bearer token.",
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc

    raw_scope = claims.get("scope", "")
    scopes = raw_scope.split() if isinstance(raw_scope, str) else list(raw_scope or [])
    if WRITE_SCOPE in scopes:
        return

    groups = _extract_groups(claims)
    parish = tenant_parish(tenant)
    if not groups_allow_parish(groups, parish):
        raise HTTPException(status_code=404, detail=f"Tenant '{tenant.id}' not found or disabled.")
    wanted = write_group_for(parish)
    if not any(g.strip().lstrip("/") == wanted for g in groups):
        raise HTTPException(status_code=403, detail="Missing write permission for this tenant.")


# --- Admin Authentication (Legacy Token + OIDC Public Client with Group Mapping) ---

def get_admin_oidc_config() -> Dict[str, Any]:
    """Reads Admin OIDC public client settings from environment variables."""
    client_id = os.getenv("ADMIN_OIDC_CLIENT_ID", "").strip()
    issuer = os.getenv("ADMIN_OIDC_ISSUER", os.getenv("TUNNUS_ISSUER", DEFAULT_TUNNUS_ISSUER)).strip().rstrip("/")
    scopes = os.getenv("ADMIN_OIDC_SCOPES", "openid profile email groups").strip() or "openid profile email groups"

    admin_groups_raw = os.getenv("ADMIN_OIDC_ADMIN_GROUPS", "katrina-superuser").strip()
    admin_groups = [g.strip() for g in admin_groups_raw.split(",") if g.strip()]
    if not admin_groups:
        admin_groups = ["katrina-superuser"]

    role_map: Dict[str, str] = {g: "admin" for g in admin_groups}
    role_map_raw = os.getenv("ADMIN_OIDC_ROLE_MAP", "").strip()
    if role_map_raw:
        try:
            parsed = json.loads(role_map_raw)
            if isinstance(parsed, dict):
                for k, v in parsed.items():
                    if isinstance(k, str) and isinstance(v, str):
                        role_map[k.strip()] = v.strip()
        except Exception as exc:
            logger.warning("Invalid ADMIN_OIDC_ROLE_MAP JSON (%s); using default group mapping.", exc)

    return {
        "enabled": bool(client_id),
        "issuer": issuer,
        "client_id": client_id,
        "scopes": scopes,
        "admin_groups": admin_groups,
        "role_map": role_map,
    }


def _extract_groups(claims: Dict[str, Any]) -> List[str]:
    raw = claims.get("groups", [])
    if isinstance(raw, list):
        return [str(g).strip() for g in raw if str(g).strip()]
    if isinstance(raw, str):
        return [g.strip() for g in raw.replace(",", " ").split() if g.strip()]
    return []


def map_groups_to_roles(groups: List[str], role_map: Dict[str, str]) -> List[str]:
    roles: List[str] = []
    for g in groups:
        role = role_map.get(g)
        if role and role not in roles:
            roles.append(role)
    return roles


async def verify_admin_oidc_jwt(token: str, oidc_cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Verifies an OIDC ID/Access JWT for the admin public client and maps groups to roles."""
    issuer = oidc_cfg["issuer"]
    client_id = oidc_cfg["client_id"]
    jwks = await _fetch_jwks(issuer)
    signing_key = _select_signing_key(jwks, token)

    claims = jwt.decode(
        token,
        signing_key,
        algorithms=["RS256", "ES256", "PS256"],
        issuer=issuer,
        options={"verify_aud": False},
    )

    if claims.get("anonymous") is True:
        raise PermissionError("Anonymous tokens cannot access admin endpoints.")

    # Verify token was issued for this admin OIDC client (via aud, azp, or client_id)
    aud = claims.get("aud")
    azp = claims.get("azp")
    tok_client_id = claims.get("client_id")
    aud_matches = (
        (isinstance(aud, str) and aud == client_id)
        or (isinstance(aud, list) and client_id in aud)
        or (azp == client_id)
        or (tok_client_id == client_id)
    )
    if not aud_matches:
        raise jwt.InvalidAudienceError("Token audience/client_id does not match ADMIN_OIDC_CLIENT_ID.")

    groups = _extract_groups(claims)
    roles = map_groups_to_roles(groups, oidc_cfg["role_map"])
    if _has_global_sieve_admin_group(groups) and "admin" not in roles:
        roles.append("admin")
    if "admin" not in roles:
        raise PermissionError(
            f"Admin role required (e.g. group '{', '.join(oidc_cfg['admin_groups'])}')."
        )

    return {
        "auth_method": "oidc",
        "role": "admin",
        "roles": roles,
        "sub": claims.get("sub"),
        "email": claims.get("email"),
        "name": claims.get("name"),
        "groups": groups,
    }


async def authenticate_admin(
    x_admin_token: Optional[str],
    authorization: Optional[str],
) -> Dict[str, Any]:
    """
    Authenticates an admin request using either:
    1. Legacy ADMIN_TOKEN (X-Admin-Token or Authorization: Bearer <ADMIN_TOKEN>)
    2. OIDC Public Client JWT with group->role mapping (katrina-superuser -> admin)
    If neither ADMIN_TOKEN nor ADMIN_OIDC_CLIENT_ID is configured, allows open access.
    """
    legacy_tokens = [
        t for t in (os.getenv("ADMIN_TOKEN", "").strip(), os.getenv("ADMIN_BEARER_TOKEN", "").strip()) if t
    ]
    oidc_cfg = get_admin_oidc_config()

    if not legacy_tokens and not oidc_cfg["enabled"]:
        return {
            "auth_required": False,
            "authenticated": True,
            "auth_method": "none",
            "user": {"role": "admin", "sub": "local-dev"},
        }

    bearer_val = ""
    if authorization and authorization.lower().startswith("bearer "):
        bearer_val = authorization[7:].strip()
    header_val = (x_admin_token or "").strip()

    # 1. Legacy ADMIN_TOKEN / ADMIN_BEARER_TOKEN check
    if legacy_tokens:
        candidate = header_val or bearer_val
        if candidate and any(hmac.compare_digest(candidate, lt) for lt in legacy_tokens):
            return {
                "auth_required": True,
                "authenticated": True,
                "auth_method": "legacy",
                "user": {"role": "admin", "sub": "legacy-admin"},
            }

    # 2. OIDC JWT check
    if oidc_cfg["enabled"] and bearer_val:
        try:
            user_info = await verify_admin_oidc_jwt(bearer_val, oidc_cfg)
            return {
                "auth_required": True,
                "authenticated": True,
                "auth_method": "oidc",
                "user": user_info,
            }
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except Exception as exc:
            logger.warning("Admin OIDC JWT validation failed: %s", exc)
            raise HTTPException(
                status_code=401,
                detail="Invalid or expired admin OIDC token.",
                headers={"WWW-Authenticate": "Bearer"},
            ) from exc

    raise HTTPException(status_code=401, detail="Invalid or missing admin credentials.")


PARISH_ROLE_LEVELS: Dict[str, int] = {
    "read": 1,
    "write": 2,
    "config": 3,
    "admin": 4,
}


def _has_global_sieve_admin_group(groups: List[str]) -> bool:
    """Returns True if any Tunnus group is `parish/<tenant>/sieve-admin` (multi-tenant admin)."""
    for g in groups:
        cleaned = g.strip().lstrip("/")
        if cleaned.startswith("parish/") and cleaned.endswith("/sieve-admin"):
            middle = cleaned[len("parish/"):-len("/sieve-admin")]
            if middle and "/" not in middle:
                return True
    return False


def resolve_parish_role(
    tenant: TenantConfig,
    groups: List[str],
    admin_groups: List[str],
) -> Optional[str]:
    """
    Resolves the highest parish role for a user's Tunnus groups.
    Automatically recognizes hierarchical groups:
      parish/<tenant_id>/sieve-read < sieve-write < sieve-config < sieve-admin
    Global admin groups (e.g. katrina-superuser) and any `parish/*/sieve-admin`
    grant multi-tenant 'admin'.
    Explicit tenant.staff_groups entries grant 'config' access for that tenant.
    """
    group_set = {g.strip().lstrip("/") for g in groups if g and g.strip()}
    if any(g in group_set for g in admin_groups) or _has_global_sieve_admin_group(groups):
        return "admin"

    prefix = f"parish/{tenant.id}/sieve-"
    best_role: Optional[str] = None
    best_rank = 0

    for lvl, rank in PARISH_ROLE_LEVELS.items():
        if f"{prefix}{lvl}" in group_set and rank > best_rank:
            best_role = lvl
            best_rank = rank

    if any(g in group_set for g in (tenant.staff_groups or [])) and PARISH_ROLE_LEVELS["config"] > best_rank:
        best_role = "config"
        best_rank = PARISH_ROLE_LEVELS["config"]

    return best_role


def permissions_for_parish_role(role: str) -> List[str]:
    rank = PARISH_ROLE_LEVELS.get(role, 0)
    return [lvl for lvl, r in PARISH_ROLE_LEVELS.items() if r <= rank]


def get_parish_oidc_config() -> Dict[str, Any]:
    """Reads Parish UI OIDC public client settings, falling back to Admin OIDC settings."""
    admin_cfg = get_admin_oidc_config()
    client_id = os.getenv("PARISH_OIDC_CLIENT_ID", "").strip() or admin_cfg["client_id"]
    issuer = os.getenv("PARISH_OIDC_ISSUER", admin_cfg["issuer"]).strip().rstrip("/")
    scopes = os.getenv("PARISH_OIDC_SCOPES", admin_cfg["scopes"]).strip() or "openid profile email groups"
    return {
        "enabled": bool(client_id),
        "issuer": issuer,
        "client_id": client_id,
        "scopes": scopes,
        "admin_groups": admin_cfg["admin_groups"],
    }


async def authenticate_parish_staff(
    tenant: TenantConfig,
    authorization: Optional[str],
    x_tenant_key: Optional[str] = None,
    required_level: str = "read",
) -> Dict[str, Any]:
    """
    Authenticates parish-scoped staff for a single tenant with hierarchical permissions:
    1. Tunnus OIDC JWT: checks `parish/<tenant_id>/sieve-read|write|config|admin`,
       `tenant.staff_groups`, or `ADMIN_OIDC_ADMIN_GROUPS`.
    2. Tenant Bearer key (when tenant.auth_mode == 'bearer'): X-Tenant-Key or Bearer token matches api_bearer_key.
    3. Local dev mode (no OIDC client ID and tenant.auth_mode != 'bearer'): open access.
    """
    oidc_cfg = get_parish_oidc_config()
    bearer_auth_enabled = tenant.auth_mode == "bearer" and bool(tenant.api_bearer_key)

    if not oidc_cfg["enabled"] and not bearer_auth_enabled:
        return {
            "auth_required": False,
            "authenticated": True,
            "auth_method": "none",
            "user": {
                "role": "admin",
                "permissions": permissions_for_parish_role("admin"),
                "sub": "local-dev",
                "tenant_id": tenant.id,
            },
        }

    bearer_val = ""
    if authorization and authorization.lower().startswith("bearer "):
        bearer_val = authorization[7:].strip()
    key_candidate = (x_tenant_key or "").strip() or bearer_val

    if bearer_auth_enabled and key_candidate and hmac.compare_digest(key_candidate, tenant.api_bearer_key):
        return {
            "auth_required": True,
            "authenticated": True,
            "auth_method": "bearer",
            "user": {
                "role": "admin",
                "permissions": permissions_for_parish_role("admin"),
                "sub": f"tenant-key:{tenant.id}",
                "tenant_id": tenant.id,
            },
        }

    if oidc_cfg["enabled"] and bearer_val:
        try:
            issuer = oidc_cfg["issuer"]
            client_id = oidc_cfg["client_id"]
            jwks = await _fetch_jwks(issuer)
            signing_key = _select_signing_key(jwks, bearer_val)
            claims = jwt.decode(
                bearer_val,
                signing_key,
                algorithms=["RS256", "ES256", "PS256"],
                issuer=issuer,
                options={"verify_aud": False},
            )
            if claims.get("anonymous") is True:
                raise PermissionError("Anonymous tokens cannot access parish UI.")

            aud = claims.get("aud")
            azp = claims.get("azp")
            tok_client_id = claims.get("client_id")
            aud_matches = (
                (isinstance(aud, str) and aud == client_id)
                or (isinstance(aud, list) and client_id in aud)
                or (azp == client_id)
                or (tok_client_id == client_id)
            )
            if not aud_matches:
                raise jwt.InvalidAudienceError("Token audience/client_id does not match parish OIDC client.")

            groups = _extract_groups(claims)
            role = resolve_parish_role(tenant, groups, oidc_cfg["admin_groups"])
            if role is None:
                raise PermissionError(
                    f"Missing Tunnus group 'parish/{tenant.id}/sieve-{required_level}' (or higher)."
                )

            if PARISH_ROLE_LEVELS[role] < PARISH_ROLE_LEVELS.get(required_level, 1):
                raise PermissionError(
                    f"Insufficient parish permissions: requires 'sieve-{required_level}' (have 'sieve-{role}')."
                )

            raw_scope = claims.get("scope", "")
            scopes = raw_scope.split() if isinstance(raw_scope, str) else list(raw_scope or [])
            is_service = bool({"events:read", "events:write"}.intersection(scopes))
            token_client_id = str(claims.get("azp") or claims.get("client_id") or "")
            aud = claims.get("aud")
            aud_contains_client = (
                (isinstance(aud, str) and aud == client_id)
                or (isinstance(aud, list) and client_id in aud)
            )
            has_interactive_assertion = bool(
                claims.get("auth_time") or claims.get("amr") or claims.get("acr")
            )
            issued_to_interactive_client = token_client_id == client_id or (
                aud_contains_client and has_interactive_assertion
            )
            return {
                "auth_required": True,
                "authenticated": True,
                "auth_method": "oidc",
                "user": {
                    "role": role,
                    "permissions": permissions_for_parish_role(role),
                    "sub": claims.get("sub"),
                    "email": claims.get("email"),
                    "name": claims.get("name"),
                    "groups": groups,
                    "scopes": scopes,
                    "is_service": is_service,
                    "is_human": (
                        bool(claims.get("email"))
                        and issued_to_interactive_client
                        and not is_service
                    ),
                    "tenant_id": tenant.id,
                },
            }
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except Exception as exc:
            logger.warning("Parish OIDC JWT validation failed (tenant=%s): %s", tenant.id, exc)
            raise HTTPException(
                status_code=401,
                detail="Invalid or expired parish OIDC token.",
                headers={"WWW-Authenticate": "Bearer"},
            ) from exc

    raise HTTPException(
        status_code=401,
        detail="Parish staff authentication required.",
        headers={"WWW-Authenticate": "Bearer"},
    )
