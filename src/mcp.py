import os
import re
import hmac
import json
import uuid
import logging
import asyncio
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import jwt
from fastapi import HTTPException

from . import auth as auth_module
from .auth import (
    DEFAULT_TUNNUS_ISSUER,
    PARISH_ROLE_LEVELS,
    _select_signing_key,
    _extract_groups,
    get_admin_oidc_config,
    map_groups_to_roles,
    resolve_parish_role,
    verify_tenant_request_auth,
)
from .adapters import create_adapter
from .linked_events import LinkedEventWrite
from .maps import MapsClient, MapsNotSupported, MapUpstreamError
from .database import db_manager
from .native_events import (
    NativeEventError,
    create_native_event,
    delete_native_event,
    record_to_detail,
    require_sieve_collection,
    update_native_event,
)
from .models import (
    EventCreateRequest,
    EventDetail,
    PublishLogEntry,
    PublishTargetConfig,
    SourceConfig,
    TenantConfig,
)
from .sources import (
    configured_sources,
    default_source,
    effective_sources,
    event_key,
    find_event,
    log_key_filters,
    legacy_source,
    raw_event_id,
    resolve_source,
    storage_key,
)
from .targets import create_target_adapter
from .mcp_privacy import (
    HIDDEN_REFUSAL,
    OwnError,
    caller_identities,
    has_hidden_marker,
    linked_event_view,
    mask_deep,
    mask_text,
    publish_log_view,
    scrub_payload,
    sync_result_view,
    sync_status_view,
    target_config_view,
    tool_failure_message,
    upstream_health_view,
    url_host_view,
    url_path_view,
    viewer_of,
)

logger = logging.getLogger("simple-event-funnel.mcp")

MCP_PROTOCOL_VERSION = "2024-11-05"


def is_platform_mcp_enabled() -> bool:
    return os.getenv("PLATFORM_MCP_ENABLED", "true").strip().lower() in ("1", "true", "yes", "on")


def get_mcp_public_url(request_base_url: str) -> str:
    env_url = os.getenv("PUBLIC_URL", os.getenv("BASE_URL", "")).strip().rstrip("/")
    return env_url or request_base_url.rstrip("/")


MCP_SCOPES_SUPPORTED = ["events:read", "events:write", "mcp", "openid", "profile", "email", "groups"]


def build_protected_resource_metadata(public_url: str, resource_path: str = "/mcp") -> Dict[str, Any]:
    issuer = os.getenv("TUNNUS_ISSUER", DEFAULT_TUNNUS_ISSUER).strip().rstrip("/")
    return {
        "resource": f"{public_url.rstrip('/')}{resource_path}",
        "authorization_servers": [issuer],
        "scopes_supported": list(MCP_SCOPES_SUPPORTED),
        "bearer_methods_supported": ["header"],
    }


def build_www_authenticate_header(
    public_url: str,
    error: Optional[str] = None,
    scope: str = "events:read events:write mcp",
) -> str:
    metadata_url = f"{public_url.rstrip('/')}/.well-known/oauth-protected-resource"
    parts = [f'Bearer resource_metadata="{metadata_url}"', f'scope="{scope}"']
    if error:
        parts.append(f'error="{error}"')
    return ", ".join(parts)


def _claim_list(value: Any) -> List[str]:
    if isinstance(value, str):
        return [value]
    if isinstance(value, list):
        return [v for v in value if isinstance(v, str)]
    return []


def mcp_token_audience_allowed(
    claims: Dict[str, Any],
    scopes: List[str],
    public_url: Optional[str],
    client_ids: List[str],
    tenant_audience: Optional[str] = None,
    tenant_id: Optional[str] = None,
) -> bool:
    """
    Decides whether a validly signed Tunnus JWT was issued for this MCP endpoint. Accepted when one holds:
    1. aud contains the MCP resource URL "<public url>/mcp", or, on a tenant-scoped endpoint,
       "<public url>/<tenant_id>/mcp" for that tenant only;
    2. aud contains one of this app's OIDC client ids, or azp/client_id equals one of them and
       aud names no other http(s) resource;
    3. aud contains the app's service audience (TUNNUS_AUDIENCE / tenant tunnus_audience);
    4. the token carries the events:read or events:write scope (service clients).
    """
    aud_values = _claim_list(claims.get("aud"))
    aud_set = set(aud_values)

    if public_url:
        base = public_url.rstrip("/")
        resource_urls = {f"{base}/mcp"}
        if tenant_id:
            resource_urls.add(f"{base}/{tenant_id}/mcp")
        if aud_set & resource_urls:
            return True

    own_client_ids = {c.strip() for c in client_ids if c and c.strip()}
    if own_client_ids and aud_set & own_client_ids:
        return True
    token_client_id = str(claims.get("azp") or claims.get("client_id") or "")
    other_http_resources = [a for a in aud_values if a.startswith(("http://", "https://"))]
    if token_client_id and token_client_id in own_client_ids and not other_http_resources:
        return True

    service_audiences = {a for a in (auth_module.DEFAULT_TUNNUS_AUDIENCE, (tenant_audience or "").strip()) if a}
    if aud_set & service_audiences:
        return True

    return bool({"events:read", "events:write"} & set(scopes))


async def verify_mcp_bearer_token(
    token: str,
    public_url: Optional[str] = None,
    tenant_audience: Optional[str] = None,
    tenant_id: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Verifies a Bearer token for MCP:
    - Legacy ADMIN_TOKEN / ADMIN_BEARER_TOKEN -> superuser
    - Tunnus JWT (user token with groups, or service token with events:read / events:write scopes),
      which must also be issued for this MCP endpoint (see mcp_token_audience_allowed)
    """
    legacy_tokens = [
        t for t in (os.getenv("ADMIN_TOKEN", "").strip(), os.getenv("ADMIN_BEARER_TOKEN", "").strip()) if t
    ]
    if any(hmac.compare_digest(token, lt) for lt in legacy_tokens):
        return {
            "authenticated": True,
            "is_anonymous": False,
            "is_staff": True,
            "is_superuser": True,
            "sub": "legacy-admin",
            "email": None,
            "groups": ["katrina-superuser"],
            "scopes": ["events:read", "events:write", "mcp"],
            "raw_token": token,
        }

    oidc_cfg = get_admin_oidc_config()
    issuer = (oidc_cfg.get("issuer") or DEFAULT_TUNNUS_ISSUER).strip().rstrip("/")
    try:
        jwks = await auth_module._fetch_jwks(issuer)
        signing_key = _select_signing_key(jwks, token)
        claims = jwt.decode(
            token,
            signing_key,
            algorithms=["RS256", "ES256", "PS256"],
            issuer=issuer,
            options={"verify_aud": False},
        )
        raw_scope = claims.get("scope", "")
        scopes = raw_scope.split() if isinstance(raw_scope, str) else list(raw_scope or [])
        client_ids = [
            os.getenv("PARISH_OIDC_CLIENT_ID", "").strip(),
            os.getenv("ADMIN_OIDC_CLIENT_ID", "").strip(),
            str(oidc_cfg.get("client_id") or ""),
        ]
        if not mcp_token_audience_allowed(claims, scopes, public_url, client_ids, tenant_audience, tenant_id):
            raise jwt.InvalidAudienceError("Token was not issued for this MCP endpoint.")
        is_anon = bool(claims.get("anonymous") is True)
        groups = [] if is_anon else _extract_groups(claims)
        roles = [] if is_anon else map_groups_to_roles(groups, oidc_cfg["role_map"])
        is_superuser = (not is_anon) and (
            "admin" in roles or auth_module._has_global_sieve_admin_group(groups)
        )
        interactive_clients = {
            client_id
            for client_id in (
                os.getenv("PARISH_OIDC_CLIENT_ID", "").strip(),
                os.getenv("ADMIN_OIDC_CLIENT_ID", "").strip(),
            )
            if client_id
        }
        token_client_id = str(claims.get("azp") or claims.get("client_id") or "")
        aud = claims.get("aud")
        aud_values = [aud] if isinstance(aud, str) else (aud if isinstance(aud, list) else [])
        has_interactive_assertion = bool(
            claims.get("auth_time") or claims.get("amr") or claims.get("acr")
        )
        issued_to_interactive_client = token_client_id in interactive_clients or (
            has_interactive_assertion
            and bool(set(aud_values).intersection(interactive_clients))
        )

        return {
            "authenticated": True,
            "is_anonymous": is_anon,
            "is_staff": not is_anon,
            "is_human": (not is_anon) and issued_to_interactive_client and bool(claims.get("email")) and not {
                "events:read", "events:write"
            }.intersection(scopes),
            "is_superuser": is_superuser,
            "sub": claims.get("sub"),
            "email": None if is_anon else claims.get("email"),
            "groups": groups,
            "scopes": scopes,
            "raw_token": token,
        }
    except Exception as exc:
        logger.debug("MCP bearer token verification failed: %s", exc)
        return {
            "authenticated": False,
            "is_anonymous": False,
            "is_staff": False,
            "is_superuser": False,
            "groups": [],
            "scopes": [],
            "raw_token": token,
        }


MAP_TOOL_NAMES = ("list_map_views", "get_map_svg")
PUBLIC_READ_TOOL_NAMES = ("list_events", "get_event", "list_categories", "list_venues", *MAP_TOOL_NAMES)
STAFF_READ_TOOL_NAMES = ("list_publish_targets", "list_publish_logs")
SIEVE_WRITE_TOOL_NAMES = ("create_sieve_event", "update_sieve_event", "delete_sieve_event")
WRITE_TOOL_NAMES = ("create_menoinfo_event", "create_linked_event", "publish_event_to_targets", *SIEVE_WRITE_TOOL_NAMES)
NATIVE_FIELD_KEYS = ("title", "start_time", "end_time", "description", "venue", "venue_address", "category", "url")


# Collection selector shared by the event tools (same name as the ?source= query parameter).
SOURCE_PROP = {
    "source": {
        "type": "string",
        "description": "Event collection (source id from the tenant's sources, e.g. 'kt' or 'katrina', or 'all' for all enabled sources). Omitted = default collection.",
    },
}


def _public_tenant_tools(include_maps: bool = True) -> List[Dict[str, Any]]:
    tools = _all_public_tenant_tools()
    return tools if include_maps else [t for t in tools if t["name"] not in MAP_TOOL_NAMES]


def _all_public_tenant_tools() -> List[Dict[str, Any]]:
    return [
        {
            "name": "list_events",
            "description": "Search and filter upcoming parish events across one or all enabled sources.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "start_date": {"type": "string", "description": "Start date YYYY-MM-DD"},
                    "end_date": {"type": "string", "description": "End date YYYY-MM-DD"},
                    "category": {"type": "string", "description": "Category filter"},
                    "venue": {"type": "string", "description": "Venue filter"},
                    "q": {"type": "string", "description": "Keyword search"},
                    "all_sources": {"type": "boolean", "description": "When true, aggregate events across all enabled sources"},
                    "page": {"type": "integer", "minimum": 1, "default": 1},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 50, "default": 20},
                    **SOURCE_PROP,
                },
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True, "openWorldHint": False},
        },
        {
            "name": "get_event",
            "description": "Get full details and slide snippets for a single Katrina event by ID.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "id": {"type": "string", "description": "Event ID"},
                    **SOURCE_PROP,
                },
                "required": ["id"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True, "openWorldHint": False},
        },
        {
            "name": "list_categories",
            "description": "List event categories and Katrina main groups (paaryhmat).",
            "inputSchema": {"type": "object", "properties": dict(SOURCE_PROP), "additionalProperties": False},
            "annotations": {"readOnlyHint": True, "openWorldHint": False},
        },
        {
            "name": "list_venues",
            "description": "List church venues and addresses.",
            "inputSchema": {"type": "object", "properties": dict(SOURCE_PROP), "additionalProperties": False},
            "annotations": {"readOnlyHint": True, "openWorldHint": False},
        },
        {
            "name": "list_map_views",
            "description": "List saved map views (tenants with maps enabled) with their SVG URL templates.",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
            "annotations": {"readOnlyHint": True, "openWorldHint": False},
        },
        {
            "name": "get_map_svg",
            "description": "Render a saved map view as a Canva-safe SVG with the day's events (tenants with maps enabled).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "slug": {"type": "string", "description": "Map view slug from list_map_views"},
                    "date": {"type": "string", "description": "Date YYYY-MM-DD"},
                    "zoom": {"type": "integer", "minimum": 6, "maximum": 17, "default": 14},
                    "width": {"type": "integer", "minimum": 200, "maximum": 4096},
                    "height": {"type": "integer", "minimum": 200, "maximum": 4096},
                },
                "required": ["slug", "date"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True, "openWorldHint": False},
        },
    ]


def _staff_read_tools() -> List[Dict[str, Any]]:
    return [
        {
            "name": "list_publish_targets",
            "description": "List configured outbound publish targets (Menoinfo/Townbase, Linked Events, Webhook). Secrets, owner and organizer ids and credential values are never shown; config shows only publishing settings, webhook URLs show scheme and host only, and config_keys_hidden counts the rest.",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
            "annotations": {"readOnlyHint": True, "openWorldHint": False},
        },
        {
            "name": "list_publish_logs",
            "description": "List recent outbound publish logs for the tenant. People appear only as 'self' (the caller) or as a member:XXXXXXXX reference; the payload is not shown (has_payload says whether one exists); error text is masked.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "event_id": {"type": "string", "description": "Filter by cached event ID"},
                    "target_id": {"type": "string", "description": "Filter by publish target ID"},
                    "status": {"type": "string", "description": "Filter by status ('success' or 'failed')"},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 200, "default": 50},
                    **SOURCE_PROP,
                },
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True, "openWorldHint": False},
        },
    ]


def _write_tools() -> List[Dict[str, Any]]:
    return [
        {
            "name": "create_menoinfo_event",
            "description": "Create or draft an event on a configured Menoinfo/Townbase target or Menoinfo source tenant (honors enforce_draft_only).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "title": {"type": "string", "description": "Event title"},
                    "start_time": {"type": "string", "description": "ISO 8601 start datetime"},
                    "end_time": {"type": "string", "description": "ISO 8601 end datetime"},
                    "description_html": {"type": "string", "description": "HTML description"},
                    "short_description": {"type": "string", "description": "Short plain-text description"},
                    "venue": {"type": "string", "description": "Venue name"},
                    "venue_address": {"type": "string", "description": "Venue street address"},
                    "lat": {"type": "number", "description": "Latitude"},
                    "lng": {"type": "number", "description": "Longitude"},
                    "categories": {"type": "array", "items": {"type": "string"}},
                    "collections": {"type": "array", "items": {"type": "string"}},
                    "hashtags": {"type": "array", "items": {"type": "string"}},
                    "link_url": {"type": "string", "description": "External event URL"},
                    "email": {"type": "string", "description": "Contact email"},
                    "save_as_draft": {"type": "boolean", "description": "Save as draft (overridden to true if enforce_draft_only is enabled)"},
                    "target_id": {"type": "string", "description": "Optional specific Menoinfo/Townbase publish target ID"},
                    "source": {"type": "string", "description": "Optional specific Menoinfo/Townbase source ID"},
                },
                "required": ["title", "start_time"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": False, "openWorldHint": True},
        },
        {
            "name": "create_linked_event",
            "description": "Create or draft an event on a configured Linked Events target or linked-events source tenant.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "name": {"type": "string", "description": "Event name/title"},
                    "start_time": {"type": "string", "description": "ISO 8601 start datetime"},
                    "end_time": {"type": "string", "description": "ISO 8601 end datetime"},
                    "description": {"type": "string", "description": "Event description"},
                    "short_description": {"type": "string", "description": "Short description"},
                    "info_url": {"type": "string", "description": "Event info URL (https://...)"},
                    "location_id": {"type": "string", "description": "Linked Events place ID (e.g. tprek:123)"},
                    "venue": {"type": "string", "description": "Venue name / extra info"},
                    "venue_address": {"type": "string", "description": "Venue address"},
                    "keyword_ids": {"type": "array", "items": {"type": "string"}, "description": "Linked Events keyword IDs"},
                    "local_id": {"type": "string", "description": "Optional local ID for source-mode create"},
                    "save_as_draft": {"type": "boolean", "description": "Save as draft (overridden to true if enforce_draft_only is enabled)"},
                    "target_id": {"type": "string", "description": "Optional specific Linked Events publish target ID"},
                    "source": {"type": "string", "description": "Optional specific linked-events source ID"},
                },
                "required": ["name", "start_time"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": False, "openWorldHint": True},
        },
        {
            "name": "publish_event_to_targets",
            "description": "Publish or draft an existing cached event ID to one or more configured targets and log results.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "event_id": {"type": "string", "description": "Cached event ID"},
                    "target_ids": {"type": "array", "items": {"type": "string"}, "minItems": 1, "description": "Target IDs to publish to"},
                    "mode_override": {"type": "string", "enum": ["draft", "published"], "description": "Optional draft/published override"},
                    "dry_run": {"type": "boolean", "default": False, "description": "Build payloads without sending"},
                    **SOURCE_PROP,
                },
                "required": ["event_id", "target_ids"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": False, "openWorldHint": True},
        },
        {
            "name": "create_sieve_event",
            "description": "Create an event inside Sieve itself (a 'sieve' own-events collection, not a publish target). Times without an offset are Helsinki time.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "title": {"type": "string", "description": "Event title"},
                    "start_time": {"type": "string", "description": "ISO 8601 start datetime"},
                    "end_time": {"type": "string", "description": "ISO 8601 end datetime, not before start_time"},
                    "description": {"type": "string", "description": "Plain-text description"},
                    "venue": {"type": "string", "description": "Venue name"},
                    "venue_address": {"type": "string", "description": "Venue street address"},
                    "category": {"type": "string", "description": "Category (default 'Yleinen')"},
                    "url": {"type": "string", "description": "Event link (http or https)"},
                    **SOURCE_PROP,
                },
                "required": ["title", "start_time"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": False, "openWorldHint": False},
        },
        {
            "name": "update_sieve_event",
            "description": "Edit a Sieve-native event. Omitted fields are kept; null clears an optional field.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "event_id": {"type": "string", "description": "Sieve-native event ID ('sieve-...')"},
                    "title": {"type": ["string", "null"]},
                    "start_time": {"type": ["string", "null"]},
                    "end_time": {"type": ["string", "null"]},
                    "description": {"type": ["string", "null"]},
                    "venue": {"type": ["string", "null"]},
                    "venue_address": {"type": ["string", "null"]},
                    "category": {"type": ["string", "null"]},
                    "url": {"type": ["string", "null"]},
                    **SOURCE_PROP,
                },
                "required": ["event_id"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": False, "openWorldHint": False},
        },
        {
            "name": "delete_sieve_event",
            "description": "Delete a Sieve-native event (soft delete; the event leaves the collection).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "event_id": {"type": "string", "description": "Sieve-native event ID ('sieve-...')"},
                    **SOURCE_PROP,
                },
                "required": ["event_id"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": False, "openWorldHint": False},
        },
    ]


def _resolve_mcp_permissions(tenant_cfg: TenantConfig, auth_ctx: Dict[str, Any]) -> Dict[str, Any]:
    """
    Resolves read/write permissions for a caller on a tenant's MCP endpoint.
    Supports legacy ADMIN_TOKEN, superusers, service tokens (events:read / events:write),
    and Tunnus parish groups (parish/<tenant>/sieve-read < sieve-write < sieve-config < sieve-admin).
    """
    authenticated = bool(auth_ctx.get("authenticated"))
    is_anonymous = bool(auth_ctx.get("is_anonymous"))
    is_superuser = bool(auth_ctx.get("is_superuser"))
    scopes = set(auth_ctx.get("scopes") or [])
    groups = list(auth_ctx.get("groups") or [])

    if authenticated and is_superuser:
        return {"role": "admin", "can_read": True, "can_write": True, "has_service_scope": False}

    has_service_write = authenticated and ("events:write" in scopes)
    has_service_read = authenticated and (("events:read" in scopes) or has_service_write)

    parish_role: Optional[str] = None
    if authenticated and not is_anonymous and groups:
        admin_groups = get_admin_oidc_config()["admin_groups"]
        parish_role = resolve_parish_role(tenant_cfg, groups, admin_groups)

    role_rank = PARISH_ROLE_LEVELS.get(parish_role or "", 0)
    can_read = has_service_read or role_rank >= PARISH_ROLE_LEVELS["read"]
    can_write = has_service_write or role_rank >= PARISH_ROLE_LEVELS["write"]

    return {
        "role": parish_role or ("service-write" if has_service_write else ("service-read" if has_service_read else None)),
        "can_read": can_read,
        "can_write": can_write,
        "has_service_scope": has_service_read,
    }


def _tenant_tools_for_caller(tenant_cfg: TenantConfig, auth_ctx: Dict[str, Any]) -> List[Dict[str, Any]]:
    tools = list(_public_tenant_tools(MapsClient(tenant_cfg).enabled))
    perms = _resolve_mcp_permissions(tenant_cfg, auth_ctx)
    if perms["can_read"]:
        tools.extend(_staff_read_tools())
    if perms["can_write"]:
        tools.extend(_write_tools())
    return tools


def _platform_superuser_tools() -> List[Dict[str, Any]]:
    tenant_prop = {"tenant": {"type": "string", "description": "Tenant ID (defaults to default tenant)"}}
    tenant_tools = []
    for tool in [*_public_tenant_tools(), *_staff_read_tools(), *_write_tools()]:
        props = dict(tool["inputSchema"].get("properties", {}))
        props.update(tenant_prop)
        tenant_tools.append({
            **tool,
            "inputSchema": {**tool["inputSchema"], "properties": props},
        })

    return [
        {
            "name": "list_tenants",
            "description": "[Superuser] List all configured parish tenants in SiEvE (simple-event-funnel).",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
            "annotations": {"readOnlyHint": True, "openWorldHint": False},
        },
        *tenant_tools,
        {
            "name": "sync_tenant",
            "description": "[Superuser] Trigger an immediate upstream sync to PostgreSQL for a tenant: every enabled collection, or one with 'source'.",
            "inputSchema": {"type": "object", "properties": {**tenant_prop, **SOURCE_PROP}, "additionalProperties": False},
            "annotations": {"readOnlyHint": False, "idempotentHint": True, "openWorldHint": True},
        },
        {
            "name": "get_sync_status",
            "description": "[Superuser] Inspect database cache and last sync status for a tenant collection.",
            "inputSchema": {"type": "object", "properties": {**tenant_prop, **SOURCE_PROP}, "additionalProperties": False},
            "annotations": {"readOnlyHint": True, "openWorldHint": False},
        },
        {
            "name": "get_tenant_health",
            "description": "[Superuser] Inspect Katrina upstream reachability and tenant diagnostics.",
            "inputSchema": {"type": "object", "properties": dict(tenant_prop), "additionalProperties": False},
            "annotations": {"readOnlyHint": True, "openWorldHint": False},
        },
    ]


def _oauth_challenge_result(
    public_url: str,
    message: str,
    scope: str = "events:read events:write mcp",
) -> Dict[str, Any]:
    return {
        "content": [{"type": "text", "text": message}],
        "isError": True,
        "_meta": {
            "mcp/www_authenticate": [build_www_authenticate_header(public_url, scope=scope)],
        },
    }


def _ok_result(data: Any) -> Dict[str, Any]:
    return {
        "content": [{"type": "text", "text": json.dumps(data, ensure_ascii=False, indent=2)}],
        "isError": False,
    }


def _err_result(message: str) -> Dict[str, Any]:
    return {
        "content": [{"type": "text", "text": message}],
        "isError": True,
    }


async def _resolve_mcp_tenant(tenant_id: Optional[str]) -> TenantConfig:
    await db_manager.ensure_default_tenant()
    requested = (tenant_id or "").strip()
    if requested:
        found = await db_manager.get_tenant(requested)
        if not found or not found.enabled:
            raise HTTPException(status_code=404, detail=f"Tenant '{requested}' not found or disabled.")
        return found
    default_tenant = await db_manager.get_default_tenant()
    if not default_tenant or not default_tenant.enabled:
        raise HTTPException(status_code=503, detail="No active tenant configured.")
    return default_tenant


async def handle_mcp_request(
    payload: Dict[str, Any],
    auth_ctx: Dict[str, Any],
    public_url: str,
    get_events_fn: Any,
    sync_fn: Any,
    get_client_fn: Any,
    scoped_tenant: Optional[TenantConfig] = None,
) -> Optional[Dict[str, Any]]:
    """
    Handles a single JSON-RPC 2.0 MCP request.
    - When scoped_tenant is None: Platform-level MCP (superuser only).
    - When scoped_tenant is provided: Per-tenant public MCP (read-only public tools).
    """
    req_id = payload.get("id")
    method = payload.get("method")
    params = payload.get("params") or {}

    if method == "notifications/initialized":
        return None

    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {"tools": {}},
                "serverInfo": {
                    "name": f"sieve-mcp-{scoped_tenant.id}" if scoped_tenant else "sieve-platform-mcp",
                    "version": "1.1.0",
                },
            },
        }

    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}

    if method == "tools/list":
        tools = _tenant_tools_for_caller(scoped_tenant, auth_ctx) if scoped_tenant else _platform_superuser_tools()
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {"tools": tools},
        }

    if method == "tools/call":
        name = params.get("name")
        args = params.get("arguments") or {}
        try:
            result = await _execute_tool(
                name=name,
                args=args,
                auth_ctx=auth_ctx,
                public_url=public_url,
                get_events_fn=get_events_fn,
                sync_fn=sync_fn,
                get_client_fn=get_client_fn,
                scoped_tenant=scoped_tenant,
            )
        except Exception as exc:  # a tool error, never a 500 or a raw exception text
            result = _err_result(tool_failure_message(f"Tool '{name}' failed", exc))
        return {"jsonrpc": "2.0", "id": req_id, "result": result}

    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {"code": -32601, "message": f"Method not found: {method}"},
    }


def _source_arg(tenant_cfg: TenantConfig, args: Dict[str, Any]) -> Tuple[Optional[SourceConfig], Optional[Dict[str, Any]]]:
    """The collection named by the 'source' argument (default collection when omitted), or an error result."""
    try:
        return resolve_source(tenant_cfg, args.get("source")), None
    except HTTPException as exc:
        return None, _err_result(str(exc.detail))


def _storage_key_for(tenant_cfg: TenantConfig, source_cfg: Optional[SourceConfig]) -> str:
    return storage_key(tenant_cfg, source_cfg or default_source(tenant_cfg) or legacy_source(tenant_cfg))


def _source_as_tenant(tenant_cfg: TenantConfig, src: SourceConfig) -> TenantConfig:
    return tenant_cfg.model_copy(
        update={
            "source_type": src.type,
            "base_url": src.base_url,
            "srktunnus": src.srktunnus,
            "srknimi": src.srknimi,
            "tunnus": src.tunnus,
            "paaryhma": src.paaryhma,
            "events_endpoint": src.events_endpoint,
            "groups_endpoint": src.groups_endpoint,
            "mock_mode": src.mock_mode,
            "source_config": dict(src.source_config or {}),
        }
    )


def _to_safe_target_view(t: PublishTargetConfig) -> Dict[str, Any]:
    """A publish target without secrets or people: config by allowlist, credential values never shown."""
    is_personal = t.target_type in ("townbase", "menoinfo", "linked-events")
    creds = (
        {}
        if is_personal
        else {k: v for k, v in (t.credentials or {}).items() if v is not None and str(v) != ""}
    )
    safe_config, config_keys_hidden = target_config_view(dict(t.config or {}))
    return {
        "id": t.id,
        "tenant_id": t.tenant_id,
        "name": t.name,
        "target_type": t.target_type,
        "enabled": t.enabled,
        "default_publish_state": t.default_publish_state,
        "enforce_draft_only": bool((t.config or {}).get("enforce_draft_only")),
        "config": safe_config,
        "config_keys_hidden": config_keys_hidden,
        "has_credentials": bool(creds),
        "credential_keys": sorted(creds.keys()),
        "created_at": t.created_at,
        "updated_at": t.updated_at,
    }


def _actor_from_auth(auth_ctx: Dict[str, Any]) -> str:
    return str(auth_ctx.get("email") or auth_ctx.get("sub") or "mcp")


def _human_mcp_user_id(auth_ctx: Dict[str, Any]) -> Optional[str]:
    user_id = str(auth_ctx.get("sub") or "").strip()
    groups = list(auth_ctx.get("groups") or [])
    scopes = set(auth_ctx.get("scopes") or [])
    if (
        not auth_ctx.get("authenticated")
        or auth_ctx.get("is_anonymous")
        or not auth_ctx.get("is_staff")
        or not auth_ctx.get("is_human")
        or not user_id
        or not groups
        or scopes.intersection({"events:read", "events:write"})
    ):
        return None
    return user_id


async def _personal_target_for_human(
    tenant_cfg: TenantConfig,
    target: PublishTargetConfig,
    auth_ctx: Dict[str, Any],
) -> PublishTargetConfig:
    user_id = _human_mcp_user_id(auth_ctx)
    if not user_id:
        raise OwnError("Menoinfo sending requires a signed-in human Tunnus user.")
    service = "linked-events" if target.target_type == "linked-events" else "menoinfo"
    credential = await db_manager.get_user_credential(
        tenant_cfg.id, user_id, service, "target", target.id
    )
    if not credential or not credential.password:
        label = "Linked Events API key" if service == "linked-events" else "Menoinfo login"
        raise OwnError(
            f"Save your own {label} for target '{target.id}' before sending."
        )
    credentials = (
        {"api_key": credential.password}
        if service == "linked-events"
        else {"email": credential.email, "password": credential.password}
    )
    return target.model_copy(
        update={
            "credentials": credentials,
            "config": {**(target.config or {}), "_human_credential_bound": True},
        }
    )


async def _find_event_across_sources(
    tenant_cfg: TenantConfig,
    get_events_fn: Any,
    event_id: str,
    source_param: Optional[str] = None,
) -> Tuple[Optional[EventDetail], Optional[str], Optional[Dict[str, Any]]]:
    req_src = (source_param or "").strip()
    if req_src and req_src.lower() != "all":
        try:
            src_cfg = resolve_source(tenant_cfg, req_src)
        except HTTPException as exc:
            return None, None, _err_result(str(exc.detail))
        events = await get_events_fn(tenant_cfg, src_cfg)
        ev = find_event(events, event_id)
        return ev, src_cfg.id, None

    sources = effective_sources(tenant_cfg)
    if not sources:
        return None, None, _err_result(f"Tenant '{tenant_cfg.id}' has no enabled event source.")
    for src in sources:
        try:
            events = await get_events_fn(tenant_cfg, src)
        except Exception as exc:
            logger.warning("Failed loading source=%s for tenant=%s: %s", src.id, tenant_cfg.id, exc)
            continue
        ev = find_event(events, event_id)
        if ev is not None:
            return ev, src.id, None
    return None, None, None


async def _execute_tool(
    name: str,
    args: Dict[str, Any],
    auth_ctx: Dict[str, Any],
    public_url: str,
    get_events_fn: Any,
    sync_fn: Any,
    get_client_fn: Any,
    scoped_tenant: Optional[TenantConfig],
) -> Dict[str, Any]:
    # Platform-level MCP is strictly for superusers (katrina-superuser / ADMIN_TOKEN)
    if scoped_tenant is None:
        if not auth_ctx.get("authenticated"):
            return _oauth_challenge_result(
                public_url,
                "Platform MCP requires Tunnus superuser authentication (katrina-superuser).",
            )
        if not auth_ctx.get("is_superuser"):
            return _err_result("Forbidden: platform MCP requires the superuser role (katrina-superuser).")

        if name == "list_tenants":
            await db_manager.ensure_default_tenant()
            tenants = await db_manager.list_tenants()
            return _ok_result({
                "tenants": [
                    {
                        "id": t.id,
                        "name": t.name,
                        "enabled": t.enabled,
                        "is_default": t.is_default,
                        "auth_mode": t.auth_mode,
                        "mcp_enabled": t.mcp_enabled,
                    }
                    for t in tenants
                ]
            })

        try:
            tenant_cfg = await _resolve_mcp_tenant(args.get("tenant"))
        except HTTPException as exc:
            return _err_result(str(exc.detail))
    else:
        allowed_tenant_tools = (*PUBLIC_READ_TOOL_NAMES, *STAFF_READ_TOOL_NAMES, *WRITE_TOOL_NAMES)
        if name not in allowed_tenant_tools:
            return _err_result(f"Tool '{name}' is not available on per-tenant MCP.")
        tenant_cfg = scoped_tenant
        perms = _resolve_mcp_permissions(tenant_cfg, auth_ctx)

        if name in STAFF_READ_TOOL_NAMES and not perms["can_read"]:
            if not auth_ctx.get("authenticated"):
                return _oauth_challenge_result(
                    public_url,
                    f"Authentication required: '{name}' requires read permission (parish/{tenant_cfg.id}/sieve-read or events:read scope).",
                    scope="events:read mcp",
                )
            return _err_result(
                f"Forbidden: '{name}' requires read permission (parish/{tenant_cfg.id}/sieve-read or events:read scope)."
            )

        if name in WRITE_TOOL_NAMES and not perms["can_write"]:
            if not auth_ctx.get("authenticated"):
                return _oauth_challenge_result(
                    public_url,
                    f"Authentication required: '{name}' requires write permission (parish/{tenant_cfg.id}/sieve-write or events:write scope).",
                    scope="events:write mcp",
                )
            role_desc = (
                f"caller has 'sieve-{perms['role']}'"
                if perms.get("role")
                else ("anonymous caller" if auth_ctx.get("is_anonymous") else "missing write role")
            )
            return _err_result(
                f"Forbidden: '{name}' requires write permission (parish/{tenant_cfg.id}/sieve-write or events:write scope); {role_desc}."
            )

        if name in PUBLIC_READ_TOOL_NAMES and tenant_cfg.auth_mode != "none" and not perms["has_service_scope"]:
            try:
                await verify_tenant_request_auth(tenant_cfg, auth_ctx.get("raw_token"))
            except HTTPException as exc:
                return _oauth_challenge_result(public_url, str(exc.detail), scope="events:read mcp")

    # A masked marker in a write would overwrite the real value with the mask: refuse it.
    if name in WRITE_TOOL_NAMES and has_hidden_marker(args):
        return _err_result(HIDDEN_REFUSAL)

    all_sources_requested = bool(args.get("all_sources")) or str(args.get("source") or "").strip().lower() == "all"
    source_cfg: Optional[SourceConfig] = None
    if name in ("list_categories", "list_venues", "get_sync_status") or (
        name in ("list_events", "get_event") and not all_sources_requested
    ):
        source_cfg, err = _source_arg(tenant_cfg, args)
        if err is not None:
            return err
    if name == "sync_tenant" and str(args.get("source") or "").strip():
        source_cfg, err = _source_arg(tenant_cfg, args)
        if err is not None:
            return err

    if name == "list_events":
        if all_sources_requested:
            enabled = effective_sources(tenant_cfg)
            if not enabled:
                return _err_result(f"Tenant '{tenant_cfg.id}' has no enabled event source.")
            events_with_src: List[Tuple[str, EventDetail]] = []
            seen_keys = set()
            for src in enabled:
                try:
                    src_events = await get_events_fn(tenant_cfg, src)
                except Exception as exc:
                    logger.warning("Failed loading source=%s for tenant=%s: %s", src.id, tenant_cfg.id, exc)
                    continue
                for ev in src_events:
                    dedup_key = (src.id, ev.id)
                    if dedup_key not in seen_keys:
                        seen_keys.add(dedup_key)
                        events_with_src.append((src.id, ev))
            events_with_src.sort(key=lambda pair: pair[1].start_time)
            source_label = "all"
            sources_list = [s.id for s in enabled]
        else:
            assert source_cfg is not None
            raw_events = await get_events_fn(tenant_cfg, source_cfg)
            events_with_src = [(source_cfg.id, ev) for ev in raw_events]
            source_label = source_cfg.id
            sources_list = [source_cfg.id]

        start_date = args.get("start_date")
        end_date = args.get("end_date")
        category = args.get("category")
        venue = args.get("venue")
        q = args.get("q")
        page = max(1, int(args.get("page", 1)))
        limit = min(50, max(1, int(args.get("limit", 20))))

        if start_date:
            events_with_src = [(sid, e) for sid, e in events_with_src if e.start_time[:10] >= str(start_date)]
        if end_date:
            events_with_src = [(sid, e) for sid, e in events_with_src if e.start_time[:10] <= str(end_date)]
        if category and str(category).lower() != "kaikki":
            cat_l = str(category).lower()
            events_with_src = [
                (sid, e) for sid, e in events_with_src
                if cat_l in e.category.lower() or any(cat_l in c.lower() for c in e.categories)
            ]
        if venue and str(venue).lower() != "kaikki":
            ven_l = str(venue).lower()
            events_with_src = [(sid, e) for sid, e in events_with_src if ven_l in e.venue.lower()]
        if q:
            q_l = str(q).lower()
            events_with_src = [
                (sid, e) for sid, e in events_with_src
                if q_l in e.title.lower() or q_l in e.description_clean.lower() or q_l in e.venue.lower()
            ]

        total = len(events_with_src)
        offset = (page - 1) * limit
        page_items = [
            {
                "id": e.id,
                "source": sid,
                "title": e.title,
                "start_time": e.start_time,
                "end_time": e.end_time,
                "date_display": e.date_display,
                "time_display": e.time_display,
                "venue": e.venue,
                "category": e.category,
                "link_url": e.link_url,
            }
            for sid, e in events_with_src[offset : offset + limit]
        ]
        return _ok_result({
            "tenant": tenant_cfg.id,
            "source": source_label,
            "sources": sources_list,
            "total": total,
            "page": page,
            "limit": limit,
            "items": page_items,
        })

    if name == "get_event":
        ev_id = str(args.get("id", "")).strip()
        if not ev_id:
            return _err_result("Parameter 'id' is required.")
        if all_sources_requested:
            ev, found_src_id, err = await _find_event_across_sources(tenant_cfg, get_events_fn, ev_id, "all")
            if err is not None:
                return err
            if ev is not None:
                return _ok_result({**ev.model_dump(), "source": found_src_id})
            return _err_result(f"Event '{ev_id}' not found in any enabled source of tenant '{tenant_cfg.id}'.")
        assert source_cfg is not None
        events = await get_events_fn(tenant_cfg, source_cfg)
        ev = find_event(events, ev_id)
        if ev is not None:
            return _ok_result(ev.model_dump())
        return _err_result(f"Event '{ev_id}' not found in source '{source_cfg.id}' of tenant '{tenant_cfg.id}'.")

    if name == "list_categories":
        events = await get_events_fn(tenant_cfg, source_cfg)
        cats = sorted({c for e in events for c in ([e.category] + list(e.categories)) if c})
        client = get_client_fn(tenant_cfg, source_cfg)
        main_groups = await client.fetch_main_groups()
        return _ok_result({"tenant": tenant_cfg.id, "source": source_cfg.id, "categories": cats, "main_groups": main_groups})

    if name == "list_venues":
        events = await get_events_fn(tenant_cfg, source_cfg)
        venues = {}
        for e in events:
            if e.venue and e.venue not in venues:
                venues[e.venue] = {"name": e.venue, "address": e.venue_address}
        return _ok_result({"tenant": tenant_cfg.id, "source": source_cfg.id, "venues": list(venues.values())})

    if name in ("list_map_views", "get_map_svg"):
        maps = MapsClient(tenant_cfg)
        try:
            if name == "list_map_views":
                data = mask_deep(await maps.list_map_views())
                for view in data.get("views", []):
                    view["svg_url_template"] = f"/api/v1/maps/{view.get('slug')}/{{date}}/{{zoom}}.svg?tenant={tenant_cfg.id}"
                return _ok_result({"tenant": tenant_cfg.id, **data})
            slug = str(args.get("slug", "")).strip()
            day = str(args.get("date", "")).strip()
            try:
                zoom = int(args.get("zoom", 14))
                datetime.strptime(day, "%Y-%m-%d")
            except ValueError:
                return _err_result("Parameters 'date' (YYYY-MM-DD) and 'zoom' (6-17) must be valid.")
            if not re.fullmatch(r"[a-z0-9-]{1,80}", slug) or not 6 <= zoom <= 17:
                return _err_result("Parameters 'slug' or 'zoom' are invalid.")
            svg, headers = await maps.fetch_map_svg(slug, day, zoom, args.get("width"), args.get("height"))
            payload: Dict[str, Any] = {"tenant": tenant_cfg.id, "slug": slug, "date": day, "zoom": zoom, "svg": svg.decode("utf-8")}
            if headers.get("X-Sieve-Map-Warning"):
                payload["warning"] = mask_text(headers["X-Sieve-Map-Warning"])
            return _ok_result(payload)
        except MapsNotSupported:
            return _err_result("This tenant's event source has no map views.")
        except MapUpstreamError as exc:
            return _err_result(tool_failure_message("Map upstream error", exc))

    if name == "list_publish_targets":
        targets = await db_manager.list_targets(tenant_cfg.id)
        return _ok_result({
            "tenant": tenant_cfg.id,
            "targets": [_to_safe_target_view(t) for t in targets],
        })

    if name == "list_publish_logs":
        src_cfg, err = _source_arg(tenant_cfg, args)
        if err is not None:
            return err
        assert src_cfg is not None
        limit = min(200, max(1, int(args.get("limit", 50))))
        raw_event = str(args.get("event_id") or "").strip()
        if raw_event:
            logs = await db_manager.list_publish_logs(
                tenant_cfg.id,
                event_id=event_key(tenant_cfg, src_cfg, raw_event),
                target_id=args.get("target_id"),
                status=args.get("status"),
                limit=limit,
            )
        else:
            log_prefix, log_excludes = log_key_filters(tenant_cfg, src_cfg)
            logs = await db_manager.list_publish_logs(
                tenant_cfg.id,
                target_id=args.get("target_id"),
                status=args.get("status"),
                limit=limit,
                event_key_prefix=log_prefix,
                exclude_event_key_prefixes=log_excludes,
            )
        viewer = viewer_of(auth_ctx)
        identities = caller_identities(auth_ctx)
        webhook_ids = [t.id for t in await db_manager.list_targets(tenant_cfg.id) if t.target_type == "webhook"]
        return _ok_result({
            "tenant": tenant_cfg.id,
            "source": src_cfg.id,
            "logs": [
                publish_log_view(
                    lg,
                    event_id=raw_event_id(tenant_cfg, src_cfg, lg.event_id),
                    tenant_id=tenant_cfg.id,
                    viewer=viewer,
                    identities=identities,
                    webhook_target_ids=webhook_ids,
                )
                for lg in logs
            ],
        })

    if name in SIEVE_WRITE_TOOL_NAMES:
        return await _handle_sieve_write(name, tenant_cfg, args, _actor_from_auth(auth_ctx))

    if name == "create_menoinfo_event":
        return await _handle_create_menoinfo_event(
            tenant_cfg, args, _actor_from_auth(auth_ctx), auth_ctx
        )

    if name == "create_linked_event":
        return await _handle_create_linked_event(
            tenant_cfg, args, _actor_from_auth(auth_ctx), auth_ctx
        )

    if name == "publish_event_to_targets":
        return await _handle_publish_event_to_targets(
            tenant_cfg, args, get_events_fn, _actor_from_auth(auth_ctx), auth_ctx
        )

    if name == "sync_tenant":
        try:
            result = await sync_fn(tenant_cfg, source_cfg)
        except Exception as exc:
            prefix = f"Sync of source '{source_cfg.id}' failed" if source_cfg else "Sync failed"
            return _err_result(tool_failure_message(prefix, exc))
        status_info = await db_manager.get_sync_status(tenant_id=_storage_key_for(tenant_cfg, source_cfg))
        return _ok_result({
            **sync_result_view(result),
            "tenant_id": tenant_cfg.id,
            "backend": status_info.get("backend", "in-memory"),
            "synced_at": datetime.now().isoformat(),
        })

    if name == "get_sync_status":
        status_info = await db_manager.get_sync_status(tenant_id=_storage_key_for(tenant_cfg, source_cfg))
        return _ok_result(sync_status_view(status_info))

    if name == "get_tenant_health":
        client = get_client_fn(tenant_cfg)
        sync_info = await db_manager.get_sync_status(tenant_id=tenant_cfg.id)
        return _ok_result({
            "tenant_id": tenant_cfg.id,
            "katrina_upstream": upstream_health_view(client.get_health()),
            "cache": sync_status_view(sync_info),
        })

    return _err_result(f"Unknown tool: {name}")


def _build_synthetic_event_detail(
    event_id: str,
    title: str,
    start_time: str,
    end_time: Optional[str] = None,
    description_html: str = "",
    short_description: Optional[str] = None,
    venue: Optional[str] = None,
    venue_address: Optional[str] = None,
    categories: Optional[List[str]] = None,
    link_url: Optional[str] = None,
) -> EventDetail:
    from .models import SlideSnippets
    from .normalizer import clean_html_text

    desc_clean = clean_html_text(description_html) or (short_description or "")
    cat_list = [str(c) for c in (categories or []) if str(c)]
    return EventDetail(
        id=event_id,
        title=title,
        start_time=start_time,
        end_time=end_time,
        date_display=start_time[:10],
        time_display=start_time[11:16] if len(start_time) >= 16 else "",
        venue=venue or "",
        venue_address=venue_address,
        category=cat_list[0] if cat_list else "Tapahtuma",
        categories=cat_list,
        link_url=link_url,
        description_raw_html=description_html or None,
        description_clean=desc_clean,
        slide_snippets=SlideSnippets(
            headline=title,
            time_and_venue=f"{start_time[:10]} {venue or ''}".strip(),
            short_body=(short_description or desc_clean)[:200],
            full_slide_block=title,
        ),
    )


async def _find_target_for_types(
    tenant_id: str,
    target_types: Tuple[str, ...],
    explicit_target_id: Optional[str] = None,
) -> Tuple[Optional[PublishTargetConfig], Optional[Dict[str, Any]]]:
    if explicit_target_id:
        target = await db_manager.get_target(tenant_id, explicit_target_id)
        if not target or not target.enabled:
            return None, _err_result(f"Publish target '{explicit_target_id}' not found or disabled.")
        if target.target_type not in target_types:
            return None, _err_result(
                f"Publish target '{explicit_target_id}' has type '{target.target_type}', expected {target_types}."
            )
        return target, None
    targets = await db_manager.list_targets(tenant_id)
    for t in targets:
        if t.enabled and t.target_type in target_types:
            return t, None
    return None, None


def _find_source_for_types(
    tenant_cfg: TenantConfig,
    source_types: Tuple[str, ...],
    explicit_source_id: Optional[str] = None,
) -> Tuple[Optional[SourceConfig], Optional[Dict[str, Any]]]:
    if explicit_source_id:
        try:
            src = resolve_source(tenant_cfg, explicit_source_id)
        except HTTPException as exc:
            return None, _err_result(str(exc.detail))
        if src.type not in source_types:
            return None, _err_result(f"Source '{explicit_source_id}' has type '{src.type}', expected {source_types}.")
        return src, None
    for src in effective_sources(tenant_cfg):
        if src.type in source_types:
            return src, None
    return None, None


def _shown_external_url(target: PublishTargetConfig, url: Optional[str]) -> Optional[str]:
    """A webhook's URL is its endpoint and may carry a secret in the path: scheme and host only."""
    if not url:
        return None
    if target.target_type == "webhook":
        return url_host_view(url)
    return url_path_view(url)


async def _publish_event_to_target(
    tenant_cfg: TenantConfig,
    event: EventDetail,
    target: PublishTargetConfig,
    actor: str,
    mode_override: Optional[str] = None,
    dry_run: bool = False,
    auth_ctx: Optional[Dict[str, Any]] = None,
    source: Optional[SourceConfig] = None,
) -> Dict[str, Any]:
    # Overrides, publish state and logs are keyed per collection (event_key); the payload uses the raw event.
    src = source or default_source(tenant_cfg) or legacy_source(tenant_cfg)
    key = event_key(tenant_cfg, src, event.id)
    ov = await db_manager.get_override(tenant_cfg.id, key, target.id)
    if ov and not ov.included:
        return {"target_id": target.id, "ok": False, "skipped": True, "error": "Event is excluded for this target."}

    requested_state = mode_override or (ov.publish_state if ov else target.default_publish_state)
    if target.target_type in ("townbase", "menoinfo", "linked-events") and not dry_run:
        try:
            target = await _personal_target_for_human(
                tenant_cfg, target, auth_ctx or {}
            )
        except OwnError as exc:
            return {"target_id": target.id, "ok": False, "error": mask_text(str(exc))}
    adapter = create_target_adapter(target)
    pub_state = adapter.effective_publish_state(requested_state)  # type: ignore[arg-type]
    built_payload = adapter.build_payload(event, ov, pub_state)

    if dry_run:
        return {
            "target_id": target.id,
            "ok": True,
            "dry_run": True,
            "publish_state": pub_state,
            "enforce_draft_only": adapter.enforce_draft_only,
            "payload": scrub_payload(built_payload, event.model_dump(mode="json")),
        }

    prev_logs = await db_manager.list_publish_logs(
        tenant_cfg.id, event_id=key, target_id=target.id, status="success", limit=1
    )
    existing_ext_id = prev_logs[0].external_event_id if prev_logs else None
    action = "draft" if pub_state == "draft" else ("update" if existing_ext_id else "publish")
    now_iso = datetime.now(timezone.utc).isoformat()
    log_id = uuid.uuid4().hex[:16]
    await db_manager.add_publish_log(
        PublishLogEntry(
            id=log_id,
            tenant_id=tenant_cfg.id,
            event_id=key,
            target_id=target.id,
            action=action,  # type: ignore[arg-type]
            status="pending",
            payload_snapshot=built_payload,
            triggered_by=actor,
            created_at=now_iso,
        ),
        require_durable=True,
    )

    try:
        pub_res = await adapter.publish_event(event, ov, existing_ext_id, pub_state)
        entry = PublishLogEntry(
            id=log_id,
            tenant_id=tenant_cfg.id,
            event_id=key,
            target_id=target.id,
            action=action,  # type: ignore[arg-type]
            status="success",
            external_event_id=pub_res.get("external_event_id"),
            external_url=pub_res.get("external_url"),
            response_status=pub_res.get("response_status"),
            payload_snapshot=built_payload,
            triggered_by=actor,
            created_at=now_iso,
            completed_at=datetime.now(timezone.utc).isoformat(),
        )
        await db_manager.add_publish_log(entry)
        return {
            "target_id": target.id,
            "ok": True,
            "action": action,
            "publish_state": pub_state,
            "enforce_draft_only": adapter.enforce_draft_only,
            "external_event_id": entry.external_event_id,
            "external_url": _shown_external_url(target, entry.external_url),
            "mock_mode": bool(pub_res.get("mock_mode")),
        }
    except asyncio.CancelledError:
        await asyncio.shield(
            db_manager.add_publish_log(
                PublishLogEntry(
                    id=log_id,
                    tenant_id=tenant_cfg.id,
                    event_id=key,
                    target_id=target.id,
                    action=action,  # type: ignore[arg-type]
                    status="failed",
                    error_message="Publish cancelled.",
                    payload_snapshot=built_payload,
                    triggered_by=actor,
                    created_at=now_iso,
                    completed_at=datetime.now(timezone.utc).isoformat(),
                )
            )
        )
        raise
    except Exception as exc:
        entry = PublishLogEntry(
            id=log_id,
            tenant_id=tenant_cfg.id,
            event_id=key,
            target_id=target.id,
            action=action,  # type: ignore[arg-type]
            status="failed",
            error_message=str(exc),
            payload_snapshot=built_payload,
            triggered_by=actor,
            created_at=now_iso,
            completed_at=datetime.now(timezone.utc).isoformat(),
        )
        await db_manager.add_publish_log(entry)
        # The stored log keeps the full text; the tool result gets only the generic sentence.
        return {
            "target_id": target.id,
            "ok": False,
            "action": action,
            "error": tool_failure_message("Publish failed", exc),
        }


async def _handle_sieve_write(name: str, tenant_cfg: TenantConfig, args: Dict[str, Any], actor: str) -> Dict[str, Any]:
    """create/update/delete of Sieve-native events: the same shared helpers as the parish REST routes."""
    src, err = _source_arg(tenant_cfg, args)
    if err is not None:
        return err
    key = storage_key(tenant_cfg, src)
    event_id = str(args.get("event_id") or "")
    fields = {k: v for k, v in args.items() if k in NATIVE_FIELD_KEYS}
    try:
        require_sieve_collection(src.type)
        if name == "create_sieve_event":
            record = await create_native_event(key, fields, actor)
        elif name == "update_sieve_event":
            record = await update_native_event(key, event_id, fields, actor)
        else:
            await delete_native_event(key, event_id)
            return _ok_result({"deleted": True, "event_id": event_id, "source": src.id})
    except NativeEventError as exc:
        return _err_result(mask_text(exc.detail))
    detail = record_to_detail(record, tenant_cfg.name)
    return _ok_result({"event": {**detail.model_dump(), "source": src.id}, "source": src.id})


async def _handle_create_menoinfo_event(
    tenant_cfg: TenantConfig,
    args: Dict[str, Any],
    actor: str,
    auth_ctx: Dict[str, Any],
) -> Dict[str, Any]:
    title = str(args.get("title") or "").strip()
    start_time = str(args.get("start_time") or "").strip()
    if not title or not start_time:
        return _err_result("Parameters 'title' and 'start_time' are required.")

    explicit_target_id = str(args.get("target_id") or "").strip() or None
    explicit_source_id = str(args.get("source") or "").strip() or None

    if not explicit_source_id:
        target, err = await _find_target_for_types(tenant_cfg.id, ("townbase", "menoinfo"), explicit_target_id)
        if err is not None:
            return err
        if target is not None:
            event_id = f"mcp-menoinfo-{uuid.uuid4().hex[:10]}"
            ev = _build_synthetic_event_detail(
                event_id=event_id,
                title=title,
                start_time=start_time,
                end_time=args.get("end_time"),
                description_html=str(args.get("description_html") or ""),
                short_description=args.get("short_description"),
                venue=args.get("venue"),
                venue_address=args.get("venue_address"),
                categories=args.get("categories"),
                link_url=args.get("link_url"),
            )
            save_as_draft = args.get("save_as_draft")
            mode_override = "draft" if save_as_draft is True else ("published" if save_as_draft is False else None)
            res = await _publish_event_to_target(
                tenant_cfg,
                ev,
                target,
                actor,
                mode_override=mode_override,
                auth_ctx=auth_ctx,
            )
            if not res.get("ok"):
                return _err_result(str(res.get("error") or "Menoinfo publish failed."))
            return _ok_result({
                "ok": True,
                "tenant_id": tenant_cfg.id,
                "mode": "target",
                "target_id": target.id,
                "publish_state": res["publish_state"],
                "save_as_draft": res["publish_state"] == "draft",
                "enforce_draft_only": res["enforce_draft_only"],
                "external_id": res.get("external_event_id"),
                "external_url": res.get("external_url"),
                "mock_mode": res.get("mock_mode", False),
            })

    src, err = _find_source_for_types(tenant_cfg, ("menoinfo", "townbase"), explicit_source_id)
    if err is not None:
        return err
    if src is None:
        return _err_result(f"No enabled Menoinfo/Townbase target or source is configured for tenant '{tenant_cfg.id}'.")

    audit_event_id = f"mcp-source-create-{uuid.uuid4().hex[:16]}"
    audit_log_id = uuid.uuid4().hex[:16]
    req: Optional[EventCreateRequest] = None
    try:
        user_id = _human_mcp_user_id(auth_ctx)
        if not user_id:
            raise OwnError("Menoinfo sending requires a signed-in human Tunnus user.")
        credential = await db_manager.get_user_credential(
            tenant_cfg.id, user_id, "menoinfo", "source", src.id
        )
        if not credential or not credential.email or not credential.password:
            raise OwnError(f"Save your own Menoinfo login for source '{src.id}' before sending.")
        req = EventCreateRequest(
            title=title,
            start_time=start_time,
            end_time=args.get("end_time"),
            description_html=str(args.get("description_html") or ""),
            short_description=args.get("short_description"),
            venue=args.get("venue"),
            venue_address=args.get("venue_address"),
            lat=args.get("lat"),
            lng=args.get("lng"),
            categories=list(args.get("categories") or []),
            collections=list(args.get("collections") or []),
            hashtags=list(args.get("hashtags") or []),
            link_url=args.get("link_url"),
            email=args.get("email"),
            save_as_draft=args.get("save_as_draft"),
        )
        source_tenant = _source_as_tenant(tenant_cfg, src)
        source_tenant = source_tenant.model_copy(
            update={
                "source_config": {
                    **(source_tenant.source_config or {}),
                    "email": credential.email,
                    "password": credential.password,
                    "_human_credential_bound": True,
                }
            }
        )
        adapter = create_adapter(source_tenant)
        await db_manager.add_publish_log(
            PublishLogEntry(
                id=audit_log_id,
                tenant_id=tenant_cfg.id,
                event_id=audit_event_id,
                target_id=f"source:{src.id}",
                action="draft" if req.save_as_draft else "publish",
                status="pending",
                payload_snapshot=req.model_dump(mode="json"),
                triggered_by=actor,
                created_at=datetime.now(timezone.utc).isoformat(),
            ),
            require_durable=True,
        )
        res = await adapter.create_event(req)
        now = datetime.now(timezone.utc).isoformat()
        await db_manager.add_publish_log(
            PublishLogEntry(
                id=audit_log_id,
                tenant_id=tenant_cfg.id,
                event_id=audit_event_id,
                target_id=f"source:{src.id}",
                action="draft" if res.save_as_draft else "publish",
                status="success",
                external_event_id=res.external_id,
                external_url=res.external_url,
                payload_snapshot=req.model_dump(mode="json"),
                triggered_by=actor,
                created_at=now,
                completed_at=now,
            )
        )
        return _ok_result({
            "mode": "source",
            "source_id": src.id,
            "ok": res.ok,
            "tenant_id": res.tenant_id,
            "external_id": res.external_id,
            "external_url": url_path_view(res.external_url) if res.external_url else None,
            "save_as_draft": res.save_as_draft,
            "mock_mode": res.mock_mode,
        })
    except asyncio.CancelledError:
        if req is not None:
            await asyncio.shield(
                db_manager.add_publish_log(
                    PublishLogEntry(
                        id=audit_log_id,
                        tenant_id=tenant_cfg.id,
                        event_id=audit_event_id,
                        target_id=f"source:{src.id}",
                        action="publish",
                        status="failed",
                        error_message="Publish cancelled.",
                        payload_snapshot=req.model_dump(mode="json"),
                        triggered_by=actor,
                        created_at=datetime.now(timezone.utc).isoformat(),
                        completed_at=datetime.now(timezone.utc).isoformat(),
                    )
                )
            )
        raise
    except Exception as exc:
        if req is not None:
            now = datetime.now(timezone.utc).isoformat()
            await db_manager.add_publish_log(
                PublishLogEntry(
                    id=audit_log_id,
                    tenant_id=tenant_cfg.id,
                    event_id=audit_event_id,
                    target_id=f"source:{src.id}",
                    action="publish",
                    status="failed",
                    error_message=str(exc),
                    payload_snapshot=req.model_dump(mode="json"),
                    triggered_by=actor,
                    created_at=now,
                    completed_at=now,
                )
            )
        return _err_result(tool_failure_message("Menoinfo event creation failed", exc))


async def _handle_create_linked_event(
    tenant_cfg: TenantConfig,
    args: Dict[str, Any],
    actor: str,
    auth_ctx: Dict[str, Any],
) -> Dict[str, Any]:
    name_val = str(args.get("name") or "").strip()
    start_time = str(args.get("start_time") or "").strip()
    if not name_val or not start_time:
        return _err_result("Parameters 'name' and 'start_time' are required.")

    explicit_target_id = str(args.get("target_id") or "").strip() or None
    explicit_source_id = str(args.get("source") or "").strip() or None

    if not explicit_source_id:
        target, err = await _find_target_for_types(tenant_cfg.id, ("linked-events",), explicit_target_id)
        if err is not None:
            return err
        if target is not None:
            if args.get("location_id"):
                cfg = dict(target.config or {})
                cfg["default_location_id"] = str(args["location_id"])
                target = target.model_copy(update={"config": cfg})
            event_id = f"mcp-le-{uuid.uuid4().hex[:10]}"
            ev = _build_synthetic_event_detail(
                event_id=event_id,
                title=name_val,
                start_time=start_time,
                end_time=args.get("end_time"),
                description_html=str(args.get("description") or ""),
                short_description=args.get("short_description"),
                venue=args.get("venue"),
                venue_address=args.get("venue_address"),
                categories=args.get("keyword_ids"),
                link_url=args.get("info_url"),
            )
            save_as_draft = args.get("save_as_draft")
            mode_override = "draft" if save_as_draft is True else ("published" if save_as_draft is False else None)
            res = await _publish_event_to_target(
                tenant_cfg,
                ev,
                target,
                actor,
                mode_override=mode_override,
                auth_ctx=auth_ctx,
            )
            if not res.get("ok"):
                return _err_result(str(res.get("error") or "Linked Events publish failed."))
            return _ok_result({
                "ok": True,
                "tenant_id": tenant_cfg.id,
                "mode": "target",
                "target_id": target.id,
                "publish_state": res["publish_state"],
                "enforce_draft_only": res["enforce_draft_only"],
                "external_id": res.get("external_event_id"),
                "external_url": res.get("external_url"),
                "mock_mode": res.get("mock_mode", False),
            })

    src, err = _find_source_for_types(tenant_cfg, ("linked-events",), explicit_source_id)
    if err is not None:
        return err
    if src is None:
        return _err_result(f"No enabled Linked Events target or source is configured for tenant '{tenant_cfg.id}'.")

    audit_event_id = f"mcp-linked-source-{uuid.uuid4().hex[:16]}"
    audit_log_id = uuid.uuid4().hex[:16]
    body: Optional[Dict[str, Any]] = None
    try:
        user_id = _human_mcp_user_id(auth_ctx)
        if not user_id:
            raise OwnError("Linked Events sending requires a signed-in human Tunnus user.")
        credential = await db_manager.get_user_credential(
            tenant_cfg.id, user_id, "linked-events", "source", src.id
        )
        if not credential or not credential.password:
            raise OwnError(
                f"Save your own Linked Events API key for source '{src.id}' before sending."
            )
        write_req = LinkedEventWrite(
            name=name_val,
            start_time=start_time,  # type: ignore[arg-type]
            end_time=args.get("end_time"),
            description=args.get("description"),
            info_url=args.get("info_url"),
            location_id=args.get("location_id"),
            keyword_ids=list(args.get("keyword_ids") or []),
            local_id=args.get("local_id"),
        )
        source_tenant = _source_as_tenant(tenant_cfg, src).model_copy(
            update={
                "source_config": {
                    **(src.source_config or {}),
                    "api_key": credential.password,
                    "_human_credential_bound": True,
                }
            }
        )
        adapter = create_adapter(source_tenant)
        body = adapter.prepare_body(write_req)
        enforce_draft = bool((src.source_config or {}).get("enforce_draft_only"))
        if enforce_draft or args.get("save_as_draft") is True:
            body["publication_status"] = "draft"
        elif args.get("save_as_draft") is False:
            body["publication_status"] = "public"
        now = datetime.now(timezone.utc).isoformat()
        await db_manager.add_publish_log(
            PublishLogEntry(
                id=audit_log_id,
                tenant_id=tenant_cfg.id,
                event_id=audit_event_id,
                target_id=f"source:{src.id}",
                action="draft" if body.get("publication_status") == "draft" else "publish",
                status="pending",
                payload_snapshot=body,
                triggered_by=actor,
                created_at=now,
            ),
            require_durable=True,
        )
        created = await adapter.create_upstream_event(body)
        now = datetime.now(timezone.utc).isoformat()
        await db_manager.add_publish_log(
            PublishLogEntry(
                id=audit_log_id,
                tenant_id=tenant_cfg.id,
                event_id=audit_event_id,
                target_id=f"source:{src.id}",
                action="draft" if body.get("publication_status") == "draft" else "publish",
                status="success",
                external_event_id=created.get("id") if isinstance(created, dict) else None,
                payload_snapshot=body,
                triggered_by=actor,
                created_at=now,
                completed_at=now,
            )
        )
        return _ok_result({
            "ok": True,
            "tenant_id": tenant_cfg.id,
            "mode": "source",
            "source_id": src.id,
            "external_id": created.get("id") if isinstance(created, dict) else None,
            "event": linked_event_view(created),
        })
    except asyncio.CancelledError:
        if body is not None:
            await asyncio.shield(
                db_manager.add_publish_log(
                    PublishLogEntry(
                        id=audit_log_id,
                        tenant_id=tenant_cfg.id,
                        event_id=audit_event_id,
                        target_id=f"source:{src.id}",
                        action="draft" if body.get("publication_status") == "draft" else "publish",
                        status="failed",
                        error_message="Publish cancelled.",
                        payload_snapshot=body,
                        triggered_by=actor,
                        created_at=datetime.now(timezone.utc).isoformat(),
                        completed_at=datetime.now(timezone.utc).isoformat(),
                    )
                )
            )
        raise
    except Exception as exc:
        if body is not None:
            now = datetime.now(timezone.utc).isoformat()
            await db_manager.add_publish_log(
                PublishLogEntry(
                    id=audit_log_id,
                    tenant_id=tenant_cfg.id,
                    event_id=audit_event_id,
                    target_id=f"source:{src.id}",
                    action="draft" if body.get("publication_status") == "draft" else "publish",
                    status="failed",
                    error_message=str(exc),
                    payload_snapshot=body,
                    triggered_by=actor,
                    created_at=now,
                    completed_at=now,
                )
            )
        return _err_result(tool_failure_message("Linked Events creation failed", exc))


async def _handle_publish_event_to_targets(
    tenant_cfg: TenantConfig,
    args: Dict[str, Any],
    get_events_fn: Any,
    actor: str,
    auth_ctx: Dict[str, Any],
) -> Dict[str, Any]:
    event_id = str(args.get("event_id") or "").strip()
    target_ids = [str(t).strip() for t in (args.get("target_ids") or []) if str(t).strip()]
    if not event_id or not target_ids:
        return _err_result("Parameters 'event_id' and 'target_ids' are required.")

    # Omitted source = the default collection (not a search across collections), so a raw id is never
    # taken from a collection the caller did not name. 'all' stays available for explicit cross-collection lookup.
    source_param = (args.get("source") or "").strip()
    if not source_param:
        default = default_source(tenant_cfg)
        source_param = default.id if default is not None else ""
    ev, found_src_id, err = await _find_event_across_sources(
        tenant_cfg, get_events_fn, event_id, source_param
    )
    if err is not None:
        return err
    if ev is None:
        return _err_result(f"Event '{event_id}' not found in tenant '{tenant_cfg.id}'.")
    src_cfg = next((s for s in configured_sources(tenant_cfg) if s.id == found_src_id), None)

    mode_override = args.get("mode_override")
    if mode_override not in (None, "draft", "published"):
        return _err_result("Parameter 'mode_override' must be 'draft' or 'published'.")
    dry_run = bool(args.get("dry_run", False))

    results: List[Dict[str, Any]] = []
    for tid in target_ids:
        target = await db_manager.get_target(tenant_cfg.id, tid)
        if not target or not target.enabled:
            results.append({"target_id": tid, "ok": False, "error": "Target not found or disabled."})
            continue
        results.append(
            await _publish_event_to_target(
                tenant_cfg,
                ev,
                target,
                actor,
                mode_override=mode_override,
                dry_run=dry_run,
                auth_ctx=auth_ctx,
                source=src_cfg,
            )
        )

    return _ok_result({
        "tenant": tenant_cfg.id,
        "source": found_src_id,
        "event_id": ev.id,
        "results": results,
    })
