import os
import re
import hmac
import json
import logging
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import jwt
from fastapi import HTTPException

from . import auth as auth_module
from .auth import (
    DEFAULT_TUNNUS_ISSUER,
    _select_signing_key,
    _extract_groups,
    get_admin_oidc_config,
    map_groups_to_roles,
    verify_tenant_request_auth,
)
from .maps import MapsClient, MapsNotSupported, MapUpstreamError
from .database import db_manager
from .models import SourceConfig, TenantConfig
from .sources import default_source, find_event, legacy_source, resolve_source, storage_key

logger = logging.getLogger("simple-event-funnel.mcp")

MCP_PROTOCOL_VERSION = "2024-11-05"


def is_platform_mcp_enabled() -> bool:
    return os.getenv("PLATFORM_MCP_ENABLED", "true").strip().lower() in ("1", "true", "yes", "on")


def get_mcp_public_url(request_base_url: str) -> str:
    env_url = os.getenv("PUBLIC_URL", os.getenv("BASE_URL", "")).strip().rstrip("/")
    return env_url or request_base_url.rstrip("/")


def build_protected_resource_metadata(public_url: str, resource_path: str = "/mcp") -> Dict[str, Any]:
    issuer = os.getenv("TUNNUS_ISSUER", DEFAULT_TUNNUS_ISSUER).strip().rstrip("/")
    return {
        "resource": f"{public_url.rstrip('/')}{resource_path}",
        "authorization_servers": [issuer],
        "scopes_supported": ["mcp", "openid", "profile", "email", "groups"],
        "bearer_methods_supported": ["header"],
    }


def build_www_authenticate_header(public_url: str, error: Optional[str] = None) -> str:
    metadata_url = f"{public_url.rstrip('/')}/.well-known/oauth-protected-resource"
    parts = [f'Bearer resource_metadata="{metadata_url}"', 'scope="mcp"']
    if error:
        parts.append(f'error="{error}"')
    return ", ".join(parts)


async def verify_mcp_bearer_token(token: str) -> Dict[str, Any]:
    """
    Verifies a Bearer token for MCP:
    - Legacy ADMIN_TOKEN -> superuser
    - Tunnus JWT (requires 'mcp' or 'openid' scope, or valid issuer) -> checks anonymous vs staff vs superuser (katrina-superuser -> admin)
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
        is_anon = bool(claims.get("anonymous") is True)
        groups = [] if is_anon else _extract_groups(claims)
        roles = [] if is_anon else map_groups_to_roles(groups, oidc_cfg["role_map"])
        is_superuser = (not is_anon) and ("admin" in roles)

        return {
            "authenticated": True,
            "is_anonymous": is_anon,
            "is_staff": not is_anon,
            "is_superuser": is_superuser,
            "sub": claims.get("sub"),
            "email": None if is_anon else claims.get("email"),
            "groups": groups,
            "raw_token": token,
        }
    except Exception as exc:
        logger.debug("MCP bearer token verification failed: %s", exc)
        return {
            "authenticated": False,
            "is_anonymous": False,
            "is_staff": False,
            "is_superuser": False,
            "raw_token": token,
        }


MAP_TOOL_NAMES = ("list_map_views", "get_map_svg")


# Collection selector shared by the event tools (same name as the ?source= query parameter).
SOURCE_PROP = {
    "source": {
        "type": "string",
        "description": "Event collection (source id from the tenant's sources, e.g. 'kt' or 'katrina'). Omitted = default collection.",
    },
}


def _public_tenant_tools(include_maps: bool = True) -> List[Dict[str, Any]]:
    tools = _all_public_tenant_tools()
    return tools if include_maps else [t for t in tools if t["name"] not in MAP_TOOL_NAMES]


def _all_public_tenant_tools() -> List[Dict[str, Any]]:
    return [
        {
            "name": "list_events",
            "description": "Search and filter upcoming parish events from Katrina ERP.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "start_date": {"type": "string", "description": "Start date YYYY-MM-DD"},
                    "end_date": {"type": "string", "description": "End date YYYY-MM-DD"},
                    "category": {"type": "string", "description": "Category filter"},
                    "venue": {"type": "string", "description": "Venue filter"},
                    "q": {"type": "string", "description": "Keyword search"},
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


def _platform_superuser_tools() -> List[Dict[str, Any]]:
    tenant_prop = {"tenant": {"type": "string", "description": "Tenant ID (defaults to default tenant)"}}
    tenant_tools = []
    for tool in _public_tenant_tools():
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


def _oauth_challenge_result(public_url: str, message: str) -> Dict[str, Any]:
    return {
        "content": [{"type": "text", "text": message}],
        "isError": True,
        "_meta": {
            "mcp/www_authenticate": [build_www_authenticate_header(public_url)],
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
        tools = _public_tenant_tools(MapsClient(scoped_tenant).enabled) if scoped_tenant else _platform_superuser_tools()
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {"tools": tools},
        }

    if method == "tools/call":
        name = params.get("name")
        args = params.get("arguments") or {}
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
        # Per-tenant public MCP: only public read tools allowed
        if name not in ("list_events", "get_event", "list_categories", "list_venues", "list_map_views", "get_map_svg"):
            return _err_result(f"Tool '{name}' is not available on per-tenant public MCP.")
        tenant_cfg = scoped_tenant
        if tenant_cfg.auth_mode != "none":
            try:
                await verify_tenant_request_auth(tenant_cfg, auth_ctx.get("raw_token"))
            except HTTPException as exc:
                return _oauth_challenge_result(public_url, str(exc.detail))

    if name in ("list_events", "get_event", "list_categories", "list_venues", "get_sync_status"):
        source_cfg, err = _source_arg(tenant_cfg, args)
        if err is not None:
            return err
    if name == "sync_tenant" and str(args.get("source") or "").strip():
        source_cfg, err = _source_arg(tenant_cfg, args)
        if err is not None:
            return err
    elif name == "sync_tenant":
        source_cfg = None

    if name == "list_events":
        events = await get_events_fn(tenant_cfg, source_cfg)
        start_date = args.get("start_date")
        end_date = args.get("end_date")
        category = args.get("category")
        venue = args.get("venue")
        q = args.get("q")
        page = max(1, int(args.get("page", 1)))
        limit = min(50, max(1, int(args.get("limit", 20))))

        if start_date:
            events = [e for e in events if e.start_time[:10] >= str(start_date)]
        if end_date:
            events = [e for e in events if e.start_time[:10] <= str(end_date)]
        if category and str(category).lower() != "kaikki":
            cat_l = str(category).lower()
            events = [e for e in events if cat_l in e.category.lower() or any(cat_l in c.lower() for c in e.categories)]
        if venue and str(venue).lower() != "kaikki":
            ven_l = str(venue).lower()
            events = [e for e in events if ven_l in e.venue.lower()]
        if q:
            q_l = str(q).lower()
            events = [
                e for e in events
                if q_l in e.title.lower() or q_l in e.description_clean.lower() or q_l in e.venue.lower()
            ]

        total = len(events)
        offset = (page - 1) * limit
        page_items = [
            {
                "id": e.id,
                "title": e.title,
                "start_time": e.start_time,
                "end_time": e.end_time,
                "date_display": e.date_display,
                "time_display": e.time_display,
                "venue": e.venue,
                "category": e.category,
                "link_url": e.link_url,
            }
            for e in events[offset : offset + limit]
        ]
        return _ok_result({
            "tenant": tenant_cfg.id,
            "source": source_cfg.id,
            "total": total,
            "page": page,
            "limit": limit,
            "items": page_items,
        })

    if name == "get_event":
        ev_id = str(args.get("id", "")).strip()
        if not ev_id:
            return _err_result("Parameter 'id' is required.")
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
                data = await maps.list_map_views()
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
                payload["warning"] = headers["X-Sieve-Map-Warning"]
            return _ok_result(payload)
        except MapsNotSupported:
            return _err_result("This tenant's event source has no map views.")
        except MapUpstreamError as exc:
            return _err_result(f"Map upstream error ({exc.status}): {exc.detail}")

    if name == "sync_tenant":
        try:
            result = await sync_fn(tenant_cfg, source_cfg)
        except Exception as exc:
            if source_cfg is None:
                raise
            return _err_result(f"Sync of source '{source_cfg.id}' failed: {exc}")
        status_info = await db_manager.get_sync_status(tenant_id=_storage_key_for(tenant_cfg, source_cfg))
        return _ok_result({
            "tenant_id": tenant_cfg.id,
            **result,
            "backend": status_info.get("backend", "in-memory"),
            "synced_at": datetime.now().isoformat(),
        })

    if name == "get_sync_status":
        status_info = await db_manager.get_sync_status(tenant_id=_storage_key_for(tenant_cfg, source_cfg))
        return _ok_result(status_info)

    if name == "get_tenant_health":
        client = get_client_fn(tenant_cfg)
        sync_info = await db_manager.get_sync_status(tenant_id=tenant_cfg.id)
        return _ok_result({
            "tenant_id": tenant_cfg.id,
            "katrina_upstream": client.get_health(),
            "cache": sync_info,
        })

    return _err_result(f"Unknown tool: {name}")
