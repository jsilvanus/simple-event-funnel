import os
import asyncio
import time
import uuid
from collections import OrderedDict
import logging
from pathlib import Path as FilePath
from contextlib import asynccontextmanager
from datetime import datetime, date, timedelta, timezone
from typing import Optional, List, Dict, Any, Tuple
from fastapi import FastAPI, HTTPException, Query, Path, Header, Depends, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, Response
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials

from .models import (
    PaginatedEventList,
    EventDetail,
    EventSummary,
    EventCreateRequest,
    EventCreateResult,
    CategoryList,
    VenueList,
    VenueItem,
    CanvaDataTable,
    TunnusDiscoveryManifest,
    ServiceAuth,
    HealthStatus,
    KatrinaUpstreamStatus,
    CacheStatus,
    SyncResult,
    PublishLogEntry,
    TenantConfig,
    TenantPublicInfo,
    MyTenantInfo,
    TenantCreateRequest,
    TenantUpdateRequest,
    TenantAdminView,
    TenantTestResult,
    MapsAdminView,
    MapsConfig,
    SourceConfig,
    SourceAdminView,
    SourceHealthStatus,
    SourceCollection,
    SourceHorizon,
    SourceSummary,
)
from .katrina_client import mask_token, parse_katrina_base_url, redact_error
from .adapters import EventSourceAdapter, HELSINKI_TZ, LinkedEventsAdapter, create_adapter
from .native_events import register_invalidator as register_native_invalidator
from .linked_events import LinkedEventWrite, LinkedEventsError
from .sources import (
    SOURCE_QUERY_PARAM,
    configured_sources,
    default_source,
    effective_sources,
    event_source_for,
    find_event,
    is_registered_type,
    legacy_source,
    primary_source,
    resolve_source,
    source_type_label,
    source_typical_days,
    source_view,
    storage_key,
)
from .maps import MapsClient, MapsNotSupported, MapUpstreamError
from .canva_table import build_upcoming_events_table, build_single_event_table, build_map_views_table
from .database import db_manager
from .auth import (
    tenant_parish,
    verify_tenant_request_auth,
    authenticate_admin,
    authenticate_parish_staff,
    get_admin_oidc_config,
)
from .root_page import render_root_page
from .discovery import discovery_client
from .parish_api import router as parish_router
from .mcp import (
    is_platform_mcp_enabled,
    get_mcp_public_url,
    build_protected_resource_metadata,
    verify_mcp_bearer_token,
    handle_mcp_request,
)

logger = logging.getLogger("simple-event-funnel")

# Per-collection EventSourceAdapter and L1 cache stores, keyed by storage key:
# '<tenant>' for legacy tenants, '<tenant>/<source>' for tenants with explicit sources.
_tenant_adapters: Dict[str, EventSourceAdapter] = {}
_l1_cache: Dict[str, List[EventDetail]] = {}
_l1_timestamps: Dict[str, datetime] = {}

L1_CACHE_TTL_SECONDS = int(os.getenv("CACHE_TTL_SECONDS", "120"))
def _drop_l1_cache(key: str) -> None:
    """Sieve-native writes drop the L1 cache of their collection (see native_events.py)."""
    _l1_cache.pop(key, None)
    _l1_timestamps.pop(key, None)


register_native_invalidator(_drop_l1_cache)

ADMIN_HTML_PATH = FilePath(__file__).resolve().parent / "static" / "admin.html"
PARISH_HTML_PATH = FilePath(__file__).resolve().parent / "static" / "parish.html"


def get_source_adapter(tenant: TenantConfig, source: SourceConfig) -> EventSourceAdapter:
    """Returns a cached or freshly constructed adapter for one collection of the tenant."""
    key = storage_key(tenant, source)
    view = source_view(tenant, source)
    adapter = _tenant_adapters.get(key)
    if adapter is None or not adapter.matches_tenant(view):
        adapter = create_adapter(view, key)
        _tenant_adapters[key] = adapter
    return adapter


def get_client_for(tenant: TenantConfig, source: Optional[SourceConfig] = None) -> EventSourceAdapter:
    """Adapter of `source`; default: the tenant's primary source (health, and main groups where no collection is named)."""
    return get_source_adapter(tenant, source or primary_source(tenant))


def get_event_adapter(tenant: TenantConfig, source: Optional[SourceConfig] = None) -> EventSourceAdapter:
    """Adapter of `source`, default the tenant's primary source (alias of get_client_for)."""
    return get_client_for(tenant, source)


def invalidate_tenant_cache(tenant_id: str) -> None:
    """Clears every collection of the tenant: its own key and all '<tenant>/<source>' keys."""
    def _owned(key: str) -> bool:
        return key == tenant_id or key.startswith(tenant_id + "/")

    for store in (_tenant_adapters, _l1_cache, _l1_timestamps):
        for key in [k for k in store if _owned(k)]:
            del store[key]
    for key in [k for k in _map_svg_cache if k[0] == tenant_id]:
        del _map_svg_cache[key]


def discovery_sources(tenants: List[TenantConfig]) -> List[Dict[str, str]]:
    """Every event collection SiEvE serves (one entry per tenant source), advertised in discovery metadata.sources
    so clients can label events."""
    out: List[Dict[str, str]] = []
    for t in tenants:
        for src in effective_sources(t):
            out.append({**event_source_for(t, src).model_dump(), "source_id": src.id})
    return out


async def source_status(tenant: TenantConfig, source: SourceConfig) -> Dict[str, Any]:
    """Configured, failing (latest sync of this collection) and last-sync facts for one collection. No event fetch."""
    try:
        configured = bool(get_source_adapter(tenant, source).is_configured)
    except ValueError:
        configured = False  # unregistered source type
    info = await db_manager.get_sync_status(tenant_id=storage_key(tenant, source))
    failing = info.get("status") in ("error", "degraded")
    return {
        "configured": configured,
        "failing": failing,
        "last_sync": info.get("last_sync"),
        "last_error": info.get("error") if failing else None,
        "sync_status": info.get("status"),
    }


async def source_live(tenant: TenantConfig, source: SourceConfig, status: Optional[Dict[str, Any]] = None) -> bool:
    """A collection is live when it is enabled, configured, and its latest sync did not fail."""
    st = status or await source_status(tenant, source)
    return bool(source.enabled and st["configured"] and not st["failing"])


async def tenant_sources_summary(tenant: TenantConfig) -> List[SourceSummary]:
    """Collections of the tenant with live/default flags (cheap: no event measurement)."""
    default = default_source(tenant)
    out: List[SourceSummary] = []
    for src in configured_sources(tenant):
        out.append(SourceSummary(
            id=src.id,
            type=src.type,
            label=source_type_label(src.type),
            live=await source_live(tenant, src),
            default=default is not None and src.id == default.id,
        ))
    return out


MAP_ENDPOINTS = ["/api/v1/maps", "/api/v1/maps/{slug}/{date}/{zoom}.svg", "/api/v1/canva/table/maps"]


def map_capable_tenants(tenants: List[TenantConfig]) -> List[TenantConfig]:
    return [t for t in tenants if MapsClient(t).enabled]


async def discovery_map_views(tenants: List[TenantConfig]) -> List[Dict[str, Any]]:
    """Map views per map-capable tenant for discovery metadata. Best effort: an unreachable upstream just omits its views."""
    out: List[Dict[str, Any]] = []
    for t in map_capable_tenants(tenants):
        views: List[Dict[str, Any]] = []
        try:
            data = await asyncio.wait_for(MapsClient(t).list_map_views(), timeout=5.0)
            views = [
                {k: v[k] for k in ("slug", "title", "bounds", "event_count") if k in v}
                for v in data.get("views", []) if isinstance(v, dict) and v.get("slug")
            ]
        except Exception as exc:
            logger.warning("Map views unavailable for discovery (tenant=%s): %s", t.id, exc)
        out.append({"tenant": t.id, "name": t.name, "views": views})
    return out


async def _discovery_tenant_entries(tenants: List[TenantConfig]) -> List[Dict[str, Any]]:
    entries: List[Dict[str, Any]] = []
    for t in tenants:
        entries.append({
            "id": t.id,
            "name": t.name,
            "source_type": t.source_type,
            "is_default": t.is_default,
            "sources": [s.model_dump() for s in await tenant_sources_summary(t)],
        })
    return entries


async def build_discovery_registration_payload() -> Dict[str, Any]:
    """Builds the service payload for active Tunnus discovery registration."""
    default_t = await db_manager.get_default_tenant()
    all_tenants = [t for t in await db_manager.list_tenants() if t.enabled]
    map_tenants = map_capable_tenants(all_tenants)
    endpoint_url = (
        (default_t.public_url if default_t and default_t.public_url else None)
        or os.getenv("PUBLIC_URL", os.getenv("BASE_URL", "https://events.riihimaenseurakunta.fi"))
    ).strip().rstrip("/")
    ui_url = os.getenv("DISCOVERY_UI_URL", endpoint_url).strip() or None
    mcp_url = os.getenv("DISCOVERY_MCP_URL", f"{endpoint_url}/mcp").strip() or None
    openapi_url = os.getenv("DISCOVERY_OPENAPI_URL", f"{endpoint_url}/openapi.json").strip() or None
    return {
        "name": "SiEvE",
        "type": "events",
        "venue": "parish-wide",
        "endpoint_url": endpoint_url,
        "ui_url": ui_url,
        "mcp_url": mcp_url,
        "openapi_url": openapi_url,
        "endpoints": {
            "health": f"{endpoint_url}/health",
            "docs": f"{endpoint_url}/docs",
            "admin": f"{endpoint_url}/admin",
            "parish": f"{endpoint_url}/parish",
        },
        "auth": {
            "type": "oidc",
            "audience": os.getenv("TUNNUS_AUDIENCE", "simple-event-funnel"),
            "scopes": ["events:read", "canva:connector"],
        },
        "capabilities": ["events", "calendar", "canva_connector", "slide_snippets", "multi_tenant", "mcp"]
        + (["maps"] if map_tenants else []),
        "metadata": {
            "provider": "SiEvE (Katrina / Kirkon tapahtumat)",
            "database": "PostgreSQL 16",
            "sync_interval_seconds": 600,
            "default_tenant": default_t.id if default_t else "riihimaki",
            "tenants": await _discovery_tenant_entries(all_tenants),
            "sources": discovery_sources(all_tenants),
            **({"maps": {"endpoints": MAP_ENDPOINTS, "tenants": await discovery_map_views(all_tenants)}} if map_tenants else {}),
            "mcp": {
                "endpoint": "/mcp",
                "protected_resource_metadata": "/.well-known/oauth-protected-resource",
            },
            "canva_connector": {
                "table_endpoints": [
                    "/api/v1/canva/table/upcoming",
                    "/api/v1/canva/table/single/{id}",
                    "/api/v1/canva/table/maps",
                ],
                "map_endpoints": [
                    "/api/v1/maps",
                    "/api/v1/maps/{slug}/{date}/{zoom}.svg",
                ],
            },
        },
        "disabled": False,
    }


@asynccontextmanager
async def lifespan(app: FastAPI):
    await db_manager.connect()
    await db_manager.ensure_default_tenant()
    tenants = await db_manager.list_tenants()
    for t in tenants:
        if not t.enabled:
            continue
        try:
            result = await sync_collections(t)
            for outcome in result["sources"]:
                if not outcome["ok"]:
                    logger.warning("Initial upstream sync warning for tenant=%s source=%s: %s", t.id, outcome["id"], outcome["error"])
        except Exception as exc:
            logger.warning("Initial upstream sync warning for tenant=%s: %s", t.id, exc)
    discovery_client.start(build_discovery_registration_payload)
    yield
    await discovery_client.stop()
    await db_manager.disconnect()


app = FastAPI(
    title="Riihimäen seurakunta — SiEvE (simple-event-funnel) API",
    description="Multi-tenant event funnel (Katrina, Kirkon tapahtumat), PostgreSQL-välimuisti, Tunnus-palveluhaku, Canva Data Connector, MCP ja Admin UI",
    version="1.1.0",
    lifespan=lifespan,
)

# CORS middleware for Canva frontend, infonäytöt and local dev.
# Configure additional trusted browser origins with CORS_ORIGINS (comma-separated).
cors_origins = [origin.strip() for origin in os.getenv("CORS_ORIGINS", "https://app-aagrmsxkmvw.canva-apps.com").split(",") if origin.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.include_router(parish_router)


bearer_scheme = HTTPBearer(
    auto_error=False,
    description="Optional per-tenant Bearer key or Tunnus OIDC JWT (when tenant auth_mode is 'bearer' or 'tunnus')",
)


async def resolve_tenant(
    tenant: Optional[str] = Query(None, description="Tenant ID (defaults to configured default tenant)"),
    x_tenant_id: Optional[str] = Header(None, alias="X-Tenant-ID"),
) -> TenantConfig:
    """Resolves the target tenant from ?tenant= query param, X-Tenant-ID header, or default tenant."""
    await db_manager.ensure_default_tenant()
    requested = (tenant or x_tenant_id or "").strip()
    if requested:
        found = await db_manager.get_tenant(requested)
        if not found or not found.enabled:
            raise HTTPException(status_code=404, detail=f"Tenant '{requested}' not found or disabled.")
        return found

    default_tenant = await db_manager.get_default_tenant()
    if not default_tenant or not default_tenant.enabled:
        raise HTTPException(status_code=503, detail="No active tenant configured.")
    return default_tenant


async def resolve_authorized_tenant(
    tenant_cfg: TenantConfig = Depends(resolve_tenant),
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme),
) -> TenantConfig:
    """Resolves the target tenant and enforces its configured auth_mode ('none', 'bearer', or 'tunnus')."""
    token = credentials.credentials if credentials else None
    await verify_tenant_request_auth(tenant_cfg, token)
    return tenant_cfg


async def require_admin(
    x_admin_token: Optional[str] = Header(None, alias="X-Admin-Token"),
    authorization: Optional[str] = Header(None, alias="Authorization"),
) -> Dict[str, Any]:
    """Validates admin credentials via legacy ADMIN_TOKEN or OIDC JWT with admin group mapping."""
    return await authenticate_admin(x_admin_token, authorization)


async def sync_events_from_upstream(tenant: TenantConfig, source: SourceConfig) -> List[EventDetail]:
    """Fetches one collection from its upstream, persists it and refreshes its L1 cache.
    A failure is recorded for this collection only (its sync status) and re-raised."""
    key = storage_key(tenant, source)
    adapter = get_source_adapter(tenant, source)
    try:
        normalized, raw_items = await adapter.fetch_events()
    except Exception as exc:
        message = redact_error(str(exc))
        logger.warning("Sync failed for collection '%s' (tenant=%s): %s", source.id, tenant.id, message)
        await db_manager.save_sync_error(tenant_id=key, error_message=message)
        raise

    await db_manager.save_events(normalized, raw_items, tenant_id=key)
    _l1_cache[key] = normalized
    _l1_timestamps[key] = datetime.now()
    return normalized


async def sync_all_sources(tenant: TenantConfig) -> List[Dict[str, Any]]:
    """Syncs every enabled collection independently; one failing collection does not affect the others."""
    async def _one(src: SourceConfig) -> Dict[str, Any]:
        try:
            events = await sync_events_from_upstream(tenant, src)
            return {"id": src.id, "type": src.type, "ok": True, "events_count": len(events), "error": None}
        except Exception as exc:
            return {"id": src.id, "type": src.type, "ok": False, "events_count": 0, "error": redact_error(str(exc))}

    return list(await asyncio.gather(*(_one(src) for src in effective_sources(tenant))))


async def sync_collections(tenant: TenantConfig, source: Optional[SourceConfig] = None) -> Dict[str, Any]:
    """Sync shared by POST /sync, the admin sync and MCP sync_tenant.

    With a source: that collection only, and its failure is raised (as before). Without: every enabled
    collection; top-level status and events_count describe the default collection (the only one for legacy
    tenants), `sources` lists each collection's own result."""
    if source is not None:
        events = await sync_events_from_upstream(tenant, source)
        return {
            "status": "ok",
            "events_count": len(events),
            "sources": [{"id": source.id, "type": source.type, "ok": True, "events_count": len(events), "error": None}],
        }

    outcomes = await sync_all_sources(tenant)
    failed = [o for o in outcomes if not o["ok"]]
    if not failed:
        status = "ok"
    elif len(failed) == len(outcomes):
        status = "error"
    else:
        status = "partial"
    default = default_source(tenant)
    default_outcome = next((o for o in outcomes if default is not None and o["id"] == default.id), None)
    return {
        "status": status,
        "events_count": default_outcome["events_count"] if default_outcome else 0,
        "sources": outcomes,
    }


async def cached_events_only(tenant: TenantConfig, source: SourceConfig) -> List[EventDetail]:
    """Cached events of one collection (L1, then PostgreSQL / memory) without triggering an upstream fetch."""
    key = storage_key(tenant, source)
    if key in _l1_cache:
        return _l1_cache[key]
    return await db_manager.get_all_events(tenant_id=key)


async def get_all_normalized_events(tenant: TenantConfig, source: SourceConfig) -> List[EventDetail]:
    """
    Returns normalized events of one collection with multi-tier caching:
    1. L1 in-memory cache (< L1_CACHE_TTL_SECONDS)
    2. PostgreSQL cache
    3. Live upstream fetch fallback
    """
    key = storage_key(tenant, source)
    now = datetime.now()
    ts = _l1_timestamps.get(key)
    if ts and (now - ts).total_seconds() < L1_CACHE_TTL_SECONDS and key in _l1_cache:
        return _l1_cache[key]

    pg_events = await db_manager.get_all_events(tenant_id=key)
    if pg_events:
        _l1_cache[key] = pg_events
        _l1_timestamps[key] = now
        return pg_events

    return await sync_events_from_upstream(tenant, source)


def _to_maps_admin_view(maps: MapsConfig) -> MapsAdminView:
    """Map settings for admin responses: the bearer token is replaced by a presence flag and a masked value."""
    return MapsAdminView(
        enabled=maps.enabled,
        base_url=maps.base_url,
        has_bearer_token=bool(maps.bearer_token),
        bearer_token_masked=mask_token(maps.bearer_token),
        tenant=maps.tenant,
    )


def _sanitize_source_config(
    cfg: Dict[str, Any], source_type: Optional[str] = None
) -> Dict[str, Any]:
    """Returns a copy of source_config with secret tokens/passwords masked for admin API responses."""
    out = dict(cfg or {})
    if source_type in ("townbase", "menoinfo", "linked-events"):
        for personal_key in ("email", "password", "api_key", "_human_credential_bound"):
            out.pop(personal_key, None)
    for secret_key, flag_key in (("bearer_token", "has_bearer_token"), ("password", "has_password"), ("api_key", "has_api_key")):
        val = out.get(secret_key)
        if isinstance(val, str) and val:
            out[flag_key] = True
            out[secret_key] = mask_token(val)
    if isinstance(out.get("headers"), dict):
        sanitized_headers = dict(out["headers"])
        for hk, hv in list(sanitized_headers.items()):
            if hk.lower() in ("authorization", "x-api-key") and isinstance(hv, str) and hv:
                sanitized_headers[hk] = mask_token(hv)
        out["headers"] = sanitized_headers
    return out


def _to_source_admin_view(src: SourceConfig) -> SourceAdminView:
    return SourceAdminView(
        id=src.id,
        type=src.type,
        enabled=src.enabled,
        horizon_days=src.horizon_days,
        base_url=src.base_url,
        srktunnus=src.srktunnus,
        srknimi=src.srknimi,
        has_tunnus=bool(src.tunnus),
        tunnus_masked=mask_token(src.tunnus),
        paaryhma=src.paaryhma,
        events_endpoint=src.events_endpoint,
        groups_endpoint=src.groups_endpoint,
        mock_mode=src.mock_mode,
        source_config=_sanitize_source_config(src.source_config, src.type),
    )


def _normalize_source(src: SourceConfig) -> SourceConfig:
    """Trims and normalizes a submitted source; takes srktunnus/srknimi from a Katrina URL when missing."""
    base_url = src.base_url.strip().rstrip("/")
    srktunnus = (src.srktunnus or "").strip() or None
    srknimi = (src.srknimi or "").strip() or None
    if src.type == "katrina" and (not srktunnus or not srknimi):
        parsed_unit, parsed_name = parse_katrina_base_url(base_url)
        srktunnus = srktunnus or parsed_unit
        srknimi = srknimi or parsed_name
    source_config = dict(src.source_config or {})
    if src.type in ("menoinfo", "townbase") and (
        source_config.get("email") or source_config.get("password")
    ):
        raise HTTPException(
            status_code=400,
            detail=(
                "Menoinfo email/password cannot be stored as shared source credentials; "
                "each human user must save their own login."
            ),
        )
    if src.type == "linked-events" and source_config.get("api_key"):
        raise HTTPException(
            status_code=400,
            detail=(
                "Linked Events API keys cannot be stored as shared source credentials; "
                "each human user must save their own key."
            ),
        )
    return src.model_copy(update={
        "base_url": base_url,
        "srktunnus": srktunnus,
        "srknimi": srknimi,
        "paaryhma": (src.paaryhma or "").strip() or None,
        "events_endpoint": src.events_endpoint.strip().lstrip("/"),
        "groups_endpoint": src.groups_endpoint.strip().lstrip("/"),
        "source_config": {k: v for k, v in source_config.items() if k not in ("has_bearer_token", "has_api_key")},
    })


def _keep_source_secrets(src: SourceConfig, old: Optional[SourceConfig]) -> SourceConfig:
    """Secrets are write-only: an empty value, or the masked value echoed back, keeps the stored secret of
    the source with the same id."""
    if old is None:
        return src
    tunnus = old.tunnus if (not src.tunnus or (old.tunnus and src.tunnus == mask_token(old.tunnus))) else src.tunnus
    cfg = dict(src.source_config or {})
    old_cfg = dict(old.source_config or {})
    for secret_key in ("bearer_token", "api_key"):
        old_secret = old_cfg.get(secret_key)
        new_secret = cfg.get(secret_key)
        if isinstance(old_secret, str) and old_secret and (not new_secret or new_secret == mask_token(old_secret)):
            cfg[secret_key] = old_secret
    headers = cfg.get("headers")
    old_headers = old_cfg.get("headers")
    if isinstance(headers, dict) and isinstance(old_headers, dict):
        restored = {}
        for k, v in headers.items():
            old_v = old_headers.get(k)
            restored[k] = old_v if isinstance(old_v, str) and old_v and v == mask_token(old_v) else v
        cfg["headers"] = restored
    return src.model_copy(update={"tunnus": tunnus, "source_config": cfg})


async def _admin_source_views(tenant: TenantConfig) -> List[SourceAdminView]:
    """Admin view of each explicit source, with its live state and sync status."""
    views: List[SourceAdminView] = []
    for src in tenant.sources:
        view = _to_source_admin_view(src)
        status = await source_status(tenant, src)
        view.live = await source_live(tenant, src, status)
        view.sync_status = status["sync_status"]
        view.last_sync = status["last_sync"]
        view.last_error = status["last_error"]
        views.append(view)
    return views


def _prepare_sources(items: List[SourceConfig], previous: List[SourceConfig]) -> List[SourceConfig]:
    """Normalizes submitted sources, keeps secrets per source id from `previous`, and rejects duplicate ids
    and source types that have no registered adapter."""
    by_id = {s.id: s for s in previous}
    out: List[SourceConfig] = []
    seen: set = set()
    for item in items:
        if item.id in seen:
            raise HTTPException(status_code=400, detail=f"Duplicate event source id '{item.id}'.")
        if not is_registered_type(item.type):
            raise HTTPException(status_code=400, detail=f"Unknown event source type '{item.type}' for source '{item.id}'.")
        seen.add(item.id)
        out.append(_keep_source_secrets(_normalize_source(item), by_id.get(item.id)))
    return out


def _upstream_state(k_health: Dict[str, Any], sync_failing: bool) -> str:
    configured = bool(k_health.get("configured", True))
    if k_health.get("mock_mode"):
        return "mock"
    if not configured:
        return "not_configured"
    if not k_health.get("reachable", True) or sync_failing:
        return "failing"
    return "ok"


def _to_admin_view(
    t: TenantConfig,
    sync_info: Dict[str, Any],
    client_health: Dict[str, Any],
    source_views: List[SourceAdminView],
) -> TenantAdminView:
    """Tenant admin view. sync_info describes the default collection."""
    return TenantAdminView(
        id=t.id,
        name=t.name,
        source_type=t.source_type,
        source_config=_sanitize_source_config(t.source_config, t.source_type),
        maps=_to_maps_admin_view(t.maps),
        sources=source_views,
        base_url=t.base_url,
        srktunnus=t.srktunnus,
        srknimi=t.srknimi,
        has_tunnus=bool(t.tunnus),
        tunnus_masked=mask_token(t.tunnus),
        paaryhma=t.paaryhma,
        events_endpoint=t.events_endpoint,
        groups_endpoint=t.groups_endpoint,
        mock_mode=t.mock_mode,
        auth_mode=t.auth_mode,
        has_api_bearer_key=bool(t.api_bearer_key),
        api_bearer_key_masked=mask_token(t.api_bearer_key),
        tunnus_issuer=t.tunnus_issuer,
        tunnus_audience=t.tunnus_audience,
        staff_groups=t.staff_groups,
        mcp_enabled=t.mcp_enabled,
        enabled=t.enabled,
        is_default=t.is_default,
        public_url=t.public_url,
        created_at=t.created_at,
        updated_at=t.updated_at,
        sync_status=sync_info.get("status"),
        cached_events_count=sync_info.get("item_count", 0),
        last_sync=sync_info.get("last_sync"),
        last_error=client_health.get("last_error") or sync_info.get("error"),
    )


# --- Public Tenant Discovery ---

@app.get("/api/v1/tenants", response_model=List[TenantPublicInfo], tags=["Tenants"])
async def list_public_tenants():
    """Returns enabled tenants available through SiEvE (no secrets exposed)."""
    await db_manager.ensure_default_tenant()
    tenants = await db_manager.list_tenants()
    return [
        TenantPublicInfo(
            id=t.id,
            name=t.name,
            source_type=t.source_type,
            is_default=t.is_default,
            auth_mode=t.auth_mode,
            mcp_enabled=t.mcp_enabled,
            public_url=t.public_url,
        )
        for t in tenants
        if t.enabled
    ]


async def _accessible_tenants(token: Optional[str]) -> List[MyTenantInfo]:
    await db_manager.ensure_default_tenant()
    result: List[MyTenantInfo] = []
    for t in await db_manager.list_tenants():
        if not t.enabled:
            continue
        try:
            await verify_tenant_request_auth(t, token)
        except HTTPException:
            continue
        result.append(MyTenantInfo(
            id=t.id, name=t.name, source_type=t.source_type, is_default=t.is_default,
            auth_mode=t.auth_mode, mcp_enabled=t.mcp_enabled, public_url=t.public_url,
            parish=tenant_parish(t), supports_maps=MapsClient(t).enabled,
            sources=await tenant_sources_summary(t),
        ))
    return result


@app.get("/api/v1/tenants/mine", response_model=List[MyTenantInfo], tags=["Tenants"])
async def list_my_tenants(credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme)):
    """Tenants the caller's bearer token may access: open tenants, plus protected ones whose auth the token passes
    (for Tunnus user tokens, those whose parish matches a `parish/<parish>/...` group)."""
    return await _accessible_tenants(credentials.credentials if credentials else None)


@app.get("/api/v1/maps/tenants", tags=["Maps"])
async def list_my_map_tenants(credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme)):
    """Like /api/v1/tenants/mine, limited to tenants with map views: {tenants: [{id, name, parish}]}."""
    mine = await _accessible_tenants(credentials.credentials if credentials else None)
    return {"tenants": [{"id": t.id, "name": t.name, "parish": t.parish} for t in mine if t.supports_maps]}


# --- Event Endpoints ---

async def resolve_authorized_source(
    source: Optional[str] = Query(
        None,
        alias=SOURCE_QUERY_PARAM,
        description="Event collection (source id, see GET /api/v1/sources). Omitted = the tenant's default collection.",
    ),
    tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant),
) -> SourceConfig:
    """The event collection selected by ?source=; 404 for unknown or disabled ids."""
    return resolve_source(tenant_cfg, source)


@app.get("/api/v1/sources", response_model=List[SourceCollection], tags=["Events"])
async def list_source_collections(tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant)):
    """Event collections of the tenant: each source with its type, live state, default flag, typical horizon
    and what is cached (event count, first and last event start, last sync and error).
    Disabled sources are listed with enabled=false and live=false."""
    default = default_source(tenant_cfg)
    out: List[SourceCollection] = []
    for src in configured_sources(tenant_cfg):
        status = await source_status(tenant_cfg, src)
        live = await source_live(tenant_cfg, src, status)
        events: List[EventDetail] = []
        if src.enabled:
            events = await cached_events_only(tenant_cfg, src)
            if not events and live:
                events = await get_all_normalized_events(tenant_cfg, src)
        first_event, last_event = _start_bounds(events)
        out.append(SourceCollection(
            id=src.id,
            type=src.type,
            label=source_type_label(src.type),
            default=default is not None and default.id == src.id,
            enabled=src.enabled,
            live=live,
            horizon=SourceHorizon(typical_days=source_typical_days(src), first_event=first_event, last_event=last_event),
            event_count=len(events),
            last_sync=status["last_sync"],
            last_error=status["last_error"],
        ))
    return out


def _start_bounds(events: List[EventDetail]) -> Tuple[Optional[str], Optional[str]]:
    """Earliest and latest start_time of the events (ISO strings as stored), or (None, None)."""
    parsed = []
    for e in events:
        try:
            parsed.append((datetime.fromisoformat(e.start_time), e.start_time))
        except ValueError:
            continue
    if not parsed:
        return None, None
    return min(parsed, key=lambda p: p[0])[1], max(parsed, key=lambda p: p[0])[1]


@app.get("/api/v1/events", response_model=PaginatedEventList, tags=["Events"])
async def list_events(
    start_date: Optional[date] = Query(None, description="Start date (YYYY-MM-DD)"),
    end_date: Optional[date] = Query(None, description="End date (YYYY-MM-DD)"),
    category: Optional[str] = Query(None, description="Filter by category"),
    venue: Optional[str] = Query(None, description="Filter by venue"),
    q: Optional[str] = Query(None, description="Search query"),
    page: int = Query(1, ge=1),
    limit: int = Query(20, ge=1, le=100),
    format: str = Query("full", pattern="^(full|compact)$"),
    tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant),
    source_cfg: SourceConfig = Depends(resolve_authorized_source),
):
    """Fetches filtered list of events of the selected collection (?source=, default collection otherwise)."""
    events = await get_all_normalized_events(tenant_cfg, source_cfg)

    if start_date:
        start_iso = start_date.isoformat()
        events = [e for e in events if e.start_time[:10] >= start_iso]

    if end_date:
        end_iso = end_date.isoformat()
        events = [e for e in events if e.start_time[:10] <= end_iso]

    if category and category.lower() != "kaikki":
        cat_lower = category.lower()
        events = [
            e for e in events
            if cat_lower in e.category.lower() or any(cat_lower in c.lower() for c in e.categories)
        ]

    if venue and venue.lower() != "kaikki":
        v_lower = venue.lower()
        events = [e for e in events if v_lower in e.venue.lower()]

    if q:
        q_lower = q.lower()
        events = [
            e for e in events
            if q_lower in e.title.lower() or q_lower in e.description_clean.lower() or q_lower in e.venue.lower()
        ]

    total = len(events)
    offset = (page - 1) * limit
    page_items = events[offset : offset + limit]

    summary_items: List[EventSummary] = [
        EventSummary(
            id=e.id,
            series_id=e.series_id,
            title=e.title,
            start_time=e.start_time,
            end_time=e.end_time,
            date_display=e.date_display,
            time_display=e.time_display,
            venue=e.venue,
            venue_address=e.venue_address,
            category=e.category,
            categories=e.categories,
            link_url=e.link_url,
            source=event_source_for(tenant_cfg, source_cfg),
        )
        for e in page_items
    ]

    cached_ts = _l1_timestamps.get(storage_key(tenant_cfg, source_cfg))
    return PaginatedEventList(
        total=total,
        page=page,
        limit=limit,
        has_next=(offset + limit) < total,
        cached_at=cached_ts.isoformat() if cached_ts else datetime.now().isoformat(),
        items=summary_items,
    )


@app.get("/api/v1/events/{id}", response_model=EventDetail, tags=["Events"])
async def get_event_by_id(
    id: str = Path(..., description="Event ID within the selected collection"),
    tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant),
    source_cfg: SourceConfig = Depends(resolve_authorized_source),
):
    """Returns single event details with slide snippets."""
    events = await get_all_normalized_events(tenant_cfg, source_cfg)
    ev = find_event(events, id)
    if ev is not None:
        return ev.model_copy(update={"source": event_source_for(tenant_cfg, source_cfg)})
    raise HTTPException(status_code=404, detail=f"Event '{id}' not found.")


@app.post("/api/v1/events", response_model=EventCreateResult, status_code=201, tags=["Events"])
async def create_event(
    payload: EventCreateRequest,
    tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant),
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme),
):
    """Creates or publishes a new event on a write-capable tenant adapter (e.g. Menoinfo/Townbase)."""
    source = primary_source(tenant_cfg)
    adapter = get_event_adapter(tenant_cfg, source)
    if not getattr(adapter, "supports_write", False):
        raise HTTPException(
            status_code=400,
            detail=f"Tenant '{tenant_cfg.id}' ({tenant_cfg.source_type}) does not support creating events.",
        )
    actor: Optional[str] = None
    audit_event_id = f"source-create-{uuid.uuid4().hex[:16]}"
    audit_log_id = uuid.uuid4().hex[:16]
    if source.type in ("menoinfo", "townbase"):
        token = credentials.credentials if credentials else None
        authorization = f"Bearer {token}" if token else None
        auth_result = await authenticate_parish_staff(
            tenant_cfg, authorization, required_level="write"
        )
        user = auth_result.get("user") or {}
        user_id = str(user.get("sub") or "").strip()
        if (
            auth_result.get("auth_method") != "oidc"
            or user.get("is_service")
            or not user.get("is_human")
            or not user_id
            or not user.get("email")
        ):
            raise HTTPException(
                status_code=403,
                detail="Menoinfo sending requires a signed-in human Tunnus user.",
            )
        saved = await db_manager.get_user_credential(
            tenant_cfg.id, user_id, "menoinfo", "source", source.id
        )
        if not saved or not saved.email or not saved.password:
            raise HTTPException(
                status_code=409,
                detail=f"Save your own Menoinfo login for source '{source.id}' before sending.",
            )
        bound_source = source.model_copy(
            update={"source_config": {
                **(source.source_config or {}),
                "email": saved.email,
                "password": saved.password,
                "_human_credential_bound": True,
            }}
        )
        adapter = create_adapter(source_view(tenant_cfg, bound_source))
        actor = str(user.get("email") or user_id)
        await db_manager.add_publish_log(
            PublishLogEntry(
                id=audit_log_id,
                tenant_id=tenant_cfg.id,
                event_id=audit_event_id,
                target_id=f"source:{source.id}",
                action="draft" if payload.save_as_draft else "publish",
                status="pending",
                payload_snapshot=payload.model_dump(mode="json"),
                triggered_by=actor,
                created_at=datetime.now(timezone.utc).isoformat(),
            ),
            require_durable=True,
        )
    try:
        result = await adapter.create_event(payload)
        if source.type in ("menoinfo", "townbase"):
            now = datetime.now(timezone.utc).isoformat()
            await db_manager.add_publish_log(
                PublishLogEntry(
                    id=audit_log_id,
                    tenant_id=tenant_cfg.id,
                    event_id=audit_event_id,
                    target_id=f"source:{source.id}",
                    action="draft" if result.save_as_draft else "publish",
                    status="success",
                    external_event_id=result.external_id,
                    external_url=result.external_url,
                    payload_snapshot=payload.model_dump(mode="json"),
                    triggered_by=actor,
                    created_at=now,
                    completed_at=now,
                )
            )
        return result
    except asyncio.CancelledError:
        if source.type in ("menoinfo", "townbase"):
            now = datetime.now(timezone.utc).isoformat()
            await asyncio.shield(
                db_manager.add_publish_log(
                    PublishLogEntry(
                        id=audit_log_id,
                        tenant_id=tenant_cfg.id,
                        event_id=audit_event_id,
                        target_id=f"source:{source.id}",
                        action="publish",
                        status="failed",
                        error_message="Publish cancelled.",
                        payload_snapshot=payload.model_dump(mode="json"),
                        triggered_by=actor,
                        created_at=now,
                        completed_at=now,
                    )
                )
            )
        raise
    except ValueError as exc:
        if source.type in ("menoinfo", "townbase"):
            now = datetime.now(timezone.utc).isoformat()
            await db_manager.add_publish_log(
                PublishLogEntry(
                    id=audit_log_id,
                    tenant_id=tenant_cfg.id,
                    event_id=audit_event_id,
                    target_id=f"source:{source.id}",
                    action="publish",
                    status="failed",
                    error_message=str(exc),
                    payload_snapshot=payload.model_dump(mode="json"),
                    triggered_by=actor,
                    created_at=now,
                    completed_at=now,
                )
            )
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        logger.error("Failed to create event for tenant=%s: %s", tenant_cfg.id, exc)
        if source.type in ("menoinfo", "townbase"):
            now = datetime.now(timezone.utc).isoformat()
            await db_manager.add_publish_log(
                PublishLogEntry(
                    id=audit_log_id,
                    tenant_id=tenant_cfg.id,
                    event_id=audit_event_id,
                    target_id=f"source:{source.id}",
                    action="publish",
                    status="failed",
                    error_message=redact_error(str(exc)),
                    payload_snapshot=payload.model_dump(mode="json"),
                    triggered_by=actor,
                    created_at=now,
                    completed_at=now,
                )
            )
        raise HTTPException(status_code=502, detail=f"Upstream event creation failed: {exc}")


@app.post("/api/v1/sync", response_model=SyncResult, tags=["Sync"])
async def trigger_sync(
    all_tenants: bool = Query(False, alias="all", description="Sync all enabled tenants"),
    source: Optional[str] = Query(
        None,
        alias=SOURCE_QUERY_PARAM,
        description="Sync only this collection. Omitted = every enabled collection of the tenant, each independently.",
    ),
    tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant),
):
    """Manually triggers an immediate synchronization from the upstream sources to PostgreSQL."""
    if all_tenants:
        tenants = [t for t in await db_manager.list_tenants() if t.enabled]
        total_count = 0
        for t in tenants:
            result = await sync_collections(t)
            total_count += sum(o["events_count"] for o in result["sources"] if o["ok"])
        status_info = await db_manager.get_sync_status(tenant_id=storage_key(tenant_cfg, default_source(tenant_cfg) or legacy_source(tenant_cfg)))
        return SyncResult(
            status="ok",
            events_count=total_count,
            synced_at=datetime.now().isoformat(),
            backend=status_info.get("backend", "in-memory"),
            tenant_id="all",
        )

    source_cfg = resolve_source(tenant_cfg, source) if (source or "").strip() else None
    try:
        result = await sync_collections(tenant_cfg, source_cfg)
    except Exception as exc:
        if source_cfg is None:
            raise
        raise HTTPException(status_code=502, detail=f"Sync of source '{source_cfg.id}' failed: {redact_error(str(exc))}")
    status_info = await db_manager.get_sync_status(
        tenant_id=storage_key(tenant_cfg, source_cfg or default_source(tenant_cfg) or legacy_source(tenant_cfg))
    )
    return SyncResult(
        status=result["status"],
        events_count=result["events_count"],
        synced_at=datetime.now().isoformat(),
        backend=status_info.get("backend", "in-memory"),
        tenant_id=tenant_cfg.id,
        sources=result["sources"],
    )


@app.get("/api/v1/sync/status", tags=["Sync"])
async def get_sync_status(
    tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant),
    source_cfg: SourceConfig = Depends(resolve_authorized_source),
):
    """Returns database sync status and last execution timestamp for the selected collection."""
    return await db_manager.get_sync_status(tenant_id=storage_key(tenant_cfg, source_cfg))


@app.get("/api/v1/categories", response_model=CategoryList, tags=["Taxonomies"])
async def list_categories(
    tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant),
    source_cfg: SourceConfig = Depends(resolve_authorized_source),
):
    """Returns available categories and main groups for the selected collection."""
    events = await get_all_normalized_events(tenant_cfg, source_cfg)
    cats = set()
    for e in events:
        cats.add(e.category)
        for c in e.categories:
            cats.add(c)

    adapter = get_client_for(tenant_cfg, source_cfg)
    main_groups = await adapter.fetch_main_groups()
    return CategoryList(
        categories=sorted(list(cats)),
        main_groups=main_groups,
    )


@app.get("/api/v1/venues", response_model=VenueList, tags=["Taxonomies"])
async def list_venues(
    tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant),
    source_cfg: SourceConfig = Depends(resolve_authorized_source),
):
    """Returns unique venues extracted from the events of the selected collection."""
    events = await get_all_normalized_events(tenant_cfg, source_cfg)
    venues_dict = {}
    for e in events:
        if e.venue and e.venue not in venues_dict:
            venues_dict[e.venue] = VenueItem(
                id=str(hash(e.venue) % 10000),
                name=e.venue,
                address=e.venue_address,
            )
    return VenueList(venues=list(venues_dict.values()))


@app.get("/api/v1/canva/table/upcoming", response_model=CanvaDataTable, tags=["Canva Connector"])
async def get_canva_upcoming_events_table(
    start_date: Optional[date] = None,
    days: int = Query(7, ge=1, le=60),
    category: Optional[str] = None,
    limit: int = Query(20, ge=1, le=100),
    tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant),
    source_cfg: SourceConfig = Depends(resolve_authorized_source),
):
    """Returns a Canva DataTable of the selected collection for Canva Bulk Create / Autofill."""
    events = await get_all_normalized_events(tenant_cfg, source_cfg)
    base_date = start_date or date.today()
    end_date = base_date + timedelta(days=days)

    filtered = [
        e for e in events
        if base_date.isoformat() <= e.start_time[:10] <= end_date.isoformat()
    ]
    if category and category.lower() != "kaikki":
        cat_lower = category.lower()
        filtered = [f for f in filtered if cat_lower in f.category.lower()]

    page_items = filtered[:limit]
    return build_upcoming_events_table(page_items)


@app.get("/api/v1/canva/table/single/{id}", response_model=CanvaDataTable, tags=["Canva Connector"])
async def get_canva_single_event_table(
    id: str = Path(...),
    tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant),
    source_cfg: SourceConfig = Depends(resolve_authorized_source),
):
    """Returns a 1-row Canva DataTable for a single event spotlight slide."""
    event = await get_event_by_id(id=id, tenant_cfg=tenant_cfg, source_cfg=source_cfg)
    return build_single_event_table(event)


MAP_ZOOM_MIN, MAP_ZOOM_MAX = 6, 17

# Rendered map SVGs: TTL slides with each use (1 day since last use). Entries for today/future dates
# also expire MAP_SVG_FRESH_SECONDS after they were fetched, since their events can still change.
MAP_SVG_IDLE_TTL_SECONDS = int(os.getenv("MAP_SVG_IDLE_TTL_SECONDS", "86400"))
MAP_SVG_FRESH_SECONDS = int(os.getenv("MAP_SVG_FRESH_SECONDS", "900"))
MAP_SVG_CACHE_MAX_BYTES = int(os.getenv("MAP_SVG_CACHE_MAX_BYTES", str(64 * 1024 * 1024)))
# key -> (svg, headers, fetched_at, last_used, is_final)
_map_svg_cache: "OrderedDict[tuple, tuple]" = OrderedDict()


def _map_cache_get(key: tuple, now: float):
    entry = _map_svg_cache.get(key)
    if entry is None:
        return None
    svg, headers, fetched_at, last_used, is_final = entry
    if now - last_used > MAP_SVG_IDLE_TTL_SECONDS or (not is_final and now - fetched_at > MAP_SVG_FRESH_SECONDS):
        del _map_svg_cache[key]
        return None
    _map_svg_cache[key] = (svg, headers, fetched_at, now, is_final)
    _map_svg_cache.move_to_end(key)
    return svg, headers


def _map_cache_put(key: tuple, svg: bytes, headers: Dict[str, str], now: float, is_final: bool) -> None:
    _map_svg_cache[key] = (svg, dict(headers), now, now, is_final)
    _map_svg_cache.move_to_end(key)
    total = sum(len(e[0]) for e in _map_svg_cache.values())
    while total > MAP_SVG_CACHE_MAX_BYTES and len(_map_svg_cache) > 1:
        _, evicted = _map_svg_cache.popitem(last=False)
        total -= len(evicted[0])


def _map_http_error(exc: Exception) -> HTTPException:
    if isinstance(exc, MapsNotSupported):
        return HTTPException(status_code=404, detail="This tenant's event source has no map views.")
    status = exc.status if isinstance(exc, MapUpstreamError) else 502
    # Upstream auth failures are a SiEvE configuration problem, not the caller's.
    if status in (401, 403):
        status = 502
    detail = exc.detail if isinstance(exc, MapUpstreamError) else "Map upstream error"
    return HTTPException(status_code=status, detail=detail)


async def fetch_map_views(tenant: TenantConfig, day: Optional[str] = None) -> Dict[str, Any]:
    try:
        return await MapsClient(tenant).list_map_views(day)
    except (MapsNotSupported, MapUpstreamError) as exc:
        raise _map_http_error(exc)


async def resolve_linked_events_write(
    tenant_cfg: TenantConfig = Depends(resolve_tenant),
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme),
) -> Dict[str, Any]:
    """Binds Linked Events writes to a signed-in human's saved API key."""
    token = credentials.credentials if credentials else None
    authorization = f"Bearer {token}" if token else None
    auth_result = await authenticate_parish_staff(
        tenant_cfg, authorization, required_level="write"
    )
    user = auth_result.get("user") or {}
    user_id = str(user.get("sub") or "").strip()
    if (
        auth_result.get("auth_method") != "oidc"
        or not user.get("is_human")
        or not user_id
    ):
        raise HTTPException(
            status_code=403,
            detail="Linked Events sending requires a signed-in human Tunnus user.",
        )
    source = next(
        (src for src in effective_sources(tenant_cfg) if src.type == "linked-events"),
        None,
    )
    if source is None:
        raise HTTPException(
            status_code=400,
            detail=f"Tenant '{tenant_cfg.id}' is not a linked-events tenant.",
        )
    credential = await db_manager.get_user_credential(
        tenant_cfg.id, user_id, "linked-events", "source", source.id
    )
    if not credential or not credential.password:
        raise HTTPException(
            status_code=409,
            detail=f"Save your own Linked Events API key for source '{source.id}' before sending.",
        )
    bound_source = source.model_copy(
        update={
            "source_config": {
                **(source.source_config or {}),
                "api_key": credential.password,
                "_human_credential_bound": True,
            }
        }
    )
    adapter = create_adapter(source_view(tenant_cfg, bound_source))
    if not isinstance(adapter, LinkedEventsAdapter):
        raise HTTPException(status_code=400, detail="Linked Events adapter is unavailable.")
    return {
        "tenant": tenant_cfg,
        "source": source,
        "adapter": adapter,
        "actor": str(user.get("email") or user_id),
    }


_EVENT_ID_PATTERN = r"^[A-Za-z0-9:_.-]{1,200}$"


@app.post("/api/v1/linked-events/events", tags=["Linked Events"], status_code=201)
async def create_linked_event(
    body: LinkedEventWrite,
    write_ctx: Dict[str, Any] = Depends(resolve_linked_events_write),
):
    """Creates an event on the tenant's Linked Events instance, under the tenant's publisher."""
    tenant_cfg: TenantConfig = write_ctx["tenant"]
    source: SourceConfig = write_ctx["source"]
    adapter: LinkedEventsAdapter = write_ctx["adapter"]
    audit_id = uuid.uuid4().hex[:16]
    audit_event_id = f"linked-source-{uuid.uuid4().hex[:16]}"
    now = datetime.now(timezone.utc).isoformat()
    payload = adapter.prepare_body(body)
    await db_manager.add_publish_log(
        PublishLogEntry(
            id=audit_id,
            tenant_id=tenant_cfg.id,
            event_id=audit_event_id,
            target_id=f"source:{source.id}",
            action="publish",
            status="pending",
            payload_snapshot=payload,
            triggered_by=write_ctx["actor"],
            created_at=now,
        ),
        require_durable=True,
    )
    try:
        created = await adapter.create_upstream_event(payload)
        completed = datetime.now(timezone.utc).isoformat()
        await db_manager.add_publish_log(
            PublishLogEntry(
                id=audit_id,
                tenant_id=tenant_cfg.id,
                event_id=audit_event_id,
                target_id=f"source:{source.id}",
                action="publish",
                status="success",
                external_event_id=created.get("id"),
                payload_snapshot=payload,
                triggered_by=write_ctx["actor"],
                created_at=now,
                completed_at=completed,
            )
        )
    except asyncio.CancelledError:
        await asyncio.shield(
            db_manager.add_publish_log(
                PublishLogEntry(
                    id=audit_id,
                    tenant_id=tenant_cfg.id,
                    event_id=audit_event_id,
                    target_id=f"source:{source.id}",
                    action="publish",
                    status="failed",
                    error_message="Publish cancelled.",
                    payload_snapshot=payload,
                    triggered_by=write_ctx["actor"],
                    created_at=now,
                    completed_at=datetime.now(timezone.utc).isoformat(),
                )
            )
        )
        raise
    except Exception as exc:
        await db_manager.add_publish_log(
            PublishLogEntry(
                id=audit_id,
                tenant_id=tenant_cfg.id,
                event_id=audit_event_id,
                target_id=f"source:{source.id}",
                action="publish",
                status="failed",
                error_message=str(exc),
                payload_snapshot=payload,
                triggered_by=write_ctx["actor"],
                created_at=now,
                completed_at=datetime.now(timezone.utc).isoformat(),
            )
        )
        raise HTTPException(status_code=502, detail=f"Linked Events create failed: {exc}")
    return {"id": created.get("id")}


@app.put("/api/v1/linked-events/events/{event_id}", tags=["Linked Events"])
async def update_linked_event(
    body: LinkedEventWrite,
    event_id: str = Path(..., pattern=_EVENT_ID_PATTERN),
    write_ctx: Dict[str, Any] = Depends(resolve_linked_events_write),
):
    """Replaces an event on the tenant's Linked Events instance. event_id is the upstream id."""
    tenant_cfg: TenantConfig = write_ctx["tenant"]
    source: SourceConfig = write_ctx["source"]
    adapter: LinkedEventsAdapter = write_ctx["adapter"]
    audit_id = uuid.uuid4().hex[:16]
    now = datetime.now(timezone.utc).isoformat()
    payload = adapter.prepare_body(body)
    await db_manager.add_publish_log(
        PublishLogEntry(
            id=audit_id,
            tenant_id=tenant_cfg.id,
            event_id=event_id,
            target_id=f"source:{source.id}",
            action="update",
            status="pending",
            payload_snapshot=payload,
            triggered_by=write_ctx["actor"],
            created_at=now,
        ),
        require_durable=True,
    )
    try:
        updated = await adapter.update_upstream_event(event_id, payload)
        await db_manager.add_publish_log(
            PublishLogEntry(
                id=audit_id,
                tenant_id=tenant_cfg.id,
                event_id=event_id,
                target_id=f"source:{source.id}",
                action="update",
                status="success",
                external_event_id=updated.get("id", event_id),
                payload_snapshot=payload,
                triggered_by=write_ctx["actor"],
                created_at=now,
                completed_at=datetime.now(timezone.utc).isoformat(),
            )
        )
    except asyncio.CancelledError:
        await asyncio.shield(
            db_manager.add_publish_log(
                PublishLogEntry(
                    id=audit_id,
                    tenant_id=tenant_cfg.id,
                    event_id=event_id,
                    target_id=f"source:{source.id}",
                    action="update",
                    status="failed",
                    error_message="Publish cancelled.",
                    payload_snapshot=payload,
                    triggered_by=write_ctx["actor"],
                    created_at=now,
                    completed_at=datetime.now(timezone.utc).isoformat(),
                )
            )
        )
        raise
    except Exception as exc:
        await db_manager.add_publish_log(
            PublishLogEntry(
                id=audit_id,
                tenant_id=tenant_cfg.id,
                event_id=event_id,
                target_id=f"source:{source.id}",
                action="update",
                status="failed",
                error_message=str(exc),
                payload_snapshot=payload,
                triggered_by=write_ctx["actor"],
                created_at=now,
                completed_at=datetime.now(timezone.utc).isoformat(),
            )
        )
        raise HTTPException(status_code=502, detail=f"Linked Events update failed: {exc}")
    return {"id": updated.get("id", event_id)}


@app.get("/api/v1/maps", tags=["Maps"])
async def list_map_views(
    map_date: Optional[date] = Query(None, alias="date", description="Ask for event_count per view on this date (YYYY-MM-DD)"),
    tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant),
):
    """Saved map views of the tenant (Kirkon tapahtumat sieve-map); svg_url_template points at this service.
    With ?date=, each view carries `event_count` when the upstream supplies it."""
    data = await fetch_map_views(tenant_cfg, map_date.isoformat() if map_date else None)
    for view in data.get("views", []):
        view["svg_url_template"] = (
            f"/api/v1/maps/{view.get('slug')}/{{date}}/{{zoom}}.svg?tenant={tenant_cfg.id}"
        )
    return data


@app.get("/api/v1/maps/{slug}/{day}/{zoom}.svg", tags=["Maps"], response_class=Response)
async def get_map_svg(
    slug: str = Path(..., pattern=r"^[a-z0-9-]{1,80}$"),
    day: date = Path(..., description="YYYY-MM-DD"),
    zoom: int = Path(..., ge=MAP_ZOOM_MIN, le=MAP_ZOOM_MAX),
    w: Optional[int] = Query(None, ge=200, le=4096),
    h: Optional[int] = Query(None, ge=200, le=4096),
    tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant),
):
    """Vector map SVG with the day's events, rendered upstream and proxied (Canva-safe SVG)."""
    key = (tenant_cfg.id, slug, day.isoformat(), zoom, w, h)
    now = time.monotonic()
    cached = _map_cache_get(key, now)
    if cached:
        svg, headers = cached
        headers = {**headers, "X-Sieve-Cache": "hit"}
    else:
        try:
            svg, headers = await MapsClient(tenant_cfg).fetch_map_svg(slug, day.isoformat(), zoom, w, h)
        except (MapsNotSupported, MapUpstreamError) as exc:
            raise _map_http_error(exc)
        _map_cache_put(key, svg, headers, now, is_final=day < datetime.now(HELSINKI_TZ).date())
        headers = {**headers, "X-Sieve-Cache": "miss"}
    headers["Cache-Control"] = "private, max-age=300"
    return Response(content=svg, media_type="image/svg+xml", headers=headers)


@app.get("/api/v1/canva/table/maps", response_model=CanvaDataTable, tags=["Canva Connector"])
async def get_canva_map_views_table(
    request: Request,
    map_date: Optional[date] = Query(None, alias="date"),
    zoom: int = Query(14, ge=MAP_ZOOM_MIN, le=MAP_ZOOM_MAX),
    tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant),
):
    """Canva DataTable of the tenant's map views with absolute SVG URLs for the given date and zoom."""
    data = await fetch_map_views(tenant_cfg)
    day = (map_date or date.today()).isoformat()
    base = get_mcp_public_url(str(request.base_url))
    return build_map_views_table(
        data.get("views", []),
        lambda slug: f"{base}/api/v1/maps/{slug}/{day}/{zoom}.svg?tenant={tenant_cfg.id}",
    )


@app.get("/.well-known/tunnus-discovery", response_model=TunnusDiscoveryManifest, tags=["Discovery"])
async def get_tunnus_discovery_manifest(tenant_cfg: TenantConfig = Depends(resolve_tenant)):
    """Returns the Tunnus Service Discovery manifest for automatic endpoint discovery."""
    base_url = tenant_cfg.public_url or os.getenv("PUBLIC_URL", os.getenv("BASE_URL", "https://events.riihimaenseurakunta.fi"))
    all_tenants = [t for t in await db_manager.list_tenants() if t.enabled]
    return TunnusDiscoveryManifest(
        id="simple-event-funnel",
        name="SiEvE",
        type="events",
        venue="all",
        url=base_url,
        auth=ServiceAuth(
            type="oidc",
            audience="simple-event-funnel",
            scopes=["events:read", "canva:connector"],
        ),
        capabilities=["events", "calendar", "canva_connector", "slide_snippets", "multi_tenant", "mcp"],
        metadata={
            "provider": "Katrina Kirkko-ERP (M&V Software)",
            "database": "PostgreSQL 16",
            "sync_interval_seconds": 600,
            "default_tenant": tenant_cfg.id,
            "tenants": await _discovery_tenant_entries(all_tenants),
            "sources": discovery_sources(all_tenants),
            "mcp": {
                "endpoint": "/mcp",
                "protected_resource_metadata": "/.well-known/oauth-protected-resource",
            },
            "canva_connector": {
                "table_endpoints": [
                    "/api/v1/canva/table/upcoming",
                    "/api/v1/canva/table/single/{id}",
                ]
            },
        },
    )


async def _events_or_cached(tenant: TenantConfig, source: SourceConfig) -> List[EventDetail]:
    """Events for health reporting: a collection whose upstream is down reports its cached events
    instead of failing the whole health check (its failure is reported in its own state)."""
    try:
        return await get_all_normalized_events(tenant, source)
    except Exception as exc:
        logger.warning("Health: collection '%s' of tenant=%s unavailable: %s", source.id, tenant.id, redact_error(str(exc)))
        return await cached_events_only(tenant, source)


@app.get("/health", response_model=HealthStatus, tags=["System"])
async def get_health_status(tenant_cfg: TenantConfig = Depends(resolve_tenant)):
    """Health check endpoint for Traefik and monitoring."""
    default_src = default_source(tenant_cfg) or primary_source(tenant_cfg)
    events = await _events_or_cached(tenant_cfg, default_src)
    k_health = get_client_for(tenant_cfg).get_health()
    sync_status = await db_manager.get_sync_status(tenant_id=storage_key(tenant_cfg, default_src))
    tenants = await db_manager.list_tenants()

    # Service-level status covers only this service's own storage. Upstream sync
    # (Katrina) is a per-tenant setting, so its failure is reported in
    # katrina_upstream.state and never degrades the whole service.
    status_str = "healthy"
    if sync_status.get("backend") == "postgresql" and not sync_status.get("connected", False):
        status_str = "degraded"

    primary = primary_source(tenant_cfg)
    primary_status = await source_status(tenant_cfg, primary)
    upstream_state = _upstream_state(k_health, primary_status["failing"])
    configured = bool(k_health.get("configured", True))

    source_states: List[SourceHealthStatus] = []
    for src in effective_sources(tenant_cfg):
        src_health = get_client_for(tenant_cfg, src).get_health()
        src_status = await source_status(tenant_cfg, src)
        source_states.append(SourceHealthStatus(
            id=src.id,
            type=src.type,
            state=_upstream_state(src_health, src_status["failing"]),
            reachable=bool(src_health.get("reachable", True)),
            last_error=src_health.get("last_error") or src_status["last_error"],
            events_count=len(await _events_or_cached(tenant_cfg, src)),
        ))
    if upstream_state != "failing" and any(s_.state == "failing" for s_ in source_states):
        upstream_state = "failing"

    return HealthStatus(
        status=status_str,
        katrina_upstream=KatrinaUpstreamStatus(
            reachable=k_health.get("reachable", True),
            response_time_ms=15.0 if k_health.get("mock_mode") else 85.0,
            last_successful_sync=k_health.get("last_successful_sync"),
            configured=configured,
            state=upstream_state,
            last_error=k_health.get("last_error") or sync_status.get("error"),
        ),
        cache_status=CacheStatus(
            backend=sync_status.get("backend", "in-memory"),
            postgres_connected=sync_status.get("connected", False),
            cached_events_count=len(events),
            last_sync=sync_status.get("last_sync"),
        ),
        timestamp=datetime.now().isoformat(),
        tenant_id=tenant_cfg.id,
        tenants_count=len(tenants),
        sources=source_states,
    )


# --- Root & Admin Endpoints & UI ---

@app.get("/", response_class=HTMLResponse, include_in_schema=False)
async def serve_root():
    """Root landing page: Tunnus SSO sign-in that leads into the Admin UI."""
    return HTMLResponse(content=render_root_page(get_admin_oidc_config()))


@app.get("/admin", response_class=HTMLResponse, tags=["Admin UI"], include_in_schema=False)
@app.get("/admin/", response_class=HTMLResponse, tags=["Admin UI"], include_in_schema=False)
async def serve_admin_ui():
    """Serves the multi-tenant configuration Admin UI."""
    if not ADMIN_HTML_PATH.exists():
        raise HTTPException(status_code=500, detail="Admin UI template missing.")
    return HTMLResponse(content=ADMIN_HTML_PATH.read_text(encoding="utf-8"))


@app.get("/parish", response_class=HTMLResponse, tags=["Parish UI"], include_in_schema=False)
@app.get("/parish/", response_class=HTMLResponse, tags=["Parish UI"], include_in_schema=False)
@app.get("/parish/{tenant_id}", response_class=HTMLResponse, tags=["Parish UI"], include_in_schema=False)
@app.get("/parish/{tenant_id}/", response_class=HTMLResponse, tags=["Parish UI"], include_in_schema=False)
async def serve_parish_ui(tenant_id: Optional[str] = None):
    """Serves the parish-scoped event browsing and multi-target publishing UI."""
    if not PARISH_HTML_PATH.exists():
        raise HTTPException(status_code=500, detail="Parish UI template missing.")
    return HTMLResponse(content=PARISH_HTML_PATH.read_text(encoding="utf-8"))


@app.get("/api/v1/admin/auth/status", tags=["Admin"])
async def admin_auth_status(
    x_admin_token: Optional[str] = Header(None, alias="X-Admin-Token"),
    authorization: Optional[str] = Header(None, alias="Authorization"),
):
    """Reports admin auth configuration (legacy + OIDC public client) and current caller status."""
    legacy_enabled = bool(os.getenv("ADMIN_TOKEN", "").strip() or os.getenv("ADMIN_BEARER_TOKEN", "").strip())
    oidc_cfg = get_admin_oidc_config()
    oidc_public = {
        "enabled": oidc_cfg["enabled"],
        "issuer": oidc_cfg["issuer"] if oidc_cfg["enabled"] else None,
        "client_id": oidc_cfg["client_id"] if oidc_cfg["enabled"] else None,
        "scopes": oidc_cfg["scopes"] if oidc_cfg["enabled"] else None,
        "admin_groups": oidc_cfg["admin_groups"],
    }

    if not legacy_enabled and not oidc_cfg["enabled"]:
        return {
            "auth_required": False,
            "authenticated": True,
            "auth_method": "none",
            "user": {"role": "admin", "sub": "local-dev"},
            "legacy_enabled": False,
            "oidc": oidc_public,
        }

    try:
        auth_res = await authenticate_admin(x_admin_token, authorization)
        return {
            "auth_required": True,
            "authenticated": True,
            "auth_method": auth_res.get("auth_method"),
            "user": auth_res.get("user"),
            "legacy_enabled": legacy_enabled,
            "oidc": oidc_public,
        }
    except HTTPException as exc:
        return {
            "auth_required": True,
            "authenticated": False,
            "auth_method": None,
            "user": None,
            "error": exc.detail if exc.status_code == 403 else None,
            "legacy_enabled": legacy_enabled,
            "oidc": oidc_public,
        }


async def _admin_view(t: TenantConfig) -> TenantAdminView:
    """Admin view of a tenant: its default collection's sync status plus every explicit source's live state."""
    sync_info = await db_manager.get_sync_status(tenant_id=storage_key(t, default_source(t) or legacy_source(t)))
    client_health = get_client_for(t).get_health()
    return _to_admin_view(t, sync_info, client_health, await _admin_source_views(t))


@app.get("/api/v1/admin/tenants", response_model=List[TenantAdminView], tags=["Admin"], dependencies=[Depends(require_admin)])
async def admin_list_tenants():
    """Lists all configured tenants with masked Katrina tokens and sync status."""
    await db_manager.ensure_default_tenant()
    tenants = await db_manager.list_tenants()
    views: List[TenantAdminView] = []
    for t in tenants:
        views.append(await _admin_view(t))
    return views


@app.post("/api/v1/admin/tenants", response_model=TenantAdminView, status_code=201, tags=["Admin"], dependencies=[Depends(require_admin)])
async def admin_create_tenant(payload: TenantCreateRequest):
    """Creates a new Katrina www-module tenant configuration."""
    await db_manager.ensure_default_tenant()
    existing = await db_manager.get_tenant(payload.id)
    if existing:
        raise HTTPException(status_code=409, detail=f"Tenant '{payload.id}' already exists.")

    srktunnus = payload.srktunnus
    srknimi = payload.srknimi
    if payload.source_type == "katrina" and (not srktunnus or not srknimi):
        parsed_unit, parsed_name = parse_katrina_base_url(payload.base_url)
        srktunnus = srktunnus or parsed_unit
        srknimi = srknimi or parsed_name
    source_config = dict(payload.source_config or {})
    if payload.source_type in ("menoinfo", "townbase") and (
        source_config.get("email") or source_config.get("password")
    ):
        raise HTTPException(
            status_code=400,
            detail=(
                "Menoinfo email/password cannot be stored as shared tenant credentials; "
                "each human user must save their own login."
            ),
        )
    if payload.source_type == "linked-events" and source_config.get("api_key"):
        raise HTTPException(
            status_code=400,
            detail=(
                "Linked Events API keys cannot be stored as shared tenant credentials; "
                "each human user must save their own key."
            ),
        )

    tenant = TenantConfig(
        id=payload.id,
        name=payload.name.strip(),
        source_type=payload.source_type,
        source_config=source_config,
        maps=payload.maps or MapsConfig(),
        sources=_prepare_sources(payload.sources, []),
        base_url=payload.base_url.strip().rstrip("/"),
        srktunnus=srktunnus,
        srknimi=srknimi,
        tunnus=payload.tunnus,
        paaryhma=payload.paaryhma.strip() if payload.paaryhma else None,
        events_endpoint=payload.events_endpoint.strip().lstrip("/"),
        groups_endpoint=payload.groups_endpoint.strip().lstrip("/"),
        mock_mode=payload.mock_mode,
        auth_mode=payload.auth_mode,
        api_bearer_key=payload.api_bearer_key,
        tunnus_issuer=payload.tunnus_issuer.strip().rstrip("/") if payload.tunnus_issuer else None,
        tunnus_audience=payload.tunnus_audience.strip() if payload.tunnus_audience else None,
        staff_groups=[g.strip() for g in payload.staff_groups if g.strip()],
        mcp_enabled=payload.mcp_enabled,
        enabled=payload.enabled,
        is_default=payload.is_default,
        public_url=payload.public_url.strip() if payload.public_url else None,
    )
    saved = await db_manager.upsert_tenant(tenant)
    invalidate_tenant_cache(saved.id)
    await discovery_client.refresh()
    return await _admin_view(saved)


@app.get("/api/v1/admin/tenants/{tenant_id}", response_model=TenantAdminView, tags=["Admin"], dependencies=[Depends(require_admin)])
async def admin_get_tenant(tenant_id: str):
    """Returns configuration details for a single tenant (with masked Katrina token)."""
    await db_manager.ensure_default_tenant()
    t = await db_manager.get_tenant(tenant_id)
    if not t:
        raise HTTPException(status_code=404, detail=f"Tenant '{tenant_id}' not found.")
    return await _admin_view(t)


@app.put("/api/v1/admin/tenants/{tenant_id}", response_model=TenantAdminView, tags=["Admin"], dependencies=[Depends(require_admin)])
async def admin_update_tenant(tenant_id: str, payload: TenantUpdateRequest):
    """Updates an existing tenant's Katrina www-module endpoints, IDs, or settings."""
    await db_manager.ensure_default_tenant()
    existing = await db_manager.get_tenant(tenant_id)
    if not existing:
        raise HTTPException(status_code=404, detail=f"Tenant '{tenant_id}' not found.")

    updates: Dict[str, Any] = {}
    if payload.name is not None:
        updates["name"] = payload.name.strip()
    if payload.source_type is not None:
        updates["source_type"] = payload.source_type
    if payload.source_config is not None:
        merged_cfg = dict(payload.source_config)
        existing_cfg = dict(existing.source_config or {})
        for secret_key, flag_key in (("bearer_token", "has_bearer_token"), ("password", "has_password"), ("api_key", "has_api_key")):
            merged_cfg.pop(flag_key, None)
            new_val = merged_cfg.get(secret_key)
            old_val = existing_cfg.get(secret_key)
            if (not new_val or (isinstance(new_val, str) and new_val == mask_token(str(old_val or "")))) and old_val:
                merged_cfg[secret_key] = old_val
        resulting_type = payload.source_type or existing.source_type
        if resulting_type in ("menoinfo", "townbase"):
            if merged_cfg.get("email") or merged_cfg.get("password"):
                raise HTTPException(
                    status_code=400,
                    detail=(
                        "Menoinfo email/password cannot be stored as shared tenant credentials; "
                        "each human user must save their own login."
                    ),
                )
            merged_cfg.pop("email", None)
            merged_cfg.pop("password", None)
        elif resulting_type == "linked-events":
            if merged_cfg.get("api_key"):
                raise HTTPException(
                    status_code=400,
                    detail=(
                        "Linked Events API keys cannot be stored as shared tenant credentials; "
                        "each human user must save their own key."
                    ),
                )
            merged_cfg.pop("api_key", None)
        updates["source_config"] = merged_cfg
    if payload.sources is not None:
        updates["sources"] = _prepare_sources(payload.sources, configured_sources(existing))
    if payload.maps is not None:
        merged_maps = payload.maps.model_copy()
        if not merged_maps.bearer_token and existing.maps.bearer_token:
            merged_maps.bearer_token = existing.maps.bearer_token
        updates["maps"] = merged_maps
    if payload.base_url is not None:
        updates["base_url"] = payload.base_url.strip().rstrip("/")
    if payload.srktunnus is not None:
        updates["srktunnus"] = payload.srktunnus.strip() or None
    if payload.srknimi is not None:
        updates["srknimi"] = payload.srknimi.strip() or None
    if payload.tunnus is not None:
        updates["tunnus"] = payload.tunnus
    if payload.paaryhma is not None:
        updates["paaryhma"] = payload.paaryhma.strip() or None
    if payload.events_endpoint is not None:
        updates["events_endpoint"] = payload.events_endpoint.strip().lstrip("/")
    if payload.groups_endpoint is not None:
        updates["groups_endpoint"] = payload.groups_endpoint.strip().lstrip("/")
    if payload.mock_mode is not None:
        updates["mock_mode"] = payload.mock_mode
    if payload.auth_mode is not None:
        updates["auth_mode"] = payload.auth_mode
    if payload.api_bearer_key is not None:
        updates["api_bearer_key"] = payload.api_bearer_key
    if payload.tunnus_issuer is not None:
        updates["tunnus_issuer"] = payload.tunnus_issuer.strip().rstrip("/") or None
    if payload.tunnus_audience is not None:
        updates["tunnus_audience"] = payload.tunnus_audience.strip() or None
    if payload.staff_groups is not None:
        updates["staff_groups"] = [g.strip() for g in payload.staff_groups if g.strip()]
    if payload.mcp_enabled is not None:
        updates["mcp_enabled"] = payload.mcp_enabled
    if payload.enabled is not None:
        updates["enabled"] = payload.enabled
    if payload.is_default is not None:
        updates["is_default"] = payload.is_default
    if payload.public_url is not None:
        updates["public_url"] = payload.public_url.strip() or None

    updated_tenant = existing.model_copy(update=updates)
    saved = await db_manager.upsert_tenant(updated_tenant)
    invalidate_tenant_cache(saved.id)
    await discovery_client.refresh()
    return await _admin_view(saved)


@app.delete("/api/v1/admin/tenants/{tenant_id}", tags=["Admin"], dependencies=[Depends(require_admin)])
async def admin_delete_tenant(tenant_id: str):
    """Deletes a tenant and its cached events."""
    await db_manager.ensure_default_tenant()
    tenants = await db_manager.list_tenants()
    if len(tenants) <= 1 and any(t.id == tenant_id for t in tenants):
        raise HTTPException(status_code=400, detail="Cannot delete the last remaining tenant.")

    deleted = await db_manager.delete_tenant(tenant_id)
    if not deleted:
        raise HTTPException(status_code=404, detail=f"Tenant '{tenant_id}' not found.")
    invalidate_tenant_cache(tenant_id)
    await discovery_client.refresh()
    return {"status": "deleted", "tenant_id": tenant_id}


@app.post("/api/v1/admin/tenants/{tenant_id}/sync", response_model=SyncResult, tags=["Admin"], dependencies=[Depends(require_admin)])
async def admin_sync_tenant(tenant_id: str):
    """Triggers an immediate upstream sync for the specified tenant."""
    await db_manager.ensure_default_tenant()
    t = await db_manager.get_tenant(tenant_id)
    if not t:
        raise HTTPException(status_code=404, detail=f"Tenant '{tenant_id}' not found.")
    result = await sync_collections(t)
    status_info = await db_manager.get_sync_status(tenant_id=storage_key(t, default_source(t) or legacy_source(t)))
    return SyncResult(
        status=result["status"],
        events_count=result["events_count"],
        synced_at=datetime.now().isoformat(),
        backend=status_info.get("backend", "in-memory"),
        tenant_id=t.id,
        sources=result["sources"],
    )


@app.post("/api/v1/admin/tenants/{tenant_id}/test", response_model=TenantTestResult, tags=["Admin"], dependencies=[Depends(require_admin)])
async def admin_test_tenant(tenant_id: str):
    """Tests connectivity to every enabled event source of the tenant (per source in `sources`)."""
    await db_manager.ensure_default_tenant()
    t = await db_manager.get_tenant(tenant_id)
    if not t:
        raise HTTPException(status_code=404, detail=f"Tenant '{tenant_id}' not found.")
    sources = effective_sources(t)
    if not sources:
        return TenantTestResult(tenant_id=t.id, ok=False, reachable=False, mock_mode=False, error="No enabled event sources.")

    async def _test_one(src: SourceConfig) -> Dict[str, Any]:
        try:
            return await create_adapter(source_view(t, src), storage_key(t, src)).test_connection()
        except Exception as exc:
            return {
                "ok": False, "reachable": False, "mock_mode": False, "events_count": 0,
                "main_groups_count": 0, "main_groups": [], "sample_events": [],
                "response_time_ms": None, "error": redact_error(str(exc)),
            }

    results = await asyncio.gather(*(_test_one(src) for src in sources))
    per_source = [
        {
            "id": src.id, "type": src.type, "ok": r["ok"], "reachable": r["reachable"],
            "events_count": r["events_count"], "error": r["error"],
        }
        for src, r in zip(sources, results)
    ]
    if len(results) == 1:
        return TenantTestResult(tenant_id=t.id, sources=per_source, **results[0])

    # Several sources: the Katrina result (if any) supplies the main groups; counts and errors are combined.
    groups_src = next((r for src, r in zip(sources, results) if src.type == "katrina"), results[0])
    return TenantTestResult(
        tenant_id=t.id,
        sources=per_source,
        ok=all(r["ok"] for r in results),
        reachable=all(r["reachable"] for r in results),
        mock_mode=any(r["mock_mode"] for r in results),
        events_count=sum(r["events_count"] for r in results),
        main_groups_count=groups_src["main_groups_count"],
        main_groups=groups_src["main_groups"],
        sample_events=[e for r in results for e in r["sample_events"]][:5],
        response_time_ms=max((r["response_time_ms"] or 0.0) for r in results),
        error="; ".join(f"{src.id}: {r['error']}" for src, r in zip(sources, results) if r["error"]) or None,
    )


# --- Platform (Superuser) & Per-Tenant (Public) MCP Endpoints ---

@app.get("/.well-known/oauth-protected-resource", tags=["MCP"])
@app.get("/.well-known/oauth-protected-resource/mcp", tags=["MCP"])
async def mcp_protected_resource_metadata(request: Request):
    """RFC 9728 Protected Resource Metadata pointing MCP clients to Tunnus OIDC."""
    public_url = get_mcp_public_url(str(request.base_url))
    return build_protected_resource_metadata(public_url, "/mcp")


@app.get("/.well-known/oauth-protected-resource/{tenant_id}/mcp", tags=["MCP"])
async def mcp_tenant_protected_resource_metadata(request: Request, tenant_id: str):
    """RFC 9728 Protected Resource Metadata for a specific tenant's MCP endpoint."""
    public_url = get_mcp_public_url(str(request.base_url))
    return build_protected_resource_metadata(public_url, f"/{tenant_id}/mcp")


async def _dispatch_mcp(request: Request, scoped_tenant: Optional[TenantConfig]) -> Response:
    public_url = get_mcp_public_url(str(request.base_url))
    auth_header = request.headers.get("authorization", "")
    auth_ctx: Dict[str, Any] = {
        "authenticated": False,
        "is_anonymous": False,
        "is_staff": False,
        "is_superuser": False,
        "raw_token": None,
    }
    if auth_header.lower().startswith("bearer "):
        token = auth_header[7:].strip()
        if token:
            auth_ctx = await verify_mcp_bearer_token(
                token,
                public_url=public_url,
                tenant_audience=scoped_tenant.tunnus_audience if scoped_tenant else None,
                tenant_id=scoped_tenant.id if scoped_tenant else None,
            )

    try:
        payload = await request.json()
    except Exception:
        return JSONResponse(
            status_code=400,
            content={"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}},
        )

    if not isinstance(payload, dict):
        return JSONResponse(
            status_code=400,
            content={"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Invalid Request"}},
        )

    response_payload = await handle_mcp_request(
        payload=payload,
        auth_ctx=auth_ctx,
        public_url=public_url,
        get_events_fn=get_all_normalized_events,
        sync_fn=sync_collections,
        get_client_fn=get_client_for,
        scoped_tenant=scoped_tenant,
    )
    if response_payload is None:
        return Response(status_code=202)
    return JSONResponse(content=response_payload)


@app.post("/mcp", tags=["MCP"])
async def mcp_endpoint(
    request: Request,
    tenant: Optional[str] = Query(None, description="Optional tenant ID for per-tenant public MCP"),
    x_tenant_id: Optional[str] = Header(None, alias="X-Tenant-ID"),
):
    """
    Stateless Streamable HTTP MCP endpoint:
    - Without tenant: Platform-level MCP (superuser only, toggleable via PLATFORM_MCP_ENABLED).
    - With ?tenant=<id> or X-Tenant-ID: Per-tenant public MCP (toggleable per tenant via mcp_enabled).
    """
    requested = (tenant or x_tenant_id or "").strip()
    if requested:
        await db_manager.ensure_default_tenant()
        t_cfg = await db_manager.get_tenant(requested)
        if not t_cfg or not t_cfg.enabled or not t_cfg.mcp_enabled:
            raise HTTPException(status_code=404, detail=f"MCP is not available for tenant '{requested}'.")
        return await _dispatch_mcp(request, scoped_tenant=t_cfg)

    if not is_platform_mcp_enabled():
        raise HTTPException(status_code=404, detail="Platform MCP is disabled.")
    return await _dispatch_mcp(request, scoped_tenant=None)


@app.post("/{tenant_id}/mcp", tags=["MCP"])
async def mcp_tenant_endpoint(request: Request, tenant_id: str):
    """Per-tenant public MCP endpoint (toggleable per tenant via mcp_enabled)."""
    await db_manager.ensure_default_tenant()
    t_cfg = await db_manager.get_tenant(tenant_id)
    if not t_cfg or not t_cfg.enabled or not t_cfg.mcp_enabled:
        raise HTTPException(status_code=404, detail=f"MCP is not available for tenant '{tenant_id}'.")
    return await _dispatch_mcp(request, scoped_tenant=t_cfg)


@app.api_route("/mcp", methods=["GET", "PUT", "DELETE", "PATCH"], include_in_schema=False)
@app.api_route("/{tenant_id}/mcp", methods=["GET", "PUT", "DELETE", "PATCH"], include_in_schema=False)
async def mcp_method_not_allowed():
    return JSONResponse(
        status_code=405,
        headers={"Allow": "POST"},
        content={"jsonrpc": "2.0", "id": None, "error": {"code": -32000, "message": "Method not allowed. Use POST."}},
    )
