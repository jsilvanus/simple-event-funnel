import os
import asyncio
import time
from collections import OrderedDict
import logging
from pathlib import Path as FilePath
from contextlib import asynccontextmanager
from datetime import datetime, date, timedelta
from typing import Optional, List, Dict, Any
from fastapi import FastAPI, HTTPException, Query, Path, Header, Depends, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, Response
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials

from .models import (
    PaginatedEventList,
    EventDetail,
    EventSource,
    EventSummary,
    UPSTREAM_LABELS,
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
    TenantConfig,
    TenantPublicInfo,
    MyTenantInfo,
    TenantCreateRequest,
    TenantUpdateRequest,
    TenantAdminView,
    TenantTestResult,
    MapsAdminView,
    MapsConfig,
)
from .katrina_client import mask_token, parse_katrina_base_url
from .adapters import EventSourceAdapter, HELSINKI_TZ, LinkedEventsAdapter, create_adapter
from .linked_events import LinkedEventWrite, LinkedEventsError
from .maps import MapsClient, MapsNotSupported, MapUpstreamError
from .canva_table import build_upcoming_events_table, build_single_event_table, build_map_views_table
from .database import db_manager
from .auth import tenant_parish, verify_tenant_request_auth, verify_tenant_write_auth, authenticate_admin, get_admin_oidc_config
from .root_page import render_root_page
from .discovery import discovery_client
from .mcp import (
    is_platform_mcp_enabled,
    get_mcp_public_url,
    build_protected_resource_metadata,
    verify_mcp_bearer_token,
    handle_mcp_request,
)

logger = logging.getLogger("simple-event-funnel")

# Per-tenant EventSourceAdapter and L1 cache stores
_tenant_adapters: Dict[str, EventSourceAdapter] = {}
_l1_cache: Dict[str, List[EventDetail]] = {}
_l1_timestamps: Dict[str, datetime] = {}
L1_CACHE_TTL_SECONDS = int(os.getenv("CACHE_TTL_SECONDS", "120"))

ADMIN_HTML_PATH = FilePath(__file__).resolve().parent / "static" / "admin.html"


def get_event_adapter(tenant: TenantConfig) -> EventSourceAdapter:
    """Returns a cached or freshly constructed EventSourceAdapter for the given tenant."""
    adapter = _tenant_adapters.get(tenant.id)
    if adapter is None or not adapter.matches_tenant(tenant):
        adapter = create_adapter(tenant)
        _tenant_adapters[tenant.id] = adapter
    return adapter


def invalidate_tenant_cache(tenant_id: str) -> None:
    _tenant_adapters.pop(tenant_id, None)
    _l1_cache.pop(tenant_id, None)
    _l1_timestamps.pop(tenant_id, None)
    for key in [k for k in _map_svg_cache if k[0] == tenant_id]:
        del _map_svg_cache[key]


def event_source_for(tenant: TenantConfig) -> EventSource:
    """Source label parts for events served from this tenant, e.g. Katrina + Riihimäki."""
    return EventSource(
        id=tenant.id,
        upstream=tenant.source_type,
        upstream_label=UPSTREAM_LABELS.get(tenant.source_type, tenant.source_type),
        tenant=tenant.id,
        tenant_label=tenant.name,
    )


def discovery_sources(tenants: List[TenantConfig]) -> List[Dict[str, str]]:
    """Every source SiEvE serves, advertised in discovery metadata.sources so clients can label events."""
    return [event_source_for(t).model_dump() for t in tenants]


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


async def build_discovery_registration_payload() -> Dict[str, Any]:
    """Builds the service payload for active Tunnus discovery registration."""
    default_t = await db_manager.get_default_tenant()
    all_tenants = [t for t in await db_manager.list_tenants() if t.enabled]
    map_tenants = map_capable_tenants(all_tenants)
    endpoint_url = (
        (default_t.public_url if default_t and default_t.public_url else None)
        or os.getenv("PUBLIC_URL", os.getenv("BASE_URL", "https://events.riihimaenseurakunta.fi"))
    ).strip().rstrip("/")
    return {
        "name": "SiEvE",
        "type": "events",
        "venue": "parish-wide",
        "endpoint_url": endpoint_url,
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
            "tenants": [{"id": t.id, "name": t.name, "source_type": t.source_type, "is_default": t.is_default} for t in all_tenants],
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
            await sync_events_from_upstream(t)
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

# CORS middleware for Canva frontend, infonäytöt and local dev
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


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


async def sync_events_from_upstream(tenant: TenantConfig) -> List[EventDetail]:
    """Fetches and normalizes events via the tenant's EventSourceAdapter, and persists to PostgreSQL and L1."""
    adapter = get_event_adapter(tenant)
    normalized, raw_items = await adapter.fetch_events()
    await db_manager.save_events(normalized, raw_items, tenant_id=tenant.id)

    _l1_cache[tenant.id] = normalized
    _l1_timestamps[tenant.id] = datetime.now()
    return normalized


async def get_all_normalized_events(tenant: TenantConfig) -> List[EventDetail]:
    """
    Returns normalized events for a tenant with multi-tier caching:
    1. L1 in-memory cache (< L1_CACHE_TTL_SECONDS)
    2. PostgreSQL cache
    3. Live Katrina fetch fallback
    """
    now = datetime.now()
    ts = _l1_timestamps.get(tenant.id)
    if ts and (now - ts).total_seconds() < L1_CACHE_TTL_SECONDS and tenant.id in _l1_cache:
        return _l1_cache[tenant.id]

    pg_events = await db_manager.get_all_events(tenant_id=tenant.id)
    if pg_events:
        _l1_cache[tenant.id] = pg_events
        _l1_timestamps[tenant.id] = now
        return pg_events

    return await sync_events_from_upstream(tenant)


def _to_maps_admin_view(maps: MapsConfig) -> MapsAdminView:
    """Map settings for admin responses: the bearer token is replaced by a presence flag and a masked value."""
    return MapsAdminView(
        enabled=maps.enabled,
        base_url=maps.base_url,
        has_bearer_token=bool(maps.bearer_token),
        bearer_token_masked=mask_token(maps.bearer_token),
        tenant=maps.tenant,
    )


def _sanitize_source_config(cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Returns a copy of source_config with secret tokens masked for admin API responses."""
    out = dict(cfg or {})
    if isinstance(out.get("bearer_token"), str) and out["bearer_token"]:
        out["has_bearer_token"] = True
        out["bearer_token"] = mask_token(out["bearer_token"])
    if isinstance(out.get("headers"), dict):
        sanitized_headers = dict(out["headers"])
        for hk, hv in list(sanitized_headers.items()):
            if hk.lower() in ("authorization", "x-api-key") and isinstance(hv, str) and hv:
                sanitized_headers[hk] = mask_token(hv)
        out["headers"] = sanitized_headers
    return out


def _to_admin_view(t: TenantConfig, sync_info: Dict[str, Any], client_health: Dict[str, Any]) -> TenantAdminView:
    return TenantAdminView(
        id=t.id,
        name=t.name,
        source_type=t.source_type,
        source_config=_sanitize_source_config(t.source_config),
        maps=_to_maps_admin_view(t.maps),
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
):
    """Fetches filtered list of church events for the resolved tenant."""
    events = await get_all_normalized_events(tenant_cfg)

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
            source=event_source_for(tenant_cfg),
        )
        for e in page_items
    ]

    cached_ts = _l1_timestamps.get(tenant_cfg.id)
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
    id: str = Path(..., description="Katrina event ID"),
    tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant),
):
    """Returns single event details with slide snippets."""
    events = await get_all_normalized_events(tenant_cfg)
    for ev in events:
        if ev.id == id:
            return ev.model_copy(update={"source": event_source_for(tenant_cfg)})
    raise HTTPException(status_code=404, detail=f"Event '{id}' not found.")


@app.post("/api/v1/sync", response_model=SyncResult, tags=["Sync"])
async def trigger_sync(
    all_tenants: bool = Query(False, alias="all", description="Sync all enabled tenants"),
    tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant),
):
    """Manually triggers an immediate synchronization from Katrina ERP to PostgreSQL."""
    if all_tenants:
        tenants = [t for t in await db_manager.list_tenants() if t.enabled]
        total_count = 0
        for t in tenants:
            synced = await sync_events_from_upstream(t)
            total_count += len(synced)
        status_info = await db_manager.get_sync_status(tenant_id=tenant_cfg.id)
        return SyncResult(
            status="ok",
            events_count=total_count,
            synced_at=datetime.now().isoformat(),
            backend=status_info.get("backend", "in-memory"),
            tenant_id="all",
        )

    events = await sync_events_from_upstream(tenant_cfg)
    status_info = await db_manager.get_sync_status(tenant_id=tenant_cfg.id)
    return SyncResult(
        status="ok",
        events_count=len(events),
        synced_at=datetime.now().isoformat(),
        backend=status_info.get("backend", "in-memory"),
        tenant_id=tenant_cfg.id,
    )


@app.get("/api/v1/sync/status", tags=["Sync"])
async def get_sync_status(tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant)):
    """Returns database sync status and last execution timestamp for the resolved tenant."""
    return await db_manager.get_sync_status(tenant_id=tenant_cfg.id)


@app.get("/api/v1/categories", response_model=CategoryList, tags=["Taxonomies"])
async def list_categories(tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant)):
    """Returns available categories and main groups for the resolved tenant."""
    events = await get_all_normalized_events(tenant_cfg)
    cats = set()
    for e in events:
        cats.add(e.category)
        for c in e.categories:
            cats.add(c)

    adapter = get_event_adapter(tenant_cfg)
    main_groups = await adapter.fetch_main_groups()
    return CategoryList(
        categories=sorted(list(cats)),
        main_groups=main_groups,
    )


@app.get("/api/v1/venues", response_model=VenueList, tags=["Taxonomies"])
async def list_venues(tenant_cfg: TenantConfig = Depends(resolve_authorized_tenant)):
    """Returns unique venues extracted from events and reservations for the resolved tenant."""
    events = await get_all_normalized_events(tenant_cfg)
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
):
    """Returns a Canva DataTable for Canva Bulk Create / Autofill."""
    events = await get_all_normalized_events(tenant_cfg)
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
):
    """Returns a 1-row Canva DataTable for a single event spotlight slide."""
    event = await get_event_by_id(id=id, tenant_cfg=tenant_cfg)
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


async def resolve_write_tenant(
    tenant_cfg: TenantConfig = Depends(resolve_tenant),
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme),
) -> TenantConfig:
    """Resolves the tenant and enforces the Tunnus write permission for it."""
    token = credentials.credentials if credentials else None
    await verify_tenant_write_auth(tenant_cfg, token)
    return tenant_cfg


def _linked_events_adapter(tenant_cfg: TenantConfig) -> LinkedEventsAdapter:
    adapter = get_event_adapter(tenant_cfg)
    if not isinstance(adapter, LinkedEventsAdapter):
        raise HTTPException(status_code=400, detail=f"Tenant '{tenant_cfg.id}' is not a linked-events tenant.")
    return adapter


_EVENT_ID_PATTERN = r"^[A-Za-z0-9:_.-]{1,200}$"


@app.post("/api/v1/linked-events/events", tags=["Linked Events"], status_code=201)
async def create_linked_event(
    body: LinkedEventWrite,
    tenant_cfg: TenantConfig = Depends(resolve_write_tenant),
):
    """Creates an event on the tenant's Linked Events instance, under the tenant's publisher."""
    adapter = _linked_events_adapter(tenant_cfg)
    try:
        created = await adapter.create_upstream_event(adapter.prepare_body(body))
    except LinkedEventsError as exc:
        raise HTTPException(status_code=502, detail=str(exc))
    return {"id": created.get("id")}


@app.put("/api/v1/linked-events/events/{event_id}", tags=["Linked Events"])
async def update_linked_event(
    body: LinkedEventWrite,
    event_id: str = Path(..., pattern=_EVENT_ID_PATTERN),
    tenant_cfg: TenantConfig = Depends(resolve_write_tenant),
):
    """Replaces an event on the tenant's Linked Events instance. event_id is the upstream id."""
    adapter = _linked_events_adapter(tenant_cfg)
    try:
        updated = await adapter.update_upstream_event(event_id, adapter.prepare_body(body))
    except LinkedEventsError as exc:
        raise HTTPException(status_code=502, detail=str(exc))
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
            "tenants": [{"id": t.id, "name": t.name, "source_type": t.source_type, "is_default": t.is_default} for t in all_tenants],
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


@app.get("/health", response_model=HealthStatus, tags=["System"])
async def get_health_status(tenant_cfg: TenantConfig = Depends(resolve_tenant)):
    """Health check endpoint for Traefik and monitoring."""
    events = await get_all_normalized_events(tenant_cfg)
    adapter = get_event_adapter(tenant_cfg)
    k_health = adapter.get_health()
    sync_status = await db_manager.get_sync_status(tenant_id=tenant_cfg.id)
    tenants = await db_manager.list_tenants()

    # Service-level status covers only this service's own storage. Upstream sync
    # (Katrina) is a per-tenant setting, so its failure is reported in
    # katrina_upstream.state and never degrades the whole service.
    status_str = "healthy"
    if sync_status.get("backend") == "postgresql" and not sync_status.get("connected", False):
        status_str = "degraded"

    configured = bool(k_health.get("configured", True))
    if k_health.get("mock_mode"):
        upstream_state = "mock"
    elif not configured:
        upstream_state = "not_configured"
    elif not k_health.get("reachable", True) or sync_status.get("status") in ("degraded", "error"):
        upstream_state = "failing"
    else:
        upstream_state = "ok"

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


@app.get("/api/v1/admin/auth/status", tags=["Admin"])
async def admin_auth_status(
    x_admin_token: Optional[str] = Header(None, alias="X-Admin-Token"),
    authorization: Optional[str] = Header(None, alias="Authorization"),
):
    """Reports admin auth configuration (legacy + OIDC public client) and current caller status."""
    legacy_enabled = bool(os.getenv("ADMIN_TOKEN", "").strip())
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


@app.get("/api/v1/admin/tenants", response_model=List[TenantAdminView], tags=["Admin"], dependencies=[Depends(require_admin)])
async def admin_list_tenants():
    """Lists all configured tenants with masked Katrina tokens and sync status."""
    await db_manager.ensure_default_tenant()
    tenants = await db_manager.list_tenants()
    views: List[TenantAdminView] = []
    for t in tenants:
        sync_info = await db_manager.get_sync_status(tenant_id=t.id)
        client_health = get_event_adapter(t).get_health()
        views.append(_to_admin_view(t, sync_info, client_health))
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

    tenant = TenantConfig(
        id=payload.id,
        name=payload.name.strip(),
        source_type=payload.source_type,
        source_config=payload.source_config,
        maps=payload.maps or MapsConfig(),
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
        mcp_enabled=payload.mcp_enabled,
        enabled=payload.enabled,
        is_default=payload.is_default,
        public_url=payload.public_url.strip() if payload.public_url else None,
    )
    saved = await db_manager.upsert_tenant(tenant)
    invalidate_tenant_cache(saved.id)
    await discovery_client.refresh()
    sync_info = await db_manager.get_sync_status(tenant_id=saved.id)
    client_health = get_event_adapter(saved).get_health()
    return _to_admin_view(saved, sync_info, client_health)


@app.get("/api/v1/admin/tenants/{tenant_id}", response_model=TenantAdminView, tags=["Admin"], dependencies=[Depends(require_admin)])
async def admin_get_tenant(tenant_id: str):
    """Returns configuration details for a single tenant (with masked Katrina token)."""
    await db_manager.ensure_default_tenant()
    t = await db_manager.get_tenant(tenant_id)
    if not t:
        raise HTTPException(status_code=404, detail=f"Tenant '{tenant_id}' not found.")
    sync_info = await db_manager.get_sync_status(tenant_id=t.id)
    client_health = get_event_adapter(t).get_health()
    return _to_admin_view(t, sync_info, client_health)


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
        merged_cfg.pop("has_bearer_token", None)
        existing_cfg = dict(existing.source_config or {})
        if not merged_cfg.get("bearer_token") and existing_cfg.get("bearer_token"):
            merged_cfg["bearer_token"] = existing_cfg["bearer_token"]
        updates["source_config"] = merged_cfg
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
    sync_info = await db_manager.get_sync_status(tenant_id=saved.id)
    client_health = get_event_adapter(saved).get_health()
    return _to_admin_view(saved, sync_info, client_health)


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
    events = await sync_events_from_upstream(t)
    status_info = await db_manager.get_sync_status(tenant_id=t.id)
    return SyncResult(
        status="ok",
        events_count=len(events),
        synced_at=datetime.now().isoformat(),
        backend=status_info.get("backend", "in-memory"),
        tenant_id=t.id,
    )


@app.post("/api/v1/admin/tenants/{tenant_id}/test", response_model=TenantTestResult, tags=["Admin"], dependencies=[Depends(require_admin)])
async def admin_test_tenant(tenant_id: str):
    """Tests connectivity to the tenant's Katrina www-module endpoints."""
    await db_manager.ensure_default_tenant()
    t = await db_manager.get_tenant(tenant_id)
    if not t:
        raise HTTPException(status_code=404, detail=f"Tenant '{tenant_id}' not found.")
    adapter = create_adapter(t)
    result = await adapter.test_connection()
    return TenantTestResult(tenant_id=t.id, **result)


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
            auth_ctx = await verify_mcp_bearer_token(token)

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
        sync_fn=sync_events_from_upstream,
        get_client_fn=get_event_adapter,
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
