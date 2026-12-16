import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, File, Form, Header, HTTPException, Query, Request, UploadFile
from fastapi.responses import Response

from .adapters import create_adapter
from .auth import authenticate_parish_staff, get_parish_oidc_config
from .database import db_manager
from .media import read_media_bytes, save_uploaded_image
from .models import (
    EventDetail,
    EventTargetOverride,
    EventTargetOverrideRequest,
    MediaAsset,
    MapsConfig,
    ParishSettingsUpdateRequest,
    ParishSourceCredentialsUpdate,
    ParishSourcesUpdateRequest,
    PublishLogEntry,
    PublishRequest,
    PublishTargetConfig,
    PublishTargetCreateRequest,
    PublishTargetUpdateRequest,
    PublishTargetView,
    SourceConfig,
    SyncResult,
    TenantConfig,
)
from .sources import configured_sources, effective_sources, storage_key
from .targets import create_target_adapter

logger = logging.getLogger("simple-event-funnel.parish")
router = APIRouter(tags=["Parish Publishing"])


async def _get_enabled_tenant(tenant_id: str) -> TenantConfig:
    await db_manager.ensure_default_tenant()
    tenant = await db_manager.get_tenant(tenant_id)
    if not tenant or not tenant.enabled:
        raise HTTPException(status_code=404, detail=f"Tenant '{tenant_id}' not found or disabled.")
    return tenant


def _require_parish_level(required_level: str):
    async def _dep(
        tenant_id: str,
        authorization: Optional[str] = Header(None, alias="Authorization"),
        x_tenant_key: Optional[str] = Header(None, alias="X-Tenant-Key"),
    ) -> Dict[str, Any]:
        tenant = await _get_enabled_tenant(tenant_id)
        auth_res = await authenticate_parish_staff(tenant, authorization, x_tenant_key, required_level=required_level)
        return {"tenant": tenant, "auth": auth_res}
    return _dep


require_parish_read = _require_parish_level("read")
require_parish_write = _require_parish_level("write")
require_parish_config = _require_parish_level("config")
require_parish_admin = _require_parish_level("admin")


def _to_target_view(t: PublishTargetConfig) -> PublishTargetView:
    """Returns a parish-safe view of a publish target (never exposes secret values)."""
    creds = {k: v for k, v in (t.credentials or {}).items() if v is not None and str(v) != ""}
    return PublishTargetView(
        id=t.id,
        tenant_id=t.tenant_id,
        name=t.name,
        target_type=t.target_type,
        enabled=t.enabled,
        default_publish_state=t.default_publish_state,
        config=dict(t.config or {}),
        has_credentials=bool(creds),
        credential_keys=sorted(creds.keys()),
        created_at=t.created_at,
        updated_at=t.updated_at,
    )


def _source_as_tenant(tenant: TenantConfig, src: SourceConfig) -> TenantConfig:
    return tenant.model_copy(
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


def _build_parish_sources_view(tenant: TenantConfig) -> Dict[str, Any]:
    sources = configured_sources(tenant)
    kat = next((s for s in sources if s.type == "katrina"), None)
    kt = next((s for s in sources if s.type == "kirkon-tapahtumat"), None)
    return {
        "katrina": {
            "enabled": bool(kat.enabled) if kat else False,
            "parish_id": (kat.srknimi or kat.srktunnus or "") if kat else "",
            "base_url": (kat.base_url or "") if kat else "",
        },
        "kirkon_tapahtumat": {
            "enabled": bool(kt.enabled) if kt else False,
            "base_url": (kt.base_url or "") if kt else "",
            "has_token": bool((kt.source_config or {}).get("bearer_token")) if kt else False,
        },
    }


async def _load_events_for_tenant(tenant: TenantConfig) -> List[EventDetail]:
    sources = effective_sources(tenant)
    if not sources:
        return []
    all_events: List[EventDetail] = []
    seen_ids = set()
    for src in sources:
        skey = storage_key(tenant, src)
        events = await db_manager.get_all_events(tenant_id=skey)
        if not events:
            try:
                adapter = create_adapter(_source_as_tenant(tenant, src))
                events, raw_items = await adapter.fetch_events()
                await db_manager.save_events(events, raw_items, tenant_id=skey)
            except Exception as exc:
                logger.warning("Failed loading source=%s for tenant=%s: %s", src.id, tenant.id, exc)
                events = []
        for ev in events:
            if ev.id not in seen_ids:
                seen_ids.add(ev.id)
                all_events.append(ev)
    all_events.sort(key=lambda x: x.start_time)
    return all_events


@router.get("/api/v1/parish/{tenant_id}/auth/status")
async def parish_auth_status(
    tenant_id: str,
    authorization: Optional[str] = Header(None, alias="Authorization"),
    x_tenant_key: Optional[str] = Header(None, alias="X-Tenant-Key"),
):
    tenant = await _get_enabled_tenant(tenant_id)
    oidc_cfg = get_parish_oidc_config()
    bearer_auth_enabled = tenant.auth_mode == "bearer" and bool(tenant.api_bearer_key)
    auth_required = bool(oidc_cfg["enabled"] or bearer_auth_enabled)

    authenticated = not auth_required
    user: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    if auth_required and (authorization or x_tenant_key):
        try:
            res = await authenticate_parish_staff(tenant, authorization, x_tenant_key)
            authenticated = True
            user = res.get("user")
        except HTTPException as exc:
            error = str(exc.detail)
            authenticated = False
    elif not auth_required:
        user = {"role": "parish-dev", "sub": "local-dev", "tenant_id": tenant.id}

    return {
        "tenant_id": tenant.id,
        "tenant_name": tenant.name,
        "auth_required": auth_required,
        "authenticated": authenticated,
        "bearer_auth_enabled": bearer_auth_enabled,
        "oidc": {
            "enabled": oidc_cfg["enabled"],
            "issuer": oidc_cfg["issuer"] if oidc_cfg["enabled"] else None,
            "client_id": oidc_cfg["client_id"] if oidc_cfg["enabled"] else None,
            "scopes": oidc_cfg["scopes"] if oidc_cfg["enabled"] else None,
        },
        "user": user,
        "error": error,
    }


@router.get("/api/v1/parish/{tenant_id}/context")
async def parish_context(ctx: Dict[str, Any] = Depends(require_parish_read)):
    tenant: TenantConfig = ctx["tenant"]
    targets = await db_manager.list_targets(tenant.id)
    sync_status = await db_manager.get_sync_status(tenant_id=tenant.id)
    src_cfg = tenant.source_config or {}
    return {
        "tenant": {
            "id": tenant.id,
            "name": tenant.name,
            "source_type": tenant.source_type,
            "base_url": tenant.base_url,
            "public_url": tenant.public_url,
            "has_tunnus": bool(tenant.tunnus),
            "has_api_bearer_key": bool(tenant.api_bearer_key),
            "has_source_bearer_token": bool(src_cfg.get("bearer_token")),
            "has_source_api_key": bool(src_cfg.get("api_key")),
            "has_source_password": bool(src_cfg.get("password")),
            "source_email": src_cfg.get("email") or None,
        },
        "sources_config": _build_parish_sources_view(tenant),
        "settings": {
            "id": tenant.id,
            "name": tenant.name,
            "public_url": tenant.public_url or "",
            "auth_mode": tenant.auth_mode,
            "has_api_bearer_key": bool(tenant.api_bearer_key),
            "tunnus_issuer": tenant.tunnus_issuer or "",
            "tunnus_audience": tenant.tunnus_audience or "",
            "mcp_enabled": tenant.mcp_enabled,
            "maps": {
                "enabled": bool(tenant.maps.enabled),
                "base_url": tenant.maps.base_url or "",
                "has_bearer_token": bool(tenant.maps.bearer_token),
                "tenant": tenant.maps.tenant or "",
            },
        },
        "targets": [_to_target_view(t) for t in targets],
        "sync_status": sync_status,
        "user": ctx["auth"].get("user"),
    }


@router.put("/api/v1/parish/{tenant_id}/sources")
async def update_parish_sources(
    payload: ParishSourcesUpdateRequest,
    ctx: Dict[str, Any] = Depends(require_parish_config),
):
    """Toggle Katrina and Kirkon tapahtumat sources separately and update their non-secret/write-only settings."""
    tenant: TenantConfig = ctx["tenant"]
    sources = list(configured_sources(tenant))

    if payload.katrina is not None:
        kat = next((s for s in sources if s.type == "katrina"), None)
        if kat is None:
            kat = SourceConfig(
                id="katrina",
                type="katrina",
                enabled=payload.katrina.enabled,
                base_url=payload.katrina.base_url.strip().rstrip("/"),
                srknimi=(payload.katrina.parish_id or "").strip() or None,
            )
            sources.append(kat)
        else:
            idx = sources.index(kat)
            sources[idx] = kat.model_copy(
                update={
                    "enabled": payload.katrina.enabled,
                    "base_url": payload.katrina.base_url.strip().rstrip("/"),
                    "srknimi": (payload.katrina.parish_id or "").strip() or None,
                }
            )

    if payload.kirkon_tapahtumat is not None:
        kt = next((s for s in sources if s.type == "kirkon-tapahtumat"), None)
        if kt is None:
            sc: Dict[str, Any] = {}
            if payload.kirkon_tapahtumat.token and payload.kirkon_tapahtumat.token.strip():
                sc["bearer_token"] = payload.kirkon_tapahtumat.token.strip()
            kt = SourceConfig(
                id="kt",
                type="kirkon-tapahtumat",
                enabled=payload.kirkon_tapahtumat.enabled,
                base_url=payload.kirkon_tapahtumat.base_url.strip().rstrip("/"),
                events_endpoint="",
                source_config=sc,
            )
            sources.append(kt)
        else:
            idx = sources.index(kt)
            sc = dict(kt.source_config or {})
            if payload.kirkon_tapahtumat.token and payload.kirkon_tapahtumat.token.strip():
                sc["bearer_token"] = payload.kirkon_tapahtumat.token.strip()
            sources[idx] = kt.model_copy(
                update={
                    "enabled": payload.kirkon_tapahtumat.enabled,
                    "base_url": payload.kirkon_tapahtumat.base_url.strip().rstrip("/"),
                    "source_config": sc,
                }
            )

    saved = await db_manager.upsert_tenant(tenant.model_copy(update={"sources": sources}))
    return {"ok": True, "tenant_id": saved.id, "sources_config": _build_parish_sources_view(saved)}


@router.put("/api/v1/parish/{tenant_id}/settings")
async def update_parish_settings(
    payload: ParishSettingsUpdateRequest,
    ctx: Dict[str, Any] = Depends(require_parish_config),
):
    """Updates parish-owned settings (name, public_url, auth_mode, mcp_enabled, maps) without slug or activation controls."""
    tenant: TenantConfig = ctx["tenant"]
    updates: Dict[str, Any] = {}
    if payload.name is not None:
        updates["name"] = payload.name.strip()
    if payload.public_url is not None:
        updates["public_url"] = payload.public_url.strip() or None
    if payload.auth_mode is not None:
        updates["auth_mode"] = payload.auth_mode
    if payload.api_bearer_key is not None and payload.api_bearer_key.strip():
        updates["api_bearer_key"] = payload.api_bearer_key.strip()
    if payload.tunnus_issuer is not None:
        updates["tunnus_issuer"] = payload.tunnus_issuer.strip().rstrip("/") or None
    if payload.tunnus_audience is not None:
        updates["tunnus_audience"] = payload.tunnus_audience.strip() or None
    if payload.mcp_enabled is not None:
        updates["mcp_enabled"] = payload.mcp_enabled
    if payload.maps is not None:
        merged_maps = payload.maps.model_copy()
        if not merged_maps.bearer_token and tenant.maps and tenant.maps.bearer_token:
            merged_maps = merged_maps.model_copy(update={"bearer_token": tenant.maps.bearer_token})
        updates["maps"] = merged_maps

    saved = await db_manager.upsert_tenant(tenant.model_copy(update=updates))
    return {
        "ok": True,
        "settings": {
            "id": saved.id,
            "name": saved.name,
            "public_url": saved.public_url or "",
            "auth_mode": saved.auth_mode,
            "has_api_bearer_key": bool(saved.api_bearer_key),
            "tunnus_issuer": saved.tunnus_issuer or "",
            "tunnus_audience": saved.tunnus_audience or "",
            "mcp_enabled": saved.mcp_enabled,
            "maps": {
                "enabled": bool(saved.maps.enabled),
                "base_url": saved.maps.base_url or "",
                "has_bearer_token": bool(saved.maps.bearer_token),
                "tenant": saved.maps.tenant or "",
            },
        },
    }


@router.put("/api/v1/parish/{tenant_id}/source-credentials")
async def update_parish_source_credentials(
    payload: ParishSourceCredentialsUpdate,
    ctx: Dict[str, Any] = Depends(require_parish_config),
):
    """Write-only update for parish's own upstream tokens/credentials; never returns secret values."""
    tenant: TenantConfig = ctx["tenant"]
    updates: Dict[str, Any] = {}
    if payload.tunnus is not None and payload.tunnus.strip():
        updates["tunnus"] = payload.tunnus.strip()
    if payload.api_bearer_key is not None and payload.api_bearer_key.strip():
        updates["api_bearer_key"] = payload.api_bearer_key.strip()

    src_cfg = dict(tenant.source_config or {})
    if payload.bearer_token is not None and payload.bearer_token.strip():
        src_cfg["bearer_token"] = payload.bearer_token.strip()
    if payload.api_key is not None and payload.api_key.strip():
        src_cfg["api_key"] = payload.api_key.strip()
    if payload.email is not None:
        src_cfg["email"] = payload.email.strip()
    if payload.password is not None and payload.password:
        src_cfg["password"] = payload.password
    updates["source_config"] = src_cfg

    saved = await db_manager.upsert_tenant(tenant.model_copy(update=updates))
    saved_cfg = saved.source_config or {}
    return {
        "ok": True,
        "tenant_id": saved.id,
        "has_tunnus": bool(saved.tunnus),
        "has_api_bearer_key": bool(saved.api_bearer_key),
        "has_source_bearer_token": bool(saved_cfg.get("bearer_token")),
        "has_source_api_key": bool(saved_cfg.get("api_key")),
        "has_source_password": bool(saved_cfg.get("password")),
        "source_email": saved_cfg.get("email") or None,
    }


@router.post("/api/v1/parish/{tenant_id}/sync", response_model=SyncResult)
async def parish_sync_events(ctx: Dict[str, Any] = Depends(require_parish_write)):
    tenant: TenantConfig = ctx["tenant"]
    total = 0
    for src in effective_sources(tenant):
        adapter = create_adapter(_source_as_tenant(tenant, src))
        normalized, raw_items = await adapter.fetch_events()
        await db_manager.save_events(normalized, raw_items, tenant_id=storage_key(tenant, src))
        total += len(normalized)
    return SyncResult(
        status="success",
        events_count=total,
        synced_at=datetime.now(timezone.utc).isoformat(),
        backend="postgresql" if db_manager.is_connected else "in-memory",
        tenant_id=tenant.id,
    )


@router.get("/api/v1/parish/{tenant_id}/events")
async def parish_list_events(
    q: Optional[str] = Query(None),
    category: Optional[str] = Query(None),
    venue: Optional[str] = Query(None),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    target_status: Optional[str] = Query(None, description="all|unpublished|draft|published|failed"),
    page: int = Query(1, ge=1),
    limit: int = Query(25, ge=1, le=200),
    ctx: Dict[str, Any] = Depends(require_parish_read),
):
    tenant: TenantConfig = ctx["tenant"]
    events = await _load_events_for_tenant(tenant)
    targets = await db_manager.list_targets(tenant.id)
    overrides = await db_manager.list_overrides_for_tenant(tenant.id)
    logs = await db_manager.list_publish_logs(tenant.id, limit=500)

    ov_map = {(ov.event_id, ov.target_id): ov for ov in overrides}
    latest_log_map: Dict[tuple, PublishLogEntry] = {}
    for lg in logs:
        key = (lg.event_id, lg.target_id)
        if key not in latest_log_map:
            latest_log_map[key] = lg

    filtered: List[Dict[str, Any]] = []
    q_low = (q or "").strip().lower()
    cat_low = (category or "").strip().lower()
    venue_low = (venue or "").strip().lower()

    for ev in events:
        if q_low and q_low not in ev.title.lower() and q_low not in ev.description_clean.lower() and q_low not in ev.venue.lower():
            continue
        if cat_low and not any(cat_low in c.lower() for c in ev.categories):
            continue
        if venue_low and venue_low not in ev.venue.lower():
            continue
        if start_date and ev.start_time[:10] < start_date:
            continue
        if end_date and ev.start_time[:10] > end_date:
            continue

        target_states: Dict[str, Dict[str, Any]] = {}
        for tgt in targets:
            ov = ov_map.get((ev.id, tgt.id))
            lg = latest_log_map.get((ev.id, tgt.id))
            target_states[tgt.id] = {
                "target_id": tgt.id,
                "target_name": tgt.name,
                "included": ov.included if ov else True,
                "publish_state": ov.publish_state if ov else tgt.default_publish_state,
                "has_override": ov is not None,
                "last_status": lg.status if lg else None,
                "last_action": lg.action if lg else None,
                "external_event_id": lg.external_event_id if lg else None,
                "external_url": lg.external_url if lg else None,
                "last_published_at": lg.completed_at or lg.created_at if lg else None,
            }

        if target_status and target_status != "all":
            statuses = [ts["last_status"] for ts in target_states.values()]
            actions = [ts["last_action"] for ts in target_states.values()]
            if target_status == "unpublished" and any(s == "success" for s in statuses):
                continue
            if target_status == "published" and not any(s == "success" and a in ("publish", "update") for s, a in zip(statuses, actions)):
                continue
            if target_status == "draft" and not any(s == "success" and a == "draft" for s, a in zip(statuses, actions)):
                continue
            if target_status == "failed" and not any(s == "failed" for s in statuses):
                continue

        filtered.append({
            "event": ev.model_dump(),
            "targets": target_states,
        })

    total = len(filtered)
    offset = (page - 1) * limit
    items = filtered[offset:offset + limit]
    return {
        "total": total,
        "page": page,
        "limit": limit,
        "has_next": (offset + limit) < total,
        "items": items,
    }


@router.get("/api/v1/parish/{tenant_id}/events/{event_id}")
async def parish_get_event_detail(
    event_id: str,
    ctx: Dict[str, Any] = Depends(require_parish_read),
):
    tenant: TenantConfig = ctx["tenant"]
    events = await _load_events_for_tenant(tenant)
    found = next((ev for ev in events if ev.id == event_id), None)
    if not found:
        raise HTTPException(status_code=404, detail=f"Event '{event_id}' not found.")
    overrides = await db_manager.list_overrides_for_event(tenant.id, event_id)
    logs = await db_manager.list_publish_logs(tenant.id, event_id=event_id, limit=50)
    return {
        "event": found.model_dump(),
        "overrides": {ov.target_id: ov.model_dump() for ov in overrides},
        "logs": [lg.model_dump() for lg in logs],
    }


@router.get("/api/v1/parish/{tenant_id}/targets", response_model=List[PublishTargetView])
async def parish_list_targets(ctx: Dict[str, Any] = Depends(require_parish_read)):
    targets = await db_manager.list_targets(ctx["tenant"].id)
    return [_to_target_view(t) for t in targets]


@router.post("/api/v1/parish/{tenant_id}/targets", response_model=PublishTargetView, status_code=201)
async def parish_create_target(
    payload: PublishTargetCreateRequest,
    ctx: Dict[str, Any] = Depends(require_parish_config),
):
    tenant: TenantConfig = ctx["tenant"]
    existing = await db_manager.get_target(tenant.id, payload.id)
    if existing:
        raise HTTPException(status_code=409, detail=f"Target '{payload.id}' already exists.")
    target = PublishTargetConfig(
        id=payload.id,
        tenant_id=tenant.id,
        name=payload.name.strip(),
        target_type=payload.target_type,
        enabled=payload.enabled,
        default_publish_state=payload.default_publish_state,
        config=dict(payload.config or {}),
        credentials={k: v for k, v in (payload.credentials or {}).items() if v is not None and str(v) != ""},
    )
    saved = await db_manager.upsert_target(target)
    return _to_target_view(saved)


@router.put("/api/v1/parish/{tenant_id}/targets/{target_id}", response_model=PublishTargetView)
async def parish_update_target(
    target_id: str,
    payload: PublishTargetUpdateRequest,
    ctx: Dict[str, Any] = Depends(require_parish_config),
):
    tenant: TenantConfig = ctx["tenant"]
    existing = await db_manager.get_target(tenant.id, target_id)
    if not existing:
        raise HTTPException(status_code=404, detail=f"Target '{target_id}' not found.")

    updates: Dict[str, Any] = {}
    if payload.name is not None:
        updates["name"] = payload.name.strip()
    if payload.target_type is not None:
        updates["target_type"] = payload.target_type
    if payload.enabled is not None:
        updates["enabled"] = payload.enabled
    if payload.default_publish_state is not None:
        updates["default_publish_state"] = payload.default_publish_state
    if payload.config is not None:
        updates["config"] = dict(payload.config)
    if payload.credentials is not None:
        merged_creds = dict(existing.credentials or {})
        for k, v in payload.credentials.items():
            if v is not None and str(v) != "":
                merged_creds[k] = v
        updates["credentials"] = merged_creds

    saved = await db_manager.upsert_target(existing.model_copy(update=updates))
    return _to_target_view(saved)


@router.delete("/api/v1/parish/{tenant_id}/targets/{target_id}")
async def parish_delete_target(
    target_id: str,
    ctx: Dict[str, Any] = Depends(require_parish_config),
):
    deleted = await db_manager.delete_target(ctx["tenant"].id, target_id)
    if not deleted:
        raise HTTPException(status_code=404, detail=f"Target '{target_id}' not found.")
    return {"ok": True, "deleted": target_id}


@router.post("/api/v1/parish/{tenant_id}/targets/{target_id}/test")
async def parish_test_target(
    target_id: str,
    ctx: Dict[str, Any] = Depends(require_parish_config),
):
    target = await db_manager.get_target(ctx["tenant"].id, target_id)
    if not target:
        raise HTTPException(status_code=404, detail=f"Target '{target_id}' not found.")
    adapter = create_target_adapter(target)
    return await adapter.test_connection()


@router.put("/api/v1/parish/{tenant_id}/events/{event_id}/overrides/{target_id}", response_model=EventTargetOverride)
async def parish_save_override(
    event_id: str,
    target_id: str,
    payload: EventTargetOverrideRequest,
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    tenant: TenantConfig = ctx["tenant"]
    target = await db_manager.get_target(tenant.id, target_id)
    if not target:
        raise HTTPException(status_code=404, detail=f"Target '{target_id}' not found.")

    user = ctx["auth"].get("user") or {}
    updated_by = user.get("email") or user.get("sub")
    ov = EventTargetOverride(
        tenant_id=tenant.id,
        event_id=event_id,
        target_id=target_id,
        included=payload.included,
        publish_state=payload.publish_state,
        title_override=payload.title_override,
        description_override=payload.description_override,
        short_description_override=payload.short_description_override,
        venue_override=payload.venue_override,
        link_url_override=payload.link_url_override,
        image_url=payload.image_url,
        image_asset_id=payload.image_asset_id,
        image_alt=payload.image_alt,
        target_categories=payload.target_categories,
        target_collections=payload.target_collections,
        extra_fields=payload.extra_fields,
        updated_by=updated_by,
    )
    return await db_manager.upsert_override(ov)


@router.delete("/api/v1/parish/{tenant_id}/events/{event_id}/overrides/{target_id}")
async def parish_delete_override(
    event_id: str,
    target_id: str,
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    deleted = await db_manager.delete_override(ctx["tenant"].id, event_id, target_id)
    return {"ok": True, "deleted": deleted}


@router.post("/api/v1/parish/{tenant_id}/events/{event_id}/preview/{target_id}")
async def parish_preview_payload(
    event_id: str,
    target_id: str,
    mode: Optional[str] = Query(None, description="Optional 'draft' or 'published' override"),
    ctx: Dict[str, Any] = Depends(require_parish_read),
):
    tenant: TenantConfig = ctx["tenant"]
    target = await db_manager.get_target(tenant.id, target_id)
    if not target:
        raise HTTPException(status_code=404, detail=f"Target '{target_id}' not found.")
    events = await _load_events_for_tenant(tenant)
    event = next((ev for ev in events if ev.id == event_id), None)
    if not event:
        raise HTTPException(status_code=404, detail=f"Event '{event_id}' not found.")

    ov = await db_manager.get_override(tenant.id, event_id, target_id)
    requested_state = mode if mode in ("draft", "published") else (ov.publish_state if ov else target.default_publish_state)
    adapter = create_target_adapter(target)
    pub_state = adapter.effective_publish_state(requested_state)  # type: ignore[arg-type]
    return {
        "target_id": target.id,
        "target_type": target.target_type,
        "publish_state": pub_state,
        "enforce_draft_only": adapter.enforce_draft_only,
        "payload": adapter.build_payload(event, ov, pub_state),
    }


@router.post("/api/v1/parish/{tenant_id}/media", response_model=MediaAsset, status_code=201)
async def parish_upload_media(
    request: Request,
    file: UploadFile = File(...),
    event_id: Optional[str] = Form(None),
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    tenant: TenantConfig = ctx["tenant"]
    user = ctx["auth"].get("user") or {}
    created_by = user.get("email") or user.get("sub")
    data = await file.read()
    public_base = (
        tenant.public_url
        or os.getenv("PUBLIC_URL", "").strip()
        or str(request.base_url).rstrip("/")
    )
    try:
        return await save_uploaded_image(
            tenant_id=tenant.id,
            event_id=event_id,
            filename=file.filename or "image",
            content_type=file.content_type or "application/octet-stream",
            data=data,
            created_by=created_by,
            public_base_url=public_base,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get("/api/v1/media/{asset_id}")
async def get_media_asset_bytes(asset_id: str):
    asset = await db_manager.get_media_asset(asset_id)
    if not asset:
        raise HTTPException(status_code=404, detail="Media asset not found.")
    data = await read_media_bytes(asset)
    if data is None:
        raise HTTPException(status_code=404, detail="Media asset content unavailable.")
    return Response(content=data, media_type=asset.content_type)


@router.post("/api/v1/parish/{tenant_id}/events/{event_id}/publish")
async def parish_publish_event(
    event_id: str,
    payload: PublishRequest,
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    tenant: TenantConfig = ctx["tenant"]
    events = await _load_events_for_tenant(tenant)
    event = next((ev for ev in events if ev.id == event_id), None)
    if not event:
        raise HTTPException(status_code=404, detail=f"Event '{event_id}' not found.")

    user = ctx["auth"].get("user") or {}
    triggered_by = user.get("email") or user.get("sub")
    results: List[Dict[str, Any]] = []

    for target_id in payload.target_ids:
        target = await db_manager.get_target(tenant.id, target_id)
        if not target or not target.enabled:
            results.append({"target_id": target_id, "ok": False, "error": "Target not found or disabled."})
            continue

        ov = await db_manager.get_override(tenant.id, event_id, target_id)
        if ov and not ov.included:
            results.append({"target_id": target_id, "ok": False, "skipped": True, "error": "Event is excluded for this target."})
            continue

        requested_state = payload.mode_override or (ov.publish_state if ov else target.default_publish_state)
        adapter = create_target_adapter(target)
        pub_state = adapter.effective_publish_state(requested_state)  # type: ignore[arg-type]
        built_payload = adapter.build_payload(event, ov, pub_state)

        if payload.dry_run:
            results.append({
                "target_id": target_id,
                "ok": True,
                "dry_run": True,
                "publish_state": pub_state,
                "payload": built_payload,
            })
            continue

        prev_logs = await db_manager.list_publish_logs(tenant.id, event_id=event_id, target_id=target_id, status="success", limit=1)
        existing_ext_id = prev_logs[0].external_event_id if prev_logs else None
        action = "draft" if pub_state == "draft" else ("update" if existing_ext_id else "publish")
        now_iso = datetime.now(timezone.utc).isoformat()
        log_id = uuid.uuid4().hex[:16]

        try:
            pub_res = await adapter.publish_event(event, ov, existing_ext_id, pub_state)
            entry = PublishLogEntry(
                id=log_id,
                tenant_id=tenant.id,
                event_id=event_id,
                target_id=target_id,
                action=action,  # type: ignore[arg-type]
                status="success",
                external_event_id=pub_res.get("external_event_id"),
                external_url=pub_res.get("external_url"),
                response_status=pub_res.get("response_status"),
                payload_snapshot=built_payload,
                triggered_by=triggered_by,
                created_at=now_iso,
                completed_at=datetime.now(timezone.utc).isoformat(),
            )
            await db_manager.add_publish_log(entry)
            results.append({
                "target_id": target_id,
                "ok": True,
                "action": action,
                "publish_state": pub_state,
                "enforce_draft_only": adapter.enforce_draft_only,
                "external_event_id": entry.external_event_id,
                "external_url": entry.external_url,
                "mock_mode": bool(pub_res.get("mock_mode")),
            })
        except Exception as exc:
            entry = PublishLogEntry(
                id=log_id,
                tenant_id=tenant.id,
                event_id=event_id,
                target_id=target_id,
                action=action,  # type: ignore[arg-type]
                status="failed",
                error_message=str(exc),
                payload_snapshot=built_payload,
                triggered_by=triggered_by,
                created_at=now_iso,
                completed_at=datetime.now(timezone.utc).isoformat(),
            )
            await db_manager.add_publish_log(entry)
            results.append({
                "target_id": target_id,
                "ok": False,
                "action": action,
                "error": str(exc),
            })

    return {"event_id": event_id, "results": results}


@router.get("/api/v1/parish/{tenant_id}/publish-logs", response_model=List[PublishLogEntry])
async def parish_list_publish_logs(
    event_id: Optional[str] = Query(None),
    target_id: Optional[str] = Query(None),
    status: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=500),
    ctx: Dict[str, Any] = Depends(require_parish_read),
):
    return await db_manager.list_publish_logs(
        ctx["tenant"].id,
        event_id=event_id,
        target_id=target_id,
        status=status,
        limit=limit,
    )
