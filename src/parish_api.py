import logging
import os
import uuid
import asyncio
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, File, Form, Header, HTTPException, Query, Request, UploadFile
from fastapi.responses import Response

from .adapters import create_adapter
from .auth import authenticate_parish_staff, get_parish_oidc_config
from .database import db_manager
from .katrina_client import redact_error
from .media import read_media_bytes, save_uploaded_image
from .native_events import (
    NativeEventError,
    create_native_event,
    delete_native_event,
    record_to_detail,
    require_sieve_collection,
    update_native_event,
)
from .models import (
    EventDetail,
    EventTargetOverride,
    EventTargetOverrideRequest,
    MediaAsset,
    MenoinfoCredentialsUpdate,
    NativeEventCreateRequest,
    NativeEventPatchRequest,
    MenoinfoCredentialsView,
    LinkedEventsCredentialsUpdate,
    LinkedEventsCredentialsView,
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
    UserServiceCredential,
)
from .sources import (
    SOURCE_QUERY_PARAM,
    configured_sources,
    default_source,
    effective_sources,
    event_key,
    find_event,
    log_key_filters,
    raw_event_id,
    resolve_source,
    source_type_label,
    storage_key,
)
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


def _to_target_view(
    t: PublishTargetConfig,
    user_credential: Optional[UserServiceCredential] = None,
) -> PublishTargetView:
    """Returns a parish-safe view of a publish target (never exposes secret values)."""
    is_personal = t.target_type in ("townbase", "menoinfo", "linked-events")
    safe_config = dict(t.config or {})
    if t.target_type in ("townbase", "menoinfo"):
        safe_config.pop("email", None)
        safe_config.pop("password", None)
        safe_config.pop("_human_credential_bound", None)
    elif t.target_type == "linked-events":
        safe_config.pop("api_key", None)
        safe_config.pop("_human_credential_bound", None)
    creds = (
        {}
        if is_personal
        else {k: v for k, v in (t.credentials or {}).items() if v is not None and str(v) != ""}
    )
    return PublishTargetView(
        id=t.id,
        tenant_id=t.tenant_id,
        name=t.name,
        target_type=t.target_type,
        enabled=t.enabled,
        default_publish_state=t.default_publish_state,
        config=safe_config,
        has_credentials=bool(creds),
        credential_keys=sorted(creds.keys()),
        has_user_credentials=bool(
            user_credential
            and user_credential.password
            and (
                t.target_type == "linked-events"
                or bool(user_credential.email)
            )
        ),
        created_at=t.created_at,
        updated_at=t.updated_at,
    )


def _human_user_id(auth_result: Dict[str, Any]) -> str:
    user = auth_result.get("user") or {}
    user_id = str(user.get("sub") or "").strip()
    if (
        auth_result.get("auth_method") != "oidc"
        or user.get("is_service")
        or not user.get("is_human")
        or not user_id
    ):
        raise HTTPException(
            status_code=403,
            detail="Menoinfo publishing requires a signed-in human Tunnus user.",
        )
    return user_id


async def _target_views_with_user_credentials(
    tenant: TenantConfig, auth_result: Dict[str, Any]
) -> List[PublishTargetView]:
    user_id = (
        str((auth_result.get("user") or {}).get("sub") or "").strip()
        if auth_result.get("auth_method") == "oidc"
        else ""
    )
    views: List[PublishTargetView] = []
    for target in await db_manager.list_targets(tenant.id):
        user_credential = None
        if user_id and target.target_type in ("townbase", "menoinfo", "linked-events"):
            service = (
                "linked-events"
                if target.target_type == "linked-events"
                else "menoinfo"
            )
            user_credential = await db_manager.get_user_credential(
                tenant.id, user_id, service, "target", target.id
            )
        views.append(_to_target_view(target, user_credential))
    return views


async def _load_user_publishing_target(
    tenant: TenantConfig,
    target: PublishTargetConfig,
    auth_result: Dict[str, Any],
) -> PublishTargetConfig:
    user_id = _human_user_id(auth_result)
    service = (
        "linked-events"
        if target.target_type == "linked-events"
        else "menoinfo"
    )
    credential = await db_manager.get_user_credential(
        tenant.id, user_id, service, "target", target.id
    )
    if not credential or not credential.password:
        label = "Linked Events API key" if service == "linked-events" else "Menoinfo login"
        raise HTTPException(
            status_code=409,
            detail=f"Save your own {label} for target '{target.id}' before sending.",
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


async def _validate_personal_service_resource(
    tenant: TenantConfig, resource_type: str, resource_id: str
) -> None:
    if resource_type == "target":
        target = await db_manager.get_target(tenant.id, resource_id)
        if not target:
            raise HTTPException(status_code=404, detail=f"Target '{resource_id}' not found.")
        if target.target_type not in ("townbase", "menoinfo", "linked-events"):
            raise HTTPException(status_code=400, detail="The selected target does not use personal credentials.")
        return
    if resource_type == "source":
        source = next(
            (src for src in configured_sources(tenant) if src.id == resource_id),
            None,
        )
        if not source:
            raise HTTPException(status_code=404, detail=f"Source '{resource_id}' not found.")
        if source.type not in ("townbase", "menoinfo", "linked-events"):
            raise HTTPException(status_code=400, detail="The selected source does not use personal credentials.")
        return
    raise HTTPException(status_code=400, detail="resource_type must be 'target' or 'source'.")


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


async def _load_events_for_tenant(tenant: TenantConfig, src: SourceConfig) -> List[EventDetail]:
    """Events of ONE collection. Collections are never merged: each has its own cache key and its own ids.
    Served from the cache; fetched from the upstream when the cache is empty."""
    skey = storage_key(tenant, src)
    events = await db_manager.get_all_events(tenant_id=skey)
    if not events:
        try:
            adapter = create_adapter(_source_as_tenant(tenant, src), skey)
            events, raw_items = await adapter.fetch_events()
            await db_manager.save_events(events, raw_items, tenant_id=skey)
        except Exception as exc:
            logger.warning("Failed loading source=%s for tenant=%s: %s", src.id, tenant.id, exc)
            events = []
    return sorted(events, key=lambda x: x.start_time)


async def _collection_views(tenant: TenantConfig) -> List[Dict[str, Any]]:
    """The tenant's event collections as the parish UI shows them: label, default, enabled and live."""
    default = default_source(tenant)
    views: List[Dict[str, Any]] = []
    for src in configured_sources(tenant):
        info = await db_manager.get_sync_status(tenant_id=storage_key(tenant, src))
        failing = info.get("status") in ("error", "degraded")
        try:
            configured = bool(create_adapter(_source_as_tenant(tenant, src)).is_configured)
        except ValueError:
            configured = False
        views.append({
            "id": src.id,
            "type": src.type,
            "label": source_type_label(src.type),
            "default": default is not None and default.id == src.id,
            "enabled": bool(src.enabled),
            "live": bool(src.enabled and configured and not failing),
        })
    return views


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
        "targets": [
            view.model_dump()
            for view in await _target_views_with_user_credentials(tenant, ctx["auth"])
        ],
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
    has_personal_source = tenant.source_type in ("menoinfo", "townbase", "linked-events") or any(
        source.type in ("menoinfo", "townbase", "linked-events") for source in configured_sources(tenant)
    )
    if has_personal_source and (payload.email or payload.password or payload.api_key):
        raise HTTPException(
            status_code=400,
            detail=(
                "Publishing service credentials are personal and cannot be stored as "
                "shared parish source credentials."
            ),
        )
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
async def parish_sync_events(
    source: Optional[str] = Query(
        None,
        alias=SOURCE_QUERY_PARAM,
        description="Sync only this collection (source id). Omitted = every enabled collection.",
    ),
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    tenant: TenantConfig = ctx["tenant"]
    targets = [resolve_source(tenant, source)] if (source or "").strip() else effective_sources(tenant)
    total = 0
    outcomes: List[Dict[str, Any]] = []
    for src in targets:
        key = storage_key(tenant, src)
        try:
            adapter = create_adapter(_source_as_tenant(tenant, src), key)
            normalized, raw_items = await adapter.fetch_events()
            await db_manager.save_events(normalized, raw_items, tenant_id=key)
            total += len(normalized)
            outcomes.append({"id": src.id, "type": src.type, "ok": True, "events_count": len(normalized), "error": None})
        except Exception as exc:
            message = redact_error(str(exc)) or exc.__class__.__name__
            logger.warning("Parish sync failed for collection '%s' (tenant=%s): %s", src.id, tenant.id, message)
            await db_manager.save_sync_error(tenant_id=key, error_message=message)
            outcomes.append({"id": src.id, "type": src.type, "ok": False, "events_count": 0, "error": message})

    failed = [o for o in outcomes if not o["ok"]]
    if targets and len(failed) == len(targets):
        detail = "; ".join(f"{o['id']}: {o['error']}" for o in failed)
        raise HTTPException(status_code=502, detail=f"Sync failed: {detail}")

    return SyncResult(
        status="partial" if failed else "success",
        events_count=total,
        synced_at=datetime.now(timezone.utc).isoformat(),
        backend="postgresql" if db_manager.is_connected else "in-memory",
        tenant_id=tenant.id,
        sources=outcomes,
    )


@router.get("/api/v1/parish/{tenant_id}/events")
async def parish_list_events(
    q: Optional[str] = Query(None),
    category: Optional[str] = Query(None),
    venue: Optional[str] = Query(None),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    target_status: Optional[str] = Query(None, description="all|unpublished|draft|published|failed"),
    source: Optional[str] = Query(None, alias=SOURCE_QUERY_PARAM, description="Event collection (source id). Omitted = default collection."),
    page: int = Query(1, ge=1),
    limit: int = Query(25, ge=1, le=200),
    ctx: Dict[str, Any] = Depends(require_parish_read),
):
    tenant: TenantConfig = ctx["tenant"]
    src = resolve_source(tenant, source)
    events = await _load_events_for_tenant(tenant, src)
    targets = await db_manager.list_targets(tenant.id)
    overrides = await db_manager.list_overrides_for_tenant(tenant.id)
    log_prefix, log_excludes = log_key_filters(tenant, src)
    logs = await db_manager.list_publish_logs(
        tenant.id, limit=500, event_key_prefix=log_prefix, exclude_event_key_prefixes=log_excludes
    )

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

        ekey = event_key(tenant, src, ev.id)
        target_states: Dict[str, Dict[str, Any]] = {}
        for tgt in targets:
            ov = ov_map.get((ekey, tgt.id))
            lg = latest_log_map.get((ekey, tgt.id))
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
            "event": {**ev.model_dump(), "source": src.id},
            "targets": target_states,
        })

    total = len(filtered)
    offset = (page - 1) * limit
    items = filtered[offset:offset + limit]
    return {
        "total": total,
        "cached_count": len(events),
        "page": page,
        "limit": limit,
        "has_next": (offset + limit) < total,
        "source": src.id,
        "sources": await _collection_views(tenant),
        "items": items,
    }


@router.get("/api/v1/parish/{tenant_id}/events/{event_id}")
async def parish_get_event_detail(
    event_id: str,
    source: Optional[str] = Query(None, alias=SOURCE_QUERY_PARAM, description="Event collection (source id). Omitted = default collection."),
    ctx: Dict[str, Any] = Depends(require_parish_read),
):
    tenant: TenantConfig = ctx["tenant"]
    src = resolve_source(tenant, source)
    events = await _load_events_for_tenant(tenant, src)
    found = find_event(events, event_id)
    if not found:
        raise HTTPException(status_code=404, detail=f"Event '{event_id}' not found.")
    key = event_key(tenant, src, event_id)
    overrides = await db_manager.list_overrides_for_event(tenant.id, key)
    logs = await db_manager.list_publish_logs(tenant.id, event_id=key, limit=50)
    return {
        "event": {**found.model_dump(), "source": src.id},
        "source": src.id,
        "overrides": {ov.target_id: ov.model_copy(update={"event_id": event_id}).model_dump() for ov in overrides},
        "logs": [lg.model_copy(update={"event_id": event_id}).model_dump() for lg in logs],
    }


def _native_collection(tenant: TenantConfig, source: Optional[str]) -> tuple:
    """The collection a native-event write targets: must exist, be enabled, and be of type 'sieve'."""
    src = resolve_source(tenant, source)
    try:
        require_sieve_collection(src.type)
    except NativeEventError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail)
    return src, storage_key(tenant, src)


def _native_http_error(exc: NativeEventError) -> HTTPException:
    return HTTPException(status_code=exc.status_code, detail=exc.detail)


def _native_actor(ctx: Dict[str, Any]) -> str:
    user = (ctx.get("auth") or {}).get("user") or {}
    return str(user.get("email") or user.get("sub") or "parish-staff")


def _native_event_response(tenant: TenantConfig, src: SourceConfig, record) -> Dict[str, Any]:
    detail = record_to_detail(record, tenant.name)
    return {"event": {**detail.model_dump(), "source": src.id}, "source": src.id}


@router.post("/api/v1/parish/{tenant_id}/events", status_code=201)
async def parish_create_native_event(
    payload: NativeEventCreateRequest,
    source: Optional[str] = Query(None, alias=SOURCE_QUERY_PARAM, description="Sieve (own events) collection. Omitted = default collection."),
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    """Creates an event in a Sieve-native collection. Imported collections (Katrina, Kirkon tapahtumat) reject it."""
    tenant: TenantConfig = ctx["tenant"]
    src, key = _native_collection(tenant, source)
    try:
        record = await create_native_event(key, payload.model_dump(exclude_unset=True), _native_actor(ctx))
    except NativeEventError as exc:
        raise _native_http_error(exc)
    return _native_event_response(tenant, src, record)


@router.put("/api/v1/parish/{tenant_id}/events/{event_id}")
async def parish_update_native_event(
    event_id: str,
    payload: NativeEventPatchRequest,
    source: Optional[str] = Query(None, alias=SOURCE_QUERY_PARAM, description="Sieve (own events) collection. Omitted = default collection."),
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    """Partial update of a Sieve-native event. Omitted fields are kept; null clears an optional field."""
    tenant: TenantConfig = ctx["tenant"]
    src, key = _native_collection(tenant, source)
    try:
        record = await update_native_event(key, event_id, payload.model_dump(exclude_unset=True), _native_actor(ctx))
    except NativeEventError as exc:
        raise _native_http_error(exc)
    return _native_event_response(tenant, src, record)


@router.delete("/api/v1/parish/{tenant_id}/events/{event_id}")
async def parish_delete_native_event(
    event_id: str,
    source: Optional[str] = Query(None, alias=SOURCE_QUERY_PARAM, description="Sieve (own events) collection. Omitted = default collection."),
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    """Soft-deletes a Sieve-native event; it disappears from the collection and its publish history is kept."""
    tenant: TenantConfig = ctx["tenant"]
    src, key = _native_collection(tenant, source)
    try:
        await delete_native_event(key, event_id)
    except NativeEventError as exc:
        raise _native_http_error(exc)
    return {"deleted": True, "event_id": event_id, "source": src.id}


@router.get("/api/v1/parish/{tenant_id}/targets", response_model=List[PublishTargetView])
async def parish_list_targets(ctx: Dict[str, Any] = Depends(require_parish_read)):
    return await _target_views_with_user_credentials(ctx["tenant"], ctx["auth"])


@router.post("/api/v1/parish/{tenant_id}/targets", response_model=PublishTargetView, status_code=201)
async def parish_create_target(
    payload: PublishTargetCreateRequest,
    ctx: Dict[str, Any] = Depends(require_parish_config),
):
    tenant: TenantConfig = ctx["tenant"]
    existing = await db_manager.get_target(tenant.id, payload.id)
    if existing:
        raise HTTPException(status_code=409, detail=f"Target '{payload.id}' already exists.")
    if payload.target_type in ("townbase", "menoinfo", "linked-events") and payload.credentials:
        raise HTTPException(
            status_code=400,
            detail="Publishing credentials are personal; save them through the signed-in user's credential endpoint.",
        )
    target_config = dict(payload.config or {})
    if (
        payload.target_type in ("townbase", "menoinfo") and
        (target_config.get("email") or target_config.get("password"))
    ) or (
        payload.target_type == "linked-events" and target_config.get("api_key")
    ):
        raise HTTPException(
            status_code=400,
            detail="Publishing credentials cannot be stored in shared target configuration.",
        )
    target = PublishTargetConfig(
        id=payload.id,
        tenant_id=tenant.id,
        name=payload.name.strip(),
        target_type=payload.target_type,
        enabled=payload.enabled,
        default_publish_state=payload.default_publish_state,
        config=target_config,
        credentials=(
            {}
            if payload.target_type in ("townbase", "menoinfo", "linked-events")
            else {k: v for k, v in (payload.credentials or {}).items() if v is not None and str(v) != ""}
        ),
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
        config_update = dict(payload.config)
        resulting_type = payload.target_type or existing.target_type
        if (
            resulting_type in ("townbase", "menoinfo") and
            (config_update.get("email") or config_update.get("password"))
        ) or (
            resulting_type == "linked-events" and config_update.get("api_key")
        ):
            raise HTTPException(
                status_code=400,
                detail="Publishing credentials cannot be stored in shared target configuration.",
            )
        updates["config"] = config_update
    if payload.credentials is not None:
        resulting_type = payload.target_type or existing.target_type
        if resulting_type in ("townbase", "menoinfo", "linked-events"):
            updates["credentials"] = {}
        else:
            merged_creds = dict(existing.credentials or {})
            for k, v in payload.credentials.items():
                if v is not None and str(v) != "":
                    merged_creds[k] = v
            updates["credentials"] = merged_creds
        if resulting_type in ("townbase", "menoinfo", "linked-events") and any(payload.credentials.values()):
            raise HTTPException(
                status_code=400,
                detail="Publishing credentials are personal; save them for your signed-in user instead.",
            )
    elif (payload.target_type or existing.target_type) in ("townbase", "menoinfo", "linked-events"):
        updates["credentials"] = {}
    if (payload.target_type or existing.target_type) in ("townbase", "menoinfo", "linked-events"):
        clean_config = dict(updates.get("config", existing.config) or {})
        for key in ("email", "password", "api_key", "_human_credential_bound"):
            clean_config.pop(key, None)
        updates["config"] = clean_config

    saved = await db_manager.upsert_target(existing.model_copy(update=updates))
    return _to_target_view(saved)


@router.delete("/api/v1/parish/{tenant_id}/targets/{target_id}")
async def parish_delete_target(
    target_id: str,
    ctx: Dict[str, Any] = Depends(require_parish_config),
):
    existing = await db_manager.get_target(ctx["tenant"].id, target_id)
    deleted = await db_manager.delete_target(ctx["tenant"].id, target_id)
    if not deleted:
        raise HTTPException(status_code=404, detail=f"Target '{target_id}' not found.")
    if existing and existing.target_type in ("townbase", "menoinfo", "linked-events"):
        service = "linked-events" if existing.target_type == "linked-events" else "menoinfo"
        await db_manager.delete_user_credentials_for_resource(
            ctx["tenant"].id, service, "target", target_id
        )
    return {"ok": True, "deleted": target_id}


@router.get(
    "/api/v1/parish/{tenant_id}/menoinfo-credentials/{resource_type}/{resource_id}",
    response_model=MenoinfoCredentialsView,
)
async def parish_get_menoinfo_credentials(
    resource_type: str,
    resource_id: str,
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    tenant: TenantConfig = ctx["tenant"]
    await _validate_personal_service_resource(tenant, resource_type, resource_id)
    user_id = _human_user_id(ctx["auth"])
    credential = await db_manager.get_user_credential(
        tenant.id, user_id, "menoinfo", resource_type, resource_id
    )
    return MenoinfoCredentialsView(
        target_type=resource_type,  # type: ignore[arg-type]
        resource_id=resource_id,
        has_credentials=bool(credential and credential.email and credential.password),
    )


@router.put(
    "/api/v1/parish/{tenant_id}/menoinfo-credentials/{resource_type}/{resource_id}",
    response_model=MenoinfoCredentialsView,
)
async def parish_save_menoinfo_credentials(
    resource_type: str,
    resource_id: str,
    payload: MenoinfoCredentialsUpdate,
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    tenant: TenantConfig = ctx["tenant"]
    await _validate_personal_service_resource(tenant, resource_type, resource_id)
    user_id = _human_user_id(ctx["auth"])
    existing = await db_manager.get_user_credential(
        tenant.id, user_id, "menoinfo", resource_type, resource_id
    )
    email = (payload.email if payload.email is not None else (existing.email if existing else "")).strip()
    password = payload.password if payload.password is not None and payload.password else (
        existing.password if existing else ""
    )
    if not email or not password:
        raise HTTPException(
            status_code=422,
            detail="Both Menoinfo email and password are required.",
        )
    await db_manager.upsert_user_credential(
        UserServiceCredential(
            tenant_id=tenant.id,
            user_id=user_id,
            service="menoinfo",
            resource_type=resource_type,  # type: ignore[arg-type]
            resource_id=resource_id,
            email=email,
            password=password,
        )
    )
    return MenoinfoCredentialsView(
        target_type=resource_type,  # type: ignore[arg-type]
        resource_id=resource_id,
        has_credentials=True,
    )


@router.delete(
    "/api/v1/parish/{tenant_id}/menoinfo-credentials/{resource_type}/{resource_id}"
)
async def parish_delete_menoinfo_credentials(
    resource_type: str,
    resource_id: str,
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    tenant: TenantConfig = ctx["tenant"]
    await _validate_personal_service_resource(tenant, resource_type, resource_id)
    user_id = _human_user_id(ctx["auth"])
    await db_manager.delete_user_credential(
        tenant.id, user_id, "menoinfo", resource_type, resource_id
    )
    return {"ok": True, "resource_type": resource_type, "resource_id": resource_id}


@router.get(
    "/api/v1/parish/{tenant_id}/linked-events-credentials/{resource_type}/{resource_id}",
    response_model=LinkedEventsCredentialsView,
)
async def parish_get_linked_events_credentials(
    resource_type: str,
    resource_id: str,
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    tenant: TenantConfig = ctx["tenant"]
    await _validate_personal_service_resource(tenant, resource_type, resource_id)
    user_id = _human_user_id(ctx["auth"])
    credential = await db_manager.get_user_credential(
        tenant.id, user_id, "linked-events", resource_type, resource_id
    )
    return LinkedEventsCredentialsView(
        target_type=resource_type,  # type: ignore[arg-type]
        resource_id=resource_id,
        has_credentials=bool(credential and credential.password),
    )


@router.put(
    "/api/v1/parish/{tenant_id}/linked-events-credentials/{resource_type}/{resource_id}",
    response_model=LinkedEventsCredentialsView,
)
async def parish_save_linked_events_credentials(
    resource_type: str,
    resource_id: str,
    payload: LinkedEventsCredentialsUpdate,
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    tenant: TenantConfig = ctx["tenant"]
    await _validate_personal_service_resource(tenant, resource_type, resource_id)
    user_id = _human_user_id(ctx["auth"])
    api_key = (payload.api_key or "").strip()
    if not api_key:
        existing = await db_manager.get_user_credential(
            tenant.id, user_id, "linked-events", resource_type, resource_id
        )
        api_key = existing.password if existing else ""
    if not api_key:
        raise HTTPException(status_code=422, detail="Linked Events API key is required.")
    await db_manager.upsert_user_credential(
        UserServiceCredential(
            tenant_id=tenant.id,
            user_id=user_id,
            service="linked-events",
            resource_type=resource_type,  # type: ignore[arg-type]
            resource_id=resource_id,
            email="",
            password=api_key,
        )
    )
    return LinkedEventsCredentialsView(
        target_type=resource_type,  # type: ignore[arg-type]
        resource_id=resource_id,
        has_credentials=True,
    )


@router.delete(
    "/api/v1/parish/{tenant_id}/linked-events-credentials/{resource_type}/{resource_id}"
)
async def parish_delete_linked_events_credentials(
    resource_type: str,
    resource_id: str,
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    tenant: TenantConfig = ctx["tenant"]
    await _validate_personal_service_resource(tenant, resource_type, resource_id)
    user_id = _human_user_id(ctx["auth"])
    await db_manager.delete_user_credential(
        tenant.id, user_id, "linked-events", resource_type, resource_id
    )
    return {"ok": True, "resource_type": resource_type, "resource_id": resource_id}


@router.post("/api/v1/parish/{tenant_id}/targets/{target_id}/test")
async def parish_test_target(
    target_id: str,
    ctx: Dict[str, Any] = Depends(require_parish_config),
):
    target = await db_manager.get_target(ctx["tenant"].id, target_id)
    if not target:
        raise HTTPException(status_code=404, detail=f"Target '{target_id}' not found.")
    if target.target_type in ("townbase", "menoinfo", "linked-events"):
        target = await _load_user_publishing_target(
            ctx["tenant"], target, ctx["auth"]
        )
    adapter = create_target_adapter(target)
    return await adapter.test_connection()


@router.put("/api/v1/parish/{tenant_id}/events/{event_id}/overrides/{target_id}", response_model=EventTargetOverride)
async def parish_save_override(
    event_id: str,
    target_id: str,
    payload: EventTargetOverrideRequest,
    source: Optional[str] = Query(None, alias=SOURCE_QUERY_PARAM, description="Event collection (source id). Omitted = default collection."),
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    tenant: TenantConfig = ctx["tenant"]
    src = resolve_source(tenant, source)
    target = await db_manager.get_target(tenant.id, target_id)
    if not target:
        raise HTTPException(status_code=404, detail=f"Target '{target_id}' not found.")

    user = ctx["auth"].get("user") or {}
    updated_by = user.get("email") or user.get("sub")
    ov = EventTargetOverride(
        tenant_id=tenant.id,
        event_id=event_key(tenant, src, event_id),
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
    saved = await db_manager.upsert_override(ov)
    return saved.model_copy(update={"event_id": event_id})


@router.delete("/api/v1/parish/{tenant_id}/events/{event_id}/overrides/{target_id}")
async def parish_delete_override(
    event_id: str,
    target_id: str,
    source: Optional[str] = Query(None, alias=SOURCE_QUERY_PARAM, description="Event collection (source id). Omitted = default collection."),
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    tenant: TenantConfig = ctx["tenant"]
    src = resolve_source(tenant, source)
    deleted = await db_manager.delete_override(tenant.id, event_key(tenant, src, event_id), target_id)
    return {"ok": True, "deleted": deleted}


@router.post("/api/v1/parish/{tenant_id}/events/{event_id}/preview/{target_id}")
async def parish_preview_payload(
    event_id: str,
    target_id: str,
    mode: Optional[str] = Query(None, description="Optional 'draft' or 'published' override"),
    source: Optional[str] = Query(None, alias=SOURCE_QUERY_PARAM, description="Event collection (source id). Omitted = default collection."),
    ctx: Dict[str, Any] = Depends(require_parish_read),
):
    tenant: TenantConfig = ctx["tenant"]
    src = resolve_source(tenant, source)
    target = await db_manager.get_target(tenant.id, target_id)
    if not target:
        raise HTTPException(status_code=404, detail=f"Target '{target_id}' not found.")
    events = await _load_events_for_tenant(tenant, src)
    event = find_event(events, event_id)
    if not event:
        raise HTTPException(status_code=404, detail=f"Event '{event_id}' not found.")

    ov = await db_manager.get_override(tenant.id, event_key(tenant, src, event_id), target_id)
    requested_state = mode if mode in ("draft", "published") else (ov.publish_state if ov else target.default_publish_state)
    adapter = create_target_adapter(target)
    pub_state = adapter.effective_publish_state(requested_state)  # type: ignore[arg-type]
    return {
        "target_id": target.id,
        "target_type": target.target_type,
        "publish_state": pub_state,
        "source": src.id,
        "enforce_draft_only": adapter.enforce_draft_only,
        "payload": adapter.build_payload(event, ov, pub_state),
    }


@router.post("/api/v1/parish/{tenant_id}/media", response_model=MediaAsset, status_code=201)
async def parish_upload_media(
    request: Request,
    file: UploadFile = File(...),
    event_id: Optional[str] = Form(None),
    source: Optional[str] = Form(None, alias=SOURCE_QUERY_PARAM, description="Collection of event_id (source id). Omitted = default collection."),
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    tenant: TenantConfig = ctx["tenant"]
    stored_event_key: Optional[str] = None
    if event_id:
        src = resolve_source(tenant, source)
        stored_event_key = event_key(tenant, src, event_id)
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
            event_id=stored_event_key,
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
    source: Optional[str] = Query(None, alias=SOURCE_QUERY_PARAM, description="Event collection (source id). Omitted = default collection."),
    ctx: Dict[str, Any] = Depends(require_parish_write),
):
    tenant: TenantConfig = ctx["tenant"]
    src = resolve_source(tenant, source)
    events = await _load_events_for_tenant(tenant, src)
    event = find_event(events, event_id)
    if not event:
        raise HTTPException(status_code=404, detail=f"Event '{event_id}' not found.")
    # Overrides, publish state and logs are keyed per collection; the payload always uses the raw event.
    key = event_key(tenant, src, event_id)

    user = ctx["auth"].get("user") or {}
    triggered_by = user.get("email") or user.get("sub")
    results: List[Dict[str, Any]] = []

    for target_id in payload.target_ids:
        target = await db_manager.get_target(tenant.id, target_id)
        if not target or not target.enabled:
            results.append({"target_id": target_id, "ok": False, "error": "Target not found or disabled."})
            continue

        ov = await db_manager.get_override(tenant.id, key, target_id)
        if ov and not ov.included:
            results.append({"target_id": target_id, "ok": False, "skipped": True, "error": "Event is excluded for this target."})
            continue

        requested_state = payload.mode_override or (ov.publish_state if ov else target.default_publish_state)
        is_menoinfo = target.target_type in ("townbase", "menoinfo")
        is_linked = target.target_type == "linked-events"
        if (is_menoinfo or is_linked) and not payload.dry_run:
            try:
                target = await _load_user_publishing_target(tenant, target, ctx["auth"])
            except HTTPException as exc:
                results.append(
                    {
                        "target_id": target_id,
                        "ok": False,
                        "error": str(exc.detail),
                    }
                )
                continue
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

        prev_logs = await db_manager.list_publish_logs(tenant.id, event_id=key, target_id=target_id, status="success", limit=1)
        existing_ext_id = prev_logs[0].external_event_id if prev_logs else None
        action = "draft" if pub_state == "draft" else ("update" if existing_ext_id else "publish")
        now_iso = datetime.now(timezone.utc).isoformat()
        log_id = uuid.uuid4().hex[:16]
        await db_manager.add_publish_log(
            PublishLogEntry(
                id=log_id,
                tenant_id=tenant.id,
                event_id=key,
                target_id=target_id,
                action=action,  # type: ignore[arg-type]
                status="pending",
                payload_snapshot=built_payload,
                triggered_by=triggered_by,
                created_at=now_iso,
            ),
            require_durable=True,
        )

        try:
            pub_res = await adapter.publish_event(event, ov, existing_ext_id, pub_state)
            entry = PublishLogEntry(
                id=log_id,
                tenant_id=tenant.id,
                event_id=key,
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
        except asyncio.CancelledError:
            await asyncio.shield(
                db_manager.add_publish_log(
                    PublishLogEntry(
                        id=log_id,
                        tenant_id=tenant.id,
                        event_id=key,
                        target_id=target_id,
                        action=action,  # type: ignore[arg-type]
                        status="failed",
                        error_message="Publish cancelled.",
                        payload_snapshot=built_payload,
                        triggered_by=triggered_by,
                        created_at=now_iso,
                        completed_at=datetime.now(timezone.utc).isoformat(),
                    )
                )
            )
            raise
        except Exception as exc:
            entry = PublishLogEntry(
                id=log_id,
                tenant_id=tenant.id,
                event_id=key,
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

    return {"event_id": event_id, "source": src.id, "results": results}


@router.get("/api/v1/parish/{tenant_id}/publish-logs", response_model=List[PublishLogEntry])
async def parish_list_publish_logs(
    event_id: Optional[str] = Query(None),
    target_id: Optional[str] = Query(None),
    status: Optional[str] = Query(None),
    source: Optional[str] = Query(None, alias=SOURCE_QUERY_PARAM, description="Event collection (source id). Omitted = default collection."),
    limit: int = Query(100, ge=1, le=500),
    ctx: Dict[str, Any] = Depends(require_parish_read),
):
    tenant: TenantConfig = ctx["tenant"]
    src = resolve_source(tenant, source)
    if event_id:
        logs = await db_manager.list_publish_logs(
            tenant.id,
            event_id=event_key(tenant, src, event_id),
            target_id=target_id,
            status=status,
            limit=limit,
        )
    else:
        log_prefix, log_excludes = log_key_filters(tenant, src)
        logs = await db_manager.list_publish_logs(
            tenant.id,
            target_id=target_id,
            status=status,
            limit=limit,
            event_key_prefix=log_prefix,
            exclude_event_key_prefixes=log_excludes,
        )
    return [lg.model_copy(update={"event_id": raw_event_id(tenant, src, lg.event_id)}) for lg in logs]
