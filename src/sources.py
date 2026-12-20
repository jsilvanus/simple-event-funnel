"""Event sources (collections) of a tenant (parish).

A tenant can receive events from several sources at once (Katrina, Kirkon tapahtumat), each with its own
credentials. Every source is its own collection: collections are never merged and their event ids are the
source's raw ids. Tenants that predate `TenantConfig.sources` have no explicit sources; their flat fields
describe one legacy source, which keeps today's behaviour, storage keys and output.

Registering a new source type: add its adapter to `ADAPTER_REGISTRY` (adapters.py) and its label and
typical horizon to `SOURCE_TYPE_META` below. Nothing else needs to change.

Mostly pure functions. `resolve_source` raises HTTPException(404) for unknown or disabled collections.
"""

from typing import Iterable, List, Optional, Tuple

from fastapi import HTTPException

from .adapters import ADAPTER_REGISTRY
from .models import EventDetail, EventSource, SourceConfig, TenantConfig, UPSTREAM_LABELS

# Query parameter that selects a collection on every event-reading endpoint and MCP tool. Change it here.
SOURCE_QUERY_PARAM = "source"

# Per registered source type: display label and the typical number of days ahead its events cover.
# typical_days None = longer and varies. A SourceConfig.horizon_days value overrides typical_days.
SOURCE_TYPE_META = {
    "katrina": {"label": "Katrina", "typical_days": None},
    "kirkon-tapahtumat": {"label": "Kirkon tapahtumat", "typical_days": 7},
    "linked-events": {"label": "Linked Events", "typical_days": None},
    "sieve": {"label": "Sieve (own events)", "typical_days": None},
}

# Id given to the legacy source synthesized from the flat TenantConfig fields.
LEGACY_SOURCE_IDS = {
    "katrina": "katrina",
    "kirkon-tapahtumat": "kt",
    "linked-events": "le",
    "menoinfo": "menoinfo",
    "townbase": "menoinfo",
}


def legacy_source(tenant: TenantConfig) -> SourceConfig:
    """The single source described by the flat TenantConfig fields (source_type, base_url, tunnus, ...)."""
    return SourceConfig(
        id=LEGACY_SOURCE_IDS.get(tenant.source_type, "katrina"),
        type=tenant.source_type,
        enabled=True,
        base_url=tenant.base_url,
        srktunnus=tenant.srktunnus,
        srknimi=tenant.srknimi,
        tunnus=tenant.tunnus or "",
        paaryhma=tenant.paaryhma,
        events_endpoint=tenant.events_endpoint,
        groups_endpoint=tenant.groups_endpoint,
        mock_mode=tenant.mock_mode,
        source_config=dict(tenant.source_config or {}),
    )


def configured_sources(tenant: TenantConfig) -> List[SourceConfig]:
    """All collections of the tenant, enabled or not. Explicit sources win over the legacy source."""
    return list(tenant.sources) if tenant.sources else [legacy_source(tenant)]


def effective_sources(tenant: TenantConfig) -> List[SourceConfig]:
    """The enabled collections the tenant fetches from, in configured order."""
    return [s for s in configured_sources(tenant) if s.enabled]


def default_source(tenant: TenantConfig) -> Optional[SourceConfig]:
    """The default collection: the tenant's first enabled source (None when every source is disabled)."""
    enabled = effective_sources(tenant)
    return enabled[0] if enabled else None


def primary_source(tenant: TenantConfig) -> SourceConfig:
    """The source used where one upstream is shown for the tenant as a whole (service health): the first
    enabled Katrina source, else the first enabled source, else the legacy source."""
    sources = effective_sources(tenant)
    for s in sources:
        if s.type == "katrina":
            return s
    return sources[0] if sources else legacy_source(tenant)


def storage_key(tenant: TenantConfig, source: SourceConfig) -> str:
    """Key of one collection in the caches and the database: the tenant id for legacy tenants (unchanged data),
    otherwise '<tenant id>/<source id>'."""
    if not tenant.sources:
        return tenant.id
    return f"{tenant.id}/{source.id}"


def is_registered_type(source_type: str) -> bool:
    return source_type in ADAPTER_REGISTRY


def source_type_label(source_type: str) -> str:
    meta = SOURCE_TYPE_META.get(source_type)
    return meta["label"] if meta else UPSTREAM_LABELS.get(source_type, source_type)


def source_typical_days(source: SourceConfig) -> Optional[int]:
    """Horizon hint: the source's horizon_days override, else the type's typical_days (None when it varies)."""
    if source.horizon_days is not None:
        return source.horizon_days
    meta = SOURCE_TYPE_META.get(source.type)
    return meta["typical_days"] if meta else None


def resolve_source(tenant: TenantConfig, source_param: Optional[str]) -> SourceConfig:
    """The collection a request asks for. Omitted (None or empty) = the default collection.
    Unknown or disabled source ids give 404."""
    requested = (source_param or "").strip()
    if not requested:
        default = default_source(tenant)
        if default is None:
            raise HTTPException(status_code=404, detail=f"Tenant '{tenant.id}' has no enabled event source.")
        return default
    for src in configured_sources(tenant):
        if src.id == requested:
            if not src.enabled:
                raise HTTPException(status_code=404, detail=f"Event source '{requested}' is disabled.")
            return src
    raise HTTPException(status_code=404, detail=f"Event source '{requested}' not found.")


def source_view(tenant: TenantConfig, source: SourceConfig) -> TenantConfig:
    """A TenantConfig whose flat source fields are taken from `source`, so existing adapters can be
    built from it unchanged. The tenant id and name stay the tenant's."""
    return tenant.model_copy(update={
        "source_type": source.type,
        "base_url": source.base_url,
        "srktunnus": source.srktunnus,
        "srknimi": source.srknimi,
        "tunnus": source.tunnus,
        "paaryhma": source.paaryhma,
        "events_endpoint": source.events_endpoint,
        "groups_endpoint": source.groups_endpoint,
        "mock_mode": source.mock_mode,
        "source_config": dict(source.source_config or {}),
    })


def event_source_for(tenant: TenantConfig, source: Optional[SourceConfig] = None) -> EventSource:
    """Source label parts for events served from `source` (default: the primary source), e.g. Katrina + Riihimäki."""
    src = source or primary_source(tenant)
    return EventSource(
        id=tenant.id,
        upstream=src.type,
        upstream_label=source_type_label(src.type),
        tenant=tenant.id,
        tenant_label=tenant.name,
    )


def find_event(events: Iterable[EventDetail], event_id: str) -> Optional[EventDetail]:
    """The event with exactly this id (ids are the collection's raw ids)."""
    if not event_id:
        return None
    for ev in events:
        if ev.id == event_id:
            return ev
    return None


# Separator between a non-default collection's id and its raw event id in storage keys.
EVENT_KEY_SEPARATOR = "|"


def is_default_source(tenant: TenantConfig, source: SourceConfig) -> bool:
    default = default_source(tenant)
    return default is not None and default.id == source.id


def event_key(tenant: TenantConfig, source: SourceConfig, raw_id: str) -> str:
    """Storage key of an event id inside one collection, used for overrides, publish state and publish logs.

    The default collection keeps the raw id (existing data is unchanged). Every other collection gets
    '<source id>|<raw id>', so the same raw id in two collections never shares an override or a log."""
    if is_default_source(tenant, source):
        return raw_id
    return f"{source.id}{EVENT_KEY_SEPARATOR}{raw_id}"


def raw_event_id(tenant: TenantConfig, source: SourceConfig, key: str) -> str:
    """The collection's own event id for a storage key (inverse of event_key)."""
    if is_default_source(tenant, source):
        return key
    prefix = f"{source.id}{EVENT_KEY_SEPARATOR}"
    return key[len(prefix):] if key.startswith(prefix) else key


def log_key_filters(tenant: TenantConfig, source: SourceConfig) -> Tuple[Optional[str], List[str]]:
    """SQL-side form of key_belongs_to_source: (prefix to keep, prefixes to drop) for list_publish_logs.
    Applied before the row cap, so one collection's logs are never cut off by another collection's."""
    if not is_default_source(tenant, source):
        return f"{source.id}{EVENT_KEY_SEPARATOR}", []
    others = [f"{s.id}{EVENT_KEY_SEPARATOR}" for s in configured_sources(tenant) if s.id != source.id]
    return None, others


def key_belongs_to_source(tenant: TenantConfig, source: SourceConfig, key: str) -> bool:
    """Whether a stored event key (e.g. of a publish log) belongs to the collection.
    The default collection owns every key without another configured collection's prefix."""
    if not is_default_source(tenant, source):
        return key.startswith(f"{source.id}{EVENT_KEY_SEPARATOR}")
    return not any(
        s.id != source.id and key.startswith(f"{s.id}{EVENT_KEY_SEPARATOR}")
        for s in configured_sources(tenant)
    )
