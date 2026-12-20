from __future__ import annotations
from datetime import datetime
from typing import Any, Dict, List, Literal, Optional, Union
from pydantic import BaseModel, Field


# --- Raw Katrina Models ---

class KatrinaRoom(BaseModel):
    tilanId: Optional[str] = None
    nimi: Optional[str] = None
    oikeaNimi: Optional[str] = None
    alkuKlo: Optional[str] = None
    loppuKlo: Optional[str] = None
    lahiosoite: Optional[str] = None
    postinumero: Optional[str] = None
    toimipaikka: Optional[str] = None
    puhelin: Optional[str] = None
    tilaValittu: Optional[str] = "0"


class KatrinaRawEvent(BaseModel):
    id: str
    ryhmaid: Optional[str] = None
    otsikko: str = ""
    kuvaus: Optional[str] = ""
    linkki: Optional[str] = None
    linkinNimi: Optional[str] = None
    alue: Optional[str] = "Yleinen"
    alueet: Optional[Union[List[str], str]] = None
    alkuPvm: str
    alkuVp: Optional[str] = ""
    alkuKlo: Optional[str] = "00:00"
    loppuPvm: Optional[str] = None
    loppuVp: Optional[str] = None
    loppuKlo: Optional[str] = None
    tilat: Optional[List[KatrinaRoom]] = []
    tila2: Optional[str] = None
    valittuTilaId: Optional[str] = None
    nakyvyysAlkaaPvm: Optional[str] = None
    nakyvyysLoppuuPvm: Optional[str] = None
    paaryhmanId: Optional[str] = None
    paaryhmanNimi: Optional[str] = None
    kieli: Optional[str] = "fi"
    varausId: Optional[str] = None
    luotu: Optional[str] = None
    muutettu: Optional[str] = None


# --- Normalized Consumer Models ---

class SlideSnippets(BaseModel):
    headline: str
    time_and_venue: str
    short_body: str
    contact_line: Optional[str] = None
    full_slide_block: str


class RoomReservation(BaseModel):
    room_id: str
    name: str
    public_name: str
    start_time: Optional[str] = None
    end_time: Optional[str] = None
    address: Optional[str] = None
    is_primary: bool = False


UPSTREAM_LABELS: Dict[str, str] = {"katrina": "Katrina", "kirkon-tapahtumat": "Kirkon tapahtumat", "linked-events": "Linked Events"}


class EventSource(BaseModel):
    """Where an event came from: the upstream system and the SiEvE tenant (parish) that serves it."""
    id: str = Field(description="SiEvE tenant id")
    upstream: str = Field(description="Upstream type: 'katrina' or 'kirkon-tapahtumat'")
    upstream_label: str = Field(description="Display name of the upstream, e.g. 'Katrina'")
    tenant: str = Field(description="SiEvE tenant id, same as id")
    tenant_label: str = Field(description="Display name of the tenant, e.g. 'Riihimäki'")


class EventSummary(BaseModel):
    id: str
    series_id: Optional[str] = None
    title: str
    start_time: str = Field(description="ISO 8601 formatted datetime with Helsinki timezone offset")
    end_time: Optional[str] = None
    date_display: str = Field(description="Finnish display date, e.g. 'Su 12.4.2026'")
    time_display: str = Field(description="Display time, e.g. 'klo 10:00–11:30'")
    venue: str
    venue_address: Optional[str] = None
    category: str
    categories: List[str] = []
    link_url: Optional[str] = None
    source: Optional[EventSource] = None


class EventDetail(EventSummary):
    description_raw_html: Optional[str] = None
    description_clean: str
    slide_snippets: SlideSnippets
    rooms: List[RoomReservation] = []
    modified_at: Optional[str] = None


class PaginatedEventList(BaseModel):
    total: int
    page: int
    limit: int
    has_next: bool
    cached_at: str
    items: List[EventSummary]


class CategoryList(BaseModel):
    categories: List[str]
    main_groups: List[Dict[str, str]]


class VenueItem(BaseModel):
    id: str
    name: str
    address: Optional[str] = None
    phone: Optional[str] = None


class VenueList(BaseModel):
    venues: List[VenueItem]


# --- Canva Data Connector Models ---

class CanvaColumn(BaseModel):
    name: str
    type: Literal["string", "number", "date", "boolean", "image"]


class CanvaCellValue(BaseModel):
    type: Literal["string", "number", "date", "boolean", "image"]
    value: Optional[Union[str, int, float, bool]] = None


class CanvaRow(BaseModel):
    values: List[CanvaCellValue]


class CanvaDataTable(BaseModel):
    columns: List[CanvaColumn]
    rows: List[CanvaRow]


# --- Tunnus Service Discovery Models ---

class ServiceAuth(BaseModel):
    type: Literal["none", "api_key", "bearer", "oidc"]
    audience: Optional[str] = None
    scopes: Optional[List[str]] = None


class TunnusDiscoveryManifest(BaseModel):
    id: str = "simple-event-funnel"
    name: str = "SiEvE"
    type: str = "events"
    venue: str = "all"
    url: str
    auth: ServiceAuth
    capabilities: List[str]
    metadata: Dict[str, Any]


# --- System Health Models ---

class KatrinaUpstreamStatus(BaseModel):
    reachable: bool
    response_time_ms: Optional[float] = None
    last_successful_sync: Optional[str] = None
    # Per-tenant detail only. Never feeds the service-level HealthStatus.status.
    configured: Optional[bool] = None
    state: Optional[Literal["ok", "failing", "not_configured", "mock"]] = None
    last_error: Optional[str] = None


class CacheStatus(BaseModel):
    backend: str
    postgres_connected: bool
    cached_events_count: int
    last_sync: Optional[str] = None


class HealthStatus(BaseModel):
    status: Literal["healthy", "degraded", "unhealthy"]
    katrina_upstream: KatrinaUpstreamStatus
    cache_status: CacheStatus
    timestamp: str
    tenant_id: Optional[str] = None
    tenants_count: Optional[int] = None
    sources: List[SourceHealthStatus] = Field(default_factory=list, description="Per enabled source of the tenant")


class SyncResult(BaseModel):
    status: str
    events_count: int
    synced_at: str
    backend: str
    tenant_id: Optional[str] = None
    sources: List[Dict[str, Any]] = Field(
        default_factory=list,
        description="Per enabled collection of the tenant: id, type, ok, events_count, error",
    )


# --- Multi-Tenant & Admin Models ---

class MapsConfig(BaseModel):
    """Per-tenant sieve-map API settings, independent of the event source (source_type)."""
    enabled: bool = Field(False, description="Serve map views for this tenant")
    base_url: str = Field("", description="sieve-map API base, e.g. https://kirkontapahtumat.fi/api/v2/sieve-map")
    bearer_token: str = Field("", description="Bearer token for the sieve-map API (secret)")
    tenant: str = Field("", description="Upstream tenant id/domain/name; empty = the token's organisation")


class MapsAdminView(BaseModel):
    enabled: bool = False
    base_url: str = ""
    has_bearer_token: bool = False
    bearer_token_masked: str = ""
    tenant: str = ""


SOURCE_ID_PATTERN = r"^[a-z0-9][a-z0-9_-]{0,30}$"


class SourceConfig(BaseModel):
    """One event source (collection) of a tenant (parish). A tenant may have several, each with its own
    credentials. `type` is a plain string checked against the adapter registry (sources.py), so new source
    types can be added there without touching this model."""
    id: str = Field(..., pattern=SOURCE_ID_PATTERN, description="Slug unique within the tenant, e.g. 'katrina' or 'kt'")
    type: str = Field(..., description="Adapter type, one of the registered source types (e.g. 'katrina', 'kirkon-tapahtumat')")
    enabled: bool = True
    horizon_days: Optional[int] = Field(None, ge=1, le=366, description="Optional override of how many days ahead this collection typically covers")
    base_url: str = ""
    srktunnus: Optional[str] = None
    srknimi: Optional[str] = None
    tunnus: str = Field("", description="Katrina www-module token (secret)")
    paaryhma: Optional[str] = None
    events_endpoint: str = "lehteen.php"
    groups_endpoint: str = "paaryhmat.php"
    mock_mode: Literal["auto", "always", "never"] = "auto"
    source_config: Dict[str, Any] = Field(default_factory=dict, description="Kirkon tapahtumat settings: bearer_token (secret), org_id, params, headers")


class SourceAdminView(BaseModel):
    id: str
    type: str
    enabled: bool = True
    horizon_days: Optional[int] = None
    live: bool = False
    sync_status: Optional[str] = None
    last_sync: Optional[str] = None
    last_error: Optional[str] = None
    base_url: str = ""
    srktunnus: Optional[str] = None
    srknimi: Optional[str] = None
    has_tunnus: bool = False
    tunnus_masked: str = ""
    paaryhma: Optional[str] = None
    events_endpoint: str = "lehteen.php"
    groups_endpoint: str = "paaryhmat.php"
    mock_mode: Literal["auto", "always", "never"] = "auto"
    source_config: Dict[str, Any] = Field(default_factory=dict)


class SourceHorizon(BaseModel):
    typical_days: Optional[int] = Field(None, description="How many days ahead the collection typically covers; null = longer and varies")
    first_event: Optional[str] = None
    last_event: Optional[str] = None


class SourceCollection(BaseModel):
    """One event collection of a tenant, as listed by GET /api/v1/sources."""
    id: str
    type: str
    label: str
    default: bool = False
    enabled: bool = True
    live: bool = False
    horizon: SourceHorizon = Field(default_factory=SourceHorizon)
    event_count: int = 0
    last_sync: Optional[str] = None
    last_error: Optional[str] = None


class SourceSummary(BaseModel):
    """Cheap per-collection view for tenant lists and discovery (no event measurement)."""
    id: str
    type: str
    label: str
    live: bool = False
    default: bool = False


class SourceHealthStatus(BaseModel):
    id: str
    type: str
    state: Literal["ok", "failing", "not_configured", "mock"]
    reachable: bool
    last_error: Optional[str] = None
    events_count: int = 0


class TenantConfig(BaseModel):
    id: str = Field(..., pattern=r"^[a-z0-9][a-z0-9_-]{0,62}$")
    name: str
    source_type: Literal["katrina", "kirkon-tapahtumat", "linked-events", "menoinfo", "townbase"] = "katrina"
    source_config: Dict[str, Any] = Field(default_factory=dict)
    maps: MapsConfig = Field(default_factory=MapsConfig)
    sources: List[SourceConfig] = Field(
        default_factory=list,
        description="Explicit event sources. Empty = legacy single source from the flat fields above.",
    )
    base_url: str
    srktunnus: Optional[str] = None
    srknimi: Optional[str] = None
    tunnus: str = ""
    paaryhma: Optional[str] = None
    events_endpoint: str = "lehteen.php"
    groups_endpoint: str = "paaryhmat.php"
    mock_mode: Literal["auto", "always", "never"] = "auto"
    auth_mode: Literal["none", "bearer", "tunnus"] = "none"
    api_bearer_key: str = ""
    tunnus_issuer: Optional[str] = None
    tunnus_audience: Optional[str] = None
    staff_groups: List[str] = Field(default_factory=list)
    mcp_enabled: bool = True
    enabled: bool = True
    is_default: bool = False
    public_url: Optional[str] = None
    created_at: Optional[str] = None
    updated_at: Optional[str] = None


class TenantPublicInfo(BaseModel):
    id: str
    name: str
    source_type: Literal["katrina", "kirkon-tapahtumat", "linked-events", "menoinfo", "townbase"] = "katrina"
    is_default: bool
    auth_mode: Literal["none", "bearer", "tunnus"] = "none"
    mcp_enabled: bool = True
    public_url: Optional[str] = None


class MyTenantInfo(TenantPublicInfo):
    parish: str = Field(description="Parish slug used in Tunnus groups (parish/<parish>/...)")
    supports_maps: bool = False
    sources: List[SourceSummary] = Field(default_factory=list, description="Event collections of the tenant with live/default flags")


class TenantCreateRequest(BaseModel):
    id: str = Field(..., pattern=r"^[a-z0-9][a-z0-9_-]{0,62}$", description="Unique tenant slug (lowercase alphanumeric, - or _)")
    name: str = Field(..., min_length=1, max_length=200)
    source_type: Literal["katrina", "kirkon-tapahtumat", "linked-events", "menoinfo", "townbase"] = "katrina"
    source_config: Dict[str, Any] = Field(default_factory=dict)
    maps: Optional[MapsConfig] = Field(None, description="Per-tenant map settings; independent of source_type")
    sources: List[SourceConfig] = Field(default_factory=list, description="Event sources; when given, they replace the flat source fields")
    base_url: str = Field(..., min_length=1, description="Event source base URL (legacy primary source)")
    srktunnus: Optional[str] = Field(None, max_length=64, description="Katrina organization unit ID (e.g. 'srk')")
    srknimi: Optional[str] = Field(None, max_length=64, description="Katrina parish URL name (e.g. 'riihimaki')")
    tunnus: str = Field("", description="Katrina www-module API token (?tunnus=...)")
    paaryhma: Optional[str] = Field(None, max_length=64, description="Optional Katrina main group (paaryhma) ID filter")
    events_endpoint: str = Field("lehteen.php", min_length=1, max_length=128)
    groups_endpoint: str = Field("paaryhmat.php", min_length=1, max_length=128)
    mock_mode: Literal["auto", "always", "never"] = "auto"
    auth_mode: Literal["none", "bearer", "tunnus"] = "none"
    api_bearer_key: str = Field("", description="Bearer key required when auth_mode='bearer'")
    tunnus_issuer: Optional[str] = Field(None, description="OIDC issuer URL when auth_mode='tunnus'")
    tunnus_audience: Optional[str] = Field(None, description="Expected JWT audience when auth_mode='tunnus'")
    staff_groups: List[str] = Field(default_factory=list, description="Tunnus groups granted parish-scoped UI access")
    mcp_enabled: bool = Field(True, description="Enable public per-tenant MCP endpoint")
    enabled: bool = True
    is_default: bool = False
    public_url: Optional[str] = None


class TenantUpdateRequest(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=200)
    source_type: Optional[Literal["katrina", "kirkon-tapahtumat", "linked-events", "menoinfo", "townbase"]] = None
    source_config: Optional[Dict[str, Any]] = None
    maps: Optional[MapsConfig] = Field(None, description="Map settings; an empty bearer_token keeps the existing one")
    sources: Optional[List[SourceConfig]] = Field(None, description="Replaces the event sources when given; empty secrets keep the existing ones per source id")
    base_url: Optional[str] = Field(None, min_length=1)
    srktunnus: Optional[str] = Field(None, max_length=64)
    srknimi: Optional[str] = Field(None, max_length=64)
    tunnus: Optional[str] = Field(None, description="Provide new token to update, or omit/null to keep existing")
    paaryhma: Optional[str] = Field(None, max_length=64)
    events_endpoint: Optional[str] = Field(None, min_length=1, max_length=128)
    groups_endpoint: Optional[str] = Field(None, min_length=1, max_length=128)
    mock_mode: Optional[Literal["auto", "always", "never"]] = None
    auth_mode: Optional[Literal["none", "bearer", "tunnus"]] = None
    api_bearer_key: Optional[str] = Field(None, description="Provide new bearer key to update, or omit/null to keep existing")
    tunnus_issuer: Optional[str] = None
    tunnus_audience: Optional[str] = None
    staff_groups: Optional[List[str]] = None
    mcp_enabled: Optional[bool] = None
    enabled: Optional[bool] = None
    is_default: Optional[bool] = None
    public_url: Optional[str] = None


class TenantAdminView(BaseModel):
    id: str
    name: str
    source_type: Literal["katrina", "kirkon-tapahtumat", "linked-events", "menoinfo", "townbase"] = "katrina"
    source_config: Dict[str, Any] = Field(default_factory=dict)
    maps: MapsAdminView = Field(default_factory=MapsAdminView)
    sources: List[SourceAdminView] = Field(default_factory=list, description="Explicit sources (secrets masked); empty = legacy flat source")
    base_url: str
    srktunnus: Optional[str] = None
    srknimi: Optional[str] = None
    has_tunnus: bool
    tunnus_masked: str
    paaryhma: Optional[str] = None
    events_endpoint: str
    groups_endpoint: str
    mock_mode: Literal["auto", "always", "never"]
    auth_mode: Literal["none", "bearer", "tunnus"]
    has_api_bearer_key: bool
    api_bearer_key_masked: str
    tunnus_issuer: Optional[str] = None
    tunnus_audience: Optional[str] = None
    staff_groups: List[str] = Field(default_factory=list)
    mcp_enabled: bool = True
    enabled: bool
    is_default: bool
    public_url: Optional[str] = None
    created_at: Optional[str] = None
    updated_at: Optional[str] = None
    sync_status: Optional[str] = None
    cached_events_count: int = 0
    last_sync: Optional[str] = None
    last_error: Optional[str] = None


class EventCreateRequest(BaseModel):
    """Normalized request payload for publishing/creating an event via write-capable adapters."""
    title: str = Field(..., min_length=1, max_length=300)
    start_time: str = Field(..., description="ISO 8601 start datetime")
    end_time: Optional[str] = Field(None, description="ISO 8601 end datetime")
    description_html: str = Field("", description="HTML event description")
    short_description: Optional[str] = Field(None, max_length=500)
    venue: Optional[str] = None
    venue_address: Optional[str] = None
    lat: Optional[float] = None
    lng: Optional[float] = None
    categories: List[str] = Field(default_factory=list)
    collections: List[str] = Field(default_factory=list)
    hashtags: List[str] = Field(default_factory=list)
    link_url: Optional[str] = None
    email: Optional[str] = None
    save_as_draft: Optional[bool] = None


class EventCreateResult(BaseModel):
    """Result returned by write-capable adapters after creating/publishing an event."""
    ok: bool
    tenant_id: str
    external_id: Optional[str] = None
    external_url: Optional[str] = None
    save_as_draft: bool = True
    mock_mode: bool = False
    raw_response: Optional[Dict[str, Any]] = None


class TenantTestResult(BaseModel):
    tenant_id: str
    ok: bool
    reachable: bool
    mock_mode: bool
    events_count: int = 0
    main_groups_count: int = 0
    main_groups: List[Dict[str, Any]] = []
    sample_events: List[str] = []
    response_time_ms: Optional[float] = None
    error: Optional[str] = None
    sources: List[Dict[str, Any]] = Field(default_factory=list, description="Per enabled source: id, type, ok, reachable, events_count, error")


# --- Parish-Scoped Publishing, Targets, Overrides & Media Models ---

TargetType = Literal["townbase", "menoinfo", "linked-events", "webhook"]
PublishState = Literal["draft", "published"]
PublishAction = Literal["publish", "draft", "update", "unpublish"]
PublishStatus = Literal["pending", "success", "failed"]


class ParishSourceCredentialsUpdate(BaseModel):
    """Write-only update for parish's own upstream source tokens/credentials (never returned in responses)."""
    tunnus: Optional[str] = Field(None, description="New Katrina ?tunnus= token (leave null/empty to keep existing)")
    api_bearer_key: Optional[str] = Field(None, description="New consumer Bearer key (leave null/empty to keep existing)")
    bearer_token: Optional[str] = Field(None, description="New upstream source bearer_token (leave null/empty to keep existing)")
    api_key: Optional[str] = Field(None, description="New upstream source api_key (leave null/empty to keep existing)")
    email: Optional[str] = Field(None, description="Upstream source email (non-secret)")
    password: Optional[str] = Field(None, description="New upstream source password (leave null/empty to keep existing)")


class ParishKatrinaSourceUpdate(BaseModel):
    enabled: bool = True
    parish_id: Optional[str] = Field(None, description="Katrina parish ID (srknimi)")
    base_url: str = Field("", description="Katrina www-module base URL")


class ParishKirkonSourceUpdate(BaseModel):
    enabled: bool = True
    base_url: str = Field("", description="Kirkon tapahtumat API URL")
    token: Optional[str] = Field(None, description="Write-only bearer token (leave empty to keep existing)")


class ParishSourcesUpdateRequest(BaseModel):
    katrina: Optional[ParishKatrinaSourceUpdate] = None
    kirkon_tapahtumat: Optional[ParishKirkonSourceUpdate] = None


class ParishSettingsUpdateRequest(BaseModel):
    """Parish self-service settings (excludes slug/id, enabled, and is_default)."""
    name: Optional[str] = Field(None, min_length=1, max_length=200)
    public_url: Optional[str] = None
    auth_mode: Optional[Literal["none", "bearer", "tunnus"]] = None
    api_bearer_key: Optional[str] = Field(None, description="Write-only consumer bearer key (empty keeps existing)")
    tunnus_issuer: Optional[str] = None
    tunnus_audience: Optional[str] = None
    mcp_enabled: Optional[bool] = None
    maps: Optional[MapsConfig] = Field(None, description="Per-tenant map settings (empty bearer_token keeps existing)")


class PublishTargetConfig(BaseModel):
    id: str = Field(..., pattern=r"^[a-z0-9][a-z0-9_-]{0,62}$")
    tenant_id: str
    name: str
    target_type: TargetType
    enabled: bool = True
    default_publish_state: PublishState = "draft"
    config: Dict[str, Any] = Field(default_factory=dict)
    credentials: Dict[str, Any] = Field(default_factory=dict)
    created_at: Optional[str] = None
    updated_at: Optional[str] = None


class PublishTargetCreateRequest(BaseModel):
    id: str = Field(..., pattern=r"^[a-z0-9][a-z0-9_-]{0,62}$")
    name: str = Field(..., min_length=1, max_length=200)
    target_type: TargetType
    enabled: bool = True
    default_publish_state: PublishState = "draft"
    config: Dict[str, Any] = Field(default_factory=dict)
    credentials: Dict[str, Any] = Field(default_factory=dict)


class PublishTargetUpdateRequest(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=200)
    target_type: Optional[TargetType] = None
    enabled: Optional[bool] = None
    default_publish_state: Optional[PublishState] = None
    config: Optional[Dict[str, Any]] = None
    credentials: Optional[Dict[str, Any]] = Field(
        None,
        description="Provide keys to add/overwrite; omitted or empty keys preserve existing secrets",
    )


class PublishTargetView(BaseModel):
    """Parish-safe target view: never exposes credential values, only boolean presence & key names."""
    id: str
    tenant_id: str
    name: str
    target_type: TargetType
    enabled: bool
    default_publish_state: PublishState
    config: Dict[str, Any] = Field(default_factory=dict)
    has_credentials: bool = False
    credential_keys: List[str] = Field(default_factory=list)
    has_user_credentials: bool = False
    created_at: Optional[str] = None
    updated_at: Optional[str] = None


class UserServiceCredential(BaseModel):
    tenant_id: str
    user_id: str
    service: Literal["menoinfo", "linked-events"] = "menoinfo"
    resource_type: Literal["target", "source"]
    resource_id: str
    email: str
    password: str
    created_at: Optional[str] = None
    updated_at: Optional[str] = None


class MenoinfoCredentialsUpdate(BaseModel):
    email: Optional[str] = None
    password: Optional[str] = None


class MenoinfoCredentialsView(BaseModel):
    target_type: Literal["target", "source"]
    resource_id: str
    has_credentials: bool = False


class LinkedEventsCredentialsUpdate(BaseModel):
    api_key: Optional[str] = None


class LinkedEventsCredentialsView(BaseModel):
    target_type: Literal["target", "source"]
    resource_id: str
    has_credentials: bool = False


class EventTargetOverride(BaseModel):
    tenant_id: str
    event_id: str
    target_id: str
    included: bool = True
    publish_state: PublishState = "draft"
    title_override: Optional[str] = None
    description_override: Optional[str] = None
    short_description_override: Optional[str] = None
    venue_override: Optional[str] = None
    link_url_override: Optional[str] = None
    image_url: Optional[str] = None
    image_asset_id: Optional[str] = None
    image_alt: Optional[str] = None
    target_categories: List[str] = Field(default_factory=list)
    target_collections: List[str] = Field(default_factory=list)
    extra_fields: Dict[str, Any] = Field(default_factory=dict)
    updated_by: Optional[str] = None
    updated_at: Optional[str] = None


class EventTargetOverrideRequest(BaseModel):
    included: bool = True
    publish_state: PublishState = "draft"
    title_override: Optional[str] = None
    description_override: Optional[str] = None
    short_description_override: Optional[str] = None
    venue_override: Optional[str] = None
    link_url_override: Optional[str] = None
    image_url: Optional[str] = None
    image_asset_id: Optional[str] = None
    image_alt: Optional[str] = None
    target_categories: List[str] = Field(default_factory=list)
    target_collections: List[str] = Field(default_factory=list)
    extra_fields: Dict[str, Any] = Field(default_factory=dict)


class MediaAsset(BaseModel):
    id: str
    tenant_id: str
    event_id: Optional[str] = None
    filename: str
    content_type: str
    size_bytes: int
    storage_backend: Literal["s3", "local", "memory"] = "local"
    storage_key: str
    public_url: str
    created_by: Optional[str] = None
    created_at: str


class PublishRequest(BaseModel):
    target_ids: List[str] = Field(..., min_length=1)
    mode_override: Optional[PublishState] = None
    dry_run: bool = False


class PublishLogEntry(BaseModel):
    id: str
    tenant_id: str
    event_id: str
    target_id: str
    action: PublishAction
    status: PublishStatus
    external_event_id: Optional[str] = None
    external_url: Optional[str] = None
    response_status: Optional[int] = None
    error_message: Optional[str] = None
    payload_snapshot: Optional[Dict[str, Any]] = None
    triggered_by: Optional[str] = None
    created_at: str
    completed_at: Optional[str] = None


# --- Sieve-native events (events created inside Sieve, collection type 'sieve') ---

class NativeEventRecord(BaseModel):
    """One Sieve-native event as stored. `data` holds the validated fields (see native_events.py)."""
    tenant_id: str = Field(description="Storage key of the collection ('<tenant>' or '<tenant>/<source>')")
    event_id: str = Field(description="'sieve-<uuid4 hex>'")
    data: Dict[str, Any]
    created_by: Optional[str] = None
    created_at: str
    updated_at: str
    deleted: bool = False


class NativeEventCreateRequest(BaseModel):
    title: str = Field(..., min_length=1, max_length=300)
    start_time: str = Field(..., description="ISO 8601. Without an offset it is read as Helsinki time.")
    end_time: Optional[str] = Field(None, description="ISO 8601, not before start_time")
    description: Optional[str] = Field(None, max_length=5000, description="Plain text")
    venue: Optional[str] = Field(None, max_length=200)
    venue_address: Optional[str] = Field(None, max_length=300)
    category: Optional[str] = Field(None, max_length=100)
    url: Optional[str] = Field(None, max_length=2000, description="http(s) link")


class NativeEventPatchRequest(BaseModel):
    """Partial update: omitted fields keep their stored value. Send null to clear an optional field."""
    title: Optional[str] = Field(None, min_length=1, max_length=300)
    start_time: Optional[str] = None
    end_time: Optional[str] = None
    description: Optional[str] = Field(None, max_length=5000)
    venue: Optional[str] = Field(None, max_length=200)
    venue_address: Optional[str] = Field(None, max_length=300)
    category: Optional[str] = Field(None, max_length=100)
    url: Optional[str] = Field(None, max_length=2000)
