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


class SyncResult(BaseModel):
    status: str
    events_count: int
    synced_at: str
    backend: str
    tenant_id: Optional[str] = None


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


class TenantConfig(BaseModel):
    id: str = Field(..., pattern=r"^[a-z0-9][a-z0-9_-]{0,62}$")
    name: str
    source_type: Literal["katrina", "kirkon-tapahtumat", "linked-events"] = "katrina"
    source_config: Dict[str, Any] = Field(default_factory=dict)
    maps: MapsConfig = Field(default_factory=MapsConfig)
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
    mcp_enabled: bool = True
    enabled: bool = True
    is_default: bool = False
    public_url: Optional[str] = None
    created_at: Optional[str] = None
    updated_at: Optional[str] = None


class TenantPublicInfo(BaseModel):
    id: str
    name: str
    source_type: Literal["katrina", "kirkon-tapahtumat", "linked-events"] = "katrina"
    is_default: bool
    auth_mode: Literal["none", "bearer", "tunnus"] = "none"
    mcp_enabled: bool = True
    public_url: Optional[str] = None


class MyTenantInfo(TenantPublicInfo):
    parish: str = Field(description="Parish slug used in Tunnus groups (parish/<parish>/...)")
    supports_maps: bool = False


class TenantCreateRequest(BaseModel):
    id: str = Field(..., pattern=r"^[a-z0-9][a-z0-9_-]{0,62}$", description="Unique tenant slug (lowercase alphanumeric, - or _)")
    name: str = Field(..., min_length=1, max_length=200)
    source_type: Literal["katrina", "kirkon-tapahtumat", "linked-events"] = "katrina"
    source_config: Dict[str, Any] = Field(default_factory=dict)
    maps: Optional[MapsConfig] = Field(None, description="Per-tenant map settings; independent of source_type")
    base_url: str = Field(..., min_length=1, description="Event source base URL")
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
    mcp_enabled: bool = Field(True, description="Enable public per-tenant MCP endpoint")
    enabled: bool = True
    is_default: bool = False
    public_url: Optional[str] = None


class TenantUpdateRequest(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=200)
    source_type: Optional[Literal["katrina", "kirkon-tapahtumat", "linked-events"]] = None
    source_config: Optional[Dict[str, Any]] = None
    maps: Optional[MapsConfig] = Field(None, description="Map settings; an empty bearer_token keeps the existing one")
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
    mcp_enabled: Optional[bool] = None
    enabled: Optional[bool] = None
    is_default: Optional[bool] = None
    public_url: Optional[str] = None


class TenantAdminView(BaseModel):
    id: str
    name: str
    source_type: Literal["katrina", "kirkon-tapahtumat", "linked-events"] = "katrina"
    source_config: Dict[str, Any] = Field(default_factory=dict)
    maps: MapsAdminView = Field(default_factory=MapsAdminView)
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
