import logging
import time
from abc import ABC, abstractmethod
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import httpx
from urllib.parse import quote

from .katrina_client import KatrinaClient, redact_error, KATRINA_BASE_URL, KATRINA_API_TOKEN, MOCK_MODE, mock_events_enabled, use_mock_events
from .models import EventDetail, RoomReservation, SlideSnippets, TenantConfig
from .normalizer import clean_html_text, format_date_display, format_time_display, normalize_event

logger = logging.getLogger("simple-event-funnel.adapters")
HELSINKI_TZ = ZoneInfo("Europe/Helsinki")


class EventSourceAdapter(ABC):
    """Abstract interface for upstream event sources (Katrina, Kirkon tapahtumat, etc.)."""

    source_type: str = "base"

    @abstractmethod
    async def fetch_events(self) -> Tuple[List[EventDetail], Optional[List[Any]]]:
        """Fetches and normalizes events, returning (normalized_events, optional_raw_items)."""

    @abstractmethod
    async def fetch_main_groups(self) -> List[Dict[str, str]]:
        """Fetches main organizational groups / categories if supported by the source."""

    @abstractmethod
    async def test_connection(self) -> Dict[str, Any]:
        """Tests connectivity and returns diagnostic info without mutating caches."""

    @abstractmethod
    def get_health(self) -> Dict[str, Any]:
        """Returns current health/sync status of the upstream source."""

    @abstractmethod
    def matches_tenant(self, tenant: TenantConfig) -> bool:
        """Returns True if this adapter instance's config still matches the given TenantConfig."""

    supports_maps: bool = False

    async def list_map_views(self, day: Optional[str] = None) -> Dict[str, Any]:
        """Lists saved map views (only for sources that offer maps). `day` asks for per-view event_count on that date."""
        raise MapsNotSupported(self.source_type)

    async def fetch_map_svg(self, slug: str, day: str, zoom: int, width: Optional[int] = None, height: Optional[int] = None) -> Tuple[bytes, Dict[str, str]]:
        """Renders a saved map view as SVG; returns (svg_bytes, passthrough_headers)."""
        raise MapsNotSupported(self.source_type)


class MapsNotSupported(Exception):
    """Raised when a tenant's event source has no map endpoint."""


class MapUpstreamError(Exception):
    """Upstream map endpoint answered with an error status."""

    def __init__(self, status: int, detail: str):
        super().__init__(detail)
        self.status = status
        self.detail = detail


class KatrinaAdapter(EventSourceAdapter):
    """Adapter for M&V Software Katrina Kirkko-ERP www-module."""

    source_type = "katrina"

    def __init__(self, tenant: TenantConfig):
        self.tenant_id = tenant.id
        self.client = KatrinaClient.from_tenant(tenant)

    def matches_tenant(self, tenant: TenantConfig) -> bool:
        return (
            tenant.source_type == "katrina"
            and self.client.base_url == tenant.base_url.rstrip("/")
            and self.client.token == tenant.tunnus
            and self.client.events_endpoint == tenant.events_endpoint.lstrip("/")
            and self.client.groups_endpoint == tenant.groups_endpoint.lstrip("/")
            and self.client.default_paaryhma == (tenant.paaryhma or None)
            and self.client.mock_mode == tenant.mock_mode
            and self.client.tenant_name == tenant.name
        )

    async def fetch_events(self) -> Tuple[List[EventDetail], Optional[List[Any]]]:
        raw_events = await self.client.fetch_events()
        normalized: List[EventDetail] = []
        for raw in raw_events:
            try:
                normalized.append(normalize_event(raw))
            except Exception as exc:
                logger.warning("Skipping malformed Katrina event ID=%s (tenant=%s): %s", getattr(raw, "id", "?"), self.tenant_id, exc)
        normalized.sort(key=lambda x: x.start_time)
        return normalized, raw_events

    async def fetch_main_groups(self) -> List[Dict[str, str]]:
        return await self.client.fetch_main_groups()

    async def test_connection(self) -> Dict[str, Any]:
        return await self.client.test_connection()

    def get_health(self) -> Dict[str, Any]:
        return self.client.get_health()


class KirkonTapahtumatAdapter(EventSourceAdapter):
    """
    Adapter for Kirkon tapahtumat event source.
    Supports configurable base_url, events_endpoint, and source_config (headers, query params, org filters).
    Exact API payload mapping can be refined in `_normalize_item()` once the endpoint schema is provided.
    """

    source_type = "kirkon-tapahtumat"
    supports_maps = True

    def __init__(self, tenant: TenantConfig):
        self.tenant_id = tenant.id
        self.tenant_name = tenant.name
        self.base_url = tenant.base_url.strip().rstrip("/")
        self.events_endpoint = (tenant.events_endpoint or "").strip().lstrip("/")
        self.groups_endpoint = (tenant.groups_endpoint or "").strip().lstrip("/")
        self.mock_mode = tenant.mock_mode or "auto"
        self.source_config: Dict[str, Any] = dict(tenant.source_config or {})
        self._last_successful_sync: Optional[datetime] = None
        self._last_error: Optional[str] = None
        self._is_online = False

    def matches_tenant(self, tenant: TenantConfig) -> bool:
        return (
            tenant.source_type == "kirkon-tapahtumat"
            and self.base_url == tenant.base_url.strip().rstrip("/")
            and self.events_endpoint == (tenant.events_endpoint or "").strip().lstrip("/")
            and self.groups_endpoint == (tenant.groups_endpoint or "").strip().lstrip("/")
            and self.mock_mode == (tenant.mock_mode or "auto")
            and self.tenant_name == tenant.name
            and self.source_config == (tenant.source_config or {})
        )

    @property
    def is_configured(self) -> bool:
        return bool(self.base_url and not self.base_url.startswith("https://www.katrina.fi"))

    def _events_url(self) -> str:
        if self.events_endpoint:
            return f"{self.base_url}/{self.events_endpoint}"
        return self.base_url

    def _request_headers(self) -> Dict[str, str]:
        headers = {"Accept": "application/json"}
        # Per-tenant token: stored in this tenant's source_config (set via the admin API, masked on read).
        bearer = self.source_config.get("bearer_token")
        if isinstance(bearer, str) and bearer.strip():
            headers["Authorization"] = f"Bearer {bearer.strip()}"
        extra = self.source_config.get("headers")
        if isinstance(extra, dict):
            for k, v in extra.items():
                headers[str(k)] = str(v)
        return headers

    def _request_params(self) -> Dict[str, str]:
        params: Dict[str, str] = {}
        org_id = self.source_config.get("org_id")
        if org_id is not None and str(org_id).strip():
            params["parish"] = str(org_id).strip()
        extra = self.source_config.get("params")
        if isinstance(extra, dict):
            for k, v in extra.items():
                if v is not None:
                    params[str(k)] = str(v)
        return params

    def _map_base_url(self) -> str:
        """Base of the sieve-map API: source_config.map_base_url, else derived from base_url."""
        explicit = self.source_config.get("map_base_url")
        if isinstance(explicit, str) and explicit.strip():
            return explicit.strip().rstrip("/")
        marker = "/api/v2"
        idx = self.base_url.find(marker)
        if idx >= 0:
            return f"{self.base_url[: idx + len(marker)]}/sieve-map"
        return f"{self.base_url}/sieve-map"

    def _map_tenant_segment(self) -> str:
        tenant = self.source_config.get("map_tenant")
        return quote(str(tenant).strip(), safe="") if tenant is not None and str(tenant).strip() else ""

    async def _map_get(self, url: str, params: Optional[Dict[str, Any]] = None, accept: str = "application/json") -> httpx.Response:
        if not self.is_configured:
            raise MapUpstreamError(503, "Kirkon tapahtumat source is not configured for this tenant.")
        headers = self._request_headers()
        headers["Accept"] = accept
        try:
            async with httpx.AsyncClient(timeout=30.0) as client:
                res = await client.get(url, headers=headers, params=params)
        except httpx.HTTPError as exc:
            raise MapUpstreamError(502, redact_error(exc))
        if res.status_code >= 400:
            detail = "Upstream map error"
            try:
                detail = str(res.json().get("error", detail))
            except Exception:
                pass
            raise MapUpstreamError(res.status_code, detail)
        return res

    async def list_map_views(self, day: Optional[str] = None) -> Dict[str, Any]:
        seg = self._map_tenant_segment()
        url = f"{self._map_base_url()}/{seg}" if seg else self._map_base_url()
        res = await self._map_get(url, params={"date": day} if day else None)
        data = res.json()
        if not isinstance(data, dict):
            raise MapUpstreamError(502, "Unexpected map list payload")
        return data

    async def fetch_map_svg(self, slug: str, day: str, zoom: int, width: Optional[int] = None, height: Optional[int] = None) -> Tuple[bytes, Dict[str, str]]:
        seg = self._map_tenant_segment()
        if not seg:
            # Upstream needs the tenant in the path; resolve it from the (token-scoped) list endpoint.
            listing = await self.list_map_views()
            tenant = listing.get("tenant") or {}
            seg = quote(str(tenant.get("id", "")), safe="")
            if not seg:
                raise MapUpstreamError(502, "Upstream did not report a tenant id")
        url = f"{self._map_base_url()}/{seg}/{quote(slug, safe='')}/{quote(day, safe='')}/{int(zoom)}.svg"
        params: Dict[str, Any] = {}
        if width:
            params["w"] = width
        if height:
            params["h"] = height
        res = await self._map_get(url, params=params, accept="image/svg+xml")
        passthrough = {}
        warning = res.headers.get("X-Sieve-Map-Warning")
        if warning:
            passthrough["X-Sieve-Map-Warning"] = warning
        return res.content, passthrough

    async def fetch_events(self) -> Tuple[List[EventDetail], Optional[List[Any]]]:
        if use_mock_events(self.mock_mode, self.is_configured):
            logger.info("Using simulated kirkon-tapahtumat event feed (mock mode) for tenant=%s", self.tenant_id)
            self._is_online = True
            self._last_successful_sync = datetime.now()
            events = self._generate_mock_events()
            return events, [e.model_dump() for e in events]

        url = self._events_url()
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                res = await client.get(url, headers=self._request_headers(), params=self._request_params())
                res.raise_for_status()
                payload = res.json()

            items = payload if isinstance(payload, list) else payload.get("items", payload.get("data", []))
            if not isinstance(items, list):
                logger.warning("kirkon-tapahtumat returned unexpected payload type for tenant=%s: %s", self.tenant_id, type(payload))
                return [], []

            normalized: List[EventDetail] = []
            for item in items:
                if not isinstance(item, dict):
                    continue
                try:
                    normalized.append(self._normalize_item(item))
                except Exception as exc:
                    logger.warning("Skipping malformed kirkon-tapahtumat item (tenant=%s): %s", self.tenant_id, exc)

            normalized.sort(key=lambda x: x.start_time)
            self._is_online = True
            self._last_successful_sync = datetime.now()
            self._last_error = None
            return normalized, items
        except Exception as exc:
            self._is_online = False
            self._last_error = redact_error(exc)
            logger.error("Error fetching kirkon-tapahtumat for tenant=%s: %s", self.tenant_id, exc)
            if self.mock_mode == "auto" and mock_events_enabled():
                events = self._generate_mock_events()
                return events, [e.model_dump() for e in events]
            raise

    def _normalize_item(self, item: Dict[str, Any]) -> EventDetail:
        """Maps a generic kirkon-tapahtumat JSON object into EventDetail."""
        ev_id = str(item.get("id") or item.get("event_id") or "")
        title = str(item.get("title") or item.get("name") or item.get("otsikko") or "Tapahtuma")
        start_raw = str(item.get("start_time") or item.get("startDate") or item.get("starts_at") or datetime.now(HELSINKI_TZ).isoformat())
        end_raw = item.get("end_time") or item.get("endDate") or item.get("ends_at")

        start_dt = datetime.fromisoformat(start_raw.replace("Z", "+00:00")).astimezone(HELSINKI_TZ)
        end_dt = datetime.fromisoformat(str(end_raw).replace("Z", "+00:00")).astimezone(HELSINKI_TZ) if end_raw else None

        desc_html = item.get("description_html") or item.get("description") or item.get("kuvaus") or ""
        desc_clean = clean_html_text(str(desc_html))
        venue = str(item.get("venue") or item.get("location") or item.get("place") or self.tenant_name)
        venue_address = item.get("venue_address") or item.get("address")
        category = str(item.get("category") or "Yleinen")
        categories = item.get("categories") if isinstance(item.get("categories"), list) else [category]

        date_disp = format_date_display(start_dt)
        time_disp = format_time_display(start_dt, end_dt)
        short_body = desc_clean[:180] + ("..." if len(desc_clean) > 180 else "")

        return EventDetail(
            id=ev_id or f"kt-{int(start_dt.timestamp())}",
            series_id=str(item.get("series_id")) if item.get("series_id") else None,
            title=title,
            start_time=start_dt.isoformat(),
            end_time=end_dt.isoformat() if end_dt else None,
            date_display=date_disp,
            time_display=time_disp,
            venue=venue,
            venue_address=str(venue_address) if venue_address else None,
            category=category,
            categories=[str(c) for c in categories],
            link_url=item.get("url") or item.get("link_url") or item.get("link"),
            description_raw_html=str(desc_html) if desc_html else None,
            description_clean=desc_clean,
            slide_snippets=SlideSnippets(
                headline=title,
                time_and_venue=f"{date_disp} {time_disp} — {venue}",
                short_body=short_body,
                contact_line=None,
                full_slide_block=f"{title}\n{date_disp} {time_disp} | {venue}\n\n{short_body}".strip(),
            ),
            rooms=[RoomReservation(room_id="0", name=venue, public_name=venue, address=str(venue_address) if venue_address else None, is_primary=True)],
            modified_at=str(item.get("updated_at")) if item.get("updated_at") else None,
        )

    async def fetch_main_groups(self) -> List[Dict[str, str]]:
        return [{"id": "1", "paaryhma": self.tenant_name}]

    async def test_connection(self) -> Dict[str, Any]:
        started = time.perf_counter()
        is_mock = use_mock_events(self.mock_mode, self.is_configured)
        try:
            events, _ = await self.fetch_events()
            groups = await self.fetch_main_groups()
            elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
            return {
                "ok": True,
                "reachable": True,
                "mock_mode": is_mock,
                "events_count": len(events),
                "main_groups_count": len(groups),
                "main_groups": groups,
                "sample_events": [e.title for e in events[:5]],
                "response_time_ms": elapsed_ms,
                "error": None,
            }
        except Exception as exc:
            elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
            return {
                "ok": False,
                "reachable": False,
                "mock_mode": False,
                "events_count": 0,
                "main_groups_count": 0,
                "main_groups": [],
                "sample_events": [],
                "response_time_ms": elapsed_ms,
                "error": redact_error(exc),
            }

    def get_health(self) -> Dict[str, Any]:
        return {
            "reachable": self._is_online,
            "last_successful_sync": self._last_successful_sync.isoformat() if self._last_successful_sync else None,
            "last_error": self._last_error,
            "configured": self.is_configured,
            "mock_mode": use_mock_events(self.mock_mode, self.is_configured),
        }

    def _generate_mock_events(self) -> List[EventDetail]:
        now = datetime.now(HELSINKI_TZ).replace(hour=10, minute=0, second=0, microsecond=0) + timedelta(days=2)
        end = now + timedelta(hours=1, minutes=30)
        date_disp = format_date_display(now)
        time_disp = format_time_display(now, end)
        title = f"Kirkon tapahtumat: Messu ({self.tenant_name})"
        body = "Tervetuloa yhteiseen messuun. Simuloitu kirkon-tapahtumat-syöte."
        return [
            EventDetail(
                id="kt-mock-1",
                title=title,
                start_time=now.isoformat(),
                end_time=end.isoformat(),
                date_display=date_disp,
                time_display=time_disp,
                venue=self.tenant_name,
                venue_address=None,
                category="Jumalanpalvelukset",
                categories=["Jumalanpalvelukset"],
                link_url=None,
                description_raw_html=f"<p>{body}</p>",
                description_clean=body,
                slide_snippets=SlideSnippets(
                    headline=title,
                    time_and_venue=f"{date_disp} {time_disp} — {self.tenant_name}",
                    short_body=body,
                    contact_line=None,
                    full_slide_block=f"{title}\n{date_disp} {time_disp} | {self.tenant_name}\n\n{body}",
                ),
                rooms=[RoomReservation(room_id="1", name=self.tenant_name, public_name=self.tenant_name, is_primary=True)],
            )
        ]


ADAPTER_REGISTRY = {
    "katrina": KatrinaAdapter,
    "kirkon-tapahtumat": KirkonTapahtumatAdapter,
}


def create_adapter(tenant: TenantConfig) -> EventSourceAdapter:
    adapter_cls = ADAPTER_REGISTRY.get(tenant.source_type)
    if adapter_cls is None:
        raise ValueError(f"Unsupported event source_type: '{tenant.source_type}'")
    return adapter_cls(tenant)
