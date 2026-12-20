import hashlib
import logging
import time
from abc import ABC, abstractmethod
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import httpx

from .linked_events import LinkedEventsClient, LinkedEventsError, LinkedEventWrite, build_write_body, raw_to_event_detail
from .katrina_client import KatrinaClient, redact_error, KATRINA_BASE_URL, KATRINA_API_TOKEN, MOCK_MODE, mock_events_enabled, use_mock_events
from .maps import MapsNotSupported, MapUpstreamError  # noqa: F401  (re-exported for existing imports)
from .models import EventCreateRequest, EventCreateResult, EventDetail, RoomReservation, SlideSnippets, TenantConfig
from .normalizer import clean_html_text, format_date_display, format_time_display, normalize_event
from .native_events import SIEVE_SOURCE_TYPE, list_native_details

logger = logging.getLogger("simple-event-funnel.adapters")
HELSINKI_TZ = ZoneInfo("Europe/Helsinki")


class EventSourceAdapter(ABC):
    """Abstract interface for upstream event sources (Katrina, Kirkon tapahtumat, Menoinfo/Townbase, etc.)."""

    source_type: str = "base"
    supports_write: bool = False

    @property
    def is_configured(self) -> bool:
        """Whether the source has the credentials/endpoint it needs to serve real events. A configured
        source counts as live unless its latest sync failed (see sources.py / main.py)."""
        return True

    @abstractmethod
    async def fetch_events(self) -> Tuple[List[EventDetail], Optional[List[Any]]]:
        """Fetches and normalizes events, returning (normalized_events, optional_raw_items)."""

    async def create_event(self, payload: EventCreateRequest) -> EventCreateResult:
        """Creates or publishes an event on the target system if supported."""
        raise NotImplementedError(f"Adapter '{self.source_type}' does not support creating events.")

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


def _is_katrina_placeholder(tenant: TenantConfig) -> bool:
    host = tenant.base_url.strip().lower()
    return (
        host.startswith("https://www.katrina.fi")
        and not (tenant.srktunnus or "").strip()
        and not (tenant.srknimi or "").strip()
        and not (tenant.tunnus or "").strip()
    )


class KatrinaAdapter(EventSourceAdapter):
    """Adapter for M&V Software Katrina Kirkko-ERP www-module."""

    source_type = "katrina"

    def __init__(self, tenant: TenantConfig):
        self.tenant_id = tenant.id
        self.client = KatrinaClient.from_tenant(tenant)
        self._is_placeholder = _is_katrina_placeholder(tenant)

    @property
    def is_configured(self) -> bool:
        """False for a placeholder (www.katrina.fi default URL without srktunnus/srknimi/tunnus: the parish
        has no Katrina web module yet) and whenever no token is set."""
        return self.client.is_configured and not self._is_placeholder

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
            and self._is_placeholder == _is_katrina_placeholder(tenant)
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
        # Upstream returns every future event when end_date is omitted; bound it (default 90 days).
        try:
            window = int(self.source_config.get("window_days", 90))
        except (TypeError, ValueError):
            window = 90
        if window > 0:
            today = datetime.now().date()
            params["start_date"] = today.isoformat()
            params["end_date"] = (today + timedelta(days=window)).isoformat()
        extra = self.source_config.get("params")
        if isinstance(extra, dict):
            for k, v in extra.items():
                if v is not None:
                    params[str(k)] = str(v)
        return params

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


class LinkedEventsAdapter(EventSourceAdapter):
    """
    Adapter for any Linked Events instance (Helsinki's linkedevents API or a fork such as
    Tavastia Events). Each tenant brings its own base URL and source_config:
      publisher       (required) organisation id on that instance; reads are filtered to it
      api_key         personal write key, injected only for a human-bound send
      api_key_header  (optional, default "apikey")
      data_source     (optional, default "sieve") used for created events
      language        (optional, default "fi")
    Reads are used for display. Writes go through create_upstream_event / update_upstream_event.
    """

    source_type = "linked-events"

    def __init__(self, tenant: TenantConfig):
        self.tenant_id = tenant.id
        self.tenant_name = tenant.name
        self.base_url = tenant.base_url.strip().rstrip("/")
        self.source_config: Dict[str, Any] = dict(tenant.source_config or {})
        self.language = str(self.source_config.get("language") or "fi")
        self._last_successful_sync: Optional[datetime] = None
        self._last_error: Optional[str] = None
        self._is_online = False
        self._client = self._build_client()

    def _build_client(self) -> LinkedEventsClient:
        return LinkedEventsClient(
            base_url=self.base_url,
            publisher=str(self.source_config.get("publisher") or ""),
            api_key=str(self.source_config.get("api_key") or ""),
            data_source=str(self.source_config.get("data_source") or "sieve"),
            language=self.language,
            api_key_header=str(self.source_config.get("api_key_header") or "apikey"),
        )

    def matches_tenant(self, tenant: TenantConfig) -> bool:
        return (
            tenant.source_type == "linked-events"
            and self.base_url == tenant.base_url.strip().rstrip("/")
            and self.tenant_name == tenant.name
            and self.source_config == dict(tenant.source_config or {})
        )

    async def fetch_events(self) -> Tuple[List[EventDetail], Optional[List[Any]]]:
        today = datetime.now(HELSINKI_TZ).date().isoformat()
        try:
            raw_items = await self._client.list_events(start=today)
            normalized: List[EventDetail] = []
            for raw in raw_items:
                try:
                    normalized.append(raw_to_event_detail(raw, self.language))
                except Exception as exc:
                    logger.warning("Skipping malformed linked-events item (tenant=%s): %s", self.tenant_id, type(exc).__name__)
            normalized.sort(key=lambda x: x.start_time)
            self._is_online = True
            self._last_successful_sync = datetime.now()
            self._last_error = None
            return normalized, raw_items
        except Exception as exc:
            self._is_online = False
            self._last_error = redact_error(exc)
            logger.error("Error fetching linked-events for tenant=%s: %s", self.tenant_id, type(exc).__name__)
            raise

    def prepare_body(self, event: "LinkedEventWrite") -> Dict[str, Any]:
        """Builds the Linked Events body for this tenant's publisher and data source."""
        c = self._client
        return build_write_body(
            name=event.name,
            start_time=event.start_time.isoformat(),
            end_time=event.end_time.isoformat() if event.end_time else None,
            publisher=c.publisher,
            data_source=c.data_source,
            location_id=event.location_id,
            keyword_ids=event.keyword_ids or None,
            description=event.description,
            info_url=event.info_url,
            base_url=self.base_url,
            lang=self.language,
            local_id=event.local_id,
        )

    async def create_upstream_event(self, body: Dict[str, Any]) -> Dict[str, Any]:
        if not (
            self.source_config.get("_human_credential_bound")
            and self.source_config.get("api_key")
        ):
            raise PermissionError(
                "Linked Events sending requires a signed-in human user's saved API key."
            )
        return await self._client.create_event(body)

    async def update_upstream_event(self, event_id: str, body: Dict[str, Any]) -> Dict[str, Any]:
        if not (
            self.source_config.get("_human_credential_bound")
            and self.source_config.get("api_key")
        ):
            raise PermissionError(
                "Linked Events sending requires a signed-in human user's saved API key."
            )
        return await self._client.update_event(event_id, body)

    async def fetch_main_groups(self) -> List[Dict[str, str]]:
        return []

    async def test_connection(self) -> Dict[str, Any]:
        try:
            items = await self._client.list_events()
            return {"ok": True, "source_type": self.source_type, "count": len(items)}
        except Exception as exc:
            return {"ok": False, "source_type": self.source_type, "error": redact_error(exc)}

    def get_health(self) -> Dict[str, Any]:
        return {
            "source_type": self.source_type,
            "online": self._is_online,
            "last_successful_sync": self._last_successful_sync.isoformat() if self._last_successful_sync else None,
            "last_error": self._last_error,
        }


def _char_str_to_utf16_hex(text: str) -> str:
    """Replicates Townbase/Bubster `convertCharStrToUnicodeCodePointsInHex` for SHA-256 challenge auth."""
    parts: List[str] = []
    for ch in text:
        code = ord(ch)
        if code <= 0xFFFF:
            parts.append(format(code, "x"))
        else:
            adjusted = code - 0x10000
            high = 0xD800 | (adjusted >> 10)
            low = 0xDC00 | (adjusted & 0x3FF)
            parts.append(f"{format(high, 'x')} {format(low, 'x')} ")
    return "".join(parts)


class MenoinfoAdapter(EventSourceAdapter):
    """
    Read/Write adapter for Townbase / Eventz.today portals (e.g. hame.menoinfo.fi).
    - Read: fetches single-organization events via `/api/page/{organizer_id}/children-pages`
      (or resolves `organizer_id` via `/api/search/internal-content-fetch?q=...`).
    - Write: authenticates via Townbase SHA-256 challenge-response (`/api/user/challenge` +
      `/api/user/login`) and creates events via `POST /api/page`.
    """

    source_type = "menoinfo"
    supports_write = True

    def __init__(self, tenant: TenantConfig):
        self.tenant_id = tenant.id
        self.tenant_name = tenant.name
        self.source_type_configured = tenant.source_type
        self.base_url = tenant.base_url.strip().rstrip("/")
        self.mock_mode = tenant.mock_mode or "auto"
        self.source_config: Dict[str, Any] = dict(tenant.source_config or {})
        self.lang = str(self.source_config.get("lang") or "fi").strip()
        self.country = str(self.source_config.get("country") or "FI").strip()
        self.organizer_id: Optional[str] = (str(self.source_config.get("organizer_id")).strip() if self.source_config.get("organizer_id") else None)
        self.organizer_name: Optional[str] = (str(self.source_config.get("organizer_name")).strip() if self.source_config.get("organizer_name") else None)
        self.email: str = str(self.source_config.get("email") or "").strip()
        self.password: str = str(self.source_config.get("password") or "")
        self.default_save_as_draft: bool = bool(self.source_config.get("save_as_draft", True))
        self._last_successful_sync: Optional[datetime] = None
        self._last_error: Optional[str] = None
        self._is_online = False

    def matches_tenant(self, tenant: TenantConfig) -> bool:
        return (
            tenant.source_type in ("menoinfo", "townbase")
            and self.source_type_configured == tenant.source_type
            and self.base_url == tenant.base_url.strip().rstrip("/")
            and self.mock_mode == (tenant.mock_mode or "auto")
            and self.tenant_name == tenant.name
            and self.source_config == (tenant.source_config or {})
        )

    @property
    def api_base(self) -> str:
        if self.base_url.endswith("/api"):
            return self.base_url
        return f"{self.base_url}/api"

    @property
    def frontend_base(self) -> str:
        if self.base_url.endswith("/api"):
            return self.base_url[:-4]
        return self.base_url

    @property
    def is_configured(self) -> bool:
        return bool(self.base_url and (self.organizer_id or self.organizer_name))

    @property
    def is_write_configured(self) -> bool:
        return bool(
            self.base_url
            and self.email
            and self.password
            and self.source_config.get("_human_credential_bound")
        )

    def _query_params(self, extra: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        params: Dict[str, Any] = {"lang": self.lang, "country": self.country}
        if extra:
            params.update(extra)
        return params

    async def _resolve_organizer_id(self, client: httpx.AsyncClient) -> str:
        if self.organizer_id:
            return self.organizer_id
        if not self.organizer_name:
            raise ValueError("Menoinfo source_config requires 'organizer_id' or 'organizer_name'.")
        res = await client.get(
            f"{self.api_base}/search/internal-content-fetch",
            params=self._query_params({"q": self.organizer_name}),
        )
        res.raise_for_status()
        pages = res.json().get("pages", [])
        for p in pages:
            if isinstance(p, dict) and p.get("pageType") == "organizer" and p.get("_id"):
                self.organizer_id = str(p["_id"])
                return self.organizer_id
        raise ValueError(f"Could not resolve Townbase organizer page for '{self.organizer_name}'.")

    async def fetch_events(self) -> Tuple[List[EventDetail], Optional[List[Any]]]:
        if self.mock_mode == "always" or (self.mock_mode == "auto" and not self.is_configured):
            logger.info("Using simulated menoinfo event feed (mock mode) for tenant=%s", self.tenant_id)
            self._is_online = True
            self._last_successful_sync = datetime.now()
            events = self._generate_mock_events()
            return events, [e.model_dump() for e in events]

        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                org_id = await self._resolve_organizer_id(client)
                res = await client.get(
                    f"{self.api_base}/page/{org_id}/children-pages",
                    params=self._query_params(),
                )
                res.raise_for_status()
                payload = res.json()

            pages = payload.get("pages", []) if isinstance(payload, dict) else []
            raw_events = [p for p in pages if isinstance(p, dict) and p.get("pageType") == "event"]
            normalized: List[EventDetail] = []
            for item in raw_events:
                try:
                    normalized.append(self._normalize_item(item))
                except Exception as exc:
                    logger.warning("Skipping malformed Menoinfo event ID=%s (tenant=%s): %s", item.get("_id", "?"), self.tenant_id, exc)

            normalized.sort(key=lambda x: x.start_time)
            self._is_online = True
            self._last_successful_sync = datetime.now()
            self._last_error = None
            return normalized, raw_events
        except Exception as exc:
            self._is_online = False
            self._last_error = str(exc)
            logger.error("Error fetching Menoinfo events for tenant=%s: %s", self.tenant_id, exc)
            if self.mock_mode == "auto":
                events = self._generate_mock_events()
                return events, [e.model_dump() for e in events]
            raise

    def _normalize_item(self, item: Dict[str, Any]) -> EventDetail:
        ev_id = str(item.get("_id") or item.get("id") or "")
        alt_lang = (item.get("alt") or {}).get(self.lang, {}) if isinstance(item.get("alt"), dict) else {}
        title = str(item.get("name") or alt_lang.get("name") or "Tapahtuma")

        ev_meta = item.get("event") if isinstance(item.get("event"), dict) else {}
        dates_list = ev_meta.get("dates") if isinstance(ev_meta.get("dates"), list) else []
        first_date = dates_list[0] if dates_list and isinstance(dates_list[0], dict) else {}

        start_raw = str(first_date.get("start") or ev_meta.get("start") or item.get("defaultStartDate") or datetime.now(HELSINKI_TZ).isoformat())
        end_raw = first_date.get("end") or ev_meta.get("end") or item.get("defaultEndDate")

        start_dt = datetime.fromisoformat(start_raw.replace("Z", "+00:00")).astimezone(HELSINKI_TZ)
        end_dt = datetime.fromisoformat(str(end_raw).replace("Z", "+00:00")).astimezone(HELSINKI_TZ) if end_raw else None

        desc_html = item.get("descriptionLong") or alt_lang.get("descriptionLong") or item.get("descriptionShort") or alt_lang.get("descriptionShort") or ""
        desc_clean = clean_html_text(str(desc_html))
        short_desc = item.get("descriptionShort") or alt_lang.get("descriptionShort") or ""
        short_body = str(short_desc).strip() if short_desc else (desc_clean[:180] + ("..." if len(desc_clean) > 180 else ""))

        locations = item.get("locations") if isinstance(item.get("locations"), list) else []
        loc0 = locations[0] if locations and isinstance(locations[0], dict) else {}
        loc_alt = (loc0.get("alt") or {}).get(self.lang, {}) if isinstance(loc0.get("alt"), dict) else {}
        address = loc0.get("address") or loc_alt.get("address")
        venue = str(address).split(",")[0].strip() if address else str(item.get("ownerName") or self.tenant_name)

        global_cats = item.get("globalContentCategories") if isinstance(item.get("globalContentCategories"), list) else []
        raw_cats = item.get("categories") if isinstance(item.get("categories"), list) else []
        categories = [str(c) for c in (global_cats or raw_cats)] or ["Yleinen"]
        category = categories[0]

        links = item.get("links") if isinstance(item.get("links"), list) else []
        link_url = None
        if links and isinstance(links[0], dict) and links[0].get("url"):
            link_url = str(links[0]["url"])
        elif ev_id and self.frontend_base:
            link_url = f"{self.frontend_base}/{self.lang}-{self.country}/event/{ev_id}"

        date_disp = format_date_display(start_dt)
        time_disp = format_time_display(start_dt, end_dt)

        return EventDetail(
            id=ev_id or f"menoinfo-{int(start_dt.timestamp())}",
            series_id=str(item.get("owner_id")) if item.get("owner_id") else None,
            title=title,
            start_time=start_dt.isoformat(),
            end_time=end_dt.isoformat() if end_dt else None,
            date_display=date_disp,
            time_display=time_disp,
            venue=venue,
            venue_address=str(address) if address else None,
            category=category,
            categories=categories,
            link_url=link_url,
            description_raw_html=str(desc_html) if desc_html else None,
            description_clean=desc_clean,
            slide_snippets=SlideSnippets(
                headline=title,
                time_and_venue=f"{date_disp} {time_disp} — {venue}",
                short_body=short_body,
                contact_line=str(item.get("email")) if item.get("email") else None,
                full_slide_block=f"{title}\n{date_disp} {time_disp} | {venue}\n\n{short_body}".strip(),
            ),
            rooms=[RoomReservation(room_id=str(loc0.get("location_id") or "0"), name=venue, public_name=venue, address=str(address) if address else None, is_primary=True)],
            modified_at=str(item.get("modificationDate")) if item.get("modificationDate") else None,
        )

    async def _login(self, client: httpx.AsyncClient) -> None:
        if not self.email or not self.password:
            raise ValueError("Menoinfo credentials (email, password) are not configured.")

        ch_res = await client.get(f"{self.api_base}/user/challenge", params=self._query_params())
        ch_res.raise_for_status()
        challenge = str((ch_res.json() or {}).get("challenge") or "")
        if not challenge:
            raise RuntimeError("Menoinfo challenge endpoint did not return a challenge.")

        pw_hex = _char_str_to_utf16_hex(self.password)
        pw_hash = hashlib.sha256(pw_hex.encode("utf-8")).hexdigest().upper()
        combined = f"{pw_hash}{challenge.upper()}"
        response_hash = hashlib.sha256(combined.encode("utf-8")).hexdigest().upper()

        login_res = await client.post(
            f"{self.api_base}/user/login",
            params=self._query_params(),
            json={"email": self.email, "challenge": challenge, "response": response_hash},
        )
        login_res.raise_for_status()

    def build_create_payload(self, payload: EventCreateRequest) -> Dict[str, Any]:
        start_dt = datetime.fromisoformat(payload.start_time.replace("Z", "+00:00"))
        if start_dt.tzinfo is None:
            start_dt = start_dt.replace(tzinfo=HELSINKI_TZ)
        start_utc = start_dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")

        end_utc = None
        if payload.end_time:
            end_dt = datetime.fromisoformat(payload.end_time.replace("Z", "+00:00"))
            if end_dt.tzinfo is None:
                end_dt = end_dt.replace(tzinfo=HELSINKI_TZ)
            end_utc = end_dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")

        desc_html = payload.description_html or (f"<p>{payload.short_description}</p>" if payload.short_description else f"<p>{payload.title}</p>")
        desc_short = payload.short_description or clean_html_text(desc_html)[:160]
        if bool(self.source_config.get("enforce_draft_only")):
            save_as_draft = True
        else:
            save_as_draft = self.default_save_as_draft if payload.save_as_draft is None else payload.save_as_draft

        default_cats = self.source_config.get("default_categories") or []
        default_cols = self.source_config.get("default_collections") or []
        categories = payload.categories or [str(c) for c in default_cats]
        collections = payload.collections or [str(c) for c in default_cols]

        address_str = payload.venue_address or payload.venue or ""
        locations: List[Dict[str, Any]] = []
        if address_str:
            loc_entry: Dict[str, Any] = {
                "address": address_str,
                "country": self.country,
                "alt": {self.lang: {"address": address_str}},
            }
            if payload.lat is not None and payload.lng is not None:
                loc_entry["lat"] = payload.lat
                loc_entry["lng"] = payload.lng
            locations.append(loc_entry)

        event_obj: Dict[str, Any] = {
            "datesType": "individual-dates",
            "dates": [{"start": start_utc, **({"end": end_utc} if end_utc else {}), "isSoldOut": False}],
            "start": start_utc,
        }
        if end_utc:
            event_obj["end"] = end_utc

        body: Dict[str, Any] = {
            "pageType": "event",
            "inLanguage": self.lang,
            "languages": [self.lang],
            "currentInputLang": self.lang,
            "saveAsDraft": save_as_draft,
            "alt": {
                self.lang: {
                    "name": payload.title,
                    "descriptionLong": desc_html,
                    "descriptionShort": desc_short,
                }
            },
            "categories": categories,
            "collections": collections,
            "hashtags": payload.hashtags,
            "hasLocation": bool(locations),
            "locations": locations,
            "event": event_obj,
        }
        if payload.email:
            body["email"] = payload.email
        if payload.link_url:
            body["links"] = [{"name": payload.title, "url": payload.link_url}]
        return body

    async def create_event(self, payload: EventCreateRequest) -> EventCreateResult:
        if not bool(self.source_config.get("_human_credential_bound")):
            raise PermissionError(
                "Menoinfo sending requires a signed-in human user's saved credentials."
            )
        if bool(self.source_config.get("enforce_draft_only")):
            save_as_draft = True
        else:
            save_as_draft = self.default_save_as_draft if payload.save_as_draft is None else payload.save_as_draft
        if self.mock_mode == "always" or (self.mock_mode == "auto" and not self.is_write_configured):
            mock_id = f"menoinfo-mock-{int(time.time())}"
            return EventCreateResult(
                ok=True,
                tenant_id=self.tenant_id,
                external_id=mock_id,
                external_url=f"{self.frontend_base}/{self.lang}-{self.country}/event/{mock_id}" if self.frontend_base else None,
                save_as_draft=save_as_draft,
                mock_mode=True,
                raw_response={"page": {"_id": mock_id, "pageType": "event", "saveAsDraft": save_as_draft}},
            )

        body = self.build_create_payload(payload)
        async with httpx.AsyncClient(timeout=20.0) as client:
            await self._login(client)
            res = await client.post(
                f"{self.api_base}/page",
                params=self._query_params(),
                json=body,
            )
            res.raise_for_status()
            data = res.json() if res.content else {}

        page_obj = data.get("page", {}) if isinstance(data, dict) else {}
        ext_id = str(page_obj.get("_id") or "") or None
        ext_url = f"{self.frontend_base}/{self.lang}-{self.country}/event/{ext_id}" if (ext_id and self.frontend_base) else None
        return EventCreateResult(
            ok=True,
            tenant_id=self.tenant_id,
            external_id=ext_id,
            external_url=ext_url,
            save_as_draft=save_as_draft,
            mock_mode=False,
            raw_response=data if isinstance(data, dict) else None,
        )

    async def fetch_main_groups(self) -> List[Dict[str, str]]:
        return [{"id": self.organizer_id or "1", "paaryhma": self.organizer_name or self.tenant_name}]

    async def test_connection(self) -> Dict[str, Any]:
        started = time.perf_counter()
        is_mock = self.mock_mode == "always" or (self.mock_mode == "auto" and not self.is_configured)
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
                "error": str(exc),
            }

    def get_health(self) -> Dict[str, Any]:
        return {
            "reachable": self._is_online,
            "last_successful_sync": self._last_successful_sync.isoformat() if self._last_successful_sync else None,
            "last_error": self._last_error,
            "mock_mode": self.mock_mode == "always" or (self.mock_mode == "auto" and not self.is_configured),
        }

    def _generate_mock_events(self) -> List[EventDetail]:
        now = datetime.now(HELSINKI_TZ).replace(hour=18, minute=0, second=0, microsecond=0) + timedelta(days=3)
        end = now + timedelta(hours=1, minutes=30)
        date_disp = format_date_display(now)
        time_disp = format_time_display(now, end)
        title = f"Menoinfo: Yhteislauluilta ({self.tenant_name})"
        body = "Tervetuloa yhteiseen tapahtumaan. Simuloitu Menoinfo/Townbase-syöte."
        return [
            EventDetail(
                id="menoinfo-mock-1",
                title=title,
                start_time=now.isoformat(),
                end_time=end.isoformat(),
                date_display=date_disp,
                time_display=time_disp,
                venue=self.tenant_name,
                venue_address=None,
                category="Musiikki",
                categories=["Musiikki"],
                link_url=None,
                description_raw_html=f"<p>{body}</p>",
                description_clean=body,
                slide_snippets=SlideSnippets(
                    headline=title,
                    time_and_venue=f"{date_disp} {time_disp} — {self.tenant_name}",
                    short_body=body,
                    contact_line=self.email or None,
                    full_slide_block=f"{title}\n{date_disp} {time_disp} | {self.tenant_name}\n\n{body}",
                ),
                rooms=[RoomReservation(room_id="1", name=self.tenant_name, public_name=self.tenant_name, is_primary=True)],
            )
        ]


class SieveAdapter(EventSourceAdapter):
    """
    Sieve's own events: a collection whose events were created inside Sieve (sieve_native_events table).
    No upstream: reads come from the table, writes go through native_events.py (parish routes and MCP).
    `collection_key` is the collection's storage key ('<tenant>' or '<tenant>/<source>'); it defaults to the
    tenant id, which is right for tenants without explicit sources.
    """

    source_type = SIEVE_SOURCE_TYPE
    supports_write = True

    def __init__(self, tenant: TenantConfig, collection_key: Optional[str] = None):
        self.tenant_id = tenant.id
        self.tenant_name = tenant.name
        self.collection_key = collection_key or tenant.id
        self._last_successful_sync: Optional[datetime] = None
        self._last_error: Optional[str] = None
        self._is_online = False

    def matches_tenant(self, tenant: TenantConfig) -> bool:
        return tenant.source_type == SIEVE_SOURCE_TYPE and tenant.id == self.tenant_id and tenant.name == self.tenant_name

    async def fetch_events(self) -> Tuple[List[EventDetail], Optional[List[Any]]]:
        events = await list_native_details(self.collection_key, self.tenant_name)
        self._is_online = True
        self._last_successful_sync = datetime.now()
        self._last_error = None
        return events, [e.model_dump() for e in events]

    async def fetch_main_groups(self) -> List[Dict[str, str]]:
        return [{"id": "1", "paaryhma": self.tenant_name}]

    async def test_connection(self) -> Dict[str, Any]:
        started = time.perf_counter()
        try:
            events, _ = await self.fetch_events()
            groups = await self.fetch_main_groups()
            return {
                "ok": True,
                "reachable": True,
                "mock_mode": False,
                "events_count": len(events),
                "main_groups_count": len(groups),
                "main_groups": groups,
                "sample_events": [e.title for e in events[:5]],
                "response_time_ms": round((time.perf_counter() - started) * 1000.0, 2),
                "error": None,
            }
        except Exception as exc:
            return {
                "ok": False,
                "reachable": False,
                "mock_mode": False,
                "events_count": 0,
                "main_groups_count": 0,
                "main_groups": [],
                "sample_events": [],
                "response_time_ms": round((time.perf_counter() - started) * 1000.0, 2),
                "error": redact_error(exc),
            }

    def get_health(self) -> Dict[str, Any]:
        return {
            "reachable": self._is_online,
            "last_successful_sync": self._last_successful_sync.isoformat() if self._last_successful_sync else None,
            "last_error": self._last_error,
            "configured": True,
            "mock_mode": False,
        }


ADAPTER_REGISTRY = {
    "katrina": KatrinaAdapter,
    "kirkon-tapahtumat": KirkonTapahtumatAdapter,
    "linked-events": LinkedEventsAdapter,
    "menoinfo": MenoinfoAdapter,
    "townbase": MenoinfoAdapter,
    "sieve": SieveAdapter,
}


def create_adapter(tenant: TenantConfig, collection_key: Optional[str] = None) -> EventSourceAdapter:
    """Adapter for a tenant view. `collection_key` (storage key of the collection) matters only for the
    sieve type, which keeps its events per collection; other adapters ignore it."""
    adapter_cls = ADAPTER_REGISTRY.get(tenant.source_type)
    if adapter_cls is None:
        raise ValueError(f"Unsupported event source_type: '{tenant.source_type}'")
    if adapter_cls is SieveAdapter:
        return SieveAdapter(tenant, collection_key)
    return adapter_cls(tenant)
