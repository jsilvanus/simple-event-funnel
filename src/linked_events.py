"""
Client for any Linked Events instance (Helsinki's linkedevents API and forks such as
Tavastia Events). Per-tenant: each tenant supplies its own base URL, publisher (organisation)
id, data source and API key. Nothing here is specific to one instance.

Read:  GET {base}/event/?publisher=<id>&include=location,keywords   (paged via meta.next)
Write: POST {base}/event/  and  PUT {base}/event/<id>/              (API key in a header)
"""
from __future__ import annotations

import logging
from datetime import datetime
from typing import Any, AsyncIterator, Dict, List, Optional

import httpx
from pydantic import BaseModel, Field

from .models import EventDetail, SlideSnippets
from .normalizer import clean_html_text, format_date_display, format_time_display

logger = logging.getLogger("simple-event-funnel.linked_events")

DEFAULT_LANGUAGE = "fi"
DEFAULT_API_KEY_HEADER = "apikey"
PAGE_SIZE = 100
MAX_PAGES = 50  # hard stop so a misbehaving upstream cannot loop forever


class LinkedEventsError(Exception):
    """Upstream rejected a request or returned an unexpected payload."""


def _localised(value: Any, lang: str) -> str:
    """Linked Events stores text as {"fi": ..., "en": ..., "sv": ...}; pick one language with fallback."""
    if isinstance(value, dict):
        return str(value.get(lang) or next((v for v in value.values() if v), "") or "")
    if value is None:
        return ""
    return str(value)


def _id_from_ref(ref: Any) -> Optional[str]:
    """Extracts the trailing id from a {"@id": "https://.../place/tprek:123/"} reference or a plain id."""
    if isinstance(ref, dict):
        ref = ref.get("@id")
    if not ref:
        return None
    return str(ref).rstrip("/").rsplit("/", 1)[-1]


class LinkedEventsClient:
    def __init__(
        self,
        base_url: str,
        publisher: str,
        api_key: str = "",
        data_source: str = "sieve",
        language: str = DEFAULT_LANGUAGE,
        api_key_header: str = DEFAULT_API_KEY_HEADER,
        timeout: float = 10.0,
        transport: Optional[httpx.AsyncBaseTransport] = None,
    ):
        if not base_url or not publisher:
            raise ValueError("linked-events tenant needs base_url and source_config.publisher")
        self.base_url = base_url.strip().rstrip("/")
        self.publisher = publisher.strip()
        self.api_key = api_key.strip()
        self.data_source = data_source.strip() or "sieve"
        self.language = language.strip() or DEFAULT_LANGUAGE
        self.api_key_header = api_key_header.strip() or DEFAULT_API_KEY_HEADER
        self.timeout = timeout
        self._transport = transport

    # -- helpers -----------------------------------------------------------

    def _client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(timeout=self.timeout, transport=self._transport)

    def _headers(self, write: bool = False) -> Dict[str, str]:
        headers = {"Accept": "application/json"}
        if write:
            headers["Content-Type"] = "application/json"
        if self.api_key:
            headers[self.api_key_header] = self.api_key
        return headers

    @staticmethod
    def _check(res: httpx.Response, action: str) -> None:
        if res.status_code >= 400:
            # Never echo the request headers; the response body is upstream text and is trimmed.
            raise LinkedEventsError(f"{action} failed: HTTP {res.status_code} {res.text[:200]}")

    # -- read --------------------------------------------------------------

    async def iter_events(self, start: Optional[str] = None) -> AsyncIterator[Dict[str, Any]]:
        """Yields every raw event of this publisher, following meta.next. `start` is an ISO date filter."""
        params: Dict[str, Any] = {
            "publisher": self.publisher,
            "include": "location,keywords",
            "page_size": PAGE_SIZE,
        }
        if start:
            params["start"] = start
        url: Optional[str] = f"{self.base_url}/event/"
        pages = 0
        async with self._client() as client:
            while url and pages < MAX_PAGES:
                res = await client.get(url, headers=self._headers(), params=params if pages == 0 else None)
                self._check(res, "list events")
                payload = res.json()
                data = payload.get("data")
                if not isinstance(data, list):
                    raise LinkedEventsError("list events: payload has no 'data' list")
                for item in data:
                    if isinstance(item, dict):
                        yield item
                url = (payload.get("meta") or {}).get("next")
                pages += 1

    async def list_events(self, start: Optional[str] = None) -> List[Dict[str, Any]]:
        return [item async for item in self.iter_events(start)]

    # -- write -------------------------------------------------------------

    async def create_event(self, body: Dict[str, Any]) -> Dict[str, Any]:
        async with self._client() as client:
            res = await client.post(f"{self.base_url}/event/", headers=self._headers(write=True), json=body)
        self._check(res, "create event")
        return res.json()

    async def update_event(self, event_id: str, body: Dict[str, Any]) -> Dict[str, Any]:
        async with self._client() as client:
            res = await client.put(f"{self.base_url}/event/{event_id}/", headers=self._headers(write=True), json=body)
        self._check(res, "update event")
        return res.json()


def raw_to_event_detail(raw: Dict[str, Any], lang: str = DEFAULT_LANGUAGE) -> EventDetail:
    """Maps one Linked Events event object to Sieve's EventDetail."""
    start_dt = datetime.fromisoformat(str(raw["start_time"]).replace("Z", "+00:00"))
    end_raw = raw.get("end_time")
    end_dt = datetime.fromisoformat(str(end_raw).replace("Z", "+00:00")) if end_raw else None

    location = raw.get("location") if isinstance(raw.get("location"), dict) else {}
    venue = _localised(location.get("name"), lang) or ""
    address = _localised(location.get("street_address"), lang) or None

    title = _localised(raw.get("name"), lang) or "Tapahtuma"
    desc_html = _localised(raw.get("description"), lang) or None
    desc_clean = clean_html_text(desc_html)
    date_display = format_date_display(start_dt)
    time_display = format_time_display(start_dt, end_dt)
    keywords = [_localised((k or {}).get("name"), lang) for k in raw.get("keywords", []) if isinstance(k, dict)]
    keywords = [k for k in keywords if k]
    category = keywords[0] if keywords else "Tapahtuma"

    snippets = SlideSnippets(
        headline=title,
        time_and_venue=f"{date_display}, {time_display}" + (f", {venue}" if venue else ""),
        short_body=desc_clean[:200],
        contact_line=None,
        full_slide_block=f"{title}\n{date_display} {time_display}\n{venue}".strip(),
    )
    info = raw.get("info_url")
    link = _localised(info, lang) if isinstance(info, dict) else (info or None)

    return EventDetail(
        id=str(raw.get("id")),
        series_id=_id_from_ref(raw.get("super_event")) if raw.get("super_event") else None,
        title=title,
        start_time=start_dt.isoformat(),
        end_time=end_dt.isoformat() if end_dt else None,
        date_display=date_display,
        time_display=time_display,
        venue=venue,
        venue_address=address,
        category=category,
        categories=keywords,
        link_url=link or None,
        description_raw_html=desc_html,
        description_clean=desc_clean,
        slide_snippets=snippets,
        rooms=[],
        modified_at=raw.get("last_modified_time"),
    )


def build_write_body(
    *,
    name: str,
    start_time: str,
    end_time: Optional[str],
    publisher: str,
    data_source: str,
    location_id: Optional[str] = None,
    keyword_ids: Optional[List[str]] = None,
    description: Optional[str] = None,
    info_url: Optional[str] = None,
    base_url: str = "",
    lang: str = DEFAULT_LANGUAGE,
    local_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Builds a Linked Events event body. Ids are references relative to base_url."""
    body: Dict[str, Any] = {
        "data_source": data_source,
        "publisher": publisher,
        "name": {lang: name},
        "start_time": start_time,
        "end_time": end_time,
        "event_status": "EventScheduled",
        "in_language": [{"@id": f"{base_url}/language/{lang}/"}] if base_url else [],
    }
    if local_id:
        body["id"] = f"{data_source}:{local_id}"
    if location_id and base_url:
        body["location"] = {"@id": f"{base_url}/place/{location_id}/"}
    if keyword_ids and base_url:
        body["keywords"] = [{"@id": f"{base_url}/keyword/{k}/"} for k in keyword_ids]
    if description:
        body["description"] = {lang: description}
    if info_url:
        body["info_url"] = {lang: info_url}
    return body


class LinkedEventWrite(BaseModel):
    """Request body for creating or updating an event on the tenant's Linked Events instance."""
    name: str = Field(..., min_length=1, max_length=200)
    start_time: datetime
    end_time: Optional[datetime] = None
    description: Optional[str] = Field(None, max_length=5000)
    info_url: Optional[str] = Field(None, max_length=500, pattern=r"^https?://")
    location_id: Optional[str] = Field(None, pattern=r"^[A-Za-z0-9:_.-]{1,100}$")
    keyword_ids: List[str] = Field(default_factory=list, max_length=20)
    local_id: Optional[str] = Field(None, pattern=r"^[A-Za-z0-9_.-]{1,100}$",
                                    description="Sieve-side id; used as data_source:local_id on create")
