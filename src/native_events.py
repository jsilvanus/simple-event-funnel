"""Sieve-native events: events a parish creates inside Sieve (collection type 'sieve').

Shared by the parish REST routes (parish_api.py) and the MCP write tools (mcp.py), so both apply the same
validation, the same storage and the same cache invalidation. A native collection is a normal collection:
it has its own storage key, its own event ids ('sieve-<uuid4 hex>') and is never merged with other sources.

Writes are soft deletes in `sieve_native_events`. After every write the collection's cached events are
dropped (database cache and any registered in-memory caches), so the next read rebuilds them from the table.

Callers pass the collection's storage key (sources.storage_key) and the source type; this module does not
import sources.py, which imports the adapter registry and would make an import cycle.
"""

import html
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional
from zoneinfo import ZoneInfo

from .database import db_manager
from .models import EventDetail, NativeEventRecord, RoomReservation, SlideSnippets
from .normalizer import format_date_display, format_time_display

SIEVE_SOURCE_TYPE = "sieve"
NATIVE_ID_PREFIX = "sieve-"
DEFAULT_CATEGORY = "Yleinen"
HELSINKI_TZ = ZoneInfo("Europe/Helsinki")

# Field limits, enforced here for REST and MCP alike (the request models repeat them for the OpenAPI schema).
MAX_TITLE = 300
MAX_DESCRIPTION = 5000
MAX_VENUE = 200
MAX_VENUE_ADDRESS = 300
MAX_CATEGORY = 100
MAX_URL = 2000

_invalidators: List[Callable[[str], None]] = []
_FIELDS = ("title", "start_time", "end_time", "description", "venue", "venue_address", "category", "url")


class NativeEventError(Exception):
    """A rejected write or a missing native event. `status_code` is the HTTP status to answer with."""

    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


def register_invalidator(fn: Callable[[str], None]) -> None:
    """Registers an in-memory cache to drop for a collection key after a write (called by main.py)."""
    _invalidators.append(fn)


def require_sieve_collection(source_type: str) -> None:
    if source_type != SIEVE_SOURCE_TYPE:
        raise NativeEventError(400, "Events can only be created, edited or deleted in a Sieve (own events) collection.")


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse_time(value: str, field: str) -> datetime:
    try:
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except (ValueError, AttributeError):
        raise NativeEventError(400, f"'{field}' must be an ISO 8601 datetime.")
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=HELSINKI_TZ)
    return dt.astimezone(HELSINKI_TZ)


def _text(value: Any, field: str, limit: int) -> Optional[str]:
    if value is None:
        return None
    text = str(value).strip()
    if len(text) > limit:
        raise NativeEventError(400, f"'{field}' must be at most {limit} characters.")
    return text or None


def validate_fields(changes: Dict[str, Any], existing: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Validates and normalizes event fields. `changes` holds only the fields the caller set; `existing` is the
    stored data when editing (create passes None and must provide title and start_time).

    Returns the complete data dict that is stored: title, start_time and end_time as Helsinki ISO strings,
    description (plain text), venue, venue_address, category, url (None when empty)."""
    base = dict(existing or {})
    merged = {**base, **{k: v for k, v in changes.items() if k in _FIELDS}}

    title = _text(merged.get("title"), "title", MAX_TITLE)
    if not title:
        raise NativeEventError(400, "'title' is required.")
    if merged.get("start_time") in (None, ""):
        raise NativeEventError(400, "'start_time' is required.")
    start = _parse_time(str(merged["start_time"]), "start_time")
    end: Optional[datetime] = None
    if merged.get("end_time") not in (None, ""):
        end = _parse_time(str(merged["end_time"]), "end_time")
        if end < start:
            raise NativeEventError(400, "'end_time' must not be before 'start_time'.")

    url = _text(merged.get("url"), "url", MAX_URL)
    if url is not None and not url.lower().startswith(("http://", "https://")):
        raise NativeEventError(400, "'url' must start with http:// or https://.")

    return {
        "title": title,
        "start_time": start.isoformat(),
        "end_time": end.isoformat() if end else None,
        "description": _text(merged.get("description"), "description", MAX_DESCRIPTION),
        "venue": _text(merged.get("venue"), "venue", MAX_VENUE),
        "venue_address": _text(merged.get("venue_address"), "venue_address", MAX_VENUE_ADDRESS),
        "category": _text(merged.get("category"), "category", MAX_CATEGORY),
        "url": url,
    }


def _require_durable_store() -> None:
    """Sieve-authored events must not live only in memory: refuse writes without PostgreSQL, the same guard
    as publish audit logs (database.add_publish_log), unless the ephemeral flag is set (tests)."""
    if not (db_manager.is_connected and db_manager.pool) and not db_manager.allow_ephemeral_publish_audit:
        raise NativeEventError(503, "Sieve-omien tapahtumien tallennus vaatii PostgreSQL-tietokannan.")


async def _invalidate(collection_key: str) -> None:
    await db_manager.clear_events(collection_key)
    for fn in _invalidators:
        fn(collection_key)


async def create_native_event(collection_key: str, fields: Dict[str, Any], actor: str) -> NativeEventRecord:
    data = validate_fields(fields, None)
    _require_durable_store()
    now = _now_iso()
    record = NativeEventRecord(
        tenant_id=collection_key,
        event_id=f"{NATIVE_ID_PREFIX}{uuid.uuid4().hex}",
        data=data,
        created_by=actor,
        created_at=now,
        updated_at=now,
        deleted=False,
    )
    await db_manager.upsert_native_event(record)
    await _invalidate(collection_key)
    return record


async def update_native_event(collection_key: str, event_id: str, changes: Dict[str, Any], actor: str) -> NativeEventRecord:
    record = await get_native_event(collection_key, event_id)
    record.data = validate_fields(changes, record.data)
    _require_durable_store()
    record.updated_at = _now_iso()
    await db_manager.upsert_native_event(record)
    await _invalidate(collection_key)
    return record


async def delete_native_event(collection_key: str, event_id: str) -> None:
    await get_native_event(collection_key, event_id)  # 404 when missing or already deleted
    _require_durable_store()
    await db_manager.soft_delete_native_event(collection_key, event_id)
    await _invalidate(collection_key)


async def get_native_event(collection_key: str, event_id: str) -> NativeEventRecord:
    record = await db_manager.get_native_event(collection_key, event_id)
    if record is None or record.deleted:
        raise NativeEventError(404, f"Event '{event_id}' not found in this collection.")
    return record


def record_to_detail(record: NativeEventRecord, tenant_name: str) -> EventDetail:
    """The EventDetail shown for a native event, built the same way as the other adapters' events."""
    d = record.data
    start_dt = datetime.fromisoformat(d["start_time"])
    end_dt = datetime.fromisoformat(d["end_time"]) if d.get("end_time") else None
    title = d["title"]
    venue = d.get("venue") or tenant_name
    venue_address = d.get("venue_address")
    category = d.get("category") or DEFAULT_CATEGORY
    description = d.get("description") or ""
    date_disp = format_date_display(start_dt)
    time_disp = format_time_display(start_dt, end_dt)
    short_body = description[:180] + ("..." if len(description) > 180 else "")
    raw_html = ("<p>" + html.escape(description).replace("\n", "<br>") + "</p>") if description else None

    return EventDetail(
        id=record.event_id,
        title=title,
        start_time=start_dt.isoformat(),
        end_time=end_dt.isoformat() if end_dt else None,
        date_display=date_disp,
        time_display=time_disp,
        venue=venue,
        venue_address=venue_address,
        category=category,
        categories=[category],
        link_url=d.get("url"),
        description_raw_html=raw_html,
        description_clean=description,
        slide_snippets=SlideSnippets(
            headline=title,
            time_and_venue=f"{date_disp} {time_disp} — {venue}",
            short_body=short_body,
            contact_line=None,
            full_slide_block=f"{title}\n{date_disp} {time_disp} | {venue}\n\n{short_body}".strip(),
        ),
        rooms=[RoomReservation(room_id="0", name=venue, public_name=venue, address=venue_address, is_primary=True)],
        modified_at=record.updated_at,
    )


async def list_native_details(collection_key: str, tenant_name: str) -> List[EventDetail]:
    """All live native events of one collection, as EventDetail, sorted by start time."""
    records = await db_manager.list_native_events(collection_key)
    events = [record_to_detail(r, tenant_name) for r in records]
    events.sort(key=lambda e: e.start_time)
    return events
