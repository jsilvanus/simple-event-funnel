"""
Personal-data projections for the MCP tools (see docs/mcp-personal-data.md).

An AI client of the MCP endpoint sees references (`member:XXXXXXXX`) and `self` instead of
names, emails and account ids, contact details in free text are masked, URLs lose their query
strings, and errors that the app did not write on purpose become one generic sentence.

Everything an MCP tool returns about people is built field by field in this module (or by the
small view helpers in mcp.py that call it). Do not spread a database row into a tool result.
"""

import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import unicodedata
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple
from urllib.parse import urlsplit

logger = logging.getLogger("simple-event-funnel.mcp")

APP_LABEL = "simple-event-funnel"
REFERENCE_LABEL = f"{APP_LABEL} mcp person reference v1"
SELF = "self"
CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

# Literal actor values that name no person. Only these pass through unchanged.
NON_PERSON_ACTORS = ("mcp", "legacy-admin", "parish-staff")

HIDDEN_MARKERS = ("[email hidden]", "[phone hidden]", "[id hidden]")
HIDDEN_REFUSAL = "text contains a hidden part; leave the field out or edit it in the web app"

# Key material for references. Same order as database._credential_cipher. Without it, a random key
# per process is used: references then change on restart and differ between workers.
_RANDOM_REFERENCE_KEY = secrets.token_bytes(32)


class OwnError(Exception):
    """An error message written on purpose by this app (validation or permission text). Shown masked."""


# --- Masking -----------------------------------------------------------------------------------

_UUID = r"[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}"
_ISO_DATE = r"\d{4}-\d{2}-\d{2}"
_FI_DATE = r"\d{1,2}\.\d{1,2}\.\d{4}"
_TIME_RANGE = r"\d{1,2}\.\d{2}\s*[-\u2013]\s*\d{1,2}\.\d{2}(?!\d)"
_FI_ID = r"(?<![\w])\d{6}[-+A-FU-Y]\d{3}[0-9A-Z](?![\w])"
_EMAIL = r"[\w.%+-]+@[\w-]+(?:\.[\w-]+)*\.[^\W\d_]{2,}"
_DIGIT = r"(?:[ ()\-.]*\d)"
_PHONE = (
    r"(?<![\w-])(?:\+" + _DIGIT + r"{7,15}|00" + _DIGIT + r"{5,13}"
    r"|\(0" + _DIGIT + r"{6,14}|0" + _DIGIT + r"{6,14})(?![\w-])"
)
_CONTACT = re.compile(
    rf"(?P<keep>{_UUID}|{_ISO_DATE}|{_FI_DATE}|{_TIME_RANGE})"
    rf"|(?P<id>{_FI_ID})"
    rf"|(?P<email>{_EMAIL})"
    rf"|(?P<phone>{_PHONE})"
)
_URL = re.compile(r"https?://[^\s'\"<>]+")


def mask_contacts(text: str) -> str:
    """
    Masks emails, phone numbers and Finnish personal identity codes in free text. UUIDs, ISO dates,
    d.m.yyyy dates and time ranges (hh.mm-hh.mm) are kept.
    """
    if not text:
        return text

    def _replace(match: "re.Match[str]") -> str:
        if match.group("keep") is not None:
            return match.group(0)
        if match.group("id") is not None:
            return "[id hidden]"
        if match.group("email") is not None:
            return "[email hidden]"
        return "[phone hidden]"

    return _CONTACT.sub(_replace, text)


def url_path_view(url: str) -> str:
    """scheme://host[:port]/path, without userinfo, query string or fragment."""
    try:
        parts = urlsplit(url)
        if not parts.scheme or not parts.hostname:
            return "[url hidden]"
        port = f":{parts.port}" if parts.port else ""
        return f"{parts.scheme}://{parts.hostname}{port}{parts.path}"
    except ValueError:
        return "[url hidden]"


def url_host_view(url: str) -> str:
    """scheme://host[:port] only. Used for webhook targets, whose paths can carry secrets."""
    try:
        parts = urlsplit(url)
        if not parts.scheme or not parts.hostname:
            return "[url hidden]"
        port = f":{parts.port}" if parts.port else ""
        return f"{parts.scheme}://{parts.hostname}{port}"
    except ValueError:
        return "[url hidden]"


def mask_text(text: Any) -> Any:
    """Free text as it may be shown: URLs reduced to scheme, host and path, then contacts masked."""
    if not isinstance(text, str) or not text:
        return text
    stripped = _URL.sub(lambda m: url_path_view(m.group(0)), text)
    return mask_contacts(stripped)


def mask_deep(value: Any) -> Any:
    """mask_text applied to every string inside a JSON-like value."""
    if isinstance(value, dict):
        return {k: mask_deep(v) for k, v in value.items()}
    if isinstance(value, list):
        return [mask_deep(v) for v in value]
    if isinstance(value, str):
        return mask_text(value)
    return value


def has_hidden_marker(value: Any) -> bool:
    """True when any string in the value contains a mask. Writes like that would overwrite real data."""
    if isinstance(value, dict):
        return any(has_hidden_marker(v) for v in value.values())
    if isinstance(value, list):
        return any(has_hidden_marker(v) for v in value)
    if isinstance(value, str):
        return any(marker in value for marker in HIDDEN_MARKERS)
    return False


# --- References --------------------------------------------------------------------------------

def normalise_person(value: Any) -> str:
    """Trim, NFC, lower case and collapsed whitespace, so one person gives one reference."""
    text = unicodedata.normalize("NFC", str(value or "")).strip().lower()
    return " ".join(text.split())


def _reference_key() -> bytes:
    material = (
        os.getenv("PUBLISHING_CREDENTIALS_KEY", "").strip()
        or os.getenv("MENOINFO_CREDENTIALS_KEY", "").strip()
    )
    base = material.encode("utf-8") if material else _RANDOM_REFERENCE_KEY
    return hmac.new(base, REFERENCE_LABEL.encode("utf-8"), hashlib.sha256).digest()


def _crockford8(digest: bytes) -> str:
    bits = int.from_bytes(digest[:5], "big")  # first 40 bits
    return "".join(CROCKFORD[(bits >> (5 * (7 - i))) & 31] for i in range(8))


def person_reference(tenant_id: Optional[str], viewer: str, person: Any) -> str:
    """
    `member:` + 8 Crockford characters: the first 40 bits of HMAC-SHA-256 over
    [tenant, viewer, person]. Nothing is stored. Another viewer or tenant gets another reference.
    """
    payload = json.dumps(
        [tenant_id or "", viewer or "", normalise_person(person)],
        separators=(",", ":"),
        ensure_ascii=False,
    )
    digest = hmac.new(_reference_key(), payload.encode("utf-8"), hashlib.sha256).digest()
    return f"member:{_crockford8(digest)}"


def viewer_of(auth_ctx: Dict[str, Any]) -> str:
    """The caller's sub (legacy token: 'legacy-admin'), else 'mcp'."""
    return str(auth_ctx.get("sub") or "").strip() or "mcp"


def caller_identities(auth_ctx: Dict[str, Any]) -> List[str]:
    return [str(v) for v in (auth_ctx.get("email"), auth_ctx.get("sub")) if v]


def actor_view(
    value: Optional[str],
    tenant_id: str,
    viewer: str,
    identities: Iterable[str],
) -> Optional[str]:
    """
    `self` when the actor is the caller (email or sub, case-insensitive); the literal non-person
    actors as they are; otherwise a reference.
    """
    if value is None or str(value) == "":
        return None
    text = str(value)
    if text in NON_PERSON_ACTORS:
        return text
    mine = {normalise_person(i) for i in identities if i}
    if normalise_person(text) in mine:
        return SELF
    return person_reference(tenant_id, viewer, text)


# --- Views (allowlists) ------------------------------------------------------------------------

PUBLISH_LOG_FIELDS = (
    "id",
    "event_id",
    "target_id",
    "action",
    "status",
    "external_event_id",
    "external_url",
    "response_status",
    "error_message",
    "triggered_by",
    "created_at",
    "completed_at",
)


def publish_log_view(
    entry: Any,
    *,
    event_id: Optional[str],
    tenant_id: str,
    viewer: str,
    identities: Iterable[str],
    webhook_target_ids: Iterable[str] = (),
) -> Dict[str, Any]:
    """One publish log row. The payload is not shown: only whether there is one."""
    ids = list(identities)
    webhook_ids = set(webhook_target_ids)
    external = None
    if entry.external_url:
        external = url_host_view(entry.external_url) if entry.target_id in webhook_ids else url_path_view(entry.external_url)
    return {
        "id": entry.id,
        "event_id": event_id,
        "target_id": entry.target_id,
        "action": entry.action,
        "status": entry.status,
        "external_event_id": entry.external_event_id,
        "external_url": external,
        "response_status": entry.response_status,
        "error_message": mask_text(entry.error_message) if entry.error_message else None,
        "triggered_by": actor_view(entry.triggered_by, tenant_id, viewer, ids),
        "created_at": entry.created_at,
        "completed_at": entry.completed_at,
        "has_payload": bool(entry.payload_snapshot),
    }


# Config keys of publish targets that describe how to publish, not who. Anything else is counted, not shown.
TARGET_CONFIG_KEYS = (
    "enforce_draft_only",
    "default_location_id",
    "default_categories",
    "default_collections",
    "collections",
    "category_map",
    "lang",
    "country",
    "mock_mode",
    "publisher_id",
    "base_url",
    "url",
)
_TARGET_URL_KEYS = ("base_url", "url")


def target_config_view(config: Dict[str, Any]) -> Tuple[Dict[str, Any], int]:
    """(allowlisted config, number of keys hidden). Webhook and base URLs show scheme and host only."""
    shown: Dict[str, Any] = {}
    hidden = 0
    for key, value in (config or {}).items():
        if key not in TARGET_CONFIG_KEYS:
            hidden += 1
            continue
        if key in _TARGET_URL_KEYS and isinstance(value, str) and value:
            shown[key] = url_host_view(value)
        else:
            shown[key] = mask_deep(value)
    return shown, hidden


_PAYLOAD_DROP_KEY = re.compile(
    r"^(email|contact.*|owner.*|author.*|password|api_key|token.*)$",
    re.IGNORECASE,
)


def _string_leaves(value: Any, out: Set[str]) -> Set[str]:
    if isinstance(value, dict):
        for v in value.values():
            _string_leaves(v, out)
    elif isinstance(value, list):
        for v in value:
            _string_leaves(v, out)
    elif isinstance(value, str):
        out.add(value)
    return out


def scrub_payload(payload: Any, event_dump: Any) -> Any:
    """
    Dry-run payloads: keys that can name people or carry secrets are dropped at any depth. Strings
    that come unchanged from the published event stay; other strings get contacts masked.
    """
    public_strings = _string_leaves(event_dump, set())

    def _walk(value: Any) -> Any:
        if isinstance(value, dict):
            return {k: _walk(v) for k, v in value.items() if not _PAYLOAD_DROP_KEY.match(str(k))}
        if isinstance(value, list):
            return [_walk(v) for v in value]
        if isinstance(value, str):
            return value if value in public_strings else mask_contacts(value)
        return value

    return _walk(payload)


def linked_event_view(created: Any) -> Optional[Dict[str, Any]]:
    """The upstream Linked Events object, reduced to its identifiers and times."""
    if not isinstance(created, dict):
        return None
    return {
        "id": created.get("id"),
        "name": mask_deep(created.get("name")),
        "publication_status": created.get("publication_status"),
        "start_time": created.get("start_time"),
        "end_time": created.get("end_time"),
    }


# --- Errors ------------------------------------------------------------------------------------

def _status_of(exc: BaseException) -> Optional[int]:
    for candidate in (
        getattr(exc, "status_code", None),
        getattr(exc, "status", None),
        getattr(getattr(exc, "response", None), "status_code", None),
    ):
        if isinstance(candidate, int):
            return candidate
    return None


def generic_error_text(exc: BaseException) -> str:
    """
    One generic sentence with the exception class and the HTTP status when there is one. The
    original text is not returned; it is logged here without personal data.
    """
    status = _status_of(exc)
    logger.warning("MCP tool failure: %s status=%s", type(exc).__name__, status)
    status_part = f" (HTTP {status})" if status is not None else ""
    return f"An unexpected error occurred: {type(exc).__name__}{status_part}. Details were logged on the server."


def tool_failure_message(prefix: str, exc: BaseException) -> str:
    """'<prefix>: ...' with an own message masked, or the generic sentence for anything else."""
    if isinstance(exc, OwnError):
        return f"{prefix}: {mask_text(str(exc))}"
    return f"{prefix}: {generic_error_text(exc)}"


# --- Sync and health ---------------------------------------------------------------------------

SYNC_STATUS_FIELDS = ("tenant_id", "backend", "connected", "last_sync", "status", "item_count")


def sync_status_view(info: Dict[str, Any]) -> Dict[str, Any]:
    out = {k: info.get(k) for k in SYNC_STATUS_FIELDS if k in info}
    if info.get("error"):
        out["error"] = mask_text(str(info.get("error")))
    return out


def sync_result_view(result: Dict[str, Any]) -> Dict[str, Any]:
    out = {k: result[k] for k in ("status", "events_count", "synced_at", "backend", "tenant_id") if k in result}
    sources = []
    for src in result.get("sources") or []:
        if not isinstance(src, dict):
            continue
        item = {k: src[k] for k in ("id", "type", "ok", "events_count") if k in src}
        if src.get("error"):
            item["error"] = mask_text(str(src.get("error")))
        sources.append(item)
    out["sources"] = sources
    return out


def upstream_health_view(health: Dict[str, Any]) -> Dict[str, Any]:
    out = {k: health[k] for k in ("reachable", "last_successful_sync", "configured", "mock_mode") if k in health}
    if health.get("last_error"):
        out["last_error"] = mask_text(str(health.get("last_error")))
    return out
