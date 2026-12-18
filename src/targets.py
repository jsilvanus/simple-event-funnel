import hashlib
import logging
import re
import time
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

import httpx

from .adapters import _char_str_to_utf16_hex
from .models import EventDetail, EventTargetOverride, PublishState, PublishTargetConfig
from .normalizer import clean_html_text

logger = logging.getLogger("simple-event-funnel.targets")
HELSINKI_TZ = ZoneInfo("Europe/Helsinki")


def _to_utc_iso(iso_str: str) -> str:
    dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=HELSINKI_TZ)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def _merge_event_fields(
    event: EventDetail,
    override: Optional[EventTargetOverride],
    config: Dict[str, Any],
) -> Dict[str, Any]:
    """Computes effective event fields by applying target overrides on top of normalized EventDetail."""
    title = (override.title_override if override and override.title_override else None) or event.title
    desc_html = (
        (override.description_override if override and override.description_override else None)
        or event.description_raw_html
        or (f"<p>{event.description_clean}</p>" if event.description_clean else f"<p>{title}</p>")
    )
    short_desc = (
        (override.short_description_override if override and override.short_description_override else None)
        or event.slide_snippets.short_body
        or clean_html_text(desc_html)[:160]
    )
    venue = (override.venue_override if override and override.venue_override else None) or event.venue
    venue_address = event.venue_address or venue
    link_url = (override.link_url_override if override and override.link_url_override else None) or event.link_url
    image_url = override.image_url if override and override.image_url else None
    image_alt = (override.image_alt if override and override.image_alt else None) or title

    # Map source categories via target config.category_map if override doesn't specify categories
    cat_map = config.get("category_map") if isinstance(config.get("category_map"), dict) else {}
    mapped_cats: List[str] = []
    for src_cat in event.categories:
        mapped = cat_map.get(src_cat)
        if isinstance(mapped, list):
            mapped_cats.extend(str(x) for x in mapped if str(x))
        elif isinstance(mapped, str) and mapped:
            mapped_cats.append(mapped)

    default_cats = [str(c) for c in (config.get("default_categories") or []) if str(c)]
    default_cols = [str(c) for c in (config.get("default_collections") or []) if str(c)]
    categories = (override.target_categories if override and override.target_categories else None) or mapped_cats or default_cats
    collections = (override.target_collections if override and override.target_collections else None) or default_cols

    return {
        "title": title,
        "description_html": desc_html,
        "description_clean": clean_html_text(desc_html),
        "short_description": short_desc,
        "venue": venue,
        "venue_address": venue_address,
        "link_url": link_url,
        "image_url": image_url,
        "image_alt": image_alt,
        "categories": categories,
        "collections": collections,
        "extra_fields": (override.extra_fields if override else {}) or {},
    }


class PublishTargetAdapter(ABC):
    """Abstract interface for outbound event publishing targets (Townbase/Menoinfo, Linked Events, Webhook)."""

    target_type: str = "base"

    def __init__(self, target: PublishTargetConfig):
        self.target = target
        self.config = dict(target.config or {})
        self.credentials = dict(target.credentials or {})

    @property
    def enforce_draft_only(self) -> bool:
        return bool(self.config.get("enforce_draft_only"))

    def effective_publish_state(self, requested: PublishState) -> PublishState:
        return "draft" if self.enforce_draft_only else requested

    @abstractmethod
    def build_payload(
        self,
        event: EventDetail,
        override: Optional[EventTargetOverride],
        publish_state: PublishState,
    ) -> Dict[str, Any]:
        """Builds the target-specific JSON payload without sending it."""

    @abstractmethod
    async def test_connection(self) -> Dict[str, Any]:
        """Tests target connectivity and returns diagnostic info."""

    @abstractmethod
    async def publish_event(
        self,
        event: EventDetail,
        override: Optional[EventTargetOverride],
        existing_external_id: Optional[str],
        publish_state: PublishState,
    ) -> Dict[str, Any]:
        """Publishes or drafts an event on the target and returns external_event_id, external_url, response_status."""


class TownbaseTargetAdapter(PublishTargetAdapter):
    """Outbound publisher for Townbase / Menoinfo portals (e.g. https://hame.menoinfo.fi)."""

    target_type = "townbase"

    @property
    def base_url(self) -> str:
        url = str(self.config.get("base_url") or "https://hame.menoinfo.fi").strip().rstrip("/")
        url = re.sub(r"/[a-z]{2}-[A-Z]{2}$", "", url)
        return url

    @property
    def api_base(self) -> str:
        return self.base_url if self.base_url.endswith("/api") else f"{self.base_url}/api"

    @property
    def frontend_base(self) -> str:
        return self.base_url[:-4] if self.base_url.endswith("/api") else self.base_url

    @property
    def lang(self) -> str:
        return str(self.config.get("lang") or "fi").strip()

    @property
    def country(self) -> str:
        return str(self.config.get("country") or "FI").strip()

    def build_payload(
        self,
        event: EventDetail,
        override: Optional[EventTargetOverride],
        publish_state: PublishState,
    ) -> Dict[str, Any]:
        merged = _merge_event_fields(event, override, self.config)
        effective_state = self.effective_publish_state(publish_state)
        start_utc = _to_utc_iso(event.start_time)
        end_utc = _to_utc_iso(event.end_time) if event.end_time else None

        locations: List[Dict[str, Any]] = []
        if merged["venue_address"]:
            locations.append({
                "address": merged["venue_address"],
                "country": self.country,
                "alt": {self.lang: {"address": merged["venue_address"]}},
            })

        event_obj: Dict[str, Any] = {
            "datesType": "individual-dates",
            "locationsType": "physical" if locations else "online",
            "marketingAreaType": "none-area",
            "dates": [{"start": start_utc, **({"end": end_utc} if end_utc else {}), "isSoldOut": False}],
            "start": start_utc,
        }
        if end_utc:
            event_obj["end"] = end_utc

        body: Dict[str, Any] = {
            "pageType": "event",
            "privacy": "public",
            "hasPrice": False,
            "inLanguage": self.lang,
            "languages": [self.lang],
            "currentInputLang": self.lang,
            "saveAsDraft": (effective_state == "draft"),
            "alt": {
                self.lang: {
                    "name": merged["title"],
                    "descriptionLong": merged["description_html"],
                    "descriptionShort": merged["short_description"],
                }
            },
            "categories": merged["categories"],
            "collections": merged["collections"],
            "hashtags": merged["extra_fields"].get("hashtags", []),
            "hasLocation": bool(locations),
            "locations": locations,
            "event": event_obj,
        }
        owner_id = self.config.get("organizer_id") or self.config.get("owner_id")
        if owner_id:
            body["owner_id"] = str(owner_id)
        if merged["link_url"]:
            body["links"] = [{"name": merged["title"], "url": merged["link_url"]}]
        if merged["image_url"]:
            body["imageExternalUrl"] = merged["image_url"]
            body["imageAlt"] = merged["image_alt"]
        return body

    async def _login(self, client: httpx.AsyncClient) -> None:
        if not self.config.get("_human_credential_bound"):
            raise PermissionError(
                "Menoinfo sends must be bound to the signed-in user's saved credentials."
            )
        email = str(self.credentials.get("email") or "").strip()
        password = str(self.credentials.get("password") or "")
        if not email or not password:
            raise ValueError("Your Menoinfo user email and password must be saved before sending.")

        params = {"lang": self.lang, "country": self.country}
        headers = {"Origin": self.frontend_base, "Referer": f"{self.frontend_base}/"}
        ch_res = await client.get(f"{self.api_base}/user/challenge", params=params, headers=headers)
        if ch_res.status_code >= 400:
            raise RuntimeError(f"Townbase challenge failed (HTTP {ch_res.status_code}): {ch_res.text[:400]}")
        challenge = str((ch_res.json() or {}).get("challenge") or "")
        if not challenge:
            raise RuntimeError("Townbase challenge endpoint did not return a challenge.")

        pw_hex = _char_str_to_utf16_hex(password)
        pw_hash = hashlib.sha256(pw_hex.encode("utf-8")).hexdigest().upper()
        resp_hash = hashlib.sha256(f"{pw_hash}{challenge.upper()}".encode("utf-8")).hexdigest().upper()

        login_res = await client.post(
            f"{self.api_base}/user/login",
            params=params,
            headers=headers,
            json={"email": email, "challenge": challenge, "response": resp_hash},
        )
        if login_res.status_code >= 400:
            raise RuntimeError(f"Townbase login failed (HTTP {login_res.status_code}): {login_res.text[:400]}")

    async def test_connection(self) -> Dict[str, Any]:
        started = time.perf_counter()
        if not self.config.get("_human_credential_bound"):
            return {
                "ok": False,
                "reachable": False,
                "mock_mode": False,
                "error": "Menoinfo connection tests require the signed-in user's credentials.",
                "response_time_ms": round((time.perf_counter() - started) * 1000.0, 2),
            }
        email = str(self.credentials.get("email") or "").strip()
        password = str(self.credentials.get("password") or "")
        if not (email and password):
            return {
                "ok": False,
                "reachable": False,
                "mock_mode": False,
                "error": "Your Menoinfo user email and password are not saved for this target.",
                "response_time_ms": round((time.perf_counter() - started) * 1000.0, 2),
            }
        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                await self._login(client)
            return {
                "ok": True,
                "reachable": True,
                "mock_mode": False,
                "message": "Authenticated with Townbase/Menoinfo successfully.",
                "response_time_ms": round((time.perf_counter() - started) * 1000.0, 2),
            }
        except Exception as exc:
            return {
                "ok": False,
                "reachable": False,
                "mock_mode": False,
                "error": str(exc),
                "response_time_ms": round((time.perf_counter() - started) * 1000.0, 2),
            }

    async def publish_event(
        self,
        event: EventDetail,
        override: Optional[EventTargetOverride],
        existing_external_id: Optional[str],
        publish_state: PublishState,
    ) -> Dict[str, Any]:
        if not self.config.get("_human_credential_bound"):
            raise PermissionError(
                "Menoinfo sends must be bound to the signed-in user's saved credentials."
            )
        payload = self.build_payload(event, override, publish_state)
        email = str(self.credentials.get("email") or "").strip()
        password = str(self.credentials.get("password") or "")
        if not (email and password):
            raise ValueError("Your Menoinfo user email and password must be saved before sending.")
        mock_mode = str(self.config.get("mock_mode") or "auto")

        if mock_mode == "always":
            ext_id = existing_external_id or f"menoinfo-mock-{int(time.time())}"
            return {
                "external_event_id": ext_id,
                "external_url": f"{self.frontend_base}/{self.lang}-{self.country}/event/{ext_id}",
                "response_status": 200,
                "mock_mode": True,
            }

        params = {"lang": self.lang, "country": self.country}
        headers = {"Origin": self.frontend_base, "Referer": f"{self.frontend_base}/"}
        async with httpx.AsyncClient(timeout=20.0) as client:
            await self._login(client)
            if existing_external_id:
                res = await client.put(f"{self.api_base}/page/{existing_external_id}", params=params, headers=headers, json=payload)
            else:
                res = await client.post(f"{self.api_base}/page", params=params, headers=headers, json=payload)
            if res.status_code >= 400:
                raise RuntimeError(f"Townbase publish failed (HTTP {res.status_code}): {res.text[:500]}")
            data = res.json() if res.content else {}

        page_obj = data.get("page", {}) if isinstance(data, dict) else {}
        ext_id = str(page_obj.get("_id") or existing_external_id or "") or None
        ext_url = f"{self.frontend_base}/{self.lang}-{self.country}/event/{ext_id}" if ext_id else None
        return {
            "external_event_id": ext_id,
            "external_url": ext_url,
            "response_status": res.status_code,
            "mock_mode": False,
        }


class LinkedEventsTargetAdapter(PublishTargetAdapter):
    """Outbound publisher for Linked Events v1 REST API."""

    target_type = "linked-events"

    @property
    def base_url(self) -> str:
        return str(self.config.get("base_url") or "").strip().rstrip("/")

    def build_payload(
        self,
        event: EventDetail,
        override: Optional[EventTargetOverride],
        publish_state: PublishState,
    ) -> Dict[str, Any]:
        merged = _merge_event_fields(event, override, self.config)
        effective_state = self.effective_publish_state(publish_state)
        lang = str(self.config.get("lang") or "fi")
        payload: Dict[str, Any] = {
            "name": {lang: merged["title"]},
            "description": {lang: merged["description_html"]},
            "short_description": {lang: merged["short_description"]},
            "start_time": event.start_time,
            "end_time": event.end_time,
            "publication_status": "public" if effective_state == "published" else "draft",
            "location_extra_info": {lang: merged["venue_address"]},
            "keywords": [{"@id": k} if k.startswith("http") else {"id": k} for k in merged["categories"]],
        }
        if self.config.get("publisher_id"):
            payload["publisher"] = str(self.config["publisher_id"])
        if self.config.get("default_location_id"):
            payload["location"] = {"@id": str(self.config["default_location_id"])}
        if merged["link_url"]:
            payload["info_url"] = {lang: merged["link_url"]}
        if merged["image_url"]:
            payload["images"] = [{"url": merged["image_url"], "name": merged["image_alt"], "alt_text": merged["image_alt"]}]
        return payload

    async def test_connection(self) -> Dict[str, Any]:
        started = time.perf_counter()
        api_key = str(self.credentials.get("api_key") or "").strip()
        if not self.config.get("_human_credential_bound") or not (self.base_url and api_key):
            return {
                "ok": False,
                "reachable": False,
                "mock_mode": False,
                "error": "Your Linked Events API key must be saved before testing.",
                "response_time_ms": round((time.perf_counter() - started) * 1000.0, 2),
            }
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                res = await client.get(f"{self.base_url}/event/", params={"page_size": 1}, headers={"ApiKey": api_key})
                res.raise_for_status()
            return {
                "ok": True,
                "reachable": True,
                "mock_mode": False,
                "message": "Connected to Linked Events API.",
                "response_time_ms": round((time.perf_counter() - started) * 1000.0, 2),
            }
        except Exception as exc:
            return {
                "ok": False,
                "reachable": False,
                "mock_mode": False,
                "error": str(exc),
                "response_time_ms": round((time.perf_counter() - started) * 1000.0, 2),
            }

    async def publish_event(
        self,
        event: EventDetail,
        override: Optional[EventTargetOverride],
        existing_external_id: Optional[str],
        publish_state: PublishState,
    ) -> Dict[str, Any]:
        if not self.config.get("_human_credential_bound"):
            raise PermissionError(
                "Linked Events sends must be bound to the signed-in user's saved API key."
            )
        payload = self.build_payload(event, override, publish_state)
        api_key = str(self.credentials.get("api_key") or "").strip()
        mock_mode = str(self.config.get("mock_mode") or "auto")
        if not (self.base_url and api_key):
            raise ValueError("Your Linked Events API key must be saved before sending.")
        if mock_mode == "always":
            ext_id = existing_external_id or f"le-mock-{int(time.time())}"
            return {
                "external_event_id": ext_id,
                "external_url": f"{self.base_url}/event/{ext_id}/" if self.base_url else None,
                "response_status": 201,
                "mock_mode": True,
            }

        headers = {"ApiKey": api_key, "Content-Type": "application/json"}
        async with httpx.AsyncClient(timeout=20.0) as client:
            if existing_external_id:
                res = await client.put(f"{self.base_url}/event/{existing_external_id}/", json=payload, headers=headers)
            else:
                res = await client.post(f"{self.base_url}/event/", json=payload, headers=headers)
            res.raise_for_status()
            data = res.json() if res.content else {}
        ext_id = str(data.get("id") or existing_external_id or "") or None
        return {
            "external_event_id": ext_id,
            "external_url": f"{self.base_url}/event/{ext_id}/" if (ext_id and self.base_url) else None,
            "response_status": res.status_code,
            "mock_mode": False,
        }


class WebhookTargetAdapter(PublishTargetAdapter):
    """Generic JSON webhook publisher for custom parish integrations."""

    target_type = "webhook"

    def build_payload(
        self,
        event: EventDetail,
        override: Optional[EventTargetOverride],
        publish_state: PublishState,
    ) -> Dict[str, Any]:
        merged = _merge_event_fields(event, override, self.config)
        effective_state = self.effective_publish_state(publish_state)
        return {
            "event_id": event.id,
            "publish_state": effective_state,
            "start_time": event.start_time,
            "end_time": event.end_time,
            **merged,
        }

    async def test_connection(self) -> Dict[str, Any]:
        url = str(self.config.get("url") or "").strip()
        return {
            "ok": bool(url) or self.config.get("mock_mode", "auto") != "never",
            "reachable": bool(url),
            "mock_mode": not bool(url),
            "message": f"Webhook configured for {url}" if url else "Webhook ready in mock mode.",
        }

    async def publish_event(
        self,
        event: EventDetail,
        override: Optional[EventTargetOverride],
        existing_external_id: Optional[str],
        publish_state: PublishState,
    ) -> Dict[str, Any]:
        payload = self.build_payload(event, override, publish_state)
        url = str(self.config.get("url") or "").strip()
        if not url or self.config.get("mock_mode") == "always":
            return {
                "external_event_id": existing_external_id or f"wh-mock-{int(time.time())}",
                "external_url": url or None,
                "response_status": 200,
                "mock_mode": True,
            }
        headers: Dict[str, str] = {"Content-Type": "application/json"}
        if self.credentials.get("bearer_token"):
            headers["Authorization"] = f"Bearer {self.credentials['bearer_token']}"
        if self.credentials.get("secret"):
            headers["X-Webhook-Secret"] = str(self.credentials["secret"])
        async with httpx.AsyncClient(timeout=15.0) as client:
            res = await client.post(url, json=payload, headers=headers)
            res.raise_for_status()
        return {
            "external_event_id": existing_external_id or event.id,
            "external_url": url,
            "response_status": res.status_code,
            "mock_mode": False,
        }


TARGET_REGISTRY = {
    "townbase": TownbaseTargetAdapter,
    "menoinfo": TownbaseTargetAdapter,
    "linked-events": LinkedEventsTargetAdapter,
    "webhook": WebhookTargetAdapter,
}


def create_target_adapter(target: PublishTargetConfig) -> PublishTargetAdapter:
    cls = TARGET_REGISTRY.get(target.target_type)
    if cls is None:
        raise ValueError(f"Unsupported publish target_type: '{target.target_type}'")
    return cls(target)
