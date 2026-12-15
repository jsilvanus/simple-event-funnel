"""Kirkon tapahtumat sieve-map client: per-tenant map views, independent of the event source.

A tenant's map settings live in `tenant.maps` (MapsConfig). For tenants that predate that
field, a Kirkon tapahtumat tenant (source_type == "kirkon-tapahtumat") with no explicit maps
settings falls back to the legacy `source_config` keys (map_base_url, map_tenant, and the
bearer token/headers used for event fetches), so existing configuration keeps working.
"""

import logging
from typing import Any, Dict, Optional, Tuple
from urllib.parse import quote

import httpx

from .katrina_client import redact_error
from .models import MapsConfig, TenantConfig

logger = logging.getLogger("simple-event-funnel.maps")

LEGACY_SOURCE_TYPE = "kirkon-tapahtumat"


class MapsNotSupported(Exception):
    """Raised when a tenant has no map views enabled."""


class MapUpstreamError(Exception):
    """Upstream map endpoint answered with an error status."""

    def __init__(self, status: int, detail: str):
        super().__init__(detail)
        self.status = status
        self.detail = detail


def _has_explicit_maps(cfg: MapsConfig) -> bool:
    return bool(cfg.enabled or cfg.base_url.strip() or cfg.bearer_token.strip() or cfg.tenant.strip())


class MapsClient:
    """Map access for one tenant. Built from the TenantConfig on each use; cheap to construct."""

    def __init__(self, tenant: TenantConfig):
        self.tenant_id = tenant.id
        self._event_base_url = tenant.base_url.strip().rstrip("/")
        self._source_config: Dict[str, Any] = dict(tenant.source_config or {})

        if _has_explicit_maps(tenant.maps):
            self.legacy = False
            self.enabled: bool = bool(tenant.maps.enabled)
            self._base_url = tenant.maps.base_url.strip().rstrip("/")
            self._bearer_token = tenant.maps.bearer_token.strip()
            self._tenant_segment_raw = tenant.maps.tenant.strip()
        elif tenant.source_type == LEGACY_SOURCE_TYPE:
            self.legacy = True
            self.enabled = True
            self._base_url = self._legacy_map_base_url()
            self._bearer_token = ""
            self._tenant_segment_raw = str(self._source_config.get("map_tenant") or "").strip()
        else:
            self.legacy = False
            self.enabled = False
            self._base_url = ""
            self._bearer_token = ""
            self._tenant_segment_raw = ""

    # --- effective configuration ---

    def _legacy_map_base_url(self) -> str:
        """source_config.map_base_url, else derived from base_url (`…/api/v2/sieve` -> `…/api/v2/sieve-map`)."""
        explicit = self._source_config.get("map_base_url")
        if isinstance(explicit, str) and explicit.strip():
            return explicit.strip().rstrip("/")
        marker = "/api/v2"
        idx = self._event_base_url.find(marker)
        if idx >= 0:
            return f"{self._event_base_url[: idx + len(marker)]}/sieve-map"
        return f"{self._event_base_url}/sieve-map"

    @property
    def is_configured(self) -> bool:
        if self.legacy:
            return bool(self._event_base_url and not self._event_base_url.startswith("https://www.katrina.fi"))
        return bool(self._base_url)

    def map_base_url(self) -> str:
        return self._base_url

    def _tenant_segment(self) -> str:
        return quote(self._tenant_segment_raw, safe="") if self._tenant_segment_raw else ""

    def _request_headers(self, accept: str) -> Dict[str, str]:
        headers = {"Accept": accept}
        if self.legacy:
            # Legacy: the same bearer and custom headers the event fetch uses (source_config).
            bearer = self._source_config.get("bearer_token")
            if isinstance(bearer, str) and bearer.strip():
                headers["Authorization"] = f"Bearer {bearer.strip()}"
            extra = self._source_config.get("headers")
            if isinstance(extra, dict):
                for k, v in extra.items():
                    headers[str(k)] = str(v)
        elif self._bearer_token:
            headers["Authorization"] = f"Bearer {self._bearer_token}"
        return headers

    # --- upstream calls ---

    async def _get(self, url: str, params: Optional[Dict[str, Any]] = None, accept: str = "application/json") -> httpx.Response:
        if not self.enabled:
            raise MapsNotSupported(self.tenant_id)
        if not self.is_configured:
            raise MapUpstreamError(503, "Map views are not configured for this tenant.")
        try:
            async with httpx.AsyncClient(timeout=30.0) as client:
                res = await client.get(url, headers=self._request_headers(accept), params=params)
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
        """Saved map views. `day` asks for per-view event_count on that date."""
        if not self.enabled:
            raise MapsNotSupported(self.tenant_id)
        seg = self._tenant_segment()
        base = self.map_base_url()
        url = f"{base}/{seg}" if seg else base
        res = await self._get(url, params={"date": day} if day else None)
        data = res.json()
        if not isinstance(data, dict):
            raise MapUpstreamError(502, "Unexpected map list payload")
        return data

    async def fetch_map_svg(self, slug: str, day: str, zoom: int, width: Optional[int] = None, height: Optional[int] = None) -> Tuple[bytes, Dict[str, str]]:
        """Renders a saved map view as SVG; returns (svg_bytes, passthrough_headers)."""
        if not self.enabled:
            raise MapsNotSupported(self.tenant_id)
        seg = self._tenant_segment()
        if not seg:
            # Upstream needs the tenant in the path; resolve it from the (token-scoped) list endpoint.
            listing = await self.list_map_views()
            tenant = listing.get("tenant") or {}
            seg = quote(str(tenant.get("id", "")), safe="")
            if not seg:
                raise MapUpstreamError(502, "Upstream did not report a tenant id")
        url = f"{self.map_base_url()}/{seg}/{quote(slug, safe='')}/{quote(day, safe='')}/{int(zoom)}.svg"
        params: Dict[str, Any] = {}
        if width:
            params["w"] = width
        if height:
            params["h"] = height
        res = await self._get(url, params=params, accept="image/svg+xml")
        passthrough = {}
        warning = res.headers.get("X-Sieve-Map-Warning")
        if warning:
            passthrough["X-Sieve-Map-Warning"] = warning
        return res.content, passthrough
