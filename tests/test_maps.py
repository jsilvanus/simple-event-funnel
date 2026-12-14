import asyncio
import json

import httpx
import pytest
from httpx import AsyncClient, ASGITransport

from src.adapters import KirkonTapahtumatAdapter
from src.database import db_manager
from src.main import app
from src.models import TenantConfig

SVG = b'<svg xmlns="http://www.w3.org/2000/svg"><g id="events"/></svg>'
VIEWS = {
    "ok": True,
    "tenant": {"id": 42, "name": "Demo", "site_url": "https://demo.example.fi"},
    "views": [{"slug": "keskusta", "title": "Keskusta", "bounds": None, "filters": {}}],
}


@pytest.fixture(autouse=True)
def reset_state(monkeypatch):
    monkeypatch.delenv("ADMIN_TOKEN", raising=False)
    monkeypatch.delenv("ADMIN_OIDC_CLIENT_ID", raising=False)
    db_manager._memory_tenants.clear()
    db_manager._memory_fallback.clear()
    db_manager._memory_sync_times.clear()
    yield
    db_manager._memory_tenants.clear()
    db_manager._memory_fallback.clear()
    db_manager._memory_sync_times.clear()


def _tenant(**cfg):
    return TenantConfig(
        id="kt", name="KT", source_type="kirkon-tapahtumat",
        base_url="https://kirkontapahtumat.fi/api/v2/sieve", events_endpoint="",
        source_config={"bearer_token": "secret-token", **cfg},
    )


def test_map_base_url_derivation():
    assert KirkonTapahtumatAdapter(_tenant())._map_base_url() == "https://kirkontapahtumat.fi/api/v2/sieve-map"
    assert KirkonTapahtumatAdapter(_tenant(map_base_url="https://x.fi/m/"))._map_base_url() == "https://x.fi/m"


def test_fetch_map_svg_resolves_tenant_and_sends_bearer(monkeypatch):
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        assert request.headers["authorization"] == "Bearer secret-token"
        if request.url.path.endswith(".svg"):
            return httpx.Response(200, content=SVG, headers={"X-Sieve-Map-Warning": "future"})
        return httpx.Response(200, json=VIEWS)

    real = httpx.AsyncClient
    monkeypatch.setattr("src.adapters.httpx.AsyncClient", lambda **kw: real(transport=httpx.MockTransport(handler), **kw))
    adapter = KirkonTapahtumatAdapter(_tenant())
    svg, headers = asyncio.run(adapter.fetch_map_svg("keskusta", "2026-12-14", 14, 800, 600))
    assert svg == SVG and headers["X-Sieve-Map-Warning"] == "future"
    assert calls[-1].url.path == "/api/v2/sieve-map/42/keskusta/2026-12-14/14.svg"
    assert calls[-1].url.params["w"] == "800"


def test_map_endpoints_mcp_and_canva(monkeypatch):
    async def fake_list(self, day=None):
        return json.loads(json.dumps(VIEWS))

    async def fake_svg(self, slug, day, zoom, width=None, height=None):
        return SVG, {"X-Sieve-Map-Warning": "future"}

    monkeypatch.setattr(KirkonTapahtumatAdapter, "list_map_views", fake_list)
    monkeypatch.setattr(KirkonTapahtumatAdapter, "fetch_map_svg", fake_svg)

    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
            r = await c.post("/api/v1/admin/tenants", json={
                "id": "kt", "name": "KT", "source_type": "kirkon-tapahtumat",
                "base_url": "https://kirkontapahtumat.fi/api/v2/sieve", "mock_mode": "always", "mcp_enabled": True,
            })
            assert r.status_code == 201

            r = await c.get("/api/v1/maps?tenant=kt")
            assert r.status_code == 200
            assert r.json()["views"][0]["svg_url_template"] == "/api/v1/maps/keskusta/{date}/{zoom}.svg?tenant=kt"

            r = await c.get("/api/v1/maps/keskusta/2026-12-14/14.svg?tenant=kt")
            assert r.status_code == 200
            assert r.headers["content-type"].startswith("image/svg+xml")
            assert r.headers["x-sieve-map-warning"] == "future"
            assert r.content == SVG

            assert (await c.get("/api/v1/maps/keskusta/2026-12-14/99.svg?tenant=kt")).status_code == 422
            assert (await c.get("/api/v1/maps/Bad_Slug/2026-12-14/14.svg?tenant=kt")).status_code == 422

            r = await c.get("/api/v1/canva/table/maps?tenant=kt&date=2026-12-14&zoom=12")
            assert r.status_code == 200
            vals = [v["value"] for v in r.json()["rows"][0]["values"]]
            assert vals[1] == "keskusta"
            assert vals[2].endswith("/api/v1/maps/keskusta/2026-12-14/12.svg?tenant=kt")

            def rpc(name, args):
                return c.post("/kt/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                                               "params": {"name": name, "arguments": args}})
            data = json.loads((await rpc("list_map_views", {})).json()["result"]["content"][0]["text"])
            assert data["views"][0]["slug"] == "keskusta"
            data = json.loads((await rpc("get_map_svg", {"slug": "keskusta", "date": "2026-12-14"})).json()["result"]["content"][0]["text"])
            assert data["svg"].startswith("<svg") and data["warning"] == "future"
            res = (await rpc("get_map_svg", {"slug": "keskusta", "date": "nope"})).json()["result"]
            assert res.get("isError") is True

    asyncio.run(_run())


def test_katrina_tenant_has_no_maps():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
            await db_manager.ensure_default_tenant()
            r = await c.get("/api/v1/maps")
            assert r.status_code == 404

    asyncio.run(_run())


def test_discovery_advertises_maps_capability_and_views(monkeypatch):
    from src.main import build_discovery_registration_payload

    async def fake_list(self, day=None):
        return {"views": [{"slug": "keskusta", "title": "Keskusta", "bounds": None, "event_count": 3, "filters": {"x": 1}}]}

    monkeypatch.setattr(KirkonTapahtumatAdapter, "list_map_views", fake_list)

    async def _run():
        await db_manager.ensure_default_tenant()
        payload = await build_discovery_registration_payload()
        assert "maps" not in payload["capabilities"]  # Katrina only
        await db_manager.upsert_tenant(_tenant(mock_mode="always"))
        payload = await build_discovery_registration_payload()
        assert "maps" in payload["capabilities"]
        maps = payload["metadata"]["maps"]
        assert "/api/v1/maps" in maps["endpoints"]
        assert maps["tenants"] == [{"tenant": "kt", "name": "KT", "views": [
            {"slug": "keskusta", "title": "Keskusta", "bounds": None, "event_count": 3}]}]

    asyncio.run(_run())
