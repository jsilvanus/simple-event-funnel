import asyncio
import pytest
from httpx import AsyncClient, ASGITransport
from src.main import app


def test_root_links_to_admin():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            res = await client.get("/")
            assert res.status_code == 200
            assert "Kirjaudu Tunnuksella" in res.text or "sso-login-btn" in res.text
            assert "./admin" not in res.text
            assert 'id="link-admin"' in res.text
    asyncio.run(_run())


def test_health_endpoint():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            res = await client.get("/health")
            assert res.status_code == 200
            data = res.json()
            assert "status" in data
            assert "katrina_upstream" in data
            assert "cache_status" in data
            # Upstream sync is per-tenant: it must never be the reason the service is degraded.
            assert data["status"] in ("healthy", "degraded")
            assert data["katrina_upstream"]["state"] in ("ok", "failing", "not_configured", "mock")
    asyncio.run(_run())


def test_tunnus_discovery():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            res = await client.get("/.well-known/tunnus-discovery")
            assert res.status_code == 200
            data = res.json()
            assert data["id"] == "simple-event-funnel"
            assert data["name"] == "SiEvE"
            assert data["type"] == "events"
            assert "canva_connector" in data["capabilities"]
            assert "slide_snippets" in data["capabilities"]
    asyncio.run(_run())


def test_list_events():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            res = await client.get("/api/v1/events")
            assert res.status_code == 200
            data = res.json()
            assert "total" in data
            assert "items" in data
            assert len(data["items"]) > 0

            # Test single event endpoint
            first_id = data["items"][0]["id"]
            res_single = await client.get(f"/api/v1/events/{first_id}")
            assert res_single.status_code == 200
            single_data = res_single.json()
            assert single_data["id"] == first_id
            assert "slide_snippets" in single_data
    asyncio.run(_run())


def test_canva_table_endpoints():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            res = await client.get("/api/v1/canva/table/upcoming?days=30")
            assert res.status_code == 200
            data = res.json()
            assert "columns" in data
            assert "rows" in data
            assert len(data["rows"]) > 0

            # Test single table endpoint
            res_events = await client.get("/api/v1/events")
            first_id = res_events.json()["items"][0]["id"]
            res_single_table = await client.get(f"/api/v1/canva/table/single/{first_id}")
            assert res_single_table.status_code == 200
            s_data = res_single_table.json()
            assert len(s_data["rows"]) == 1
    asyncio.run(_run())


def test_categories_and_venues():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            res_cat = await client.get("/api/v1/categories")
            assert res_cat.status_code == 200
            assert "categories" in res_cat.json()

            res_ven = await client.get("/api/v1/venues")
            assert res_ven.status_code == 200
            assert "venues" in res_ven.json()
    asyncio.run(_run())


def test_sync_endpoints():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            res_sync = await client.post("/api/v1/sync")
            assert res_sync.status_code == 200
            data = res_sync.json()
            assert data["status"] == "ok"
            assert data["events_count"] > 0

            res_status = await client.get("/api/v1/sync/status")
            assert res_status.status_code == 200
    asyncio.run(_run())
