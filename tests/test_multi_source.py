"""Event sources as separate collections: selection by ?source=, per-collection storage and sync,
/api/v1/sources, and the source lists in tenant and discovery payloads."""

import asyncio
import json

import pytest
from fastapi import HTTPException
from httpx import ASGITransport, AsyncClient

from src import main as main_module
from src.adapters import KirkonTapahtumatAdapter
from src.database import db_manager
from src.main import app, sync_collections, sync_events_from_upstream
from src.models import SourceConfig, TenantConfig
from src.sources import (
    SOURCE_QUERY_PARAM,
    default_source,
    effective_sources,
    resolve_source,
    source_view,
    storage_key,
)


KATRINA_SRC = {
    "id": "katrina",
    "type": "katrina",
    "srktunnus": "srk",
    "srknimi": "riihimaki",
    "tunnus": "katrina-secret-9876",
    "paaryhma": "42",
    "mock_mode": "always",
}
KIRKON_SRC = {
    "id": "kt",
    "type": "kirkon-tapahtumat",
    "base_url": "https://kt.example.fi/api",
    "events_endpoint": "events",
    "mock_mode": "always",
    "source_config": {"bearer_token": "kt-secret-token-1234", "org_id": "77"},
}


@pytest.fixture(autouse=True)
def reset_state(monkeypatch):
    monkeypatch.delenv("ADMIN_TOKEN", raising=False)
    monkeypatch.delenv("ADMIN_OIDC_CLIENT_ID", raising=False)
    monkeypatch.delenv("ADMIN_OIDC_ISSUER", raising=False)

    def clear():
        db_manager._memory_tenants.clear()
        db_manager._memory_fallback.clear()
        db_manager._memory_sync_times.clear()
        db_manager._memory_sync_state.clear()
        main_module._tenant_adapters.clear()
        main_module._l1_cache.clear()
        main_module._l1_timestamps.clear()
        main_module._map_svg_cache.clear()

    clear()
    yield
    clear()


def _tenant(**overrides) -> TenantConfig:
    data = dict(
        id="legacy",
        name="Legacy parish",
        source_type="katrina",
        base_url="https://www.katrina.fi/data/srk/riihimaki/lehteen",
        srktunnus="srk",
        srknimi="riihimaki",
        tunnus="legacy-token-0001",
        mock_mode="always",
        is_default=False,
    )
    data.update(overrides)
    return TenantConfig(**data)


def _multi_tenant(**overrides) -> TenantConfig:
    return _tenant(id="parish2", name="Two sources",
                   sources=[SourceConfig(**KATRINA_SRC), SourceConfig(**KIRKON_SRC)], **overrides)


async def _store(tenant: TenantConfig) -> None:
    await db_manager.upsert_tenant(tenant)


def _client():
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


def _mcp_call(client, tenant_id, name, arguments):
    return client.post(
        f"/{tenant_id}/mcp",
        json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": arguments}},
    )


# Shared helper: one call to GET /api/v1/events for a given collection.
async def _events(client, tenant_id, source=None, **params):
    query = {"tenant": tenant_id, "limit": 100, **params}
    if source is not None:
        query[SOURCE_QUERY_PARAM] = source
    return await client.get("/api/v1/events", params=query)


# (a) legacy single-source tenant is unchanged

def test_legacy_tenant_is_one_collection_with_unchanged_storage_key():
    async def _run():
        legacy = _tenant()
        await _store(legacy)
        assert [s.id for s in effective_sources(legacy)] == ["katrina"]
        assert default_source(legacy).id == "katrina"
        assert storage_key(legacy, default_source(legacy)) == "legacy"

        async with _client() as client:
            res = await _events(client, "legacy")
            assert res.status_code == 200
            items = res.json()["items"]
            assert items, "mock katrina events expected"
            assert all(":" not in i["id"] for i in items)
            assert all(i["source"]["upstream"] == "katrina" and i["source"]["id"] == "legacy" for i in items)
            # explicit selection of the legacy collection gives the same output
            explicit = await _events(client, "legacy", source="katrina")
            assert explicit.json()["items"] == items
            # the cache is keyed by the bare tenant id
            assert "legacy" in db_manager._memory_fallback

            detail = await client.get(f"/api/v1/events/{items[0]['id']}", params={"tenant": "legacy"})
            assert detail.status_code == 200 and detail.json()["id"] == items[0]["id"]

            health = await client.get("/health", params={"tenant": "legacy"})
            assert [s["id"] for s in health.json()["sources"]] == ["katrina"]
            assert health.json()["katrina_upstream"]["state"] == "mock"

            test_res = await client.post("/api/v1/admin/tenants/legacy/test")
            assert test_res.json()["ok"] is True
            assert [s["id"] for s in test_res.json()["sources"]] == ["katrina"]

    asyncio.run(_run())


def test_legacy_kirkon_tenant_keeps_bare_mock_id():
    async def _run():
        legacy = _tenant(id="legkt", source_type="kirkon-tapahtumat", base_url="https://kt.example.fi/api",
                         events_endpoint="events", mock_mode="always")
        await _store(legacy)
        async with _client() as client:
            res = await _events(client, "legkt")
            assert [i["id"] for i in res.json()["items"]] == ["kt-mock-1"]
            assert res.json()["items"][0]["source"]["upstream"] == "kirkon-tapahtumat"

    asyncio.run(_run())


# (b) two collections: default = first enabled, ?source= selects, no merge, bare ids

def test_default_collection_is_first_enabled_and_source_param_selects_collection():
    async def _run():
        tenant = _multi_tenant()
        await _store(tenant)
        assert default_source(tenant).id == "katrina"

        async with _client() as client:
            default = await _events(client, "parish2")
            assert default.status_code == 200
            default_ids = [i["id"] for i in default.json()["items"]]
            assert default_ids and all(":" not in i for i in default_ids)
            assert "kt-mock-1" not in default_ids

            kt = await _events(client, "parish2", source="kt")
            assert kt.status_code == 200
            assert [i["id"] for i in kt.json()["items"]] == ["kt-mock-1"]
            assert kt.json()["items"][0]["source"]["upstream"] == "kirkon-tapahtumat"
            assert kt.json()["items"][0]["source"]["upstream_label"] == "Kirkon tapahtumat"

            katrina = await _events(client, "parish2", source="katrina")
            assert [i["id"] for i in katrina.json()["items"]] == default_ids
            assert katrina.json()["items"][0]["source"]["upstream"] == "katrina"

            # Separate caches per collection
            assert set(db_manager._memory_fallback) >= {"parish2/katrina", "parish2/kt"}
            assert "parish2" not in db_manager._memory_fallback

            detail = await client.get("/api/v1/events/kt-mock-1", params={"tenant": "parish2", "source": "kt"})
            assert detail.status_code == 200 and detail.json()["source"]["upstream"] == "kirkon-tapahtumat"
            # the Katrina collection does not contain the kt event
            wrong = await client.get("/api/v1/events/kt-mock-1", params={"tenant": "parish2", "source": "katrina"})
            assert wrong.status_code == 404

            unknown = await _events(client, "parish2", source="nope")
            assert unknown.status_code == 404
            categories = await client.get("/api/v1/categories", params={"tenant": "parish2", "source": "nope"})
            assert categories.status_code == 404

    asyncio.run(_run())


def test_disabled_collection_is_404_and_not_default():
    async def _run():
        tenant = _tenant(id="offline", sources=[
            SourceConfig(**{**KATRINA_SRC, "enabled": False}),
            SourceConfig(**KIRKON_SRC),
        ])
        await _store(tenant)
        assert default_source(tenant).id == "kt"
        with pytest.raises(HTTPException) as exc:
            resolve_source(tenant, "katrina")
        assert exc.value.status_code == 404
        async with _client() as client:
            res = await _events(client, "offline", source="katrina")
            assert res.status_code == 404
            default = await _events(client, "offline")
            assert [i["id"] for i in default.json()["items"]] == ["kt-mock-1"]

    asyncio.run(_run())


def test_resolve_source_helper_and_constant():
    assert SOURCE_QUERY_PARAM == "source"
    tenant = _multi_tenant()
    assert resolve_source(tenant, None).id == "katrina"
    assert resolve_source(tenant, "").id == "katrina"
    assert resolve_source(tenant, "kt").type == "kirkon-tapahtumat"
    assert storage_key(tenant, resolve_source(tenant, "kt")) == "parish2/kt"
    assert storage_key(_tenant(), default_source(_tenant())) == "legacy"
    # source_view carries the collection's own flat fields into adapter construction
    view = source_view(tenant, resolve_source(tenant, "kt"))
    assert view.source_type == "kirkon-tapahtumat" and view.base_url == "https://kt.example.fi/api"


# (c) per-collection sync: one failure does not affect the other

def test_failing_collection_does_not_affect_the_other(monkeypatch):
    async def _boom(self):
        raise RuntimeError("upstream exploded")

    monkeypatch.setattr(KirkonTapahtumatAdapter, "fetch_events", _boom)

    async def _run():
        tenant = _multi_tenant()
        tenant.sources[1] = tenant.sources[1].model_copy(update={"mock_mode": "never"})
        await _store(tenant)

        events = await sync_events_from_upstream(tenant, resolve_source(tenant, "katrina"))
        assert events
        with pytest.raises(RuntimeError):
            await sync_events_from_upstream(tenant, resolve_source(tenant, "kt"))

        katrina_status = await db_manager.get_sync_status(tenant_id="parish2/katrina")
        kt_status = await db_manager.get_sync_status(tenant_id="parish2/kt")
        assert katrina_status["status"] == "healthy"
        assert kt_status["status"] == "error"
        assert "upstream exploded" in kt_status["error"]

        async with _client() as client:
            kt_sync = await client.get("/api/v1/sync/status", params={"tenant": "parish2", "source": "kt"})
            assert "upstream exploded" in kt_sync.json()["error"]
            k_sync = await client.get("/api/v1/sync/status", params={"tenant": "parish2", "source": "katrina"})
            assert k_sync.json()["error"] is None

            # the healthy collection still serves its events
            res = await _events(client, "parish2", source="katrina")
            assert res.status_code == 200 and res.json()["total"] == len(events)

            health = await client.get("/health", params={"tenant": "parish2"})
            kt = next(s for s in health.json()["sources"] if s["id"] == "kt")
            assert kt["state"] == "failing"
            assert "upstream exploded" in kt["last_error"]
            katrina = next(s for s in health.json()["sources"] if s["id"] == "katrina")
            assert katrina["state"] != "failing"

    asyncio.run(_run())


def test_post_sync_lists_per_source_results_and_keeps_failures_per_source(monkeypatch):
    async def _boom(self):
        raise RuntimeError("upstream exploded")

    monkeypatch.setattr(KirkonTapahtumatAdapter, "fetch_events", _boom)

    async def _run():
        tenant = _multi_tenant()
        tenant.sources[1] = tenant.sources[1].model_copy(update={"mock_mode": "never"})
        await _store(tenant)
        async with _client() as client:
            res = await client.post("/api/v1/sync", params={"tenant": "parish2"})
            assert res.status_code == 200, res.text
            body = res.json()
            per = {s["id"]: s for s in body["sources"]}
            assert set(per) == {"katrina", "kt"}
            assert per["katrina"]["ok"] is True and per["katrina"]["events_count"] > 0
            assert per["kt"]["ok"] is False and "upstream exploded" in per["kt"]["error"]
            # old single-result fields describe the default collection
            assert body["status"] == "partial"
            assert body["events_count"] == per["katrina"]["events_count"]
            assert body["tenant_id"] == "parish2"

            only_kt = await client.post("/api/v1/sync", params={"tenant": "parish2", "source": "kt"})
            assert only_kt.status_code == 502
            assert "upstream exploded" in only_kt.json()["detail"]
            only_katrina = await client.post("/api/v1/sync", params={"tenant": "parish2", "source": "katrina"})
            assert only_katrina.status_code == 200
            assert [s["id"] for s in only_katrina.json()["sources"]] == ["katrina"]
            missing = await client.post("/api/v1/sync", params={"tenant": "parish2", "source": "nope"})
            assert missing.status_code == 404

    asyncio.run(_run())


def test_post_sync_legacy_tenant_single_result_shape():
    async def _run():
        await _store(_tenant(id="legsync"))
        async with _client() as client:
            res = await client.post("/api/v1/sync", params={"tenant": "legsync"})
            body = res.json()
            assert body["status"] == "ok"
            assert body["tenant_id"] == "legsync"
            assert body["events_count"] > 0
            assert [s["id"] for s in body["sources"]] == ["katrina"]
            status = await client.get("/api/v1/sync/status", params={"tenant": "legsync"})
            assert status.json()["status"] == "healthy"

    asyncio.run(_run())


def test_invalidate_clears_all_collections_of_a_tenant():
    async def _run():
        tenant = _multi_tenant()
        await _store(tenant)
        await sync_collections(tenant)
        assert "parish2/katrina" in main_module._l1_cache and "parish2/kt" in main_module._l1_cache
        main_module.invalidate_tenant_cache("parish2")
        assert not any(k.startswith("parish2") for k in main_module._l1_cache)
        assert not any(k.startswith("parish2") for k in main_module._tenant_adapters)

    asyncio.run(_run())


# (d) /api/v1/sources

def test_sources_endpoint_reports_live_horizon_and_placeholder():
    async def _run():
        placeholder_katrina = {
            "id": "katrina", "type": "katrina", "base_url": "https://www.katrina.fi/data/srk/riihimaki/lehteen",
            "tunnus": "", "mock_mode": "auto",
        }
        tenant = _tenant(id="placeholder", sources=[
            SourceConfig(**placeholder_katrina),
            SourceConfig(**KIRKON_SRC),
            SourceConfig(**{**KIRKON_SRC, "id": "kt2", "enabled": False}),
        ])
        await _store(tenant)
        async with _client() as client:
            res = await client.get("/api/v1/sources", params={"tenant": "placeholder"})
            assert res.status_code == 200, res.text
            by_id = {s["id"]: s for s in res.json()}
            assert set(by_id) == {"katrina", "kt", "kt2"}

            # Katrina without the web module (placeholder): listed, not live, nothing fetched
            k = by_id["katrina"]
            assert k["type"] == "katrina" and k["label"] == "Katrina"
            # first enabled = default collection, even though it is not live
            assert k["live"] is False and k["enabled"] is True and k["default"] is True
            assert k["horizon"]["typical_days"] is None
            assert k["event_count"] == 0 and k["horizon"]["first_event"] is None

            # configured Kirkon tapahtumat: live, typical 7 days, measured from the cache
            kt = by_id["kt"]
            assert kt["live"] is True and kt["default"] is False
            assert kt["horizon"]["typical_days"] == 7
            assert kt["event_count"] == 1
            assert kt["horizon"]["first_event"] == kt["horizon"]["last_event"]
            assert kt["horizon"]["first_event"] is not None
            assert kt["last_error"] is None

            # disabled source: listed, not live
            kt2 = by_id["kt2"]
            assert kt2["enabled"] is False and kt2["live"] is False and kt2["event_count"] == 0

    asyncio.run(_run())


def test_sources_endpoint_horizon_override_and_failing_state(monkeypatch):
    async def _boom(self):
        raise RuntimeError("upstream exploded")

    monkeypatch.setattr(KirkonTapahtumatAdapter, "fetch_events", _boom)

    async def _run():
        tenant = _multi_tenant()
        tenant.sources[1] = tenant.sources[1].model_copy(update={"mock_mode": "never", "horizon_days": 3})
        await _store(tenant)
        await sync_collections(tenant)  # records the failure of the kt collection
        async with _client() as client:
            res = await client.get("/api/v1/sources", params={"tenant": "parish2"})
            by_id = {s["id"]: s for s in res.json()}
            kt = by_id["kt"]
            assert kt["horizon"]["typical_days"] == 3
            assert kt["live"] is False
            assert "upstream exploded" in kt["last_error"]
            assert by_id["katrina"]["live"] is True

    asyncio.run(_run())


# (e) MCP tools take `source`

def test_mcp_list_events_with_source():
    async def _run():
        await _store(_multi_tenant())
        async with _client() as client:
            default = await _mcp_call(client, "parish2", "list_events", {"limit": 50})
            assert default.json()["result"]["isError"] is False
            default_payload = json.loads(default.json()["result"]["content"][0]["text"])
            assert default_payload["source"] == "katrina"
            assert all(":" not in i["id"] for i in default_payload["items"])

            kt = await _mcp_call(client, "parish2", "list_events", {"source": "kt", "limit": 50})
            kt_payload = json.loads(kt.json()["result"]["content"][0]["text"])
            assert kt_payload["source"] == "kt"
            assert [i["id"] for i in kt_payload["items"]] == ["kt-mock-1"]

            bad = await _mcp_call(client, "parish2", "list_events", {"source": "nope"})
            assert bad.json()["result"]["isError"] is True

            detail = await _mcp_call(client, "parish2", "get_event", {"id": "kt-mock-1", "source": "kt"})
            assert detail.json()["result"]["isError"] is False
            wrong = await _mcp_call(client, "parish2", "get_event", {"id": "kt-mock-1", "source": "katrina"})
            assert wrong.json()["result"]["isError"] is True

            tools = await client.post("/parish2/mcp", json={"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
            listed = {t["name"]: t for t in tools.json()["result"]["tools"]}
            assert "source" in listed["list_events"]["inputSchema"]["properties"]

    asyncio.run(_run())


# (f) tenants/mine and discovery carry the collections with live/default

def test_tenants_mine_and_discovery_carry_sources():
    async def _run():
        await _store(_multi_tenant())
        async with _client() as client:
            mine = await client.get("/api/v1/tenants/mine")
            entry = next(t for t in mine.json() if t["id"] == "parish2")
            by_id = {s["id"]: s for s in entry["sources"]}
            assert by_id["katrina"]["live"] is True and by_id["katrina"]["default"] is True
            assert by_id["kt"]["live"] is True and by_id["kt"]["default"] is False
            assert by_id["kt"]["type"] == "kirkon-tapahtumat" and by_id["kt"]["label"] == "Kirkon tapahtumat"

            res = await client.get("/.well-known/tunnus-discovery", params={"tenant": "parish2"})
            meta = res.json()["metadata"]
            tenant_entry = next(t for t in meta["tenants"] if t["id"] == "parish2")
            sources = {s["id"]: s for s in tenant_entry["sources"]}
            assert set(sources) == {"katrina", "kt"}
            assert sources["katrina"]["type"] == "katrina" and sources["katrina"]["default"] is True
            assert sources["kt"]["live"] is True and sources["kt"]["default"] is False
            assert "kt-secret-token-1234" not in res.text
            assert "katrina-secret-9876" not in res.text
            pairs = {(s["source_id"], s["upstream"]) for s in meta["sources"] if s["id"] == "parish2"}
            assert pairs == {("katrina", "katrina"), ("kt", "kirkon-tapahtumat")}

    asyncio.run(_run())


# (g) admin create/update with sources: masking, keep-on-empty, registry validation

def test_admin_create_and_update_sources_masking_and_keep_on_empty():
    async def _run():
        async with _client() as client:
            create = await client.post("/api/v1/admin/tenants", json={
                "id": "adminmulti",
                "name": "Admin multi",
                "base_url": "https://www.katrina.fi/data/srk/riihimaki/lehteen",
                "tunnus": "legacy-flat-token",
                "sources": [
                    {**KATRINA_SRC, "tunnus": "katrina-secret-9876"},
                    {**KIRKON_SRC, "source_config": {"bearer_token": "kt-secret-token-1234", "org_id": "77"}, "horizon_days": 5},
                ],
            })
            assert create.status_code == 201, create.text
            created = create.json()
            srcs = {s["id"]: s for s in created["sources"]}
            assert set(srcs) == {"katrina", "kt"}
            assert srcs["katrina"]["has_tunnus"] is True
            assert srcs["katrina"]["tunnus_masked"].endswith("9876")
            assert "katrina-secret-9876" not in create.text
            assert "kt-secret-token-1234" not in create.text
            assert srcs["kt"]["source_config"]["has_bearer_token"] is True
            assert srcs["kt"]["source_config"]["bearer_token"] != "kt-secret-token-1234"
            assert srcs["kt"]["source_config"]["org_id"] == "77"
            assert srcs["kt"]["horizon_days"] == 5
            assert srcs["katrina"]["live"] is True and srcs["kt"]["live"] is True

            stored = await db_manager.get_tenant("adminmulti")
            assert {s.id: s.tunnus for s in stored.sources}["katrina"] == "katrina-secret-9876"

            got = await client.get("/api/v1/admin/tenants/adminmulti")
            assert "katrina-secret-9876" not in got.text and "kt-secret-token-1234" not in got.text

            put = await client.put("/api/v1/admin/tenants/adminmulti", json={
                "sources": [
                    {**KATRINA_SRC, "tunnus": "", "mock_mode": "always"},
                    {**KIRKON_SRC, "source_config": {"bearer_token": "", "org_id": "78"}},
                ],
            })
            assert put.status_code == 200, put.text
            stored = await db_manager.get_tenant("adminmulti")
            by_id = {s.id: s for s in stored.sources}
            assert by_id["katrina"].tunnus == "katrina-secret-9876"
            assert by_id["kt"].source_config["bearer_token"] == "kt-secret-token-1234"
            assert by_id["kt"].source_config["org_id"] == "78"

            masked_echo = await client.put("/api/v1/admin/tenants/adminmulti", json={
                "sources": [
                    {**KATRINA_SRC, "tunnus": srcs["katrina"]["tunnus_masked"]},
                    {**KIRKON_SRC, "source_config": {"bearer_token": srcs["kt"]["source_config"]["bearer_token"]}},
                ],
            })
            assert masked_echo.status_code == 200
            stored = await db_manager.get_tenant("adminmulti")
            assert {s.id: s.tunnus for s in stored.sources}["katrina"] == "katrina-secret-9876"

            dup = await client.post("/api/v1/admin/tenants", json={
                "id": "dupsrc", "name": "Dup", "base_url": "https://x.example",
                "sources": [KATRINA_SRC, KATRINA_SRC],
            })
            assert dup.status_code == 400

            unknown_type = await client.post("/api/v1/admin/tenants", json={
                "id": "badtype", "name": "Bad", "base_url": "https://x.example",
                "sources": [{"id": "lx", "type": "no-such-type", "base_url": "https://x.example"}],
            })
            assert unknown_type.status_code == 400

    asyncio.run(_run())


def test_legacy_tenant_update_with_sources_keeps_legacy_secret_by_id():
    async def _run():
        await _store(_tenant(id="legupd"))
        async with _client() as client:
            res = await client.put("/api/v1/admin/tenants/legupd", json={
                "sources": [
                    {"id": "katrina", "type": "katrina", "base_url": "https://www.katrina.fi/data/srk/riihimaki/lehteen",
                     "tunnus": "", "mock_mode": "always"},
                    {**KIRKON_SRC},
                ],
            })
            assert res.status_code == 200, res.text
            stored = await db_manager.get_tenant("legupd")
            assert {s.id: s.tunnus for s in stored.sources}["katrina"] == "legacy-token-0001"

    asyncio.run(_run())


def test_linked_events_api_key_masked_and_kept_per_source():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
            body = {"id": "le1", "name": "LE", "base_url": "https://x.fi", "mock_mode": "always", "sources": [
                {"id": "le", "type": "linked-events", "base_url": "https://le.example.fi/v1",
                 "source_config": {"publisher": "org:1", "api_key": "super-secret-key"}}]}
            r = await c.post("/api/v1/admin/tenants", json=body)
            assert r.status_code == 201, r.text
            cfg = r.json()["sources"][0]["source_config"]
            assert cfg["api_key"] != "super-secret-key" and cfg["has_api_key"] is True
            # PUT echoing the masked value or empty keeps the stored key
            for echoed in (cfg["api_key"], ""):
                body["sources"][0]["source_config"] = {"publisher": "org:1", "api_key": echoed}
                r = await c.put("/api/v1/admin/tenants/le1", json={"sources": body["sources"]})
                assert r.status_code == 200, r.text
            stored = await db_manager.get_tenant("le1")
            assert stored.sources[0].source_config["api_key"] == "super-secret-key"

    asyncio.run(_run())
