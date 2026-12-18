import asyncio
import json
import pytest
from httpx import AsyncClient, ASGITransport

from src.main import app
from src.database import db_manager
from src.adapters import KirkonTapahtumatAdapter, MenoinfoAdapter
from src.models import EventCreateRequest, TenantConfig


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


def test_kirkon_tapahtumat_tenant_end_to_end():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            create_res = await client.post(
                "/api/v1/admin/tenants",
                json={
                    "id": "kt-demo",
                    "name": "Kirkon tapahtumat Demo",
                    "source_type": "kirkon-tapahtumat",
                    "source_config": {"params": {"org": "riihimaki"}},
                    "base_url": "https://api.kirkontapahtumat.example.fi/v1",
                    "events_endpoint": "events",
                    "mock_mode": "always",
                    "mcp_enabled": True,
                },
            )
            assert create_res.status_code == 201
            created = create_res.json()
            assert created["source_type"] == "kirkon-tapahtumat"
            assert created["source_config"] == {"params": {"org": "riihimaki"}}

            test_res = await client.post("/api/v1/admin/tenants/kt-demo/test")
            assert test_res.status_code == 200
            assert test_res.json()["ok"] is True
            assert test_res.json()["events_count"] > 0

            sync_res = await client.post("/api/v1/admin/tenants/kt-demo/sync")
            assert sync_res.status_code == 200
            assert sync_res.json()["tenant_id"] == "kt-demo"

            ev_res = await client.get("/api/v1/events?tenant=kt-demo")
            assert ev_res.status_code == 200
            assert ev_res.json()["total"] > 0
            assert "Kirkon tapahtumat" in ev_res.json()["items"][0]["title"]

            mcp_res = await client.post(
                "/kt-demo/mcp",
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {"name": "list_events", "arguments": {}},
                },
            )
            assert mcp_res.status_code == 200
            mcp_data = json.loads(mcp_res.json()["result"]["content"][0]["text"])
            assert mcp_data["tenant"] == "kt-demo"
            assert mcp_data["total"] > 0

    asyncio.run(_run())


def test_kirkon_tapahtumat_normalize_item():
    tenant = TenantConfig(
        id="kt-unit",
        name="Unit Test Parish",
        source_type="kirkon-tapahtumat",
        base_url="https://api.kirkontapahtumat.example.fi",
    )
    adapter = KirkonTapahtumatAdapter(tenant)
    detail = adapter._normalize_item(
        {
            "id": "kt-42",
            "title": "Iltakirkko",
            "start_time": "2026-12-20T18:00:00+02:00",
            "end_time": "2026-12-20T19:00:00+02:00",
            "description_html": "<p>Tervetuloa <strong>iltakirkkoon</strong>.</p>",
            "venue": "Keskuskirkko",
            "venue_address": "Hämeenkatu 5",
            "category": "Jumalanpalvelukset",
            "url": "https://example.fi/events/42",
        }
    )
    assert detail.id == "kt-42"
    assert detail.title == "Iltakirkko"
    assert detail.venue == "Keskuskirkko"
    assert detail.description_clean == "Tervetuloa iltakirkkoon."
    assert detail.link_url == "https://example.fi/events/42"


def test_kirkon_tapahtumat_org_id_and_bearer_masking():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            res = await client.post(
                "/api/v1/admin/tenants",
                json={
                    "id": "kt-auth",
                    "name": "Kirkon tapahtumat Auth",
                    "source_type": "kirkon-tapahtumat",
                    "source_config": {"org_id": "riihimaki", "bearer_token": "kt-secret-9999"},
                    "base_url": "https://api.kirkontapahtumat.example.fi/v1",
                    "events_endpoint": "events",
                    "mock_mode": "always",
                },
            )
            assert res.status_code == 201
            cfg = res.json()["source_config"]
            assert cfg["org_id"] == "riihimaki"
            assert cfg["has_bearer_token"] is True
            assert "kt-secret-9999" not in cfg["bearer_token"]
            assert cfg["bearer_token"].endswith("9999")

            # Verify adapter builds expected header & param from stored unmasked config
            stored = await db_manager.get_tenant("kt-auth")
            adapter = KirkonTapahtumatAdapter(stored)
            assert adapter._request_headers()["Authorization"] == "Bearer kt-secret-9999"
            assert adapter._request_params()["parish"] == "riihimaki"

            # Updating org_id without bearer_token preserves existing bearer_token
            upd = await client.put(
                "/api/v1/admin/tenants/kt-auth",
                json={"source_config": {"org_id": "hausjarvi"}},
            )
            assert upd.status_code == 200
            upd_cfg = upd.json()["source_config"]
            assert upd_cfg["org_id"] == "hausjarvi"
            assert upd_cfg["has_bearer_token"] is True
            assert upd_cfg["bearer_token"].endswith("9999")

    asyncio.run(_run())


def test_kirkon_tapahtumat_v2_sieve_payload_shape():
    tenant = TenantConfig(
        id="riihimaki-kt",
        name="Riihimäen seurakunta",
        source_type="kirkon-tapahtumat",
        base_url="https://kirkontapahtumat.fi/api/v2/sieve",
        events_endpoint="events",
        source_config={"org_id": "riihimaenseurakunta.fi", "bearer_token": "kt_sieve_test_only"},
    )
    adapter = KirkonTapahtumatAdapter(tenant)
    assert adapter._events_url() == "https://kirkontapahtumat.fi/api/v2/sieve/events"
    assert adapter._request_params()["parish"] == "riihimaenseurakunta.fi"
    assert adapter._request_headers()["Authorization"] == "Bearer kt_sieve_test_only"

    detail = adapter._normalize_item(
        {
            "id": "l2-101",
            "series_id": None,
            "title": "Messu Keskuskirkossa",
            "start_time": "2026-12-13T10:00:00+02:00",
            "end_time": None,
            "description_html": "<p>Tervetuloa messuun.</p>",
            "venue": None,
            "venue_address": None,
            "category": "Yleinen",
            "categories": [],
            "url": "https://www.riihimaenseurakunta.fi/tapahtumat/messu",
            "updated_at": "2026-12-07T12:00:00+02:00",
        }
    )
    assert detail.id == "l2-101"
    assert detail.series_id is None
    assert detail.venue == "Riihimäen seurakunta"
    assert detail.venue_address is None
    assert detail.category == "Yleinen"
    assert detail.link_url == "https://www.riihimaenseurakunta.fi/tapahtumat/messu"
    assert detail.modified_at == "2026-12-07T12:00:00+02:00"


def test_mock_events_only_when_flag_is_set(monkeypatch):
    import asyncio as _asyncio
    from src.adapters import KirkonTapahtumatAdapter as Kt
    from src.models import TenantConfig

    tenant = TenantConfig(
        id="kt-live",
        name="Kirkon tapahtumat",
        source_type="kirkon-tapahtumat",
        base_url="http://127.0.0.1:9",  # nothing listens here: upstream failure
        events_endpoint="sieve",
        mock_mode="auto",
    )
    monkeypatch.delenv("MOCK_EVENTS", raising=False)
    adapter = Kt(tenant)
    with pytest.raises(Exception):
        _asyncio.run(adapter.fetch_events())
    assert adapter.get_health()["mock_mode"] is False

    monkeypatch.setenv("MOCK_EVENTS", "1")
    events, _ = _asyncio.run(Kt(tenant).fetch_events())
    assert events and events[0].id.startswith("kt-mock")


def test_kirkon_token_is_per_tenant_only(monkeypatch):
    from src.adapters import KirkonTapahtumatAdapter as Kt
    from src.models import TenantConfig

    base = dict(id="kt", name="KT", source_type="kirkon-tapahtumat", base_url="https://kirkontapahtumat.fi/api/v2", events_endpoint="sieve", mock_mode="never")
    # A global environment token must not leak into any tenant.
    monkeypatch.setenv("KIRKON_TAPAHTUMAT_TOKEN", "global-token")
    assert "Authorization" not in Kt(TenantConfig(**base))._request_headers()
    tenant = TenantConfig(**base, source_config={"bearer_token": "tenant-token"})
    assert Kt(tenant)._request_headers()["Authorization"] == "Bearer tenant-token"


def test_menoinfo_normalize_item():
    tenant = TenantConfig(
        id="menoinfo-unit",
        name="Riihimäen seurakunta",
        source_type="menoinfo",
        base_url="https://hame.menoinfo.fi",
        source_config={"organizer_id": "6911f5e3aa1ea700070be25b"},
    )
    adapter = MenoinfoAdapter(tenant)
    detail = adapter._normalize_item(
        {
            "_id": "6af584e2cd4b5000074c722a",
            "pageType": "event",
            "name": "Nuorten Kauneimmat Joululaulut",
            "owner_id": "6911f5e3aa1ea700070be25b",
            "ownerName": "Riihimäen seurakunta",
            "email": "riihimaki.seurakunta@evl.fi",
            "descriptionShort": "Tervetuloa laulamaan!",
            "descriptionLong": "<p>Tervetuloa <strong>laulamaan</strong> joululauluja.</p>",
            "globalContentCategories": ["music", "conserts and gigs"],
            "locations": [
                {
                    "location_id": "location-1",
                    "address": "Keskuskirkko, Hämeenkatu 5, 11100 Riihimäki",
                }
            ],
            "event": {
                "dates": [
                    {
                        "start": "2026-12-17T16:00:00.000Z",
                        "end": "2026-12-17T17:00:00.000Z",
                    }
                ]
            },
        }
    )
    assert detail.id == "6af584e2cd4b5000074c722a"
    assert detail.series_id == "6911f5e3aa1ea700070be25b"
    assert detail.title == "Nuorten Kauneimmat Joululaulut"
    assert detail.start_time == "2026-12-17T18:00:00+02:00"
    assert detail.end_time == "2026-12-17T19:00:00+02:00"
    assert detail.venue == "Keskuskirkko"
    assert detail.venue_address == "Keskuskirkko, Hämeenkatu 5, 11100 Riihimäki"
    assert detail.description_clean == "Tervetuloa laulamaan joululauluja."
    assert detail.link_url == "https://hame.menoinfo.fi/fi-FI/event/6af584e2cd4b5000074c722a"


def test_menoinfo_credential_saving_masking_and_mock_write():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            res = await client.post(
                "/api/v1/admin/tenants",
                json={
                    "id": "menoinfo-srk",
                    "name": "Riihimäen seurakunta (Menoinfo)",
                    "source_type": "menoinfo",
                    "base_url": "https://hame.menoinfo.fi",
                    "source_config": {
                        "organizer_id": "6911f5e3aa1ea700070be25b",
                        "email": "viestinta@evl.fi",
                        "password": "super-secret-password-9999",
                        "save_as_draft": True,
                    },
                    "mock_mode": "always",
                },
            )
            assert res.status_code == 400

            res = await client.post(
                "/api/v1/admin/tenants",
                json={
                    "id": "menoinfo-srk",
                    "name": "Riihimäen seurakunta (Menoinfo)",
                    "source_type": "menoinfo",
                    "base_url": "https://hame.menoinfo.fi",
                    "source_config": {
                        "organizer_id": "6911f5e3aa1ea700070be25b",
                        "save_as_draft": True,
                    },
                    "mock_mode": "always",
                },
            )
            assert res.status_code == 201
            cfg = res.json()["source_config"]
            assert not cfg.get("has_password")

            # Shared password updates are rejected.
            upd = await client.put(
                "/api/v1/admin/tenants/menoinfo-srk",
                json={"source_config": {"organizer_id": "6911f5e3aa1ea700070be25b", "email": "shared@evl.fi", "password": "shared"}},
            )
            assert upd.status_code == 400
            stored = await db_manager.get_tenant("menoinfo-srk")
            assert "password" not in stored.source_config

            # Sync and read events
            sync_res = await client.post("/api/v1/admin/tenants/menoinfo-srk/sync")
            assert sync_res.status_code == 200
            assert sync_res.json()["events_count"] > 0

            # Write event via POST /api/v1/events
            create_ev = await client.post(
                "/api/v1/events?tenant=menoinfo-srk",
                json={
                    "title": "Uusi tapahtuma Menoinfoon",
                    "start_time": "2026-12-24T16:00:00+02:00",
                    "end_time": "2026-12-24T17:00:00+02:00",
                    "description_html": "<p>Tervetuloa jouluaaton hartauteen.</p>",
                    "venue": "Keskuskirkko",
                    "venue_address": "Hämeenkatu 5, 11100 Riihimäki",
                },
            )
            assert create_ev.status_code == 403

            # Read-only tenant rejects POST /api/v1/events
            await client.post(
                "/api/v1/admin/tenants",
                json={
                    "id": "kt-ro",
                    "name": "Read-only KT",
                    "source_type": "kirkon-tapahtumat",
                    "base_url": "https://api.kirkontapahtumat.example.fi",
                    "mock_mode": "always",
                },
            )
            ro_res = await client.post(
                "/api/v1/events?tenant=kt-ro",
                json={"title": "Test", "start_time": "2026-12-24T16:00:00+02:00"},
            )
            assert ro_res.status_code == 400

    asyncio.run(_run())


def test_menoinfo_live_http_read_and_write_mocked_transport(monkeypatch):
    import hashlib
    import httpx
    from src.adapters import _char_str_to_utf16_hex

    calls = []

    class MockResponse:
        def __init__(self, data, status_code=200):
            self._data = data
            self.status_code = status_code
            self.content = json.dumps(data).encode("utf-8")

        def raise_for_status(self):
            if self.status_code >= 400:
                raise httpx.HTTPStatusError("err", request=None, response=None)

        def json(self):
            return self._data

    class MockAsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def get(self, url, params=None, headers=None):
            calls.append(("GET", url, params))
            if url.endswith("/search/internal-content-fetch"):
                return MockResponse({"pages": [{"_id": "org-123", "pageType": "organizer"}]})
            if url.endswith("/page/org-123/children-pages"):
                return MockResponse({
                    "pages": [
                        {
                            "_id": "ev-1",
                            "pageType": "event",
                            "name": "Urkukonsertti",
                            "defaultStartDate": "2026-12-21T16:00:00.000Z",
                            "defaultEndDate": "2026-12-21T17:00:00.000Z",
                            "descriptionLong": "<p>Konsertti</p>",
                        }
                    ]
                })
            if url.endswith("/user/challenge"):
                return MockResponse({"challenge": "abc123"})
            raise AssertionError(f"Unexpected GET {url}")

        async def post(self, url, params=None, json=None, headers=None):
            calls.append(("POST", url, params, json))
            if url.endswith("/user/login"):
                expected_pw = hashlib.sha256(_char_str_to_utf16_hex("pw123").encode("utf-8")).hexdigest().upper()
                expected_resp = hashlib.sha256(f"{expected_pw}ABC123".encode("utf-8")).hexdigest().upper()
                assert json["email"] == "user@evl.fi"
                assert json["challenge"] == "abc123"
                assert json["response"] == expected_resp
                return MockResponse({"session": {"ok": True}})
            if url.endswith("/page"):
                assert json["pageType"] == "event"
                assert json["saveAsDraft"] is False
                assert json["alt"]["fi"]["name"] == "Joulukonsertti"
                assert json["event"]["start"] == "2026-12-22T16:00:00.000Z"
                return MockResponse({"page": {"_id": "created-999", "pageType": "event"}})
            raise AssertionError(f"Unexpected POST {url}")

    monkeypatch.setattr("src.adapters.httpx.AsyncClient", MockAsyncClient)

    tenant = TenantConfig(
        id="menoinfo-live-test",
        name="Riihimäen seurakunta",
        source_type="menoinfo",
        base_url="https://hame.menoinfo.fi",
        mock_mode="never",
        source_config={
            "organizer_name": "Riihimäen seurakunta",
            "email": "user@evl.fi",
            "password": "pw123",
            "_human_credential_bound": True,
        },
    )
    adapter = MenoinfoAdapter(tenant)

    async def _run():
        events, _ = await adapter.fetch_events()
        assert len(events) == 1
        assert events[0].id == "ev-1"
        assert events[0].title == "Urkukonsertti"

        res = await adapter.create_event(
            EventCreateRequest(
                title="Joulukonsertti",
                start_time="2026-12-22T18:00:00+02:00",
                end_time="2026-12-22T19:00:00+02:00",
                description_html="<p>Tervetuloa</p>",
                venue_address="Hämeenkatu 5, Riihimäki",
                save_as_draft=False,
            )
        )
        assert res.ok is True
        assert res.external_id == "created-999"
        assert res.external_url == "https://hame.menoinfo.fi/fi-FI/event/created-999"
        assert res.save_as_draft is False

    asyncio.run(_run())
