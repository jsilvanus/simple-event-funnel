import asyncio
import base64
import httpx
import pytest

from src.discovery import TunnusDiscoveryClient
from src.main import build_discovery_registration_payload
from src.database import db_manager


@pytest.fixture(autouse=True)
def reset_state(monkeypatch):
    monkeypatch.delenv("TUNNUS_CLIENT_ID", raising=False)
    monkeypatch.delenv("TUNNUS_CLIENT_SECRET", raising=False)
    monkeypatch.delenv("TUNNUS_ISSUER_URL", raising=False)
    db_manager._memory_tenants.clear()
    yield
    db_manager._memory_tenants.clear()


def test_discovery_skips_when_unconfigured():
    async def _run():
        client = TunnusDiscoveryClient()
        assert await client.register_once({"name": "SiEvE"}) is False
        assert await client.send_heartbeat() is False
        assert client.is_registered is False

    asyncio.run(_run())


def test_discovery_register_heartbeat_deregister(monkeypatch):
    monkeypatch.setenv("TUNNUS_CLIENT_ID", "simple-event-funnel")
    monkeypatch.setenv("TUNNUS_CLIENT_SECRET", "disc-secret")
    monkeypatch.setenv("TUNNUS_ISSUER_URL", "https://tunnus.example.fi")

    calls = []

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def put(self, url, json=None, headers=None):
            calls.append(("PUT", url, json, headers))
            return httpx.Response(200, json={"ok": True}, request=httpx.Request("PUT", url))

        async def post(self, url, headers=None):
            calls.append(("POST", url, None, headers))
            return httpx.Response(200, json={"ok": True}, request=httpx.Request("POST", url))

        async def delete(self, url, headers=None):
            calls.append(("DELETE", url, None, headers))
            return httpx.Response(204, request=httpx.Request("DELETE", url))

    monkeypatch.setattr("src.discovery.httpx.AsyncClient", FakeAsyncClient)

    async def _run():
        await db_manager.ensure_default_tenant()
        payload = await build_discovery_registration_payload()
        assert payload["type"] == "events"
        assert payload["ui_url"] == payload["endpoint_url"]
        assert payload["mcp_url"] == f"{payload['endpoint_url']}/mcp"
        assert payload["openapi_url"] == f"{payload['endpoint_url']}/openapi.json"
        assert payload["endpoints"]["health"] == f"{payload['endpoint_url']}/health"
        assert "canva_connector" in payload["capabilities"]
        assert "/api/v1/canva/table/upcoming" in payload["metadata"]["canva_connector"]["table_endpoints"]

        disc = TunnusDiscoveryClient()
        assert await disc.register_once(payload) is True
        assert disc.is_registered is True
        assert await disc.send_heartbeat() is True
        assert await disc.deregister() is True
        assert disc.is_registered is False

    asyncio.run(_run())

    expected_auth = "Basic " + base64.b64encode(b"simple-event-funnel:disc-secret").decode("ascii")
    assert calls[0][0] == "PUT"
    assert calls[0][1] == "https://tunnus.example.fi/api/v1/discovery/services/simple-event-funnel"
    assert calls[0][3]["Authorization"] == expected_auth
    assert calls[1][0] == "POST"
    assert calls[1][1] == "https://tunnus.example.fi/api/v1/discovery/services/simple-event-funnel/heartbeat"
    assert calls[2][0] == "DELETE"
    assert calls[2][1] == "https://tunnus.example.fi/api/v1/discovery/services/simple-event-funnel"
