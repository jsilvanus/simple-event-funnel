import asyncio
import json
from datetime import datetime, timedelta, timezone
import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
import pytest
from httpx import AsyncClient, ASGITransport

from src.main import app
from src.database import db_manager
from src import auth as auth_module


@pytest.fixture(autouse=True)
def reset_state(monkeypatch):
    monkeypatch.delenv("ADMIN_TOKEN", raising=False)
    monkeypatch.delenv("PLATFORM_MCP_ENABLED", raising=False)
    monkeypatch.setenv("ADMIN_OIDC_ISSUER", "https://tunnus.example.fi")
    monkeypatch.setenv("TUNNUS_ISSUER", "https://tunnus.example.fi")
    db_manager._memory_tenants.clear()
    db_manager._memory_fallback.clear()
    db_manager._memory_sync_times.clear()
    yield
    db_manager._memory_tenants.clear()
    db_manager._memory_fallback.clear()
    db_manager._memory_sync_times.clear()


def _make_jwks_and_tokens(monkeypatch):
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    public_jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(private_key.public_key()))
    public_jwk["kid"] = "mcp-kid-1"

    async def fake_fetch_jwks(issuer: str):
        return {"keys": [public_jwk]}

    monkeypatch.setattr(auth_module, "_fetch_jwks", fake_fetch_jwks)

    now = datetime.now(timezone.utc)
    anon_token = jwt.encode(
        {
            "sub": "anon:abc",
            "anonymous": True,
            "amr": ["anonymous"],
            "scope": "openid mcp",
            "iss": "https://tunnus.example.fi",
            "aud": "simple-event-funnel",
            "exp": now + timedelta(minutes=10),
        },
        private_key,
        algorithm="RS256",
        headers={"kid": "mcp-kid-1"},
    )
    staff_token = jwt.encode(
        {
            "sub": "staff-1",
            "email": "staff@riihimaenseurakunta.fi",
            "groups": ["staff"],
            "scope": "openid email groups mcp",
            "iss": "https://tunnus.example.fi",
            "aud": "simple-event-funnel",
            "exp": now + timedelta(minutes=10),
        },
        private_key,
        algorithm="RS256",
        headers={"kid": "mcp-kid-1"},
    )
    superuser_token = jwt.encode(
        {
            "sub": "super-1",
            "email": "super@riihimaenseurakunta.fi",
            "groups": ["staff", "katrina-superuser"],
            "scope": "openid email groups mcp",
            "iss": "https://tunnus.example.fi",
            "aud": "simple-event-funnel",
            "exp": now + timedelta(minutes=10),
        },
        private_key,
        algorithm="RS256",
        headers={"kid": "mcp-kid-1"},
    )
    return anon_token, staff_token, superuser_token


def test_mcp_metadata_and_method_not_allowed():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            meta = await client.get("/.well-known/oauth-protected-resource")
            assert meta.status_code == 200
            data = meta.json()
            assert data["resource"].endswith("/mcp")
            assert "https://tunnus.example.fi" in data["authorization_servers"]

            t_meta = await client.get("/.well-known/oauth-protected-resource/riihimaki/mcp")
            assert t_meta.status_code == 200
            assert t_meta.json()["resource"].endswith("/riihimaki/mcp")

            get_mcp = await client.get("/mcp")
            assert get_mcp.status_code == 405
            assert get_mcp.headers["allow"] == "POST"

            get_t_mcp = await client.get("/riihimaki/mcp")
            assert get_t_mcp.status_code == 405
            assert get_t_mcp.headers["allow"] == "POST"

    asyncio.run(_run())


def test_per_tenant_public_mcp_and_toggle(monkeypatch):
    anon_token, _, _ = _make_jwks_and_tokens(monkeypatch)

    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # 1. Initialize & list tools on per-tenant public MCP
            init_res = await client.post(
                "/riihimaki/mcp",
                json={"jsonrpc": "2.0", "id": 1, "method": "initialize"},
            )
            assert init_res.status_code == 200
            assert init_res.json()["result"]["serverInfo"]["name"] == "sieve-mcp-riihimaki"

            tools_res = await client.post(
                "/mcp?tenant=riihimaki",
                json={"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
            )
            assert tools_res.status_code == 200
            tool_names = [t["name"] for t in tools_res.json()["result"]["tools"]]
            assert set(tool_names) == {"list_events", "get_event", "list_categories", "list_venues"}

            # 2. Public call without token works
            ev_res = await client.post(
                "/riihimaki/mcp",
                json={
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {"name": "list_events", "arguments": {"limit": 5}},
                },
            )
            assert ev_res.status_code == 200
            assert ev_res.json()["result"]["isError"] is False
            payload = json.loads(ev_res.json()["result"]["content"][0]["text"])
            assert payload["tenant"] == "riihimaki"
            assert payload["total"] > 0

            # 3. Anonymous Tunnus token also works on per-tenant public MCP
            anon_res = await client.post(
                "/mcp?tenant=riihimaki",
                headers={"Authorization": f"Bearer {anon_token}"},
                json={
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {"name": "list_venues", "arguments": {}},
                },
            )
            assert anon_res.status_code == 200
            assert anon_res.json()["result"]["isError"] is False

            # 4. Superuser tools are not available on per-tenant public MCP
            sync_res = await client.post(
                "/riihimaki/mcp",
                json={
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": {"name": "sync_tenant", "arguments": {}},
                },
            )
            assert sync_res.status_code == 200
            assert sync_res.json()["result"]["isError"] is True

            # 5. Toggle mcp_enabled off -> 404 on both /mcp?tenant= and /{tenant}/mcp
            upd = await client.put("/api/v1/admin/tenants/riihimaki", json={"mcp_enabled": False})
            assert upd.status_code == 200
            assert upd.json()["mcp_enabled"] is False

            assert (
                await client.post("/riihimaki/mcp", json={"jsonrpc": "2.0", "id": 6, "method": "initialize"})
            ).status_code == 404
            assert (
                await client.post("/mcp?tenant=riihimaki", json={"jsonrpc": "2.0", "id": 7, "method": "initialize"})
            ).status_code == 404

            # 6. Toggle mcp_enabled back on -> 200
            upd2 = await client.put("/api/v1/admin/tenants/riihimaki", json={"mcp_enabled": True})
            assert upd2.status_code == 200
            assert (
                await client.post("/riihimaki/mcp", json={"jsonrpc": "2.0", "id": 8, "method": "initialize"})
            ).status_code == 200

    asyncio.run(_run())


def test_platform_mcp_superuser_only_and_toggle(monkeypatch):
    anon_token, staff_token, superuser_token = _make_jwks_and_tokens(monkeypatch)

    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # 1. Unauthenticated tool call returns OAuth challenge
            unauth = await client.post(
                "/mcp",
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {"name": "list_tenants", "arguments": {}},
                },
            )
            assert unauth.status_code == 200
            res_unauth = unauth.json()["result"]
            assert res_unauth["isError"] is True
            assert "mcp/www_authenticate" in res_unauth["_meta"]

            # 2. Anonymous token is forbidden on platform MCP
            anon = await client.post(
                "/mcp",
                headers={"Authorization": f"Bearer {anon_token}"},
                json={
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "list_tenants", "arguments": {}},
                },
            )
            assert anon.json()["result"]["isError"] is True
            assert "superuser" in anon.json()["result"]["content"][0]["text"].lower()

            # 3. Regular staff without katrina-superuser is forbidden on platform MCP
            staff = await client.post(
                "/mcp",
                headers={"Authorization": f"Bearer {staff_token}"},
                json={
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {"name": "list_tenants", "arguments": {}},
                },
            )
            assert staff.json()["result"]["isError"] is True
            assert "superuser" in staff.json()["result"]["content"][0]["text"].lower()

            # 4. Superuser (katrina-superuser) succeeds on platform tools
            su_list = await client.post(
                "/mcp",
                headers={"Authorization": f"Bearer {superuser_token}"},
                json={
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {"name": "list_tenants", "arguments": {}},
                },
            )
            assert su_list.status_code == 200
            assert su_list.json()["result"]["isError"] is False
            tenants_data = json.loads(su_list.json()["result"]["content"][0]["text"])
            assert len(tenants_data["tenants"]) >= 1

            su_sync = await client.post(
                "/mcp",
                headers={"Authorization": f"Bearer {superuser_token}"},
                json={
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": {"name": "sync_tenant", "arguments": {"tenant": "riihimaki"}},
                },
            )
            assert su_sync.json()["result"]["isError"] is False

            # 5. Platform MCP toggle off via PLATFORM_MCP_ENABLED=false
            monkeypatch.setenv("PLATFORM_MCP_ENABLED", "false")
            disabled = await client.post("/mcp", json={"jsonrpc": "2.0", "id": 6, "method": "initialize"})
            assert disabled.status_code == 404

    asyncio.run(_run())
