import asyncio
import json
from datetime import datetime, timedelta, timezone
import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
import pytest
from httpx import AsyncClient, ASGITransport

from src.main import app, invalidate_tenant_cache
from src.database import db_manager
from src import auth as auth_module


@pytest.fixture(autouse=True)
def reset_in_memory_state(monkeypatch):
    monkeypatch.delenv("ADMIN_TOKEN", raising=False)
    monkeypatch.delenv("ADMIN_OIDC_CLIENT_ID", raising=False)
    monkeypatch.delenv("ADMIN_OIDC_ISSUER", raising=False)
    monkeypatch.delenv("ADMIN_OIDC_ADMIN_GROUPS", raising=False)
    monkeypatch.delenv("ADMIN_OIDC_ROLE_MAP", raising=False)
    db_manager._memory_tenants.clear()
    db_manager._memory_fallback.clear()
    db_manager._memory_sync_times.clear()
    yield
    db_manager._memory_tenants.clear()
    db_manager._memory_fallback.clear()
    db_manager._memory_sync_times.clear()


def test_admin_ui_served():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            res = await client.get("/admin")
            assert res.status_code == 200
            assert "text/html" in res.headers["content-type"]
            assert "SiEvE" in res.text
            assert "simple-event-funnel" in res.text
            assert "<dialog" in res.text

    asyncio.run(_run())


def test_multi_tenant_crud_and_isolation():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # 1. Default tenant is bootstrapped automatically
            pub_res = await client.get("/api/v1/tenants")
            assert pub_res.status_code == 200
            pub_tenants = pub_res.json()
            assert len(pub_tenants) == 1
            assert pub_tenants[0]["id"] == "riihimaki"
            assert pub_tenants[0]["is_default"] is True

            # 2. Create second tenant with Katrina www-module IDs and endpoints
            create_res = await client.post(
                "/api/v1/admin/tenants",
                json={
                    "id": "hausjarvi",
                    "name": "Hausjärven seurakunta",
                    "base_url": "https://www.katrina.fi/data/srk/hausjarvi/lehteen",
                    "srktunnus": "srk",
                    "srknimi": "hausjarvi",
                    "tunnus": "secret-token-9876",
                    "paaryhma": "42",
                    "events_endpoint": "lehteen.php",
                    "groups_endpoint": "paaryhmat.php",
                    "mock_mode": "always",
                    "enabled": True,
                    "is_default": False,
                },
            )
            assert create_res.status_code == 201
            created = create_res.json()
            assert created["id"] == "hausjarvi"
            assert created["srktunnus"] == "srk"
            assert created["srknimi"] == "hausjarvi"
            assert created["paaryhma"] == "42"
            assert created["has_tunnus"] is True
            assert "secret-token-9876" not in created["tunnus_masked"]
            assert created["tunnus_masked"].endswith("9876")

            # 3. Query events & categories for the new tenant via ?tenant= and X-Tenant-ID
            ev_res = await client.get("/api/v1/events?tenant=hausjarvi")
            assert ev_res.status_code == 200
            assert ev_res.json()["total"] > 0

            cat_res = await client.get("/api/v1/categories", headers={"X-Tenant-ID": "hausjarvi"})
            assert cat_res.status_code == 200
            assert cat_res.json()["main_groups"][0]["paaryhma"] == "Hausjärven seurakunta"

            # 4. Unknown tenant returns 404
            unknown_res = await client.get("/api/v1/events?tenant=nonexistent")
            assert unknown_res.status_code == 404

            # 5. Update tenant without sending tunnus preserves existing secret
            upd_res = await client.put(
                "/api/v1/admin/tenants/hausjarvi",
                json={"name": "Hausjärvi Updated", "paaryhma": "7"},
            )
            assert upd_res.status_code == 200
            updated = upd_res.json()
            assert updated["name"] == "Hausjärvi Updated"
            assert updated["paaryhma"] == "7"
            assert updated["has_tunnus"] is True
            assert updated["tunnus_masked"].endswith("9876")

            # 6. Test connection endpoint
            test_res = await client.post("/api/v1/admin/tenants/hausjarvi/test")
            assert test_res.status_code == 200
            test_data = test_res.json()
            assert test_data["ok"] is True
            assert test_data["events_count"] > 0

            # 7. Sync endpoint for specific tenant
            sync_res = await client.post("/api/v1/admin/tenants/hausjarvi/sync")
            assert sync_res.status_code == 200
            assert sync_res.json()["tenant_id"] == "hausjarvi"

            # 8. Disabled tenant returns 404 on public API
            dis_res = await client.put("/api/v1/admin/tenants/hausjarvi", json={"enabled": False})
            assert dis_res.status_code == 200
            dis_ev = await client.get("/api/v1/events?tenant=hausjarvi")
            assert dis_ev.status_code == 404

            # 9. Delete tenant
            del_res = await client.delete("/api/v1/admin/tenants/hausjarvi")
            assert del_res.status_code == 200
            invalidate_tenant_cache("hausjarvi")

            # 10. Cannot delete last remaining tenant
            del_last = await client.delete("/api/v1/admin/tenants/riihimaki")
            assert del_last.status_code == 400

    asyncio.run(_run())


def test_admin_auth_enforcement(monkeypatch):
    monkeypatch.setenv("ADMIN_TOKEN", "super-secret-admin")

    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            status_unauth = await client.get("/api/v1/admin/auth/status")
            assert status_unauth.status_code == 200
            status_json = status_unauth.json()
            assert status_json["auth_required"] is True
            assert status_json["authenticated"] is False
            assert status_json["legacy_enabled"] is True
            assert status_json["oidc"]["enabled"] is False

            no_tok = await client.get("/api/v1/admin/tenants")
            assert no_tok.status_code == 401

            bad_tok = await client.get("/api/v1/admin/tenants", headers={"X-Admin-Token": "wrong"})
            assert bad_tok.status_code == 401

            good_tok = await client.get("/api/v1/admin/tenants", headers={"X-Admin-Token": "super-secret-admin"})
            assert good_tok.status_code == 200

            bearer_tok = await client.get(
                "/api/v1/admin/tenants",
                headers={"Authorization": "Bearer super-secret-admin"},
            )
            assert bearer_tok.status_code == 200

    asyncio.run(_run())


def test_per_tenant_bearer_auth():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # Create a tenant with bearer auth
            res = await client.post(
                "/api/v1/admin/tenants",
                json={
                    "id": "loppi",
                    "name": "Lopen seurakunta",
                    "base_url": "https://www.katrina.fi/data/srk/loppi/lehteen",
                    "auth_mode": "bearer",
                    "api_bearer_key": "loppi-secret-key-5678",
                    "mock_mode": "always",
                },
            )
            assert res.status_code == 201
            data = res.json()
            assert data["auth_mode"] == "bearer"
            assert data["has_api_bearer_key"] is True
            assert "loppi-secret-key-5678" not in data["api_bearer_key_masked"]
            assert data["api_bearer_key_masked"].endswith("5678")

            # Unauthenticated request to default tenant (auth_mode='none') still succeeds
            def_res = await client.get("/api/v1/events")
            assert def_res.status_code == 200

            # Unauthenticated or wrong-key request to 'loppi' returns 401
            unauth = await client.get("/api/v1/events?tenant=loppi")
            assert unauth.status_code == 401

            wrong = await client.get(
                "/api/v1/events?tenant=loppi",
                headers={"Authorization": "Bearer wrong-key"},
            )
            assert wrong.status_code == 401

            # Valid bearer key succeeds
            ok = await client.get(
                "/api/v1/events?tenant=loppi",
                headers={"Authorization": "Bearer loppi-secret-key-5678"},
            )
            assert ok.status_code == 200

            # Updating tenant without api_bearer_key preserves existing key
            upd = await client.put(
                "/api/v1/admin/tenants/loppi",
                json={"name": "Loppi Updated"},
            )
            assert upd.status_code == 200
            assert upd.json()["api_bearer_key_masked"].endswith("5678")

            ok_after = await client.get(
                "/api/v1/canva/table/upcoming?tenant=loppi",
                headers={"Authorization": "Bearer loppi-secret-key-5678"},
            )
            assert ok_after.status_code == 200

    asyncio.run(_run())


def test_per_tenant_tunnus_jwt_auth(monkeypatch):
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    public_jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(private_key.public_key()))
    public_jwk["kid"] = "test-kid-1"

    async def fake_fetch_jwks(issuer: str):
        return {"keys": [public_jwk]}

    monkeypatch.setattr(auth_module, "_fetch_jwks", fake_fetch_jwks)

    now = datetime.now(timezone.utc)
    valid_token = jwt.encode(
        {
            "sub": "service-canva-pieco",
            "iss": "https://tunnus.example.fi",
            "aud": "simple-event-funnel",
            "scope": "events:read",
            "exp": now + timedelta(minutes=10),
        },
        private_key,
        algorithm="RS256",
        headers={"kid": "test-kid-1"},
    )
    personal_token_without_service_scope = jwt.encode(
        {
            "sub": "person-123",
            "iss": "https://tunnus.example.fi",
            "aud": "simple-event-funnel",
            "scope": "openid profile",
            "exp": now + timedelta(minutes=10),
        },
        private_key,
        algorithm="RS256",
        headers={"kid": "test-kid-1"},
    )
    wrong_aud_token = jwt.encode(
        {
            "sub": "service-canva-pieco",
            "iss": "https://tunnus.example.fi",
            "aud": "other-service",
            "scope": "events:read",
            "exp": now + timedelta(minutes=10),
        },
        private_key,
        algorithm="RS256",
        headers={"kid": "test-kid-1"},
    )

    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            res = await client.post(
                "/api/v1/admin/tenants",
                json={
                    "id": "janakkala",
                    "name": "Janakkalan seurakunta",
                    "base_url": "https://www.katrina.fi/data/srk/janakkala/lehteen",
                    "auth_mode": "tunnus",
                    "tunnus_issuer": "https://tunnus.example.fi",
                    "tunnus_audience": "simple-event-funnel",
                    "mock_mode": "always",
                },
            )
            assert res.status_code == 201

            assert (await client.get("/api/v1/events?tenant=janakkala")).status_code == 401
            assert (
                await client.get(
                    "/api/v1/events?tenant=janakkala",
                    headers={"Authorization": f"Bearer {personal_token_without_service_scope}"},
                )
            ).status_code == 401
            assert (
                await client.get(
                    "/api/v1/events?tenant=janakkala",
                    headers={"Authorization": f"Bearer {wrong_aud_token}"},
                )
            ).status_code == 401

            ok = await client.get(
                "/api/v1/events?tenant=janakkala",
                headers={"Authorization": f"Bearer {valid_token}"},
            )
            assert ok.status_code == 200

    asyncio.run(_run())


def test_admin_oidc_and_legacy_dual_auth(monkeypatch):
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    public_jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(private_key.public_key()))
    public_jwk["kid"] = "admin-kid-1"

    async def fake_fetch_jwks(issuer: str):
        return {"keys": [public_jwk]}

    monkeypatch.setattr(auth_module, "_fetch_jwks", fake_fetch_jwks)
    monkeypatch.setenv("ADMIN_TOKEN", "legacy-admin-secret")
    monkeypatch.setenv("ADMIN_OIDC_CLIENT_ID", "katrina-tunneli-admin")
    monkeypatch.setenv("ADMIN_OIDC_ISSUER", "https://tunnus.example.fi")

    now = datetime.now(timezone.utc)
    superuser_jwt = jwt.encode(
        {
            "sub": "staff-1",
            "email": "admin@riihimaenseurakunta.fi",
            "iss": "https://tunnus.example.fi",
            "aud": "katrina-tunneli-admin",
            "groups": ["staff", "katrina-superuser"],
            "exp": now + timedelta(minutes=10),
        },
        private_key,
        algorithm="RS256",
        headers={"kid": "admin-kid-1"},
    )
    non_admin_jwt = jwt.encode(
        {
            "sub": "staff-2",
            "email": "viewer@riihimaenseurakunta.fi",
            "iss": "https://tunnus.example.fi",
            "aud": "katrina-tunneli-admin",
            "groups": ["staff"],
            "exp": now + timedelta(minutes=10),
        },
        private_key,
        algorithm="RS256",
        headers={"kid": "admin-kid-1"},
    )
    anon_jwt = jwt.encode(
        {
            "sub": "anon:123",
            "anonymous": True,
            "iss": "https://tunnus.example.fi",
            "aud": "katrina-tunneli-admin",
            "groups": ["katrina-superuser"],
            "exp": now + timedelta(minutes=10),
        },
        private_key,
        algorithm="RS256",
        headers={"kid": "admin-kid-1"},
    )

    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # 1. Auth status exposes both legacy and OIDC config
            st = await client.get("/api/v1/admin/auth/status")
            assert st.status_code == 200
            st_data = st.json()
            assert st_data["legacy_enabled"] is True
            assert st_data["oidc"]["enabled"] is True
            assert st_data["oidc"]["client_id"] == "katrina-tunneli-admin"
            assert "katrina-superuser" in st_data["oidc"]["admin_groups"]

            # 2. Missing credentials -> 401
            assert (await client.get("/api/v1/admin/tenants")).status_code == 401

            # 3. Legacy token still works
            legacy_res = await client.get(
                "/api/v1/admin/tenants",
                headers={"X-Admin-Token": "legacy-admin-secret"},
            )
            assert legacy_res.status_code == 200

            # 4. OIDC user without katrina-superuser -> 403
            non_admin_res = await client.get(
                "/api/v1/admin/tenants",
                headers={"Authorization": f"Bearer {non_admin_jwt}"},
            )
            assert non_admin_res.status_code == 403

            # 5. Anonymous token -> 403 even if tampered/claimed
            anon_res = await client.get(
                "/api/v1/admin/tenants",
                headers={"Authorization": f"Bearer {anon_jwt}"},
            )
            assert anon_res.status_code == 403

            # 6. OIDC user with katrina-superuser -> 200
            ok_res = await client.get(
                "/api/v1/admin/tenants",
                headers={"Authorization": f"Bearer {superuser_jwt}"},
            )
            assert ok_res.status_code == 200

            ok_st = await client.get(
                "/api/v1/admin/auth/status",
                headers={"Authorization": f"Bearer {superuser_jwt}"},
            )
            assert ok_st.status_code == 200
            assert ok_st.json()["authenticated"] is True
            assert ok_st.json()["auth_method"] == "oidc"
            assert ok_st.json()["user"]["email"] == "admin@riihimaenseurakunta.fi"

    asyncio.run(_run())


def test_tunnus_user_token_scoped_by_parish_groups(monkeypatch):
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    public_jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(private_key.public_key()))
    public_jwk["kid"] = "k1"

    async def fake_fetch_jwks(issuer: str):
        return {"keys": [public_jwk]}

    monkeypatch.setattr(auth_module, "_fetch_jwks", fake_fetch_jwks)
    now = datetime.now(timezone.utc)

    def tok(**extra):
        claims = {"sub": "u1", "iss": "https://tunnus.example.fi", "aud": "simple-event-funnel",
                  "scope": "openid profile", "exp": now + timedelta(minutes=10), **extra}
        return jwt.encode(claims, private_key, algorithm="RS256", headers={"kid": "k1"})

    member = tok(groups=["parish/janakkala/sieve-read"])
    other = tok(groups=["parish/hausjarvi/sieve-read"])
    service = tok(scope="events:read")
    nogroups = tok()

    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
            for tid in ("janakkala", "hausjarvi"):
                r = await c.post("/api/v1/admin/tenants", json={
                    "id": tid, "name": tid.title(), "base_url": "https://www.katrina.fi/x",
                    "auth_mode": "tunnus", "tunnus_issuer": "https://tunnus.example.fi",
                    "tunnus_audience": "simple-event-funnel", "mock_mode": "always"})
                assert r.status_code == 201

            def get(url, t):
                return c.get(url, headers={"Authorization": f"Bearer {t}"})

            assert (await get("/api/v1/events?tenant=janakkala", member)).status_code == 200
            assert (await get("/api/v1/events?tenant=hausjarvi", member)).status_code == 404
            assert (await get("/api/v1/events?tenant=janakkala", other)).status_code == 404
            assert (await get("/api/v1/events?tenant=janakkala", nogroups)).status_code == 401
            assert (await get("/api/v1/events?tenant=hausjarvi", service)).status_code == 200

            mine = (await get("/api/v1/tenants/mine", member)).json()
            assert [t["id"] for t in mine if t["auth_mode"] == "tunnus"] == ["janakkala"]
            assert mine[0]["parish"] in ("janakkala", "riihimaki")
            both = (await get("/api/v1/tenants/mine", service)).json()
            assert {"janakkala", "hausjarvi"} <= {t["id"] for t in both}
            anon = (await c.get("/api/v1/tenants/mine")).json()
            assert all(t["auth_mode"] == "none" for t in anon)
            # maps/tenants lists only map-capable tenants (these are Katrina tenants)
            assert (await get("/api/v1/maps/tenants", member)).json() == {"tenants": []}

    asyncio.run(_run())
