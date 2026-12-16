import asyncio
import json
from datetime import datetime, timedelta, timezone
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from httpx import AsyncClient, ASGITransport

from src import auth as auth_module
from src.main import app
from src.database import db_manager


@pytest.fixture(autouse=True)
def reset_state(monkeypatch):
    monkeypatch.delenv("ADMIN_TOKEN", raising=False)
    monkeypatch.delenv("ADMIN_BEARER_TOKEN", raising=False)
    monkeypatch.delenv("ADMIN_OIDC_CLIENT_ID", raising=False)
    monkeypatch.delenv("PARISH_OIDC_CLIENT_ID", raising=False)
    db_manager._memory_tenants.clear()
    db_manager._memory_fallback.clear()
    db_manager._memory_sync_times.clear()
    db_manager._memory_targets.clear()
    db_manager._memory_overrides.clear()
    db_manager._memory_publish_logs.clear()
    db_manager._memory_media.clear()
    yield
    db_manager._memory_tenants.clear()
    db_manager._memory_fallback.clear()
    db_manager._memory_sync_times.clear()
    db_manager._memory_targets.clear()
    db_manager._memory_overrides.clear()
    db_manager._memory_publish_logs.clear()
    db_manager._memory_media.clear()


def test_parish_ui_routes_served():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            r1 = await client.get("/parish")
            assert r1.status_code == 200
            assert "Parish Publishing" in r1.text

            r2 = await client.get("/parish/riihimaki")
            assert r2.status_code == 200
            assert "Parish Publishing" in r2.text

    asyncio.run(_run())


def test_parish_targets_write_only_credentials_and_source_tokens():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # Create tenant
            res = await client.post(
                "/api/v1/admin/tenants",
                json={
                    "id": "srk-parish",
                    "name": "Riihimäen seurakunta",
                    "source_type": "kirkon-tapahtumat",
                    "base_url": "https://api.kirkontapahtumat.example.fi",
                    "mock_mode": "always",
                    "staff_groups": ["riihimaki-staff"],
                },
            )
            assert res.status_code == 201

            # Update source credentials via parish endpoint (write-only)
            src_res = await client.put(
                "/api/v1/parish/srk-parish/source-credentials",
                json={
                    "tunnus": "katrina-token-xyz",
                    "bearer_token": "kt-bearer-secret",
                    "email": "viestinta@evl.fi",
                    "password": "parish-secret-pw",
                },
            )
            assert src_res.status_code == 200
            src_body = src_res.json()
            assert src_body["has_tunnus"] is True
            assert src_body["has_source_bearer_token"] is True
            assert src_body["has_source_password"] is True
            raw_text = json.dumps(src_body)
            assert "katrina-token-xyz" not in raw_text
            assert "kt-bearer-secret" not in raw_text
            assert "parish-secret-pw" not in raw_text

            # Context also never leaks secret values
            ctx_res = await client.get("/api/v1/parish/srk-parish/context")
            assert ctx_res.status_code == 200
            ctx_text = ctx_res.text
            assert "katrina-token-xyz" not in ctx_text
            assert "kt-bearer-secret" not in ctx_text
            assert "parish-secret-pw" not in ctx_text

            # Create Townbase/Menoinfo target with credentials
            tgt_res = await client.post(
                "/api/v1/parish/srk-parish/targets",
                json={
                    "id": "menoinfo",
                    "name": "Menoinfo (Häme)",
                    "target_type": "townbase",
                    "default_publish_state": "draft",
                    "config": {"base_url": "https://hame.menoinfo.fi", "mock_mode": "always"},
                    "credentials": {"email": "viestinta@evl.fi", "password": "tb-secret-password"},
                },
            )
            assert tgt_res.status_code == 201
            tgt_json = tgt_res.json()
            assert tgt_json["has_credentials"] is True
            assert "password" in tgt_json["credential_keys"]
            assert "tb-secret-password" not in json.dumps(tgt_json)

            # Partial target update without password preserves existing password
            upd_res = await client.put(
                "/api/v1/parish/srk-parish/targets/menoinfo",
                json={"name": "Menoinfo Häme Updated", "credentials": {"email": "new@evl.fi"}},
            )
            assert upd_res.status_code == 200
            stored_tgt = await db_manager.get_target("srk-parish", "menoinfo")
            assert stored_tgt.credentials["password"] == "tb-secret-password"
            assert stored_tgt.credentials["email"] == "new@evl.fi"

    asyncio.run(_run())


def test_parish_overrides_media_preview_and_multi_target_publish():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            await client.post(
                "/api/v1/admin/tenants",
                json={
                    "id": "srk-pub",
                    "name": "Riihimäen seurakunta",
                    "source_type": "kirkon-tapahtumat",
                    "base_url": "https://api.kirkontapahtumat.example.fi",
                    "mock_mode": "always",
                },
            )
            await client.post(
                "/api/v1/parish/srk-pub/targets",
                json={
                    "id": "menoinfo",
                    "name": "Menoinfo",
                    "target_type": "townbase",
                    "default_publish_state": "draft",
                    "config": {"base_url": "https://hame.menoinfo.fi", "mock_mode": "always"},
                },
            )
            await client.post(
                "/api/v1/parish/srk-pub/targets",
                json={
                    "id": "linked-events",
                    "name": "Linked Events",
                    "target_type": "linked-events",
                    "default_publish_state": "published",
                    "config": {"base_url": "https://api.hel.fi/linkedevents/v1", "mock_mode": "always"},
                },
            )

            # Browse events
            ev_list = await client.get("/api/v1/parish/srk-pub/events")
            assert ev_list.status_code == 200
            items = ev_list.json()["items"]
            assert len(items) > 0
            event_id = items[0]["event"]["id"]

            # Upload custom image
            png_bytes = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR"
            up_res = await client.post(
                "/api/v1/parish/srk-pub/media",
                files={"file": ("poster.png", png_bytes, "image/png")},
                data={"event_id": event_id},
            )
            assert up_res.status_code == 201
            asset = up_res.json()
            assert asset["public_url"].endswith(f"/api/v1/media/{asset['id']}")

            # Verify image bytes can be fetched
            img_res = await client.get(f"/api/v1/media/{asset['id']}")
            assert img_res.status_code == 200
            assert img_res.content == png_bytes

            # Save target-specific override for Menoinfo only
            ov_res = await client.put(
                f"/api/v1/parish/srk-pub/events/{event_id}/overrides/menoinfo",
                json={
                    "included": True,
                    "publish_state": "draft",
                    "title_override": "Custom Menoinfo Title",
                    "image_url": asset["public_url"],
                    "image_asset_id": asset["id"],
                    "target_categories": ["music"],
                },
            )
            assert ov_res.status_code == 200

            # Preview Menoinfo payload
            prev_res = await client.post(f"/api/v1/parish/srk-pub/events/{event_id}/preview/menoinfo")
            assert prev_res.status_code == 200
            prev_payload = prev_res.json()["payload"]
            assert prev_payload["alt"]["fi"]["name"] == "Custom Menoinfo Title"
            assert prev_payload["imageExternalUrl"] == asset["public_url"]
            assert prev_payload["saveAsDraft"] is True

            # Publish to both targets
            pub_res = await client.post(
                f"/api/v1/parish/srk-pub/events/{event_id}/publish",
                json={"target_ids": ["menoinfo", "linked-events"], "mode_override": "published"},
            )
            assert pub_res.status_code == 200
            results = pub_res.json()["results"]
            assert len(results) == 2
            assert all(r["ok"] for r in results)

            # Audit log records both
            logs_res = await client.get(f"/api/v1/parish/srk-pub/publish-logs?event_id={event_id}")
            assert logs_res.status_code == 200
            logs = logs_res.json()
            assert len(logs) == 2
            assert {l["target_id"] for l in logs} == {"menoinfo", "linked-events"}

    asyncio.run(_run())


def test_parish_bearer_auth_enforcement():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            await client.post(
                "/api/v1/admin/tenants",
                json={
                    "id": "srk-locked",
                    "name": "Locked Parish",
                    "source_type": "kirkon-tapahtumat",
                    "base_url": "https://api.kirkontapahtumat.example.fi",
                    "mock_mode": "always",
                    "auth_mode": "bearer",
                    "api_bearer_key": "parish-key-123",
                },
            )
            unauth = await client.get("/api/v1/parish/srk-locked/context")
            assert unauth.status_code == 401

            auth = await client.get(
                "/api/v1/parish/srk-locked/context",
                headers={"X-Tenant-Key": "parish-key-123"},
            )
            assert auth.status_code == 200

    asyncio.run(_run())


def test_parish_hierarchical_tunnus_scopes(monkeypatch):
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    public_jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(private_key.public_key()))
    public_jwk["kid"] = "parish-kid-1"

    async def fake_fetch_jwks(issuer: str):
        return {"keys": [public_jwk]}

    monkeypatch.setattr(auth_module, "_fetch_jwks", fake_fetch_jwks)
    monkeypatch.setenv("PARISH_OIDC_CLIENT_ID", "sieve-parish-ui")
    monkeypatch.setenv("ADMIN_OIDC_CLIENT_ID", "sieve-parish-ui")
    monkeypatch.setenv("ADMIN_OIDC_ISSUER", "https://tunnus.example.fi")

    def make_tok(groups):
        now = datetime.now(timezone.utc)
        return jwt.encode(
            {
                "sub": "user-1",
                "email": "staff@evl.fi",
                "iss": "https://tunnus.example.fi",
                "aud": "sieve-parish-ui",
                "groups": groups,
                "exp": now + timedelta(minutes=10),
            },
            private_key,
            algorithm="RS256",
            headers={"kid": "parish-kid-1"},
        )

    read_tok = make_tok(["parish/srk-a/sieve-read"])
    write_tok = make_tok(["parish/srk-a/sieve-write"])
    config_tok = make_tok(["parish/srk-a/sieve-config"])
    admin_tok = make_tok(["parish/srk-a/sieve-admin"])

    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            for tid in ("srk-a", "srk-b"):
                res = await client.post(
                    "/api/v1/admin/tenants",
                    headers={"Authorization": f"Bearer {admin_tok}"},
                    json={
                        "id": tid,
                        "name": f"Parish {tid}",
                        "source_type": "kirkon-tapahtumat",
                        "base_url": "https://api.kirkontapahtumat.example.fi",
                        "mock_mode": "always",
                    },
                )
                assert res.status_code == 201

            # sieve-read: read OK, write/config 403, cross-tenant 403
            r_ctx = await client.get("/api/v1/parish/srk-a/context", headers={"Authorization": f"Bearer {read_tok}"})
            assert r_ctx.status_code == 200
            assert r_ctx.json()["user"]["role"] == "read"
            assert r_ctx.json()["user"]["permissions"] == ["read"]
            assert (await client.post("/api/v1/parish/srk-a/sync", headers={"Authorization": f"Bearer {read_tok}"})).status_code == 403
            assert (await client.get("/api/v1/parish/srk-b/context", headers={"Authorization": f"Bearer {read_tok}"})).status_code == 403

            # sieve-write: read + write OK, config 403
            assert (await client.post("/api/v1/parish/srk-a/sync", headers={"Authorization": f"Bearer {write_tok}"})).status_code == 200
            assert (await client.put(
                "/api/v1/parish/srk-a/source-credentials",
                json={"tunnus": "new-tok"},
                headers={"Authorization": f"Bearer {write_tok}"},
            )).status_code == 403

            # sieve-config: read + write + config OK on srk-a, 403 on srk-b and /admin
            assert (await client.put(
                "/api/v1/parish/srk-a/source-credentials",
                json={"tunnus": "new-tok"},
                headers={"Authorization": f"Bearer {config_tok}"},
            )).status_code == 200
            assert (await client.post(
                "/api/v1/parish/srk-a/targets",
                json={"id": "wh", "name": "Webhook", "target_type": "webhook", "config": {"mock_mode": "always"}},
                headers={"Authorization": f"Bearer {config_tok}"},
            )).status_code == 201
            assert (await client.get("/api/v1/parish/srk-b/context", headers={"Authorization": f"Bearer {config_tok}"})).status_code == 403
            assert (await client.get("/api/v1/admin/tenants", headers={"Authorization": f"Bearer {config_tok}"})).status_code == 403

            # sieve-admin: multi-tenant admin across srk-a, srk-b, and /admin
            a_ctx = await client.get("/api/v1/parish/srk-a/context", headers={"Authorization": f"Bearer {admin_tok}"})
            assert a_ctx.status_code == 200
            assert a_ctx.json()["user"]["permissions"] == ["read", "write", "config", "admin"]
            assert (await client.get("/api/v1/parish/srk-b/context", headers={"Authorization": f"Bearer {admin_tok}"})).status_code == 200
            assert (await client.get("/api/v1/admin/tenants", headers={"Authorization": f"Bearer {admin_tok}"})).status_code == 200

    asyncio.run(_run())


def test_enforce_draft_only_overrides_publish_mode_and_returns_link():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            await client.post(
                "/api/v1/admin/tenants",
                json={
                    "id": "srk-draft",
                    "name": "Draft Parish",
                    "source_type": "kirkon-tapahtumat",
                    "base_url": "https://api.kirkontapahtumat.example.fi",
                    "mock_mode": "always",
                },
            )
            await client.post(
                "/api/v1/parish/srk-draft/targets",
                json={
                    "id": "menoinfo",
                    "name": "Menoinfo",
                    "target_type": "townbase",
                    "default_publish_state": "published",
                    "config": {
                        "base_url": "https://hame.menoinfo.fi",
                        "mock_mode": "always",
                        "enforce_draft_only": True,
                    },
                },
            )
            events = (await client.get("/api/v1/parish/srk-draft/events")).json()["items"]
            ev_id = events[0]["event"]["id"]

            # Preview with ?mode=published must still force draft
            prev = await client.post(f"/api/v1/parish/srk-draft/events/{ev_id}/preview/menoinfo?mode=published")
            assert prev.status_code == 200
            assert prev.json()["publish_state"] == "draft"
            assert prev.json()["enforce_draft_only"] is True
            assert prev.json()["payload"]["saveAsDraft"] is True

            # Publish with mode_override="published" must still force draft and return external_url
            pub = await client.post(
                f"/api/v1/parish/srk-draft/events/{ev_id}/publish",
                json={"target_ids": ["menoinfo"], "mode_override": "published"},
            )
            assert pub.status_code == 200
            res = pub.json()["results"][0]
            assert res["ok"] is True
            assert res["action"] == "draft"
            assert res["publish_state"] == "draft"
            assert res["enforce_draft_only"] is True
            assert res["external_url"].startswith("https://hame.menoinfo.fi/fi-FI/event/")

    asyncio.run(_run())


def test_parish_toggle_katrina_and_kirkon_tapahtumat_separately():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            await client.post(
                "/api/v1/admin/tenants",
                json={
                    "id": "srk-src",
                    "name": "Source Toggle Parish",
                    "source_type": "katrina",
                    "base_url": "https://www.katrina.fi/data/srk/riihimaki/lehteen",
                    "srknimi": "riihimaki",
                    "mock_mode": "always",
                },
            )
            upd = await client.put(
                "/api/v1/parish/srk-src/sources",
                json={
                    "katrina": {
                        "enabled": False,
                        "parish_id": "riihimaki",
                        "base_url": "https://www.katrina.fi/data/srk/riihimaki/lehteen",
                    },
                    "kirkon_tapahtumat": {
                        "enabled": True,
                        "base_url": "https://kirkontapahtumat.fi/api/v2/sieve",
                        "token": "kt-secret-token-42",
                    },
                },
            )
            assert upd.status_code == 200
            sc = upd.json()["sources_config"]
            assert sc["katrina"]["enabled"] is False
            assert sc["katrina"]["parish_id"] == "riihimaki"
            assert sc["kirkon_tapahtumat"]["enabled"] is True
            assert sc["kirkon_tapahtumat"]["has_token"] is True
            assert "kt-secret-token-42" not in json.dumps(sc)

            # Updating without token preserves existing token
            upd2 = await client.put(
                "/api/v1/parish/srk-src/sources",
                json={
                    "katrina": {"enabled": True, "parish_id": "hausjarvi", "base_url": "https://www.katrina.fi/data/srk/hausjarvi/lehteen"},
                    "kirkon_tapahtumat": {"enabled": True, "base_url": "https://kirkontapahtumat.fi/api/v2/sieve"},
                },
            )
            assert upd2.status_code == 200
            assert upd2.json()["sources_config"]["kirkon_tapahtumat"]["has_token"] is True
            stored = await db_manager.get_tenant("srk-src")
            kt_src = next(s for s in stored.sources if s.type == "kirkon-tapahtumat")
            assert kt_src.source_config["bearer_token"] == "kt-secret-token-42"

    asyncio.run(_run())


def test_parish_self_settings_and_admin_bearer_token(monkeypatch):
    monkeypatch.setenv("ADMIN_BEARER_TOKEN", "staging-agent-bearer-xyz")

    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # Admin endpoint requires ADMIN_BEARER_TOKEN
            assert (await client.get("/api/v1/admin/tenants")).status_code == 401
            create_res = await client.post(
                "/api/v1/admin/tenants",
                headers={"Authorization": "Bearer staging-agent-bearer-xyz"},
                json={
                    "id": "srk-set",
                    "name": "Initial Parish",
                    "source_type": "katrina",
                    "base_url": "https://www.katrina.fi/data/srk/riihimaki/lehteen",
                    "mock_mode": "always",
                    "enabled": True,
                },
            )
            assert create_res.status_code == 201

            # Parish updates its own settings (name, maps, mcp_enabled) without slug/enabled
            upd = await client.put(
                "/api/v1/parish/srk-set/settings",
                json={
                    "id": "hacked-slug",
                    "enabled": False,
                    "name": "Updated Parish Name",
                    "public_url": "https://events.example.fi",
                    "mcp_enabled": False,
                    "maps": {
                        "enabled": True,
                        "base_url": "https://maps.example.fi",
                        "bearer_token": "map-secret-123",
                        "tenant": "srk-set",
                    },
                },
            )
            assert upd.status_code == 200
            s = upd.json()["settings"]
            assert s["id"] == "srk-set"
            assert s["name"] == "Updated Parish Name"
            assert s["mcp_enabled"] is False
            assert s["maps"]["enabled"] is True
            assert s["maps"]["has_bearer_token"] is True
            assert "map-secret-123" not in json.dumps(s)

            # Updating maps without bearer_token preserves existing map token, and tenant remains enabled
            upd2 = await client.put(
                "/api/v1/parish/srk-set/settings",
                json={"maps": {"enabled": True, "base_url": "https://maps2.example.fi", "bearer_token": ""}},
            )
            assert upd2.status_code == 200
            stored = await db_manager.get_tenant("srk-set")
            assert stored.id == "srk-set"
            assert stored.enabled is True
            assert stored.maps.bearer_token == "map-secret-123"

    asyncio.run(_run())
