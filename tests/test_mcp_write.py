import asyncio
import json
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
import pytest
from httpx import AsyncClient, ASGITransport

from src.main import app
from src.database import db_manager
from src import auth as auth_module
from src.models import (
    PublishTargetConfig,
    SourceConfig,
    TenantConfig,
    UserServiceCredential,
)


@pytest.fixture(autouse=True)
def reset_state(monkeypatch):
    monkeypatch.delenv("ADMIN_TOKEN", raising=False)
    monkeypatch.delenv("ADMIN_BEARER_TOKEN", raising=False)
    monkeypatch.delenv("PLATFORM_MCP_ENABLED", raising=False)
    monkeypatch.setenv("ADMIN_OIDC_ISSUER", "https://tunnus.example.fi")
    monkeypatch.setenv("TUNNUS_ISSUER", "https://tunnus.example.fi")
    db_manager._memory_tenants.clear()
    db_manager._memory_fallback.clear()
    db_manager._memory_sync_times.clear()
    db_manager._memory_targets.clear()
    db_manager._memory_overrides.clear()
    db_manager._memory_publish_logs.clear()
    yield
    db_manager._memory_tenants.clear()
    db_manager._memory_fallback.clear()
    db_manager._memory_sync_times.clear()
    db_manager._memory_targets.clear()
    db_manager._memory_overrides.clear()
    db_manager._memory_publish_logs.clear()


def _make_tokens(monkeypatch) -> Dict[str, str]:
    monkeypatch.setenv("ADMIN_OIDC_CLIENT_ID", "sieve-mcp-client")
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    public_jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(private_key.public_key()))
    public_jwk["kid"] = "mcp-write-kid-1"

    async def fake_fetch_jwks(issuer: str):
        return {"keys": [public_jwk]}

    monkeypatch.setattr(auth_module, "_fetch_jwks", fake_fetch_jwks)
    now = datetime.now(timezone.utc)

    def _mint(claims: Dict[str, Any]) -> str:
        payload = {
            "iss": "https://tunnus.example.fi",
            "exp": now + timedelta(minutes=15),
            "azp": "sieve-mcp-client",
            **claims,
        }
        return jwt.encode(payload, private_key, algorithm="RS256", headers={"kid": "mcp-write-kid-1"})

    return {
        "anonymous": _mint({"sub": "anon:1", "anonymous": True, "scope": "openid mcp"}),
        "sieve_read": _mint({
            "sub": "reader-1",
            "email": "reader@riihimaenseurakunta.fi",
            "groups": ["parish/riihimaki/sieve-read"],
            "scope": "openid email groups mcp",
        }),
        "sieve_write": _mint({
            "sub": "writer-1",
            "email": "writer@riihimaenseurakunta.fi",
            "groups": ["parish/riihimaki/sieve-write"],
            "scope": "openid email groups mcp",
        }),
        "other_parish_write": _mint({
            "sub": "other-writer",
            "email": "other@example.fi",
            "groups": ["parish/other/sieve-write"],
            "scope": "openid email groups mcp",
        }),
        "service_read": _mint({
            "sub": "svc-reader",
            "scope": "events:read mcp",
        }),
        "service_write": _mint({
            "sub": "svc-writer",
            "scope": "events:write mcp",
        }),
    }


async def _mcp_call(client: AsyncClient, path: str, name: str, arguments: Dict[str, Any], token: str = "") -> Dict[str, Any]:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    res = await client.post(
        path,
        headers=headers,
        json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": arguments}},
    )
    assert res.status_code == 200
    return res.json()["result"]


async def _mcp_list_tools(client: AsyncClient, path: str, token: str = "") -> List[str]:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    res = await client.post(path, headers=headers, json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
    assert res.status_code == 200
    return [t["name"] for t in res.json()["result"]["tools"]]


def test_oauth_metadata_advertises_read_write_scopes():
    async def _run():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            res = await client.get("/.well-known/oauth-protected-resource/riihimaki/mcp")
            assert res.status_code == 200
            scopes = res.json()["scopes_supported"]
            for expected in ("events:read", "events:write", "mcp", "openid", "profile", "email", "groups"):
                assert expected in scopes

    asyncio.run(_run())


def test_mcp_rbac_read_vs_write_vs_anonymous_and_service_tokens(monkeypatch):
    tokens = _make_tokens(monkeypatch)

    async def _run():
        await db_manager.upsert_target(
            PublishTargetConfig(
                id="menoinfo-hame",
                tenant_id="riihimaki",
                name="Menoinfo Häme",
                target_type="townbase",
                enabled=True,
                default_publish_state="draft",
                config={"base_url": "https://hame.menoinfo.fi", "enforce_draft_only": True, "mock_mode": "always"},
                credentials={"email": "bot@example.fi", "password": "super-secret-password"},
            )
        )
        await db_manager.upsert_user_credential(
            UserServiceCredential(
                tenant_id="riihimaki",
                user_id="writer-1",
                resource_type="target",
                resource_id="menoinfo-hame",
                email="writer@menoinfo.fi",
                password="writer-secret",
            )
        )

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # 1. Unauthenticated caller sees only public read tools and gets OAuth challenge on staff/write tools
            anon_tools = await _mcp_list_tools(client, "/riihimaki/mcp")
            assert "list_publish_targets" not in anon_tools
            assert "create_menoinfo_event" not in anon_tools

            unauth_write = await _mcp_call(
                client,
                "/riihimaki/mcp",
                "create_menoinfo_event",
                {"title": "Test", "start_time": "2026-12-20T18:00:00+02:00"},
            )
            assert unauth_write["isError"] is True
            assert "mcp/www_authenticate" in unauth_write["_meta"]
            assert "events:write" in unauth_write["_meta"]["mcp/www_authenticate"][0]

            # 2. Anonymous Tunnus token cannot access staff read or write tools
            anon_targets = await _mcp_call(client, "/riihimaki/mcp", "list_publish_targets", {}, token=tokens["anonymous"])
            assert anon_targets["isError"] is True
            assert "forbidden" in anon_targets["content"][0]["text"].lower()

            anon_write = await _mcp_call(
                client,
                "/riihimaki/mcp",
                "create_linked_event",
                {"name": "Test", "start_time": "2026-12-20T18:00:00+02:00"},
                token=tokens["anonymous"],
            )
            assert anon_write["isError"] is True
            assert "forbidden" in anon_write["content"][0]["text"].lower()

            # 3. sieve-read user sees read tools + list_publish_targets/logs, but is blocked from write tools
            read_tools = await _mcp_list_tools(client, "/riihimaki/mcp", token=tokens["sieve_read"])
            assert "list_publish_targets" in read_tools
            assert "list_publish_logs" in read_tools
            assert "create_menoinfo_event" not in read_tools

            targets_res = await _mcp_call(client, "/riihimaki/mcp", "list_publish_targets", {}, token=tokens["sieve_read"])
            assert targets_res["isError"] is False
            targets_json = json.loads(targets_res["content"][0]["text"])
            assert len(targets_json["targets"]) == 1
            assert targets_json["targets"][0]["id"] == "menoinfo-hame"
            assert "super-secret-password" not in targets_res["content"][0]["text"]

            read_write_err = await _mcp_call(
                client,
                "/riihimaki/mcp",
                "create_menoinfo_event",
                {"title": "Blocked", "start_time": "2026-12-20T18:00:00+02:00"},
                token=tokens["sieve_read"],
            )
            assert read_write_err["isError"] is True
            assert "sieve-write" in read_write_err["content"][0]["text"]

            # 4. Cross-parish writer is blocked on riihimaki
            other_err = await _mcp_call(
                client,
                "/riihimaki/mcp",
                "create_menoinfo_event",
                {"title": "Cross parish", "start_time": "2026-12-20T18:00:00+02:00"},
                token=tokens["other_parish_write"],
            )
            assert other_err["isError"] is True
            assert "forbidden" in other_err["content"][0]["text"].lower()

            # 5. Service token with events:read can read targets, but cannot write
            svc_read_targets = await _mcp_call(client, "/riihimaki/mcp", "list_publish_targets", {}, token=tokens["service_read"])
            assert svc_read_targets["isError"] is False
            svc_read_write = await _mcp_call(
                client,
                "/riihimaki/mcp",
                "publish_event_to_targets",
                {"event_id": "1", "target_ids": ["menoinfo-hame"]},
                token=tokens["service_read"],
            )
            assert svc_read_write["isError"] is True

            # 6. sieve-write user sees write tools and can create Menoinfo draft (enforce_draft_only=True overrides save_as_draft=False)
            write_tools = await _mcp_list_tools(client, "/riihimaki/mcp", token=tokens["sieve_write"])
            assert {"create_menoinfo_event", "create_linked_event", "publish_event_to_targets"}.issubset(set(write_tools))

            created = await _mcp_call(
                client,
                "/riihimaki/mcp",
                "create_menoinfo_event",
                {
                    "title": "Joulukonsertti",
                    "start_time": "2026-12-20T18:00:00+02:00",
                    "venue": "Riihimäen kirkko",
                    "save_as_draft": False,
                },
                token=tokens["sieve_write"],
            )
            assert created["isError"] is False
            created_data = json.loads(created["content"][0]["text"])
            assert created_data["ok"] is True
            assert created_data["mode"] == "target"
            assert created_data["publish_state"] == "draft"
            assert created_data["save_as_draft"] is True
            assert created_data["enforce_draft_only"] is True
            assert created_data["mock_mode"] is True

            # 7. A service token cannot publish to Menoinfo, even with events:write.
            svc_created = await _mcp_call(
                client,
                "/riihimaki/mcp",
                "create_menoinfo_event",
                {"title": "Service Event", "start_time": "2026-12-21T18:00:00+02:00"},
                token=tokens["service_write"],
            )
            assert svc_created["isError"] is True
            assert "signed-in human" in svc_created["content"][0]["text"]

    asyncio.run(_run())


def test_mcp_list_all_sources_linked_events_and_publish_to_targets(monkeypatch):
    tokens = _make_tokens(monkeypatch)

    async def _run():
        tenant = TenantConfig(
            id="multi-parish",
            name="Multi Parish",
            base_url="https://katrina.example.fi",
            enabled=True,
            auth_mode="tunnus",
            mcp_enabled=True,
            sources=[
                SourceConfig(id="katrina", type="katrina", enabled=True, mock_mode="always"),
                SourceConfig(id="kt", type="kirkon-tapahtumat", enabled=True, mock_mode="always"),
                SourceConfig(
                    id="le",
                    type="linked-events",
                    enabled=True,
                    base_url="https://linked.example.fi/v1",
                    source_config={"publisher": "org:1", "api_key": "secret-le-key"},
                ),
            ],
        )
        await db_manager.upsert_tenant(tenant)

        # Configure targets for publish_event_to_targets
        await db_manager.upsert_target(
            PublishTargetConfig(
                id="menoinfo",
                tenant_id="multi-parish",
                name="Menoinfo",
                target_type="townbase",
                enabled=True,
                default_publish_state="published",
                config={"base_url": "https://hame.menoinfo.fi", "enforce_draft_only": True, "mock_mode": "always"},
            )
        )
        await db_manager.upsert_target(
            PublishTargetConfig(
                id="linked",
                tenant_id="multi-parish",
                name="Linked Events",
                target_type="linked-events",
                enabled=True,
                default_publish_state="draft",
                config={"base_url": "https://linked.example.fi/v1", "mock_mode": "always"},
            )
        )

        # Mock LinkedEventsClient.list_events & create_event so no network call is made
        from src.linked_events import LinkedEventsClient

        async def fake_le_list(self, start=None):
            return [
                {
                    "id": "le:101",
                    "name": {"fi": "Linked Event 101"},
                    "start_time": "2026-12-22T18:00:00Z",
                    "description": {"fi": "<p>Kuvaus</p>"},
                }
            ]

        async def fake_le_create(self, body):
            return {"id": "sieve:created-99", **body}

        monkeypatch.setattr(LinkedEventsClient, "list_events", fake_le_list)
        monkeypatch.setattr(LinkedEventsClient, "create_event", fake_le_create)

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # 1. Service token with events:read can read all enabled sources via source='all'
            all_res = await _mcp_call(
                client,
                "/multi-parish/mcp",
                "list_events",
                {"source": "all", "limit": 50},
                token=tokens["service_read"],
            )
            assert all_res["isError"] is False
            all_payload = json.loads(all_res["content"][0]["text"])
            assert all_payload["source"] == "all"
            assert set(all_payload["sources"]) == {"katrina", "kt", "le"}
            item_sources = {item["source"] for item in all_payload["items"]}
            assert {"katrina", "kt", "le"}.issubset(item_sources)

            # Pick an event from katrina to publish to both targets
            kat_event_id = next(i["id"] for i in all_payload["items"] if i["source"] == "katrina")

            # 2. A service token cannot publish to either personal service.
            pub_res = await _mcp_call(
                client,
                "/multi-parish/mcp",
                "publish_event_to_targets",
                {"event_id": kat_event_id, "target_ids": ["menoinfo", "linked"]},
                token=tokens["service_write"],
            )
            assert pub_res["isError"] is False
            pub_data = json.loads(pub_res["content"][0]["text"])
            assert len(pub_data["results"]) == 2
            assert next(r for r in pub_data["results"] if r["target_id"] == "linked")["ok"] is False
            assert "signed-in human" in next(
                r for r in pub_data["results"] if r["target_id"] == "linked"
            )["error"]
            menoinfo_res = next(r for r in pub_data["results"] if r["target_id"] == "menoinfo")
            assert menoinfo_res["ok"] is False
            assert "signed-in human" in menoinfo_res["error"]

            # 3. list_publish_logs returns the logged entries
            logs_res = await _mcp_call(
                client,
                "/multi-parish/mcp",
                "list_publish_logs",
                {"event_id": kat_event_id},
                token=tokens["service_read"],
            )
            assert logs_res["isError"] is False
            logs_data = json.loads(logs_res["content"][0]["text"])
            assert len(logs_data["logs"]) == 0

            # 4. create_linked_event against target
            le_target_res = await _mcp_call(
                client,
                "/multi-parish/mcp",
                "create_linked_event",
                {
                    "name": "Uusi Linked-tapahtuma",
                    "start_time": "2026-12-23T17:00:00+02:00",
                    "description": "Tervetuloa",
                    "location_id": "tprek:123",
                },
                token=tokens["service_write"],
            )
            assert le_target_res["isError"] is True
            assert "signed-in human" in le_target_res["content"][0]["text"]

            # 5. create_linked_event against source='le'
            le_src_res = await _mcp_call(
                client,
                "/multi-parish/mcp",
                "create_linked_event",
                {
                    "name": "Lähde Linked-tapahtuma",
                    "start_time": "2026-12-24T15:00:00+02:00",
                    "source": "le",
                },
                token=tokens["service_write"],
            )
            assert le_src_res["isError"] is True
            assert "signed-in human" in le_src_res["content"][0]["text"]

    asyncio.run(_run())
