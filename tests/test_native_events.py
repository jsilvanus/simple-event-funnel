"""Sieve-native events: a 'sieve' collection whose events are created inside Sieve (REST and MCP).

Covers CRUD through the parish routes, source isolation from imported collections, validation, soft delete,
the bearer-key gate, and the MCP write tools with their permission checks."""

import asyncio
import json

import pytest
from httpx import ASGITransport, AsyncClient

from src import main as main_module
from src.database import db_manager
from src.main import app
from src.models import SourceConfig, TenantConfig

from tests.test_mcp_write import _make_tokens, _mcp_call, _mcp_list_tools

COLLECTION = "own"
STORAGE_KEY = "nat/own"  # tenant has explicit sources, so keys are '<tenant>/<source>'


@pytest.fixture(autouse=True)
def reset_state(monkeypatch):
    monkeypatch.delenv("ADMIN_TOKEN", raising=False)
    monkeypatch.delenv("ADMIN_BEARER_TOKEN", raising=False)
    monkeypatch.delenv("PARISH_OIDC_CLIENT_ID", raising=False)
    monkeypatch.setenv("ADMIN_OIDC_ISSUER", "https://tunnus.example.fi")
    monkeypatch.setenv("TUNNUS_ISSUER", "https://tunnus.example.fi")

    def _clear():
        for store in (
            db_manager._memory_tenants,
            db_manager._memory_fallback,
            db_manager._memory_sync_times,
            db_manager._memory_sync_state,
            db_manager._memory_native,
        ):
            store.clear()
        main_module._l1_cache.clear()
        main_module._l1_timestamps.clear()

    _clear()
    yield
    _clear()


def _tenant(tenant_id: str = "nat", **extra) -> TenantConfig:
    return TenantConfig(
        id=tenant_id,
        name="Native parish",
        base_url="https://katrina.example.fi",
        enabled=True,
        sources=[
            SourceConfig(id="katrina", type="katrina", enabled=True, mock_mode="always"),
            SourceConfig(id=COLLECTION, type="sieve", enabled=True),
        ],
        **extra,
    )


def _client():
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


def _payload(**overrides):
    body = {
        "title": "Kesäkonsertti",
        "start_time": "2026-12-24T16:00",
        "end_time": "2026-12-24T17:30:00+02:00",
        "description": "Rivi 1\nRivi <b>2</b>",
        "venue": "Kirkko",
        "venue_address": "Kirkkotie 1",
        "category": "Konsertit",
        "url": "https://example.fi/konsertti",
    }
    body.update(overrides)
    return body


def test_create_list_edit_delete_round_trip():
    async def _run():
        await db_manager.upsert_tenant(_tenant())
        async with _client() as client:
            created = await client.post(f"/api/v1/parish/nat/events?source={COLLECTION}", json=_payload())
            assert created.status_code == 201, created.text
            body = created.json()
            ev = body["event"]
            assert ev["id"].startswith("sieve-") and len(ev["id"]) == len("sieve-") + 32
            assert ev["source"] == COLLECTION and body["source"] == COLLECTION
            # naive times are Helsinki time (+02:00 in December)
            assert ev["start_time"] == "2026-12-24T16:00:00+02:00"
            assert ev["end_time"] == "2026-12-24T17:30:00+02:00"
            assert ev["description_clean"] == "Rivi 1\nRivi <b>2</b>"
            assert "&lt;b&gt;" in ev["description_raw_html"]  # user text is escaped in the stored HTML
            assert ev["categories"] == ["Konsertit"] and ev["link_url"] == "https://example.fi/konsertti"
            event_id = ev["id"]

            listed = await client.get("/api/v1/parish/nat/events", params={"source": COLLECTION, "limit": 100})
            assert listed.status_code == 200
            assert [i["event"]["id"] for i in listed.json()["items"]] == [event_id]

            edited = await client.put(
                f"/api/v1/parish/nat/events/{event_id}?source={COLLECTION}",
                json={"venue": "Sali", "end_time": None},
            )
            assert edited.status_code == 200, edited.text
            ev2 = edited.json()["event"]
            assert ev2["venue"] == "Sali" and ev2["end_time"] is None
            assert ev2["title"] == "Kesäkonsertti"  # omitted fields are kept

            detail = await client.get(f"/api/v1/parish/nat/events/{event_id}", params={"source": COLLECTION})
            assert detail.status_code == 200 and detail.json()["event"]["venue"] == "Sali"

            deleted = await client.delete(f"/api/v1/parish/nat/events/{event_id}?source={COLLECTION}")
            assert deleted.status_code == 200
            assert deleted.json()["deleted"] is True

            after = await client.get("/api/v1/parish/nat/events", params={"source": COLLECTION, "limit": 100})
            assert after.json()["total"] == 0
            gone = await client.get(f"/api/v1/parish/nat/events/{event_id}", params={"source": COLLECTION})
            assert gone.status_code == 404
            again = await client.put(f"/api/v1/parish/nat/events/{event_id}?source={COLLECTION}", json={"venue": "x"})
            assert again.status_code == 404
            twice = await client.delete(f"/api/v1/parish/nat/events/{event_id}?source={COLLECTION}")
            assert twice.status_code == 404

            # soft delete: the row stays, marked deleted
            rec = db_manager._memory_native[STORAGE_KEY][event_id]
            assert rec.deleted is True

    asyncio.run(_run())


def test_collections_are_isolated_and_imported_collections_reject_writes():
    async def _run():
        await db_manager.upsert_tenant(_tenant())
        async with _client() as client:
            created = await client.post(f"/api/v1/parish/nat/events?source={COLLECTION}", json=_payload())
            event_id = created.json()["event"]["id"]

            # the imported Katrina collection never shows native events, and its own events are untouched
            katrina = await client.get("/api/v1/parish/nat/events", params={"source": "katrina", "limit": 100})
            assert katrina.status_code == 200
            assert event_id not in [i["event"]["id"] for i in katrina.json()["items"]]
            assert all(not i["event"]["id"].startswith("sieve-") for i in katrina.json()["items"])

            # writes against the imported collection are refused, for create, edit and delete
            bad_create = await client.post("/api/v1/parish/nat/events?source=katrina", json=_payload())
            assert bad_create.status_code == 400
            bad_put = await client.put(f"/api/v1/parish/nat/events/{event_id}?source=katrina", json={"venue": "x"})
            assert bad_put.status_code == 400
            bad_delete = await client.delete(f"/api/v1/parish/nat/events/{event_id}?source=katrina")
            assert bad_delete.status_code == 400

            # the native event is still there
            still = await client.get("/api/v1/parish/nat/events", params={"source": COLLECTION, "limit": 100})
            assert still.json()["total"] == 1

    asyncio.run(_run())


def test_validation_rejects_bad_input():
    async def _run():
        await db_manager.upsert_tenant(_tenant())
        async with _client() as client:
            url = f"/api/v1/parish/nat/events?source={COLLECTION}"
            assert (await client.post(url, json={"start_time": "2026-12-24T16:00"})).status_code == 422  # no title
            assert (await client.post(url, json=_payload(title=""))).status_code == 422
            assert (await client.post(url, json=_payload(description="x" * 5001))).status_code == 422

            end_before = await client.post(url, json=_payload(end_time="2026-12-24T15:00"))
            assert end_before.status_code == 400
            assert "end_time" in end_before.json()["detail"]

            bad_time = await client.post(url, json=_payload(start_time="not-a-date"))
            assert bad_time.status_code == 400

            bad_url = await client.post(url, json=_payload(url="javascript:alert(1)"))
            assert bad_url.status_code == 400

            # nothing was stored by the rejected requests
            listed = await client.get("/api/v1/parish/nat/events", params={"source": COLLECTION, "limit": 100})
            assert listed.json()["total"] == 0

            # editing into an invalid state is rejected too, and leaves the event unchanged
            ok = await client.post(url, json=_payload())
            event_id = ok.json()["event"]["id"]
            bad_edit = await client.put(
                f"/api/v1/parish/nat/events/{event_id}?source={COLLECTION}",
                json={"end_time": "2026-12-01T10:00"},
            )
            assert bad_edit.status_code == 400
            detail = await client.get(f"/api/v1/parish/nat/events/{event_id}", params={"source": COLLECTION})
            assert detail.json()["event"]["end_time"] == "2026-12-24T17:30:00+02:00"

            missing = await client.put(f"/api/v1/parish/nat/events/sieve-nope?source={COLLECTION}", json={"venue": "x"})
            assert missing.status_code == 404

    asyncio.run(_run())


def test_disabled_sieve_collection_is_not_writable():
    async def _run():
        tenant = _tenant()
        tenant = tenant.model_copy(update={"sources": [
            tenant.sources[0],
            SourceConfig(id=COLLECTION, type="sieve", enabled=False),
        ]})
        await db_manager.upsert_tenant(tenant)
        async with _client() as client:
            res = await client.post(f"/api/v1/parish/nat/events?source={COLLECTION}", json=_payload())
            assert res.status_code == 404

    asyncio.run(_run())


def test_bearer_tenant_requires_its_key_for_native_writes():
    async def _run():
        tenant = _tenant("nbearer", auth_mode="bearer", api_bearer_key="native-secret-key")
        await db_manager.upsert_tenant(tenant)
        async with _client() as client:
            url = f"/api/v1/parish/nbearer/events?source={COLLECTION}"
            no_key = await client.post(url, json=_payload())
            assert no_key.status_code in (401, 403)
            wrong_key = await client.post(url, json=_payload(), headers={"X-Tenant-Key": "nope"})
            assert wrong_key.status_code in (401, 403)
            with_key = await client.post(url, json=_payload(), headers={"X-Tenant-Key": "native-secret-key"})
            assert with_key.status_code == 201

    asyncio.run(_run())


def test_mcp_write_tools_follow_write_permission(monkeypatch):
    tokens = _make_tokens(monkeypatch)

    async def _run():
        tenant = _tenant("nmcp", auth_mode="tunnus", mcp_enabled=True)
        await db_manager.upsert_tenant(tenant)
        path = "/nmcp/mcp"
        async with _client() as client:
            # anonymous: OAuth challenge, not an event write
            anon = await _mcp_call(client, path, "create_sieve_event", {"title": "T", "start_time": "2026-12-24T16:00"})
            assert anon["isError"] is True
            assert "mcp/www_authenticate" in anon["_meta"]

            # sieve-read: forbidden, and the write tools are not even listed
            read_err = await _mcp_call(client, path, "create_sieve_event",
                                       {"title": "T", "start_time": "2026-12-24T16:00", "source": COLLECTION},
                                       token=tokens["sieve_read"])
            assert read_err["isError"] is True
            assert "forbidden" in read_err["content"][0]["text"].lower()
            assert "create_sieve_event" not in await _mcp_list_tools(client, path, token=tokens["sieve_read"])
            assert "create_sieve_event" in await _mcp_list_tools(client, path, token=tokens["service_write"])

            # service with events:write: create, update, delete through the shared helpers
            created = await _mcp_call(client, path, "create_sieve_event",
                                      {"title": "MCP-tapahtuma", "start_time": "2026-12-25T10:00", "venue": "Sali",
                                       "source": COLLECTION},
                                      token=tokens["service_write"])
            assert created["isError"] is False, created["content"][0]["text"]
            ev = json.loads(created["content"][0]["text"])["event"]
            event_id = ev["id"]
            assert event_id.startswith("sieve-") and ev["source"] == COLLECTION
            assert ev["start_time"] == "2026-12-25T10:00:00+02:00"

            listed = await _mcp_call(client, path, "list_events", {"source": COLLECTION, "limit": 100},
                                     token=tokens["service_write"])
            ids = [e["id"] for e in json.loads(listed["content"][0]["text"])["items"]] if not listed["isError"] else []
            assert event_id in ids

            updated = await _mcp_call(client, path, "update_sieve_event",
                                      {"event_id": event_id, "venue": None, "source": COLLECTION},
                                      token=tokens["service_write"])
            assert updated["isError"] is False, updated["content"][0]["text"]
            assert json.loads(updated["content"][0]["text"])["event"]["venue"] == "Native parish"

            deleted = await _mcp_call(client, path, "delete_sieve_event",
                                      {"event_id": event_id, "source": COLLECTION}, token=tokens["service_write"])
            assert deleted["isError"] is False
            again = await _mcp_call(client, path, "update_sieve_event",
                                    {"event_id": event_id, "title": "x", "source": COLLECTION},
                                    token=tokens["service_write"])
            assert again["isError"] is True

            # MCP refuses writes into an imported collection and validation errors come back as tool errors
            katrina = await _mcp_call(client, path, "create_sieve_event",
                                      {"title": "T", "start_time": "2026-12-25T10:00", "source": "katrina"},
                                      token=tokens["service_write"])
            assert katrina["isError"] is True
            bad = await _mcp_call(client, path, "create_sieve_event",
                                  {"title": "T", "start_time": "2026-12-25T10:00", "url": "ftp://x",
                                   "source": COLLECTION},
                                  token=tokens["service_write"])
            assert bad["isError"] is True

    asyncio.run(_run())


def test_writes_need_postgresql_unless_explicitly_ephemeral(monkeypatch):
    async def _run():
        await db_manager.upsert_tenant(_tenant())
        monkeypatch.setattr(db_manager, "allow_ephemeral_publish_audit", False)
        async with _client() as client:
            res = await client.post(f"/api/v1/parish/nat/events?source={COLLECTION}", json=_payload())
            assert res.status_code == 503
            listed = await client.get("/api/v1/parish/nat/events", params={"source": COLLECTION, "limit": 100})
            assert listed.status_code == 200 and listed.json()["total"] == 0
        assert not db_manager._memory_native.get(STORAGE_KEY)

    asyncio.run(_run())
