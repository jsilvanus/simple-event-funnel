"""Parish publishing works on one event collection at a time: ?source= selects it, and overrides, publish
state and logs are keyed per collection so the same raw event id in two collections never shares state."""

import asyncio
import json
import uuid

import pytest
from httpx import ASGITransport, AsyncClient

from src.adapters import create_adapter
from src.database import db_manager
from src.main import app
from src.models import EventTargetOverride, PublishLogEntry, PublishTargetConfig, SourceConfig, TenantConfig
from src.sources import event_key, source_view, storage_key

from tests.test_mcp_write import _make_tokens, _mcp_call

# Raw ids deliberately identical in both collections.
SHARED_ID = "shared-1"


@pytest.fixture(autouse=True)
def reset_state(monkeypatch):
    monkeypatch.delenv("ADMIN_TOKEN", raising=False)
    monkeypatch.delenv("ADMIN_BEARER_TOKEN", raising=False)
    monkeypatch.setenv("ADMIN_OIDC_ISSUER", "https://tunnus.example.fi")
    monkeypatch.setenv("TUNNUS_ISSUER", "https://tunnus.example.fi")

    def _clear():
        for store in (
            db_manager._memory_tenants,
            db_manager._memory_fallback,
            db_manager._memory_sync_times,
            db_manager._memory_sync_state,
            db_manager._memory_targets,
            db_manager._memory_overrides,
            db_manager._memory_publish_logs,
            db_manager._memory_media,
        ):
            store.clear()

    _clear()
    yield
    _clear()


def _two_source_tenant(tenant_id: str = "colparish", **extra) -> TenantConfig:
    return TenantConfig(
        id=tenant_id,
        name="Collections parish",
        base_url="https://katrina.example.fi",
        enabled=True,
        sources=[
            SourceConfig(id="katrina", type="katrina", enabled=True, mock_mode="always"),
            SourceConfig(
                id="kt",
                type="kirkon-tapahtumat",
                enabled=True,
                base_url="https://example.invalid",
                mock_mode="always",
            ),
            SourceConfig(
                id="old",
                type="kirkon-tapahtumat",
                enabled=False,
                base_url="https://example.invalid",
                mock_mode="always",
            ),
        ],
        **extra,
    )


async def _seed(tenant: TenantConfig, src: SourceConfig, rows):
    """Store events of one collection directly under its storage key (no upstream fetch)."""
    base_events, _ = await create_adapter(source_view(tenant, src)).fetch_events()
    template = base_events[0]
    events = [template.model_copy(update={"id": eid, "title": title}) for eid, title in rows]
    await db_manager.save_events(events, [], tenant_id=storage_key(tenant, src))


async def _seed_both(tenant: TenantConfig):
    katrina = next(s for s in tenant.sources if s.id == "katrina")
    kt = next(s for s in tenant.sources if s.id == "kt")
    await _seed(tenant, katrina, [(SHARED_ID, "KAT shared"), ("kat-only", "Katrina only")])
    await _seed(tenant, kt, [(SHARED_ID, "KT shared"), ("kt-only", "KT only")])


def _client():
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


def test_list_default_collection_is_not_merged_and_drops_nothing():
    async def _run():
        tenant = _two_source_tenant()
        await db_manager.upsert_tenant(tenant)
        await _seed_both(tenant)
        async with _client() as client:
            res = await client.get("/api/v1/parish/colparish/events", params={"limit": 100})
            assert res.status_code == 200
            body = res.json()
            # (a) no source = default collection only; the colliding id is not dropped, kt events are absent
            assert body["source"] == "katrina"
            ids = sorted(i["event"]["id"] for i in body["items"])
            assert ids == sorted([SHARED_ID, "kat-only"])
            assert {i["event"]["source"] for i in body["items"]} == {"katrina"}
            # the collections list tells the UI what exists, which is live and which is the default
            views = {s["id"]: s for s in body["sources"]}
            assert set(views) == {"katrina", "kt", "old"}
            assert views["katrina"]["default"] is True and views["kt"]["default"] is False
            assert views["old"]["enabled"] is False and views["old"]["live"] is False
            assert views["kt"]["live"] is True

    asyncio.run(_run())


def test_source_param_selects_other_collection_and_unknown_or_disabled_is_404():
    async def _run():
        tenant = _two_source_tenant()
        await db_manager.upsert_tenant(tenant)
        await _seed_both(tenant)
        async with _client() as client:
            res = await client.get("/api/v1/parish/colparish/events", params={"limit": 100, "source": "kt"})
            assert res.status_code == 200
            body = res.json()
            assert body["source"] == "kt"
            assert sorted(i["event"]["id"] for i in body["items"]) == sorted([SHARED_ID, "kt-only"])
            shared = next(i for i in body["items"] if i["event"]["id"] == SHARED_ID)
            assert shared["event"]["title"] == "KT shared"

            detail = await client.get(f"/api/v1/parish/colparish/events/{SHARED_ID}", params={"source": "kt"})
            assert detail.status_code == 200
            assert detail.json()["event"]["title"] == "KT shared"
            assert detail.json()["event"]["id"] == SHARED_ID

            unknown = await client.get("/api/v1/parish/colparish/events", params={"source": "nope"})
            assert unknown.status_code == 404
            disabled = await client.get("/api/v1/parish/colparish/events", params={"source": "old"})
            assert disabled.status_code == 404

    asyncio.run(_run())


def test_overrides_publish_state_and_logs_are_separate_per_collection():
    async def _run():
        tenant = _two_source_tenant()
        await db_manager.upsert_tenant(tenant)
        await db_manager.upsert_target(
            PublishTargetConfig(
                id="hook",
                tenant_id="colparish",
                name="Webhook",
                target_type="webhook",
                enabled=True,
                default_publish_state="published",
                config={"mock_mode": "always"},
            )
        )
        await _seed_both(tenant)
        async with _client() as client:
            base = "/api/v1/parish/colparish/events/" + SHARED_ID

            # (c) same raw id, two overrides: default (raw key) and kt (prefixed key)
            ov_kat = await client.put(f"{base}/overrides/hook", json={"title_override": "KAT override"})
            assert ov_kat.status_code == 200
            assert ov_kat.json()["event_id"] == SHARED_ID
            ov_kt = await client.put(f"{base}/overrides/hook", params={"source": "kt"}, json={"title_override": "KT override"})
            assert ov_kt.status_code == 200
            assert ov_kt.json()["event_id"] == SHARED_ID

            stored = db_manager._memory_overrides["colparish"]
            assert (SHARED_ID, "hook") in stored
            assert ("kt|" + SHARED_ID, "hook") in stored

            default_detail = (await client.get(base)).json()
            kt_detail = (await client.get(base, params={"source": "kt"})).json()
            assert default_detail["overrides"]["hook"]["title_override"] == "KAT override"
            assert kt_detail["overrides"]["hook"]["title_override"] == "KT override"

            prev_kt = await client.post(f"{base}/preview/hook", params={"source": "kt"})
            prev_kat = await client.post(f"{base}/preview/hook")
            assert prev_kt.status_code == 200 and prev_kat.status_code == 200
            assert prev_kt.json()["payload"] != prev_kat.json()["payload"]
            assert "KT override" in json.dumps(prev_kt.json()["payload"])
            assert "KAT override" in json.dumps(prev_kat.json()["payload"])

            # Publish to the default collection only: logs and publish state stay on that collection
            pub = await client.post(f"{base}/publish", json={"target_ids": ["hook"]})
            assert pub.status_code == 200
            assert pub.json()["event_id"] == SHARED_ID and pub.json()["source"] == "katrina"
            assert pub.json()["results"][0]["ok"] is True

            default_detail = (await client.get(base)).json()
            kt_detail = (await client.get(base, params={"source": "kt"})).json()
            assert len(default_detail["logs"]) == 1
            assert default_detail["logs"][0]["event_id"] == SHARED_ID
            assert kt_detail["logs"] == []

            listed_kt = await client.get("/api/v1/parish/colparish/events", params={"source": "kt", "limit": 100})
            kt_item = next(i for i in listed_kt.json()["items"] if i["event"]["id"] == SHARED_ID)
            assert kt_item["targets"]["hook"]["last_status"] is None

            logs_kt = await client.get("/api/v1/parish/colparish/publish-logs", params={"event_id": SHARED_ID, "source": "kt"})
            assert logs_kt.json() == []
            logs_default = await client.get("/api/v1/parish/colparish/publish-logs")
            assert [lg["event_id"] for lg in logs_default.json()] == [SHARED_ID]

            # Publish to kt: now each collection has its own log for the same raw id
            pub_kt = await client.post(f"{base}/publish", params={"source": "kt"}, json={"target_ids": ["hook"]})
            assert pub_kt.json()["results"][0]["ok"] is True
            logs_kt = await client.get("/api/v1/parish/colparish/publish-logs", params={"event_id": SHARED_ID, "source": "kt"})
            assert [lg["event_id"] for lg in logs_kt.json()] == [SHARED_ID]
            logs_all_default = await client.get("/api/v1/parish/colparish/publish-logs")
            assert len(logs_all_default.json()) == 1  # default collection's log only, kt's is not listed
            assert any(lg.event_id == "kt|" + SHARED_ID for lg in db_manager._memory_publish_logs["colparish"])

            # Deleting the kt override leaves the default override in place
            deleted = await client.delete(f"{base}/overrides/hook", params={"source": "kt"})
            assert deleted.json()["deleted"] is True
            assert (SHARED_ID, "hook") in db_manager._memory_overrides["colparish"]

    asyncio.run(_run())


def test_single_source_tenant_keys_stay_raw_and_unchanged():
    async def _run():
        legacy = TenantConfig(
            id="legacyparish",
            name="Legacy parish",
            source_type="kirkon-tapahtumat",
            base_url="https://example.invalid",
            mock_mode="always",
            enabled=True,
        )
        await db_manager.upsert_tenant(legacy)
        await db_manager.upsert_target(
            PublishTargetConfig(
                id="hook",
                tenant_id="legacyparish",
                name="Webhook",
                target_type="webhook",
                enabled=True,
                default_publish_state="published",
                config={"mock_mode": "always"},
            )
        )
        assert event_key(legacy, SourceConfig(id="kt", type="kirkon-tapahtumat"), "x-1") == "x-1"
        await _seed(legacy, SourceConfig(id="kt", type="kirkon-tapahtumat", base_url="https://example.invalid", mock_mode="always"), [("x-1", "Legacy event")])
        async with _client() as client:
            res = await client.get("/api/v1/parish/legacyparish/events", params={"limit": 100})
            body = res.json()
            assert [s["id"] for s in body["sources"]] == ["kt"]
            assert body["sources"][0]["default"] is True
            assert [i["event"]["id"] for i in body["items"]] == ["x-1"]

            base = "/api/v1/parish/legacyparish/events/x-1"
            put = await client.put(f"{base}/overrides/hook", json={"title_override": "Legacy override"})
            assert put.status_code == 200
            assert ("x-1", "hook") in db_manager._memory_overrides["legacyparish"]
            pub = await client.post(f"{base}/publish", json={"target_ids": ["hook"]})
            assert pub.json()["results"][0]["ok"] is True
            assert [lg.event_id for lg in db_manager._memory_publish_logs["legacyparish"]] == ["x-1"]

    asyncio.run(_run())


def test_mcp_publish_and_publish_logs_respect_source(monkeypatch):
    tokens = _make_tokens(monkeypatch)

    async def _run():
        tenant = _two_source_tenant(auth_mode="tunnus", mcp_enabled=True)
        await db_manager.upsert_tenant(tenant)
        await db_manager.upsert_target(
            PublishTargetConfig(
                id="hook",
                tenant_id="colparish",
                name="Webhook",
                target_type="webhook",
                enabled=True,
                default_publish_state="published",
                config={"mock_mode": "always"},
            )
        )
        await _seed_both(tenant)
        # Overrides give each collection a distinct title so the payload shows which one was used.
        await db_manager.upsert_override(
            EventTargetOverride(tenant_id="colparish", event_id=SHARED_ID, target_id="hook", title_override="KAT via MCP")
        )
        await db_manager.upsert_override(
            EventTargetOverride(
                tenant_id="colparish",
                event_id=event_key(tenant, tenant.sources[1], SHARED_ID),
                target_id="hook",
                title_override="KT via MCP",
            )
        )

        async with _client() as client:
            path = "/colparish/mcp"
            # (e) no source: publish from the default collection
            dry = await _mcp_call(client, path, "publish_event_to_targets",
                                  {"event_id": SHARED_ID, "target_ids": ["hook"], "dry_run": True},
                                  token=tokens["service_write"])
            assert dry["isError"] is False, dry["content"][0]["text"]
            dry_data = json.loads(dry["content"][0]["text"])
            assert dry_data["source"] == "katrina"
            assert "KAT via MCP" in json.dumps(dry_data["results"][0]["payload"])

            # explicit kt collection: its own event and override
            dry_kt = await _mcp_call(client, path, "publish_event_to_targets",
                                     {"event_id": SHARED_ID, "target_ids": ["hook"], "dry_run": True, "source": "kt"},
                                     token=tokens["service_write"])
            dry_kt_data = json.loads(dry_kt["content"][0]["text"])
            assert dry_kt_data["source"] == "kt"
            assert "KT via MCP" in json.dumps(dry_kt_data["results"][0]["payload"])

            # a real publish from kt writes a log under the kt key only
            real = await _mcp_call(client, path, "publish_event_to_targets",
                                   {"event_id": SHARED_ID, "target_ids": ["hook"], "source": "kt"},
                                   token=tokens["service_write"])
            assert json.loads(real["content"][0]["text"])["results"][0]["ok"] is True

            logs_kt = await _mcp_call(client, path, "list_publish_logs",
                                      {"event_id": SHARED_ID, "source": "kt"}, token=tokens["service_write"])
            kt_logs = json.loads(logs_kt["content"][0]["text"])["logs"]
            assert [lg["event_id"] for lg in kt_logs] == [SHARED_ID]

            logs_default = await _mcp_call(client, path, "list_publish_logs",
                                           {"event_id": SHARED_ID}, token=tokens["service_write"])
            assert json.loads(logs_default["content"][0]["text"])["logs"] == []

            bad = await _mcp_call(client, path, "publish_event_to_targets",
                                  {"event_id": SHARED_ID, "target_ids": ["hook"], "source": "old"},
                                  token=tokens["service_write"])
            assert bad["isError"] is True

    asyncio.run(_run())


def test_publish_log_list_filters_collection_before_the_row_cap(monkeypatch):
    """A busy collection must not push another collection's logs out of the 500-row window: the collection
    filter is applied before the cap (the old code capped all collections first, then filtered)."""
    tokens = _make_tokens(monkeypatch)

    async def _run():
        tenant = _two_source_tenant(auth_mode="tunnus", mcp_enabled=True)
        await db_manager.upsert_tenant(tenant)
        kt = tenant.sources[1]
        # Oldest first: the default collection's two logs, then 600 newer logs in the kt collection.
        for raw in ("default-a", "default-b"):
            await db_manager.add_publish_log(_log_entry("colparish", raw))
        for i in range(600):
            await db_manager.add_publish_log(_log_entry("colparish", event_key(tenant, kt, f"kt-{i}")))

        async with _client() as client:
            res = await _mcp_call(client, "/colparish/mcp", "list_publish_logs", {"limit": 200},
                                  token=tokens["service_write"])
            assert res["isError"] is False, res["content"][0]["text"]
            logs = json.loads(res["content"][0]["text"])["logs"]
            assert sorted(lg["event_id"] for lg in logs) == ["default-a", "default-b"]

            kt_res = await _mcp_call(client, "/colparish/mcp", "list_publish_logs",
                                     {"limit": 200, "source": "kt"}, token=tokens["service_write"])
            kt_logs = json.loads(kt_res["content"][0]["text"])["logs"]
            assert len(kt_logs) == 200
            assert all(lg["event_id"].startswith("kt-") for lg in kt_logs)

    asyncio.run(_run())


def _log_entry(tenant_id: str, event_id: str):
    return PublishLogEntry(
        id=f"log-{uuid.uuid4().hex}",
        tenant_id=tenant_id,
        event_id=event_id,
        target_id="hook",
        action="publish",
        status="success",
        created_at="2026-01-01T00:00:00+00:00",
    )
