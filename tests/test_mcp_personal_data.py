"""
MCP personal-data projections: every tool, every role, and the masking, reference and error helpers.

The seeded people and secrets below are distinctive strings placed in every personal column
(target config and credentials, saved user logins, publish log actors, error text, payload
snapshots). No seeded string may appear in any raw MCP response.
"""

import asyncio
import json
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Set

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from httpx import AsyncClient, ASGITransport

from src import auth as auth_module
from src.database import db_manager
from src.main import app
from src.models import (
    PublishLogEntry,
    PublishTargetConfig,
    SourceConfig,
    TenantConfig,
    UserServiceCredential,
)
from src.mcp_privacy import (
    actor_view,
    generic_error_text,
    has_hidden_marker,
    mask_contacts,
    OwnError,
    person_reference,
    scrub_payload,
    target_config_view,
    tool_failure_message,
    url_path_view,
)
from src.sources import default_source, event_key

TENANT = "privacy-parish"
LEGACY_ADMIN_TOKEN = "seed-legacy-admin-token-0a1b2c"

# Distinctive seeded people and secrets. None may appear in any response.
WRITER_EMAIL = "seed.writer@example.test"
WRITER_SUB = "seed-writer-sub-0001"
READER_EMAIL = "seed.reader@example.test"
READER_SUB = "seed-reader-sub-0002"
NOLOGIN_SUB = "seed-nologin-sub-0003"
OTHER_EMAIL = "seed.other.person@example.test"
SEEDED_NAME = "Seedaa Personina"
SEEDED_PHONE = "+358 40 555 9911"
SEEDED_ID_CODE = "131280-917X"
SEEDED_ORGANIZER = "seed-organizer-4411"
SEEDED_OWNER = "seed-owner-5522"
SEEDED_TOKEN = "SEEDTOKEN9f8e7d6c"
SEEDED_PASSWORD = "seed-menoinfo-password-88"
SEEDED_API_KEY = "seed-linked-api-key-77"
SEEDED_LOGIN = "seed.login@example.test"
SEEDED_HEADER = "seed-header-value-33"
SEEDED_STRINGS = [
    WRITER_EMAIL,
    WRITER_SUB,
    READER_EMAIL,
    READER_SUB,
    OTHER_EMAIL,
    SEEDED_NAME,
    SEEDED_PHONE,
    SEEDED_ID_CODE,
    SEEDED_ORGANIZER,
    SEEDED_OWNER,
    SEEDED_TOKEN,
    SEEDED_PASSWORD,
    SEEDED_API_KEY,
    SEEDED_LOGIN,
    SEEDED_HEADER,
]

ISSUER = "https://tunnus.example.fi"
TENANT_AUDIENCE = "seed-tenant-audience"
CLIENT_ID = "seed-mcp-client"
REF_RE = re.compile(r"^member:[0-9A-HJKMNP-TV-Z]{8}$")


# --- Fixtures and helpers ----------------------------------------------------------------------

@pytest.fixture(autouse=True)
def reset_state(monkeypatch):
    for var in ("ADMIN_TOKEN", "ADMIN_BEARER_TOKEN", "PLATFORM_MCP_ENABLED",
                "PUBLISHING_CREDENTIALS_KEY", "MENOINFO_CREDENTIALS_KEY"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("ADMIN_OIDC_ISSUER", ISSUER)
    monkeypatch.setenv("TUNNUS_ISSUER", ISSUER)
    _clear_memory()
    yield
    _clear_memory()


def _clear_memory() -> None:
    db_manager._memory_tenants.clear()
    db_manager._memory_fallback.clear()
    db_manager._memory_sync_times.clear()
    db_manager._memory_targets.clear()
    db_manager._memory_overrides.clear()
    db_manager._memory_publish_logs.clear()


def _tokens(monkeypatch) -> Dict[str, str]:
    monkeypatch.setenv("ADMIN_OIDC_CLIENT_ID", CLIENT_ID)
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(private_key.public_key()))
    jwk["kid"] = "seed-kid-1"

    async def fake_fetch_jwks(issuer: str):
        return {"keys": [jwk]}

    monkeypatch.setattr(auth_module, "_fetch_jwks", fake_fetch_jwks)
    now = datetime.now(timezone.utc)

    def _mint(claims: Dict[str, Any]) -> str:
        payload = {
            "iss": ISSUER,
            "aud": ["http://test/mcp", f"http://test/{TENANT}/mcp", CLIENT_ID, TENANT_AUDIENCE],
            "exp": now + timedelta(minutes=15),
            "azp": CLIENT_ID,
            "auth_time": int(now.timestamp()),
            **claims,
        }
        return jwt.encode(payload, private_key, algorithm="RS256", headers={"kid": "seed-kid-1"})

    return {
        "anonymous": _mint({"sub": "anon-seed", "anonymous": True, "scope": "openid mcp"}),
        "reader": _mint({
            "sub": READER_SUB, "email": READER_EMAIL,
            "groups": [f"parish/{TENANT}/sieve-read"], "scope": "openid email groups mcp",
        }),
        "writer": _mint({
            "sub": WRITER_SUB, "email": WRITER_EMAIL,
            "groups": [f"parish/{TENANT}/sieve-write"], "scope": "openid email groups mcp",
        }),
        "writer_no_login": _mint({
            "sub": NOLOGIN_SUB, "email": OTHER_EMAIL,
            "groups": [f"parish/{TENANT}/sieve-write"], "scope": "openid email groups mcp",
        }),
        "service_read": _mint({"sub": "svc-read-seed", "scope": "events:read mcp"}),
        "service_write": _mint({"sub": "svc-write-seed", "scope": "events:write mcp"}),
    }


def _tenant() -> TenantConfig:
    return TenantConfig(
        id=TENANT,
        name="Privacy test tenant",
        base_url="https://katrina.example.test",
        enabled=True,
        auth_mode="tunnus",
        tunnus_issuer=ISSUER,
        tunnus_audience=TENANT_AUDIENCE,
        mcp_enabled=True,
        sources=[
            SourceConfig(id="katrina", type="katrina", enabled=True, mock_mode="always"),
            SourceConfig(id="own", type="sieve", enabled=True),
        ],
    )


async def _seed() -> None:
    """Personal data in every column that can hold it."""
    await db_manager.upsert_tenant(_tenant())
    await db_manager.upsert_target(PublishTargetConfig(
        id="menoinfo-target", tenant_id=TENANT, name="Menoinfo seed", target_type="townbase",
        enabled=True, default_publish_state="draft",
        config={
            "base_url": "https://menoinfo.example.test",
            "enforce_draft_only": True,
            "mock_mode": "always",
            "organizer_id": SEEDED_ORGANIZER,
            "owner_id": SEEDED_OWNER,
            "email": OTHER_EMAIL,
            "password": SEEDED_PASSWORD,
            "api_key": SEEDED_API_KEY,
            "contact_name": SEEDED_NAME,
            "default_collections": ["seed-collection"],
        },
        credentials={"email": SEEDED_LOGIN, "password": SEEDED_PASSWORD},
    ))
    await db_manager.upsert_target(PublishTargetConfig(
        id="linked-target", tenant_id=TENANT, name="Linked seed", target_type="linked-events",
        enabled=True, default_publish_state="draft",
        config={
            "base_url": "https://linked.example.test/v1",
            "publisher_id": "org:seed",
            "author_email": OTHER_EMAIL,
            "mock_mode": "always",
        },
    ))
    await db_manager.upsert_target(PublishTargetConfig(
        id="webhook-target", tenant_id=TENANT, name="Webhook seed", target_type="webhook",
        enabled=True, default_publish_state="published",
        config={
            "url": f"https://hooks.example.test/h/{SEEDED_TOKEN}?email={OTHER_EMAIL}",
            "headers": {"Authorization": f"Bearer {SEEDED_HEADER}"},
            "contact_name": SEEDED_NAME,
            "mock_mode": "always",
        },
    ))
    for target_id, password in (("menoinfo-target", SEEDED_PASSWORD), ("linked-target", SEEDED_API_KEY)):
        await db_manager.upsert_user_credential(UserServiceCredential(
            tenant_id=TENANT,
            user_id=WRITER_SUB,
            resource_type="target",
            resource_id=target_id,
            email=SEEDED_LOGIN,
            password=password,
        ))

    tenant = await db_manager.get_tenant(TENANT)
    src = default_source(tenant)
    raw_key = event_key(tenant, src, "seed-evt-1")
    for log_id, actor in (("seed-log-1", WRITER_EMAIL), ("seed-log-2", READER_SUB), ("seed-log-3", OTHER_EMAIL)):
        await db_manager.add_publish_log(PublishLogEntry(
            id=log_id,
            tenant_id=TENANT,
            event_id=raw_key,
            target_id="webhook-target",
            action="publish",
            status="failed",
            error_message=(
                f"Webhook rejected {OTHER_EMAIL} phone {SEEDED_PHONE} "
                f"at https://hooks.example.test/h/public-path?email={OTHER_EMAIL}&token={SEEDED_TOKEN}"
            ),
            payload_snapshot={
                "title": "Public title",
                "owner_id": SEEDED_OWNER,
                "contact_email": OTHER_EMAIL,
                "contact_name": SEEDED_NAME,
                "description_html": f"<p>Call {SEEDED_PHONE}</p>",
            },
            triggered_by=actor,
            created_at="2026-12-27T10:00:00+00:00",
            completed_at="2026-12-27T10:00:01+00:00",
        ))


def _all_text(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False)


def _assert_no_seeded(text: str, where: str) -> None:
    for seeded in SEEDED_STRINGS:
        assert seeded not in text, f"seeded value leaked in {where}: {seeded}"


async def _call(client: AsyncClient, path: str, name: str, arguments: Dict[str, Any], token: str = "") -> Dict[str, Any]:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    res = await client.post(
        path,
        headers=headers,
        json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": arguments}},
    )
    assert res.status_code == 200, res.text
    _assert_no_seeded(res.text, f"{path} {name}")
    return res.json()["result"]


async def _list(client: AsyncClient, path: str, token: str = "") -> List[str]:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    res = await client.post(path, headers=headers, json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
    assert res.status_code == 200, res.text
    _assert_no_seeded(res.text, f"{path} tools/list")
    return [t["name"] for t in res.json()["result"]["tools"]]


def _args_for(name: str, state: Dict[str, Any], platform: bool) -> Optional[Dict[str, Any]]:
    """Arguments for each tool. None means the tool has no test arguments yet (the test then fails)."""
    base: Dict[str, Any] = {"tenant": TENANT} if platform else {}
    future = "2027-01-10T18:00:00+02:00"
    table: Dict[str, Dict[str, Any]] = {
        "list_tenants": {},
        "list_events": {"limit": 5, "all_sources": True},
        "get_event": {"id": state.get("event_id", "missing"), "source": "katrina"},
        "list_categories": {},
        "list_venues": {},
        "list_map_views": {},
        "get_map_svg": {"slug": "seed-map", "date": "2026-12-27"},
        "list_publish_targets": {},
        "list_publish_logs": {"limit": 50},
        "create_menoinfo_event": {"title": "Seed menoinfo event", "start_time": future, "target_id": "menoinfo-target"},
        "create_linked_event": {"name": "Seed linked event", "start_time": future, "target_id": "linked-target"},
        "publish_event_to_targets": {
            "event_id": state.get("event_id", "missing"),
            "target_ids": ["webhook-target", "menoinfo-target"],
            "dry_run": True,
        },
        "create_sieve_event": {"title": "Seed sieve event", "start_time": future, "source": "own"},
        "update_sieve_event": {"event_id": state.get("sieve_id", "sieve-missing"), "description": "Edited", "source": "own"},
        "delete_sieve_event": {"event_id": state.get("sieve_id", "sieve-missing"), "source": "own"},
        "sync_tenant": {},
        "get_sync_status": {},
        "get_tenant_health": {},
    }
    if name not in table:
        return None
    args = dict(table[name])
    if name != "list_tenants":
        args.update(base)
    return args


async def _first_event_id(client: AsyncClient, path: str, token: str) -> str:
    """A real cached event id from the default collection (public read)."""
    res = await _call(client, path, "list_events", {"limit": 5, "source": "katrina"}, token)
    assert res["isError"] is False
    return json.loads(res["content"][0]["text"])["items"][0]["id"]


async def _exercise_role(client: AsyncClient, path: str, token: str, platform: bool = False) -> Set[str]:
    """Lists the tools for this caller, calls every one of them, and returns the names called."""
    listed = await _list(client, path, token)
    state: Dict[str, Any] = {}
    # Learn one real cached event id first (public read), so get_event and publish use real data.
    events = await _call(client, path, "list_events", _args_for("list_events", state, platform), token)
    if not events.get("isError"):
        items = json.loads(events["content"][0]["text"]).get("items", [])
        if items:
            state["event_id"] = items[0]["id"]
    called: Set[str] = set()
    for name in listed:
        args = _args_for(name, state, platform)
        assert args is not None, f"no test arguments for tool '{name}'"
        result = await _call(client, path, name, args, token)
        called.add(name)
        if name == "create_sieve_event" and not result.get("isError"):
            state["sieve_id"] = json.loads(result["content"][0]["text"])["event"]["id"]
    missing = set(listed) - called
    assert not missing, f"listed tools that were not called: {sorted(missing)}"
    return called


# --- Helpers, unit level -----------------------------------------------------------------------

def test_reference_format_and_stability():
    ref = person_reference(TENANT, "viewer-a", OTHER_EMAIL)
    assert REF_RE.match(ref)
    assert person_reference(TENANT, "viewer-a", OTHER_EMAIL) == ref


def test_reference_is_per_viewer_and_per_tenant():
    base = person_reference(TENANT, "viewer-a", OTHER_EMAIL)
    assert person_reference(TENANT, "viewer-b", OTHER_EMAIL) != base
    assert person_reference("other-tenant", "viewer-a", OTHER_EMAIL) != base


def test_reference_normalises_person_text():
    base = person_reference(TENANT, "v", "Seedaa  Personina ")
    assert person_reference(TENANT, "v", "seedaa personina") == base


def test_reference_key_material_changes_references(monkeypatch):
    before = person_reference(TENANT, "v", OTHER_EMAIL)
    monkeypatch.setenv("PUBLISHING_CREDENTIALS_KEY", "first-key-material")
    keyed = person_reference(TENANT, "v", OTHER_EMAIL)
    assert keyed != before
    assert person_reference(TENANT, "v", OTHER_EMAIL) == keyed
    monkeypatch.setenv("MENOINFO_CREDENTIALS_KEY", "second")
    monkeypatch.setenv("PUBLISHING_CREDENTIALS_KEY", "")
    assert person_reference(TENANT, "v", OTHER_EMAIL) != keyed


def test_actor_view_self_constants_and_references():
    ids = [OTHER_EMAIL, "sub-x"]
    assert actor_view(OTHER_EMAIL.upper(), TENANT, "v", ids) == "self"
    assert actor_view("sub-x", TENANT, "v", ids) == "self"
    assert actor_view("legacy-admin", TENANT, "v", ids) == "legacy-admin"
    assert actor_view("mcp", TENANT, "v", ids) == "mcp"
    ref = actor_view(WRITER_EMAIL, TENANT, "v", ids)
    assert REF_RE.match(ref) and WRITER_EMAIL not in ref


def test_mask_contacts_masks_people_and_keeps_dates_and_ids():
    text = (
        f"mail {WRITER_EMAIL}, tel {SEEDED_PHONE}, id {SEEDED_ID_CODE}, "
        "date 27.12.2026 and 2026-12-27, hours 08.00-16.00, "
        "uuid 3f2b0c1e-1111-4000-8000-000000000000"
    )
    masked = mask_contacts(text)
    assert WRITER_EMAIL not in masked
    assert SEEDED_PHONE not in masked
    assert SEEDED_ID_CODE not in masked
    assert "[email hidden]" in masked and "[phone hidden]" in masked and "[id hidden]" in masked
    for kept in ("27.12.2026", "2026-12-27", "08.00-16.00", "3f2b0c1e-1111-4000-8000-000000000000"):
        assert kept in masked


def test_identity_code_needs_word_boundaries():
    # inside a longer token: not an identity code, kept as it is
    assert mask_contacts("ab123456A1234") == "ab123456A1234"
    assert mask_contacts("x131280-917X") == "x131280-917X"
    # a real code, with punctuation or spaces around it, is masked
    assert mask_contacts("id 131280-917X.") == "id [id hidden]."


def test_url_path_view_drops_query_and_userinfo():
    assert url_path_view("https://user:pw@hooks.example.test/h/public-path?email=a@b.example&token=t1") == \
        "https://hooks.example.test/h/public-path"


def test_has_hidden_marker_detects_masks_in_any_depth():
    assert has_hidden_marker({"a": ["x [email hidden]"]})
    assert has_hidden_marker("call [phone hidden]")
    assert not has_hidden_marker({"a": "plain text", "b": [1, 2]})


def test_target_config_view_allowlist_counts_hidden_keys():
    shown, hidden = target_config_view({
        "enforce_draft_only": True,
        "base_url": f"https://menoinfo.example.test/x?token={SEEDED_TOKEN}",
        "organizer_id": SEEDED_ORGANIZER,
        "owner_id": SEEDED_OWNER,
        "headers": {"Authorization": SEEDED_HEADER},
        "url": f"https://hooks.example.test/h/{SEEDED_TOKEN}",
    })
    assert shown == {
        "enforce_draft_only": True,
        "base_url": "https://menoinfo.example.test",
        "url": "https://hooks.example.test",
    }
    assert hidden == 3


def test_scrub_payload_drops_person_keys_at_any_depth_and_masks_other_strings():
    event_dump = {"title": "Public title", "description_clean": f"Call {SEEDED_PHONE}"}
    payload = {
        "title": "Public title",
        "owner_id": SEEDED_OWNER,
        "nested": {"contact_email": OTHER_EMAIL, "token_value": SEEDED_TOKEN, "keep": "text"},
        "description_html": f"<p>Call {SEEDED_PHONE}</p>",
        "description_clean": f"Call {SEEDED_PHONE}",
    }
    scrubbed = scrub_payload(payload, event_dump)
    text = _all_text(scrubbed)
    assert SEEDED_OWNER not in text and OTHER_EMAIL not in text and SEEDED_TOKEN not in text
    assert scrubbed["title"] == "Public title"
    assert scrubbed["nested"] == {"keep": "text"}
    # equal to a field of the published event, so it stays as published content
    assert scrubbed["description_clean"] == f"Call {SEEDED_PHONE}"
    # not a field of the event, so contacts are masked
    assert scrubbed["description_html"] == "<p>Call [phone hidden]</p>"


def test_generic_error_text_hides_original_text_and_keeps_status():
    class UpstreamFailure(Exception):
        def __init__(self, message, status):
            super().__init__(message)
            self.status_code = status

    exc = UpstreamFailure(f"upstream said {OTHER_EMAIL} token {SEEDED_TOKEN}", 503)
    text = tool_failure_message("Publish failed", exc)
    assert text == "Publish failed: " + generic_error_text(exc)
    assert "UpstreamFailure" in text and "HTTP 503" in text
    assert OTHER_EMAIL not in text and SEEDED_TOKEN not in text


def test_own_errors_are_shown_masked():
    text = tool_failure_message("Publish failed", OwnError(f"Save your own login for {OTHER_EMAIL}"))
    assert text == "Publish failed: Save your own login for [email hidden]"


# --- Full tool surface, every role -------------------------------------------------------------

def test_every_tool_for_every_role_leaks_no_seeded_value(monkeypatch):
    tokens = _tokens(monkeypatch)
    monkeypatch.setenv("ADMIN_TOKEN", LEGACY_ADMIN_TOKEN)

    async def _run():
        await _seed()
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            tenant_path = f"/{TENANT}/mcp"
            # anonymous: public tools only (staff/write tools are challenged)
            await _exercise_role(client, tenant_path, "")
            await _exercise_role(client, tenant_path, tokens["reader"])
            await _exercise_role(client, tenant_path, tokens["writer"])
            await _exercise_role(client, tenant_path, tokens["service_read"])
            await _exercise_role(client, tenant_path, tokens["service_write"])
            # superuser on the platform endpoint, which also lists tenant tools with a tenant argument
            await _exercise_role(client, "/mcp", LEGACY_ADMIN_TOKEN, platform=True)

    asyncio.run(_run())


def test_writer_sees_own_actions_as_self_and_others_as_references(monkeypatch):
    tokens = _tokens(monkeypatch)

    async def _run():
        await _seed()
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            path = f"/{TENANT}/mcp"
            # the writer's own publish creates a log whose actor is the writer's email
            event_id = await _first_event_id(client, path, tokens["writer"])
            real = await _call(client, path, "publish_event_to_targets", {
                "event_id": event_id, "target_ids": ["webhook-target"], "source": "katrina",
            }, tokens["writer"])
            assert real["isError"] is False

            logs_res = await _call(client, path, "list_publish_logs", {"limit": 50}, tokens["writer"])
            logs = json.loads(logs_res["content"][0]["text"])["logs"]
            by_id = {entry["id"]: entry for entry in logs}
            assert by_id["seed-log-1"]["triggered_by"] == "self"
            assert REF_RE.match(by_id["seed-log-3"]["triggered_by"])
            assert by_id["seed-log-3"]["triggered_by"] == person_reference(TENANT, WRITER_SUB, OTHER_EMAIL)
            assert by_id["seed-log-2"]["triggered_by"] == person_reference(TENANT, WRITER_SUB, READER_SUB)
            assert all("payload_snapshot" not in entry for entry in logs)
            assert by_id["seed-log-1"]["has_payload"] is True
            assert "[phone hidden]" in by_id["seed-log-1"]["error_message"]
            assert "[email hidden]" in by_id["seed-log-1"]["error_message"]
            assert "https://hooks.example.test/h/public-path" in by_id["seed-log-1"]["error_message"]
            assert "?" not in by_id["seed-log-1"]["error_message"]

            # another viewer gets a different reference for the same person
            reader_logs = await _call(client, path, "list_publish_logs", {"limit": 50}, tokens["reader"])
            reader_by_id = {e["id"]: e for e in json.loads(reader_logs["content"][0]["text"])["logs"]}
            assert reader_by_id["seed-log-3"]["triggered_by"] != by_id["seed-log-3"]["triggered_by"]
            assert reader_by_id["seed-log-2"]["triggered_by"] == "self"

    asyncio.run(_run())


def test_write_with_masked_marker_is_refused(monkeypatch):
    tokens = _tokens(monkeypatch)

    async def _run():
        await _seed()
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            path = f"/{TENANT}/mcp"
            created = await _call(client, path, "create_sieve_event", {
                "title": "Call [phone hidden] to book", "start_time": "2027-01-10T18:00:00+02:00", "source": "own",
            }, tokens["writer"])
            assert created["isError"] is True
            assert "hidden part" in created["content"][0]["text"]

            updated = await _call(client, path, "update_sieve_event", {
                "event_id": "sieve-anything", "description": "Mail [email hidden]", "source": "own",
            }, tokens["writer"])
            assert updated["isError"] is True
            assert "hidden part" in updated["content"][0]["text"]

            menoinfo = await _call(client, path, "create_menoinfo_event", {
                "title": "Ok", "start_time": "2027-01-10T18:00:00+02:00", "venue": "Hall [id hidden]",
            }, tokens["writer"])
            assert menoinfo["isError"] is True

    asyncio.run(_run())


def test_publish_result_for_personal_target_without_saved_login_is_masked_own_error(monkeypatch):
    tokens = _tokens(monkeypatch)

    async def _run():
        await _seed()
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            path = f"/{TENANT}/mcp"
            event_id = await _first_event_id(client, path, tokens["writer_no_login"])
            # this writer has no saved login, so the personal target refuses with its own message
            res = await _call(client, path, "publish_event_to_targets", {
                "event_id": event_id, "target_ids": ["menoinfo-target"], "source": "katrina",
            }, tokens["writer_no_login"])
            assert res["isError"] is False, res["content"][0]["text"]
            payload = json.loads(res["content"][0]["text"])
            entry = payload["results"][0]
            assert entry["ok"] is False
            assert entry["error"] and "Save your own" in entry["error"]

    asyncio.run(_run())
