import json

import httpx
import pytest
from httpx import ASGITransport, AsyncClient

from src import auth as auth_mod
from src import main
from src.adapters import LinkedEventsAdapter
from src.linked_events import LinkedEventsClient
from src.models import TenantConfig, UserServiceCredential
from src.database import db_manager

BASE = "https://events.example.org/linkedevents/v1"


def _tenant(auth_mode="tunnus"):
    return TenantConfig(
        id="riihimaki", name="Riihimäki", source_type="linked-events", base_url=BASE,
        auth_mode=auth_mode, source_config={"publisher": "org:parish"},
    )


def _adapter(tenant, calls):
    def handler(request):
        calls.append((request.method, request.url.path, json.loads(request.content or b"{}")))
        return httpx.Response(201 if request.method == "POST" else 200, json={"id": "org:parish:1"})

    adapter = LinkedEventsAdapter(tenant)
    adapter._client = LinkedEventsClient(BASE, "org:parish", api_key="k-secret", transport=httpx.MockTransport(handler))
    return adapter


@pytest.fixture
def setup(monkeypatch):
    tenant = _tenant()
    calls = []
    adapter = _adapter(tenant, calls)
    monkeypatch.setattr(main, "create_adapter", lambda t: _adapter(t, calls))
    main.app.dependency_overrides[main.resolve_tenant] = lambda: tenant
    db_manager._memory_user_credentials.clear()
    import asyncio
    asyncio.run(
        db_manager.upsert_user_credential(
            UserServiceCredential(
                tenant_id=tenant.id,
                user_id="writer-1",
                service="linked-events",
                resource_type="source",
                resource_id="le",
                email="",
                password="k-secret",
            )
        )
    )
    yield tenant, calls
    db_manager._memory_user_credentials.clear()
    main.app.dependency_overrides.clear()


def _claims_patch(monkeypatch, claims):
    async def fake(tenant, authorization, x_tenant_key=None, required_level="read"):
        if not authorization:
            from fastapi import HTTPException
            raise HTTPException(status_code=401, detail="Authentication required.")
        if authorization.endswith("bad"):
            from fastapi import HTTPException
            raise HTTPException(status_code=401, detail="Bad token.")
        groups = claims.get("groups", [])
        if "events:write" in str(claims.get("scope", "")):
            return {
                "auth_method": "oidc",
                "user": {
                    "sub": "service-1",
                    "is_human": False,
                    "is_service": True,
                    "permissions": ["read", "write"],
                },
            }
        if not any(g.startswith("parish/riihimaki") for g in groups):
            from fastapi import HTTPException
            if any(g.startswith("parish/") for g in groups):
                raise HTTPException(status_code=404, detail="Not found.")
            raise HTTPException(status_code=401, detail="Authentication required.")
        if "parish/riihimaki/sieve-read" in groups:
            from fastapi import HTTPException
            raise HTTPException(status_code=403, detail="Forbidden.")
        return {
            "auth_method": "oidc",
            "user": {
                "sub": "writer-1",
                "email": "writer@example.fi",
                "is_human": True,
                "is_service": False,
                "permissions": ["read", "write"],
            },
        }

    monkeypatch.setattr(main, "authenticate_parish_staff", fake)


BODY = {"name": "Virsi", "start_time": "2027-02-01T10:00:00+02:00", "location_id": "tprek:9", "keyword_ids": ["yso:p1"]}


@pytest.mark.asyncio
async def test_create_needs_token(setup, monkeypatch):
    _claims_patch(monkeypatch, {})
    async with AsyncClient(transport=ASGITransport(app=main.app), base_url="http://t") as c:
        res = await c.post("/api/v1/linked-events/events", json=BODY)
    assert res.status_code == 401


@pytest.mark.asyncio
async def test_create_rejects_bad_token(setup, monkeypatch):
    _claims_patch(monkeypatch, {})
    async with AsyncClient(transport=ASGITransport(app=main.app), base_url="http://t") as c:
        res = await c.post("/api/v1/linked-events/events", json=BODY, headers={"Authorization": "Bearer bad"})
    assert res.status_code == 401


@pytest.mark.asyncio
async def test_read_only_user_gets_403(setup, monkeypatch):
    _claims_patch(monkeypatch, {"groups": ["parish/riihimaki/sieve-read"]})
    async with AsyncClient(transport=ASGITransport(app=main.app), base_url="http://t") as c:
        res = await c.post("/api/v1/linked-events/events", json=BODY, headers={"Authorization": "Bearer ok"})
    assert res.status_code == 403


@pytest.mark.asyncio
async def test_other_parish_gets_404(setup, monkeypatch):
    _claims_patch(monkeypatch, {"groups": ["parish/muu/sieve-write"]})
    async with AsyncClient(transport=ASGITransport(app=main.app), base_url="http://t") as c:
        res = await c.post("/api/v1/linked-events/events", json=BODY, headers={"Authorization": "Bearer ok"})
    assert res.status_code == 404


@pytest.mark.asyncio
async def test_write_group_creates_event_under_tenant_publisher(setup, monkeypatch):
    tenant, calls = setup
    _claims_patch(monkeypatch, {"groups": ["parish/riihimaki/sieve-write"]})
    async with AsyncClient(transport=ASGITransport(app=main.app), base_url="http://t") as c:
        res = await c.post("/api/v1/linked-events/events", json=BODY, headers={"Authorization": "Bearer ok"})
    assert res.status_code == 201
    assert res.json() == {"id": "org:parish:1"}
    method, path, sent = calls[0]
    assert method == "POST" and path == "/linkedevents/v1/event/"
    assert sent["publisher"] == "org:parish"
    assert sent["location"] == {"@id": f"{BASE}/place/tprek:9/"}
    assert "k-secret" not in json.dumps(res.json())


@pytest.mark.asyncio
async def test_service_token_with_events_write_scope_can_update(setup, monkeypatch):
    tenant, calls = setup
    _claims_patch(monkeypatch, {"scope": "events:write"})
    async with AsyncClient(transport=ASGITransport(app=main.app), base_url="http://t") as c:
        res = await c.put("/api/v1/linked-events/events/org:parish:1", json=BODY, headers={"Authorization": "Bearer ok"})
    assert res.status_code == 403
    assert calls == []


@pytest.mark.asyncio
async def test_writes_refused_on_non_tunnus_tenant(monkeypatch):
    tenant = _tenant(auth_mode="none")
    calls = []
    monkeypatch.setattr(main, "get_event_adapter", lambda t: _adapter(t, calls))
    main.app.dependency_overrides[main.resolve_tenant] = lambda: tenant
    try:
        async with AsyncClient(transport=ASGITransport(app=main.app), base_url="http://t") as c:
            res = await c.post("/api/v1/linked-events/events", json=BODY)
        assert res.status_code == 403
        assert calls == []
    finally:
        main.app.dependency_overrides.clear()


@pytest.mark.asyncio
async def test_invalid_body_rejected(setup, monkeypatch):
    _claims_patch(monkeypatch, {"groups": ["parish/riihimaki/sieve-write"]})
    async with AsyncClient(transport=ASGITransport(app=main.app), base_url="http://t") as c:
        res = await c.post("/api/v1/linked-events/events", json={"name": "", "start_time": "x"},
                           headers={"Authorization": "Bearer ok"})
    assert res.status_code == 422
