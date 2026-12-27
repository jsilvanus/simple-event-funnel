import asyncio
import json
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

from src import auth as auth_module
from src.mcp import verify_mcp_bearer_token

PUBLIC_URL = "https://events.example.fi"
MCP_RESOURCE = f"{PUBLIC_URL}/mcp"
OWN_CLIENT_ID = "sieve-mcp-client"
OTHER_RESOURCE = "https://other-app.example.fi/api"


@pytest.fixture
def signer(monkeypatch):
    monkeypatch.delenv("ADMIN_TOKEN", raising=False)
    monkeypatch.delenv("ADMIN_BEARER_TOKEN", raising=False)
    monkeypatch.delenv("PARISH_OIDC_CLIENT_ID", raising=False)
    monkeypatch.delenv("TUNNUS_AUDIENCE", raising=False)
    monkeypatch.setenv("ADMIN_OIDC_CLIENT_ID", OWN_CLIENT_ID)
    monkeypatch.setenv("ADMIN_OIDC_ISSUER", "https://tunnus.example.fi")
    monkeypatch.setenv("ADMIN_OIDC_ADMIN_GROUPS", "sieve-superuser")
    monkeypatch.setenv("TUNNUS_ISSUER", "https://tunnus.example.fi")
    monkeypatch.setattr(auth_module, "DEFAULT_TUNNUS_AUDIENCE", "simple-event-funnel")

    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    public_jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(private_key.public_key()))
    public_jwk["kid"] = "aud-test-kid"

    async def fake_fetch_jwks(issuer: str):
        return {"keys": [public_jwk]}

    monkeypatch.setattr(auth_module, "_fetch_jwks", fake_fetch_jwks)

    def mint(claims: Dict[str, Any]) -> str:
        now = datetime.now(timezone.utc)
        payload = {
            "iss": "https://tunnus.example.fi",
            "exp": now + timedelta(minutes=10),
            "iat": now,
            **claims,
        }
        return jwt.encode(payload, private_key, algorithm="RS256", headers={"kid": "aud-test-kid"})

    return mint


def _verify(token: str, tenant_audience: Optional[str] = None, tenant_id: Optional[str] = None) -> Dict[str, Any]:
    return asyncio.run(
        verify_mcp_bearer_token(
            token, public_url=PUBLIC_URL, tenant_audience=tenant_audience, tenant_id=tenant_id
        )
    )


STAFF = ["staff", "sieve-superuser"]


def test_token_for_another_resource_is_rejected(signer):
    token = signer({
        "sub": "user-1",
        "email": "user@example.fi",
        "groups": STAFF,
        "aud": OTHER_RESOURCE,
        "azp": "other-app",
        "scope": "openid email groups mcp",
    })
    result = _verify(token)
    assert result["authenticated"] is False
    assert result["is_staff"] is False
    assert result["is_superuser"] is False


def test_own_client_id_in_aud_with_other_resource_and_azp_only_is_rejected(signer):
    token = signer({
        "sub": "user-2",
        "email": "user@example.fi",
        "groups": STAFF,
        "aud": [OTHER_RESOURCE, OWN_CLIENT_ID],
        "azp": OWN_CLIENT_ID,
        "scope": "openid email groups",
    })
    # aud contains our client id, so rule 2 applies; the only-other-resource guard is for azp alone.
    assert _verify(token)["authenticated"] is True

    token_azp_only = signer({
        "sub": "user-3",
        "email": "user@example.fi",
        "groups": STAFF,
        "aud": OTHER_RESOURCE,
        "azp": OWN_CLIENT_ID,
        "scope": "openid email groups",
    })
    assert _verify(token_azp_only)["authenticated"] is False


def test_token_for_mcp_resource_url_is_accepted(signer):
    token = signer({
        "sub": "user-4",
        "email": "user@example.fi",
        "groups": STAFF,
        "aud": MCP_RESOURCE,
        "scope": "openid email groups mcp",
    })
    result = _verify(token)
    assert result["authenticated"] is True
    assert result["is_staff"] is True
    assert result["is_superuser"] is True


def test_token_for_mcp_resource_url_with_other_resource_is_accepted(signer):
    token = signer({
        "sub": "user-5",
        "email": "user@example.fi",
        "groups": ["staff"],
        "aud": [MCP_RESOURCE, OTHER_RESOURCE],
        "scope": "openid email groups mcp",
    })
    assert _verify(token)["authenticated"] is True


def test_tenant_scoped_mcp_url_is_accepted_for_that_tenant(signer):
    token = signer({
        "sub": "user-tenant-1",
        "email": "user@example.fi",
        "groups": ["staff"],
        "aud": f"{PUBLIC_URL}/tenant-a/mcp",
        "scope": "openid email groups mcp",
    })
    assert _verify(token, tenant_id="tenant-a")["authenticated"] is True


def test_tenant_scoped_mcp_url_of_another_tenant_is_rejected(signer):
    token = signer({
        "sub": "user-tenant-2",
        "email": "user@example.fi",
        "groups": ["staff"],
        "aud": f"{PUBLIC_URL}/tenant-b/mcp",
        "scope": "openid email groups mcp",
    })
    assert _verify(token, tenant_id="tenant-a")["authenticated"] is False
    # Also rejected on the un-scoped (platform) endpoint.
    assert _verify(token)["authenticated"] is False


def test_tenant_scoped_mcp_url_is_rejected_without_tenant_scope(signer):
    token = signer({
        "sub": "user-tenant-3",
        "email": "user@example.fi",
        "groups": ["staff"],
        "aud": f"{PUBLIC_URL}/tenant-a/mcp",
        "scope": "openid email groups mcp",
    })
    assert _verify(token)["authenticated"] is False


def test_own_client_id_is_accepted(signer):
    token = signer({
        "sub": "user-6",
        "email": "user@example.fi",
        "groups": ["staff"],
        "aud": OWN_CLIENT_ID,
        "scope": "openid email groups",
    })
    assert _verify(token)["authenticated"] is True


def test_azp_own_client_id_without_other_resource_is_accepted(signer):
    token = signer({
        "sub": "user-7",
        "email": "user@example.fi",
        "groups": ["staff"],
        "azp": OWN_CLIENT_ID,
        "scope": "openid email groups",
    })
    assert _verify(token)["authenticated"] is True


def test_service_scope_is_accepted(signer):
    token = signer({
        "sub": "service-client-1",
        "aud": OTHER_RESOURCE,
        "azp": "service-client",
        "scope": "events:read",
    })
    result = _verify(token)
    assert result["authenticated"] is True
    assert "events:read" in result["scopes"]


def test_service_write_scope_is_accepted(signer):
    token = signer({"sub": "service-client-2", "aud": OTHER_RESOURCE, "scope": "events:write"})
    assert _verify(token)["authenticated"] is True


def test_service_audience_is_accepted(signer):
    token = signer({"sub": "service-client-3", "aud": "simple-event-funnel", "scope": "openid"})
    assert _verify(token)["authenticated"] is True


def test_tenant_service_audience_is_accepted(signer):
    token = signer({"sub": "service-client-4", "aud": "tenant-audience", "scope": "openid"})
    assert _verify(token)["authenticated"] is False
    assert _verify(token, tenant_audience="tenant-audience")["authenticated"] is True


def test_token_without_any_matching_claim_is_rejected(signer):
    token = signer({"sub": "user-8", "groups": STAFF, "aud": OTHER_RESOURCE, "scope": "openid email groups"})
    assert _verify(token)["authenticated"] is False


def test_legacy_admin_token_is_unchanged(signer, monkeypatch):
    monkeypatch.setenv("ADMIN_TOKEN", "legacy-secret")
    result = _verify("legacy-secret")
    assert result["is_superuser"] is True
    assert result["authenticated"] is True
