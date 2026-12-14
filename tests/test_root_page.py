from src.root_page import render_root_page


def test_root_page_disabled_when_oidc_off():
    html = render_root_page({"enabled": False, "issuer": "https://x", "client_id": "", "scopes": "openid"})
    assert '"enabled": false' in html
    assert '"client_id": null' in html


def test_root_page_embeds_only_public_oidc_settings():
    html = render_root_page({
        "enabled": True,
        "issuer": "https://kehitys.riihimaenseurakunta.fi/identity",
        "client_id": "sieve-admin",
        "scopes": "openid profile email groups",
        "admin_groups": ["parish/riihimaki/sieve-write"],
        "role_map": {"secret-group": "admin"},
    })
    assert '"client_id": "sieve-admin"' in html
    assert "role_map" not in html
    assert "__OIDC_CONFIG__" not in html


def test_root_page_builds_links_from_location_not_absolute_paths():
    html = render_root_page({"enabled": False})
    assert 'href="/admin"' not in html
    assert "basePath" in html


def test_config_cannot_close_script_tag():
    html = render_root_page({"enabled": True, "issuer": "</script><b>", "client_id": "c", "scopes": "openid"})
    assert "</script><b>" not in html
