from src.main import discovery_sources, event_source_for
from src.models import TenantConfig


def _tenant(tid, name, source_type):
    return TenantConfig(id=tid, name=name, source_type=source_type, base_url="https://example.org")


def test_katrina_tenant_source_labels():
    src = event_source_for(_tenant("riihimaki", "Riihimäki", "katrina"))
    assert src.upstream == "katrina"
    assert src.upstream_label == "Katrina"
    assert src.tenant_label == "Riihimäki"


def test_kirkon_tapahtumat_tenant_source_labels():
    src = event_source_for(_tenant("kt-riihimaki", "Riihimäki", "kirkon-tapahtumat"))
    assert src.upstream_label == "Kirkon tapahtumat"


def test_discovery_advertises_every_source():
    sources = discovery_sources([
        _tenant("riihimaki", "Riihimäki", "katrina"),
        _tenant("kt-riihimaki", "Riihimäki", "kirkon-tapahtumat"),
    ])
    assert [s["upstream_label"] for s in sources] == ["Katrina", "Kirkon tapahtumat"]
    assert all(s["tenant_label"] == "Riihimäki" for s in sources)
