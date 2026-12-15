import json

import httpx
import pytest

from src.adapters import LinkedEventsAdapter, create_adapter
from src.linked_events import LinkedEventsClient, LinkedEventsError, build_write_body, raw_to_event_detail
from src.models import TenantConfig

BASE = "https://events.example.org/linkedevents/v1"


def _tenant(**cfg):
    source_config = {"publisher": "org:parish", "api_key": "k-secret", **cfg}
    return TenantConfig(id="riihimaki", name="Riihimäki", source_type="linked-events", base_url=BASE, source_config=source_config)


def _event(eid="sieve:1", name="Kanttorin konsertti", start="2027-01-10T18:00:00+02:00"):
    return {
        "id": eid,
        "name": {"fi": name},
        "description": {"fi": "<p>Musiikkia <b>kaikille</b></p>"},
        "start_time": start,
        "end_time": "2027-01-10T19:30:00+02:00",
        "location": {"@id": f"{BASE}/place/tprek:9/", "name": {"fi": "Keskuskirkko"}, "street_address": {"fi": "Kirkkotie 1"}},
        "keywords": [{"@id": f"{BASE}/keyword/yso:p1/", "name": {"fi": "musiikki"}}],
        "info_url": {"fi": "https://example.org/x"},
        "super_event": None,
    }


def _transport(handler):
    return httpx.MockTransport(handler)


def test_raw_event_maps_to_event_detail():
    ev = raw_to_event_detail(_event())
    assert ev.id == "sieve:1"
    assert ev.title == "Kanttorin konsertti"
    assert ev.venue == "Keskuskirkko"
    assert ev.venue_address == "Kirkkotie 1"
    assert ev.category == "musiikki"
    assert ev.description_clean == "Musiikkia kaikille"
    assert ev.link_url == "https://example.org/x"


def test_raw_event_without_location_or_end_time():
    raw = _event()
    raw.pop("location")
    raw["end_time"] = None
    ev = raw_to_event_detail(raw)
    assert ev.venue == ""
    assert ev.end_time is None


@pytest.mark.asyncio
async def test_list_follows_pagination_and_sends_key_and_publisher():
    seen = []

    def handler(request):
        seen.append(request)
        if "page=2" in str(request.url):
            return httpx.Response(200, json={"meta": {"next": None}, "data": [_event("sieve:2")]})
        return httpx.Response(200, json={"meta": {"next": f"{BASE}/event/?page=2"}, "data": [_event("sieve:1")]})

    client = LinkedEventsClient(BASE, "org:parish", api_key="k-secret", transport=_transport(handler))
    items = await client.list_events(start="2027-01-01")
    assert [i["id"] for i in items] == ["sieve:1", "sieve:2"]
    first = seen[0]
    assert first.url.params["publisher"] == "org:parish"
    assert first.url.params["start"] == "2027-01-01"
    assert first.headers["apikey"] == "k-secret"


@pytest.mark.asyncio
async def test_create_and_update_post_put_with_body():
    calls = []

    def handler(request):
        calls.append((request.method, request.url.path, json.loads(request.content or b"{}")))
        return httpx.Response(201 if request.method == "POST" else 200, json={"id": "sieve:9"})

    client = LinkedEventsClient(BASE, "org:parish", api_key="k", transport=_transport(handler))
    body = build_write_body(name="Virsi", start_time="2027-02-01T10:00:00+02:00", end_time=None,
                            publisher="org:parish", data_source="sieve", location_id="tprek:9",
                            keyword_ids=["yso:p1"], base_url=BASE, local_id="42")
    await client.create_event(body)
    await client.update_event("sieve:9", body)
    assert calls[0][0] == "POST" and calls[0][1] == "/linkedevents/v1/event/"
    assert calls[1][0] == "PUT" and calls[1][1] == "/linkedevents/v1/event/sieve:9/"
    sent = calls[0][2]
    assert sent["id"] == "sieve:42"
    assert sent["location"] == {"@id": f"{BASE}/place/tprek:9/"}
    assert sent["keywords"] == [{"@id": f"{BASE}/keyword/yso:p1/"}]
    assert sent["publisher"] == "org:parish"


@pytest.mark.asyncio
async def test_error_response_raises_without_leaking_key():
    client = LinkedEventsClient(BASE, "org:parish", api_key="k-secret",
                                transport=_transport(lambda r: httpx.Response(403, text="forbidden")))
    with pytest.raises(LinkedEventsError) as exc:
        await client.create_event({"name": {"fi": "x"}})
    assert "k-secret" not in str(exc.value)


@pytest.mark.asyncio
async def test_adapter_fetch_is_scoped_and_normalised(monkeypatch):
    adapter = create_adapter(_tenant())
    assert isinstance(adapter, LinkedEventsAdapter)

    def handler(request):
        assert request.url.params["publisher"] == "org:parish"
        return httpx.Response(200, json={"meta": {"next": None}, "data": [_event()]})

    adapter._client = LinkedEventsClient(BASE, "org:parish", api_key="k-secret", transport=_transport(handler))
    events, raw = await adapter.fetch_events()
    assert len(events) == 1 and events[0].title == "Kanttorin konsertti"
    assert adapter.get_health()["online"] is True


def test_adapter_health_and_matching_do_not_expose_key():
    adapter = create_adapter(_tenant())
    assert "k-secret" not in json.dumps(adapter.get_health())
    assert adapter.matches_tenant(_tenant())
    assert not adapter.matches_tenant(_tenant(publisher="org:other"))


def test_publisher_is_required():
    with pytest.raises(ValueError):
        LinkedEventsClient(BASE, "")
