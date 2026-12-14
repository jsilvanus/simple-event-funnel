from datetime import datetime
from typing import List
from .models import (
    EventSummary,
    EventDetail,
    CanvaDataTable,
    CanvaColumn,
    CanvaRow,
    CanvaCellValue,
)


def build_upcoming_events_table(events: List[EventSummary]) -> CanvaDataTable:
    """
    Builds a Canva DataTable for upcoming events, ready for Canva Bulk Create / Autofill
    (e.g. weekly bulletins, concert lists, event tables).
    """
    columns = [
        CanvaColumn(name="otsikko", type="string"),
        CanvaColumn(name="paiva", type="string"),
        CanvaColumn(name="klo", type="string"),
        CanvaColumn(name="aika_ja_paikka", type="string"),
        CanvaColumn(name="paikka", type="string"),
        CanvaColumn(name="osoite", type="string"),
        CanvaColumn(name="kategoria", type="string"),
        CanvaColumn(name="linkki", type="string"),
        CanvaColumn(name="pvm_aikaleima", type="date"),
    ]

    rows: List[CanvaRow] = []
    for ev in events:
        # Calculate Unix epoch seconds for date cell
        try:
            dt = datetime.fromisoformat(ev.start_time)
            epoch_sec = int(dt.timestamp())
        except Exception:
            epoch_sec = 0

        aika_ja_paikka = f"{ev.date_display} {ev.time_display} • {ev.venue}"

        row_values = [
            CanvaCellValue(type="string", value=ev.title),
            CanvaCellValue(type="string", value=ev.date_display),
            CanvaCellValue(type="string", value=ev.time_display),
            CanvaCellValue(type="string", value=aika_ja_paikka),
            CanvaCellValue(type="string", value=ev.venue),
            CanvaCellValue(type="string", value=ev.venue_address or ""),
            CanvaCellValue(type="string", value=ev.category),
            CanvaCellValue(type="string", value=ev.link_url or ""),
            CanvaCellValue(type="date", value=epoch_sec),
        ]
        rows.append(CanvaRow(values=row_values))

    return CanvaDataTable(columns=columns, rows=rows)


def build_single_event_table(event: EventDetail) -> CanvaDataTable:
    """
    Builds a single-row Canva DataTable for spotlight slides / posters.
    """
    columns = [
        CanvaColumn(name="otsikko", type="string"),
        CanvaColumn(name="otsikko_iso", type="string"),
        CanvaColumn(name="paiva", type="string"),
        CanvaColumn(name="klo", type="string"),
        CanvaColumn(name="aika_ja_paikka", type="string"),
        CanvaColumn(name="paikka", type="string"),
        CanvaColumn(name="osoite", type="string"),
        CanvaColumn(name="kuvaus", type="string"),
        CanvaColumn(name="lyhyt_kuvaus", type="string"),
        CanvaColumn(name="lisatiedot", type="string"),
        CanvaColumn(name="kategoria", type="string"),
        CanvaColumn(name="pvm_aikaleima", type="date"),
    ]

    try:
        dt = datetime.fromisoformat(event.start_time)
        epoch_sec = int(dt.timestamp())
    except Exception:
        epoch_sec = 0

    snippets = event.slide_snippets

    row_values = [
        CanvaCellValue(type="string", value=event.title),
        CanvaCellValue(type="string", value=event.title.upper()),
        CanvaCellValue(type="string", value=event.date_display),
        CanvaCellValue(type="string", value=event.time_display),
        CanvaCellValue(type="string", value=snippets.time_and_venue),
        CanvaCellValue(type="string", value=event.venue),
        CanvaCellValue(type="string", value=event.venue_address or ""),
        CanvaCellValue(type="string", value=event.description_clean),
        CanvaCellValue(type="string", value=snippets.short_body),
        CanvaCellValue(type="string", value=snippets.contact_line or ""),
        CanvaCellValue(type="string", value=event.category),
        CanvaCellValue(type="date", value=epoch_sec),
    ]

    return CanvaDataTable(columns=columns, rows=[CanvaRow(values=row_values)])


def build_map_views_table(views: List[dict], svg_url_for) -> CanvaDataTable:
    """
    Builds a Canva DataTable of saved map views, one row per view.
    `svg_url_for(slug)` returns the SiEvE URL of that view's SVG for the requested date and zoom.
    """
    columns = [
        CanvaColumn(name="karttanimi", type="string"),
        CanvaColumn(name="tunniste", type="string"),
        CanvaColumn(name="kartta_svg_url", type="string"),
    ]
    rows = [
        CanvaRow(values=[
            CanvaCellValue(type="string", value=str(v.get("title") or v.get("slug") or "")),
            CanvaCellValue(type="string", value=str(v.get("slug") or "")),
            CanvaCellValue(type="string", value=svg_url_for(str(v.get("slug") or ""))),
        ])
        for v in views
        if isinstance(v, dict) and v.get("slug")
    ]
    return CanvaDataTable(columns=columns, rows=rows)
