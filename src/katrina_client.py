import os
import re
import time
import logging
from datetime import datetime, timedelta
from typing import List, Optional, Dict, Any, Tuple
import httpx

from .models import KatrinaRawEvent, KatrinaRoom, TenantConfig

logger = logging.getLogger("event-linker.katrina")

KATRINA_BASE_URL = os.getenv("KATRINA_BASE_URL", "https://www.katrina.fi/data/srk/riihimaki/lehteen")
KATRINA_API_TOKEN = os.getenv("KATRINA_API_TOKEN", "")
MOCK_MODE = os.getenv("KATRINA_MOCK_MODE", "auto")  # 'auto', 'always', 'never'


def mock_events_enabled() -> bool:
    """Simulated events are only produced when MOCK_EVENTS is set (dev and test). Read per call."""
    return os.getenv("MOCK_EVENTS", "").strip().lower() in ("1", "true", "yes", "on")


def use_mock_events(mode: str, configured: bool) -> bool:
    return mock_events_enabled() and (mode == "always" or (mode == "auto" and not configured))

_TUNNUS_RE = re.compile(r"(tunnus=)[^&\s'\"]+")


def redact_error(text: str) -> str:
    """Hides the Katrina tunnus token that httpx puts into error URLs."""
    return _TUNNUS_RE.sub(r"\1***", str(text))


_KATRINA_URL_RE = re.compile(r"/data/([^/]+)/([^/]+)/lehteen/?$")


def parse_katrina_base_url(base_url: str) -> Tuple[Optional[str], Optional[str]]:
    """Extracts (srktunnus, srknimi) from a Katrina www-module base URL if present."""
    match = _KATRINA_URL_RE.search(base_url.strip().rstrip("/"))
    if match:
        return match.group(1), match.group(2)
    return None, None


def mask_token(token: str) -> str:
    """Returns a safe masked representation of a Katrina API token."""
    if not token:
        return ""
    if len(token) <= 4:
        return "••••"
    return "•" * min(8, len(token) - 4) + token[-4:]


class KatrinaClient:
    def __init__(
        self,
        base_url: str = KATRINA_BASE_URL,
        token: str = KATRINA_API_TOKEN,
        events_endpoint: str = "lehteen.php",
        groups_endpoint: str = "paaryhmat.php",
        paaryhma: Optional[str] = None,
        mock_mode: str = MOCK_MODE,
        tenant_id: str = "riihimaki",
        tenant_name: str = "Riihimäen seurakunta",
    ):
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.events_endpoint = (events_endpoint or "lehteen.php").lstrip("/")
        self.groups_endpoint = (groups_endpoint or "paaryhmat.php").lstrip("/")
        self.default_paaryhma = paaryhma or None
        self.mock_mode = mock_mode or "auto"
        self.tenant_id = tenant_id
        self.tenant_name = tenant_name
        self._last_successful_sync: Optional[datetime] = None
        self._last_error: Optional[str] = None
        self._is_online = False

    @classmethod
    def from_tenant(cls, tenant: TenantConfig) -> "KatrinaClient":
        return cls(
            base_url=tenant.base_url,
            token=tenant.tunnus,
            events_endpoint=tenant.events_endpoint,
            groups_endpoint=tenant.groups_endpoint,
            paaryhma=tenant.paaryhma,
            mock_mode=tenant.mock_mode,
            tenant_id=tenant.id,
            tenant_name=tenant.name,
        )

    @property
    def is_configured(self) -> bool:
        return bool(self.token and self.token != "mock")

    async def fetch_events(
        self,
        start_date: Optional[str] = None,  # YYYYMMDD
        end_date: Optional[str] = None,    # YYYYMMDD
        paaryhma: Optional[str] = None,
    ) -> List[KatrinaRawEvent]:
        """
        Fetches events from Katrina's configured events endpoint (default: lehteen.php).
        Falls back to mock parish events if token is not configured or in auto-mock mode.
        """
        if use_mock_events(self.mock_mode, self.is_configured):
            logger.info("Using simulated Katrina parish event feed (mock mode) for tenant=%s", self.tenant_id)
            self._is_online = True
            self._last_successful_sync = datetime.now()
            return self._generate_mock_events()

        params: Dict[str, str] = {"tunnus": self.token}
        if start_date:
            params["alku"] = start_date
        if end_date:
            params["loppu"] = end_date
        effective_paaryhma = paaryhma or self.default_paaryhma
        if effective_paaryhma:
            params["paaryhma"] = effective_paaryhma

        url = f"{self.base_url}/{self.events_endpoint}"
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                res = await client.get(url, params=params)
                res.raise_for_status()
                data = res.json()

                if not isinstance(data, list):
                    logger.warning("Katrina returned non-list response for tenant=%s: %s", self.tenant_id, type(data))
                    return []

                raw_events = [KatrinaRawEvent.model_validate(item) for item in data]
                self._is_online = True
                self._last_successful_sync = datetime.now()
                self._last_error = None
                return raw_events

        except Exception as exc:
            self._is_online = False
            self._last_error = redact_error(exc)
            logger.error("Error communicating with Katrina ERP for tenant=%s: %s", self.tenant_id, exc)
            if self.mock_mode == "auto" and mock_events_enabled():
                logger.warning("Falling back to simulated events due to Katrina error for tenant=%s", self.tenant_id)
                return self._generate_mock_events()
            raise

    async def fetch_main_groups(self) -> List[Dict[str, str]]:
        """Fetches main groups from configured groups endpoint (default: paaryhmat.php)."""
        if use_mock_events(self.mock_mode, self.is_configured):
            return [
                {"id": "1", "paaryhma": self.tenant_name},
                {"id": "2", "paaryhma": "Keskuskirkko"},
                {"id": "3", "paaryhma": "Pääskypolku"},
            ]

        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                res = await client.get(f"{self.base_url}/{self.groups_endpoint}", params={"tunnus": self.token})
                res.raise_for_status()
                return res.json()
        except Exception as exc:
            logger.error("Error fetching main groups for tenant=%s: %s", self.tenant_id, exc)
            return [{"id": "1", "paaryhma": self.tenant_name}]

    async def test_connection(self) -> Dict[str, Any]:
        """Tests connectivity to the tenant's Katrina www-module endpoints without mutating cache."""
        started = time.perf_counter()
        is_mock = use_mock_events(self.mock_mode, self.is_configured)
        if is_mock:
            events = self._generate_mock_events()
            groups = await self.fetch_main_groups()
            elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
            return {
                "ok": True,
                "reachable": True,
                "mock_mode": True,
                "events_count": len(events),
                "main_groups_count": len(groups),
                "main_groups": groups,
                "sample_events": [e.otsikko for e in events[:5]],
                "response_time_ms": elapsed_ms,
                "error": None,
            }

        try:
            params: Dict[str, str] = {"tunnus": self.token}
            if self.default_paaryhma:
                params["paaryhma"] = self.default_paaryhma
            async with httpx.AsyncClient(timeout=10.0) as client:
                ev_res = await client.get(f"{self.base_url}/{self.events_endpoint}", params=params)
                ev_res.raise_for_status()
                ev_data = ev_res.json()
                if not isinstance(ev_data, list):
                    raise ValueError(f"Expected JSON list from {self.events_endpoint}, got {type(ev_data).__name__}")
                raw_events = [KatrinaRawEvent.model_validate(item) for item in ev_data]

                groups: List[Dict[str, Any]] = []
                try:
                    gr_res = await client.get(f"{self.base_url}/{self.groups_endpoint}", params={"tunnus": self.token})
                    gr_res.raise_for_status()
                    gr_data = gr_res.json()
                    if isinstance(gr_data, list):
                        groups = gr_data
                except Exception as gr_exc:
                    logger.warning("Main groups test failed for tenant=%s: %s", self.tenant_id, gr_exc)

            elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
            return {
                "ok": True,
                "reachable": True,
                "mock_mode": False,
                "events_count": len(raw_events),
                "main_groups_count": len(groups),
                "main_groups": groups,
                "sample_events": [e.otsikko for e in raw_events[:5]],
                "response_time_ms": elapsed_ms,
                "error": None,
            }
        except Exception as exc:
            elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
            return {
                "ok": False,
                "reachable": False,
                "mock_mode": False,
                "events_count": 0,
                "main_groups_count": 0,
                "main_groups": [],
                "sample_events": [],
                "response_time_ms": elapsed_ms,
                "error": redact_error(exc),
            }

    def get_health(self) -> Dict[str, Any]:
        return {
            "reachable": self._is_online,
            "last_successful_sync": self._last_successful_sync.isoformat() if self._last_successful_sync else None,
            "last_error": self._last_error,
            "configured": self.is_configured,
            "mock_mode": use_mock_events(self.mock_mode, self.is_configured),
        }

    def _generate_mock_events(self) -> List[KatrinaRawEvent]:
        """Generates realistic upcoming events for Riihimäen seurakunta."""
        now = datetime.now()
        
        # Calculate upcoming Sunday
        days_ahead = 6 - now.weekday()
        if days_ahead <= 0:
            days_ahead += 7
        next_sunday = now + timedelta(days=days_ahead)
        sun_str = f"{next_sunday.day}.{next_sunday.month}.{next_sunday.year}"
        wed_dt = next_sunday - timedelta(days=4)
        wed_str = f"{wed_dt.day}.{wed_dt.month}.{wed_dt.year}"
        fri_dt = next_sunday - timedelta(days=2)
        fri_str = f"{fri_dt.day}.{fri_dt.month}.{fri_dt.year}"

        return [
            KatrinaRawEvent(
                id="1166",
                ryhmaid="10",
                otsikko="Messu Keskuskirkossa",
                kuvaus="<p>Tervetuloa viettämään sunnuntain messua Riihimäen Keskuskirkkoon. Liturgina ja saarnaajana toimii Matti Meikäläinen, kanttorina Maija Musiikki. Messun jälkeen kirkkokahvit seurakuntasalissa.</p>",
                linkki="https://www.riihimaenseurakunta.fi/tapahtumat/messu-1166",
                linkinNimi="Ilmoittaudu kyyditykseen",
                alue="Jumalanpalvelukset",
                alueet=["Jumalanpalvelukset", "Musiikki ja konsertit", "Keskuskirkko"],
                alkuPvm=sun_str,
                alkuVp="Su",
                alkuKlo="10:00",
                loppuPvm=sun_str,
                loppuVp="Su",
                loppuKlo="11:30",
                tila2="Keskuskirkko",
                valittuTilaId="101",
                tilat=[
                    KatrinaRoom(
                        tilanId="101",
                        nimi="Keskuskirkko Kirkkosali",
                        oikeaNimi="Keskuskirkko",
                        alkuKlo="09:00",
                        loppuKlo="12:30",
                        lahiosoite="Hämeenkatu 5",
                        postinumero="11100",
                        toimipaikka="Riihimäki",
                        puhelin="019 7481",
                        tilaValittu="1",
                    )
                ],
                paaryhmanId="1",
                paaryhmanNimi="Riihimäen seurakunta",
                muutettu="2026-04-01 10:00:00",
            ),
            KatrinaRawEvent(
                id="1167",
                otsikko="Perhekerho ja vauvakahvila",
                kuvaus="<p>Lapsiperheiden avoin kohtaamispaikka. Tarjolla leikkiä, juttuseuraa ja pientä välipalaa. Vapaa pääsy ilman ennakkoilmoittautumista!</p>",
                linkki="https://www.riihimaenseurakunta.fi/perheet",
                alue="Lapset ja perheet",
                alueet=["Lapset ja perheet", "Pääskypolku"],
                alkuPvm=wed_str,
                alkuVp="Ke",
                alkuKlo="09:30",
                loppuPvm=wed_str,
                loppuVp="Ke",
                loppuKlo="11:30",
                tila2="Pääskypolun seurakuntakoti",
                valittuTilaId="201",
                tilat=[
                    KatrinaRoom(
                        tilanId="201",
                        nimi="Pääskypolku Kerhotila",
                        oikeaNimi="Pääskypolun seurakuntakoti",
                        alkuKlo="09:00",
                        loppuKlo="12:00",
                        lahiosoite="Pääskypolku 1",
                        postinumero="11130",
                        toimipaikka="Riihimäki",
                        puhelin="019 748 200",
                        tilaValittu="1",
                    )
                ],
                paaryhmanId="1",
                paaryhmanNimi="Riihimäen seurakunta",
                muutettu="2026-04-02 08:30:00",
            ),
            KatrinaRawEvent(
                id="1168",
                otsikko="Urkukonsertti: Kevään valoa",
                kuvaus="<p>Urkutaiteilija Maija Musiikki tulkitsee J.S. Bachin ja ranskalaisten romantikkojen urkumusiikkia Keskuskirkon upeilla uruilla. Vapaa pääsy, ohjelma 10 € Yhteisvastuukeräyksen hyväksi.</p>",
                linkki="https://www.riihimaenseurakunta.fi/konsertit/kevaan-valoa",
                alue="Musiikki ja konsertit",
                alueet=["Musiikki ja konsertit", "Keskuskirkko"],
                alkuPvm=fri_dt.strftime("%d.%m.%Y"),
                alkuVp="Pe",
                alkuKlo="19:00",
                loppuPvm=fri_dt.strftime("%d.%m.%Y"),
                loppuVp="Pe",
                loppuKlo="20:15",
                tila2="Keskuskirkko",
                valittuTilaId="101",
                tilat=[
                    KatrinaRoom(
                        tilanId="101",
                        nimi="Keskuskirkko Kirkkosali",
                        oikeaNimi="Keskuskirkko",
                        alkuKlo="17:30",
                        loppuKlo="21:00",
                        lahiosoite="Hämeenkatu 5",
                        postinumero="11100",
                        toimipaikka="Riihimäki",
                        puhelin="019 7481",
                        tilaValittu="1",
                    )
                ],
                paaryhmanId="1",
                paaryhmanNimi="Riihimäen seurakunta",
                muutettu="2026-04-03 12:00:00",
            ),
            KatrinaRawEvent(
                id="1169",
                otsikko="Nuorten ilta",
                kuvaus="<p>Pelailua, hengailua, iltahartaus ja pizzaa rippikouluikäisille ja sitä vanhemmille nuorille. Tule sellaisena kuin olet!</p>",
                linkki="https://www.riihimaenseurakunta.fi/nuoret",
                alue="Nuoret ja rippikoulu",
                alueet=["Nuoret ja rippikoulu", "Keskuskirkko"],
                alkuPvm=fri_dt.strftime("%d.%m.%Y"),
                alkuVp="Pe",
                alkuKlo="18:00",
                loppuPvm=fri_dt.strftime("%d.%m.%Y"),
                loppuVp="Pe",
                loppuKlo="21:00",
                tila2="Keskuskirkon nuortentila",
                valittuTilaId="103",
                tilat=[
                    KatrinaRoom(
                        tilanId="103",
                        nimi="Keskuskirkko Nuortentila",
                        oikeaNimi="Keskuskirkon nuortentila",
                        alkuKlo="17:30",
                        loppuKlo="21:30",
                        lahiosoite="Hämeenkatu 5",
                        postinumero="11100",
                        toimipaikka="Riihimäki",
                        puhelin="019 7481",
                        tilaValittu="1",
                    )
                ],
                paaryhmanId="1",
                paaryhmanNimi="Riihimäen seurakunta",
                muutettu="2026-04-03 14:00:00",
            ),
        ]
