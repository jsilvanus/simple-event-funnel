# Riihimäen seurakunta — SiEvE (`simple-event-funnel`)

**SiEvE** (`simple-event-funnel`) on Riihimäen seurakunnan (`riksunsrk`) moniasiakaspohjainen tapahtumaintegraatio- ja välityspalvelu (Katrina Kirkko-ERP, Kirkon tapahtumat), joka yhdistää tapahtuma- ja tilavaraustiedot REST APIin, Tunnus-palveluhakuun, Canva Data Connector -rajapintoihin ja MCP-päätepisteisiin.

Palvelu tarjoaa:
1. **Katrina-integraatiokerroksen:** Hakee, suojaa, normalisoi ja välimuistittaa Katrinan www-moduulirajapinnan tapahtuma-, tila- ja henkilötiedot.
2. **PostgreSQL-välimuistin ja tilannekuvan:** Tallentaa tapahtumat ja niiden JSON-rakenteet tuotantopalvelimen keskitettyyn PostgreSQL 16 -tietokantaan (`pg.shared.local:5432 / katrina_tunneli_prod`), tarjoten vikasietoisen L2-pysyvyyden, historiatietueet ja offline fallbackin Katrinan huoltojaksojen aikana.
3. **Modernin REST API:n:** Tarjoaa suodatettavat tapahtumalausekkeet, ISO 8601 -aikaleimat sekä esitysvalmiit tekstikatkelmat (snippets).
4. **Tunnus-palveluhaun:** Rekisteröityy automaattisesti seurakunnan Tunnus-palveluhakemistoon (`capabilities: ['events', 'calendar', 'canva_connector']`).
5. **Canva Data Connector -tuen:** Mahdollistaa Canva-esitysten, lehti-ilmoitusten ja viikkotiedotteiden automaattisen muodostamisen Canva Bulk Create- ja Autofill-toiminnoilla `canva-pieco-app`-sovelluksen kautta.

---

## 📚 Dokumentaatio ja tekniset määritykset

- 📋 [**PLAN.md**](./PLAN.md) — Kattava tekninen arkkitehtuuri- ja toteutussuunnitelma.
- 📐 [**docs/event-linker-api-contract.yaml**](./docs/event-linker-api-contract.yaml) — Täydellinen OpenAPI 3.1.0 -rajapintasopimus.
- 📖 [**references/katrina-api-specification.md**](./references/katrina-api-specification.md) — Katrinan www-moduulin virallisen spesifikaation (2016) tekninen referenssidokumentaatio.

---

## 🚀 Päätepisteet pähkinänkuoressa

| Metodi | Päätepiste | Kuvaus |
| :--- | :--- | :--- |
| `GET` | `/api/v1/events` | Suodatettu ja sivutettu tapahtumalista (aikaväli, paikka, kategoria, hakusana) |
| `GET` | `/api/v1/events/{id}` | Yksittäisen tapahtuman tiedot ja valmiit tekstikatkelmat Canva-dioille |
| `POST`| `/api/v1/sync` | Manuaalinen tai ajastettu synkronointipyyntö Katrinasta PostgreSQL-kantaan |
| `GET` | `/api/v1/sync/status` | Viimeisimmän synkronoinnin tila ja tapahtumien kokonaismäärä |
| `GET` | `/api/v1/categories` | Kategoriat, toiminta-alueet ja pääryhmät |
| `GET` | `/api/v1/venues` | Seurakunnan tilat, osoitteet ja julkiset nimet |
| `GET` | `/api/v1/canva/table/upcoming` | Canva DataTable -muotoinen taulukko tulevista tapahtumista (Bulk Create / Autofill) |
| `GET` | `/api/v1/canva/table/single/{id}` | 1-rivinen Canva DataTable yksittäisen tapahtuman esittelydialle |
| `GET` | `/api/v1/tenants/mine` | Vuokralaiset, joihin kutsujan token oikeuttaa (Tunnus-käyttäjätokenilla `parish/<seurakunta>/...`-ryhmien mukaan) |
| `GET` | `/api/v1/maps/tenants` | Sama, vain karttatukevat: `{tenants: [{id, name, parish}]}` |
| `GET` | `/api/v1/maps` | Vuokralaisen karttanäkymät (vain Kirkon tapahtumat -lähde, `sieve-map`) |
| `GET` | `/api/v1/maps/{slug}/{date}/{zoom}.svg` | Karttanäkymä SVG:nä päivän tapahtumilla (Canva-yhteensopiva) |
| `GET` | `/api/v1/canva/table/maps` | Canva DataTable karttanäkymistä ja SVG-osoitteista |
| `POST` | `/api/v1/linked-events/events?tenant=<id>` | Luo tapahtuma tenantin Linked Events -instanssiin (vaatii Tunnus-kirjoitusoikeuden: `events:write` tai `parish/<seurakunta>/sieve-write`) |
| `PUT` | `/api/v1/linked-events/events/{id}?tenant=<id>` | Päivittää tapahtuman Linked Events -instanssissa (sama kirjoitusoikeus) |
| `POST` | `/api/v1/parish/{tenant}/events?source=<id>` | Luo tapahtuma Sieveen (`sieve`-tyyppinen kokoelma, tunnus `sieve-<uuid>`; vaatii `parish/<seurakunta>/sieve-write`) |
| `PUT` | `/api/v1/parish/{tenant}/events/{id}?source=<id>` | Muokkaa Sieveen luotua tapahtumaa (osittainen päivitys) |
| `DELETE` | `/api/v1/parish/{tenant}/events/{id}?source=<id>` | Poistaa Sieveen luodun tapahtuman (pehmeä poisto) |
| `GET` | `/.well-known/tunnus-discovery`| Tunnus Service Discovery -rekisteröintimanifesti |
| `GET` | `/health` | Palvelun, PostgreSQL-tietokannan ja Katrina-yhteyden terveystarkistus |

**Kartat:** Kartat ovat vuokralaiskohtainen asetus (`maps`), riippumaton tapahtumalähteestä (`source_type`). Asetus: `enabled`, `base_url` (sieve-map-rajapinnan osoite, esim. `https://kirkontapahtumat.fi/api/v2/sieve-map`), `bearer_token` (salaisuus; admin-API ei palauta sitä, vain `has_bearer_token` ja maskattu arvo; tyhjä arvo päivityksessä säilyttää vanhan) ja `tenant` (ylävirran vuokralaisen tunnus; tyhjä = tokenin organisaatio). Admin-käyttöliittymässä: Map Views -osio. Taaksepäin yhteensopivuus: Kirkon tapahtumat -vuokralaisella, jolla ei ole `maps`-asetusta, käytetään edelleen `source_config`:n `map_base_url`, `map_tenant` ja `bearer_token`-arvoja (oletus `base_url`:sta: `…/api/v2/sieve` → `…/api/v2/sieve-map`). Huom.: tällaisen vuokralaisen admin-lomakkeessa kartta-asetukset näkyvät tyhjinä, vaikka vanhat arvot toimivat. Kartat pois päältä vuokralaiselta, jolla on vanhat asetukset, ei onnistu pelkällä `enabled: false` -valinnalla (ks. MapsClient). SVG-välimuisti: TTL 1 vrk viimeisestä käytöstä (`MAP_SVG_IDLE_TTL_SECONDS`); tämän päivän ja tulevien päivien kartat vanhenevat lisäksi 15 min haun jälkeen (`MAP_SVG_FRESH_SECONDS`); enintään 64 Mt (`MAP_SVG_CACHE_MAX_BYTES`), vastauksessa `X-Sieve-Cache: hit|miss`. MCP-työkalut: `list_map_views`, `get_map_svg`. Discovery: capability `maps` ja `metadata.maps` (reitit + näkymät per vuokralainen). `GET /api/v1/maps?date=YYYY-MM-DD` lisää näkymiin `event_count`, kun ylävirta sen palauttaa.

**Tunnus-käyttäjätokenit:** `auth_mode: tunnus` hyväksyy edelleen palvelutokenit (`events:read` -scope, kaikki vuokralaiset). Käyttäjätokenilla, jossa on `groups`-claim, pääsy vaatii ryhmän `parish/<seurakunta>` tai `parish/<seurakunta>/...`; seurakunta on `source_config.parish` (oletus vuokralaisen id). Ei sopivaa ryhmää: 404; ei ryhmiä eikä palvelu-scopea: 401.

**Julkaisupalvelujen tunnukset:** Menoinfo/Townbase ja Linked Events käyttävät aina kirjautuneen Tunnus-käyttäjän omia, käyttäjä- ja kohdekohtaisesti tallennettuja tunnuksia. Jaettuja tenant- tai target-tunnuksia ei hyväksytä, eikä palvelutokeni voi lähettää näihin palveluihin. PostgreSQL-käytössä henkilökohtaisten salasanojen ja API-avainten salaus edellyttää ympäristömuuttujaa `PUBLISHING_CREDENTIALS_KEY` (aiemmin `MENOINFO_CREDENTIALS_KEY`; vähintään 32 tavun satunnainen, sovelluksen ulkopuolella hallittu salaisuus). Muuttujan on oltava sama kaikilla instansseilla. Tuotantolähetys estyy, ellei auditointirivi voida tallentaa PostgreSQL:ään ennen ulkoista pyyntöä.

---

**Tapahtumakokoelmat (lähteet):** Seurakunta (vuokralainen) voi saada tapahtumia useasta lähteestä: Katrinasta ja/tai Kirkon tapahtumista. Jokainen lähde on oma kokoelmansa. Kokoelmia ei yhdistetä, ja tapahtumien tunnukset ovat lähteen omia tunnuksia.
- Lähteet asetetaan vuokralaisen kenttään `sources` (`id`, `type`, `enabled`, lähdekohtaiset tunnukset ja valinnainen `horizon_days`). Ilman listaa vanhat yksittäiset kentät muodostavat yhden lähteen (id `katrina` tai `kt`), ja vanhat vuokralaiset toimivat ennallaan.
- `source`-parametri valitsee kokoelman (`?source=kt`, `?source=katrina`) tapahtumapäätepisteissä (`/api/v1/events`, `/api/v1/events/{id}`, `/api/v1/categories`, `/api/v1/venues`, Canva-taulukot, `/api/v1/sync`, `/api/v1/sync/status`) ja MCP-työkaluissa. Ilman parametria käytetään oletuskokoelmaa, eli vuokralaisen ensimmäistä käytössä olevaa lähdettä. Tuntematon tai pois käytöstä oleva lähde antaa 404.
- `GET /api/v1/sources?tenant=<id>` listaa kokoelmat: tyypin, nimen, oletusmerkinnän, `live`-tilan (käytössä, konfiguroitu eikä viimeisin synkronointi epäonnistunut), tyypillisen ennakointiajan (`horizon.typical_days`, Kirkon tapahtumat 7 päivää, Katrina `null` = vaihtelee) sekä välimuistin tapahtumamäärän ja ajanjakson.
- Katrina ilman web-moduulia (paikkamerkki) ei ole live.
- `POST /api/v1/sync` synkronoi jokaisen kokoelman erikseen. Yhden lähteen virhe ei estä muita, ja vastauksen `sources`-listassa on kunkin oma tulos.
- Seurakunnan julkaisu-API ja -käyttöliittymä (`/api/v1/parish/{tenant}/...`, `/parish/{tenant}`) näyttävät kerralla yhden kokoelman: `?source=<id>` valitsee sen, ilman parametria käytetään oletuskokoelmaa. Kokoelmia ei yhdistetä, joten sama tapahtuma-id eri lähteissä ei häviä, ja ylikirjoitukset, julkaisutilat ja lokit ovat kokoelmakohtaisia (oletuskokoelman avaimet ovat ennallaan, muiden muotoa `<lähde>|<id>`). Käyttöliittymässä kokoelmien välilehdet näkyvät vain, kun vuokralaisella on useampi käytössä oleva lähde.
- **Sieve-omat tapahtumat** (`type: sieve`, nimi "Sieve (own events)"): seurakunta voi luoda tapahtumia suoraan Sieveen, eikä vain julkaista Katrinasta tai Kirkon tapahtumista. Lisää vuokralaiselle `sources`-listaan käytössä oleva lähde `type: sieve`. Tapahtumat tallennetaan tauluun `sieve_native_events` (pehmeä poisto), ja kokoelma on erillinen muista. Kirjoitukset tehdään samoilla REST-reiteillä kuin yllä (`POST`/`PUT`/`DELETE`) ja MCP-työkaluilla `create_sieve_event`, `update_sieve_event` ja `delete_sieve_event`, joilla on samat kirjoitusoikeudet kuin muilla kirjoitustyökaluilla. Katrina- ja Kirkon tapahtumat -kokoelmiin ei voi kirjoittaa (400). Parish-käyttöliittymässä "New event" -painike näkyy vain, kun aktiivinen kokoelma on Sieve-tyyppinen. Ajat ilman aikavyöhykettä tulkitaan Helsingin ajaksi, ja kenttien pituusrajat ovat samat REST- ja MCP-rajapinnassa. Katso `docs/event-linker-api-contract.yaml`.
- Admin-UI:n "Event sources" -osiossa lähteitä lisätään ja poistetaan. Salaisuudet näytetään maskattuina, ja tyhjä salaisuuskenttä päivityksessä säilyttää saman id:n tallennetun arvon.

## 🏛️ Seurakunnan julkaisunäkymä (`/parish/{tenant}`)

Seurakunnan henkilökunta selaa ja julkaisee tapahtumia selaimessa osoitteessa `/parish/<seurakunnan-tunnus>`.

- **Kirjautuminen:** Jos seurakunnalla on Tunnus OIDC käytössä, näkymässä on "Sign in with Tunnus OIDC" -painike. Muuten kirjaudutaan seurakunnan tunnuksilla (`Parish Staff Sign-In`). Oikeudet tulevat Tunnus-ryhmistä `parish/<seurakunta>/...`.
- **Tapahtumat:** Lista näyttää valitun tapahtumakokoelman (`source`) tapahtumat. Hakua ja suodatusta voi käyttää, ja jokaisen tapahtuman tila näkyy kohteittain.
- **Kokoelmat:** Kokoelmat hallitaan "Event Sources" -osiossa. Kukin kokoelma säilyttää omat ohituksensa, julkaisutilansa ja lokinsa.
- **Julkaisukohteet:** "Configured Publishing Targets" -osiossa määritetään kohteet. Tapahtumalle valitaan kohteet, esikatsellaan lähetettävä sisältö (preview) ja julkaistaan tai luonnostellaan. Testiajo (dry run) rakentaa sisällön lähettämättä mitään.
- **Ohitukset:** Tapahtuman tietonäkymässä voi muuttaa otsikkoa, kuvausta, paikkaa, kategorioita ja kuvaa kohdekohtaisesti. Alkuperäistä tapahtumaa ei muokata, paitsi Sieve-omia tapahtumia.
- **Uusi tapahtuma:** Sieve-tyyppisessä kokoelmassa voi luoda, muokata ja poistaa tapahtumia suoraan Sieveen. Muissa kokoelmissa tapahtumia ei voi luoda.
- **Julkaisuloki:** "Publish Audit Log" näyttää kaikki julkaisuyritykset, uusin ensin, ja niiden tilan.
- **Tunnukset:** Menoinfo- ja Linked Events -tunnukset tallennetaan kunkin käyttäjän omana asetuksena, ei kokoelman asetuksiin.

Rajapinnan kaikki reitit ovat kuvattu tiedostossa `docs/event-linker-api-contract.yaml` (tagi "Parish publishing").

## 🛠️ Paikallinen kehitys ja testaus

### Vaatimukset:
- Python 3.11+
- Virtuaaliympäristö (`venv`) tai globaali Python

### Asennus ja käynnistys:

```bash
# Siirry hakemistoon
cd dev/simple-event-funnel

# Asenna riippuvuudet
pip install -r requirements.txt

# Aja yksikkötestit
pytest -v

# Käynnistä kehityspalvelin
uvicorn src.main:app --reload --port 8000
```

Avaa selaimessa:
- Interaktiivinen Swagger UI: `http://localhost:8000/docs`
- Terveystarkistus: `http://localhost:8000/health`
- Tunnus Discovery -manifesti: `http://localhost:8000/.well-known/tunnus-discovery`
