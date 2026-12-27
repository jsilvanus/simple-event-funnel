# Riihimäen seurakunta — SiEvE (`simple-event-funnel`)

**SiEvE** (`simple-event-funnel`, API-versio `1.1.0`) on Riihimäen seurakunnan (`riksunsrk`) moniasiakaspohjainen tapahtumaintegraatio-, normalisointi- ja julkaisupalvelu. Se yhdistää seurakuntien tapahtuma- ja tilavaraustiedot REST APIin, Tunnus-palveluhakuun, Canva Data Connector -rajapintoihin, MCP-päätepisteisiin sekä seurakuntakohtaiseen julkaisukäyttöliittymään (`/parish`).

Palvelu tarjoaa:
1. **Useiden tapahtumalähteiden adapterit (`src/adapters.py`):** Tukee lähdetyyppejä `katrina` (Katrina Kirkko-ERP www-moduuli), `kirkon-tapahtumat` (Kirkon tapahtumat API sekä `sieve-map`-kartat), `linked-events` (Linked Events v1 REST API) ja `menoinfo` / `townbase` (Menoinfo / Townbase -portaalit).
2. **PostgreSQL-välimuistin ja pysyvyyden (`src/database.py`):** Tallentaa vuokralaiset, normalisoidut tapahtumat ja raaka-JSONit, synkronointitilat, julkaisukohteet, tapahtumakohtaiset ylikirjoitukset, julkaisulokit ja mediametatiedot PostgreSQL-tietokantaan (oletusmuuttujilla `pg.shared.local:5432 / katrina_tunneli_prod` tai `DATABASE_URL`). Jos `DATABASE_URL` ja `DB_PASSWORD` puuttuvat, palvelu toimii muistipohjaisessa (`in-memory`) tilassa. Lisäksi käytössä on L1-muistivälimuisti (`CACHE_TTL_SECONDS`, oletus `120` s).
3. **Modernin REST API:n:** Suodatettavat ja sivutetut tapahtumahaut, ISO 8601 -aikaleimat (`Europe/Helsinki`), esitysvalmiit tekstikatkelmat (`slide_snippets`) sekä kirjoitusreitit (`POST /api/v1/events`, `POST/PUT /api/v1/linked-events/events`).
4. **Seurakuntajulkaisun ja käyttöliittymät (`/`, `/parish`, `/admin`):** Root-aloitussivu Tunnus OIDC PKCE -kirjautumisella, moniasiakashallinnan Admin UI (`/admin`) sekä seurakuntakohtainen tapahtuma- ja monikanavajulkaisunäkymä (`/parish`), joka tukee julkaisukohteita `townbase` / `menoinfo`, `linked-events` ja `webhook` (mukaan lukien `enforce_draft_only` ja kuvien lataus S3:een, paikalliseen levyyn tai muistiin).
5. **Tunnus-palveluhaun (`src/discovery.py`):** Rekisteröityy aktiivisesti Tunnus-palveluhakemistoon (`PUT {TUNNUS_ISSUER}/api/v1/discovery/services/simple-event-funnel`, heartbeat `60` s välein, pois kytkettävissä `DISCOVERY_ENABLED=false`) ilmoittaen `ui_url`, `mcp_url`, `openapi_url`, `endpoints` sekä kyvykkyydet `['events', 'calendar', 'canva_connector', 'slide_snippets', 'multi_tenant', 'mcp']` (sekä `'maps'`, kun karttakelpoisia vuokralaisia on).
6. **Canva Data Connector -tuen:** Tarjoaa Canva Bulk Create- ja Autofill-yhteensopivat DataTable-rajapinnat tapahtumille ja karttanäkymille (`canva-pieco-app`-sovellukselle).
7. **Streamable HTTP MCP -palvelimen (`src/mcp.py`):** Tarjoaa alustatason superuser-MCP:n (`POST /mcp`) ja vuokralaiskohtaisen MCP:n (`POST /mcp?tenant=<id>` / `POST /{tenant_id}/mcp`) sekä RFC 9728 Protected Resource Metadata -päätepisteet.

---

## 📚 Dokumentaatio ja tekniset määritykset

- Ajantasainen OpenAPI-kuvaus on saatavilla käynnissä olevan palvelun osoitteissa `/docs` (Swagger UI) ja `/openapi.json`.
- 📋 [**PLAN.md**](./PLAN.md) — Varhainen arkkitehtuuri- ja toteutussuunnitelma (`katrina-tunneli` / alkup. Redis-suunnitelma, historiallinen).
- 📐 [**docs/event-linker-api-contract.yaml**](./docs/event-linker-api-contract.yaml) — Alkuperäinen OpenAPI 3.1.0 -sopimusluonnos (`v1.0.0`, historiallinen).
- 📖 [**references/katrina-api-specification.md**](./references/katrina-api-specification.md) — Katrinan www-moduulin spesifikaation (2016) tekninen referenssidokumentaatio.

---

## 🚀 Päätepisteet pähkinänkuoressa

### Tapahtumat, lähteet ja taksonomiat
| Metodi | Päätepiste | Kuvaus |
| :--- | :--- | :--- |
| `GET` | `/api/v1/tenants` | Käytössä olevat julkiset vuokralaiset (ilman salaisuuksia) |
| `GET` | `/api/v1/tenants/mine` | Vuokralaiset, joihin kutsujan token oikeuttaa (`parish/<seurakunta>/...` tai palvelutoken) |
| `GET` | `/api/v1/sources` | Vuokralaisen tapahtumakokoelmat, oletusmerkintä, `live`-tila ja ajanjakso |
| `GET` | `/api/v1/events` | Suodatettu ja sivutettu tapahtumalista (`?source=`, aikaväli, paikka, kategoria, `q`) |
| `GET` | `/api/v1/events/{id}` | Yksittäisen tapahtuman tiedot ja valmiit tekstikatkelmat Canva-dioille |
| `POST` | `/api/v1/events` | Luo tapahtuman kirjoitusta tukevalla vuokralaisadapterilla (esim. Menoinfo/Townbase) |
| `POST` | `/api/v1/sync` | Manuaalinen tai ajastettu synkronointipyyntö lähteistä PostgreSQL-kantaan (`?all=true` tai `?source=`) |
| `GET` | `/api/v1/sync/status` | Viimeisimmän synkronoinnin tila ja tapahtumien kokonaismäärä valitulle kokoelmalle |
| `GET` | `/api/v1/categories` | Kategoriat, toiminta-alueet ja pääryhmät |
| `GET` | `/api/v1/venues` | Seurakunnan tilat, osoitteet ja julkiset nimet |

### Canva Data Connector, kartat ja Linked Events -kirjoitus
| Metodi | Päätepiste | Kuvaus |
| :--- | :--- | :--- |
| `GET` | `/api/v1/canva/table/upcoming` | Canva DataTable -muotoinen taulukko tulevista tapahtumista (Bulk Create / Autofill) |
| `GET` | `/api/v1/canva/table/single/{id}` | 1-rivinen Canva DataTable yksittäisen tapahtuman esittelydialle |
| `GET` | `/api/v1/canva/table/maps` | Canva DataTable karttanäkymistä ja SVG-osoitteista |
| `GET` | `/api/v1/maps/tenants` | Kutsujalle sallitut karttatuelliset vuokralaiset: `{tenants: [{id, name, parish}]}` |
| `GET` | `/api/v1/maps` | Vuokralaisen karttanäkymät (`sieve-map`, valinnainen `?date=YYYY-MM-DD`) |
| `GET` | `/api/v1/maps/{slug}/{date}/{zoom}.svg` | Karttanäkymä SVG:nä päivän tapahtumilla (Canva-yhteensopiva, välimuistitettu) |
| `POST` | `/api/v1/linked-events/events?tenant=<id>` | Luo tapahtuman vuokralaisen Linked Events -instanssiin (`events:write` tai `parish/<seurakunta>/sieve-write`) |
| `PUT` | `/api/v1/linked-events/events/{event_id}?tenant=<id>` | Päivittää tapahtuman Linked Events -instanssissa (sama kirjoitusoikeus) |

### Seurakuntajulkaisu (`/parish`) ja media
| Metodi | Päätepiste | Kuvaus |
| :--- | :--- | :--- |
| `GET` | `/api/v1/parish/{tenant_id}/auth/status` | Seurakuntanäkymän kirjautumistila ja OIDC-konfiguraatio |
| `GET` | `/api/v1/parish/{tenant_id}/context` | Vuokralaisen konteksti, lähdeasetukset, kohteet ja synkronointitila (`sieve-read`) |
| `PUT` | `/api/v1/parish/{tenant_id}/sources` | Katrina- ja Kirkon tapahtumat -lähteiden erillinen kytkentä (`sieve-config`) |
| `PUT` | `/api/v1/parish/{tenant_id}/settings` | Seurakunnan omat asetukset (`auth_mode`, `mcp_enabled`, `maps` ym., `sieve-config`) |
| `PUT` | `/api/v1/parish/{tenant_id}/source-credentials` | Kirjoitussuojattu lähdetunnusten päivitys (`sieve-config`) |
| `POST` | `/api/v1/parish/{tenant_id}/sync` | Vuokralaisen lähteiden synkronointi (`sieve-write`) |
| `GET` | `/api/v1/parish/{tenant_id}/events` | Suodatettu tapahtumalista ja julkaisukohteiden tilat (`sieve-read`) |
| `GET` | `/api/v1/parish/{tenant_id}/events/{event_id}` | Tapahtuman tiedot, kohdekohtaiset ylikirjoitukset ja julkaisuloki (`sieve-read`) |
| `GET` / `POST` | `/api/v1/parish/{tenant_id}/targets` | Julkaisukohteiden listaus (`sieve-read`) ja luonti (`sieve-config`) |
| `PUT` / `DELETE` | `/api/v1/parish/{tenant_id}/targets/{target_id}` | Julkaisukohteen päivitys tai poisto (`sieve-config`) |
| `POST` | `/api/v1/parish/{tenant_id}/targets/{target_id}/test` | Julkaisukohteen yhteystesti (`sieve-config`) |
| `PUT` / `DELETE` | `/api/v1/parish/{tenant_id}/events/{event_id}/overrides/{target_id}` | Tapahtuma- ja kohdekohtaisten ylikirjoitusten tallennus/poisto (`sieve-write`) |
| `POST` | `/api/v1/parish/{tenant_id}/events/{event_id}/preview/{target_id}` | Esikatsele kohteeseen lähetettävä JSON-hyötykuorma (`sieve-read`) |
| `POST` | `/api/v1/parish/{tenant_id}/events/{event_id}/publish` | Julkaisee tai tallentaa luonnokseksi valittuihin kohteisiin (`sieve-write`, tukee `dry_run`) |
| `GET` | `/api/v1/parish/{tenant_id}/publish-logs` | Julkaisulokien listaus (`sieve-read`) |
| `POST` | `/api/v1/parish/{tenant_id}/media` | Lataa kuvan julkaisuliitteeksi (max 10 Mt: JPEG, PNG, WebP, GIF, `sieve-write`) |
| `GET` | `/api/v1/media/{asset_id}` | Palauttaa ladatun mediatiedoston sisällön |

### Käyttöliittymät, hallinta, MCP, Discovery ja järjestelmä
| Metodi | Päätepiste | Kuvaus |
| :--- | :--- | :--- |
| `GET` | `/` | Aloitussivu (Tunnus OIDC PKCE -kirjautuminen ja linkit näkymiin) |
| `GET` | `/admin` | Moniasiakashallinnan Admin UI |
| `GET` | `/parish`, `/parish/{tenant_id}` | Seurakuntakohtainen julkaisukäyttöliittymä |
| `GET` | `/api/v1/admin/auth/status` | Hallintarajapinnan todennustila |
| `GET` / `POST` | `/api/v1/admin/tenants` | Vuokralaisten listaus ja luonti (admin) |
| `GET` / `PUT` / `DELETE` | `/api/v1/admin/tenants/{tenant_id}` | Yksittäisen vuokralaisen haku, päivitys tai poisto (admin) |
| `POST` | `/api/v1/admin/tenants/{tenant_id}/sync` | Vuokralaisen lähteiden välitön synkronointi (admin) |
| `POST` | `/api/v1/admin/tenants/{tenant_id}/test` | Yhteystesti vuokralaisen käytössä oleviin lähteisiin (admin) |
| `POST` | `/mcp`, `/{tenant_id}/mcp` | Streamable HTTP MCP (JSON-RPC 2.0): alustatason (`/mcp`) tai vuokralaiskohtainen MCP |
| `GET` | `/.well-known/oauth-protected-resource` (+ `/mcp`, `/{tenant_id}/mcp`) | RFC 9728 OAuth Protected Resource Metadata MCP-asiakkaille |
| `GET` | `/.well-known/tunnus-discovery` | Tunnus Service Discovery -rekisteröintimanifesti |
| `GET` | `/health` | Palvelun, PostgreSQL-tietokannan ja lähteiden terveystarkistus |

MCP-työkalut eivät palauta ihmisten nimiä, sähköposteja, puhelinnumeroita tai tilitunnuksia: AI näkee viitteet (`self`, `member:XXXXXXXX`) ja peitetyn yhteystiedon. Työkalulista ja rajoitukset: [docs/mcp-personal-data.md](./docs/mcp-personal-data.md) (englanniksi).

**Julkaisupalvelujen tunnukset:** Menoinfo/Townbase ja Linked Events käyttävät aina kirjautuneen Tunnus-käyttäjän omia, käyttäjä- ja kohdekohtaisesti tallennettuja tunnuksia. Jaettuja tenant- tai target-tunnuksia ei hyväksytä, eikä palvelutokeni voi lähettää näihin palveluihin. PostgreSQL-käytössä henkilökohtaisten salasanojen ja API-avainten salaus edellyttää ympäristömuuttujaa `PUBLISHING_CREDENTIALS_KEY` (aiemmin `MENOINFO_CREDENTIALS_KEY`; vähintään 32 tavun satunnainen, sovelluksen ulkopuolella hallittu salaisuus). Muuttujan on oltava sama kaikilla instansseilla. Tuotantolähetys estyy, ellei auditointirivi voida tallentaa PostgreSQL:ään ennen ulkoista pyyntöä.

---

## 🔧 Keskeiset toimintamallit

**Kartat:** Kartat ovat vuokralaiskohtainen asetus (`maps`), riippumaton tapahtumalähteestä (`source_type`). Asetus: `enabled`, `base_url` (sieve-map-rajapinnan osoite, esim. `https://kirkontapahtumat.fi/api/v2/sieve-map`), `bearer_token` (salaisuus; admin-API ei palauta sitä, vain `has_bearer_token` ja maskattu arvo; tyhjä arvo päivityksessä säilyttää vanhan) ja `tenant` (ylävirran vuokralaisen tunnus; tyhjä = tokenin organisaatio). Admin-käyttöliittymässä: Map Views -osio. Taaksepäin yhteensopivuus: Kirkon tapahtumat -vuokralaisella, jolla ei ole `maps`-asetusta, käytetään edelleen `source_config`:n `map_base_url`, `map_tenant` ja `bearer_token`-arvoja (oletus `base_url`:sta: `…/api/v2/sieve` → `…/api/v2/sieve-map`). Huom.: tällaisen vuokralaisen admin-lomakkeessa kartta-asetukset näkyvät tyhjinä, vaikka vanhat arvot toimivat. Kartat pois päältä vuokralaiselta, jolla on vanhat asetukset, ei onnistu pelkällä `enabled: false` -valinnalla (ks. `MapsClient`). SVG-välimuisti: TTL 1 vrk viimeisestä käytöstä (`MAP_SVG_IDLE_TTL_SECONDS`, oletus `86400`); tämän päivän ja tulevien päivien kartat vanhenevat lisäksi 15 min haun jälkeen (`MAP_SVG_FRESH_SECONDS`, oletus `900`); enintään 64 Mt (`MAP_SVG_CACHE_MAX_BYTES`), vastauksessa `X-Sieve-Cache: hit|miss`. MCP-työkalut: `list_map_views`, `get_map_svg`. Discovery: capability `maps` ja `metadata.maps` (reitit + näkymät per vuokralainen). `GET /api/v1/maps?date=YYYY-MM-DD` lisää näkymiin `event_count`, kun ylävirta sen palauttaa.

**Tunnus-käyttäjätokenit ja roolit (`src/auth.py`):**
- `auth_mode: tunnus` hyväksyy palvelutokenit (`events:read` -scope, kaikki vuokralaiset). Käyttäjätokenilla, jossa on `groups`-claim, pääsy vaatii ryhmän `parish/<seurakunta>` tai `parish/<seurakunta>/...`; seurakunta on `source_config.parish` (oletus vuokralaisen id). Ei sopivaa ryhmää: `404`; ei ryhmiä eikä palvelu-scopea: `401`.
- Seurakuntajulkaisun (`/parish` ja MCP-työkalut) hierarkkiset roolit Tunnus-ryhmistä: `parish/<tenant_id>/sieve-read` < `sieve-write` < `sieve-config` < `sieve-admin`. Globaalit admin-ryhmät (`ADMIN_OIDC_ADMIN_GROUPS`, oletus `katrina-superuser`) ja `parish/*/sieve-admin` antavat admin-oikeudet kaikille vuokralaisille; `tenant.staff_groups` antaa `config`-tason oikeuden kyseiseen vuokralaiseen.
- Admin API (`/api/v1/admin/*`) ja alustan MCP (`/mcp` ilman tenantia) hyväksyvät joko `ADMIN_TOKEN` / `ADMIN_BEARER_TOKEN` (`X-Admin-Token` tai `Authorization: Bearer ...`) tai OIDC JWT:n, jossa on admin-ryhmä. Jos kumpaakaan ei ole konfiguroitu, paikallinen kehitystila sallii pääsyn ilman kirjautumista.

**Tapahtumakokoelmat (lähteet):** Seurakunta (vuokralainen) voi saada tapahtumia useasta lähteestä (`katrina`, `kirkon-tapahtumat`, `linked-events`, `menoinfo`/`townbase`). Jokainen lähde on oma kokoelmansa. Kokoelmia ei yhdistetä julkisessa REST API:ssa, ja tapahtumien tunnukset ovat lähteen omia tunnuksia.
- Lähteet asetetaan vuokralaisen kenttään `sources` (`id`, `type`, `enabled`, lähdekohtaiset tunnukset ja valinnainen `horizon_days`). Ilman listaa vanhat yksittäiset kentät muodostavat yhden lähteen (id `katrina`, `kt` tai `le`), ja vanhat vuokralaiset toimivat ennallaan.
- `source`-parametri valitsee kokoelman (`?source=kt`, `?source=katrina`) tapahtumapäätepisteissä (`/api/v1/events`, `/api/v1/events/{id}`, `/api/v1/categories`, `/api/v1/venues`, Canva-taulukot, `/api/v1/sync`, `/api/v1/sync/status`) ja MCP-työkaluissa (`list_events` tukee myös `all_sources: true` / `source: "all"`). Ilman parametria käytetään oletuskokoelmaa, eli vuokralaisen ensimmäistä käytössä olevaa lähdettä. Tuntematon tai pois käytöstä oleva lähde antaa `404`.
- `GET /api/v1/sources?tenant=<id>` listaa kokoelmat: tyypin, nimen, oletusmerkinnän, `live`-tilan (käytössä, konfiguroitu eikä viimeisin synkronointi epäonnistunut), tyypillisen ennakointiajan (`horizon.typical_days`: Kirkon tapahtumat `7` päivää, Katrina ja Linked Events `null` = vaihtelee) sekä välimuistin tapahtumamäärän ja ajanjakson.
- Katrina ilman web-moduulia (paikkamerkki) ei ole live.
- `POST /api/v1/sync` synkronoi jokaisen kokoelman erikseen. Yhden lähteen virhe ei estä muita, ja vastauksen `sources`-listassa on kunkin oma tulos.
- Seurakunnan julkaisu-API ja -käyttöliittymä (`/api/v1/parish/{tenant}/...`, `/parish/{tenant}`) näyttävät kerralla yhden kokoelman: `?source=<id>` valitsee sen, ilman parametria käytetään oletuskokoelmaa. Kokoelmia ei yhdistetä, joten sama tapahtuma-id eri lähteissä ei häviä, ja ylikirjoitukset, julkaisutilat ja lokit ovat kokoelmakohtaisia (oletuskokoelman avaimet ovat ennallaan, muiden muotoa `<lähde>|<id>`). Käyttöliittymässä kokoelmien välilehdet näkyvät vain, kun vuokralaisella on useampi käytössä oleva lähde.
- **Sieve-omat tapahtumat** (`type: sieve`, nimi "Sieve (own events)"): seurakunta voi luoda tapahtumia suoraan Sieveen, eikä vain julkaista Katrinasta tai Kirkon tapahtumista. Lisää vuokralaiselle `sources`-listaan käytössä oleva lähde `type: sieve`. Tapahtumat tallennetaan tauluun `sieve_native_events` (pehmeä poisto), ja kokoelma on erillinen muista. Kirjoitukset tehdään samoilla REST-reiteillä kuin yllä (`POST`/`PUT`/`DELETE`) ja MCP-työkaluilla `create_sieve_event`, `update_sieve_event` ja `delete_sieve_event`, joilla on samat kirjoitusoikeudet kuin muilla kirjoitustyökaluilla. Katrina- ja Kirkon tapahtumat -kokoelmiin ei voi kirjoittaa (400). Parish-käyttöliittymässä "New event" -painike näkyy vain, kun aktiivinen kokoelma on Sieve-tyyppinen. Ajat ilman aikavyöhykettä tulkitaan Helsingin ajaksi, ja kenttien pituusrajat ovat samat REST- ja MCP-rajapinnassa. Katso `docs/event-linker-api-contract.yaml`.
- Admin-UI:n "Event sources" -osiossa lähteitä lisätään ja poistetaan. Salaisuudet näytetään maskattuina, ja tyhjä salaisuuskenttä päivityksessä säilyttää saman id:n tallennetun arvon.

**Mediatallennus (`src/media.py`):** Julkaisuliitteeksi ladatut kuvat (`POST /api/v1/parish/{tenant_id}/media`, max 10 Mt, sallitut MIME-tyypit `image/jpeg`, `image/png`, `image/webp`, `image/gif`) tallennetaan ensisijaisesti S3:een (`S3_ENDPOINT`, `S3_BUCKET`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`), toissijaisesti paikalliseen hakemistoon (`MEDIA_DIR`) ja muussa tapauksessa muistiin.

---

## ⚙️ Ympäristömuuttujat

| Muuttuja | Oletus | Kuvaus |
| :--- | :--- | :--- |
| `DATABASE_URL` | *(tyhjä)* | PostgreSQL-yhteysosoite (ohittaa `DB_*`-muuttujat) |
| `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME` | `pg.shared.local`, `5432`, `katrina_tunneli_user`, `""`, `katrina_tunneli_prod` | PostgreSQL-yhteystiedot, kun `DATABASE_URL` ei ole asetettu |
| `DEFAULT_TENANT_ID`, `DEFAULT_TENANT_NAME` | `riihimaki`, `Riihimäen seurakunta` | Oletusvuokralaisen tunnus ja nimi ensikäynnistyksessä |
| `KATRINA_BASE_URL`, `KATRINA_API_TOKEN`, `KATRINA_PAARYHMA`, `KATRINA_MOCK_MODE`, `MOCK_EVENTS` | `https://www.katrina.fi/data/srk/riihimaki/lehteen`, `""`, `""`, `auto`, `""` | Oletusvuokralaisen Katrina-asetukset ja mock-tila (`auto`/`always`/`never`) |
| `PUBLIC_URL` / `BASE_URL` | `https://events.riihimaenseurakunta.fi` | Palvelun julkinen perusosoite Discovery-, MCP- ja media-URL-osoitteille |
| `TUNNUS_ISSUER` / `TUNNUS_ISSUER_URL`, `TUNNUS_AUDIENCE` | `https://tunnus.riihimaenseurakunta.fi`, `simple-event-funnel` | Tunnus OIDC -myöntäjä ja odotettu JWT-audience |
| `TUNNUS_CLIENT_ID`, `TUNNUS_CLIENT_SECRET` | `""` | Aktiivisen Tunnus Service Discovery -rekisteröinnin asiakastunnukset |
| `DISCOVERY_ENABLED`, `DISCOVERY_UI_URL`, `DISCOVERY_MCP_URL`, `DISCOVERY_OPENAPI_URL` | `true`, `${PUBLIC_URL}`, `${PUBLIC_URL}/mcp`, `${PUBLIC_URL}/openapi.json` | Tunnus Service Discovery -rekisteröinnin kytkin ja julkiset URL-ylikirjoitukset |
| `ADMIN_OIDC_CLIENT_ID`, `ADMIN_OIDC_ISSUER`, `ADMIN_OIDC_SCOPES`, `ADMIN_OIDC_ADMIN_GROUPS`, `ADMIN_OIDC_ROLE_MAP` | `""`, `TUNNUS_ISSUER`, `openid profile email groups`, `katrina-superuser`, `""` | Admin UI:n ja API:n OIDC-kirjautuminen sekä ryhmäkartoitus |
| `PARISH_OIDC_CLIENT_ID`, `PARISH_OIDC_ISSUER`, `PARISH_OIDC_SCOPES` | `ADMIN_OIDC_*`-arvot | Parish UI:n OIDC-asiakasasetukset |
| `ADMIN_TOKEN` / `ADMIN_BEARER_TOKEN` | `""` | Staattinen hallintarajapinnan ja superuser-MCP:n token |
| `PLATFORM_MCP_ENABLED` | `true` | Ottaa alustan `/mcp`-päätepisteen käyttöön |
| `CACHE_TTL_SECONDS` | `120` | L1-muistivälimuistin voimassaoloaika sekunteina |
| `MAP_SVG_IDLE_TTL_SECONDS`, `MAP_SVG_FRESH_SECONDS`, `MAP_SVG_CACHE_MAX_BYTES` | `86400`, `900`, `67108864` | Karttojen SVG-välimuistin asetukset |
| `MEDIA_DIR`, `S3_ENDPOINT`, `S3_BUCKET`, `S3_ACCESS_KEY`, `S3_SECRET_KEY` | `""` | Mediatiedostojen tallennustapa (S3 tai paikallinen hakemisto) |

---

## 🐳 Docker ja CI/CD

- **Kontti (`Dockerfile`):** Monivaiheinen `python:3.12-slim`-pohjainen tuotantokuva ei-root-käyttäjällä (`appuser`), kuuntelee porttia `8000` (`python3 -m uvicorn src.main:app --host 0.0.0.0 --port 8000`). Sisäänrakennettu `HEALTHCHECK` tarkistaa osoitteen `http://127.0.0.1:${PORT:-8000}${HEALTHCHECK_PATH:-/health}`.
- **CI-työnkulku (`.github/workflows/ci.yml`):**
  - Ajaa `pytest -v` Python `3.12`:lla jokaisessa `push`- ja `pull_request`-tapahtumassa `main`-haaraan.
  - Kun `main`-haaran testit läpäisevät, kääntää ja julkaisee Docker-kuvan GitHub Container Registryyn: `ghcr.io/jsilvanus/simple-event-funnel:latest` ja `ghcr.io/jsilvanus/simple-event-funnel:<sha>`.
- **Tuotanto- ja staging-käyttöönotto:** Hallitaan erillisestä käyttöönottorepositoriosta (`riksunsrk/sieve`).

---

## 🛠️ Paikallinen kehitys ja testaus

### Vaatimukset:
- Python 3.12 (yhteensopiva 3.11+ kanssa; Docker ja CI käyttävät 3.12)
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
- Aloitussivu (Tunnus SSO): `http://localhost:8000/`
- Seurakuntajulkaisu: `http://localhost:8000/parish`
- Hallintanäkymä: `http://localhost:8000/admin`
- Interaktiivinen Swagger UI: `http://localhost:8000/docs`
- Terveystarkistus: `http://localhost:8000/health`
- Tunnus Discovery -manifesti: `http://localhost:8000/.well-known/tunnus-discovery`
