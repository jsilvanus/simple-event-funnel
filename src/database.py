import os
import json
import logging
from datetime import datetime, timezone
from typing import List, Optional, Dict, Any, Tuple
from zoneinfo import ZoneInfo

from .models import (
    MapsConfig,
    SourceConfig,
    EventDetail,
    KatrinaRawEvent,
    SlideSnippets,
    RoomReservation,
    TenantConfig,
)
from .katrina_client import (
    KATRINA_BASE_URL,
    KATRINA_API_TOKEN,
    MOCK_MODE,
    parse_katrina_base_url,
)

logger = logging.getLogger("simple-event-funnel.database")
HELSINKI_TZ = ZoneInfo("Europe/Helsinki")

# Try to import asyncpg
try:
    import asyncpg
    HAS_ASYNCPG = True
except ImportError:
    HAS_ASYNCPG = False
    logger.warning("asyncpg is not installed. Database caching will operate in memory-only mode.")


def _collection_of(storage_key: str, tenant_id: str) -> bool:
    """True for the tenant's own key ('<tenant>') and its per-source keys ('<tenant>/<source>')."""
    return storage_key == tenant_id or storage_key.startswith(tenant_id + "/")


class DatabaseManager:
    def __init__(self):
        self.pool: Optional[Any] = None
        self.is_connected: bool = False
        self.last_error: Optional[str] = None
        self._memory_fallback: Dict[str, Dict[str, EventDetail]] = {}
        self._memory_sync_times: Dict[str, datetime] = {}
        self._memory_tenants: Dict[str, TenantConfig] = {}
        # tenant_id -> (status, error) of the last save, for the in-memory backend
        self._memory_sync_state: Dict[str, Tuple[str, Optional[str]]] = {}

    def _resolve_dsn(self) -> Optional[str]:
        database_url = os.getenv("DATABASE_URL", "").strip()
        if database_url:
            # Handle postgres:// vs postgresql://
            if database_url.startswith("postgres://"):
                database_url = "postgresql://" + database_url[len("postgres://"):]
            return database_url

        host = os.getenv("DB_HOST", "pg.shared.local").strip()
        port = os.getenv("DB_PORT", "5432").strip()
        user = os.getenv("DB_USER", "katrina_tunneli_user").strip()
        password = os.getenv("DB_PASSWORD", "").strip()
        dbname = os.getenv("DB_NAME", "katrina_tunneli_prod").strip()

        if not password and host in ("pg.shared.local", "localhost", "127.0.0.1"):
            # Check if local credentials exist
            pass

        if password:
            return f"postgresql://{user}:{password}@{host}:{port}/{dbname}"
        return None

    async def connect(self):
        """Initializes database pool and creates necessary tables."""
        if not HAS_ASYNCPG:
            self.is_connected = False
            return

        dsn = self._resolve_dsn()
        if not dsn:
            logger.info("No DATABASE_URL or DB_PASSWORD configured. Using in-memory store.")
            self.is_connected = False
            return

        try:
            self.pool = await asyncpg.create_pool(
                dsn,
                min_size=1,
                max_size=10,
                command_timeout=10,
                timeout=5,
            )
            self.is_connected = True
            self.last_error = None
            logger.info("Connected to PostgreSQL database successfully.")
            await self._create_tables()
        except Exception as exc:
            self.is_connected = False
            self.last_error = str(exc)
            logger.warning(
                "Could not connect to PostgreSQL (%s). Falling back to in-memory store: %s",
                dsn.split("@")[-1] if "@" in dsn else dsn,
                exc,
            )

    async def disconnect(self):
        if self.pool:
            await self.pool.close()
            self.is_connected = False

    async def _create_tables(self):
        if not self.pool:
            return
        query = """
        CREATE TABLE IF NOT EXISTS katrina_tenants (
            id VARCHAR(64) PRIMARY KEY,
            name TEXT NOT NULL,
            source_type VARCHAR(64) NOT NULL DEFAULT 'katrina',
            source_config JSONB NOT NULL DEFAULT '{}',
            maps_config JSONB NOT NULL DEFAULT '{}',
            sources JSONB NOT NULL DEFAULT '[]',
            base_url TEXT NOT NULL,
            srktunnus VARCHAR(64),
            srknimi VARCHAR(64),
            tunnus TEXT NOT NULL DEFAULT '',
            paaryhma VARCHAR(64),
            events_endpoint VARCHAR(128) NOT NULL DEFAULT 'lehteen.php',
            groups_endpoint VARCHAR(128) NOT NULL DEFAULT 'paaryhmat.php',
            mock_mode VARCHAR(16) NOT NULL DEFAULT 'auto',
            auth_mode VARCHAR(16) NOT NULL DEFAULT 'none',
            api_bearer_key TEXT NOT NULL DEFAULT '',
            tunnus_issuer TEXT,
            tunnus_audience VARCHAR(128),
            mcp_enabled BOOLEAN NOT NULL DEFAULT TRUE,
            enabled BOOLEAN NOT NULL DEFAULT TRUE,
            is_default BOOLEAN NOT NULL DEFAULT FALSE,
            public_url TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS katrina_events_cache (
            tenant_id VARCHAR(64) NOT NULL DEFAULT 'riihimaki',
            id VARCHAR(64) NOT NULL,
            series_id VARCHAR(64),
            title TEXT NOT NULL,
            start_time TIMESTAMPTZ NOT NULL,
            end_time TIMESTAMPTZ,
            date_display TEXT NOT NULL,
            time_display TEXT NOT NULL,
            venue TEXT NOT NULL,
            venue_address TEXT,
            category TEXT NOT NULL,
            categories JSONB NOT NULL DEFAULT '[]',
            link_url TEXT,
            description_raw_html TEXT,
            description_clean TEXT,
            slide_snippets JSONB NOT NULL,
            rooms JSONB NOT NULL DEFAULT '[]',
            raw_json JSONB,
            synced_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            modified_at TEXT,
            PRIMARY KEY (tenant_id, id)
        );

        CREATE INDEX IF NOT EXISTS idx_katrina_events_start ON katrina_events_cache (start_time);
        CREATE INDEX IF NOT EXISTS idx_katrina_events_cat ON katrina_events_cache (category);
        CREATE INDEX IF NOT EXISTS idx_katrina_events_venue ON katrina_events_cache (venue);

        CREATE TABLE IF NOT EXISTS katrina_sync_state (
            key VARCHAR(64) PRIMARY KEY,
            last_sync TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            status VARCHAR(32) NOT NULL,
            item_count INT NOT NULL DEFAULT 0,
            error_message TEXT
        );
        """
        migration_query = """
        ALTER TABLE katrina_tenants
            ADD COLUMN IF NOT EXISTS source_type VARCHAR(64) NOT NULL DEFAULT 'katrina';
        ALTER TABLE katrina_tenants
            ADD COLUMN IF NOT EXISTS source_config JSONB NOT NULL DEFAULT '{}';
        ALTER TABLE katrina_tenants
            ADD COLUMN IF NOT EXISTS maps_config JSONB NOT NULL DEFAULT '{}';
        ALTER TABLE katrina_tenants
            ADD COLUMN IF NOT EXISTS sources JSONB NOT NULL DEFAULT '[]';
        ALTER TABLE katrina_tenants
            ADD COLUMN IF NOT EXISTS auth_mode VARCHAR(16) NOT NULL DEFAULT 'none';
        ALTER TABLE katrina_tenants
            ADD COLUMN IF NOT EXISTS api_bearer_key TEXT NOT NULL DEFAULT '';
        ALTER TABLE katrina_tenants
            ADD COLUMN IF NOT EXISTS tunnus_issuer TEXT;
        ALTER TABLE katrina_tenants
            ADD COLUMN IF NOT EXISTS tunnus_audience VARCHAR(128);
        ALTER TABLE katrina_tenants
            ADD COLUMN IF NOT EXISTS mcp_enabled BOOLEAN NOT NULL DEFAULT TRUE;
        ALTER TABLE katrina_events_cache
            ADD COLUMN IF NOT EXISTS tenant_id VARCHAR(64) NOT NULL DEFAULT 'riihimaki';
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1
                FROM information_schema.table_constraints tc
                JOIN information_schema.key_column_usage kcu
                  ON tc.constraint_name = kcu.constraint_name
                 AND tc.table_schema = kcu.table_schema
                WHERE tc.table_name = 'katrina_events_cache'
                  AND tc.constraint_type = 'PRIMARY KEY'
                GROUP BY tc.constraint_name
                HAVING COUNT(*) = 1 AND MAX(kcu.column_name) = 'id'
            ) THEN
                ALTER TABLE katrina_events_cache DROP CONSTRAINT katrina_events_cache_pkey;
                ALTER TABLE katrina_events_cache ADD PRIMARY KEY (tenant_id, id);
            END IF;
        END $$;
        CREATE INDEX IF NOT EXISTS idx_katrina_events_tenant_start ON katrina_events_cache (tenant_id, start_time);
        -- Per-collection keys are '<tenant>/<source>' (tenant slug <= 63, source slug <= 31 chars): widen both key columns.
        DO $$
        BEGIN
            IF (SELECT character_maximum_length FROM information_schema.columns
                WHERE table_name = 'katrina_events_cache' AND column_name = 'tenant_id') < 160 THEN
                ALTER TABLE katrina_events_cache ALTER COLUMN tenant_id TYPE VARCHAR(160);
            END IF;
            IF (SELECT character_maximum_length FROM information_schema.columns
                WHERE table_name = 'katrina_sync_state' AND column_name = 'key') < 160 THEN
                ALTER TABLE katrina_sync_state ALTER COLUMN key TYPE VARCHAR(160);
            END IF;
        END $$;
        """
        async with self.pool.acquire() as conn:
            await conn.execute(query)
            await conn.execute(migration_query)

    # --- Tenant Management ---

    @staticmethod
    def _row_to_tenant(row: Any) -> TenantConfig:
        raw_cfg = row["source_config"]
        if isinstance(raw_cfg, str):
            raw_cfg = json.loads(raw_cfg)
        raw_maps = row["maps_config"]
        if isinstance(raw_maps, str):
            raw_maps = json.loads(raw_maps)
        raw_sources = row.get("sources")  # asyncpg.Record and dict both support get()
        if isinstance(raw_sources, str):
            raw_sources = json.loads(raw_sources)
        return TenantConfig(
            id=row["id"],
            name=row["name"],
            source_type=row["source_type"] or "katrina",
            source_config=raw_cfg if isinstance(raw_cfg, dict) else {},
            maps=MapsConfig(**raw_maps) if isinstance(raw_maps, dict) else MapsConfig(),
            sources=[SourceConfig.model_validate(s) for s in raw_sources] if isinstance(raw_sources, list) else [],
            base_url=row["base_url"],
            srktunnus=row["srktunnus"],
            srknimi=row["srknimi"],
            tunnus=row["tunnus"] or "",
            paaryhma=row["paaryhma"],
            events_endpoint=row["events_endpoint"] or "lehteen.php",
            groups_endpoint=row["groups_endpoint"] or "paaryhmat.php",
            mock_mode=row["mock_mode"] or "auto",
            auth_mode=row["auth_mode"] or "none",
            api_bearer_key=row["api_bearer_key"] or "",
            tunnus_issuer=row["tunnus_issuer"],
            tunnus_audience=row["tunnus_audience"],
            mcp_enabled=True if row["mcp_enabled"] is None else bool(row["mcp_enabled"]),
            enabled=bool(row["enabled"]),
            is_default=bool(row["is_default"]),
            public_url=row["public_url"],
            created_at=row["created_at"].isoformat() if row["created_at"] else None,
            updated_at=row["updated_at"].isoformat() if row["updated_at"] else None,
        )

    async def ensure_default_tenant(self) -> TenantConfig:
        """Seeds the default tenant from environment variables if no tenants exist."""
        existing = await self.list_tenants()
        if existing:
            return await self.get_default_tenant() or existing[0]

        default_id = os.getenv("DEFAULT_TENANT_ID", "riihimaki").strip() or "riihimaki"
        default_name = os.getenv("DEFAULT_TENANT_NAME", "Riihimäen seurakunta").strip() or "Riihimäen seurakunta"
        base_url = KATRINA_BASE_URL.rstrip("/")
        srktunnus, srknimi = parse_katrina_base_url(base_url)
        public_url = os.getenv("PUBLIC_URL", os.getenv("BASE_URL", "https://events.riihimaenseurakunta.fi")).strip()
        now_iso = datetime.now(timezone.utc).isoformat()

        default_tenant = TenantConfig(
            id=default_id,
            name=default_name,
            base_url=base_url,
            srktunnus=srktunnus,
            srknimi=srknimi,
            tunnus=KATRINA_API_TOKEN,
            paaryhma=os.getenv("KATRINA_PAARYHMA", "").strip() or None,
            events_endpoint="lehteen.php",
            groups_endpoint="paaryhmat.php",
            mock_mode=MOCK_MODE if MOCK_MODE in ("auto", "always", "never") else "auto",
            enabled=True,
            is_default=True,
            public_url=public_url,
            created_at=now_iso,
            updated_at=now_iso,
        )
        return await self.upsert_tenant(default_tenant)

    async def list_tenants(self) -> List[TenantConfig]:
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    rows = await conn.fetch(
                        """
                        SELECT id, name, source_type, source_config, maps_config, base_url, srktunnus, srknimi, tunnus, paaryhma,
                               events_endpoint, groups_endpoint, mock_mode,
                               auth_mode, api_bearer_key, tunnus_issuer, tunnus_audience,
                               mcp_enabled, enabled, is_default, public_url, created_at, updated_at, sources
                        FROM katrina_tenants
                        ORDER BY is_default DESC, name ASC;
                        """
                    )
                    return [self._row_to_tenant(r) for r in rows]
            except Exception as exc:
                self.last_error = str(exc)
                logger.error("Error listing tenants from PostgreSQL: %s", exc)

        tenants = list(self._memory_tenants.values())
        tenants.sort(key=lambda t: (not t.is_default, t.name.lower()))
        return tenants

    async def get_tenant(self, tenant_id: str) -> Optional[TenantConfig]:
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    row = await conn.fetchrow(
                        """
                        SELECT id, name, source_type, source_config, maps_config, base_url, srktunnus, srknimi, tunnus, paaryhma,
                               events_endpoint, groups_endpoint, mock_mode,
                               auth_mode, api_bearer_key, tunnus_issuer, tunnus_audience,
                               mcp_enabled, enabled, is_default, public_url, created_at, updated_at, sources
                        FROM katrina_tenants
                        WHERE id = $1;
                        """,
                        tenant_id,
                    )
                    return self._row_to_tenant(row) if row else None
            except Exception as exc:
                self.last_error = str(exc)
                logger.error("Error fetching tenant '%s' from PostgreSQL: %s", tenant_id, exc)

        return self._memory_tenants.get(tenant_id)

    async def get_default_tenant(self) -> Optional[TenantConfig]:
        tenants = await self.list_tenants()
        for t in tenants:
            if t.is_default and t.enabled:
                return t
        for t in tenants:
            if t.enabled:
                return t
        return tenants[0] if tenants else None

    async def upsert_tenant(self, tenant: TenantConfig) -> TenantConfig:
        now = datetime.now(timezone.utc)
        now_iso = now.isoformat()
        srktunnus = tenant.srktunnus
        srknimi = tenant.srknimi
        if not srktunnus or not srknimi:
            parsed_unit, parsed_name = parse_katrina_base_url(tenant.base_url)
            srktunnus = srktunnus or parsed_unit
            srknimi = srknimi or parsed_name

        normalized_tenant = tenant.model_copy(
            update={
                "base_url": tenant.base_url.strip().rstrip("/"),
                "srktunnus": srktunnus,
                "srknimi": srknimi,
                "events_endpoint": (tenant.events_endpoint or "lehteen.php").lstrip("/"),
                "groups_endpoint": (tenant.groups_endpoint or "paaryhmat.php").lstrip("/"),
                "created_at": tenant.created_at or now_iso,
                "updated_at": now_iso,
            }
        )

        # Always keep memory store in sync
        if normalized_tenant.is_default:
            for existing_id, existing_t in self._memory_tenants.items():
                if existing_id != normalized_tenant.id and existing_t.is_default:
                    self._memory_tenants[existing_id] = existing_t.model_copy(update={"is_default": False})
        self._memory_tenants[normalized_tenant.id] = normalized_tenant

        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    async with conn.transaction():
                        if normalized_tenant.is_default:
                            await conn.execute(
                                "UPDATE katrina_tenants SET is_default = FALSE WHERE id <> $1;",
                                normalized_tenant.id,
                            )
                        row = await conn.fetchrow(
                            """
                            INSERT INTO katrina_tenants (
                                id, name, source_type, source_config, maps_config, base_url, srktunnus, srknimi, tunnus, paaryhma,
                                events_endpoint, groups_endpoint, mock_mode,
                                auth_mode, api_bearer_key, tunnus_issuer, tunnus_audience,
                                mcp_enabled, enabled, is_default, public_url, created_at, updated_at, sources
                            ) VALUES (
                                $1, $2, $3, $4::jsonb, $5::jsonb, $6, $7, $8, $9, $10,
                                $11, $12, $13,
                                $14, $15, $16, $17,
                                $18, $19, $20, $21, $22, $23, $24::jsonb
                            )
                            ON CONFLICT (id) DO UPDATE SET
                                name = EXCLUDED.name,
                                source_type = EXCLUDED.source_type,
                                source_config = EXCLUDED.source_config,
                                maps_config = EXCLUDED.maps_config,
                                base_url = EXCLUDED.base_url,
                                srktunnus = EXCLUDED.srktunnus,
                                srknimi = EXCLUDED.srknimi,
                                tunnus = EXCLUDED.tunnus,
                                paaryhma = EXCLUDED.paaryhma,
                                events_endpoint = EXCLUDED.events_endpoint,
                                groups_endpoint = EXCLUDED.groups_endpoint,
                                mock_mode = EXCLUDED.mock_mode,
                                auth_mode = EXCLUDED.auth_mode,
                                api_bearer_key = EXCLUDED.api_bearer_key,
                                tunnus_issuer = EXCLUDED.tunnus_issuer,
                                tunnus_audience = EXCLUDED.tunnus_audience,
                                mcp_enabled = EXCLUDED.mcp_enabled,
                                enabled = EXCLUDED.enabled,
                                is_default = EXCLUDED.is_default,
                                public_url = EXCLUDED.public_url,
                                updated_at = EXCLUDED.updated_at,
                                sources = EXCLUDED.sources
                            RETURNING id, name, source_type, source_config, maps_config, base_url, srktunnus, srknimi, tunnus, paaryhma,
                                      events_endpoint, groups_endpoint, mock_mode,
                                      auth_mode, api_bearer_key, tunnus_issuer, tunnus_audience,
                                      mcp_enabled, enabled, is_default, public_url, created_at, updated_at, sources;
                            """,
                            normalized_tenant.id,
                            normalized_tenant.name,
                            normalized_tenant.source_type,
                            json.dumps(normalized_tenant.source_config or {}),
                            json.dumps(normalized_tenant.maps.model_dump()),
                            normalized_tenant.base_url,
                            normalized_tenant.srktunnus,
                            normalized_tenant.srknimi,
                            normalized_tenant.tunnus,
                            normalized_tenant.paaryhma,
                            normalized_tenant.events_endpoint,
                            normalized_tenant.groups_endpoint,
                            normalized_tenant.mock_mode,
                            normalized_tenant.auth_mode,
                            normalized_tenant.api_bearer_key,
                            normalized_tenant.tunnus_issuer,
                            normalized_tenant.tunnus_audience,
                            normalized_tenant.mcp_enabled,
                            normalized_tenant.enabled,
                            normalized_tenant.is_default,
                            normalized_tenant.public_url,
                            now,
                            now,
                            json.dumps([src.model_dump() for src in normalized_tenant.sources]),
                        )
                        if row:
                            saved = self._row_to_tenant(row)
                            self._memory_tenants[saved.id] = saved
                            return saved
            except Exception as exc:
                self.last_error = str(exc)
                logger.error("Failed to save tenant '%s' to PostgreSQL: %s", normalized_tenant.id, exc)

        return normalized_tenant

    async def delete_tenant(self, tenant_id: str) -> bool:
        existed = tenant_id in self._memory_tenants
        self._memory_tenants.pop(tenant_id, None)
        for store in (self._memory_fallback, self._memory_sync_times, self._memory_sync_state):
            for key in [k for k in store if _collection_of(k, tenant_id)]:
                del store[key]

        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    async with conn.transaction():
                        res = await conn.execute("DELETE FROM katrina_tenants WHERE id = $1;", tenant_id)
                        # Collections are keyed '<tenant>' or '<tenant>/<source>'.
                        await conn.execute(
                            "DELETE FROM katrina_events_cache WHERE tenant_id = $1 OR starts_with(tenant_id, $2);",
                            tenant_id, f"{tenant_id}/",
                        )
                        await conn.execute(
                            "DELETE FROM katrina_sync_state WHERE key = $1 OR starts_with(key, $2);",
                            f"events:{tenant_id}", f"events:{tenant_id}/",
                        )
                        existed = res.endswith("1") or existed
            except Exception as exc:
                self.last_error = str(exc)
                logger.error("Failed to delete tenant '%s' from PostgreSQL: %s", tenant_id, exc)

        # Ensure another enabled tenant becomes default if the deleted one was default
        remaining = await self.list_tenants()
        if remaining and not any(t.is_default for t in remaining):
            first = next((t for t in remaining if t.enabled), remaining[0])
            await self.upsert_tenant(first.model_copy(update={"is_default": True}))

        return existed

    async def save_events(
        self,
        events: List[EventDetail],
        raw_events: Optional[List[KatrinaRawEvent]] = None,
        tenant_id: str = "riihimaki",
    ):
        """Saves or updates the events of one collection (storage key '<tenant>' or '<tenant>/<source>').

        Events are upserted; rows that disappeared upstream stay cached, as before.
        """
        now = datetime.now(timezone.utc)
        self._memory_sync_times[tenant_id] = now
        self._memory_sync_state[tenant_id] = ("success", None)
        tenant_mem = self._memory_fallback.setdefault(tenant_id, {})
        for ev in events:
            tenant_mem[ev.id] = ev

        if not self.is_connected or not self.pool:
            return

        raw_by_id = {}
        if raw_events:
            for r in raw_events:
                if hasattr(r, "model_dump") and hasattr(r, "id"):
                    raw_by_id[str(r.id)] = r.model_dump()
                elif isinstance(r, dict) and r.get("id") is not None:
                    raw_by_id[str(r["id"])] = r

        upsert_query = """
        INSERT INTO katrina_events_cache (
            tenant_id, id, series_id, title, start_time, end_time,
            date_display, time_display, venue, venue_address,
            category, categories, link_url, description_raw_html,
            description_clean, slide_snippets, rooms, raw_json,
            synced_at, modified_at
        ) VALUES (
            $1, $2, $3, $4, $5, $6,
            $7, $8, $9, $10,
            $11, $12::jsonb, $13, $14,
            $15, $16::jsonb, $17::jsonb, $18::jsonb,
            $19, $20
        )
        ON CONFLICT (tenant_id, id) DO UPDATE SET
            series_id = EXCLUDED.series_id,
            title = EXCLUDED.title,
            start_time = EXCLUDED.start_time,
            end_time = EXCLUDED.end_time,
            date_display = EXCLUDED.date_display,
            time_display = EXCLUDED.time_display,
            venue = EXCLUDED.venue,
            venue_address = EXCLUDED.venue_address,
            category = EXCLUDED.category,
            categories = EXCLUDED.categories,
            link_url = EXCLUDED.link_url,
            description_raw_html = EXCLUDED.description_raw_html,
            description_clean = EXCLUDED.description_clean,
            slide_snippets = EXCLUDED.slide_snippets,
            rooms = EXCLUDED.rooms,
            raw_json = EXCLUDED.raw_json,
            synced_at = EXCLUDED.synced_at,
            modified_at = EXCLUDED.modified_at;
        """

        sync_state_key = f"events:{tenant_id}"
        sync_state_query = """
        INSERT INTO katrina_sync_state (key, last_sync, status, item_count, error_message)
        VALUES ($1, $2, 'success', $3, NULL)
        ON CONFLICT (key) DO UPDATE SET
            last_sync = EXCLUDED.last_sync,
            status = 'success',
            item_count = EXCLUDED.item_count,
            error_message = NULL;
        """

        try:
            async with self.pool.acquire() as conn:
                async with conn.transaction():
                    for ev in events:
                        start_dt = datetime.fromisoformat(ev.start_time)
                        end_dt = datetime.fromisoformat(ev.end_time) if ev.end_time else None
                        raw_data = raw_by_id.get(ev.id)

                        await conn.execute(
                            upsert_query,
                            tenant_id,
                            ev.id,
                            ev.series_id,
                            ev.title,
                            start_dt,
                            end_dt,
                            ev.date_display,
                            ev.time_display,
                            ev.venue,
                            ev.venue_address,
                            ev.category,
                            json.dumps(ev.categories),
                            ev.link_url,
                            ev.description_raw_html,
                            ev.description_clean,
                            json.dumps(ev.slide_snippets.model_dump()),
                            json.dumps([r.model_dump() for r in ev.rooms]),
                            json.dumps(raw_data) if raw_data else None,
                            now,
                            ev.modified_at,
                        )
                    await conn.execute(sync_state_query, sync_state_key, now, len(events))
            logger.info("Saved %d events for tenant=%s to PostgreSQL cache.", len(events), tenant_id)
        except Exception as exc:
            self.last_error = str(exc)
            logger.error("Failed to save events for tenant=%s to PostgreSQL: %s", tenant_id, exc)

    async def save_sync_error(self, tenant_id: str, error_message: str) -> None:
        """Records a failed sync for one collection. Cached events are kept."""
        now = datetime.now(timezone.utc)
        self._memory_sync_times[tenant_id] = now
        self._memory_sync_state[tenant_id] = ("error", error_message)
        if not self.is_connected or not self.pool:
            return
        try:
            async with self.pool.acquire() as conn:
                await conn.execute(
                    """
                    INSERT INTO katrina_sync_state (key, last_sync, status, item_count, error_message)
                    VALUES ($1, $2, 'error', 0, $3)
                    ON CONFLICT (key) DO UPDATE SET
                        last_sync = EXCLUDED.last_sync,
                        status = 'error',
                        error_message = EXCLUDED.error_message;
                    """,
                    f"events:{tenant_id}", now, error_message,
                )
        except Exception as exc:
            self.last_error = str(exc)
            logger.error("Failed to record sync error for tenant=%s in PostgreSQL: %s", tenant_id, exc)

    async def get_all_events(self, tenant_id: str = "riihimaki") -> List[EventDetail]:
        """Returns all events for a tenant sorted by start_time."""
        if self.is_connected and self.pool:
            try:
                query = """
                SELECT id, series_id, title, start_time, end_time,
                       date_display, time_display, venue, venue_address,
                       category, categories, link_url, description_raw_html,
                       description_clean, slide_snippets, rooms, modified_at
                FROM katrina_events_cache
                WHERE tenant_id = $1
                ORDER BY start_time ASC;
                """
                async with self.pool.acquire() as conn:
                    rows = await conn.fetch(query, tenant_id)
                    if rows:
                        events: List[EventDetail] = []
                        for r in rows:
                            snippets_data = json.loads(r["slide_snippets"]) if isinstance(r["slide_snippets"], str) else r["slide_snippets"]
                            rooms_data = json.loads(r["rooms"]) if isinstance(r["rooms"], str) else r["rooms"]
                            cats_data = json.loads(r["categories"]) if isinstance(r["categories"], str) else r["categories"]

                            events.append(
                                EventDetail(
                                    id=r["id"],
                                    series_id=r["series_id"],
                                    title=r["title"],
                                    start_time=r["start_time"].isoformat(),
                                    end_time=r["end_time"].isoformat() if r["end_time"] else None,
                                    date_display=r["date_display"],
                                    time_display=r["time_display"],
                                    venue=r["venue"],
                                    venue_address=r["venue_address"],
                                    category=r["category"],
                                    categories=cats_data or [],
                                    link_url=r["link_url"],
                                    description_raw_html=r["description_raw_html"],
                                    description_clean=r["description_clean"] or "",
                                    slide_snippets=SlideSnippets.model_validate(snippets_data),
                                    rooms=[RoomReservation.model_validate(rm) for rm in (rooms_data or [])],
                                    modified_at=r["modified_at"],
                                )
                            )
                        return events
            except Exception as exc:
                self.last_error = str(exc)
                logger.error("Error reading events for tenant=%s from PostgreSQL: %s. Using memory fallback.", tenant_id, exc)

        # Fallback to in-memory store
        items = list(self._memory_fallback.get(tenant_id, {}).values())
        items.sort(key=lambda x: x.start_time)
        return items

    async def get_sync_status(self, tenant_id: str = "riihimaki") -> Dict[str, Any]:
        """Returns metadata about database cache status for a tenant."""
        mem_sync = self._memory_sync_times.get(tenant_id)
        mem_count = len(self._memory_fallback.get(tenant_id, {}))

        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    row = await conn.fetchrow(
                        "SELECT last_sync, status, item_count, error_message FROM katrina_sync_state WHERE key = $1;",
                        f"events:{tenant_id}",
                    )
                    count_row = await conn.fetchrow(
                        "SELECT COUNT(*) as cnt FROM katrina_events_cache WHERE tenant_id = $1;",
                        tenant_id,
                    )
                    cnt = count_row["cnt"] if count_row else 0
                    if row:
                        return {
                            "tenant_id": tenant_id,
                            "backend": "postgresql",
                            "connected": True,
                            "last_sync": row["last_sync"].isoformat() if row["last_sync"] else None,
                            "status": row["status"],
                            "item_count": cnt,
                            "error": row["error_message"],
                        }
                    return {
                        "tenant_id": tenant_id,
                        "backend": "postgresql",
                        "connected": True,
                        "last_sync": None,
                        "status": "idle",
                        "item_count": cnt,
                        "error": None,
                    }
            except Exception as exc:
                return {
                    "tenant_id": tenant_id,
                    "backend": "postgresql",
                    "connected": False,
                    "last_sync": mem_sync.isoformat() if mem_sync else None,
                    "status": "degraded",
                    "item_count": mem_count,
                    "error": str(exc),
                }

        mem_status, mem_error = self._memory_sync_state.get(tenant_id, ("success", None))
        return {
            "tenant_id": tenant_id,
            "backend": "in-memory",
            "connected": False,
            "last_sync": mem_sync.isoformat() if mem_sync else None,
            "status": "error" if mem_status == "error" else "healthy",
            "item_count": mem_count,
            "error": mem_error or self.last_error,
        }


db_manager = DatabaseManager()
