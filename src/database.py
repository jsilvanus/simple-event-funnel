import os
import json
import logging
import base64
import hashlib
from datetime import datetime, timezone
from typing import List, Optional, Dict, Any, Sequence, Tuple
from zoneinfo import ZoneInfo

from cryptography.fernet import Fernet, InvalidToken

from .models import (
    NativeEventRecord,
    MapsConfig,
    SourceConfig,
    EventDetail,
    EventTargetOverride,
    KatrinaRawEvent,
    MediaAsset,
    PublishLogEntry,
    PublishTargetConfig,
    SlideSnippets,
    RoomReservation,
    TenantConfig,
    UserServiceCredential,
)
from .katrina_client import (
    KATRINA_BASE_URL,
    KATRINA_API_TOKEN,
    MOCK_MODE,
    parse_katrina_base_url,
)

logger = logging.getLogger("simple-event-funnel.database")
HELSINKI_TZ = ZoneInfo("Europe/Helsinki")
ENCRYPTED_CREDENTIAL_PREFIX = "fernet:"


def _credential_cipher() -> Optional[Fernet]:
    key_material = (
        os.getenv("PUBLISHING_CREDENTIALS_KEY", "").strip()
        or os.getenv("MENOINFO_CREDENTIALS_KEY", "").strip()
    )
    if not key_material:
        return None
    key = base64.urlsafe_b64encode(hashlib.sha256(key_material.encode("utf-8")).digest())
    return Fernet(key)


def _encrypt_user_password(password: str, persistent: bool) -> str:
    cipher = _credential_cipher()
    if cipher is None:
        if persistent:
            raise RuntimeError(
                "MENOINFO_CREDENTIALS_KEY is required to save Menoinfo passwords in PostgreSQL."
            )
        return password
    return ENCRYPTED_CREDENTIAL_PREFIX + cipher.encrypt(password.encode("utf-8")).decode("ascii")


def _decrypt_user_password(stored: str) -> str:
    if not stored.startswith(ENCRYPTED_CREDENTIAL_PREFIX):
        return stored
    cipher = _credential_cipher()
    if cipher is None:
        raise RuntimeError(
            "MENOINFO_CREDENTIALS_KEY is required to read saved Menoinfo passwords."
        )
    try:
        return cipher.decrypt(
            stored[len(ENCRYPTED_CREDENTIAL_PREFIX):].encode("ascii")
        ).decode("utf-8")
    except InvalidToken as exc:
        raise RuntimeError(
            "Saved Menoinfo password cannot be decrypted with MENOINFO_CREDENTIALS_KEY."
        ) from exc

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
        self._memory_targets: Dict[str, Dict[str, PublishTargetConfig]] = {}
        self._memory_overrides: Dict[str, Dict[Tuple[str, str], EventTargetOverride]] = {}
        self._memory_publish_logs: Dict[str, List[PublishLogEntry]] = {}
        self._memory_media: Dict[str, MediaAsset] = {}
        # collection key -> event id -> Sieve-native event record
        self._memory_native: Dict[str, Dict[str, NativeEventRecord]] = {}
        self.allow_ephemeral_publish_audit: bool = False
        self._memory_user_credentials: Dict[
            Tuple[str, str, str, str, str], UserServiceCredential
        ] = {}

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
            staff_groups JSONB NOT NULL DEFAULT '[]',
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

        CREATE TABLE IF NOT EXISTS sieve_publish_targets (
            tenant_id VARCHAR(160) NOT NULL,
            id VARCHAR(64) NOT NULL,
            name TEXT NOT NULL,
            target_type VARCHAR(64) NOT NULL,
            enabled BOOLEAN NOT NULL DEFAULT TRUE,
            default_publish_state VARCHAR(16) NOT NULL DEFAULT 'draft',
            config JSONB NOT NULL DEFAULT '{}',
            credentials JSONB NOT NULL DEFAULT '{}',
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (tenant_id, id)
        );

        CREATE TABLE IF NOT EXISTS sieve_event_overrides (
            tenant_id VARCHAR(160) NOT NULL,
            event_id VARCHAR(64) NOT NULL,
            target_id VARCHAR(64) NOT NULL,
            included BOOLEAN NOT NULL DEFAULT TRUE,
            publish_state VARCHAR(16) NOT NULL DEFAULT 'draft',
            title_override TEXT,
            description_override TEXT,
            short_description_override TEXT,
            venue_override TEXT,
            link_url_override TEXT,
            image_url TEXT,
            image_asset_id VARCHAR(64),
            image_alt TEXT,
            target_categories JSONB NOT NULL DEFAULT '[]',
            target_collections JSONB NOT NULL DEFAULT '[]',
            extra_fields JSONB NOT NULL DEFAULT '{}',
            updated_by TEXT,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (tenant_id, event_id, target_id)
        );

        CREATE TABLE IF NOT EXISTS sieve_publish_logs (
            id VARCHAR(64) PRIMARY KEY,
            tenant_id VARCHAR(160) NOT NULL,
            event_id VARCHAR(64) NOT NULL,
            target_id VARCHAR(64) NOT NULL,
            action VARCHAR(32) NOT NULL,
            status VARCHAR(16) NOT NULL,
            external_event_id TEXT,
            external_url TEXT,
            response_status INT,
            error_message TEXT,
            payload_snapshot JSONB,
            triggered_by TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            completed_at TIMESTAMPTZ
        );
        CREATE INDEX IF NOT EXISTS idx_sieve_publish_logs_event ON sieve_publish_logs (tenant_id, event_id, created_at DESC);
        CREATE INDEX IF NOT EXISTS idx_sieve_publish_logs_target ON sieve_publish_logs (tenant_id, target_id, created_at DESC);

        CREATE TABLE IF NOT EXISTS sieve_media_assets (
            id VARCHAR(64) PRIMARY KEY,
            tenant_id VARCHAR(160) NOT NULL,
            event_id VARCHAR(64),
            filename TEXT NOT NULL,
            content_type TEXT NOT NULL,
            size_bytes INT NOT NULL,
            storage_backend VARCHAR(16) NOT NULL,
            storage_key TEXT NOT NULL,
            public_url TEXT NOT NULL,
            created_by TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS sieve_user_service_credentials (
            tenant_id VARCHAR(64) NOT NULL,
            user_id TEXT NOT NULL,
            service VARCHAR(32) NOT NULL,
            resource_type VARCHAR(16) NOT NULL,
            resource_id VARCHAR(64) NOT NULL,
            email TEXT NOT NULL,
            password TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (tenant_id, user_id, service, resource_type, resource_id),
            CHECK (service IN ('menoinfo', 'linked-events')),
            CHECK (resource_type IN ('target', 'source'))
        );

        CREATE TABLE IF NOT EXISTS sieve_native_events (
            tenant_id VARCHAR(160) NOT NULL,
            event_id TEXT NOT NULL,
            data JSONB NOT NULL DEFAULT '{}',
            created_by TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            deleted BOOLEAN NOT NULL DEFAULT FALSE,
            PRIMARY KEY (tenant_id, event_id)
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
        -- Tenant columns may hold a collection storage key ('<tenant>/<source>'), which can exceed 64 characters.
        DO $$
        DECLARE c RECORD;
        BEGIN
            FOR c IN
                SELECT * FROM (VALUES
                    ('sieve_publish_targets'), ('sieve_event_overrides'),
                    ('sieve_publish_logs'), ('sieve_media_assets')
                ) AS t(tbl)
            LOOP
                IF (SELECT character_maximum_length FROM information_schema.columns
                    WHERE table_name = c.tbl AND column_name = 'tenant_id') < 160 THEN
                    EXECUTE format('ALTER TABLE %I ALTER COLUMN tenant_id TYPE VARCHAR(160)', c.tbl);
                END IF;
            END LOOP;
        END $$;
        -- Event keys of non-default collections are '<source>|<event id>' and can exceed 64 characters.
        DO $$
        DECLARE c RECORD;
        BEGIN
            FOR c IN
                SELECT * FROM (VALUES
                    ('sieve_event_overrides', 'event_id'),
                    ('sieve_publish_logs', 'event_id'),
                    ('sieve_media_assets', 'event_id')
                ) AS t(tbl, col)
            LOOP
                IF (SELECT data_type = 'character varying' FROM information_schema.columns
                    WHERE table_name = c.tbl AND column_name = c.col) THEN
                    EXECUTE format('ALTER TABLE %I ALTER COLUMN %I TYPE TEXT', c.tbl, c.col);
                END IF;
            END LOOP;
        END $$;
        ALTER TABLE katrina_tenants
            ADD COLUMN IF NOT EXISTS auth_mode VARCHAR(16) NOT NULL DEFAULT 'none';
        ALTER TABLE katrina_tenants
            ADD COLUMN IF NOT EXISTS api_bearer_key TEXT NOT NULL DEFAULT '';
        ALTER TABLE katrina_tenants
            ADD COLUMN IF NOT EXISTS tunnus_issuer TEXT;
        ALTER TABLE katrina_tenants
            ADD COLUMN IF NOT EXISTS tunnus_audience VARCHAR(128);
        ALTER TABLE katrina_tenants
            ADD COLUMN IF NOT EXISTS staff_groups JSONB NOT NULL DEFAULT '[]';
        ALTER TABLE katrina_tenants
            ADD COLUMN IF NOT EXISTS mcp_enabled BOOLEAN NOT NULL DEFAULT TRUE;
        UPDATE sieve_publish_targets
            SET credentials = '{}'::jsonb,
                config = config - 'email' - 'password' - '_human_credential_bound'
            WHERE target_type IN ('townbase', 'menoinfo');
        UPDATE sieve_publish_targets
            SET credentials = '{}'::jsonb,
                config = config - 'api_key' - '_human_credential_bound'
            WHERE target_type = 'linked-events';
        UPDATE katrina_tenants
            SET source_config = source_config - 'email' - 'password'
            WHERE source_type IN ('townbase', 'menoinfo');
        UPDATE katrina_tenants
            SET source_config = source_config - 'api_key' - '_human_credential_bound'
            WHERE source_type = 'linked-events';
        UPDATE katrina_tenants
            SET sources = (
                SELECT COALESCE(
                    jsonb_agg(
                        CASE
                            WHEN item->>'type' IN ('townbase', 'menoinfo', 'linked-events') THEN
                                item || jsonb_build_object(
                                    'source_config',
                                    COALESCE(item->'source_config', '{}'::jsonb)
                                        - 'email' - 'password' - 'api_key' - '_human_credential_bound'
                                )
                            ELSE item
                        END
                    ),
                    '[]'::jsonb
                )
                FROM jsonb_array_elements(
                    CASE WHEN jsonb_typeof(sources) = 'array'
                         THEN sources ELSE '[]'::jsonb END
                ) AS item
            )
            WHERE jsonb_typeof(sources) = 'array';
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'sieve_user_service_credentials_service_check'
            ) THEN
                ALTER TABLE sieve_user_service_credentials
                    DROP CONSTRAINT sieve_user_service_credentials_service_check;
            END IF;
        END $$;
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'sieve_user_service_credentials_service_allowed'
            ) THEN
                ALTER TABLE sieve_user_service_credentials
                    ADD CONSTRAINT sieve_user_service_credentials_service_allowed
                    CHECK (service IN ('menoinfo', 'linked-events'));
            END IF;
        END $$;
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
        raw_groups = row.get("staff_groups") if hasattr(row, "get") else row["staff_groups"] if "staff_groups" in row.keys() else []
        if isinstance(raw_groups, str):
            raw_groups = json.loads(raw_groups)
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
            staff_groups=[str(g) for g in (raw_groups or [])] if isinstance(raw_groups, list) else [],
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
                               staff_groups, mcp_enabled, enabled, is_default, public_url, created_at, updated_at, sources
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
                               staff_groups, mcp_enabled, enabled, is_default, public_url, created_at, updated_at, sources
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
                                staff_groups, mcp_enabled, enabled, is_default, public_url, created_at, updated_at, sources
                            ) VALUES (
                                $1, $2, $3, $4::jsonb, $5::jsonb, $6, $7, $8, $9, $10,
                                $11, $12, $13,
                                $14, $15, $16, $17,
                                $18::jsonb, $19, $20, $21, $22, $23, $24, $25::jsonb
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
                                staff_groups = EXCLUDED.staff_groups,
                                mcp_enabled = EXCLUDED.mcp_enabled,
                                enabled = EXCLUDED.enabled,
                                is_default = EXCLUDED.is_default,
                                public_url = EXCLUDED.public_url,
                                updated_at = EXCLUDED.updated_at,
                                sources = EXCLUDED.sources
                            RETURNING id, name, source_type, source_config, maps_config, base_url, srktunnus, srknimi, tunnus, paaryhma,
                                      events_endpoint, groups_endpoint, mock_mode,
                                      auth_mode, api_bearer_key, tunnus_issuer, tunnus_audience,
                                      staff_groups, mcp_enabled, enabled, is_default, public_url, created_at, updated_at, sources;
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
                            json.dumps(normalized_tenant.staff_groups or []),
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

    # --- Publish Targets, Event Overrides, Publish Logs & Media Assets ---

    @staticmethod
    def _row_to_user_credential(row: Any) -> UserServiceCredential:
        return UserServiceCredential(
            tenant_id=row["tenant_id"],
            user_id=row["user_id"],
            service=row["service"],
            resource_type=row["resource_type"],
            resource_id=row["resource_id"],
            email=row["email"],
            password=_decrypt_user_password(row["password"]),
            created_at=row["created_at"].isoformat() if row["created_at"] else None,
            updated_at=row["updated_at"].isoformat() if row["updated_at"] else None,
        )

    async def get_user_credential(
        self,
        tenant_id: str,
        user_id: str,
        service: str,
        resource_type: str,
        resource_id: str,
    ) -> Optional[UserServiceCredential]:
        key = (tenant_id, user_id, service, resource_type, resource_id)
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    row = await conn.fetchrow(
                        """
                        SELECT * FROM sieve_user_service_credentials
                        WHERE tenant_id = $1 AND user_id = $2 AND service = $3
                          AND resource_type = $4 AND resource_id = $5;
                        """,
                        tenant_id,
                        user_id,
                        service,
                        resource_type,
                        resource_id,
                    )
                    if row:
                        return self._row_to_user_credential(row)
                    return None
            except Exception as exc:
                self.last_error = str(exc)
                logger.error("Error fetching per-user credential for tenant=%s: %s", tenant_id, exc)
                raise RuntimeError("Could not securely read user credentials.") from exc
        return self._memory_user_credentials.get(key)

    async def upsert_user_credential(
        self, credential: UserServiceCredential
    ) -> UserServiceCredential:
        now = datetime.now(timezone.utc)
        normalized = credential.model_copy(
            update={
                "created_at": credential.created_at or now.isoformat(),
                "updated_at": now.isoformat(),
            }
        )
        key = (
            normalized.tenant_id,
            normalized.user_id,
            normalized.service,
            normalized.resource_type,
            normalized.resource_id,
        )
        if not (self.is_connected and self.pool):
            self._memory_user_credentials[key] = normalized
        if self.is_connected and self.pool:
            try:
                encrypted_password = _encrypt_user_password(
                    normalized.password, persistent=True
                )
                async with self.pool.acquire() as conn:
                    row = await conn.fetchrow(
                        """
                        INSERT INTO sieve_user_service_credentials (
                            tenant_id, user_id, service, resource_type, resource_id,
                            email, password, created_at, updated_at
                        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                        ON CONFLICT (tenant_id, user_id, service, resource_type, resource_id)
                        DO UPDATE SET email = EXCLUDED.email, password = EXCLUDED.password,
                                      updated_at = EXCLUDED.updated_at
                        RETURNING *;
                        """,
                        normalized.tenant_id,
                        normalized.user_id,
                        normalized.service,
                        normalized.resource_type,
                        normalized.resource_id,
                        normalized.email,
                        encrypted_password,
                        now,
                        now,
                    )
                    if row:
                        return self._row_to_user_credential(row)
            except Exception as exc:
                self.last_error = str(exc)
                logger.error(
                    "Error saving per-user credential for tenant=%s: %s",
                    normalized.tenant_id,
                    exc,
                )
                raise RuntimeError(f"Could not securely save user credentials: {exc}") from exc
        return normalized

    async def delete_user_credential(
        self,
        tenant_id: str,
        user_id: str,
        service: str,
        resource_type: str,
        resource_id: str,
    ) -> bool:
        key = (tenant_id, user_id, service, resource_type, resource_id)
        removed = self._memory_user_credentials.pop(key, None) is not None
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    result = await conn.execute(
                        """
                        DELETE FROM sieve_user_service_credentials
                        WHERE tenant_id = $1 AND user_id = $2 AND service = $3
                          AND resource_type = $4 AND resource_id = $5;
                        """,
                        tenant_id,
                        user_id,
                        service,
                        resource_type,
                        resource_id,
                    )
                    return result.endswith("1") or removed
            except Exception as exc:
                self.last_error = str(exc)
                logger.error("Error deleting per-user credential for tenant=%s: %s", tenant_id, exc)
                raise RuntimeError("Could not delete user credentials securely.") from exc
        return removed

    async def delete_user_credentials_for_resource(
        self,
        tenant_id: str,
        service: str,
        resource_type: str,
        resource_id: str,
    ) -> None:
        for key in list(self._memory_user_credentials):
            if key[0] == tenant_id and key[2:] == (
                service,
                resource_type,
                resource_id,
            ):
                del self._memory_user_credentials[key]
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    await conn.execute(
                        """
                        DELETE FROM sieve_user_service_credentials
                        WHERE tenant_id = $1 AND service = $2
                          AND resource_type = $3 AND resource_id = $4;
                        """,
                        tenant_id,
                        service,
                        resource_type,
                        resource_id,
                    )
            except Exception as exc:
                self.last_error = str(exc)
                logger.error(
                    "Error deleting resource credentials for tenant=%s: %s",
                    tenant_id,
                    exc,
                )
                raise RuntimeError("Could not delete resource credentials securely.") from exc

    @staticmethod
    def _parse_json_field(val: Any, default: Any) -> Any:
        if val is None:
            return default
        if isinstance(val, str):
            try:
                return json.loads(val)
            except Exception:
                return default
        return val

    @classmethod
    def _row_to_target(cls, row: Any) -> PublishTargetConfig:
        return PublishTargetConfig(
            id=row["id"],
            tenant_id=row["tenant_id"],
            name=row["name"],
            target_type=row["target_type"],
            enabled=bool(row["enabled"]),
            default_publish_state=row["default_publish_state"] or "draft",
            config=cls._parse_json_field(row["config"], {}),
            credentials=cls._parse_json_field(row["credentials"], {}),
            created_at=row["created_at"].isoformat() if row["created_at"] else None,
            updated_at=row["updated_at"].isoformat() if row["updated_at"] else None,
        )

    async def list_targets(self, tenant_id: str) -> List[PublishTargetConfig]:
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    rows = await conn.fetch(
                        "SELECT * FROM sieve_publish_targets WHERE tenant_id = $1 ORDER BY name ASC;",
                        tenant_id,
                    )
                    return [self._row_to_target(r) for r in rows]
            except Exception as exc:
                self.last_error = str(exc)
                logger.error("Error listing targets for tenant=%s: %s", tenant_id, exc)
        targets = list(self._memory_targets.get(tenant_id, {}).values())
        targets.sort(key=lambda t: t.name.lower())
        return targets

    async def get_target(self, tenant_id: str, target_id: str) -> Optional[PublishTargetConfig]:
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    row = await conn.fetchrow(
                        "SELECT * FROM sieve_publish_targets WHERE tenant_id = $1 AND id = $2;",
                        tenant_id,
                        target_id,
                    )
                    return self._row_to_target(row) if row else None
            except Exception as exc:
                self.last_error = str(exc)
                logger.error("Error fetching target=%s for tenant=%s: %s", target_id, tenant_id, exc)
        return self._memory_targets.get(tenant_id, {}).get(target_id)

    async def upsert_target(self, target: PublishTargetConfig) -> PublishTargetConfig:
        now = datetime.now(timezone.utc)
        now_iso = now.isoformat()
        normalized = target.model_copy(update={
            "created_at": target.created_at or now_iso,
            "updated_at": now_iso,
        })
        self._memory_targets.setdefault(normalized.tenant_id, {})[normalized.id] = normalized
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    row = await conn.fetchrow(
                        """
                        INSERT INTO sieve_publish_targets (
                            tenant_id, id, name, target_type, enabled, default_publish_state,
                            config, credentials, created_at, updated_at
                        ) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8::jsonb, $9, $10)
                        ON CONFLICT (tenant_id, id) DO UPDATE SET
                            name = EXCLUDED.name,
                            target_type = EXCLUDED.target_type,
                            enabled = EXCLUDED.enabled,
                            default_publish_state = EXCLUDED.default_publish_state,
                            config = EXCLUDED.config,
                            credentials = EXCLUDED.credentials,
                            updated_at = EXCLUDED.updated_at
                        RETURNING *;
                        """,
                        normalized.tenant_id,
                        normalized.id,
                        normalized.name,
                        normalized.target_type,
                        normalized.enabled,
                        normalized.default_publish_state,
                        json.dumps(normalized.config or {}),
                        json.dumps(normalized.credentials or {}),
                        now,
                        now,
                    )
                    if row:
                        saved = self._row_to_target(row)
                        self._memory_targets[normalized.tenant_id][normalized.id] = saved
                        return saved
            except Exception as exc:
                self.last_error = str(exc)
                logger.error("Error upserting target=%s for tenant=%s: %s", normalized.id, normalized.tenant_id, exc)
        return normalized

    async def delete_target(self, tenant_id: str, target_id: str) -> bool:
        removed = bool(self._memory_targets.get(tenant_id, {}).pop(target_id, None))
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    res = await conn.execute(
                        "DELETE FROM sieve_publish_targets WHERE tenant_id = $1 AND id = $2;",
                        tenant_id,
                        target_id,
                    )
                    return res.endswith("1") or removed
            except Exception as exc:
                self.last_error = str(exc)
                logger.error("Error deleting target=%s for tenant=%s: %s", target_id, tenant_id, exc)
        return removed

    @classmethod
    def _row_to_override(cls, row: Any) -> EventTargetOverride:
        return EventTargetOverride(
            tenant_id=row["tenant_id"],
            event_id=row["event_id"],
            target_id=row["target_id"],
            included=bool(row["included"]),
            publish_state=row["publish_state"] or "draft",
            title_override=row["title_override"],
            description_override=row["description_override"],
            short_description_override=row["short_description_override"],
            venue_override=row["venue_override"],
            link_url_override=row["link_url_override"],
            image_url=row["image_url"],
            image_asset_id=row["image_asset_id"],
            image_alt=row["image_alt"],
            target_categories=cls._parse_json_field(row["target_categories"], []),
            target_collections=cls._parse_json_field(row["target_collections"], []),
            extra_fields=cls._parse_json_field(row["extra_fields"], {}),
            updated_by=row["updated_by"],
            updated_at=row["updated_at"].isoformat() if row["updated_at"] else None,
        )

    async def list_overrides_for_event(self, tenant_id: str, event_id: str) -> List[EventTargetOverride]:
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    rows = await conn.fetch(
                        "SELECT * FROM sieve_event_overrides WHERE tenant_id = $1 AND event_id = $2;",
                        tenant_id,
                        event_id,
                    )
                    return [self._row_to_override(r) for r in rows]
            except Exception as exc:
                self.last_error = str(exc)
        return [
            ov for (eid, _), ov in self._memory_overrides.get(tenant_id, {}).items() if eid == event_id
        ]

    async def list_overrides_for_tenant(self, tenant_id: str) -> List[EventTargetOverride]:
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    rows = await conn.fetch(
                        "SELECT * FROM sieve_event_overrides WHERE tenant_id = $1;",
                        tenant_id,
                    )
                    return [self._row_to_override(r) for r in rows]
            except Exception as exc:
                self.last_error = str(exc)
        return list(self._memory_overrides.get(tenant_id, {}).values())

    async def get_override(self, tenant_id: str, event_id: str, target_id: str) -> Optional[EventTargetOverride]:
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    row = await conn.fetchrow(
                        "SELECT * FROM sieve_event_overrides WHERE tenant_id = $1 AND event_id = $2 AND target_id = $3;",
                        tenant_id,
                        event_id,
                        target_id,
                    )
                    return self._row_to_override(row) if row else None
            except Exception as exc:
                self.last_error = str(exc)
        return self._memory_overrides.get(tenant_id, {}).get((event_id, target_id))

    async def upsert_override(self, ov: EventTargetOverride) -> EventTargetOverride:
        now = datetime.now(timezone.utc)
        normalized = ov.model_copy(update={"updated_at": now.isoformat()})
        self._memory_overrides.setdefault(normalized.tenant_id, {})[(normalized.event_id, normalized.target_id)] = normalized
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    row = await conn.fetchrow(
                        """
                        INSERT INTO sieve_event_overrides (
                            tenant_id, event_id, target_id, included, publish_state,
                            title_override, description_override, short_description_override,
                            venue_override, link_url_override, image_url, image_asset_id, image_alt,
                            target_categories, target_collections, extra_fields, updated_by, updated_at
                        ) VALUES (
                            $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
                            $14::jsonb, $15::jsonb, $16::jsonb, $17, $18
                        )
                        ON CONFLICT (tenant_id, event_id, target_id) DO UPDATE SET
                            included = EXCLUDED.included,
                            publish_state = EXCLUDED.publish_state,
                            title_override = EXCLUDED.title_override,
                            description_override = EXCLUDED.description_override,
                            short_description_override = EXCLUDED.short_description_override,
                            venue_override = EXCLUDED.venue_override,
                            link_url_override = EXCLUDED.link_url_override,
                            image_url = EXCLUDED.image_url,
                            image_asset_id = EXCLUDED.image_asset_id,
                            image_alt = EXCLUDED.image_alt,
                            target_categories = EXCLUDED.target_categories,
                            target_collections = EXCLUDED.target_collections,
                            extra_fields = EXCLUDED.extra_fields,
                            updated_by = EXCLUDED.updated_by,
                            updated_at = EXCLUDED.updated_at
                        RETURNING *;
                        """,
                        normalized.tenant_id,
                        normalized.event_id,
                        normalized.target_id,
                        normalized.included,
                        normalized.publish_state,
                        normalized.title_override,
                        normalized.description_override,
                        normalized.short_description_override,
                        normalized.venue_override,
                        normalized.link_url_override,
                        normalized.image_url,
                        normalized.image_asset_id,
                        normalized.image_alt,
                        json.dumps(normalized.target_categories or []),
                        json.dumps(normalized.target_collections or []),
                        json.dumps(normalized.extra_fields or {}),
                        normalized.updated_by,
                        now,
                    )
                    if row:
                        saved = self._row_to_override(row)
                        self._memory_overrides[normalized.tenant_id][(normalized.event_id, normalized.target_id)] = saved
                        return saved
            except Exception as exc:
                self.last_error = str(exc)
        return normalized

    async def delete_override(self, tenant_id: str, event_id: str, target_id: str) -> bool:
        removed = bool(self._memory_overrides.get(tenant_id, {}).pop((event_id, target_id), None))
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    res = await conn.execute(
                        "DELETE FROM sieve_event_overrides WHERE tenant_id = $1 AND event_id = $2 AND target_id = $3;",
                        tenant_id,
                        event_id,
                        target_id,
                    )
                    return res.endswith("1") or removed
            except Exception as exc:
                self.last_error = str(exc)
        return removed

    @classmethod
    def _row_to_publish_log(cls, row: Any) -> PublishLogEntry:
        return PublishLogEntry(
            id=row["id"],
            tenant_id=row["tenant_id"],
            event_id=row["event_id"],
            target_id=row["target_id"],
            action=row["action"],
            status=row["status"],
            external_event_id=row["external_event_id"],
            external_url=row["external_url"],
            response_status=row["response_status"],
            error_message=row["error_message"],
            payload_snapshot=cls._parse_json_field(row["payload_snapshot"], None),
            triggered_by=row["triggered_by"],
            created_at=row["created_at"].isoformat() if row["created_at"] else "",
            completed_at=row["completed_at"].isoformat() if row["completed_at"] else None,
        )

    async def add_publish_log(
        self, entry: PublishLogEntry, require_durable: bool = False
    ) -> PublishLogEntry:
        if (
            require_durable
            and not (self.is_connected and self.pool)
            and not self.allow_ephemeral_publish_audit
        ):
            raise RuntimeError(
                "A durable PostgreSQL audit store is required before publishing."
            )
        if self.is_connected and self.pool:
            try:
                created_dt = datetime.fromisoformat(entry.created_at) if entry.created_at else datetime.now(timezone.utc)
                completed_dt = datetime.fromisoformat(entry.completed_at) if entry.completed_at else None
                async with self.pool.acquire() as conn:
                    await conn.execute(
                        """
                        INSERT INTO sieve_publish_logs (
                            id, tenant_id, event_id, target_id, action, status,
                            external_event_id, external_url, response_status, error_message,
                            payload_snapshot, triggered_by, created_at, completed_at
                        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, $12, $13, $14)
                        ON CONFLICT (id) DO UPDATE SET
                            action = EXCLUDED.action,
                            status = EXCLUDED.status,
                            external_event_id = EXCLUDED.external_event_id,
                            external_url = EXCLUDED.external_url,
                            response_status = EXCLUDED.response_status,
                            error_message = EXCLUDED.error_message,
                            payload_snapshot = EXCLUDED.payload_snapshot,
                            triggered_by = EXCLUDED.triggered_by,
                            completed_at = EXCLUDED.completed_at;
                        """,
                        entry.id,
                        entry.tenant_id,
                        entry.event_id,
                        entry.target_id,
                        entry.action,
                        entry.status,
                        entry.external_event_id,
                        entry.external_url,
                        entry.response_status,
                        entry.error_message,
                        json.dumps(entry.payload_snapshot) if entry.payload_snapshot is not None else None,
                        entry.triggered_by,
                        created_dt,
                        completed_dt,
                    )
            except Exception as exc:
                self.last_error = str(exc)
                logger.error("Error persisting publish audit entry %s: %s", entry.id, exc)
                raise RuntimeError("Could not persist publish audit entry.") from exc
        entries = self._memory_publish_logs.setdefault(entry.tenant_id, [])
        entries[:] = [item for item in entries if item.id != entry.id]
        entries.insert(0, entry)
        return entry

    async def list_publish_logs(
        self,
        tenant_id: str,
        event_id: Optional[str] = None,
        target_id: Optional[str] = None,
        status: Optional[str] = None,
        limit: int = 100,
        event_key_prefix: Optional[str] = None,
        exclude_event_key_prefixes: Sequence[str] = (),
    ) -> List[PublishLogEntry]:
        """Newest-first publish logs of one tenant. Collection filters (`event_key_prefix` = keep keys starting
        with it, `exclude_event_key_prefixes` = drop keys starting with any of them) run in SQL before `limit`,
        so a cap never cuts off this collection's rows behind another collection's."""
        if self.is_connected and self.pool:
            try:
                clauses = ["tenant_id = $1"]
                params: List[Any] = [tenant_id]
                if event_id:
                    params.append(event_id)
                    clauses.append(f"event_id = ${len(params)}")
                if target_id:
                    params.append(target_id)
                    clauses.append(f"target_id = ${len(params)}")
                if status:
                    params.append(status)
                    clauses.append(f"status = ${len(params)}")
                if event_key_prefix:
                    params.append(event_key_prefix)
                    clauses.append(f"starts_with(event_id, ${len(params)})")
                for prefix in exclude_event_key_prefixes:
                    params.append(prefix)
                    clauses.append(f"NOT starts_with(event_id, ${len(params)})")
                params.append(limit)
                sql = f"SELECT * FROM sieve_publish_logs WHERE {' AND '.join(clauses)} ORDER BY created_at DESC LIMIT ${len(params)};"
                async with self.pool.acquire() as conn:
                    rows = await conn.fetch(sql, *params)
                    return [self._row_to_publish_log(r) for r in rows]
            except Exception as exc:
                self.last_error = str(exc)

        logs = list(self._memory_publish_logs.get(tenant_id, []))
        if event_id:
            logs = [l for l in logs if l.event_id == event_id]
        if target_id:
            logs = [l for l in logs if l.target_id == target_id]
        if status:
            logs = [l for l in logs if l.status == status]
        if event_key_prefix:
            logs = [l for l in logs if l.event_id.startswith(event_key_prefix)]
        for prefix in exclude_event_key_prefixes:
            logs = [l for l in logs if not l.event_id.startswith(prefix)]
        return logs[:limit]

    async def save_media_asset(self, asset: MediaAsset) -> MediaAsset:
        self._memory_media[asset.id] = asset
        if self.is_connected and self.pool:
            try:
                created_dt = datetime.fromisoformat(asset.created_at) if asset.created_at else datetime.now(timezone.utc)
                async with self.pool.acquire() as conn:
                    await conn.execute(
                        """
                        INSERT INTO sieve_media_assets (
                            id, tenant_id, event_id, filename, content_type, size_bytes,
                            storage_backend, storage_key, public_url, created_by, created_at
                        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11);
                        """,
                        asset.id,
                        asset.tenant_id,
                        asset.event_id,
                        asset.filename,
                        asset.content_type,
                        asset.size_bytes,
                        asset.storage_backend,
                        asset.storage_key,
                        asset.public_url,
                        asset.created_by,
                        created_dt,
                    )
            except Exception as exc:
                self.last_error = str(exc)
        return asset

    # --- Sieve-native events (sieve_native_events); keys are collection storage keys ---

    async def upsert_native_event(self, record: NativeEventRecord) -> NativeEventRecord:
        self._memory_native.setdefault(record.tenant_id, {})[record.event_id] = record.model_copy(deep=True)
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    await conn.execute(
                        """
                        INSERT INTO sieve_native_events (tenant_id, event_id, data, created_by, created_at, updated_at, deleted)
                        VALUES ($1, $2, $3::jsonb, $4, $5, $6, $7)
                        ON CONFLICT (tenant_id, event_id) DO UPDATE SET
                            data = EXCLUDED.data,
                            updated_at = EXCLUDED.updated_at,
                            deleted = EXCLUDED.deleted;
                        """,
                        record.tenant_id,
                        record.event_id,
                        json.dumps(record.data),
                        record.created_by,
                        datetime.fromisoformat(record.created_at),
                        datetime.fromisoformat(record.updated_at),
                        record.deleted,
                    )
            except Exception as exc:
                self.last_error = str(exc)
                raise
        return record

    async def get_native_event(self, tenant_id: str, event_id: str) -> Optional[NativeEventRecord]:
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    row = await conn.fetchrow(
                        "SELECT * FROM sieve_native_events WHERE tenant_id = $1 AND event_id = $2;",
                        tenant_id,
                        event_id,
                    )
                return self._row_to_native(row) if row else None
            except Exception as exc:
                self.last_error = str(exc)
                raise
        rec = self._memory_native.get(tenant_id, {}).get(event_id)
        return rec.model_copy(deep=True) if rec else None

    async def list_native_events(self, tenant_id: str) -> List[NativeEventRecord]:
        """Live (not deleted) native events of one collection."""
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    rows = await conn.fetch(
                        "SELECT * FROM sieve_native_events WHERE tenant_id = $1 AND deleted = FALSE;",
                        tenant_id,
                    )
                return [self._row_to_native(r) for r in rows]
            except Exception as exc:
                self.last_error = str(exc)
                raise
        return [
            rec.model_copy(deep=True)
            for rec in self._memory_native.get(tenant_id, {}).values()
            if not rec.deleted
        ]

    async def soft_delete_native_event(self, tenant_id: str, event_id: str) -> bool:
        rec = self._memory_native.get(tenant_id, {}).get(event_id)
        if rec is not None:
            rec.deleted = True
            rec.updated_at = datetime.now(timezone.utc).isoformat()
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    result = await conn.execute(
                        "UPDATE sieve_native_events SET deleted = TRUE, updated_at = NOW() WHERE tenant_id = $1 AND event_id = $2;",
                        tenant_id,
                        event_id,
                    )
                return result.endswith(" 1")
            except Exception as exc:
                self.last_error = str(exc)
                raise
        return rec is not None

    async def clear_events(self, tenant_id: str) -> None:
        """Drops the cached events of one collection, so the next read rebuilds them from the source."""
        self._memory_fallback.pop(tenant_id, None)
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    await conn.execute("DELETE FROM katrina_events_cache WHERE tenant_id = $1;", tenant_id)
            except Exception as exc:
                self.last_error = str(exc)
                raise

    @staticmethod
    def _row_to_native(row: Any) -> NativeEventRecord:
        data = json.loads(row["data"]) if isinstance(row["data"], str) else (row["data"] or {})
        return NativeEventRecord(
            tenant_id=row["tenant_id"],
            event_id=row["event_id"],
            data=data,
            created_by=row["created_by"],
            created_at=row["created_at"].isoformat(),
            updated_at=row["updated_at"].isoformat(),
            deleted=bool(row["deleted"]),
        )

    async def get_media_asset(self, asset_id: str) -> Optional[MediaAsset]:
        if asset_id in self._memory_media:
            return self._memory_media[asset_id]
        if self.is_connected and self.pool:
            try:
                async with self.pool.acquire() as conn:
                    row = await conn.fetchrow("SELECT * FROM sieve_media_assets WHERE id = $1;", asset_id)
                    if row:
                        return MediaAsset(
                            id=row["id"],
                            tenant_id=row["tenant_id"],
                            event_id=row["event_id"],
                            filename=row["filename"],
                            content_type=row["content_type"],
                            size_bytes=int(row["size_bytes"]),
                            storage_backend=row["storage_backend"],
                            storage_key=row["storage_key"],
                            public_url=row["public_url"],
                            created_by=row["created_by"],
                            created_at=row["created_at"].isoformat() if row["created_at"] else "",
                        )
            except Exception as exc:
                self.last_error = str(exc)
        return None


db_manager = DatabaseManager()
