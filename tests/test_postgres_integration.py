"""Real-PostgreSQL checks for the SQL in src/database.py.

Runs only when TEST_DATABASE_URL is set (CI: the `test-postgres` job with a postgres:16 service container).
Each test starts from an empty `public` schema, so the database named by TEST_DATABASE_URL must be a
disposable test database; the fixture refuses any database whose name does not contain "test".

Keys follow the production shapes: collection storage keys are '<tenant>/<source>' (can exceed 64
characters) and non-default event keys are '<source>|<raw id>'."""

import os
import uuid
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

import asyncpg
import pytest
import pytest_asyncio

from src.database import db_manager
from src.models import EventTargetOverride, NativeEventRecord, PublishLogEntry

TEST_DSN = os.getenv("TEST_DATABASE_URL", "").strip()

pytestmark = pytest.mark.skipif(
    not TEST_DSN, reason="TEST_DATABASE_URL is not set; PostgreSQL integration tests are skipped"
)

# > 64 characters: the length the old VARCHAR(64) columns could not hold.
LONG_TENANT = "riihimaen-seurakunta-pitkä-nimi"
LONG_COLLECTION = f"{LONG_TENANT}/kirkon-tapahtumat-kokoelma-2026-kevat-kevat"
LONG_EVENT_ID = "kt-tapahtuma|" + "x" * 90


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.isoformat()


@pytest_asyncio.fixture
async def pg(monkeypatch):
    """Fresh schema, connected db_manager, torn down afterwards."""
    parsed = urlparse(TEST_DSN)
    dbname = (parsed.path or "/").lstrip("/")
    assert "test" in dbname, "TEST_DATABASE_URL must point at a disposable database (name contains 'test')"

    raw = await asyncpg.connect(TEST_DSN)
    try:
        await raw.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
    finally:
        await raw.close()

    monkeypatch.setenv("DATABASE_URL", TEST_DSN)
    db_manager.allow_ephemeral_publish_audit = False
    await db_manager.connect()
    assert db_manager.is_connected, f"could not connect to PostgreSQL: {db_manager.last_error}"
    try:
        yield db_manager
    finally:
        await db_manager.disconnect()
        db_manager.is_connected = False
        db_manager.pool = None
        db_manager.allow_ephemeral_publish_audit = False


def _native(event_id: str, title: str = "Tapahtuma", deleted: bool = False) -> NativeEventRecord:
    now = _now()
    return NativeEventRecord(
        tenant_id=LONG_COLLECTION,
        event_id=event_id,
        data={"title": title, "start_time": _iso(now + timedelta(days=1))},
        created_by="tester",
        created_at=_iso(now),
        updated_at=_iso(now),
        deleted=deleted,
    )


def _override(event_id: str, target_id: str = "linked") -> EventTargetOverride:
    return EventTargetOverride(
        tenant_id=LONG_COLLECTION,
        event_id=event_id,
        target_id=target_id,
        included=True,
        publish_state="published",
        title_override="Otsikko",
        target_categories=["musiikki"],
        extra_fields={"k": "v"},
        updated_by="tester",
    )


def _log(event_id: str, status: str = "success", tenant_id: str = LONG_COLLECTION) -> PublishLogEntry:
    now = _now()
    return PublishLogEntry(
        id=f"log-{uuid.uuid4().hex}",
        tenant_id=tenant_id,
        event_id=event_id,
        target_id="linked",
        action="publish",
        status=status,
        external_event_id="ext-1",
        external_url="https://example.invalid/e/1",
        response_status=200,
        payload_snapshot={"title": "Otsikko"},
        triggered_by="tester",
        created_at=_iso(now),
        completed_at=_iso(now + timedelta(seconds=1)),
    )


@pytest.mark.asyncio
async def test_schema_init_creates_tables_on_fresh_db(pg):
    async with pg.pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public';"
        )
    names = {r["table_name"] for r in rows}
    for table in (
        "katrina_tenants",
        "katrina_events_cache",
        "sieve_publish_targets",
        "sieve_event_overrides",
        "sieve_publish_logs",
        "sieve_media_assets",
        "sieve_user_service_credentials",
        "sieve_native_events",
    ):
        assert table in names, f"missing table {table}"


@pytest.mark.asyncio
async def test_schema_init_is_idempotent(pg):
    # A second run over an already-migrated schema must not fail or change data.
    await pg._create_tables()
    await pg._create_tables()
    rec = _native("sieve-idem")
    await pg.upsert_native_event(rec)
    await pg._create_tables()
    assert (await pg.get_native_event(LONG_COLLECTION, "sieve-idem")) is not None


@pytest.mark.asyncio
async def test_native_events_upsert_get_list_soft_delete_clear(pg):
    rec = _native("sieve-aaa", title="Ensimmäinen")
    await pg.upsert_native_event(rec)

    got = await pg.get_native_event(LONG_COLLECTION, "sieve-aaa")
    assert got is not None
    assert got.tenant_id == LONG_COLLECTION
    assert got.data["title"] == "Ensimmäinen"
    assert got.deleted is False

    # Upsert on the same key updates the row in place.
    rec2 = rec.model_copy(update={"data": {**rec.data, "title": "Muokattu"}})
    await pg.upsert_native_event(rec2)
    listed = await pg.list_native_events(LONG_COLLECTION)
    assert [r.event_id for r in listed] == ["sieve-aaa"]
    assert listed[0].data["title"] == "Muokattu"

    # Another collection never sees these rows.
    assert await pg.list_native_events("riihimaen-seurakunta/muu") == []

    # Soft delete keeps the row but hides it from list.
    assert await pg.soft_delete_native_event(LONG_COLLECTION, "sieve-aaa") is True
    assert await pg.list_native_events(LONG_COLLECTION) == []
    tomb = await pg.get_native_event(LONG_COLLECTION, "sieve-aaa")
    assert tomb is not None and tomb.deleted is True
    assert await pg.soft_delete_native_event(LONG_COLLECTION, "sieve-missing") is False

    # Clearing the cache drops cached imports only; native rows survive.
    await pg.upsert_native_event(_native("sieve-bbb"))
    await pg.clear_events(LONG_COLLECTION)
    assert [r.event_id for r in await pg.list_native_events(LONG_COLLECTION)] == ["sieve-bbb"]


@pytest.mark.asyncio
async def test_event_overrides_with_long_keys(pg):
    ov = _override(LONG_EVENT_ID)
    saved = await pg.upsert_override(ov)
    assert saved.publish_state == "published"

    fetched = await pg.get_override(LONG_COLLECTION, LONG_EVENT_ID, "linked")
    assert fetched is not None
    assert fetched.event_id == LONG_EVENT_ID
    assert fetched.target_categories == ["musiikki"]
    assert fetched.extra_fields == {"k": "v"}

    # Second upsert updates the same row (primary key is tenant, event, target).
    await pg.upsert_override(ov.model_copy(update={"title_override": "Uusi"}))
    assert (await pg.get_override(LONG_COLLECTION, LONG_EVENT_ID, "linked")).title_override == "Uusi"
    assert len(await pg.list_overrides_for_event(LONG_COLLECTION, LONG_EVENT_ID)) == 1
    assert len(await pg.list_overrides_for_tenant(LONG_COLLECTION)) == 1

    assert await pg.delete_override(LONG_COLLECTION, LONG_EVENT_ID, "linked") is True
    assert await pg.get_override(LONG_COLLECTION, LONG_EVENT_ID, "linked") is None


@pytest.mark.asyncio
async def test_publish_logs_with_long_collection_key_and_event_id(pg):
    entry = _log(LONG_EVENT_ID)
    await pg.add_publish_log(entry, require_durable=True)

    # Upsert by id: re-adding the same entry replaces it instead of duplicating.
    await pg.add_publish_log(entry.model_copy(update={"status": "failed", "error_message": "boom"}))

    by_event = await pg.list_publish_logs(LONG_COLLECTION, event_id=LONG_EVENT_ID)
    assert len(by_event) == 1
    assert by_event[0].status == "failed"
    assert by_event[0].error_message == "boom"
    assert by_event[0].payload_snapshot == {"title": "Otsikko"}
    assert by_event[0].tenant_id == LONG_COLLECTION

    by_status = await pg.list_publish_logs(LONG_COLLECTION, status="success")
    assert by_status == []


@pytest.mark.asyncio
async def test_publish_logs_filter_by_event_key_prefix_before_limit(pg):
    """Collection filtering happens in SQL, so a busy other collection cannot push this one out of the page."""
    own_prefix = "kt|"
    for i in range(5):
        await pg.add_publish_log(_log(f"{own_prefix}own-{i}"))
    for i in range(20):
        await pg.add_publish_log(_log(f"sieve|other-{i}"))
    for i in range(3):
        await pg.add_publish_log(_log(f"raw-default-{i}"))

    own = await pg.list_publish_logs(LONG_COLLECTION, event_key_prefix=own_prefix, limit=3)
    assert len(own) == 3
    assert all(lg.event_id.startswith(own_prefix) for lg in own)

    default = await pg.list_publish_logs(
        LONG_COLLECTION,
        exclude_event_key_prefixes=[own_prefix, "sieve|"],
        limit=10,
    )
    assert sorted(lg.event_id for lg in default) == sorted(f"raw-default-{i}" for i in range(3))


@pytest.mark.asyncio
async def test_migration_widens_legacy_tenant_columns(pg):
    """Databases created before the widening (VARCHAR(64)) are upgraded by the idempotent migration."""
    tables = ["sieve_publish_targets", "sieve_event_overrides", "sieve_publish_logs", "sieve_media_assets"]
    async with pg.pool.acquire() as conn:
        for table in tables:
            await conn.execute(f"ALTER TABLE {table} ALTER COLUMN tenant_id TYPE VARCHAR(64);")
    await pg._create_tables()
    async with pg.pool.acquire() as conn:
        for table in tables:
            width = await conn.fetchval(
                "SELECT character_maximum_length FROM information_schema.columns "
                "WHERE table_name = $1 AND column_name = 'tenant_id';",
                table,
            )
            assert width == 160, table
    await pg.add_publish_log(_log(LONG_EVENT_ID))
    assert len(await pg.list_publish_logs(LONG_COLLECTION)) == 1
