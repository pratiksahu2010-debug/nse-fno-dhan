import os
import uuid

import pytest
import psycopg
from psycopg.conninfo import make_conninfo
from psycopg import sql

from bot.database import Store


@pytest.mark.parametrize(
    "legacy_ddl,legacy_insert",
    [
        (
            """CREATE TABLE scanner_leases (
                lease_key TEXT PRIMARY KEY,
                owner_token TEXT NOT NULL,
                lease_until TIMESTAMPTZ NOT NULL,
                lease_expires_at TIMESTAMPTZ NOT NULL,
                owner_id TEXT NOT NULL,
                expires_at TIMESTAMPTZ NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )""",
            """INSERT INTO scanner_leases
               (lease_key, owner_token, lease_until, lease_expires_at, owner_id, expires_at)
               VALUES ('old-a', 'old-token-a', now() + interval '1 hour',
                       now() + interval '1 hour', 'old-owner-a', now() + interval '1 hour'),
                      ('old-b', 'old-token-b', now() + interval '2 hours',
                       now() + interval '2 hours', 'old-owner-b', now() + interval '2 hours')""",
        ),
        (
            """CREATE TABLE scanner_leases (
                owner_id TEXT PRIMARY KEY,
                expires_at TIMESTAMPTZ NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )""",
            """INSERT INTO scanner_leases(owner_id, expires_at)
               VALUES ('old-owner', now() + interval '1 hour')""",
        ),
        (
            """CREATE TABLE scanner_leases (
                lease_key TEXT PRIMARY KEY
            )""",
            """INSERT INTO scanner_leases(lease_key) VALUES ('legacy-key')""",
        ),
    ],
)
def test_scanner_lease_migration_supports_legacy_schemas(legacy_ddl, legacy_insert):
    base_dsn = os.getenv("TEST_DATABASE_URL")
    if not base_dsn:
        pytest.skip("TEST_DATABASE_URL is only configured in CI")
    schema = "lease_migration_" + uuid.uuid4().hex
    store = None
    try:
        with psycopg.connect(base_dsn, autocommit=True) as conn:
            conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        test_dsn = make_conninfo(base_dsn, options=f"-c search_path={schema}")
        with psycopg.connect(test_dsn, autocommit=True) as conn:
            conn.execute(legacy_ddl)
            conn.execute(legacy_insert)

        store = Store(test_dsn)
        store.initialize()
        with store.pool.connection() as conn:
            rows = conn.execute(
                """SELECT lease_key, lease_name, owner_id, expires_at
                   FROM scanner_leases"""
            ).fetchall()
        assert len(rows) == 1
        assert rows[0][0] == "market-scanner"
        assert rows[0][1] == "market-scanner"
        assert rows[0][2] == "legacy-migrated"
        with store.pool.connection() as conn:
            compatibility = conn.execute(
                "SELECT owner_token IS NULL, lease_until < now(), lease_expires_at < now() FROM scanner_leases"
            ).fetchone()
        assert compatibility == (True, True, True)
        assert not store.scanner_lease_active()

        # Verify the production INSERT path works with the migrated constraints.
        assert store.acquire_scanner_lease("test-owner", ttl_seconds=90)
        with store.pool.connection() as conn:
            assert conn.execute(
                "SELECT lease_until > now(), lease_expires_at > now() FROM scanner_leases"
            ).fetchone() == (True, True)
        assert store.scanner_lease_active()
        assert store.heartbeat_scanner_lease("test-owner", ttl_seconds=90)

        # Re-running initialize (as /auth/status and /ready do) must never
        # rewrite or expire a currently owned production lease.
        store.initialize()
        assert store.scanner_lease_active()
        with store.pool.connection() as conn:
            assert conn.execute(
                "SELECT owner_id, expires_at > now() FROM scanner_leases"
            ).fetchone() == ("test-owner", True)
        assert store.heartbeat_scanner_lease("test-owner", ttl_seconds=90)

        store.release_scanner_lease("test-owner")
        assert not store.scanner_lease_active()

        # Migration remains safe to run after the lease is released.
        store.initialize()
    finally:
        if store is not None:
            store.close()
        with psycopg.connect(base_dsn, autocommit=True) as conn:
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
