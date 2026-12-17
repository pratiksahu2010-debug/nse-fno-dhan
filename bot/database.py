from psycopg_pool import ConnectionPool
import json
from urllib.parse import urlsplit
from psycopg.conninfo import conninfo_to_dict


def normalize_database_url(value):
    """Normalize PostgreSQL URLs and preserve valid libpq keyword DSNs."""
    dsn = str(value or "").strip()
    while len(dsn) >= 2 and dsn[0] == dsn[-1] and dsn[0] in {"'", '"'}:
        dsn = dsn[1:-1].strip()
    if dsn.startswith("postgres://"):
        dsn = "postgresql://" + dsn[len("postgres://"):]
    if not dsn:
        raise ValueError("DATABASE_URL is required")

    if "://" not in dsn:
        # Existing callers/tests may supply a libpq conninfo string (for
        # example make_conninfo(...)); validate it without echoing credentials.
        try:
            options = conninfo_to_dict(dsn)
            if not (options.get("dbname") or options.get("service")):
                raise ValueError
        except Exception:
            raise ValueError(
                "DATABASE_URL must be a valid PostgreSQL URL or libpq connection string"
            ) from None
        return dsn

    try:
        parsed = urlsplit(dsn)
        valid = (
            parsed.scheme in {"postgres", "postgresql"}
            and bool(parsed.hostname)
            and bool(parsed.path.strip("/"))
        )
        _ = parsed.port
    except ValueError:
        valid = False
    if not valid:
        raise ValueError(
            "DATABASE_URL must be a valid PostgreSQL URL; remove surrounding quotes "
            "and use the complete Neon connection string"
        )
    return dsn


class Store:
    def __init__(self, dsn):
        dsn = normalize_database_url(dsn)
        self.pool = ConnectionPool(
            dsn, min_size=1, max_size=4, open=True,
            kwargs={"autocommit": True, "connect_timeout": 10},
        )

    def initialize(self):
        with self.pool.connection() as c:
            with c.transaction():
                c.execute("""CREATE TABLE IF NOT EXISTS bot_signals(
                    id BIGSERIAL PRIMARY KEY, signal_key TEXT UNIQUE NOT NULL,
                    symbol TEXT NOT NULL, engine TEXT NOT NULL, direction TEXT NOT NULL,
                    score INT NOT NULL, payload JSONB NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
                c.execute("""CREATE INDEX IF NOT EXISTS idx_signals_symbol_time
                    ON bot_signals(symbol, created_at DESC)""")
                c.execute("""CREATE TABLE IF NOT EXISTS bot_setups(
                    setup_key TEXT PRIMARY KEY, symbol TEXT NOT NULL, engine TEXT NOT NULL,
                    status TEXT NOT NULL, payload JSONB NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
                c.execute("""CREATE TABLE IF NOT EXISTS fyers_auth(
                    id SMALLINT PRIMARY KEY CHECK (id = 1),
                    access_token TEXT NOT NULL, expires_at TIMESTAMPTZ NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
                c.execute("""CREATE TABLE IF NOT EXISTS dhan_auth(
                    id SMALLINT PRIMARY KEY CHECK (id = 1),
                    access_token TEXT NOT NULL, expires_at TIMESTAMPTZ NOT NULL,
                    data_valid_until TIMESTAMPTZ,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
                c.execute("""CREATE TABLE IF NOT EXISTS kotak_auth(
                    id SMALLINT PRIMARY KEY CHECK (id = 1),
                    access_token TEXT NOT NULL, expires_at TIMESTAMPTZ NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
                c.execute("ALTER TABLE dhan_auth ADD COLUMN IF NOT EXISTS data_valid_until TIMESTAMPTZ")
                c.execute("""CREATE TABLE IF NOT EXISTS scanner_leases(
                    lease_name TEXT PRIMARY KEY, owner_id TEXT NOT NULL,
                    expires_at TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())""")

                # Upgrade both current and historical lease schemas. Older deployments
                # used lease_key as a NOT NULL/PRIMARY KEY column; newer code uses
                # lease_name. Keep both columns populated for backward compatibility.
                c.execute("ALTER TABLE scanner_leases ADD COLUMN IF NOT EXISTS lease_key TEXT")
                c.execute("ALTER TABLE scanner_leases ADD COLUMN IF NOT EXISTS owner_token TEXT")
                c.execute("ALTER TABLE scanner_leases ADD COLUMN IF NOT EXISTS lease_until TIMESTAMPTZ")
                c.execute("ALTER TABLE scanner_leases ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ")
                c.execute("ALTER TABLE scanner_leases ADD COLUMN IF NOT EXISTS lease_name TEXT")
                c.execute("ALTER TABLE scanner_leases ADD COLUMN IF NOT EXISTS owner_id TEXT")
                c.execute("ALTER TABLE scanner_leases ADD COLUMN IF NOT EXISTS expires_at TIMESTAMPTZ")
                c.execute("ALTER TABLE scanner_leases ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ")

                # Migrate only rows that still have an incomplete legacy schema.
                # initialize() is also called by web endpoints, so an unconditional
                # rewrite here would revoke a live scanner lease on /auth/status,
                # /ready, or any other request that opens the store.
                legacy_row = """lease_key IS NULL OR lease_until IS NULL
                    OR lease_expires_at IS NULL OR lease_name IS NULL
                    OR owner_id IS NULL OR expires_at IS NULL"""
                c.execute(f"""DELETE FROM scanner_leases
                    WHERE EXISTS (SELECT 1 FROM scanner_leases WHERE {legacy_row})
                      AND ctid NOT IN (
                          SELECT ctid FROM scanner_leases
                          ORDER BY COALESCE(updated_at, '-infinity'::timestamptz) DESC,
                                   COALESCE(expires_at, '-infinity'::timestamptz) DESC,
                                   ctid DESC
                          LIMIT 1
                      )""")
                c.execute(f"""UPDATE scanner_leases SET
                    lease_key='market-scanner',
                    lease_until=now() - interval '1 second',
                    lease_expires_at=now() - interval '1 second',
                    lease_name='market-scanner',
                    owner_id='legacy-migrated',
                    expires_at=now() - interval '1 second',
                    updated_at=now()
                    WHERE {legacy_row}""")
                c.execute("ALTER TABLE scanner_leases ALTER COLUMN lease_key SET NOT NULL")
                # owner_token belonged to an older lease implementation and is not
                # used by this scanner. Keep the column, but do not require it.
                c.execute("ALTER TABLE scanner_leases ALTER COLUMN owner_token DROP NOT NULL")
                c.execute("UPDATE scanner_leases SET owner_token=NULL")
                c.execute("ALTER TABLE scanner_leases ALTER COLUMN lease_until SET NOT NULL")
                c.execute("ALTER TABLE scanner_leases ALTER COLUMN lease_expires_at SET NOT NULL")
                c.execute("ALTER TABLE scanner_leases ALTER COLUMN lease_name SET NOT NULL")
                c.execute("ALTER TABLE scanner_leases ALTER COLUMN owner_id SET NOT NULL")
                c.execute("ALTER TABLE scanner_leases ALTER COLUMN expires_at SET NOT NULL")
                c.execute("""CREATE UNIQUE INDEX IF NOT EXISTS idx_scanner_leases_key
                    ON scanner_leases(lease_key)""")
                c.execute("""CREATE UNIQUE INDEX IF NOT EXISTS idx_scanner_leases_name
                    ON scanner_leases(lease_name)""")

                c.execute("""CREATE TABLE IF NOT EXISTS bot_outbox(
                    id BIGSERIAL PRIMARY KEY, signal_key TEXT UNIQUE NOT NULL,
                    payload JSONB NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
                    attempts INT NOT NULL DEFAULT 0, next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    last_error TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(), sent_at TIMESTAMPTZ)""")
                c.execute("CREATE INDEX IF NOT EXISTS idx_outbox_pending ON bot_outbox(status, next_attempt_at)")
                c.execute("""CREATE TABLE IF NOT EXISTS fyers_symbol_master_cache(
                    cache_key TEXT PRIMARY KEY, payload JSONB NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
                c.execute("""CREATE TABLE IF NOT EXISTS bot_universe(
                    trading_date DATE NOT NULL, symbol TEXT NOT NULL,
                    instrument_id TEXT NOT NULL,
                    selection_type TEXT NOT NULL CHECK (selection_type IN ('fixed','dynamic')),
                    validated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    PRIMARY KEY (trading_date, symbol))""")
                c.execute("""CREATE TABLE IF NOT EXISTS bot_rate_limits(
                    scope TEXT PRIMARY KEY, code TEXT NOT NULL, strikes INT NOT NULL,
                    blocked_until TIMESTAMPTZ NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now())""")

    def save_dhan_access_token(self, token, expires_at, data_valid_until):
        with self.pool.connection() as c:
            c.execute("""INSERT INTO dhan_auth(id, access_token, expires_at, data_valid_until, updated_at)
                VALUES (1, %s, %s, %s, now())
                ON CONFLICT (id) DO UPDATE SET access_token=EXCLUDED.access_token,
                expires_at=EXCLUDED.expires_at, data_valid_until=EXCLUDED.data_valid_until,
                updated_at=now()""", (token, expires_at, data_valid_until))

    def get_dhan_access_token(self):
        with self.pool.connection() as c:
            row = c.execute("""SELECT access_token FROM dhan_auth
                WHERE id=1 AND expires_at > now() + interval '30 seconds'
                AND data_valid_until > now() + interval '30 seconds'""").fetchone()
        return row[0] if row else None

    def dhan_token_health(self):
        """Return token and Data API validity without returning the token."""
        with self.pool.connection() as c:
            return c.execute("""SELECT expires_at, updated_at, expires_at > now(),
                data_valid_until, data_valid_until > now()
                FROM dhan_auth WHERE id=1""").fetchone()

    def save_kotak_access_token(self, token, expires_at):
        with self.pool.connection() as c:
            c.execute("""INSERT INTO kotak_auth(id, access_token, expires_at, updated_at)
                VALUES (1, %s, %s, now())
                ON CONFLICT (id) DO UPDATE SET access_token=EXCLUDED.access_token,
                expires_at=EXCLUDED.expires_at, updated_at=now()""", (token, expires_at))

    def get_kotak_access_token(self):
        with self.pool.connection() as c:
            row = c.execute("""SELECT access_token FROM kotak_auth
                WHERE id=1 AND expires_at > now() + interval '30 seconds'""").fetchone()
        return row[0] if row else None

    def kotak_token_status(self):
        with self.pool.connection() as c:
            return c.execute("""SELECT expires_at, updated_at FROM kotak_auth
                WHERE id=1 AND expires_at > now()""").fetchone()

    def save_fyers_access_token(self, token, expires_at):
        with self.pool.connection() as c:
            c.execute("""INSERT INTO fyers_auth(id, access_token, expires_at, updated_at)
                VALUES (1, %s, %s, now())
                ON CONFLICT (id) DO UPDATE SET access_token=EXCLUDED.access_token,
                expires_at=EXCLUDED.expires_at, updated_at=now()""", (token, expires_at))

    def get_fyers_access_token(self):
        with self.pool.connection() as c:
            row = c.execute("""SELECT access_token FROM fyers_auth
                WHERE id=1 AND expires_at > now() + interval '30 seconds'""").fetchone()
        return row[0] if row else None

    def fyers_token_status(self):
        with self.pool.connection() as c:
            return c.execute("""SELECT expires_at, updated_at FROM fyers_auth
                WHERE id=1 AND expires_at > now()""").fetchone()

    def fyers_token_health(self):
        """Return token expiry and validity without ever returning the token itself."""
        with self.pool.connection() as c:
            return c.execute("""SELECT expires_at, updated_at, expires_at > now()
                FROM fyers_auth WHERE id=1""").fetchone()

    def acquire_scanner_lease(self, owner_id, ttl_seconds=90):
        if not owner_id or int(ttl_seconds) < 15:
            raise ValueError("owner_id is required and lease TTL must be at least 15 seconds")
        with self.pool.connection() as c:
            row = c.execute("""INSERT INTO scanner_leases
                (lease_key, lease_until, lease_expires_at, lease_name, owner_id, expires_at, updated_at)
                VALUES ('market-scanner', now() + (%s * interval '1 second'),
                    now() + (%s * interval '1 second'), 'market-scanner', %s,
                    now() + (%s * interval '1 second'), now())
                ON CONFLICT (lease_name) DO UPDATE SET
                    lease_until=EXCLUDED.lease_until,
                    lease_expires_at=EXCLUDED.lease_expires_at,
                    owner_id=EXCLUDED.owner_id, expires_at=EXCLUDED.expires_at, updated_at=now()
                WHERE scanner_leases.expires_at < now()
                   OR scanner_leases.owner_id=EXCLUDED.owner_id
                RETURNING owner_id""", (
                    int(ttl_seconds), int(ttl_seconds), owner_id, int(ttl_seconds)
                )).fetchone()
        return bool(row and row[0] == owner_id)

    def heartbeat_scanner_lease(self, owner_id, ttl_seconds=90):
        with self.pool.connection() as c:
            row = c.execute("""UPDATE scanner_leases
                SET lease_until=now() + (%s * interval '1 second'),
                    lease_expires_at=now() + (%s * interval '1 second'),
                    expires_at=now() + (%s * interval '1 second'), updated_at=now()
                WHERE lease_name='market-scanner' AND owner_id=%s AND expires_at > now()
                RETURNING owner_id""", (int(ttl_seconds), int(ttl_seconds),
                                         int(ttl_seconds), owner_id)).fetchone()
        return bool(row)

    def scanner_lease_active(self):
        with self.pool.connection() as c:
            row = c.execute("""SELECT 1 FROM scanner_leases
                WHERE lease_name='market-scanner' AND expires_at > now()""").fetchone()
        return bool(row)

    def release_scanner_lease(self, owner_id):
        with self.pool.connection() as c:
            c.execute("DELETE FROM scanner_leases WHERE lease_name='market-scanner' AND owner_id=%s",
                      (owner_id,))

    def load_setups_for_symbol(self, engine, symbol):
        with self.pool.connection() as c:
            rows = c.execute("""SELECT payload FROM bot_setups
                WHERE engine=%s AND symbol=%s AND status='ACTIVE'""",
                (engine, symbol)).fetchall()
        result = []
        for (payload,) in rows:
            if isinstance(payload, str):
                payload = json.loads(payload)
            if isinstance(payload, dict):
                result.append(payload)
        return result

    def save_setups_for_symbol(self, engine, symbol, setups):
        with self.pool.connection() as c:
            with c.transaction():
                c.execute("DELETE FROM bot_setups WHERE engine=%s AND symbol=%s",
                          (engine, symbol))
                for setup in setups:
                    level_name = str(setup["level_name"])
                    direction = str(setup["direction"])
                    key = f"{engine}:{symbol}:{level_name}:{direction}"
                    c.execute("""INSERT INTO bot_setups
                        (setup_key,symbol,engine,status,payload,updated_at)
                        VALUES(%s,%s,%s,'ACTIVE',%s::jsonb,now())
                        ON CONFLICT(setup_key) DO UPDATE SET
                        status='ACTIVE',payload=EXCLUDED.payload,updated_at=now()""",
                        (key, symbol, engine, json.dumps(setup, default=str)))

    def save_signal_and_enqueue(self, key, signal, enqueue=True):
        payload = json.dumps(signal, default=str)
        with self.pool.connection() as c:
            with c.transaction():
                row = c.execute("""INSERT INTO bot_signals
                    (signal_key,symbol,engine,direction,score,payload)
                    VALUES(%s,%s,%s,%s,%s,%s::jsonb)
                    ON CONFLICT(signal_key) DO NOTHING RETURNING id""",
                    (key, signal["symbol"], signal["engine"], signal["direction"],
                     int(signal["score"]), payload)).fetchone()
                if not row:
                    return False
                if enqueue:
                    c.execute("""INSERT INTO bot_outbox(signal_key,payload)
                        VALUES(%s,%s::jsonb) ON CONFLICT(signal_key) DO NOTHING""",
                        (key, payload))
        return True

    def claim_outbox(self):
        with self.pool.connection() as c:
            with c.transaction():
                # Never deliver an old trading signal after a restart or outage.
                c.execute("""UPDATE bot_outbox SET status='expired',
                    last_error='signal expired before delivery', updated_at=now()
                    WHERE status IN ('pending','sending')
                      AND created_at < now() - interval '15 minutes'""")
                c.execute("""UPDATE bot_outbox SET status='pending', updated_at=now()
                    WHERE status='sending' AND updated_at < now() - interval '5 minutes'
                      AND created_at >= now() - interval '15 minutes'""")
                row = c.execute("""SELECT id,payload,attempts FROM bot_outbox
                    WHERE status='pending' AND next_attempt_at <= now()
                    ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED""").fetchone()
                if not row:
                    return None
                c.execute("""UPDATE bot_outbox SET status='sending', attempts=attempts+1,
                    updated_at=now() WHERE id=%s""", (row[0],))
                payload = row[1]
                if isinstance(payload, str):
                    payload = json.loads(payload)
                return {"id": row[0], "payload": payload, "attempts": int(row[2]) + 1}

    def mark_outbox_sent(self, outbox_id):
        with self.pool.connection() as c:
            c.execute("""UPDATE bot_outbox SET status='sent', sent_at=now(),
                updated_at=now(), last_error=NULL WHERE id=%s""", (outbox_id,))

    def retry_outbox(self, outbox_id, attempts, error):
        delay = min(300, 5 * (2 ** min(max(int(attempts) - 1, 0), 6)))
        with self.pool.connection() as c:
            c.execute("""UPDATE bot_outbox SET status='pending',
                next_attempt_at=now() + (%s * interval '1 second'),
                last_error=%s, updated_at=now() WHERE id=%s""",
                (delay, str(error)[:500], outbox_id))

    def close(self):
        self.pool.close()

    def save_symbol_master_cache(self, eligible, cm_tickers):
        payload = json.dumps({"eligible": eligible, "cm_tickers": list(cm_tickers)})
        with self.pool.connection() as c:
            c.execute("""INSERT INTO fyers_symbol_master_cache(cache_key,payload,updated_at)
                VALUES('nse_fo_cm',%s::jsonb,now())
                ON CONFLICT(cache_key) DO UPDATE SET
                payload=EXCLUDED.payload,updated_at=now()""", (payload,))

    def get_symbol_master_cache(self, max_age_hours=168):
        with self.pool.connection() as c:
            row = c.execute("""SELECT payload,
                EXTRACT(EPOCH FROM (now()-updated_at))/3600.0
                FROM fyers_symbol_master_cache
                WHERE cache_key='nse_fo_cm'
                  AND updated_at > now()-(%s * interval '1 hour')""",
                (int(max_age_hours),)).fetchone()
        if not row:
            return None
        payload = row[0]
        if isinstance(payload, str):
            payload = json.loads(payload)
        return {"eligible": payload["eligible"],
                "cm_tickers": payload["cm_tickers"],
                "age_hours": round(float(row[1]), 2)}

    def save_master_cache(self, cache_key, payload):
        with self.pool.connection() as c:
            c.execute("""INSERT INTO fyers_symbol_master_cache(cache_key,payload,updated_at)
                VALUES(%s,%s::jsonb,now())
                ON CONFLICT(cache_key) DO UPDATE SET
                payload=EXCLUDED.payload,updated_at=now()""", (cache_key, json.dumps(payload)))

    def get_master_cache(self, cache_key):
        """Return (payload, updated_at) or None."""
        with self.pool.connection() as c:
            row = c.execute("""SELECT payload, updated_at FROM fyers_symbol_master_cache
                WHERE cache_key=%s""", (cache_key,)).fetchone()
        if not row:
            return None
        payload = json.loads(row[0]) if isinstance(row[0], str) else row[0]
        return payload, row[1]

    def save_universe(self, trading_date, rows):
        """Atomically replace one trading date's universe; other dates are untouched."""
        with self.pool.connection() as c:
            with c.transaction():
                c.execute("DELETE FROM bot_universe WHERE trading_date=%s", (trading_date,))
                for row in rows:
                    c.execute("""INSERT INTO bot_universe
                        (trading_date,symbol,instrument_id,selection_type,validated_at)
                        VALUES(%s,%s,%s,%s,now())""",
                        (trading_date, row["symbol"], row["instrument_id"], row["selection_type"]))

    def load_universe(self, trading_date):
        with self.pool.connection() as c:
            rows = c.execute("""SELECT symbol, instrument_id, selection_type, validated_at
                FROM bot_universe WHERE trading_date=%s
                ORDER BY selection_type DESC, symbol""", (trading_date,)).fetchall()
        return [{"symbol": r[0], "instrument_id": r[1], "selection_type": r[2],
                 "validated_at": r[3]} for r in rows]

    def load_rate_limits(self):
        with self.pool.connection() as c:
            rows = c.execute("""SELECT scope, code, strikes, EXTRACT(EPOCH FROM blocked_until)
                FROM bot_rate_limits WHERE updated_at > now() - interval '12 hours'
                   OR blocked_until > now()""").fetchall()
        return {r[0]: {"code": r[1], "strikes": int(r[2]), "until": float(r[3])} for r in rows}

    def save_rate_limit(self, scope, code, strikes, until_epoch):
        with self.pool.connection() as c:
            c.execute("""INSERT INTO bot_rate_limits(scope,code,strikes,blocked_until,updated_at)
                VALUES(%s,%s,%s,to_timestamp(%s),now())
                ON CONFLICT(scope) DO UPDATE SET code=EXCLUDED.code, strikes=EXCLUDED.strikes,
                blocked_until=EXCLUDED.blocked_until, updated_at=now()""",
                (scope, code, int(strikes), float(until_epoch)))

    def clear_rate_limit(self, scope):
        with self.pool.connection() as c:
            c.execute("DELETE FROM bot_rate_limits WHERE scope=%s", (scope,))

    def outbox_summary(self):
        with self.pool.connection() as c:
            counts = c.execute("SELECT status, count(*) FROM bot_outbox GROUP BY status").fetchall()
            sent = c.execute("SELECT max(sent_at) FROM bot_outbox").fetchone()
            err = c.execute("""SELECT last_error, updated_at FROM bot_outbox
                WHERE last_error IS NOT NULL ORDER BY updated_at DESC LIMIT 1""").fetchone()
            signal = c.execute("SELECT max(created_at) FROM bot_signals").fetchone()
        iso = lambda v: v.isoformat() if v else None
        return {"counts": {s: int(n) for s, n in counts},
                "last_sent_at": iso(sent[0]),
                "last_error": err[0] if err else None,
                "last_error_at": iso(err[1]) if err else None,
                "last_signal_persisted_at": iso(signal[0])}
