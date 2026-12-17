CREATE TABLE IF NOT EXISTS bot_signals(
 id BIGSERIAL PRIMARY KEY, signal_key TEXT UNIQUE NOT NULL,
 symbol TEXT NOT NULL, engine TEXT NOT NULL, direction TEXT NOT NULL,
 score INT NOT NULL, payload JSONB NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS idx_signals_symbol_time ON bot_signals(symbol,created_at DESC);

CREATE TABLE IF NOT EXISTS bot_setups(
 setup_key TEXT PRIMARY KEY, symbol TEXT NOT NULL, engine TEXT NOT NULL,
 status TEXT NOT NULL, payload JSONB NOT NULL,
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now());

CREATE TABLE IF NOT EXISTS fyers_auth(
 id SMALLINT PRIMARY KEY CHECK (id = 1), access_token TEXT NOT NULL,
 expires_at TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now());

CREATE TABLE IF NOT EXISTS scanner_leases(
 lease_name TEXT PRIMARY KEY, owner_id TEXT NOT NULL,
 expires_at TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now());

CREATE TABLE IF NOT EXISTS bot_outbox(
 id BIGSERIAL PRIMARY KEY, signal_key TEXT UNIQUE NOT NULL,
 payload JSONB NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
 attempts INT NOT NULL DEFAULT 0, next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 last_error TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(), sent_at TIMESTAMPTZ);

CREATE INDEX IF NOT EXISTS idx_outbox_pending ON bot_outbox(status,next_attempt_at);
