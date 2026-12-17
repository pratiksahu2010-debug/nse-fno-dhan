# NSE F&O Kotak Neo Liquidity Signal Bot

Signal-only NSE F&O scanner using Kotak Neo Trade API v3. It does not place, modify, or cancel broker orders.

## Safety and production invariants

- `DRY_RUN=true` and `ENABLE_TELEGRAM_ALERTS=true` for the existing Telegram alert workflow.
- No broker order API calls are part of the scanner.
- Existing strategy engines, thresholds, signal persistence, Telegram outbox, and risk logic are retained.
- Universe remains exactly 60 fixed instruments (58 configured F&O stocks + NIFTY and BANKNIFTY) plus 40 dynamic F&O stocks ranked by current cash-market turnover.
- Feed health requires real mapped Kotak SFeed updates using the exchange-provided update timestamp. Dropped queue messages fail closed.
- Historical candles are normalized to the existing internal OHLCV format; incomplete current 5-minute bars are excluded.
- Existing PostgreSQL data is preserved. The migration adds only a `kotak_auth` token table; it does not reset or truncate signal, setup, outbox, universe, lease, or historical tables.
- `/ping` returns an empty HTTP 204 response.

## Kotak Neo credentials

Create an application in Kotak Neo → More → Trade API → Generate application to obtain the Consumer Key. Register TOTP once in the API dashboard and save the Base32 setup secret shown with the QR code. The secret is not the six-digit code and is not the Consumer Key.

Configure these Render environment variables:

- `KOTAK_CONSUMER_KEY`
- `KOTAK_MOBILE_NUMBER` (include country code, e.g. +91)
- `KOTAK_UCC`
- `KOTAK_MPIN`
- `KOTAK_TOTP_SECRET` (Base32 authenticator setup secret)
- `KOTAK_SUBSCRIPTION_LIMIT=100`
- `DRY_RUN=true`
- `ENABLE_TELEGRAM_ALERTS=true`

The scanner generates the current six-digit TOTP from the setup secret, calls `totp_login()`, then validates with MPIN using `totp_validate()`. Never commit credentials or paste them into chat.

## Kotak market-data integration

The integration uses the official `kotakneoapi==3.0.13` SDK:

- SFeed async WebSocket with batched equity subscriptions and the dedicated typed index subscription for NIFTY and BANKNIFTY.
- Kotak NSE cash and F&O scrip-master CSVs for current instrument tokens, symbols, expiry dates and official lot sizes.
- Kotak historical data for 5-minute and daily candles.
- Kotak expiries and option-chain APIs, followed by live quote/depth checks for option bid/ask spread, volume and open-interest filters.
- Kotak SDK SFeed reconnects and re-subscribes; scanner still enforces freshness, unexpected-symbol and dropped-message checks before evaluating signals.

## Endpoints

- `/ping` — empty 204 keepalive
- `/health` — diagnostics
- `/status` — concise health status
- `/diagnostics` — feed, universe, candle, rejection and Telegram details
- `/ready` — readiness gate
- `/login` — Kotak credential configuration status
- `/auth/status` — Kotak session status

## Deployment

Use the existing Render web service and existing PostgreSQL/Neon database. Do not create a replacement Render service or reset the database. Add the five Kotak credentials directly in the existing Render service's Environment page, then deploy the reviewed migration branch after CI and smoke tests pass.

API reference audit and implementation notes: [KOTAK_API_REFERENCE.md](KOTAK_API_REFERENCE.md)\n\nOfficial SDK and documentation: https://github.com/Kotak-Neo/kotak-neo-python

## Render Free market-hours wake-up

The repository includes `.github/workflows/render-market-hours-keepalive.yml`. GitHub Actions calls the existing empty `/ping` endpoint every five minutes on weekdays from 09:00 to 15:40 India time (UTC schedule), waking the embedded scanner before the NSE session and keeping the Render Free web service active during market hours. The endpoint returns HTTP 204 and sends no Telegram message. GitHub scheduled workflows can be delayed or disabled by GitHub inactivity policies; this is a best-effort Free-plan workaround, not an always-on guarantee. For reliable unattended operation, use an always-on Render instance or a dedicated background worker and retain the database lease as the single-scanner guard.
