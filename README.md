# NSE F&O DhanHQ Liquidity Signal Bot

Signal-only software. **No broker order placement, modification, or cancellation is performed.** Keep `DRY_RUN=true`.

## DhanHQ authentication (automatic daily token generation)

Dhan access tokens are valid for 24 hours. This bot uses Dhan's documented PIN + TOTP token-generation endpoint when the stored token is close to expiry. It does not automate browser login or store a browser session.

1. In Dhan Web, open **My Profile → Get Trading & Data APIs**.
2. Enable TOTP for API authentication and configure an authenticator app.
3. Configure these Render environment variables:
   - `DHAN_CLIENT_ID`
   - `DHAN_PIN` (your 6-digit Dhan PIN)
   - `DHAN_TOTP_SECRET` (the authenticator seed, not a generated 6-digit code)
4. The scanner generates a new 24-hour access token using Dhan's official `POST /app/generateAccessToken` endpoint and verifies the token with `GET /v2/profile`.
5. The generated access token is stored in the existing PostgreSQL database. The bot never logs or returns the token, PIN, TOTP secret, or current TOTP code.

**Security:** Store the PIN and TOTP seed only in Render Environment variables. Do not commit them to GitHub or paste them into chat. Anyone with both can generate access tokens for your account. Use a dedicated authenticator seed for the bot if Dhan permits it.

Official references:
- Authentication: https://docs.dhanhq.co/api/v2/guides/authentication
- Dhan token validity and automation: https://dhan.co/support/platforms/dhanhq-api/what-is-the-maximum-validity-of-an-api-access-token-in-dhan-apis/

## Required Dhan Data API subscription

Live WebSocket market feed, historical candles, quotes and option-chain data require an active Dhan Data API plan. Dhan currently lists the Data API plan at **₹499 + GST per month**, auto-debited every 30 days; confirm current price and renewal terms in Dhan Web before subscribing.

The scanner checks `dataPlan` and `dataValidity` through the Dhan profile API and stores the validity timestamp with the token. If the plan is inactive or expired, it fails closed rather than evaluating incomplete data. Read-only data APIs do not require static-IP whitelisting; static IP is required for order APIs, which this bot does not call.

Official plan details: https://dhan.co/support/platforms/dhanhq-api/what-are-the-available-api-subscription-plans-and-how-can-i-subscribe-to-them/

## Market data and WebSocket

- Uses the official DhanHQ Python SDK (`dhanhq`) and Dhan v2 MarketFeed WebSocket.
- Subscribes in Full mode to retain LTP, cumulative volume, OHLC and available market-depth fields.
- Uses the Dhan instrument master for security IDs and exchange segments. Derivative IDs and lot sizes are never hardcoded.
- Dhan documents up to five concurrent WebSocket connections per user, up to 5,000 instruments per connection, and up to 100 instruments per subscription message. This bot deliberately retains its 100-underlying scanner universe and sends one 100-instrument batch.
- Dhan's SDK does not expose a separate server subscription-ack packet. Health reports `subscription_sent` after connect and only reports `first_tick_received` after a real mapped instrument packet arrives. It does not falsely report an exchange acknowledgement.
- The callback handoff and asyncio queue are bounded. Dropped ticks cause a fail-closed scanner restart; stale/incomplete candles are never evaluated.
- After a reconnect, in-progress candles and cumulative-volume baselines are discarded.
- The Dhan SDK's Full packets provide cumulative traded volume; the candle builder converts cumulative volume into per-candle deltas.

Dhan WebSocket reference: https://docs.dhanhq.co/api/v2/marketfeed/live-market-feed
Official SDK: https://github.com/dhan-oss/DhanHQ-py

## Historical data

- Uses Dhan `POST /charts/intraday` with 5-minute interval and a rolling 7-calendar-day request window, covering the recent trading sessions needed for the 80-bar startup requirement. Current v2 API documentation describes intraday history for active instruments up to five years.
- Uses `POST /charts/historical` for daily OHLCV history and previous-day/previous-week levels.
- Historical timestamps are Unix epoch values and are explicitly converted to Asia/Kolkata.
- Currently forming 5-minute candles and today's incomplete daily candle are excluded.
- Startup requires at least 80 completed 5-minute bars and valid previous-session/previous-week levels for every subscribed underlying. Partial-universe scanning is rejected.

## 100-symbol universe

- 60 fixed instruments: 58 fixed NSE F&O stock underlyings plus NIFTY 50 and BANK NIFTY.
- 40 dynamic NSE F&O stock underlyings ranked by Dhan quote turnover proxy (average traded price × traded volume).
- The official Dhan compact scrip master supplies cash security IDs, F&O eligibility, option security IDs and lot sizes.
- The selected 100 symbols are validated and stored per trading date in PostgreSQL. A same-day validated universe is reused after restart.
- If any fixed underlying is unavailable, fewer than 40 liquid dynamic candidates are found, or the master cannot be validated, the bot fails closed.
- The selected instrument list remains 60 fixed + 40 dynamic; Dhan's higher WebSocket instrument capacity is not used to silently expand the universe.

Instrument master: https://images.dhan.co/api-data/api-scrip-master.csv
Historical data: https://docs.dhanhq.co/api/v2/charts/historical
Live market feed: https://docs.dhanhq.co/api/v2/marketfeed/live-market-feed
Instrument reference: https://github.com/dhan-oss/dhanhq-skills/blob/main/skills/dhanhq/references/instruments.md

## Strategy and signal engines

**Engine A — PDH/PDL/PWH/PWL liquidity sweep, reclaim, then later break of the sweep candle extreme.**

**Engine B — confirmed swing-pivot liquidity sweep, reclaim and CHoCH.**

Indicators:
- EMA 9/21/50
- Session VWAP (equities)
- RSI 14
- MACD 12/26/9
- ADX / +DI / -DI 14
- ATR 14
- Relative volume

Both engines evaluate only completed 5-minute candles. EMA50 now contributes trend context to the EMA score; directional +DI/-DI receives full/partial credit according to configurable ADX tiers. Signals must pass the unchanged 75-point baseline, grade, ATR-extension, underlying risk/reward and option-contract liquidity checks.

Option selection:
- Nearest valid expiry from Dhan's expiry-list API.
- CE for LONG and PE for SHORT.
- Validates bid/ask spread, volume, open interest, security ID and official lot size.
- Uses Dhan's option-chain endpoint with a 3-second request interval and short-lived cache.
- SL and targets are underlying-price levels, not option-premium levels.

Dhan documents a 3-second interval for unique option-chain requests. Quote APIs are limited to one request per second; Data APIs are limited to five requests per second. The bot paces calls and fails closed on rate-limit responses.

Option-chain reference: https://github.com/dhan-oss/dhanhq-skills/blob/main/skills/dhanhq/references/option-chain.md
Rate limits: https://docs.dhanhq.co/api/v2/guides/rate-limits

## Telegram and safety

- Telegram signal delivery uses the PostgreSQL outbox with idempotent signal keys and retry handling.
- `ENABLE_TELEGRAM_ALERTS=true` enables delivery of genuine strategy-qualified signals.
- `DRY_RUN=true` remains enabled. It does not prevent signal-only Telegram alerts and does not enable orders.
- No synthetic BUY/SELL test alerts are generated.
- A signal is not sent merely because an engine found a candidate; it must pass all configured strategy, risk and option-liquidity gates.

## Render deployment

- Existing single Render web service and PostgreSQL database are retained.
- One Gunicorn worker runs Flask and the embedded scanner thread; the PostgreSQL scanner lease prevents overlapping scanners during deploy/restart.
- `/ping` returns HTTP 204 with an empty body.
- `/health` reports the web process, scanner, lease, token, WebSocket, first-tick evidence, per-symbol coverage, candles, strategy rejections and Telegram outbox.
- `/status`, `/diagnostics`, `/ready`, `/login` and `/auth/status` remain available.
- Render Free can sleep or restart. A keepalive ping reduces idle sleep but cannot guarantee continuous market-hours scanning. A paid always-on Render instance is recommended for production.

## Environment

Required:
- `DHAN_CLIENT_ID`
- `DHAN_PIN`
- `DHAN_TOTP_SECRET`
- `DATABASE_URL`
- `DHAN_SUBSCRIPTION_LIMIT=100`

Telegram:
- `TELEGRAM_BOT_TOKEN`
- `TELEGRAM_CHAT_ID`

Strategy controls:
- `MIN_ENGINE_SCORE=75` (unchanged baseline)
- `MIN_ADX_FULL_SCORE=20` (full directional DI score)
- `MIN_ADX_PARTIAL_SCORE=15` (partial directional DI score)
- `MIN_RR=2.0`
- `MAX_ENTRY_EXTENSION_ATR=0.50`
- `DRY_RUN=true`
- `ENABLE_TELEGRAM_ALERTS=true`
- `NSE_HOLIDAYS` (comma-separated YYYY-MM-DD dates)

## Database migration safety

The migration adds a separate `dhan_auth` table and reuses the existing signal, setup, outbox, scanner-lease, universe and rate-limit tables. Existing FYERS authentication rows and all historical bot state are left untouched. No tables are dropped, truncated or recreated.

## Validation status

A code migration is not a proof of live broker connectivity or profitable signals. Before enabling live signal delivery, validate:
1. Dhan TOTP token generation and profile `dataPlan` / `dataValidity`.
2. Current Dhan master parsing and all 60 fixed + 40 dynamic instruments.
3. All 100 live WebSocket instrument IDs, first-tick evidence and per-symbol freshness.
4. 5-minute and daily historical coverage for all 100 instruments.
5. Reconnect, dropped-tick fail-closed behavior and token refresh.
6. Option-chain expiry, strike, security ID, lot size, bid/ask, volume and OI mapping.
7. Telegram outbox delivery, duplicate suppression and stale-alert expiry.
8. Several complete market sessions and backtest/live paper results.

This bot is signal-only and does not promise returns. Validate the strategy and data quality before relying on alerts.
