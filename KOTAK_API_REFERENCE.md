# Kotak Neo API integration reference and production audit

This document records the official API references used by the Kotak Neo adapter and the corresponding implementation rules. It is intentionally scoped to this signal-only NSE F&O scanner.

## Safety and deployment invariants

- The scanner is signal-only. It must not call order placement, modification, or cancellation endpoints.
- Keep `DRY_RUN=true` and Telegram alerts enabled as configured in the existing Render service.
- Keep the configured 100-symbol universe (60 fixed + 40 dynamic), existing strategy thresholds, database, Render service, and existing outbox data.
- Do not clear, recreate, or truncate the database.
- A successful login or WebSocket connection is not proof that all configured symbols are receiving market data.
- Missing or stale market data must never be replaced with local receipt time or fabricated ticks.

## Official references checked

1. **Kotak market-feed migration bulletin**  
   https://www.kotakneo.com/bulletins/trade-api-market-feed-migration-15-september-2026/  
   Kotak announced the older HS market-feed WebSocket deprecation from 15 September 2026 and required migration to the new SFeed protocol. This deployment uses the modern SFeed client rather than the legacy callback feed.

2. **Kotak Neo Python SDK v3.0.13 SFeed implementation**  
   https://github.com/Kotak-Neo/kotak-neo-python/blob/v3.0.13/neo_api_client/websocket/feed/client.py  
   The pinned SDK exposes separate async methods `subscribe_scrips(tokens)` and `subscribe_index(tokens)`. The index method emits the `subscribeIndices` event. The corresponding `unsubscribe_index` method emits `unsubscribeIndices`.

3. **Kotak Neo Python SDK SFeed models**  
   https://github.com/Kotak-Neo/kotak-neo-python/blob/v3.0.13/neo_api_client/websocket/feed/models.py  
   `SFeedIndex` is a typed index message with an instrument token, trading symbol, name, last traded price, and last-trade timestamp. `SFeedScrip` and `SFeedScripLite` are separate instrument message types.

4. **Kotak Neo Python SDK market-feed usage guide**  
   https://github.com/Kotak-Neo/kotak-neo-python/blob/main/docs/functions/websocket/market_feed.md  
   Documents the async SFeed client, the typed subscribe methods, index-name tokens (for example `WsToken("nse_cm", "Nifty 50")` and `WsToken("nse_cm", "Nifty Bank")`), and the 3,000-token subscription ceiling.

5. **Kotak historical-data API**  
   https://github.com/Kotak-Neo/Kotak-Neo/blob/main/docs/market-data-apis/historical-data.md  
   Documents the `historical_data(neosymbol, interval, from_date, to_date)` request, supported `5min` and daily intervals, date-range limits, and positional candle rows `[timestamp, open, high, low, close, volume, oi]`.

6. **Kotak option-chain API**  
   https://github.com/Kotak-Neo/Kotak-Neo/blob/main/docs/market-data-apis/option-chain.md  
   Documents the option-chain endpoint, the required exchange and underlying, optional ISO expiry and instrument type, and `count` as a multiple of 10. The documented response exposes instrument, quote, and open-interest data.

7. **Kotak SDK v3.0.13 option-chain implementation reference**  
   https://github.com/Kotak-Neo/kotak-neo-python/blob/v3.0.13/neo_api_client/neo_api.py  
   Use the session-provided base URL and the SDK's supported market-data methods; do not hard-code a production host from examples.

## Implementation requirements derived from the references

### Authentication

- Perform TOTP login followed by MPIN validation using the existing server-side Render environment variables.
- Keep credentials out of source control, logs, API responses, and chat.
- Use the session identifiers and base URL returned by successful validation for subsequent authenticated requests.

### SFeed subscription

- Subscribe equity/F&O cash instruments through `subscribe_scrips` using the instrument-master exchange segment and token.
- Subscribe index instruments through `subscribe_index`, using the documented display names `Nifty 50` and `Nifty Bank`.
- Do not silently send index master tokens through the ordinary scrip channel.
- Map returned index messages to the configured internal symbols using the returned instrument token, trading symbol, or index name.
- Apply the same split on every reconnect because a reconnect creates a new subscription session.
- Treat subscription-call success and actual tick reception as different proofs.

### Data integrity and readiness

- Preserve exchange timestamps; do not synthesize freshness from local receipt time.
- Keep dropped-tick handling fail-closed.
- Report WebSocket connectivity, first-tick proof, total configured symbols, symbols seen, and symbol freshness separately.
- A partial universe must be explicitly reported as `partial`; a connected socket or one received tick must not be represented as full symbol coverage.
- Do not require every illiquid symbol to trade within an arbitrary short window. Use coverage and per-symbol freshness diagnostics rather than inventing activity.

### Historical candles and option selection

- Keep the existing 5-minute and daily historical-data workflow within Kotak's documented date limits.
- Parse the documented positional candle fields and ignore the currently unpopulated open-interest field for historical candles.
- Keep option-chain count values in multiples of ten and use the documented option-chain response fields.
- Do not claim live option selection is verified until it has been observed during a live NSE session.

## Verification boundary

Automated tests can verify token construction, routing to the typed SDK methods, mapping, timestamp handling, and fail-closed behavior. Only a live NSE session can verify actual index/equity tick reception, per-symbol coverage, live option-chain selection, and end-to-end Telegram delivery. A market-closed deployment must not be described as having passed those live checks.
