import asyncio
import logging
import math
import os
import time
import uuid
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from dotenv import load_dotenv

from bot.config import Settings
from bot.candles import CandleBuilder
from bot.database import Store
from bot.telegram import Telegram
from bot.kotak_feed import KotakFeed
from bot.levels import previous_session_levels, previous_week_levels
from bot.market import in_session, entry_cutoff_passed
from bot.risk import build_plan
from bot.runtime import update_runtime
from bot.diagnostics import SignalDiagnostics
from bot.ratelimit import backoff_delay, classify, find_rate_limit, gate, is_auth_error, RateLimitedError

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("nse-fno")
IST = ZoneInfo("Asia/Kolkata")


def _assert_no_dropped_feed_messages(metrics):
    dropped = int(metrics.get("dropped_ticks", 0) or 0)
    if dropped:
        raise RuntimeError(
            f"Kotak feed dropped {dropped} messages; refusing to evaluate incomplete candles"
        )


def _tick_timestamp(tick):
    # exch_feed_time is the exchange's feed-update timestamp. last_traded_time
    # can legitimately remain old for a quiet symbol whose quote is still updated.
    return tick.get("exch_feed_time") or tick.get("last_traded_time") or tick.get("timestamp")


def _capture_startup_ticks(message, latest_by_symbol):
    """Keep only each symbol's newest startup tick; never replay a stale tick stream."""
    items = message if isinstance(message, list) else [message]
    for tick in items:
        if not isinstance(tick, dict) or tick.get("type") not in (None, "sf", "if"):
            continue
        symbol = tick.get("symbol") or tick.get("symbol_name")
        price = tick.get("ltp")
        if price is None:
            price = tick.get("last_traded_price")
        timestamp = _tick_timestamp(tick)
        if not symbol or price is None or timestamp is None:
            continue
        try:
            epoch = CandleBuilder._epoch(timestamp)
            price = float(price)
            if not math.isfinite(price) or price <= 0:
                continue
        except (TypeError, ValueError, OverflowError):
            continue
        previous = latest_by_symbol.get(symbol)
        if previous is None or epoch > previous[0]:
            latest_by_symbol[symbol] = (epoch, tick)


def _weekly_from_daily(daily, today):
    week_start = today - timedelta(days=today.weekday())
    completed = daily[[stamp.date() < week_start for stamp in daily.index]]
    if completed.empty:
        return completed
    return completed.resample("W-FRI").agg({
        "open": "first", "high": "max", "low": "min",
        "close": "last", "volume": "sum",
    }).dropna(subset=["high", "low"])


def _risk_payload(signal, cfg, frame):
    import math
    entry = float(signal["entry"])
    atr_value = float(frame.iloc[-1]["atr14"])
    ema9 = float(frame.iloc[-1]["ema9"])
    if not all(math.isfinite(v) for v in (entry, atr_value, ema9)) or atr_value <= 0:
        return None, "invalid indicator values"
    extension = abs(entry - ema9) / atr_value
    if extension > cfg.max_extension_atr:
        return None, f"entry extension {extension:.2f} ATR exceeds {cfg.max_extension_atr:.2f}"
    plan = build_plan(signal["direction"], entry, float(signal["sweep_extreme"]), atr_value)
    rr = abs(plan.t2 - plan.entry) / plan.risk if plan.risk else 0
    if rr < cfg.min_rr:
        return None, f"risk/reward {rr:.2f} below minimum {cfg.min_rr:.2f}"
    return {
        "stop": round(plan.stop, 2), "t1": round(plan.t1, 2),
        "t2": round(plan.t2, 2), "t3": round(plan.t3, 2),
        "risk": round(plan.risk, 2), "rr_t2": round(rr, 2),
        "basis": "underlying price; not option-premium stop",
    }, None


def _telegram_status(**values):
    from bot.runtime import runtime_snapshot
    update_runtime(telegram={**(runtime_snapshot().get("telegram") or {}), **values})


async def _backfill_symbol(history, symbol, instrument, sleep_fn=None):
    """Retry the same symbol after a broker cooldown without losing prior backfill progress."""
    sleep = sleep_fn or asyncio.sleep
    attempts = 0
    while True:
        try:
            return await asyncio.to_thread(history.backfill, symbol, instrument)
        except Exception as exc:
            limited = find_rate_limit(exc)
            if not limited:
                raise
            attempts += 1
            delay = max(1.0, limited.remaining + 1.0)
            log.warning(
                "Kotak history rate limit for %s; preserving completed symbols and retrying this symbol "
                "after %.0fs (attempt=%d)",
                symbol, delay, attempts,
            )
            await sleep(delay)


async def _deliver_pending(db, telegram):
    item = await asyncio.to_thread(db.claim_outbox)
    if not item:
        return
    try:
        await asyncio.to_thread(telegram.send, item["payload"])
    except Exception as exc:
        await asyncio.to_thread(db.retry_outbox, item["id"], item.get("attempts", 1), str(exc))
        _telegram_status(last_delivery_error=str(exc)[:240],
                         last_delivery_error_at=datetime.now(IST).isoformat())
        log.error("Telegram delivery failed; queued for retry id=%s error=%s", item["id"], exc)
        return
    await asyncio.to_thread(db.mark_outbox_sent, item["id"])
    _telegram_status(last_delivered_at=datetime.now(IST).isoformat(), last_delivery_error=None)
    log.info("Telegram outbox delivered id=%s", item["id"])


async def _outbox_loop(db, cfg, telegram, interval=3, verify_every=600):
    """Deliver queued signals independently of the feed. Never crashes the scanner."""
    _telegram_status(alerts_enabled=bool(cfg.enable_telegram_alerts))
    next_verify = 0.0
    while True:
        try:
            if time.monotonic() >= next_verify:
                next_verify = time.monotonic() + verify_every
                check = await asyncio.to_thread(telegram.verify)
                _telegram_status(config_ok=check["ok"], config_error=check["error"],
                                 config_checked_at=datetime.now(IST).isoformat())
                if not check["ok"]:
                    log.error("Telegram configuration check failed: %s", check["error"])
            if cfg.enable_telegram_alerts and cfg.telegram_token and cfg.telegram_chat_id:
                await _deliver_pending(db, telegram)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.error("Telegram outbox cycle failed: %s", type(exc).__name__)
            _telegram_status(last_delivery_error=f"outbox cycle: {type(exc).__name__}",
                             last_delivery_error_at=datetime.now(IST).isoformat())
        await asyncio.sleep(interval)


class LeaseLostError(RuntimeError):
    pass


async def _keep_lease(db, owner, interval=15, max_silence=60):
    """Renew the lease on its own schedule. Returns only when ownership is unsafe.

    max_silence stays below the 90s TTL, so this instance stops itself before
    another instance could legally take over.
    """
    last_ok = time.monotonic()
    while True:
        await asyncio.sleep(interval)
        try:
            ok = await asyncio.wait_for(asyncio.to_thread(db.heartbeat_scanner_lease, owner), timeout=20)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            silence = time.monotonic() - last_ok
            log.warning("Scanner lease heartbeat failed (%s); %.0fs since last success", type(exc).__name__, silence)
            if silence >= max_silence:
                return f"lease could not be renewed for {silence:.0f}s"
            continue
        if not ok:
            return "lease is no longer owned by this scanner"
        last_ok = time.monotonic()
        update_runtime(lease_active=True, last_heartbeat_at=datetime.now(IST).isoformat())


async def _run_with_lease(db, owner, body, **keeper_options):
    """Run `body` only while the lease is held; cancel it the moment it is not."""
    work = asyncio.ensure_future(body)
    keeper = asyncio.ensure_future(_keep_lease(db, owner, **keeper_options))
    try:
        done, _ = await asyncio.wait({work, keeper}, return_when=asyncio.FIRST_COMPLETED)
        if work in done:
            return work.result()
        raise LeaseLostError("Scanner lease lost; stopping this instance: " + str(keeper.result()))
    finally:
        for task in (work, keeper):
            if not task.done():
                task.cancel()
        await asyncio.gather(work, keeper, return_exceptions=True)


def _publish_feed(feed):
    metrics = feed.metrics()
    def iso(epoch):
        return datetime.fromtimestamp(epoch, ZoneInfo("UTC")).isoformat() if epoch else None
    update_runtime(
        feed_connected=feed.connected.is_set(), feed_healthy=feed.is_healthy(),
        tick_count=metrics["tick_count"], symbols_seen=metrics["symbols_seen"],
        symbols_missing=metrics["symbols_missing"],
        symbol_tick_counts=metrics["symbol_tick_counts"],
        symbol_last_tick_epoch=metrics["symbol_last_tick_epoch"],
        first_tick_count=metrics["first_tick_count"],
        subscription_status=metrics["subscription_status"],
        last_tick_at=iso(metrics["last_tick_epoch"]),
        feed={"reconnect_count": metrics["reconnect_count"],
              "last_disconnect_reason": metrics["last_disconnect_reason"],
              "last_successful_subscription_at": iso(metrics["first_tick_epoch"]),
              "dropped_ticks": metrics["dropped_ticks"]},
    )


async def _reconnect_feed(feed, reason, max_attempts=6, sleep_fn=None, timeout=45):
    """Reconnect with jittered exponential backoff; succeed only on fresh ack + fresh ticks."""
    sleep = sleep_fn or asyncio.sleep
    loop = asyncio.get_running_loop()
    for attempt in range(1, max_attempts + 1):
        _assert_no_dropped_feed_messages(feed.metrics())
        kind = classify(message=reason)
        if kind:
            raise gate.hit("websocket", kind)
        gate.check("websocket")
        delay = backoff_delay(attempt, 5, 120)
        log.warning("Kotak WebSocket reconnect attempt=%d/%d retry_delay=%.0fs next_retry_at=%s reason=%s",
                    attempt, max_attempts, delay,
                    (datetime.now(IST) + timedelta(seconds=delay)).isoformat(timespec="seconds"), reason)
        feed.stop()
        update_runtime(state="reconnecting", feed_connected=False, feed_healthy=False,
                       subscription_status=None, first_tick_count=0)
        await sleep(delay)
        feed.restart(loop)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            metrics = feed.metrics()
            if metrics["subscription_error"]:
                break
            if feed.is_healthy():
                if metrics["unexpected_symbols"]:
                    raise RuntimeError("Kotak delivered unexpected symbols outside the configured universe")
                gate.ok("websocket")
                log.info("Kotak WebSocket recovered: fresh first-tick proof and fresh ticks")
                return
            await asyncio.sleep(0.25)
        reason = feed.metrics()["subscription_error"] or "no fresh acknowledgement and ticks before timeout"
    kind = classify(message=reason)
    if kind:
        raise gate.hit("websocket", kind)
    raise RuntimeError(f"Kotak WebSocket did not recover after {max_attempts} attempts: {reason}")


async def _acquire_scanner_lease(db, owner, retry_seconds=10, sleep_fn=None):
    """Wait for a previous Render instance's short lease to expire during rollouts."""
    sleep = sleep_fn or asyncio.sleep
    next_log = 0.0
    while not await asyncio.to_thread(db.acquire_scanner_lease, owner):
        now = time.monotonic()
        if now >= next_log:
            log.warning("Scanner lease is owned by another process; remaining in standby and retrying")
            next_log = now + 60
        update_runtime(state="standby", lease_active=False, feed_connected=False,
                       retry_in_seconds=retry_seconds, last_error_type=None)
        await sleep(retry_seconds)
    update_runtime(state="waiting_for_auth", lease_active=True, feed_connected=False,
                   last_heartbeat_at=datetime.now(IST).isoformat(),
                   last_error_type=None, retry_in_seconds=None)
    log.info("Scanner lease acquired; waiting for a valid daily Kotak token")
    return True


async def run():
    load_dotenv()
    cfg = Settings.from_env()
    if not all((cfg.client_id, cfg.kotak_mobile_number, cfg.kotak_ucc, cfg.dhan_pin, cfg.dhan_totp_secret)):
        raise RuntimeError("KOTAK_CONSUMER_KEY, KOTAK_MOBILE_NUMBER, KOTAK_UCC, KOTAK_MPIN and KOTAK_TOTP_SECRET are required")
    if not cfg.database_url:
        raise RuntimeError("DATABASE_URL required")

    owner = uuid.uuid4().hex
    db = Store(cfg.database_url)
    try:
        await asyncio.to_thread(db.initialize)
        await asyncio.to_thread(gate.configure, db)
        await _acquire_scanner_lease(db, owner)
        return await _run_with_lease(db, owner, _scan(cfg, db))
    finally:
        update_runtime(state="stopped", lease_active=False, feed_connected=False, feed_healthy=False)
        try:
            await asyncio.to_thread(db.release_scanner_lease, owner)
        except Exception:
            log.exception("Could not release scanner lease during shutdown; it will expire by TTL")
        finally:
            await asyncio.to_thread(db.close)


async def _scan(cfg, db):
    feed = None
    outbox_task = asyncio.create_task(
        _outbox_loop(db, cfg, Telegram(cfg.telegram_token, cfg.telegram_chat_id)))
    startup_drain_task = None
    try:
        from bot.kotak_auth import KotakTokenManager
        token_manager = KotakTokenManager(cfg.client_id, cfg.kotak_mobile_number, cfg.kotak_ucc,
                                          cfg.dhan_pin, cfg.dhan_totp_secret, db)
        token = await asyncio.to_thread(token_manager.ensure_token)

        while not in_session():
            update_runtime(state="waiting_for_session", lease_active=True,
                           last_heartbeat_at=datetime.now(IST).isoformat(), feed_connected=False)
            refreshed = await asyncio.to_thread(db.get_kotak_access_token)
            if not refreshed:
                refreshed = await asyncio.to_thread(token_manager.ensure_token)
            if refreshed != token:
                token = refreshed
            await asyncio.sleep(60)

        from bot.kotak_universe import build_universe, load_masters
        update_runtime(state="building_universe", universe=None)
        kotak_client = token_manager.get_client()
        masters = await asyncio.to_thread(load_masters, db, cfg.client_id, kotak_client)
        symbols, universe_meta = await asyncio.to_thread(build_universe, cfg.client_id, token, db, masters, kotak_client)
        expected_universe_size = 100  # 60 fixed + 40 dynamic; subscription_limit is per request.
        if len(symbols) != expected_universe_size:
            raise RuntimeError(
                f"Expected exactly {expected_universe_size} universe symbols, got {len(symbols)}"
            )
        update_runtime(universe={k: universe_meta[k] for k in
                                 ("selection_date", "fixed_count", "dynamic_count", "total_count", "source")})
        instrument_map = universe_meta["instrument_map"]
        log.info("Kotak universe ready: fixed=%s dynamic=%s total=%s; option_contracts=%d",
                 universe_meta["fixed_count"], universe_meta["dynamic_count"],
                 len(symbols), len(universe_meta["lot_size_by_id"]))

        import pandas as pd
        from bot.kotak_history import KotakHistory
        from bot.engines import PDHPDLReversal, SwingSweepCHOCH
        from bot.evidence import indicator_evidence
        from bot.indicators import add_indicators
        from bot.kotak_option_selector import KotakOptionSelector

        # Start live market data before the slow historical backfill.
        queue = asyncio.Queue(maxsize=50000)
        feed_instruments = [instrument_map[symbol] for symbol in symbols]
        feed = KotakFeed(kotak_client, feed_instruments, queue)
        feed.start(asyncio.get_running_loop())
        try:
            startup_metrics = await feed.wait_until_subscribed(timeout=45)
        except Exception as exc:
            feed.stop()
            kind = classify(message=str(exc))
            if kind:
                raise gate.hit("websocket", kind)
            raise RuntimeError(f"Kotak WebSocket startup failed: {exc}") from exc
        log.info("Kotak WebSocket startup confirmed: expected_symbols=%d ack_symbols=%d status=%s",
                 startup_metrics.get("expected_symbols", 0),
                 startup_metrics.get("subscription_ack_count", 0),
                 startup_metrics.get("subscription_status"))

        startup_latest = {}
        startup_buffering = True

        async def _drain_startup_feed():
            while startup_buffering:
                try:
                    message = await asyncio.wait_for(queue.get(), timeout=0.5)
                except asyncio.TimeoutError:
                    continue
                try:
                    _capture_startup_ticks(message, startup_latest)
                finally:
                    queue.task_done()

        startup_drain_task = asyncio.create_task(_drain_startup_feed())
        update_runtime(state="initializing", lease_active=True, feed_connected=True,
                       symbols=len(symbols), last_heartbeat_at=datetime.now(IST).isoformat(),
                       last_error_type=None, retry_in_seconds=None)

        history = KotakHistory(kotak_client, min_interval=3.2)
        candles = CandleBuilder(max_history=500)
        levels_by_symbol = {}
        failed_history = []
        log.info("Historical backfill starting for %d subscribed symbols (live feed already connected)", len(symbols))
        for index, symbol in enumerate(symbols, start=1):
            metrics = feed.metrics()
            if not feed.connected.is_set() or metrics.get("subscription_error"):
                await _reconnect_feed(feed, metrics.get("subscription_error")
                                      or metrics.get("last_disconnect_reason") or "disconnected during backfill")
            update_runtime(state="initializing", symbols=len(symbols))
            _publish_feed(feed)
            try:
                intraday, daily = await _backfill_symbol(history, symbol, instrument_map[symbol])
                if not intraday.empty:
                    candles.seed(symbol, intraday.reset_index(names="time").to_dict("records"))
                today = datetime.now(IST).date()
                completed_daily = daily[[stamp.date() < today for stamp in daily.index]]
                levels = previous_session_levels(completed_daily)
                weekly = _weekly_from_daily(completed_daily, today)
                levels.update(previous_week_levels(weekly))
                completed_bars = len(candles.history[symbol])
                if completed_bars < 80 or not levels:
                    failed_history.append(symbol)
                    log.warning("Backfill rejected for %s: completed_5m_bars=%d valid_levels=%s",
                                symbol, completed_bars, bool(levels))
                    continue
                levels_by_symbol[symbol] = levels
            except Exception as exc:
                if find_rate_limit(exc):
                    raise
                if is_auth_error(message=str(exc)):
                    raise RuntimeError(
                        f"Kotak history/authentication is blocked; stopping requests safely: {exc}"
                    ) from exc
                failed_history.append(symbol)
                log.warning("Historical backfill unavailable for %s: %s", symbol, exc)
            if index % 10 == 0:
                metrics = feed.metrics()
                log.info("Historical backfill progress %d/%d; valid_levels=%d; live_ticks=%d symbols_seen=%d",
                         index, len(symbols), len(levels_by_symbol), metrics["tick_count"], metrics["symbols_seen"])
        if failed_history or len(levels_by_symbol) != len(symbols):
            raise RuntimeError(
                f"Historical backfill incomplete: eligible={len(levels_by_symbol)}/{len(symbols)}; "
                f"rejected={len(failed_history)}. Refusing partial-universe scanning."
            )
        log.info("Historical backfill complete; all %d symbols passed history and level validation",
                 len(levels_by_symbol))

        # Keep only each symbol's newest fresh startup quote. Seed a partial
        # candle so old ticks cannot be replayed into late completed bars.
        startup_buffering = False
        await asyncio.sleep(0.1)
        while not queue.empty():
            try:
                _capture_startup_ticks(queue.get_nowait(), startup_latest)
                queue.task_done()
            except asyncio.QueueEmpty:
                break
        startup_drain_task.cancel()
        try:
            await startup_drain_task
        except asyncio.CancelledError:
            pass

        latest_prices = {}
        feed_live_cutover_epoch = time.time()
        for symbol, (tick_epoch, tick) in startup_latest.items():
            age = feed_live_cutover_epoch - tick_epoch
            if symbol not in levels_by_symbol or age < -30 or age > 30:
                continue
            price = tick.get("ltp")
            if price is None:
                price = tick.get("last_traded_price")
            volume = tick.get("vol_traded_today")
            if volume is None:
                volume = tick.get("volume")
            try:
                price_value = float(price)
                candles.update(symbol, _tick_timestamp(tick), price_value, volume)
                latest_prices[symbol] = (price_value, tick_epoch)
            except (TypeError, ValueError, OverflowError):
                continue

        # Do not start strategy evaluation until a real Kotak instrument packet proves the feed is delivering.
        ack_deadline = time.monotonic() + 15
        while feed.metrics()["first_tick_count"] == 0 and time.monotonic() < ack_deadline:
            if not feed.connected.is_set():
                raise RuntimeError("Kotak WebSocket disconnected before subscription acknowledgement")
            await asyncio.sleep(0.25)
        initial_metrics = feed.metrics()
        if initial_metrics.get("subscription_error"):
            feed.stop()
            raise RuntimeError("Kotak subscription error: " + initial_metrics["subscription_error"])
        if initial_metrics.get("subscription_status") != "first_tick_received":
            feed.stop()
            raise RuntimeError("Kotak WebSocket sent no real instrument packet after subscription")
        if initial_metrics.get("unexpected_symbols"):
            feed.stop()
            raise RuntimeError("Kotak delivered ticks for symbols outside the configured 100-symbol universe")
        if initial_metrics["tick_count"] == 0:
            feed.stop()
            raise RuntimeError("Kotak WebSocket connected but no instrument ticks arrived during historical backfill")
        _assert_no_dropped_feed_messages(initial_metrics)
        log.info("Kotak live feed confirmed before strategy start; ticks=%d symbol_coverage=%d/%d first_tick_status=%s fresh_startup_prices=%d",
                 initial_metrics["tick_count"], initial_metrics["symbols_seen"],
                 initial_metrics["expected_symbols"], initial_metrics["subscription_status"],
                 len(latest_prices))

        option_selector = KotakOptionSelector(
            cfg.client_id, token, universe_meta["underlying_map"],
            universe_meta["lot_size_by_id"], universe_meta["option_symbol_by_id"],
            universe_meta["expiry_by_underlying"], client=kotak_client
        )
        update_runtime(
            state="scanning", lease_active=True, feed_connected=True,
            tick_count=initial_metrics["tick_count"], symbols=len(symbols),
            symbols_seen=initial_metrics["symbols_seen"],
            symbols_missing=initial_metrics["symbols_missing"],
            symbol_tick_counts=initial_metrics["symbol_tick_counts"],
            symbol_last_tick_epoch=initial_metrics["symbol_last_tick_epoch"],
            first_tick_count=initial_metrics["first_tick_count"],
            subscription_status=initial_metrics["subscription_status"],
            last_tick_at=datetime.fromtimestamp(initial_metrics["last_tick_epoch"],
                                                ZoneInfo("UTC")).isoformat(),
            last_heartbeat_at=datetime.now(IST).isoformat(), last_error_type=None,
        )

        engine_a = PDHPDLReversal()
        engine_b = SwingSweepCHOCH()
        restored_setup_symbols = set()
        saved_setup_state = {}
        log.info("Scanner running; signal_only=True; dry_run=%s; symbols=%d", cfg.dry_run, len(symbols))

        last_publish = 0.0
        last_token_check = time.monotonic()
        last_feed_health_log = time.monotonic()
        last_diagnostics_log = time.monotonic()
        diagnostics = SignalDiagnostics()
        update_runtime(strategy=diagnostics.published(), candles={})
        _publish_feed(feed)
        while True:
            if not in_session():
                log.info("NSE session closed; stopping the feed and returning to waiting_for_session")
                return "session_closed"
            now_mono = time.monotonic()
            metrics = feed.metrics()
            _assert_no_dropped_feed_messages(metrics)
            if metrics.get("unexpected_symbols"):
                raise RuntimeError("Kotak delivered unexpected symbols outside the configured universe")
            if now_mono - last_publish >= 5:
                last_publish = now_mono
                _publish_feed(feed)
                update_runtime(strategy=diagnostics.published(), candles={
                    "completed": diagnostics.totals["completed_bars"],
                    "last_completed_at": diagnostics.last_seen.get("completed_bars"),
                })

            reason = None
            last_tick = metrics["last_tick_monotonic"]
            if not feed.connected.is_set() or metrics.get("subscription_error"):
                reason = metrics.get("subscription_error") or metrics.get("last_disconnect_reason") or "disconnected"
            elif last_tick is not None and now_mono - last_tick > 120:
                reason = f"market-data feed stale for {now_mono - last_tick:.0f}s"
            if reason:
                await _reconnect_feed(feed, reason)
                # Never complete a bar using ticks from both sides of a feed gap.
                while not queue.empty():
                    try:
                        queue.get_nowait()
                        queue.task_done()
                    except asyncio.QueueEmpty:
                        break
                candles.reset_live_state(symbols)
                latest_prices.clear()
                _assert_no_dropped_feed_messages(feed.metrics())
                update_runtime(state="scanning", last_error_type=None)
                _publish_feed(feed)
                log.info("Kotak WebSocket reconnected; discarded partial live candles")
                continue

            if now_mono - last_token_check >= 20:
                last_token_check = now_mono
                refreshed = await asyncio.to_thread(db.get_kotak_access_token)
                if not refreshed:
                    refreshed = await asyncio.to_thread(token_manager.ensure_token)
                if refreshed != token:
                    log.info("New Kotak token detected; cleanly reconnecting scanner without restarting Gunicorn")
                    return "token_changed"

            try:
                message = await asyncio.wait_for(queue.get(), timeout=2)
                _assert_no_dropped_feed_messages(feed.metrics())
            except asyncio.TimeoutError:
                if time.monotonic() - last_feed_health_log >= 60:
                    metrics = feed.metrics()
                    last_tick = metrics["last_tick_monotonic"]
                    age = (time.monotonic() - last_tick) if last_tick is not None else float("inf")
                    last_feed_health_log = time.monotonic()
                    log.info(
                        "Kotak feed health ticks=%d last_tick_age=%.1fs queue=%d dropped=%d",
                        metrics["tick_count"], age, metrics["queue_size"], metrics["dropped_ticks"],
                    )
                continue

            try:
                ticks = message if isinstance(message, list) else [message]
                for tick in ticks:
                    if not isinstance(tick, dict):
                        continue
                    if tick.get("type") not in (None, "sf", "if"):
                        continue
                    symbol = tick.get("symbol") or tick.get("symbol_name")
                    price = tick.get("ltp")
                    if price is None:
                        price = tick.get("last_traded_price")
                    timestamp = _tick_timestamp(tick)
                    volume = tick.get("vol_traded_today")
                    if volume is None:
                        volume = tick.get("volume")
                    if not symbol or price is None or timestamp is None:
                        diagnostics.inc("malformed_ticks")
                        continue
                    try:
                        tick_epoch = candles._epoch(timestamp)
                        price_value = float(price)
                        tick_age = time.time() - tick_epoch
                        if tick_epoch < feed_live_cutover_epoch - 30:
                            diagnostics.inc("startup_stale_tick_discarded")
                            continue
                        if (symbol not in levels_by_symbol or not math.isfinite(price_value)
                                or price_value <= 0 or tick_age > 300 or tick_age < -30):
                            diagnostics.inc("invalid_or_stale_ticks")
                            continue
                        latest_prices[symbol] = (price_value, tick_epoch)
                        closed = candles.update(symbol, timestamp, price_value, volume)
                    except (TypeError, ValueError, OverflowError):
                        diagnostics.inc("malformed_ticks")
                        continue
                    if closed is None:
                        continue
                    diagnostics.inc("completed_bars")
                    if not in_session():
                        diagnostics.inc("outside_session")
                        continue
                    if entry_cutoff_passed():
                        diagnostics.inc("after_entry_cutoff")
                        continue
                    rows = list(candles.history[symbol])
                    if len(rows) < 80:
                        diagnostics.inc("insufficient_candle_history")
                        continue
                    if symbol not in levels_by_symbol:
                        diagnostics.inc("missing_valid_levels")
                        continue
                    frame = pd.DataFrame(rows).set_index("time")[
                        ["open", "high", "low", "close", "volume"]
                    ].astype(float)
                    if symbol not in restored_setup_symbols:
                        persisted = await asyncio.to_thread(db.load_setups_for_symbol, "A", symbol)
                        restored = engine_a.restore_symbol_state(symbol, frame, persisted)
                        current_state = engine_a.export_symbol_state(symbol)
                        if current_state != persisted:
                            await asyncio.to_thread(db.save_setups_for_symbol, "A", symbol, current_state)
                        saved_setup_state[symbol] = current_state
                        restored_setup_symbols.add(symbol)
                        if restored:
                            log.info("Restored %d active Engine A setups for %s", restored, symbol)
                    frame = add_indicators(frame)
                    is_index = symbol.endswith("-INDEX")
                    required_indicators = [
                        "atr14", "adx14", "ema9", "ema21", "ema50", "rsi14", "macd_hist",
                        "ema21_slope", "plus_di", "minus_di", "atr_pct",
                    ]
                    if is_index:
                        required_indicators.append("session_mean")
                    else:
                        required_indicators.extend(("vwap", "rvol20"))
                    recent_indicators = frame.iloc[-2:][required_indicators]
                    if not all(math.isfinite(float(value)) for value in recent_indicators.to_numpy().ravel()):
                        diagnostics.inc("indicator_warmup_or_non_finite")
                        continue
                    evidence_fn = lambda data, direction, engine: indicator_evidence(
                        data, direction, engine, is_index=is_index,
                        min_adx_full=cfg.min_adx_full, min_adx_partial=cfg.min_adx_partial
                    )
                    signal_a = engine_a.evaluate(symbol, frame, levels_by_symbol[symbol], evidence_fn)
                    diagnostics.inc("engine_a_evaluations")
                    diagnostics.inc("engine_a_no_setup" if signal_a is None else "engine_a_candidate")
                    current_state = engine_a.export_symbol_state(symbol)
                    if current_state != saved_setup_state.get(symbol, []):
                        await asyncio.to_thread(db.save_setups_for_symbol, "A", symbol, current_state)
                        saved_setup_state[symbol] = current_state
                    signal_b = engine_b.evaluate(symbol, frame, evidence_fn)
                    diagnostics.inc("engine_b_evaluations")
                    diagnostics.inc("engine_b_no_setup" if signal_b is None else "engine_b_candidate")
                    signals = (signal_a, signal_b)
                    for signal in signals:
                        if not signal:
                            continue
                        engine_key = f'engine_{signal["engine"].lower()}'
                        if signal["score"] < cfg.min_score:
                            diagnostics.inc(f"{engine_key}_reject_score")
                            diagnostics.reject(signal, f"score {signal['score']} below minimum {cfg.min_score}")
                            continue
                        if signal["grade"] not in {"CONFIRMED", "HIGH_PRIORITY"}:
                            diagnostics.inc(f"{engine_key}_reject_grade")
                            diagnostics.reject(signal, f"grade {signal['grade']} is not CONFIRMED or HIGH_PRIORITY")
                            continue
                        diagnostics.inc(f"{engine_key}_qualified")
                        risk_plan, rejection = _risk_payload(signal, cfg, frame)
                        if rejection:
                            diagnostics.inc(f"{engine_key}_reject_risk")
                            diagnostics.reject(signal, rejection)
                            diagnostics.inc(f"{engine_key}_risk_{rejection.split()[0].lower().replace('/', '_')}")
                            log.info("Signal rejected %s %s: %s",
                                     signal["engine"], symbol, rejection)
                            continue
                        # Use a fresh underlying tick for strike selection, not the
                        # older completed-candle close. Fail closed when the spot is stale.
                        live_spot = latest_prices.get(symbol)
                        if live_spot is None or time.time() - live_spot[1] > 30:
                            diagnostics.inc(f"{engine_key}_reject_stale_underlying_spot")
                            diagnostics.reject(signal, "no underlying tick in the last 30s")
                            continue
                        # KotakOptionSelector applies the documented 3-second
                        # unique-request throttle internally; cached chains are
                        # reused immediately without delaying strategy evaluation.
                        try:
                            option = await asyncio.to_thread(
                                option_selector.select, symbol, signal["direction"],
                                live_spot[0], 5
                            )
                        except RateLimitedError as exc:
                            # Keep the feed and candles alive; the gate suppresses further requests.
                            diagnostics.inc(f"{engine_key}_option_rate_limited")
                            diagnostics.reject(signal, str(exc))
                            continue
                        except Exception as exc:
                            diagnostics.inc(f"{engine_key}_option_api_error")
                            diagnostics.reject(signal, f"option-chain error: {str(exc)[:200]}")
                            log.exception("Option-chain selection failed for %s", symbol)
                            if is_auth_error(message=str(exc)):
                                raise
                            continue
                        if option is None:
                            diagnostics.inc(f"{engine_key}_reject_option_liquidity")
                            diagnostics.reject(signal, f"no eligible option contract: {getattr(option_selector, 'last_rejections', {})}")
                            for reason, count in getattr(option_selector, "last_rejections", {}).items():
                                diagnostics.inc(f"{engine_key}_option_reject_{reason.lower().replace('/', '_').replace(' ', '_')}", count)
                            log.info("Signal rejected %s %s: option_rejections=%s",
                                     signal["engine"], symbol,
                                     getattr(option_selector, "last_rejections", {}))
                            continue
                        signal["risk_plan"] = risk_plan
                        signal["option"] = {
                            "symbol": option.symbol, "option_type": option.option_type,
                            "strike": option.strike, "expiry": option.expiry,
                            "bid": option.bid, "ask": option.ask, "ltp": option.ltp,
                            "volume": option.volume, "oi": option.oi,
                            "security_id": option.security_id, "lot_size": option.lot_size,
                        }
                        key = f'{signal["engine"]}:{symbol}:{signal["direction"]}:{signal["time"]}'
                        saved = await asyncio.to_thread(
                            db.save_signal_and_enqueue, key, signal,
                            enqueue=cfg.enable_telegram_alerts
                        )
                        if saved:
                            diagnostics.inc(f"{engine_key}_persisted")
                        else:
                            diagnostics.inc(f"{engine_key}_duplicate_signal_key")
                            diagnostics.reject(signal, "duplicate signal key; already persisted")
                        if saved and cfg.dry_run:
                            log.info("DRY_RUN validated signal candidate: %s", signal)
                        elif saved and cfg.enable_telegram_alerts:
                            log.info("Signal queued for Telegram delivery: %s", key)
            except Exception as exc:
                diagnostics.inc("tick_processing_errors")
                log.exception("Tick processing failed")
                if find_rate_limit(exc) or is_auth_error(message=str(exc)):
                    raise
            finally:
                queue.task_done()
            if time.monotonic() - last_diagnostics_log >= 300:
                last_diagnostics_log = time.monotonic()
                log.info("SIGNAL_DIAGNOSTICS interval_start=%s %s",
                         diagnostics.snapshot()["started_at"], diagnostics.render())
                diagnostics.reset()
    finally:
        if feed is not None:
            feed.stop()
        background = [t for t in (outbox_task, startup_drain_task) if t is not None and not t.done()]
        for task in background:
            task.cancel()
        await asyncio.gather(*background, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(run())
