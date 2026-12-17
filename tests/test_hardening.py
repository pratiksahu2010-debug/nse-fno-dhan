import pandas as pd
from datetime import datetime, date
from zoneinfo import ZoneInfo

from bot.candles import CandleBuilder
from bot.indicators import add_indicators
from bot.option_selector import OptionCandidate, validate_candidate, FyersOptionSelector
from bot.risk import build_plan

IST = ZoneInfo("Asia/Kolkata")


def test_candle_volume_delta():
    builder = CandleBuilder()
    base = datetime(2026, 1, 5, 9, 15, tzinfo=IST).timestamp()
    builder.update("NSE:X-EQ", base, 100, 1000)  # discarded startup bar
    builder.update("NSE:X-EQ", base + 300, 101, 1120)
    builder.update("NSE:X-EQ", base + 360, 102, 1180)
    closed = builder.update("NSE:X-EQ", base + 600, 103, 1240)
    assert closed["volume"] == 180
    assert len(builder.history["NSE:X-EQ"]) == 1


def test_partial_first_candle_after_reconnect_is_discarded():
    builder = CandleBuilder()
    base = datetime(2026, 1, 5, 9, 17, tzinfo=IST).timestamp()
    builder.update("NSE:X-EQ", base, 100, 1000)
    closed = builder.update("NSE:X-EQ", base + 180, 102, 1100)
    assert closed is None
    assert len(builder.history["NSE:X-EQ"]) == 0


def test_session_vwap_resets_each_day():
    index = pd.to_datetime([
        "2026-01-05 09:15:00+05:30", "2026-01-05 09:20:00+05:30",
        "2026-01-06 09:15:00+05:30", "2026-01-06 09:20:00+05:30",
    ])
    frame = pd.DataFrame({
        "open": [100, 100, 200, 200], "high": [100, 100, 200, 200],
        "low": [100, 100, 200, 200], "close": [100, 100, 200, 200],
        "volume": [10, 10, 10, 10],
    }, index=index)
    result = add_indicators(frame)
    assert result.vwap.iloc[1] == 100
    assert result.vwap.iloc[2] == 200


def test_option_candidate_validation_and_selector_schema():
    candidate = OptionCandidate(
        "NSE:X260129100CE", "CE", 100, "29-01-2026",
        10, 10.1, 10.05, 10000, 20000, "token", 50,
    )
    assert validate_candidate(candidate)[0]

    class FakeClient:
        def __init__(self):
            self.calls = []

        def optionchain(self, data):
            self.calls.append(data.copy())
            assert data["symbol"] == "NSE:X-EQ"
            if len(self.calls) == 1:
                return {
                    "s": "ok",
                    "data": {
                        "expiryData": [{"date": "29-01-2027", "expiry": "1801180800"}],
                        "optionsChain": [],
                    },
                }
            assert data["timestamp"] == "1801180800"
            return {
                "s": "ok",
                "data": {
                    "optionsChain": [
                        {"symbol": "NSE:X260129100CE", "option_type": "CE",
                         "strike_price": 100, "bid": 10, "ask": 10.1,
                         "ltp": 10.05, "volume": 10000, "oi": 20000, "fyToken": "token"},
                    ],
                },
            }

    client = FakeClient()
    selector = FyersOptionSelector(client, lambda symbol: 50)
    result = selector.select("NSE:X-EQ", "LONG", 101, 2)
    assert result is not None
    assert result.lot_size == 50
    assert len(client.calls) == 2
    assert client.calls[1]["timestamp"] == "1801180800"


def test_risk_plan_directionality():
    long_plan = build_plan("LONG", 100, 98, 2)
    short_plan = build_plan("SHORT", 100, 102, 2)
    assert long_plan.stop < long_plan.entry < long_plan.t2
    assert short_plan.t2 < short_plan.entry < short_plan.stop


def test_out_of_order_tick_does_not_rewind_volume_baseline():
    builder = CandleBuilder()
    base = datetime(2026, 1, 5, 9, 15, tzinfo=IST).timestamp()
    builder.update("NSE:X-EQ", base, 100, 1000)  # discarded startup bar
    builder.update("NSE:X-EQ", base + 300, 101, 1150)
    # Delayed tick is older than the most recent tick and must be ignored.
    builder.update("NSE:X-EQ", base + 270, 99, 1100)
    builder.update("NSE:X-EQ", base + 360, 102, 1200)
    closed = builder.update("NSE:X-EQ", base + 600, 103, 1300)
    assert closed["volume"] == 200


def test_first_tick_late_in_bucket_marks_bar_partial():
    builder = CandleBuilder()
    base = datetime(2026, 1, 5, 9, 15, 40, tzinfo=IST).timestamp()
    builder.update("NSE:X-EQ", base, 100, 1000)
    closed = builder.update("NSE:X-EQ", base + 260, 102, 1100)
    assert closed is None
    assert len(builder.history["NSE:X-EQ"]) == 0


def test_universe_quote_batch_error_fails_closed():
    from bot.universe import _quote_turnover

    class FailedQuoteClient:
        def quotes(self, data):
            return {"s": "error", "code": -429, "message": "rate limit"}

    try:
        _quote_turnover(FailedQuoteClient(), ["NSE:X-EQ"])
    except RuntimeError as exc:
        assert "refusing partial dynamic ranking" in str(exc)
    else:
        raise AssertionError("quote API failure must not produce a partial dynamic universe")

 
def test_engine_a_setup_state_round_trip():
    from bot.engines import PDHPDLReversal, Setup
    index = pd.date_range("2026-12-16 09:15", periods=100, freq="5min", tz=IST)
    frame = pd.DataFrame({"close": range(100)}, index=index)
    engine = PDHPDLReversal(max_wait_bars=6)
    setup = Setup(symbol="NSE:X-EQ", direction="LONG", level=100.0, extreme=98.0,
                  trigger=102.0, created_at=str(index[-3]), created_index=97)
    engine.active[("NSE:X-EQ", "PDL", "LONG")] = setup
    saved = engine.export_symbol_state("NSE:X-EQ")
    restored = PDHPDLReversal(max_wait_bars=6)
    assert restored.restore_symbol_state("NSE:X-EQ", frame, saved) == 1
    assert restored.active[("NSE:X-EQ", "PDL", "LONG")].created_index == 97


def test_fyers_history_returns_timezone_aware_datetime_index():
    from bot.fyers_history import FyersHistory

    class FakeHistoryClient:
        def history(self, data):
            first = datetime(2026, 1, 5, 9, 15, tzinfo=IST).timestamp()
            second = datetime(2026, 1, 5, 9, 20, tzinfo=IST).timestamp()
            return {
                "s": "ok",
                "candles": [
                    [first, 100, 101, 99, 100.5, 1000],
                    [second, 100.5, 102, 100, 101.5, 1500],
                ],
            }

    history = FyersHistory.__new__(FyersHistory)
    history.client = FakeHistoryClient()
    history.min_interval = 0
    history.last_call = 0
    history._pace = lambda: None
    frame = history.candles(
        "NSE:TEST-EQ", "5", start=date(2026, 1, 5), end=date(2026, 1, 5)
    )
    assert isinstance(frame.index, pd.DatetimeIndex)
    assert str(frame.index.tz) == "Asia/Kolkata"
    assert frame.index.name == "time"
    assert len(frame) == 2


def test_fyers_history_empty_response_keeps_datetime_index():
    from bot.fyers_history import FyersHistory

    class EmptyHistoryClient:
        def history(self, data):
            return {"s": "ok", "candles": []}

    history = FyersHistory.__new__(FyersHistory)
    history.client = EmptyHistoryClient()
    history.min_interval = 0
    history.last_call = 0
    history._pace = lambda: None
    frame = history.candles(
        "NSE:TEST-EQ", "D", start=date(2026, 1, 5), end=date(2026, 1, 5)
    )
    assert frame.empty
    assert isinstance(frame.index, pd.DatetimeIndex)
    assert str(frame.index.tz) == "Asia/Kolkata"


def test_universe_quote_batches_are_paced(monkeypatch):
    from bot import universe

    waits = []

    class QuoteClient:
        def quotes(self, data):
            return {"s": "ok", "d": []}

    monkeypatch.setattr(universe.time, "sleep", waits.append)
    universe._quote_turnover(QuoteClient(), [f"NSE:T{i}-EQ" for i in range(121)])
    assert waits == [1.5, 1.5, 1.5]


def test_scanner_retry_backoff_recognizes_fyers_1015():
    from app import _scanner_retry_delay

    assert _scanner_retry_delay(RuntimeError("FYERS code 1015: Too many requests"), 1) == 300
    assert _scanner_retry_delay(RuntimeError("history unavailable"), 1) == 60
    assert _scanner_retry_delay(RuntimeError("history unavailable"), 5) == 900


def test_fyers_history_retries_429_with_backoff(monkeypatch):
    from bot.fyers_history import FyersHistory

    class RateLimitedOnceClient:
        def __init__(self):
            self.calls = 0

        def history(self, data):
            self.calls += 1
            if self.calls == 1:
                return {"s": "error", "code": 429, "message": "Too many requests"}
            return {
                "s": "ok",
                "candles": [[
                    datetime(2026, 1, 5, 9, 15, tzinfo=IST).timestamp(),
                    100, 101, 99, 100.5, 1000,
                ]],
            }

    waits = []
    client = RateLimitedOnceClient()
    history = FyersHistory.__new__(FyersHistory)
    history.client = client
    history.min_interval = 0
    history.last_call = 0
    history._pace = lambda: None
    monkeypatch.setattr("bot.fyers_history.time.sleep", waits.append)
    frame = history.candles(
        "NSE:TEST-EQ", "5", start=date(2026, 1, 5), end=date(2026, 1, 5)
    )
    assert client.calls == 2
    assert len(waits) == 1 and 15 <= waits[0] <= 15 * 1.25  # exponential base + jitter
    assert len(frame) == 1
    assert isinstance(frame.index, pd.DatetimeIndex)


def test_fyers_feed_tracks_only_real_instrument_ticks():
    import asyncio
    from bot.fyers_feed import FyersFeed

    feed = FyersFeed("client", "token", ["NSE:X-EQ"], asyncio.Queue())
    feed.on_message({"type": "cn", "message": "connected"})
    assert feed.metrics()["tick_count"] == 0
    feed.on_message([
        {"symbol": "NSE:X-EQ", "ltp": 101.5},
        {"symbol_name": "NSE:Y-EQ", "last_traded_price": 202.0},
    ])
    metrics = feed.metrics()
    assert metrics["tick_count"] == 2
    assert metrics["last_tick_monotonic"] is not None



def test_candle_builder_reset_live_state_discards_partial_bar_and_volume_baseline():
    builder = CandleBuilder()
    base = datetime(2026, 1, 5, 9, 15, tzinfo=IST).timestamp()
    builder.update("NSE:X-EQ", base, 100, 1000)
    builder.update("NSE:X-EQ", base + 60, 101, 1100)

    builder.reset_live_state(["NSE:X-EQ"])
    assert "NSE:X-EQ" not in builder.current
    assert "NSE:X-EQ" not in builder.last_cumulative_volume

    builder.update("NSE:X-EQ", base + 300, 102, 1200)  # first bar after reconnect; discarded
    builder.update("NSE:X-EQ", base + 600, 104, 1300)  # next complete bar begins
    builder.update("NSE:X-EQ", base + 660, 105, 1350)
    closed = builder.update("NSE:X-EQ", base + 900, 106, 1400)
    assert closed["open"] == 104
    assert closed["volume"] == 150
    assert len(builder.history["NSE:X-EQ"]) == 1


def test_fyers_feed_exposes_last_tick_epoch():
    import asyncio
    from bot.fyers_feed import FyersFeed

    feed = FyersFeed("client", "token", ["NSE:X-EQ"], asyncio.Queue())
    feed.on_message({"symbol": "NSE:X-EQ", "ltp": 101.5})
    metrics = feed.metrics()
    assert metrics["last_tick_epoch"] is not None
    assert metrics["last_tick_epoch"] > 0


def test_scanner_readiness_requires_live_thread_fresh_heartbeat_and_fresh_ticks(monkeypatch):
    from datetime import datetime, timezone, timedelta
    from types import SimpleNamespace
    import app
    from bot.runtime import update_runtime

    now = datetime.now(timezone.utc)
    monkeypatch.setattr(app, "_scanner_thread", SimpleNamespace(is_alive=lambda: True))
    update_runtime(
        state="scanning", lease_active=True, feed_connected=True,
        last_heartbeat_at=now.isoformat(), last_tick_at=now.isoformat(),
        tick_count=10, symbols=100, subscription_ack_status="ok",
    )
    assert app._scanner_health()["scanner_ready"] is True

    stale = (now - timedelta(minutes=3)).isoformat()
    update_runtime(last_tick_at=stale)
    health = app._scanner_health()
    assert health["scanner_ready"] is False
    assert health["last_tick_age_seconds"] >= 179



def test_scanner_waits_in_standby_until_rollout_lease_is_released():
    import asyncio
    from main import _acquire_scanner_lease
    from bot.runtime import runtime_snapshot

    class LeaseStore:
        def __init__(self):
            self.attempts = 0

        def acquire_scanner_lease(self, owner):
            self.attempts += 1
            return self.attempts >= 3

    waits = []

    async def fake_sleep(seconds):
        waits.append(seconds)

    store = LeaseStore()
    asyncio.run(_acquire_scanner_lease(
        store, "new-instance", retry_seconds=10, sleep_fn=fake_sleep
    ))

    assert store.attempts == 3
    assert waits == [10, 10]
    state = runtime_snapshot()
    assert state["state"] == "waiting_for_auth"
    assert state["lease_active"] is True
    assert state["retry_in_seconds"] is None


def test_fyers_feed_bounds_event_loop_callback_backlog():
    import asyncio
    from bot.fyers_feed import FyersFeed

    class FakeLoop:
        def __init__(self):
            self.callbacks = []

        def is_closed(self):
            return False

        def call_soon_threadsafe(self, callback, message):
            self.callbacks.append((callback, message))

    queue = asyncio.Queue(maxsize=10)
    feed = FyersFeed("client", "token", ["NSE:X-EQ"], queue,
                     max_pending_callbacks=2)
    loop = FakeLoop()
    feed.loop = loop
    tick = {"symbol": "NSE:X-EQ", "ltp": 100.0}

    feed.on_message(tick)
    feed.on_message(tick)
    feed.on_message(tick)

    assert len(loop.callbacks) == 2
    assert feed.metrics()["dropped_ticks"] == 1

    for callback, message in loop.callbacks:
        callback(message)

    assert queue.qsize() == 2
    assert feed.metrics()["queue_size"] == 2



def test_fyers_index_tick_uses_exchange_feed_timestamp():
    from main import _tick_timestamp

    tick = {"type": "if", "symbol": "NSE:NIFTY50-INDEX", "ltp": "26188.1", "exch_feed_time": "1797411900"}
    assert _tick_timestamp(tick) == "1797411900"


def test_index_indicators_do_not_require_missing_fyers_volume_or_vwap():
    from bot.evidence import indicator_evidence

    index = pd.date_range("2026-12-15 09:15", periods=100, freq="5min", tz=IST)
    close = pd.Series([25000 + i * 2 for i in range(100)], index=index, dtype=float)
    frame = pd.DataFrame({"open": close, "high": close + 5, "low": close - 5, "close": close, "volume": 0.0}, index=index)
    result = add_indicators(frame)
    assert result["vwap"].isna().all()
    assert result["rvol20"].isna().all()
    assert result["session_mean"].notna().all()
    evidence = indicator_evidence(result, "LONG", "A", is_index=True)
    assert evidence["volume"] == 0
    assert evidence["vwap"] == 5



def test_fyers_feed_counts_queue_overflow_as_dropped_ticks():
    import asyncio
    from bot.fyers_feed import FyersFeed

    class FakeLoop:
        def __init__(self):
            self.callbacks = []

        def is_closed(self):
            return False

        def call_soon_threadsafe(self, callback, message):
            self.callbacks.append((callback, message))

    queue = asyncio.Queue(maxsize=1)
    feed = FyersFeed("client", "token", ["NSE:X-EQ"], queue)
    loop = FakeLoop()
    feed.loop = loop
    feed.on_message({"symbol": "NSE:X-EQ", "ltp": 100.0})
    feed.on_message({"symbol": "NSE:X-EQ", "ltp": 101.0})
    for callback, message in loop.callbacks:
        callback(message)
    assert feed.metrics()["dropped_ticks"] == 1


def test_scanner_rejects_any_dropped_fyers_feed_messages():
    from main import _assert_no_dropped_feed_messages

    _assert_no_dropped_feed_messages({"dropped_ticks": 0})
    try:
        _assert_no_dropped_feed_messages({"dropped_ticks": 2})
    except RuntimeError as exc:
        assert "refusing to evaluate incomplete candles" in str(exc)
    else:
        raise AssertionError("scanner must fail closed after any dropped feed message")


def test_fyers_feed_tracks_per_symbol_coverage_and_subscription_ack():
    import asyncio
    from bot.fyers_feed import FyersFeed

    class FakeLoop:
        def __init__(self):
            self.callbacks = []

        def is_closed(self):
            return False

        def call_soon_threadsafe(self, callback, message):
            self.callbacks.append((callback, message))

    queue = asyncio.Queue(maxsize=10)
    symbols = ["NSE:A-EQ", "NSE:B-EQ", "NSE:NIFTY50-INDEX"]
    feed = FyersFeed("client", "token", symbols, queue)
    loop = FakeLoop()
    feed.loop = loop
    feed.on_message({"type": "sub", "code": 200, "s": "ok"})
    feed.on_message([
        {"type": "sf", "symbol": "NSE:A-EQ", "ltp": 100, "exch_feed_time": 1},
        {"type": "if", "symbol": "NSE:NIFTY50-INDEX", "ltp": 25000, "exch_feed_time": 1},
        {"type": "cn", "symbol": "NSE:CONTROL", "ltp": 1},
    ])
    metrics = feed.metrics()
    assert metrics["subscription_ack_count"] == 1
    assert metrics["subscription_ack_status"] == "ok"
    assert metrics["symbols_seen"] == 2
    assert metrics["symbols_missing"] == ["NSE:B-EQ"]
    assert metrics["symbol_tick_counts"] == {"NSE:A-EQ": 1, "NSE:NIFTY50-INDEX": 1}
    assert metrics["unexpected_symbols"] == []


def test_fyers_feed_records_subscription_rejection():
    import asyncio
    from bot.fyers_feed import FyersFeed

    feed = FyersFeed("client", "token", ["NSE:A-EQ"], asyncio.Queue(maxsize=2))
    feed.on_message({"type": "sub", "code": 400, "s": "error", "message": "limit exceeded"})
    assert "limit exceeded" in feed.metrics()["subscription_error"]


def test_fyers_timestamp_prefers_exchange_feed_time_for_quiet_symbols():
    from main import _tick_timestamp

    tick = {
        "symbol": "NSE:QUIET-EQ", "ltp": 100,
        "last_traded_time": 1797411000, "exch_feed_time": 1797411900,
    }
    assert _tick_timestamp(tick) == 1797411900


def test_universe_ignores_inactive_fyers_master_records():
    from bot.universe import _eligible_equity_underlyings

    fo = [
        {"underSym": "ACTIVE", "symTicker": "NSE:ACTIVE260129100CE", "tradeStatus": 1},
        {"underSym": "INACTIVE", "symTicker": "NSE:INACTIVE260129100CE", "tradeStatus": 0},
    ]
    cm = [
        {"symTicker": "NSE:ACTIVE-EQ", "exSymbol": "ACTIVE", "exSeries": "EQ", "tradeStatus": 1},
        {"symTicker": "NSE:INACTIVE-EQ", "exSymbol": "INACTIVE", "exSeries": "EQ", "tradeStatus": 0},
    ]
    eligible, cm_tickers = _eligible_equity_underlyings(fo, cm)
    assert eligible == {"ACTIVE": "NSE:ACTIVE-EQ"}
    assert "NSE:INACTIVE-EQ" not in cm_tickers


def test_fyers_feed_accepts_successful_subscription_ack_without_status_text():
    import asyncio
    from bot.fyers_feed import FyersFeed

    feed = FyersFeed("client", "token", ["NSE:A-EQ"], asyncio.Queue(maxsize=2))
    feed.on_message({"type": "sub", "code": 200, "message": "Subscribed"})
    assert feed.metrics()["subscription_ack_status"] == "ok"
    assert feed.metrics()["subscription_error"] is None


def test_fyers_feed_rejects_conflicting_error_status_even_with_success_code():
    import asyncio
    from bot.fyers_feed import FyersFeed

    feed = FyersFeed("client", "token", ["NSE:A-EQ"], asyncio.Queue(maxsize=2))
    feed.on_message({"type": "sub", "code": 200, "s": "error", "message": "conflicting status"})
    assert feed.metrics()["subscription_error"] == "conflicting status"
    assert feed.metrics()["subscription_ack_status"] == "error"
