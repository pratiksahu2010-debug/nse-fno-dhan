import os
from datetime import datetime, timezone

import pytest
import requests

from bot.candles import CandleBuilder
from bot.evidence import indicator_evidence
from bot.option_selector import FyersOptionSelector
from bot.telegram import Telegram


def epoch(iso):
    return datetime.fromisoformat(iso).timestamp()


def test_first_live_bar_after_startup_is_discarded():
    builder = CandleBuilder()
    builder.update("NSE:TEST-EQ", epoch("2026-12-16T09:15:00+05:30"), 100, 1000)
    closed = builder.update("NSE:TEST-EQ", epoch("2026-12-16T09:20:00+05:30"), 101, 1010)
    assert closed is None
    assert len(builder.history["NSE:TEST-EQ"]) == 0

    builder.update("NSE:TEST-EQ", epoch("2026-12-16T09:20:01+05:30"), 102, 1020)
    closed = builder.update("NSE:TEST-EQ", epoch("2026-12-16T09:25:00+05:30"), 103, 1030)
    assert closed is not None
    assert closed["time"].minute == 20


def test_first_live_bar_after_reconnect_is_discarded():
    builder = CandleBuilder()
    builder.update("NSE:TEST-EQ", epoch("2026-12-16T09:15:00+05:30"), 100, 1000)
    builder.reset_live_state(["NSE:TEST-EQ"])
    builder.update("NSE:TEST-EQ", epoch("2026-12-16T09:17:00+05:30"), 101, 1010)
    assert builder.update("NSE:TEST-EQ", epoch("2026-12-16T09:20:00+05:30"), 102, 1020) is None
    assert len(builder.history["NSE:TEST-EQ"]) == 0


@pytest.mark.parametrize("price", [float("nan"), float("inf"), -1, 0])
def test_candle_builder_rejects_invalid_prices(price):
    builder = CandleBuilder()
    assert builder.update("NSE:TEST-EQ", epoch("2026-12-16T09:15:00+05:30"), price, 100) is None
    assert "NSE:TEST-EQ" not in builder.current


@pytest.mark.parametrize("volume", [float("nan"), float("inf"), -1])
def test_candle_builder_rejects_invalid_cumulative_volume(volume):
    builder = CandleBuilder()
    assert builder.update("NSE:TEST-EQ", epoch("2026-12-16T09:15:00+05:30"), 100, volume) is None
    assert "NSE:TEST-EQ" not in builder.current
    assert "NSE:TEST-EQ" not in builder.last_tick_epoch


def test_non_finite_relative_volume_does_not_receive_volume_score():
    import pandas as pd

    frame = pd.DataFrame([
        {"rsi14": 50, "macd_hist": 0, "ema9": 101, "ema21": 100, "ema50": 100,
         "ema21_slope": 1, "close": 101, "vwap": 100, "plus_di": 30,
         "minus_di": 10, "adx14": 22, "rvol20": 1.2, "atr_pct": 1.0},
        {"rsi14": 60, "macd_hist": 1, "ema9": 102, "ema21": 100,
         "ema21_slope": 1, "close": 102, "vwap": 100, "plus_di": 30,
         "minus_di": 10, "adx14": 22, "rvol20": float("inf"), "atr_pct": 1.0},
    ])
    evidence = indicator_evidence(frame, "LONG", "A")
    assert evidence["volume"] == 0


def test_option_selector_paces_each_chain_request(monkeypatch):
    import bot.option_selector as module

    clock = [0.0]
    sleeps = []

    def fake_sleep(seconds):
        sleeps.append(seconds)
        clock[0] += seconds

    monkeypatch.setattr(module.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(module.time, "sleep", fake_sleep)

    class Client:
        def __init__(self):
            self.calls = 0

        def optionchain(self, data):
            self.calls += 1
            if self.calls == 1:
                return {"s": "ok", "data": {"expiryData": [
                    {"expiry": 2_000_000_000, "date": "2033-05-18"}
                ]}}
            return {"s": "ok", "data": {"optionsChain": [
                {"option_type": "CE", "strike_price": 100, "symbol": "NSE:TEST20330518100CE",
                 "bid": 9.95, "ask": 10.00, "ltp": 10.0, "volume": 5000,
                 "oi": 10000, "fyToken": "123"}
            ]}}

    client = Client()
    selector = FyersOptionSelector(client, lambda symbol: 25)
    selected = selector.select("NSE:TEST-EQ", "LONG", 100, 5)
    assert selected is not None
    assert client.calls == 2
    assert len(sleeps) == 2
    assert all(wait >= 1.5 for wait in sleeps)


def test_telegram_transport_exception_does_not_expose_token():
    token = "123456:SECRET_BOT_TOKEN"

    class BrokenSession:
        def post(self, url, **kwargs):
            raise requests.Timeout(f"timed out calling {url}")

    telegram = Telegram(token, "chat")
    telegram.session = BrokenSession()
    signal = {
        "direction": "LONG", "symbol": "NSE:TEST-EQ", "engine": "A",
        "score": 80, "grade": "CONFIRMED", "entry": 100.0,
        "level": 99.0, "time": "2026-12-16T09:30:00+05:30",
    }
    with pytest.raises(RuntimeError) as error:
        telegram.send(signal)
    assert token not in str(error.value)


def test_outbox_expires_old_pending_signals():
    from bot.database import Store

    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not configured")
    store = Store(dsn)
    store.initialize()
    key = "test-expired-outbox-signal"
    try:
        with store.pool.connection() as connection:
            connection.execute("DELETE FROM bot_outbox WHERE signal_key=%s", (key,))
            connection.execute(
                """INSERT INTO bot_outbox(signal_key,payload,status,created_at)
                   VALUES(%s,'{}'::jsonb,'pending',now()-interval '20 minutes')""",
                (key,),
            )
        assert store.claim_outbox() is None
        with store.pool.connection() as connection:
            row = connection.execute(
                "SELECT status,last_error FROM bot_outbox WHERE signal_key=%s", (key,)
            ).fetchone()
        assert row[0] == "expired"
        assert row[1] == "signal expired before delivery"
    finally:
        with store.pool.connection() as connection:
            connection.execute("DELETE FROM bot_outbox WHERE signal_key=%s", (key,))
        store.close()


def test_previous_session_levels_are_validated():
    import pandas as pd
    from bot.levels import previous_session_levels

    frame = pd.DataFrame([{"high": 110.0, "low": 90.0, "close": 100.0}])
    assert previous_session_levels(frame) == {"PDH": 110.0, "PDL": 90.0, "PDC": 100.0}

    bad = pd.DataFrame([{"high": float("nan"), "low": 90.0, "close": 100.0}])
    with pytest.raises(ValueError):
        previous_session_levels(bad)
