import asyncio
import time
from datetime import date

import pytest

from bot.kotak_market_data import KotakHistory
from bot.ratelimit import RateLimitedError
from main import _backfill_symbol


def test_historical_rate_limit_is_raised_and_carries_retry_after(monkeypatch):
    calls = []

    class FakeGate:
        def check(self, endpoint):
            calls.append(("check", endpoint))

        def hit(self, endpoint, code, retry_after=None, detail=""):
            calls.append(("hit", endpoint, code, retry_after, detail))
            return RateLimitedError(endpoint, code, time.time() + (retry_after or 60), detail)

    class Client:
        def historical_data(self, **kwargs):
            return {
                "code": 429,
                "error": "Rate limit exceeded",
                "message": "too many request received",
                "rateLimit": {"Retry-After": "120"},
            }

    monkeypatch.setattr("bot.ratelimit.gate", FakeGate())
    history = KotakHistory(Client(), min_interval=0)

    with pytest.raises(RateLimitedError, match="too many request received"):
        history.candles({"exchange_segment": "nse_cm", "security_id": "1333"})

    assert calls[0] == ("check", "kotak_market_data")
    assert calls[1][0:4] == ("hit", "kotak_market_data", "429", 120.0)


def test_historical_success_parses_documented_candle_rows():
    class Client:
        def historical_data(self, **kwargs):
            return {
                "status": "success",
                "data": {
                    "candles": [
                        ["2026-12-17T09:15:00+0530", 100, 102, 99, 101, 5000, None],
                        ["2026-12-17T09:20:00+0530", 101, 103, 100, 102, 6000, None],
                    ]
                },
            }

    history = KotakHistory(Client(), min_interval=0)
    frame = history.candles(
        {"exchange_segment": "nse_cm", "security_id": "1333"},
        interval="5min",
    )
    assert list(frame.columns) == ["open", "high", "low", "close", "volume"]
    assert len(frame) == 2
    assert frame.iloc[-1]["close"] == 102


def test_backfill_derives_daily_ohlc_from_one_intraday_request():
    class Client:
        calls = 0

        def historical_data(self, **kwargs):
            self.calls += 1
            return {
                "status": "success",
                "data": {
                    "candles": [
                        ["2026-12-16T09:15:00+0530", 95, 98, 94, 97, 4000, None],
                        ["2026-12-17T09:15:00+0530", 100, 102, 99, 101, 5000, None],
                        ["2026-12-17T09:20:00+0530", 101, 103, 100, 102, 6000, None],
                    ]
                },
            }

    client = Client()
    intraday, daily = KotakHistory(client, min_interval=0).backfill(
        "NSE:RELIANCE-EQ",
        {"exchange_segment": "nse_cm", "security_id": "1333"},
    )
    assert client.calls == 1
    assert len(intraday) == 3
    assert len(daily) == 2
    thursday = daily.loc[daily.index.date == date(2026, 12, 17)]
    assert len(thursday) == 1
    row = thursday.iloc[0]
    assert row["open"] == 100
    assert row["high"] == 103
    assert row["low"] == 99
    assert row["close"] == 102
    assert row["volume"] == 11000


def test_backfill_retries_same_symbol_after_rate_limit_without_restart():
    class History:
        calls = 0

        def backfill(self, symbol, instrument):
            self.calls += 1
            if self.calls == 1:
                raise RateLimitedError("kotak_market_data", "429", time.time() + 0.1, "cooldown")
            return "intraday", "daily"

    delays = []

    async def fake_sleep(delay):
        delays.append(delay)

    history = History()
    result = asyncio.run(
        _backfill_symbol(
            history, "NSE:RELIANCE-EQ",
            {"exchange_segment": "nse_cm", "security_id": "1333"},
            sleep_fn=fake_sleep,
        )
    )
    assert result == ("intraday", "daily")
    assert history.calls == 2
    assert len(delays) == 1
    assert delays[0] >= 1.0


@pytest.mark.parametrize(
    ("underlying", "expected"),
    [("NIFTY", "nse_cm|Nifty 50"), ("BANKNIFTY", "nse_cm|Nifty Bank")],
)
def test_index_history_uses_exact_kotak_index_name(underlying, expected):
    class Client:
        def historical_data(self, **kwargs):
            assert kwargs["neosymbol"] == expected
            return {"status": "success", "data": {"candles": []}}

    history = KotakHistory(Client(), min_interval=0)
    history.candles({
        "exchange_segment": "nse_cm",
        "security_id": "26000",
        "instrument_type": "INDEX",
        "underlying": underlying,
    })
