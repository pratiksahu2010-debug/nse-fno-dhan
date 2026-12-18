import time

import pytest

from bot.kotak_history import KotakHistory
from bot.ratelimit import RateLimitedError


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

    assert calls[0] == ("check", "kotak_history")
    assert calls[1][0:4] == ("hit", "kotak_history", "429", 120.0)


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
