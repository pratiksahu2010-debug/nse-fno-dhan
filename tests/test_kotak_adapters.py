import base64
import json
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pandas as pd

from bot.kotak_auth import _jwt_expiry
from bot.kotak_feed import KotakFeed
from bot.kotak_history import KotakHistory
from bot.kotak_option_selector import OptionCandidate, validate_candidate
from bot.kotak_universe import _expiry


def _token(expiry):
    payload = base64.urlsafe_b64encode(json.dumps({"exp": expiry}).encode()).decode().rstrip("=")
    return "header." + payload + ".signature"


def test_kotak_jwt_expiry_reads_exp_claim():
    expected = datetime(2027, 1, 1, tzinfo=timezone.utc)
    assert _jwt_expiry(_token(expected.timestamp())) == expected


def test_kotak_jwt_expiry_rejects_expired_token():
    import pytest
    with pytest.raises(RuntimeError, match="expired"):
        _jwt_expiry(_token(1))


def test_kotak_feed_epoch_handles_seconds_and_milliseconds():
    assert KotakFeed._epoch(1_800_000_000) == 1_800_000_000
    assert KotakFeed._epoch(1_800_000_000_000) == 1_800_000_000


def test_kotak_fno_expiry_uses_documented_epoch_offset():
    # The Kotak NSE F&O master stores the expiry epoch with a +315511200 offset.
    expected = datetime(2026, 12, 31, tzinfo=ZoneInfo("Asia/Kolkata")).date().isoformat()
    raw = datetime(2026, 12, 31, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp() - 315511200
    assert _expiry(raw) == expected


def test_kotak_history_maps_and_filters_completed_candles():
    class FakeClient:
        def historical_data(self, **kwargs):
            return {
                "status": "success",
                "data": {"candles": [
                    ["2026-12-17T09:15:00+0530", 100, 102, 99, 101, 1200, None],
                    ["2026-12-17T09:20:00+0530", 101, 103, 100, 102, 1400, None],
                ]},
            }

    history = KotakHistory(FakeClient(), min_interval=0)
    frame = history.candles(
        {"exchange_segment": "nse_cm", "security_id": "123"},
        interval="5min",
        start=pd.Timestamp("2026-12-17").date(),
        end=pd.Timestamp("2026-12-17").date(),
    )
    assert list(frame.columns) == ["open", "high", "low", "close", "volume"]
    assert len(frame) == 2
    assert frame.iloc[0]["volume"] == 1200


def test_kotak_option_candidate_keeps_existing_spread_volume_and_oi_gates():
    candidate = OptionCandidate(
        symbol="NIFTY26DEC25000CE", option_type="CE", strike=25000,
        expiry="2026-12-31", bid=100, ask=101, ltp=100.5,
        volume=10000, oi=50000, security_id="12345", lot_size=65,
    )
    assert validate_candidate(candidate) == (True, "ok")
    rejected = OptionCandidate(
        **{**candidate.__dict__, "bid": 100, "ask": 105}
    )
    assert validate_candidate(rejected)[0] is False


def test_kotak_scanner_modules_and_entrypoints_compile():
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    paths = [root / "app.py", root / "main.py", *sorted((root / "bot").glob("kotak_*.py"))]
    for path in paths:
        compile(path.read_text(), str(path), "exec")


def test_kotak_feed_maps_index_name_aliases():
    import asyncio
    feed = KotakFeed(
        client=None,
        instruments=[
            {"security_id": "26000", "symbol": "NSE:NIFTY50-INDEX",
             "exchange_segment": "nse_cm", "instrument_type": "INDEX", "underlying": "NIFTY"},
            {"security_id": "26009", "symbol": "NSE:NIFTYBANK-INDEX",
             "exchange_segment": "nse_cm", "instrument_type": "INDEX", "underlying": "BANKNIFTY"},
        ],
        queue=asyncio.Queue(maxsize=10),
    )
    assert feed._symbol_by_token["26000"] == "NSE:NIFTY50-INDEX"
    assert feed._symbol_by_token["Nifty 50"] == "NSE:NIFTY50-INDEX"
    assert feed._symbol_by_token["Nifty Bank"] == "NSE:NIFTYBANK-INDEX"


def test_kotak_feed_uses_distinct_scrip_and_index_subscriptions(monkeypatch):
    import asyncio
    import sys
    import types

    class FakeWsToken:
        def __init__(self, exchange_segment, instrument_token):
            self.exchange_segment = exchange_segment
            self.instrument_token = instrument_token

    class FakeSFeedScrip:
        instrument_token = "111"
        trading_symbol = "ABC-EQ"
        last_traded_price = 100.0
        last_update_time = 1_800_000_000
        volume_traded_today = 1000

    class FakeSFeedIndex:
        instrument_token = "26000"
        trading_symbol = "Nifty 50"
        name = "Nifty 50"
        last_traded_price = 22000.0
        last_trade_time = 1_800_000_001

    feed_module = types.ModuleType("neo_api_client.websocket.feed")
    feed_module.WsToken = FakeWsToken
    feed_module.SFeedScrip = FakeSFeedScrip
    feed_module.SFeedScripLite = type("SFeedScripLite", (), {})
    feed_module.SFeedIndex = FakeSFeedIndex
    monkeypatch.setitem(sys.modules, "neo_api_client.websocket.feed", feed_module)

    class FakeWebSocket:
        def __init__(self):
            self.scrip_subscriptions = []
            self.index_subscriptions = []

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def subscribe_scrips(self, tokens):
            self.scrip_subscriptions.append(tokens)

        async def subscribe_index(self, tokens):
            self.index_subscriptions.append(tokens)

        def __aiter__(self):
            async def messages():
                yield FakeSFeedScrip()
                yield FakeSFeedIndex()
            return messages()

    class FakeClient:
        def __init__(self):
            self.websocket = FakeWebSocket()

        def create_websocket(self):
            return self.websocket

    async def exercise():
        client = FakeClient()
        queue = asyncio.Queue(maxsize=10)
        feed = KotakFeed(
            client,
            [
                {"security_id": "111", "symbol": "NSE:ABC-EQ",
                 "exchange_segment": "nse_cm", "instrument_type": "EQ"},
                {"security_id": "26000", "symbol": "NSE:NIFTY50-INDEX",
                 "exchange_segment": "nse_cm", "instrument_type": "INDEX",
                 "underlying": "NIFTY"},
            ],
            queue,
        )
        feed._loop = asyncio.get_running_loop()
        await feed._consume()
        await asyncio.sleep(0)
        assert [[(x.exchange_segment, x.instrument_token) for x in batch]
                for batch in client.websocket.scrip_subscriptions] == [
                    [("nse_cm", "111")]
                ]
        assert [[(x.exchange_segment, x.instrument_token) for x in batch]
                for batch in client.websocket.index_subscriptions] == [
                    [("nse_cm", "Nifty 50")]
                ]
        received = [queue.get_nowait(), queue.get_nowait()]
        assert {item["symbol"] for item in received} == {
            "NSE:ABC-EQ", "NSE:NIFTY50-INDEX"
        }
        assert feed.metrics()["symbols_seen"] == 2

    asyncio.run(exercise())


def test_kotak_feed_rejects_unknown_index_instead_of_silently_subscribing_wrong_channel():
    import asyncio
    import pytest

    feed = KotakFeed(
        client=None,
        instruments=[{
            "security_id": "99999", "symbol": "NSE:UNKNOWN-INDEX",
            "exchange_segment": "nse_cm", "instrument_type": "INDEX",
            "underlying": "UNKNOWN",
        }],
        queue=asyncio.Queue(maxsize=10),
    )

    async def exercise():
        with pytest.raises(RuntimeError, match="Unsupported Kotak index subscription"):
            await feed._consume()

    asyncio.run(exercise())


def test_kotak_feed_restart_resets_ack_and_restarts_subscription_runner(monkeypatch):
    import asyncio

    feed = KotakFeed(
        client=None,
        instruments=[{
            "security_id": "26000", "symbol": "NSE:NIFTY50-INDEX",
            "exchange_segment": "nse_cm", "instrument_type": "INDEX",
            "underlying": "NIFTY",
        }],
        queue=asyncio.Queue(maxsize=10),
    )
    feed.reconnect_count = 2
    feed.subscription_ack_count = 1
    feed.subscription_ack_status = "first_tick_received"
    feed.subscription_error = "previous disconnect"
    feed.last_tick_epoch = 1_800_000_000
    feed.last_tick_monotonic = 123.0
    feed._symbol_tick_counts["NSE:NIFTY50-INDEX"] = 3
    feed._symbol_last_tick_epoch["NSE:NIFTY50-INDEX"] = 1_800_000_000
    feed._unexpected_symbols.add("unexpected")
    started = []

    monkeypatch.setattr(feed, "stop", lambda: None)
    monkeypatch.setattr(feed, "start", lambda loop: started.append(loop))

    loop = object()
    feed.restart(loop)

    assert feed.reconnect_count == 3
    assert feed.subscription_ack_count == 0
    assert feed.subscription_ack_status is None
    assert feed.subscription_error is None
    assert feed.last_tick_epoch is None
    assert feed.last_tick_monotonic is None
    assert feed._symbol_tick_counts == {}
    assert feed._symbol_last_tick_epoch == {}
    assert feed._unexpected_symbols == set()
    assert not feed.subscription_requested.is_set()
    assert started == [loop]
