from main import _capture_startup_ticks


def test_startup_buffer_keeps_only_newest_tick_per_symbol():
    latest = {}
    _capture_startup_ticks([
        {"type": "sf", "symbol": "NSE:ABC-EQ", "ltp": 100, "exch_feed_time": 1700000000},
        {"type": "sf", "symbol": "NSE:XYZ-EQ", "ltp": 200, "exch_feed_time": 1700000001},
        {"type": "sf", "symbol": "NSE:ABC-EQ", "ltp": 101, "exch_feed_time": 1700000002},
        {"type": "sf", "symbol": "NSE:ABC-EQ", "ltp": 99, "exch_feed_time": 1699999999},
    ], latest)

    assert set(latest) == {"NSE:ABC-EQ", "NSE:XYZ-EQ"}
    assert latest["NSE:ABC-EQ"][0] == 1700000002
    assert latest["NSE:ABC-EQ"][1]["ltp"] == 101


def test_startup_buffer_ignores_malformed_and_non_market_messages():
    latest = {}
    _capture_startup_ticks([
        {"type": "sub", "s": "ok", "code": 200},
        {"type": "sf", "symbol": "NSE:BAD-EQ", "ltp": "not-a-price", "exch_feed_time": 1700000000},
        {"type": "sf", "symbol": "NSE:MISSING-TIME-EQ", "ltp": 100},
        {"type": "if", "symbol": "NSE:NIFTY-INDEX", "ltp": 22000, "exch_feed_time": 1700000003},
    ], latest)

    assert list(latest) == ["NSE:NIFTY-INDEX"]
    assert latest["NSE:NIFTY-INDEX"][1]["ltp"] == 22000
