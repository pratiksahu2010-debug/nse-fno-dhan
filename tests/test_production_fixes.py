"""DhanHQ migration regression tests. No live Dhan or Telegram requests are made."""
import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pandas as pd
import pytest

import main
from bot.dhan_auth import DhanTokenManager
from bot.dhan_feed import DhanFeed
from bot.dhan_history import DhanHistory
from bot.dhan_option_selector import DhanOptionSelector, OptionCandidate, validate_candidate
from bot.dhan_universe import validate_universe


class FakeStore:
    def __init__(self):
        self.token = None
        self.expiry = None

    def get_dhan_access_token(self):
        if self.token and self.expiry and self.expiry > datetime.now(timezone.utc) + timedelta(seconds=30):
            return self.token
        return None

    def dhan_token_health(self):
        if not self.token:
            return None
        data_valid_until = datetime.now(timezone.utc) + timedelta(days=20)
        return (self.expiry, datetime.now(timezone.utc), self.expiry > datetime.now(timezone.utc),
                data_valid_until, True)

    def save_dhan_access_token(self, token, expiry, data_valid_until):
        self.token, self.expiry, self.data_valid_until = token, expiry, data_valid_until


class FakeResponse:
    def __init__(self, status_code, body):
        self.status_code, self.body = status_code, body

    def json(self):
        return self.body


def test_dhan_token_manager_generates_and_persists_24_hour_token(monkeypatch):
    import bot.dhan_auth as auth

    monkeypatch.setattr(auth.time, "time", lambda: 1000.0)
    expiry = (datetime.now(auth.IST) + timedelta(hours=24)).replace(microsecond=0)
    profile_expiry = (datetime.now(timezone.utc) + timedelta(days=30)).isoformat()

    class Session:
        def __init__(self):
            self.posts = 0
            self.gets = 0
            self.params = None

        def post(self, url, params, timeout):
            self.posts += 1
            self.params = params
            return FakeResponse(200, {
                "accessToken": "secret-access-token",
                "expiryTime": expiry.isoformat(),
            })

        def get(self, url, headers, timeout):
            self.gets += 1
            assert headers["access-token"] == "secret-access-token"
            return FakeResponse(200, {"dataPlan": "Active", "dataValidity": profile_expiry})

    store, session = FakeStore(), Session()
    manager = DhanTokenManager("client-id", "123456", "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP", store, session)
    token = manager.ensure_token()
    assert token == "secret-access-token"
    assert store.token == token
    assert session.posts == 1 and session.gets == 1
    assert set(session.params) == {"dhanClientId", "pin", "totp"}
    # A still-valid stored token is reused rather than invalidated by another login.
    assert manager.ensure_token() == token
    assert session.posts == 1


def test_dhan_token_manager_fails_closed_without_active_data_plan(monkeypatch):
    import bot.dhan_auth as auth

    monkeypatch.setattr(auth.time, "time", lambda: 1000.0)
    expiry = (datetime.now(auth.IST) + timedelta(hours=24)).replace(microsecond=0)

    class Session:
        def post(self, *args, **kwargs):
            return FakeResponse(200, {"accessToken": "token", "expiryTime": expiry.isoformat()})

        def get(self, *args, **kwargs):
            return FakeResponse(200, {"dataPlan": "Inactive"})

    manager = DhanTokenManager("id", "123456", "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP", FakeStore(), Session())
    with pytest.raises(RuntimeError, match="Data API plan is not active"):
        manager.ensure_token()


def test_dhan_feed_normalizes_full_packet_and_marks_first_tick_proof():
    async def scenario():
        queue = asyncio.Queue(maxsize=10)
        feed = DhanFeed("client", "token", [
            {"symbol": "NSE:TEST-EQ", "security_id": "123", "exchange_code": 1, "exchange_segment": "NSE_EQ"}
        ], queue)
        feed._loop = asyncio.get_running_loop()
        feed._on_connect()
        feed._on_message(feed, {
            "type": "Full Data", "exchange_segment": "NSE_EQ", "security_id": 123,
            "LTP": "101.25", "LTT": datetime.now(timezone.utc).isoformat(),
            "volume": 12000,
        })
        await asyncio.sleep(0)
        tick = queue.get_nowait()
        assert tick["symbol"] == "NSE:TEST-EQ"
        assert tick["ltp"] == 101.25
        assert tick["volume"] == 12000
        assert tick["type"] == "sf"
        metrics = feed.metrics()
        assert metrics["subscription_status"] == "first_tick_received"
        assert metrics["first_tick_count"] == 1
        assert feed.is_healthy()
    asyncio.run(scenario())


def test_dhan_feed_queue_overflow_is_fail_closed():
    async def scenario():
        queue = asyncio.Queue(maxsize=1)
        feed = DhanFeed("client", "token", [
            {"symbol": "NSE:TEST-EQ", "security_id": "123", "exchange_code": 1, "exchange_segment": "NSE_EQ"}
        ], queue)
        feed._loop = asyncio.get_running_loop()
        feed._on_connect()
        packet = {
            "type": "Full Data", "exchange_segment": "NSE_EQ", "security_id": 123,
            "LTP": "101.25", "LTT": datetime.now(timezone.utc).strftime("%H:%M:%S"),
            "volume": 12000,
        }
        feed._on_message(feed, packet)
        feed._on_message(feed, packet)
        await asyncio.sleep(0)
        assert feed.metrics()["dropped_ticks"] == 1
        with pytest.raises(RuntimeError, match="refusing to evaluate incomplete candles"):
            main._assert_no_dropped_feed_messages(feed.metrics())
    asyncio.run(scenario())


def test_dhan_history_frame_converts_epoch_to_ist_and_checks_ohlcv():
    stamp = int(datetime(2026, 12, 16, 4, 0, tzinfo=timezone.utc).timestamp())
    frame = DhanHistory._frame({
        "timestamp": [stamp], "open": [100], "high": [102],
        "low": [99], "close": [101], "volume": [1000],
    })
    assert len(frame) == 1
    assert str(frame.index.tz) == "Asia/Kolkata"
    assert frame.index.name == "time"
    assert frame.iloc[0]["volume"] == 1000


def test_dhan_history_rejects_inconsistent_arrays():
    with pytest.raises(RuntimeError, match="inconsistent lengths"):
        DhanHistory._frame({
            "timestamp": [1, 2], "open": [100], "high": [101, 102],
            "low": [99, 100], "close": [100, 101], "volume": [10, 20],
        })


def test_dhan_option_chain_raw_schema_and_official_lot_size(monkeypatch):
    import bot.dhan_option_selector as options
    from datetime import date

    expiry = (date.today() + timedelta(days=7)).isoformat()

    class Session:
        def __init__(self):
            self.calls = []

        def post(self, url, json, headers, timeout):
            self.calls.append((url, json))
            if url.endswith("/expirylist"):
                return FakeResponse(200, {"status": "success", "data": [expiry]})
            return FakeResponse(200, {"status": "success", "data": {
                "last_price": 22000,
                "oc": {"22000.000000": {"ce": {
                    "security_id": 999, "last_price": 100.0, "oi": 25000,
                    "top_bid_price": 99.9, "top_ask_price": 100.1, "volume": 12000,
                }}},
            }})

    monkeypatch.setattr(options.time, "sleep", lambda seconds: None)
    session = Session()
    selector = DhanOptionSelector(
        "client", "token",
        {"NSE:NIFTY50-INDEX": {"security_id": "13", "exchange_segment": "IDX_I"}},
        {"999": 75}, {"999": "NIFTY-2026-CE"}, session=session,
        min_volume=1000, min_oi=1000,
    )
    selected = selector.select("NSE:NIFTY50-INDEX", "LONG", 22000, 5)
    assert selected is not None
    assert selected.security_id == "999"
    assert selected.lot_size == 75
    assert selected.symbol == "NIFTY-2026-CE"
    assert len(session.calls) == 2
    assert session.calls[0][1]["UnderlyingSeg"] == "IDX_I"
    assert session.calls[1][1]["Expiry"] == expiry


def test_dhan_option_contract_liquidity_validation():
    candidate = OptionCandidate(
        "NIFTY-CE", "CE", 22000, "2026-12-24",
        99.9, 100.1, 100.0, 10000, 20000, "999", 75,
    )
    assert validate_candidate(candidate)[0]
    illiquid = OptionCandidate(
        "NIFTY-CE", "CE", 22000, "2026-12-24",
        90, 110, 100, 5, 10, "999", 75,
    )
    assert validate_candidate(illiquid)[0] is False


def test_dhan_universe_validation_requires_60_plus_40_and_known_security_ids():
    from bot.dhan_universe import FIXED_STOCKS
    cash = {
        name: {"symbol": f"NSE:{name}-EQ", "security_id": str(i),
               "exchange_segment": "NSE_EQ"}
        for i, name in enumerate(FIXED_STOCKS)
    }
    for i in range(40):
        name = f"DYN{i}"
        cash[name] = {"symbol": f"NSE:{name}-EQ", "security_id": str(58 + i),
                      "exchange_segment": "NSE_EQ"}
    masters = {"cash": cash, "fno_underlyings": list(cash)}
    rows = [
        {"symbol": cash[name]["symbol"], "instrument_id": cash[name]["security_id"],
         "selection_type": "fixed"}
        for name in FIXED_STOCKS
    ] + [
        {"symbol": cash[f"DYN{i}"]["symbol"], "instrument_id": cash[f"DYN{i}"]["security_id"],
         "selection_type": "dynamic"}
        for i in range(40)
    ]
    rows.extend([
        {"symbol": "NSE:NIFTY50-INDEX", "instrument_id": "13", "selection_type": "fixed"},
        {"symbol": "NSE:NIFTYBANK-INDEX", "instrument_id": "25", "selection_type": "fixed"},
    ])
    assert validate_universe(rows, masters) == []
    assert validate_universe(rows[:-1], masters)


def test_dhan_universe_rejects_instrument_id_mismatch():
    masters = {"cash": {"ABC": {"symbol": "NSE:ABC-EQ", "security_id": "123"}}}
    rows = [{"symbol": "NSE:ABC-EQ", "instrument_id": "999", "selection_type": "fixed"}]
    assert any("security ID mismatch" in error for error in validate_universe(rows, masters))


def test_scanner_source_uses_kotak_adapters_and_no_order_api():
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    source = (root / "main.py").read_text()
    assert "KotakTokenManager" in source
    assert "KotakFeed" in source
    assert "KotakHistory" in source
    assert "KotakOptionSelector" in source
    assert "place_order" not in source
    assert "modify_order" not in source
    assert "cancel_order" not in source


def test_adx_strength_changes_indicator_score_without_hard_rejection():
    from bot.evidence import indicator_evidence

    rows = [
        {"close": 101, "rsi14": 52, "macd_hist": 1.2, "ema9": 101, "ema21": 100, "ema50": 100,
         "ema21_slope": 0.2, "vwap": 100, "rvol20": 1.6, "adx14": 10,
         "plus_di": 25, "minus_di": 10, "atr_pct": 0.8, "session_mean": 100},
        {"close": 102, "rsi14": 56, "macd_hist": 1.5, "ema9": 102, "ema21": 100, "ema50": 100,
         "ema21_slope": 0.3, "vwap": 100, "rvol20": 1.8, "adx14": 22,
         "plus_di": 28, "minus_di": 9, "atr_pct": 0.9, "session_mean": 100},
    ]
    frame = pd.DataFrame(rows)
    low = indicator_evidence(frame.assign(adx14=[10, 10]), "LONG", "A")
    mid = indicator_evidence(frame.assign(adx14=[17, 17]), "LONG", "A")
    high = indicator_evidence(frame.assign(adx14=[22, 22]), "LONG", "A")
    assert low["adx_di"] == 1
    assert mid["adx_di"] == 3
    assert high["adx_di"] == 5
    weak_ema50_context = indicator_evidence(frame.assign(ema50=[103, 103]), "LONG", "A")
    assert weak_ema50_context["ema"] == 7


def test_dhan_master_parses_optionable_underlyings_expiries_and_lot_sizes():
    from bot.dhan_universe import _parse_master

    expiry = (datetime.now(timezone.utc).date() + timedelta(days=7)).isoformat()
    rows = [
        {"SEM_SMST_SECURITY_ID": "100", "SEM_EXM_EXCH_ID": "NSE", "SEM_SEGMENT": "E",
         "SEM_INSTRUMENT_NAME": "EQUITY", "SEM_TRADING_SYMBOL": "RELIANCE-EQ",
         "SEM_LOT_UNITS": "1", "SEM_EXPIRY_DATE": "", "SM_SYMBOL_NAME": "RELIANCE"},
        {"SEM_SMST_SECURITY_ID": "999", "SEM_EXM_EXCH_ID": "NSE", "SEM_SEGMENT": "D",
         "SEM_INSTRUMENT_NAME": "OPTSTK", "SEM_TRADING_SYMBOL": "RELIANCE-OPT",
         "SEM_LOT_UNITS": "250", "SEM_EXPIRY_DATE": expiry, "SM_SYMBOL_NAME": "RELIANCE"},
        {"SEM_SMST_SECURITY_ID": "1000", "SEM_EXM_EXCH_ID": "NSE", "SEM_SEGMENT": "D",
         "SEM_INSTRUMENT_NAME": "OPTIDX", "SEM_TRADING_SYMBOL": "NIFTY-OPT",
         "SEM_LOT_UNITS": "75", "SEM_EXPIRY_DATE": expiry, "SM_SYMBOL_NAME": "NIFTY 50"},
        {"SEM_SMST_SECURITY_ID": "13", "SEM_EXM_EXCH_ID": "NSE", "SEM_SEGMENT": "I",
         "SEM_INSTRUMENT_NAME": "INDEX", "SEM_TRADING_SYMBOL": "NIFTY 50",
         "SEM_LOT_UNITS": "1", "SEM_EXPIRY_DATE": "", "SM_SYMBOL_NAME": "NIFTY 50"},
    ]
    parsed = _parse_master(rows)
    assert parsed["cash"]["RELIANCE"]["security_id"] == "100"
    assert parsed["fno_underlyings"] == ["RELIANCE"]
    assert parsed["lot_sizes"] == {"999": 250, "1000": 75}
    assert parsed["option_symbols"]["999"] == "RELIANCE-OPT"
    assert parsed["expiries_by_underlying"]["RELIANCE"] == [expiry]
    assert parsed["expiries_by_underlying"]["NIFTY"] == [expiry]


def test_dhan_master_expiry_map_avoids_expiry_list_api_call(monkeypatch):
    import bot.dhan_option_selector as options
    from datetime import date

    expiry = (date.today() + timedelta(days=7)).isoformat()

    class Session:
        def __init__(self):
            self.calls = []

        def post(self, url, json, headers, timeout):
            self.calls.append(url)
            return FakeResponse(200, {"status": "success", "data": {
                "oc": {"22000.000000": {"ce": {
                    "security_id": 999, "last_price": 100.0, "oi": 25000,
                    "top_bid_price": 99.9, "top_ask_price": 100.1, "volume": 12000,
                }}},
            }})

    monkeypatch.setattr(options.time, "sleep", lambda seconds: None)
    session = Session()
    selector = DhanOptionSelector(
        "client", "token",
        {"NSE:NIFTY50-INDEX": {"security_id": "13", "exchange_segment": "IDX_I"}},
        {"999": 75}, {"999": "NIFTY-2026-CE"},
        {"NSE:NIFTY50-INDEX": [expiry]}, session=session,
        min_volume=1000, min_oi=1000,
    )
    selected = selector.select("NSE:NIFTY50-INDEX", "LONG", 22000, 5)
    assert selected is not None
    assert session.calls == ["https://api.dhan.co/v2/optionchain"]


def test_dhan_index_history_keeps_ohlc_when_volume_is_not_published():
    stamp = int(datetime(2026, 12, 16, 4, 0, tzinfo=timezone.utc).timestamp())
    frame = DhanHistory._frame({
        "timestamp": [stamp], "open": [22000], "high": [22010],
        "low": [21990], "close": [22005], "volume": [None],
    })
    assert len(frame) == 1
    assert frame.iloc[0]["volume"] == 0
