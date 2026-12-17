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
