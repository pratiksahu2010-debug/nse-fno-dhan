"""DhanHQ historical OHLC adapter. Uses 5-minute intraday bars and daily bars."""
from __future__ import annotations

from datetime import datetime, timedelta
import logging
import threading
import time
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import requests

IST = ZoneInfo("Asia/Kolkata")
log = logging.getLogger("nse-fno.dhan-history")
BASE = "https://api.dhan.co/v2"


class DhanHistory:
    def __init__(self, client_id, access_token, min_interval=0.22, session=None):
        self.client_id = str(client_id)
        self.access_token = str(access_token)
        self.session = session or requests.Session()
        self.min_interval = float(min_interval)
        self._last_call = 0.0
        self._lock = threading.Lock()

    def _post(self, endpoint, payload):
        from bot.ratelimit import gate
        gate.check("dhan_history")
        with self._lock:
            wait = self.min_interval - (time.monotonic() - self._last_call)
            if wait > 0:
                time.sleep(wait)
            self._last_call = time.monotonic()
        try:
            response = self.session.post(
                BASE + endpoint, json=payload,
                headers={"access-token": self.access_token, "dhanClientId": self.client_id,
                         "Content-Type": "application/json"},
                timeout=25,
            )
        except requests.RequestException as exc:
            raise RuntimeError(f"Dhan history network error ({type(exc).__name__})") from None
        if response.status_code == 429:
            raise gate.hit("dhan_history", "429", http_status=429)
        if response.status_code in (401, 403):
            raise RuntimeError(f"Dhan history authentication/data-plan rejected (HTTP {response.status_code})")
        if response.status_code != 200:
            raise RuntimeError(f"Dhan history request failed (HTTP {response.status_code})")
        body = response.json()
        if not isinstance(body, dict) or body.get("status") != "success":
            remarks = str((body or {}).get("remarks") or "unsuccessful response")[:160]
            raise RuntimeError(f"Dhan history rejected request: {remarks}")
        return body.get("data") or {}

    @staticmethod
    def _frame(data):
        if not data or not data.get("timestamp"):
            return pd.DataFrame(columns=["open", "high", "low", "close", "volume"],
                                index=pd.DatetimeIndex([], tz=IST, name="time"))
        n = len(data["timestamp"])
        ohlc = ("open", "high", "low", "close")
        if any(len(data.get(key, [])) != n for key in ohlc):
            raise RuntimeError("Dhan historical response OHLC arrays have inconsistent lengths")
        volume = data.get("volume")
        if not isinstance(volume, (list, tuple)) or len(volume) != n:
            # Dhan index history may omit volume entirely.
            volume = [0] * n
        frame = pd.DataFrame({key: data[key] for key in ohlc})
        # Missing index volume is represented as zero, never inferred.
        frame["volume"] = pd.to_numeric(pd.Series(volume), errors="coerce").fillna(0)
        required = (*ohlc, "volume")
        frame.index = pd.DatetimeIndex(
            pd.to_datetime(data["timestamp"], unit="s", utc=True)
        ).tz_convert(IST)
        frame.index.name = "time"
        frame = frame[~frame.index.duplicated(keep="last")].sort_index().astype(float)
        values = frame[list(required)].to_numpy(dtype=float)
        valid = np.isfinite(values).all(axis=1)
        valid &= (frame["low"].to_numpy() > 0) & (frame["volume"].to_numpy() >= 0)
        valid &= frame["high"].to_numpy() >= frame[["open", "close", "low"]].max(axis=1).to_numpy()
        valid &= frame["low"].to_numpy() <= frame[["open", "close", "high"]].min(axis=1).to_numpy()
        return frame.loc[valid]

    def candles(self, security_id, exchange_segment="NSE_EQ", instrument="EQUITY",
                resolution="5", start=None, end=None):
        now = datetime.now(IST)
        end = end or now.date()
        if str(resolution) in {"5", "1", "15", "25", "60"}:
            start = start or (end - timedelta(days=7))
            payload = {
                "securityId": str(security_id), "exchangeSegment": exchange_segment,
                "instrument": instrument, "interval": int(resolution), "oi": False,
                "fromDate": f"{start.isoformat()} 09:15:00",
                "toDate": f"{end.isoformat()} 15:30:00",
            }
            data = self._post("/charts/intraday", payload)
            frame = self._frame(data)
            if str(resolution) == "5":
                bucket = now.replace(minute=(now.minute // 5) * 5, second=0, microsecond=0)
                frame = frame[frame.index < bucket]
            return frame

        start = start or (end - timedelta(days=365))
        payload = {
            "securityId": str(security_id), "exchangeSegment": exchange_segment,
            "instrument": instrument, "expiryCode": 0, "oi": False,
            "fromDate": start.isoformat(), "toDate": end.isoformat(),
        }
        data = self._post("/charts/historical", payload)
        frame = self._frame(data)
        return frame[[stamp.date() < now.date() for stamp in frame.index]]

    def backfill(self, symbol, instrument):
        if not instrument or not instrument.get("security_id"):
            raise RuntimeError(f"Missing Dhan instrument mapping for {symbol}")
        intraday = self.candles(
            instrument["security_id"], instrument["exchange_segment"],
            instrument.get("instrument_type", "EQUITY"), "5",
        )
        daily = self.candles(
            instrument["security_id"], instrument["exchange_segment"],
            instrument.get("instrument_type", "EQUITY"), "D",
        )
        return intraday, daily
