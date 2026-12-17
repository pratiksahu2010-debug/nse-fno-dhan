"""Kotak Neo historical candle adapter; preserves completed-candle freshness rules."""
from __future__ import annotations

from datetime import datetime, timedelta
import logging
import threading
import time
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

IST = ZoneInfo("Asia/Kolkata")
log = logging.getLogger("nse-fno.kotak-history")


class KotakHistory:
    def __init__(self, client, min_interval=0.25):
        self.client = client
        self.min_interval = float(min_interval)
        self._last_call = 0.0
        self._lock = threading.Lock()

    def candles(self, instrument, interval="5min", start=None, end=None):
        now = datetime.now(IST)
        end = end or now.date()
        if start is None:
            start = end - timedelta(days=12 if interval == "5min" else 90)
        with self._lock:
            wait = self.min_interval - (time.monotonic() - self._last_call)
            if wait > 0:
                time.sleep(wait)
            self._last_call = time.monotonic()
        from bot.ratelimit import gate
        gate.check("kotak_history")
        response = self.client.historical_data(
            neosymbol=f"{instrument['exchange_segment']}|{instrument['security_id']}",
            interval=interval, from_date=start.isoformat(), to_date=end.isoformat()
        )
        if not isinstance(response, dict) or response.get("status") != "success":
            status = str((response or {}).get("status") if isinstance(response, dict) else "invalid")
            if status.lower() in {"error", "not_ok"}:
                raise RuntimeError("Kotak historical data returned an unsuccessful response")
            raise RuntimeError("Kotak historical data returned an invalid response")
        rows = ((response.get("data") or {}).get("candles") or [])
        columns = ["open", "high", "low", "close", "volume"]
        if not rows:
            return pd.DataFrame(columns=columns, index=pd.DatetimeIndex([], tz=IST, name="time"))
        frame = pd.DataFrame(rows)
        if frame.shape[1] < 6:
            raise RuntimeError("Kotak historical candle row has fewer than six fields")
        frame = frame.iloc[:, :6]
        frame.columns = ["timestamp", *columns]
        frame.index = pd.DatetimeIndex(pd.to_datetime(frame.pop("timestamp"), utc=True)).tz_convert(IST)
        frame.index.name = "time"
        frame = frame[~frame.index.duplicated(keep="last")].sort_index()
        frame = frame.astype(float)
        values = frame[columns].to_numpy(dtype=float)
        valid = np.isfinite(values).all(axis=1)
        valid &= (frame["low"].to_numpy() > 0) & (frame["volume"].to_numpy() >= 0)
        valid &= frame["high"].to_numpy() >= frame[["open", "close", "low"]].max(axis=1).to_numpy()
        valid &= frame["low"].to_numpy() <= frame[["open", "close", "high"]].min(axis=1).to_numpy()
        frame = frame.loc[valid]
        if interval == "5min":
            bucket = now.replace(minute=(now.minute // 5) * 5, second=0, microsecond=0)
            frame = frame[frame.index < bucket]
        elif interval == "D":
            frame = frame[[stamp.date() < now.date() for stamp in frame.index]]
        return frame

    def backfill(self, symbol, instrument):
        return self.candles(instrument, "5min"), self.candles(instrument, "D")
