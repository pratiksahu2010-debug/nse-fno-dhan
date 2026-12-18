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
    def __init__(self, client, min_interval=3.2):
        self.client = client
        self.min_interval = float(min_interval)
        self._last_call = 0.0
        self._lock = threading.Lock()

    @staticmethod
    def _neosymbol(instrument):
        segment = str(instrument.get("exchange_segment") or "nse_cm")
        if str(instrument.get("instrument_type", "")).upper() == "INDEX":
            names = {"NIFTY": "Nifty 50", "BANKNIFTY": "Nifty Bank"}
            underlying = str(instrument.get("underlying") or "").upper()
            name = names.get(underlying)
            if not name:
                raise RuntimeError(f"Unsupported Kotak index history instrument: {underlying or 'missing'}")
            return f"{segment}|{name}"
        token = str(instrument.get("security_id") or "").strip()
        if not token:
            raise RuntimeError("Kotak history instrument is missing its numeric security token")
        return f"{segment}|{token}"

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
        gate.check("kotak_market_data")
        response = self.client.historical_data(
            neosymbol=self._neosymbol(instrument),
            interval=interval, from_date=start.isoformat(), to_date=end.isoformat()
        )
        if not isinstance(response, dict) or str(response.get("status", "")).lower() != "success":
            payload = response if isinstance(response, dict) else {}
            fault = payload.get("fault") if isinstance(payload.get("fault"), dict) else {}
            error_obj = payload.get("error") if isinstance(payload.get("error"), dict) else {}
            code = (payload.get("code") or payload.get("status_code")
                    or fault.get("code") or error_obj.get("code"))
            detail = (payload.get("message") or payload.get("emsg")
                      or fault.get("description") or fault.get("message")
                      or error_obj.get("message") or payload.get("error")
                      or payload.get("status") or "invalid response")
            from bot.ratelimit import classify, gate, parse_retry_after
            rate_kind = classify(code=code, message=detail, status=code)
            if rate_kind:
                rate_headers = payload.get("rateLimit") or payload.get("rate_limit") or {}
                retry_value = None
                if isinstance(rate_headers, dict):
                    retry_value = (rate_headers.get("Retry-After")
                                   or rate_headers.get("retry-after")
                                   or rate_headers.get("retry_after"))
                retry_after = parse_retry_after(retry_value)
                raise gate.hit("kotak_market_data", rate_kind, retry_after=retry_after,
                               detail=str(detail)[:240])
            raise RuntimeError(
                f"Kotak historical data API error (code={code or 'unknown'}): {str(detail)[:240]}"
            )
        gate.ok("kotak_market_data")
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
        """Fetch one 5-minute history series and derive daily levels locally.

        The historical endpoint is rate-limited. A single request per symbol
        avoids doubling the backfill request count for daily OHLC levels.
        """
        intraday = self.candles(instrument, "5min")
        if intraday.empty:
            daily = pd.DataFrame(
                columns=["open", "high", "low", "close", "volume"],
                index=pd.DatetimeIndex([], tz=IST, name="time"),
            )
            return intraday, daily
        daily = intraday.groupby(intraday.index.normalize()).agg({
            "open": "first",
            "high": "max",
            "low": "min",
            "close": "last",
            "volume": "sum",
        }).sort_index()
        daily.index.name = "time"
        return intraday, daily
