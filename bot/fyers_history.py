from datetime import date, datetime, timedelta
import numpy as np
import time
import logging
import pandas as pd
from zoneinfo import ZoneInfo

from bot.ratelimit import backoff_delay, classify, gate

IST = ZoneInfo("Asia/Kolkata")
log = logging.getLogger("nse-fno.history")


class FyersHistory:
    """FYERS v3 historical-data adapter with Standard-plan request pacing."""
    def __init__(self, client_id, access_token, min_interval=1.5):
        from fyers_apiv3 import fyersModel
        self.client = fyersModel.FyersModel(client_id=client_id, token=access_token, log_path="")
        self.min_interval = float(min_interval)
        self.last_call = 0.0

    def _pace(self):
        wait = self.min_interval - (time.monotonic() - self.last_call)
        if wait > 0:
            time.sleep(wait)
        self.last_call = time.monotonic()

    def candles(self, symbol, resolution="5", start=None, end=None):
        now = datetime.now(IST)
        end = end or now.date()
        if start is None:
            days = 12 if str(resolution) == "5" else 90
            start = end - timedelta(days=days)
        payload = {
            "symbol": symbol, "resolution": str(resolution), "date_format": "1",
            "range_from": start.isoformat(), "range_to": end.isoformat(),
        }
        result = None
        for attempt in range(4):
            gate.check("history")
            self._pace()
            result = self.client.history(data=payload)
            if isinstance(result, dict) and result.get("s") == "ok":
                break
            code = result.get("code") if isinstance(result, dict) else None
            message = result.get("message", "unknown response") if isinstance(result, dict) else str(result)
            kind = classify(code, message)
            if kind is None:
                raise RuntimeError(
                    f"FYERS history failed for {symbol} ({resolution}): {code} {message}"
                )
            # 1015 is an IP ban: retrying extends it. 429 gets a bounded retry.
            if kind == "1015" or attempt == 3:
                raise gate.hit("history", kind)
            delay = backoff_delay(attempt + 1, 15, 120)
            log.warning(
                "FYERS rate limited endpoint=history error_code=%s symbol=%s retry=%d/3 retry_delay=%.0fs next_retry_at=%s",
                kind, symbol, attempt + 1, delay,
                (datetime.now(IST) + timedelta(seconds=delay)).isoformat(timespec="seconds"),
            )
            time.sleep(delay)
            self.last_call = time.monotonic()
        gate.ok("history")
        rows = result.get("candles") or []
        if not rows:
            return pd.DataFrame(
                columns=["open", "high", "low", "close", "volume"],
                index=pd.DatetimeIndex([], tz=IST, name="time"),
            )
        frame = pd.DataFrame(rows, columns=["epoch", "open", "high", "low", "close", "volume"])
        # FYERS returns epochs in a Series. Series.tz_convert() converts the
        # Series index (a RangeIndex), not its datetime values; convert to a
        # DatetimeIndex explicitly before applying the exchange timezone.
        frame.index = pd.DatetimeIndex(
            pd.to_datetime(frame.pop("epoch"), unit="s", utc=True)
        ).tz_convert(IST)
        frame.index.name = "time"
        frame = frame[~frame.index.duplicated(keep="last")].sort_index()
        frame = frame.astype(float)
        # Discard malformed historical rows before they can contaminate indicators.
        values = frame[["open", "high", "low", "close", "volume"]].to_numpy(dtype=float)
        valid = np.isfinite(values).all(axis=1)
        valid &= (frame["low"].to_numpy() > 0) & (frame["volume"].to_numpy() >= 0)
        valid &= (frame["high"].to_numpy() >= frame[["open", "close", "low"]].max(axis=1).to_numpy())
        valid &= (frame["low"].to_numpy() <= frame[["open", "close", "high"]].min(axis=1).to_numpy())
        invalid_rows = int((~valid).sum())
        if invalid_rows:
            log.warning("Discarding %d malformed historical candles for %s (%s)",
                        invalid_rows, symbol, resolution)
            frame = frame.loc[valid]
        if str(resolution) == "5":
            bucket = now.replace(minute=(now.minute // 5) * 5, second=0, microsecond=0)
            frame = frame[frame.index < bucket]
        elif str(resolution) in {"D", "1D"}:
            frame = frame[[stamp.date() < now.date() for stamp in frame.index]]
        return frame

    def backfill(self, symbol):
        intraday = self.candles(symbol, "5")
        daily = self.candles(symbol, "D")
        return intraday, daily
