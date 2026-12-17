from collections import defaultdict, deque
from datetime import datetime, timezone
import math
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")


class CandleBuilder:
    """Build completed 5-minute bars from cumulative-volume FYERS ticks."""
    def __init__(self, max_history=500):
        self.current = {}
        self.history = defaultdict(lambda: deque(maxlen=max_history))
        self.last_cumulative_volume = {}
        self.last_tick_epoch = {}

    @staticmethod
    def _epoch(value):
        if isinstance(value, (int, float)):
            value = float(value)
            return value / 1000.0 if value > 10_000_000_000 else value
        if isinstance(value, str):
            try:
                return float(value)
            except ValueError:
                parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=IST)
                return parsed.timestamp()
        raise ValueError("Unsupported FYERS tick timestamp")

    @classmethod
    def bucket(cls, ts):
        d = datetime.fromtimestamp(cls._epoch(ts), tz=timezone.utc).astimezone(IST)
        return d.replace(minute=(d.minute // 5) * 5, second=0, microsecond=0)

    def seed(self, symbol, candles):
        rows = {}
        for item in candles:
            row = dict(item)
            stamp = row["time"]
            if not isinstance(stamp, datetime):
                row["time"] = datetime.fromtimestamp(self._epoch(stamp), timezone.utc).astimezone(IST)
            elif row["time"].tzinfo is None:
                row["time"] = row["time"].replace(tzinfo=IST)
            rows[row["time"]] = row
        for stamp in sorted(rows):
            self.history[symbol].append(rows[stamp])

    def reset_live_state(self, symbols=None):
        """Discard in-progress bars and cumulative-volume baselines after a feed gap."""
        targets = list(symbols) if symbols is not None else list(self.current)
        for symbol in targets:
            self.current.pop(symbol, None)
            self.last_cumulative_volume.pop(symbol, None)
            self.last_tick_epoch.pop(symbol, None)

    def update(self, symbol, ts, price, cumulative_volume=None):
        epoch = self._epoch(ts)
        bucket = self.bucket(epoch)
        try:
            price = float(price)
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(price) or price <= 0:
            return None
        current = self.current.get(symbol)
        previous_tick = self.last_tick_epoch.get(symbol)
        if previous_tick is not None and epoch < previous_tick:
            return None
        if current is not None and bucket < current["time"]:
            return None
        delta = 0.0
        if cumulative_volume is not None:
            try:
                volume = float(cumulative_volume)
            except (TypeError, ValueError, OverflowError):
                return None
            if not math.isfinite(volume) or volume < 0:
                return None
            previous = self.last_cumulative_volume.get(symbol)
            if previous is not None and volume >= previous:
                delta = volume - previous
            self.last_cumulative_volume[symbol] = volume

        self.last_tick_epoch[symbol] = epoch
        if current is None:
            # First live bar after startup/backfill/reconnect is always incomplete.
            partial = True
            self.current[symbol] = {
                "time": bucket, "open": price, "high": price, "low": price,
                "close": price, "volume": delta, "_partial": partial,
            }
            return None

        if current["time"] != bucket:
            closed = dict(current)
            tick_dt = datetime.fromtimestamp(epoch, timezone.utc).astimezone(IST)
            new_partial = (tick_dt - bucket).total_seconds() > 15
            self.current[symbol] = {
                "time": bucket, "open": price, "high": price, "low": price,
                "close": price, "volume": delta, "_partial": new_partial,
            }
            gap_seconds = (bucket - closed["time"]).total_seconds()
            if closed.pop("_partial", False) or gap_seconds > 300:
                return None
            self.history[symbol].append(closed)
            return closed

        current["high"] = max(current["high"], price)
        current["low"] = min(current["low"], price)
        current["close"] = price
        current["volume"] += delta
        return None
