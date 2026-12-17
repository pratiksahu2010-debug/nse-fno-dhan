from collections import Counter, deque
from datetime import datetime, timezone


def _now():
    return datetime.now(timezone.utc).isoformat()


class SignalDiagnostics:
    """Counters explaining completed-candle signal decisions.

    `counts` is the 5-minute log interval. `totals`, timestamps and the bounded
    list of rejected candidates survive reset() and feed /diagnostics.
    """

    def __init__(self):
        self.started_at = datetime.now(timezone.utc)
        self.counts = Counter()
        self.totals = Counter()
        self.last_seen = {}
        self.rejections = deque(maxlen=100)

    def inc(self, key, amount=1):
        key = str(key)
        self.counts[key] += int(amount)
        self.totals[key] += int(amount)
        self.last_seen[key] = _now()

    def reject(self, signal, reason):
        self.rejections.append({
            "at": _now(), "symbol": signal.get("symbol"), "engine": signal.get("engine"),
            "direction": signal.get("direction"), "candle": signal.get("time"),
            "score": signal.get("score"), "reason": reason,
        })

    def published(self):
        return {
            "totals": dict(sorted(self.totals.items())),
            "last_seen": dict(self.last_seen),
            "recent_rejections": list(self.rejections),
        }

    def snapshot(self):
        return {
            "started_at": self.started_at.isoformat(),
            "counts": dict(sorted(self.counts.items())),
        }

    def render(self):
        if not self.counts:
            return "no completed-candle evaluations in interval"
        return " ".join(f"{key}={value}" for key, value in sorted(self.counts.items()))

    def reset(self):
        self.counts.clear()
        self.started_at = datetime.now(timezone.utc)
