"""Broker rate-limit handling: classification, jittered backoff, persisted cool-downs.

A 429 blocks only the endpoint that returned it. A 1015 is a Cloudflare ban on
the caller's IP, so it blocks every FYERS endpoint until the window passes.
Windows are persisted in PostgreSQL so a process restart does not forget them.
"""
import logging
import random
import re
import threading
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from zoneinfo import ZoneInfo

log = logging.getLogger("nse-fno.ratelimit")
IST = ZoneInfo("Asia/Kolkata")

GLOBAL_SCOPE = "broker_global"
POLICY = {"429": (60.0, 1800.0), "1015": (300.0, 3600.0)}  # base, cap (seconds)
MAX_RETRY_AFTER = 6 * 3600.0

_RE_1015 = re.compile(r"(?<![\w.-])1015(?![\w.])")
_RE_429 = re.compile(r"(?<![\w.])-?429(?![\w.])|too many requests|rate[ -]?limit|request limit", re.I)
_RE_AUTH = re.compile(r"(?<![\w.])-(8|15|16|17)(?![\w.-])")


def classify(code=None, message="", status=None):
    """Return '1015', '429', or None. 1015 wins because it is the wider ban."""
    code_s, text = str(code), str(message or "")
    if code_s == "1015" or _RE_1015.search(text):
        return "1015"
    if status == 429 or code_s in {"429", "-429"} or _RE_429.search(text):
        return "429"
    return None


def is_auth_error(code=None, message=""):
    return str(code) in {"-8", "-15", "-16", "-17"} or bool(_RE_AUTH.search(str(message or "")))


def parse_retry_after(value, now=None):
    if value in (None, ""):
        return None
    try:
        seconds = float(str(value).strip())
    except ValueError:
        try:
            when = parsedate_to_datetime(str(value))
            if when.tzinfo is None:
                when = when.replace(tzinfo=timezone.utc)
            seconds = when.timestamp() - (time.time() if now is None else now)
        except (TypeError, ValueError, OverflowError):
            return None
    if seconds != seconds:  # NaN
        return None
    return min(max(seconds, 0.0), MAX_RETRY_AFTER)


def backoff_delay(attempt, base, cap, rng=random.random):
    """Exponential delay for attempt >= 1, with up to +25% jitter."""
    raw = min(cap, base * (2 ** min(max(int(attempt) - 1, 0), 16)))
    return raw * (1 + 0.25 * rng())


class RateLimitedError(RuntimeError):
    def __init__(self, endpoint, code, until_epoch, detail=""):
        self.endpoint, self.code, self.until_epoch = endpoint, code, until_epoch
        when = datetime.fromtimestamp(until_epoch, IST).isoformat(timespec="seconds")
        super().__init__(f"Broker rate limit {code} on {endpoint}; no requests before {when}. {detail}".strip())

    @property
    def remaining(self):
        return max(0.0, self.until_epoch - time.time())


class RateGate:
    def __init__(self, store=None, clock=time.time, rng=random.random):
        self.store, self.clock, self.rng = store, clock, rng
        self._lock = threading.Lock()
        self._windows = {}  # scope -> {code, strikes, until}

    def configure(self, store):
        with self._lock:
            self.store = store
            self._windows = {}
            if store is not None and hasattr(store, "load_rate_limits"):
                try:
                    self._windows = store.load_rate_limits()
                except Exception:
                    log.exception("Could not load persisted rate-limit windows")

    def check(self, endpoint):
        """Raise without touching the network if a cool-down is active."""
        with self._lock:
            now = self.clock()
            for scope in (GLOBAL_SCOPE, endpoint):
                w = self._windows.get(scope)
                if w and w["until"] > now:
                    raise RateLimitedError(endpoint, w["code"], w["until"], "Cool-down active; request suppressed.")

    def hit(self, endpoint, code, retry_after=None, http_status=None, detail=""):
        scope = GLOBAL_SCOPE if code == "1015" else endpoint
        base, cap = POLICY[code]
        with self._lock:
            strikes = self._windows.get(scope, {}).get("strikes", 0) + 1
            if retry_after is not None:
                delay = retry_after + self.rng() * min(30.0, 5.0 + retry_after * 0.1)
            else:
                delay = backoff_delay(strikes, base, cap, self.rng)
            until = self.clock() + delay
            self._windows[scope] = {"code": code, "strikes": strikes, "until": until}
            store = self.store
        log.warning(
            "Broker rate limited endpoint=%s error_code=%s http_status=%s retry_after=%s retry_delay=%.0fs next_retry_at=%s strikes=%d",
            endpoint, code, http_status, retry_after, delay,
            datetime.fromtimestamp(until, IST).isoformat(timespec="seconds"), strikes,
        )
        if store is not None and hasattr(store, "save_rate_limit"):
            try:
                store.save_rate_limit(scope, code, strikes, until)
            except Exception:
                log.exception("Could not persist rate-limit window")
        return RateLimitedError(endpoint, code, until, detail)

    def ok(self, endpoint):
        with self._lock:
            now = self.clock()
            cleared = [s for s in (GLOBAL_SCOPE, endpoint)
                       if s in self._windows and self._windows[s]["until"] <= now]
            for scope in cleared:
                del self._windows[scope]
            store = self.store
        if store is not None and hasattr(store, "clear_rate_limit"):
            for scope in cleared:
                try:
                    store.clear_rate_limit(scope)
                except Exception:
                    log.exception("Could not clear rate-limit window")


gate = RateGate()


def find_rate_limit(exc):
    seen = set()
    while exc is not None and id(exc) not in seen:
        if isinstance(exc, RateLimitedError):
            return exc
        seen.add(id(exc))
        exc = exc.__cause__ or exc.__context__
    return None
