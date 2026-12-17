from dataclasses import dataclass
from datetime import datetime, timezone
import math
import threading
import time
from typing import Callable

from bot.ratelimit import classify, gate


@dataclass(frozen=True)
class OptionCandidate:
    symbol: str
    option_type: str
    strike: float
    expiry: str
    bid: float
    ask: float
    ltp: float
    volume: int
    oi: int
    fytoken: str
    lot_size: int


def validate_candidate(candidate, max_spread_pct=2.0, min_volume=1000, min_oi=5000):
    numeric = (candidate.strike, candidate.bid, candidate.ask, candidate.ltp)
    if not all(math.isfinite(float(value)) for value in numeric):
        return False, "non-finite contract price/strike"
    if (candidate.option_type not in {"CE", "PE"} or candidate.strike <= 0
            or not candidate.expiry or not candidate.fytoken or candidate.lot_size <= 0):
        return False, "missing/invalid contract master metadata"
    if candidate.bid <= 0 or candidate.ask < candidate.bid or candidate.ltp <= 0:
        return False, "invalid bid/ask/LTP"
    midpoint = (candidate.ask + candidate.bid) / 2
    spread = (candidate.ask - candidate.bid) / midpoint * 100 if midpoint else 999
    if spread > max_spread_pct:
        return False, "spread too wide"
    if candidate.volume < min_volume or candidate.oi < min_oi:
        return False, "insufficient volume/OI"
    return True, "ok"


class FyersOptionSelector:
    """Select a liquid ATM/ITM contract from an explicitly requested nearest expiry."""
    def __init__(self, fyers_client, lot_size_lookup: Callable[[str], int],
                 max_spread_pct=2.0, min_volume=1000, min_oi=5000):
        self.client = fyers_client
        self.lot_size_lookup = lot_size_lookup
        self.max_spread_pct = max_spread_pct
        self.min_volume = min_volume
        self.min_oi = min_oi
        # Pace every HTTP call, including expiry lookup and scoped chain request.
        self._request_lock = threading.Lock()
        self._last_request = 0.0
        self._min_request_interval = 1.5

    def _pace_request(self):
        with self._request_lock:
            wait = self._min_request_interval - (time.monotonic() - self._last_request)
            if wait > 0:
                time.sleep(wait)
            self._last_request = time.monotonic()

    def _chain(self, underlying, strikecount, timestamp=""):
        gate.check("option_chain")
        self._pace_request()
        response = self.client.optionchain(data={
            "symbol": underlying,
            "strikecount": min(50, max(1, int(strikecount))),
            "timestamp": str(timestamp),
            "greeks": "1",
        })
        if not isinstance(response, dict) or response.get("s") != "ok":
            code = response.get("code") if isinstance(response, dict) else "unknown"
            kind = classify(code, response.get("message", "") if isinstance(response, dict) else "")
            if kind:
                raise gate.hit("option_chain", kind)
            raise RuntimeError(f"FYERS option-chain request failed ({code})")
        gate.ok("option_chain")
        return response.get("data") or {}

    def select(self, underlying, direction, underlying_ltp, strikecount=5):
        if direction not in {"LONG", "SHORT"}:
            raise ValueError("direction must be LONG or SHORT")
        if not math.isfinite(float(underlying_ltp)) or float(underlying_ltp) <= 0:
            raise ValueError("underlying_ltp must be a finite positive price")

        self.last_rejections = {}
        metadata = self._chain(underlying, strikecount)
        now = datetime.now(timezone.utc).timestamp()
        expiries = metadata.get("expiryData") or []
        valid_expiries = []
        for item in expiries:
            try:
                epoch = int(item.get("expiry", 0))
                label = str(item.get("date") or "")
                if epoch > now and label:
                    valid_expiries.append((epoch, label))
            except (TypeError, ValueError):
                continue
        if not valid_expiries:
            self.last_rejections["no_valid_expiry"] = 1
            return None

        expiry_epoch, expiry_label = min(valid_expiries, key=lambda item: item[0])
        # FYERS documents timestamp as the expiry epoch from expiryData. Request
        # the chosen expiry explicitly; do not assume the first response's chain
        # remains aligned with the locally selected expiry.
        data = self._chain(underlying, strikecount, str(expiry_epoch))
        option_type = "CE" if direction == "LONG" else "PE"
        candidates = []
        for row in data.get("optionsChain") or []:
            if row.get("option_type") != option_type:
                continue
            try:
                strike = float(row.get("strike_price") or 0)
                symbol = str(row.get("symbol") or "")
                lot_size = int(self.lot_size_lookup(symbol) or 0)
                candidate = OptionCandidate(
                    symbol=symbol, option_type=option_type, strike=strike,
                    expiry=expiry_label, bid=float(row.get("bid") or 0),
                    ask=float(row.get("ask") or 0), ltp=float(row.get("ltp") or 0),
                    volume=int(row.get("volume") or 0), oi=int(row.get("oi") or 0),
                    fytoken=str(row.get("fyToken") or row.get("fytoken") or ""),
                    lot_size=lot_size,
                )
            except (TypeError, ValueError):
                self.last_rejections["malformed_contract"] = self.last_rejections.get("malformed_contract", 0) + 1
                continue
            ok, reason = validate_candidate(candidate, self.max_spread_pct, self.min_volume, self.min_oi)
            if ok:
                candidates.append(candidate)
            else:
                self.last_rejections[reason] = self.last_rejections.get(reason, 0) + 1
        if not candidates:
            if not self.last_rejections:
                self.last_rejections["no_matching_option_type"] = 1
            return None

        # Prefer ATM or one-step ITM; never silently fall back to a farther
        # expiry. The returned chain is already scoped to expiry_epoch.
        if direction == "LONG":
            itm = [candidate for candidate in candidates if candidate.strike <= underlying_ltp]
        else:
            itm = [candidate for candidate in candidates if candidate.strike >= underlying_ltp]
        pool = itm or candidates
        return min(pool, key=lambda candidate: (
            abs(candidate.strike - underlying_ltp),
            -(candidate.volume + candidate.oi),
        ))
