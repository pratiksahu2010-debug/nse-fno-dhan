"""Dhan option-chain contract selector with strict liquidity and rate-limit controls."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from zoneinfo import ZoneInfo
import math
import threading
import time
import logging
import requests

log = logging.getLogger("nse-fno.dhan-options")
BASE = "https://api.dhan.co/v2"
IST = ZoneInfo("Asia/Kolkata")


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
    security_id: str
    lot_size: int


def validate_candidate(candidate, max_spread_pct=2.0, min_volume=1000, min_oi=5000):
    values = (candidate.strike, candidate.bid, candidate.ask, candidate.ltp)
    if not all(math.isfinite(float(v)) for v in values):
        return False, "non-finite contract fields"
    if candidate.option_type not in {"CE", "PE"} or candidate.strike <= 0:
        return False, "invalid strike or option type"
    if not candidate.security_id or candidate.lot_size <= 0:
        return False, "missing security ID or official lot size"
    if not candidate.symbol or candidate.symbol == candidate.security_id:
        return False, "missing current-master contract trading symbol"
    if candidate.bid <= 0 or candidate.ask < candidate.bid or candidate.ltp <= 0:
        return False, "invalid bid/ask/LTP"
    midpoint = (candidate.bid + candidate.ask) / 2
    spread = (candidate.ask - candidate.bid) / midpoint * 100 if midpoint else 999
    if spread > max_spread_pct:
        return False, "spread too wide"
    if candidate.volume < min_volume or candidate.oi < min_oi:
        return False, "insufficient volume/OI"
    return True, "ok"


class DhanOptionSelector:
    """Fetches one expiry chain per underlying and caches it briefly.

    Dhan's option-chain API is documented at one unique request every 3 seconds.
    """
    def __init__(self, client_id, access_token, underlying_map, lot_size_by_id,
                 option_symbol_by_id=None, expiry_by_underlying=None,
                 max_spread_pct=2.0, min_volume=1000, min_oi=5000, session=None):
        self.client_id = str(client_id)
        self.access_token = str(access_token)
        self.underlying_map = dict(underlying_map)
        self.lot_size_by_id = dict(lot_size_by_id)
        self.option_symbol_by_id = dict(option_symbol_by_id or {})
        self.expiry_by_underlying = dict(expiry_by_underlying or {})
        self.max_spread_pct = max_spread_pct
        self.min_volume = min_volume
        self.min_oi = min_oi
        self.session = session or requests.Session()
        self._lock = threading.Lock()
        self._last_request = 0.0
        self._expiry_cache = {}
        self._chain_cache = {}
        self.last_rejections = {}

    def _post(self, path, payload):
        from bot.ratelimit import gate
        gate.check("dhan_option_chain")
        with self._lock:
            wait = 3.0 - (time.monotonic() - self._last_request)
            if wait > 0:
                time.sleep(wait)
            self._last_request = time.monotonic()
            response = self.session.post(
                BASE + path, json=payload,
                headers={"access-token": self.access_token, "dhanClientId": self.client_id,
                         "Content-Type": "application/json"},
                timeout=20,
            )
        if response.status_code == 429:
            from bot.ratelimit import gate
            raise gate.hit("dhan_option_chain", "429", detail="Dhan option-chain endpoint cooldown")
        if response.status_code in (401, 403):
            raise RuntimeError(f"Dhan option-chain authentication/data-plan rejected (HTTP {response.status_code})")
        if response.status_code != 200:
            raise RuntimeError(f"Dhan option-chain request failed (HTTP {response.status_code})")
        body = response.json()
        if not isinstance(body, dict) or body.get("status") != "success":
            raise RuntimeError("Dhan option-chain API returned an unsuccessful response")
        return body.get("data") or {}

    def _get_expiry(self, underlying):
        now = time.time()
        cached = self._expiry_cache.get(underlying)
        if cached and cached[0] > now:
            return cached[1]
        master_expiries = self.expiry_by_underlying.get(underlying) or []
        valid_master_expiries = []
        for item in master_expiries:
            try:
                parsed = date.fromisoformat(str(item)[:10])
                if parsed >= datetime.now(IST).date():
                    valid_master_expiries.append(parsed.isoformat())
            except ValueError:
                continue
        if valid_master_expiries:
            expiry = min(valid_master_expiries)
            self._expiry_cache[underlying] = (now + 6 * 3600, expiry)
            return expiry

        instrument = self.underlying_map.get(underlying)
        if not instrument:
            self.last_rejections["underlying_not_mapped"] = 1
            return None
        data = self._post("/optionchain/expirylist", {
            "UnderlyingScrip": int(instrument["security_id"]),
            "UnderlyingSeg": instrument["exchange_segment"],
        })
        expiries = data.get("data") if isinstance(data, dict) else data
        expiries = expiries or []
        today = datetime.now(IST).date()
        valid = []
        for item in expiries:
            label = str(item.get("expiry") if isinstance(item, dict) else item)
            try:
                parsed = date.fromisoformat(label[:10])
                if parsed >= today:
                    valid.append(parsed.isoformat())
            except ValueError:
                continue
        if not valid:
            self.last_rejections["no_valid_expiry"] = 1
            return None
        expiry = min(valid)
        self._expiry_cache[underlying] = (now + 6 * 3600, expiry)
        return expiry

    def _get_chain(self, underlying, expiry):
        key = (underlying, expiry)
        now = time.time()
        cached = self._chain_cache.get(key)
        if cached and cached[0] > now:
            return cached[1]
        instrument = self.underlying_map[underlying]
        data = self._post("/optionchain", {
            "UnderlyingScrip": int(instrument["security_id"]),
            "UnderlyingSeg": instrument["exchange_segment"],
            "Expiry": expiry,
        })
        chain = data.get("oc") or {}
        if not isinstance(chain, dict) or not chain:
            self.last_rejections["empty_option_chain"] = 1
            return {}
        self._chain_cache[key] = (now + 10, chain)
        return chain

    def select(self, underlying, direction, underlying_ltp, strikecount=5):
        if direction not in {"LONG", "SHORT"}:
            raise ValueError("direction must be LONG or SHORT")
        if not math.isfinite(float(underlying_ltp)) or float(underlying_ltp) <= 0:
            raise ValueError("underlying_ltp must be a finite positive price")
        self.last_rejections = {}
        expiry = self._get_expiry(underlying)
        if not expiry:
            return None
        chain = self._get_chain(underlying, expiry)
        option_type = "ce" if direction == "LONG" else "pe"
        # Dhan returns the full expiry chain. Match the prior strategy's
        # strikecount=5 behavior by considering only the five closest strikes.
        strikes = []
        for strike_text in chain:
            try:
                strikes.append((abs(float(strike_text) - float(underlying_ltp)), strike_text))
            except (TypeError, ValueError):
                continue
        nearby = {strike_text for _, strike_text in sorted(strikes)[:max(1, int(strikecount))]}
        candidates = []
        for strike_text, sides in chain.items():
            if strike_text not in nearby:
                continue
            side = (sides or {}).get(option_type) or {}
            try:
                strike = float(strike_text)
                security_id = str(side.get("security_id") or "")
                candidate = OptionCandidate(
                    symbol=str(side.get("trading_symbol") or side.get("custom_symbol")
                               or self.option_symbol_by_id.get(security_id) or security_id),
                    option_type=option_type.upper(), strike=strike, expiry=expiry,
                    bid=float(side.get("top_bid_price") or 0),
                    ask=float(side.get("top_ask_price") or 0),
                    ltp=float(side.get("last_price") or 0),
                    volume=int(side.get("volume") or 0), oi=int(side.get("oi") or 0),
                    security_id=security_id,
                    lot_size=int(self.lot_size_by_id.get(security_id, 0) or 0),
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
        if direction == "LONG":
            itm = [c for c in candidates if c.strike <= underlying_ltp]
        else:
            itm = [c for c in candidates if c.strike >= underlying_ltp]
        pool = itm or candidates
        return min(pool, key=lambda c: (abs(c.strike - underlying_ltp), -(c.volume + c.oi)))
