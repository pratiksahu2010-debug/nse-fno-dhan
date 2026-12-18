"""Kotak Neo option-chain selector preserving existing liquidity/spread gates."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from zoneinfo import ZoneInfo
import logging
import math
import threading
import time

from bot.kotak_quotes import quote_rows

log = logging.getLogger("nse-fno.kotak-options")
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
    midpoint = (candidate.ask + candidate.bid) / 2
    spread = (candidate.ask - candidate.bid) / midpoint * 100 if midpoint else 999
    if spread > max_spread_pct:
        return False, "spread too wide"
    if candidate.volume < min_volume or candidate.oi < min_oi:
        return False, "insufficient volume/OI"
    return True, "ok"


class KotakOptionSelector:
    def __init__(self, consumer_key, token, underlying_map, lot_size_by_id,
                 option_symbol_by_id=None, expiry_by_underlying=None,
                 max_spread_pct=2.0, min_volume=1000, min_oi=5000, client=None,
                 min_api_interval=3.2):
        if client is None:
            from neo_api_client import NeoAPI
            client = NeoAPI(consumer_key=consumer_key, environment="prod")
        self.client = client
        self.underlying_map = dict(underlying_map)
        self.lot_size_by_id = dict(lot_size_by_id)
        self.option_symbol_by_id = dict(option_symbol_by_id or {})
        self.expiry_by_underlying = dict(expiry_by_underlying or {})
        self.max_spread_pct = max_spread_pct
        self.min_volume = min_volume
        self.min_oi = min_oi
        self._expiry_cache = {}
        self._chain_cache = {}
        self.last_rejections = {}
        self.min_api_interval = max(0.0, float(min_api_interval))
        self._api_lock = threading.Lock()
        self._last_api_call = 0.0

    def _api_call(self, method, *args, **kwargs):
        """Serialize market-data calls and enforce the observed broker cooldown safely."""
        from bot.ratelimit import classify, gate, parse_retry_after

        with self._api_lock:
            gate.check("kotak_market_data")
            wait = self.min_api_interval - (time.monotonic() - self._last_api_call)
            if wait > 0:
                time.sleep(wait)
            self._last_api_call = time.monotonic()
            try:
                response = method(*args, **kwargs)
            except Exception as exc:
                rate_kind = classify(message=str(exc))
                if rate_kind:
                    raise gate.hit("kotak_market_data", rate_kind,
                                   detail=str(exc)[:240]) from exc
                raise

            if isinstance(response, dict):
                fault = response.get("fault") if isinstance(response.get("fault"), dict) else {}
                error_obj = response.get("error") if isinstance(response.get("error"), dict) else {}
                code = (response.get("code") or response.get("status_code")
                        or fault.get("code") or error_obj.get("code"))
                detail = (response.get("emsg") or response.get("message")
                          or fault.get("description") or fault.get("message")
                          or error_obj.get("message") or response.get("error"))
                status = str(response.get("stat") or response.get("status") or "").lower()
                rate_kind = classify(code=code, message=detail, status=code)
                if rate_kind:
                    rate_info = response.get("rateLimit") or response.get("rate_limit") or {}
                    retry_value = None
                    if isinstance(rate_info, dict):
                        retry_value = (rate_info.get("Retry-After") or rate_info.get("retry-after")
                                       or rate_info.get("retry_after"))
                    retry_after = parse_retry_after(retry_value)
                    raise gate.hit("kotak_market_data", rate_kind, retry_after=retry_after,
                                   http_status=code, detail=str(detail or "broker rate limit")[:240])
                if (fault or error_obj or response.get("error") or response.get("Error")
                        or response.get("Error Message")
                        or status in {"not_ok", "error", "failed", "failure"}):
                    raise RuntimeError(
                        f"Kotak market-data API error (code={code or 'unknown'}): "
                        f"{str(detail or status or 'unknown error')[:240]}"
                    )
            gate.ok("kotak_market_data")
            return response

    def _expiry(self, symbol):
        now = time.time()
        cached = self._expiry_cache.get(symbol)
        if cached and cached[0] > now:
            return cached[1]
        values = self.expiry_by_underlying.get(symbol) or []
        valid = []
        for item in values:
            try:
                d = date.fromisoformat(str(item)[:10])
                if d >= datetime.now(IST).date():
                    valid.append(d.isoformat())
            except ValueError:
                pass
        if not valid:
            details = self.underlying_map.get(symbol)
            if not details:
                self.last_rejections["underlying_not_mapped"] = 1
                return None
            response = self._api_call(
                self.client.expiries,
                exchange="nse_fo", underlying=details["underlying"], instrument_type="option"
            )
            data = response.get("expiries") if isinstance(response, dict) else None
            for item in data or []:
                label = str(item.get("expiry") if isinstance(item, dict) else item)[:10]
                try:
                    d = date.fromisoformat(label)
                    if d >= datetime.now(IST).date():
                        valid.append(d.isoformat())
                except ValueError:
                    continue
        if not valid:
            self.last_rejections["no_valid_expiry"] = 1
            return None
        expiry = min(valid)
        self._expiry_cache[symbol] = (now + 1800, expiry)
        return expiry

    def _chain(self, symbol, expiry):
        key = (symbol, expiry)
        now = time.time()
        cached = self._chain_cache.get(key)
        if cached and cached[0] > now:
            return cached[1]
        details = self.underlying_map[symbol]
        response = self._api_call(
            self.client.option_chain,
            exchange="nse_fo", underlying=details["underlying"],
            expiry=expiry, instrument_type="option", count=40
        )
        data = response.get("data") if isinstance(response, dict) else None
        if not isinstance(data, dict):
            raise RuntimeError("Kotak option-chain response has no data object")
        if not data.get("common_data"):
            raise RuntimeError("Kotak option-chain response missing common contract data")
        self._chain_cache[key] = (now + 8, data)
        return data

    def select(self, underlying, direction, underlying_ltp, strikecount=5):
        if direction not in {"LONG", "SHORT"}:
            raise ValueError("direction must be LONG or SHORT")
        if not math.isfinite(float(underlying_ltp)) or float(underlying_ltp) <= 0:
            raise ValueError("underlying_ltp must be a finite positive price")
        self.last_rejections = {}
        expiry = self._expiry(underlying)
        if not expiry:
            return None
        chain = self._chain(underlying, expiry)
        side_name, option_type = ("call", "CE") if direction == "LONG" else ("put", "PE")
        rows = chain.get(side_name) or []
        parsed = []
        for row in rows:
            inst, quote = row.get("instrument") or {}, row.get("quote") or {}
            try:
                strike = float(inst.get("strikePrice"))
                neo_symbol = str(inst.get("neoSymbol") or "")
                segment, token = neo_symbol.split("|", 1)
                parsed.append((abs(strike - float(underlying_ltp)), strike, token, inst, quote,
                               row.get("openInterest") or {}))
            except (TypeError, ValueError):
                self.last_rejections["malformed_contract"] = self.last_rejections.get("malformed_contract", 0) + 1
        parsed.sort(key=lambda x: x[0])
        parsed = parsed[:max(1, int(strikecount))]
        if not parsed:
            self.last_rejections["empty_option_chain"] = 1
            return None
        tokens = [{"instrument_token": item[2], "exchange_segment": "nse_fo"} for item in parsed]
        quote_response = self._api_call(self.client.quotes, instrument_tokens=tokens, quote_type="all")
        quote_rows_by_token = quote_rows(quote_response, context="Kotak option quote request")
        quote_by_token = {
            str(q.get("exchange_token") or q.get("instrument_token") or ""): q
            for q in quote_rows_by_token
        }
        candidates = []
        common = chain.get("common_data") or {}
        try:
            lot_size = int(float(common.get("mktLot") or 0))
        except (TypeError, ValueError):
            lot_size = 0
        for _distance, strike, token, inst, quote, oi in parsed:
            live = quote_by_token.get(token) or {}
            depth = live.get("depth") or {}
            bids, asks = depth.get("buy") or [], depth.get("sell") or []
            try:
                candidate = OptionCandidate(
                    symbol=str(inst.get("symbol") or self.option_symbol_by_id.get(token) or ""),
                    option_type=option_type, strike=strike, expiry=expiry,
                    bid=float((bids[0] or {}).get("price") or 0) if bids else 0,
                    ask=float((asks[0] or {}).get("price") or 0) if asks else 0,
                    ltp=float(live.get("ltp") or quote.get("ltp") or 0),
                    volume=int(float(quote.get("volume") or 0)),
                    oi=int(float(oi.get("current") or 0)),
                    security_id=token, lot_size=lot_size or int(self.lot_size_by_id.get(token, 0) or 0)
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
