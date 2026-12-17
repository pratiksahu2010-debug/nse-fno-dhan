"""Daily 60-fixed + 40 dynamic NSE F&O cash-underlying universe.

The official FYERS masters are streamed record-by-record. Loading both full JSON
files into Python dictionaries can exceed the 512 MiB Render Free memory limit.
"""
from __future__ import annotations

import logging
import re
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import ijson
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from bot.ratelimit import RateLimitedError, classify, find_rate_limit, gate, parse_retry_after

log = logging.getLogger("nse-fno.universe")
IST = ZoneInfo("Asia/Kolkata")
FO_CACHE_KEY = "nse_fo_v2"
CM_CACHE_KEY = "nse_cm_v2"
MASTER_MAX_STALE = timedelta(days=7)
FO_MASTER = "https://public.fyers.in/sym_details/NSE_FO_sym_master.json"
CM_MASTER = "https://public.fyers.in/sym_details/NSE_CM_sym_master.json"
# 58 stock core + the two major NSE indices = 60 fixed instruments.
FIXED_STOCKS = (
    "RELIANCE", "HDFCBANK", "ICICIBANK", "SBIN", "INFY", "TCS",
    "BHARTIARTL", "ITC", "LT", "AXISBANK", "KOTAKBANK", "BAJFINANCE",
    "HINDUNILVR", "MARUTI", "SUNPHARMA", "HINDALCO", "TATASTEEL",  # HINDALCO replaces TATAMOTORS is absent from the current FYERS F&O master
    "HCLTECH", "WIPRO", "NTPC", "POWERGRID", "ONGC", "COALINDIA",
    "ULTRACEMCO", "TITAN", "ASIANPAINT", "M&M", "ADANIENT",
    "ADANIPORTS", "JSWSTEEL", "GRASIM", "TECHM", "INDUSINDBK",
    "BANKBARODA", "PNB", "CANBK", "BEL", "HAL", "DLF",
    "TRENT", "ETERNAL", "JIOFIN", "CHOLAFIN", "SHRIRAMFIN",
    "BAJAJFINSV", "BAJAJ-AUTO", "HEROMOTOCO", "EICHERMOT",
    "CIPLA", "DRREDDY", "DIVISLAB", "APOLLOHOSP", "HDFCLIFE",
    "SBILIFE", "TATACONSUM", "DABUR", "PIDILITIND", "INDIGO",
)
FIXED_INDEXES = ("NSE:NIFTY50-INDEX", "NSE:NIFTYBANK-INDEX")
MAX_DYNAMIC = 40
HTTP_TIMEOUT = 45


def _http_session():
    session = requests.Session()
    # Only ordinary transient failures are retried here. 429/1015 are never
    # retried at the transport layer: they open a cool-down in bot.ratelimit.
    retry = Retry(total=2, connect=2, read=1, status=2, backoff_factor=1.5,
                  status_forcelist=(500, 502, 504),
                  allowed_methods=frozenset(["GET"]), respect_retry_after_header=False,
                  raise_on_status=False)
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


HTTP = _http_session()


def _endpoint_for(url: str) -> str:
    return "symbol_master:NSE_CM" if "NSE_CM" in url else "symbol_master:NSE_FO"


def _master_records(url: str):
    """Yield top-level JSON master records without retaining the full master."""
    endpoint = _endpoint_for(url)
    gate.check(endpoint)
    try:
        with HTTP.get(
            url, timeout=HTTP_TIMEOUT,
            headers={"User-Agent": "nse-fno-signal-bot/1.0"},
            stream=True,
        ) as response:
            status = response.status_code
            if status >= 400:
                body = ""
                if status in (403, 429, 503):
                    body = response.raw.read(2048, decode_content=True).decode("utf-8", "replace")
                kind = "1015" if "1015" in body else classify(status=status)
                if kind:
                    raise gate.hit(endpoint, kind,
                                   parse_retry_after(response.headers.get("Retry-After")), status)
            response.raise_for_status()
            response.raw.decode_content = True
            for _, record in ijson.kvitems(response.raw, ""):
                if isinstance(record, dict):
                    yield record
        gate.ok(endpoint)
    except (ijson.JSONError, requests.RequestException) as exc:
        raise RuntimeError(f"Could not stream FYERS symbol master {url}: {exc}") from exc


def _value(record: dict, *keys):
    for key in keys:
        value = record.get(key)
        if value not in (None, ""):
            return str(value).strip()
    return ""


def _norm(value: str) -> str:
    value = value.upper().replace("NSE:", "").replace("-EQ", "")
    return re.sub(r"[^A-Z0-9]", "", value)


def _eligible_equity_underlyings(fo_records, cm_records):
    """Return eligible F&O cash tickers and all CM tickers using bounded memory."""
    eligible = set()
    for rec in fo_records:
        # FYERS JSON master documents tradeStatus=1 as active and 0 as inactive.
        # Ignore inactive/expired contracts when deriving the live F&O universe.
        trade_status = _value(rec, "tradeStatus", "trade_status")
        if trade_status and trade_status not in {"1", "1.0"}:
            continue
        under = _value(rec, "underSym", "underlyingSymbol", "underlying_symbol", "exSymbol")
        ticker = _value(rec, "symTicker", "symbolTicker", "symbol_ticker")
        if under and ticker and ("CE" in ticker or "PE" in ticker or ticker.endswith("FUT")):
            eligible.add(_norm(under))

    cash = {}
    cm_tickers = set()
    for rec in cm_records:
        trade_status = _value(rec, "tradeStatus", "trade_status")
        if trade_status and trade_status not in {"1", "1.0"}:
            continue
        ticker = _value(rec, "symTicker", "symbolTicker", "symbol_ticker")
        if ticker:
            cm_tickers.add(ticker)
        exsym = _value(rec, "exSymbol", "exSymName", "symbol", "underSym")
        series = _value(rec, "exSeries", "series").upper()
        if ticker.startswith("NSE:") and ticker.endswith("-EQ") and (not series or series == "EQ"):
            key = _norm(exsym)
            if key:
                cash[key] = ticker
    return ({name: cash[name] for name in eligible if name in cash}, cm_tickers)


def _quote_turnover(client, symbols: list[str]) -> dict[str, float]:
    ranked = {}
    for offset in range(0, len(symbols), 40):
        batch = symbols[offset:offset + 40]
        # Keep quote requests below the conservative per-app pacing threshold.
        # A burst of four 40-symbol batches can trigger FYERS 1015 throttling.
        if offset:
            time.sleep(1.5)
        response = client.quotes({"symbols": ",".join(batch)})
        if not isinstance(response, dict) or response.get("s") != "ok":
            code = response.get("code") if isinstance(response, dict) else None
            message = response.get("message", "invalid response") if isinstance(response, dict) else str(response)
            detail = f"FYERS quote batch failed ({code}): {message}; refusing partial dynamic ranking"
            kind = classify(code, message)
            if kind:
                raise gate.hit("quotes", kind, detail=detail)
            raise RuntimeError(detail)
        for item in response.get("d", []):
            if not isinstance(item, dict):
                continue
            if item.get("s") not in (None, "ok"):
                continue
            v = item.get("v") or {}
            symbol = item.get("n") or v.get("symbol")
            if not symbol:
                continue
            try:
                ltp = float(v.get("lp") or 0)
                volume = float(v.get("volume") or v.get("vol_traded_today") or 0)
                turnover = ltp * volume
                if ltp > 0 and volume > 0:
                    ranked[symbol] = turnover
            except (TypeError, ValueError):
                continue
    return ranked


def _parse_fo_master():
    """One pass over NSE_FO yields both F&O underlyings and option lot sizes."""
    underlyings, lots = set(), {}
    for rec in _master_records(FO_MASTER):
        ticker = _value(rec, "symTicker", "symbolTicker", "symbol_ticker")
        option_type = _value(rec, "optType", "optionType", "option_type").upper()
        if ticker and (option_type in {"CE", "PE"} or ticker.endswith(("CE", "PE"))):
            try:
                lot = int(float(_value(rec, "minLotSize", "minimumLotSize", "lot_size")))
            except (TypeError, ValueError):
                lot = 0
            if lot > 0:
                lots[ticker] = lot
        trade_status = _value(rec, "tradeStatus", "trade_status")
        if trade_status and trade_status not in {"1", "1.0"}:
            continue
        under = _value(rec, "underSym", "underlyingSymbol", "underlying_symbol", "exSymbol")
        if under and ticker and ("CE" in ticker or "PE" in ticker or ticker.endswith("FUT")):
            underlyings.add(_norm(under))
    if not underlyings or not lots:
        raise RuntimeError("FYERS NSE_FO master parsed without underlyings or option lot sizes; not caching it")
    return {"underlyings": sorted(underlyings), "lots": lots}


def _parse_cm_master():
    instruments, cash = {}, {}
    for rec in _master_records(CM_MASTER):
        trade_status = _value(rec, "tradeStatus", "trade_status")
        if trade_status and trade_status not in {"1", "1.0"}:
            continue
        ticker = _value(rec, "symTicker", "symbolTicker", "symbol_ticker")
        if not ticker:
            continue
        series = _value(rec, "exSeries", "series").upper()
        is_equity = ticker.startswith("NSE:") and ticker.endswith("-EQ") and (not series or series == "EQ")
        if is_equity or ticker in FIXED_INDEXES:
            # Fall back to the ticker itself if FYERS omits fyToken.
            instruments[ticker] = _value(rec, "fyToken", "fytoken") or ticker
        if is_equity:
            key = _norm(_value(rec, "exSymbol", "exSymName", "symbol", "underSym"))
            if key:
                cash[key] = ticker
    if not cash:
        raise RuntimeError("FYERS NSE_CM master parsed without cash equities; not caching it")
    return {"instruments": instruments, "cash": cash}


def load_master(cache_key, parser, store, now=None):
    """Same-IST-day cache first; otherwise download once and cache immediately.

    If the download fails (including a rate limit), a cache up to 7 days old is used.
    """
    now = now or datetime.now(timezone.utc)
    cached = store.get_master_cache(cache_key) if store is not None else None
    if cached and cached[1].astimezone(IST).date() == now.astimezone(IST).date():
        log.info("Using same-day cached %s (no download)", cache_key)
        return cached[0]
    try:
        parsed = parser()
    except RuntimeError as exc:
        if cached and now - cached[1] <= MASTER_MAX_STALE:
            log.warning("%s unavailable (%s); using cache from %s", cache_key, exc,
                        cached[1].astimezone(IST).isoformat(timespec="seconds"))
            return cached[0]
        raise
    if store is not None:
        store.save_master_cache(cache_key, parsed)
    return parsed


def load_masters(store):
    """Load NSE_FO and NSE_CM independently: one failing never discards the other."""
    results, errors = {}, []
    for name, key, parser in (("fo", FO_CACHE_KEY, _parse_fo_master),
                              ("cm", CM_CACHE_KEY, _parse_cm_master)):
        try:
            results[name] = load_master(key, parser, store)
        except RuntimeError as exc:
            errors.append(exc)
    if errors:
        for exc in errors:
            if find_rate_limit(exc):
                raise exc
        raise errors[0]
    return results["fo"], results["cm"]


def _eligible_from_masters(fo, cm):
    return {name: cm["cash"][name] for name in fo["underlyings"] if name in cm["cash"]}


def validate_universe(rows, fo, cm):
    """Return a list of problems; an empty list means safe to subscribe."""
    problems = []
    symbols = [r.get("symbol") for r in rows]
    if len(rows) != 100:
        problems.append(f"expected 100 instruments, found {len(rows)}")
    if len(set(symbols)) != len(symbols):
        problems.append("duplicate instruments")
    fixed = {r.get("symbol") for r in rows if r.get("selection_type") == "fixed"}
    dynamic = [r.get("symbol") for r in rows if r.get("selection_type") == "dynamic"]
    if len(fixed) != 60 or len(dynamic) != MAX_DYNAMIC:
        problems.append(f"expected 60 fixed + 40 dynamic, found {len(fixed)} + {len(dynamic)}")
    eligible = _eligible_from_masters(fo, cm)
    expected_fixed = {eligible.get(_norm(n)) for n in FIXED_STOCKS} | set(FIXED_INDEXES)
    if fixed != expected_fixed:
        problems.append(f"fixed set mismatch: {sorted(str(s) for s in fixed ^ expected_fixed)}")
    eligible_tickers = set(eligible.values())
    for row in rows:
        symbol, kind = row.get("symbol"), row.get("selection_type")
        if not isinstance(symbol, str) or not re.fullmatch(r"NSE:[A-Z0-9&.\-]+-(EQ|INDEX)", symbol):
            problems.append(f"malformed instrument {symbol!r}")
        elif symbol not in cm["instruments"]:
            problems.append(f"invalid or inactive instrument {symbol}")
        elif kind == "dynamic" and symbol not in eligible_tickers:
            problems.append(f"expired from F&O or ineligible: {symbol}")
        elif str(row.get("instrument_id") or "") != str(cm["instruments"][symbol]):
            problems.append(f"instrument identifier mismatch for {symbol}")
    return problems


def build_universe(client_id: str, access_token: str, store=None, masters=None) -> tuple[tuple[str, ...], dict]:
    """Return exactly 100 validated tickers, reusing today's persisted selection.

    Turnover is ranked at most once per trading date. Fails closed otherwise.
    """
    fo, cm = masters if masters is not None else load_masters(store)
    today = datetime.now(IST).date()

    def result(rows, source):
        dynamic = [r["symbol"] for r in rows if r["selection_type"] == "dynamic"]
        fixed = [r["symbol"] for r in rows if r["selection_type"] == "fixed"]
        meta = {"selection_date": today.isoformat(), "fixed_count": len(fixed),
                "dynamic_count": len(dynamic), "total_count": len(rows),
                "source": source, "dynamic_symbols": dynamic}
        log.info("Universe ready: source=%s fixed=%d dynamic=%d total=%d",
                 source, len(fixed), len(dynamic), len(rows))
        return tuple(fixed + dynamic), meta

    cached_rows = store.load_universe(today) if store is not None else []
    if cached_rows:
        problems = validate_universe(cached_rows, fo, cm)
        if not problems:
            return result(cached_rows, "same_day_cache")
        log.error("Cached universe for %s rejected; rebuilding: %s", today, "; ".join(problems[:10]))

    eligible = _eligible_from_masters(fo, cm)
    fixed, missing_fixed = [], []
    for name in FIXED_STOCKS:
        ticker = eligible.get(_norm(name))
        (fixed if ticker else missing_fixed).append(ticker or name)
    missing_indexes = [s for s in FIXED_INDEXES if s not in cm["instruments"]]
    if missing_fixed or missing_indexes:
        raise RuntimeError(
            f"Fixed universe validation failed; missing_fno_stocks={missing_fixed}, "
            f"missing_indexes={missing_indexes}"
        )
    fixed.extend(FIXED_INDEXES)

    candidates = sorted(set(eligible.values()) - set(fixed))
    if not candidates:
        raise RuntimeError("No eligible dynamic F&O equity underlyings found in current FYERS masters")

    gate.check("quotes")
    log.info("Ranking %d dynamic candidates using live FYERS turnover", len(candidates))
    from fyers_apiv3 import fyersModel
    client = fyersModel.FyersModel(client_id=client_id, token=access_token, log_path="")
    turnover = _quote_turnover(client, candidates)
    gate.ok("quotes")
    allowed = set(candidates)
    dynamic = [
        symbol for symbol, _ in
        sorted(turnover.items(), key=lambda item: item[1], reverse=True)
        if symbol in allowed
    ][:MAX_DYNAMIC]
    if len(dynamic) != MAX_DYNAMIC:
        raise RuntimeError(
            f"Only {len(dynamic)}/{MAX_DYNAMIC} dynamic candidates have valid positive live turnover; "
            "waiting for sufficient market activity rather than subscribing to an incomplete universe"
        )

    rows = [{"symbol": s, "instrument_id": str(cm["instruments"][s]), "selection_type": kind}
            for kind, group in (("fixed", fixed), ("dynamic", dynamic)) for s in group]
    problems = validate_universe(rows, fo, cm)
    if problems:
        raise RuntimeError("New universe failed validation: " + "; ".join(problems[:10]))
    if store is not None:
        store.save_universe(today, rows)
    return result(rows, "fresh_ranking")
